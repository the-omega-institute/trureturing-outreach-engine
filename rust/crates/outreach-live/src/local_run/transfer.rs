//! Transfer only the three prepared inputs and the four Codex outputs. Never
//! unpack untrusted tar headers, links or file modes over the local workspace.
use super::{Exec, Result, Run, failure, monotonic, quote};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Component, Path},
    time::{Duration, Instant},
};

const UPLOAD: usize = 30_000; // 40,000 base64 characters, leaving space for JSON and shell quoting.
const SLICE: usize = 512 * 1024;
const MAX_ARCHIVE: usize = 256 * 1024 * 1024;
const LOG_SLICE: usize = SLICE / LOGS.len();
const MAX_LOG: usize = 2 * 1024 * 1024; // Per log, at most eight round trips.
const MAX_EXTRACTED: u64 = 1024 * 1024 * 1024;
const MAX_ENTRIES: usize = 20_000;
const LOGS: [&str; 2] = ["codex.jsonl", "codex.stderr.log"];

fn inputs(directory: &Path) -> Result<Vec<u8>> {
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    for name in ["binding.json", "context.json", "prompt.txt"] {
        let path = directory.join(name);
        if !path.symlink_metadata()?.is_file() {
            return failure("Invalid prepared Codex input");
        }
        tar.append_file(name, &mut File::open(path)?)?;
    }
    Ok(tar.into_inner()?.finish()?)
}

impl<E: Exec> Run<'_, E> {
    pub(super) fn upload(&self, start: Instant) -> Result<()> {
        let bytes = inputs(self.directory)?;
        for chunk in bytes.chunks(UPLOAD) {
            self.check_active(start)?;
            self.checked(&format!(
                "printf %s {} >> \"$lock/input.b64\"",
                quote(&STANDARD.encode(chunk))
            ))?;
        }
        self.checked(&format!(
            r#"
if base64 -D </dev/null >/dev/null 2>&1; then decode=-D; else decode=-d; fi
base64 "$decode" < "$lock/input.b64" > "$lock/input.tgz"
test "$(shasum -a 256 < "$lock/input.tgz" | cut -d ' ' -f 1)" = {}
tar -xzf "$lock/input.tgz" -C "$run"
rm -f "$lock/input.b64" "$lock/input.tgz"
"#,
            quote(&format!("{:x}", Sha256::digest(&bytes)))
        ))?;
        Ok(())
    }

    fn download_logs(&self) -> Result<()> {
        // Snapshot both tails before slicing. Fetch newest bytes first so a
        // timeout still leaves useful diagnostics from both streams.
        let start = monotonic();
        let interrupted = self.cancel.try_exists()?;
        let limit = if interrupted { LOG_SLICE } else { MAX_LOG };
        let mut deadline = start + Duration::from_secs(if interrupted { 5 } else { 20 });
        let meta = self.call_until(
            &format!(
                r#"
cd "$run"
set -- codex.jsonl codex.stderr.log
mkdir "$lock/logs"
for log do
    test -f "$log" && test ! -L "$log" || exit 1
    tail -c {limit} "$log" > "$lock/logs/$log"
    wc -c < "$lock/logs/$log"
done"#
            ),
            Some(deadline),
        )?;
        let mut fields = meta.split_whitespace();
        let mut sizes = [0; LOGS.len()];
        for size in &mut sizes {
            *size = fields
                .next()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|n| *n <= limit)
                .ok_or("Invalid Codex output metadata")?;
        }
        if fields.next().is_some() {
            return failure("Invalid Codex output metadata");
        }
        let slices = sizes
            .into_iter()
            .max()
            .unwrap_or(0)
            .div_ceil(LOG_SLICE)
            .max(1);
        if !interrupted {
            deadline += Duration::from_secs(5 * (slices - 1) as u64);
        }
        let mut logs = sizes.map(|size| vec![0; size]);
        for index in 0..slices {
            if !interrupted {
                self.check_cancelled()?;
            }
            let ends = sizes.map(|size| size.saturating_sub(index * LOG_SLICE));
            let mut script = String::from("cd \"$lock/logs\"\n: > slice\n");
            for (name, end) in LOGS.into_iter().zip(ends) {
                if end > 0 {
                    script.push_str(&format!(
                        "head -c {end} {name} | tail -c {LOG_SLICE} >> slice\n"
                    ));
                }
            }
            script.push_str(
                "shasum -a 256 < slice | cut -d ' ' -f 1\nbase64 < slice | tr -d '\\r\\n'",
            );
            let response = self.call_until(&script, Some(deadline))?;
            let (digest, body) = response
                .split_once('\n')
                .ok_or("Missing log slice checksum")?;
            let bytes = STANDARD.decode(body.trim())?;
            let lengths = ends.map(|end| end.min(LOG_SLICE));
            if bytes.len() != lengths.iter().sum::<usize>()
                || format!("{:x}", Sha256::digest(&bytes)) != digest
            {
                return failure("Invalid Codex log slice");
            }
            let mut offset = 0;
            for (i, name) in LOGS.iter().enumerate() {
                let len = lengths[i];
                if len == 0 && index > 0 {
                    continue;
                }
                let begin = ends[i] - len;
                logs[i][begin..ends[i]].copy_from_slice(&bytes[offset..offset + len]);
                offset += len;
                let mut file = tempfile::NamedTempFile::new_in(self.directory)?;
                file.write_all(&logs[i][begin..])?;
                file.persist(self.directory.join(name))?;
            }
        }
        Ok(())
    }

    pub(super) fn download(&self, success: bool) -> Result<()> {
        if !success {
            return self.download_logs();
        }
        self.check_cancelled()?;
        let meta = self.call(
            r#"
cd "$run"
set -- result.json codex.jsonl codex.stderr.log
if test -e deliverables || test -L deliverables; then set -- "$@" deliverables; fi
COPYFILE_DISABLE=1 tar -czf "$lock/output.tgz" "$@"
wc -c < "$lock/output.tgz"
shasum -a 256 < "$lock/output.tgz" | cut -d ' ' -f 1
"#,
        )?;
        let mut fields = meta.split_whitespace();
        let size: usize = fields
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or("Missing output length")?;
        let expected = fields.next().ok_or("Missing output checksum")?;
        if !(1..=MAX_ARCHIVE).contains(&size) || expected.len() != 64 || fields.next().is_some() {
            return failure("Invalid Codex output metadata");
        }
        let temp = tempfile::tempdir_in(self.directory)?;
        let mut archive = tempfile::tempfile_in(temp.path())?;
        let mut sha = Sha256::new();
        for (index, offset) in (0..size).step_by(SLICE).enumerate() {
            self.check_cancelled()?;
            let encoded = self.call(&format!(
                "dd if=\"$lock/output.tgz\" bs={} skip={} count=1 2>/dev/null | base64 | tr -d '\\r\\n'",
                quote(&SLICE.to_string()),
                quote(&index.to_string())
            ))?;
            let bytes = STANDARD
                .decode(encoded.trim())
                .map_err(|_| "Malformed Codex output slice")?;
            if bytes.len() != SLICE.min(size - offset) {
                return failure("Truncated Codex output slice");
            }
            sha.update(&bytes);
            archive.write_all(&bytes)?;
        }
        if format!("{:x}", sha.finalize()) != expected {
            return failure("Codex output checksum mismatch");
        }
        archive.rewind()?;
        self.check_cancelled()?;
        unpack(archive, temp.path())?;
        self.check_cancelled()?;
        // result.json is the existing resume marker. Install it last, only
        // after the complete archive, session log and artifacts are in place.
        for name in LOGS {
            fs::rename(temp.path().join(name), self.directory.join(name))?;
        }
        let outputs = temp.path().join("deliverables");
        if outputs.exists() {
            fs::rename(outputs, self.directory.join("deliverables"))?;
        }
        fs::rename(
            temp.path().join("result.json"),
            self.directory.join("result.json"),
        )?;
        Ok(())
    }
}

fn unpack(archive: File, target: &Path) -> Result<()> {
    // Bound decoded tar metadata and padding as well as extracted file data.
    let decoded = GzDecoder::new(archive).take(MAX_EXTRACTED + 64 * 1024 * 1024);
    let mut tar = tar::Archive::new(decoded);
    let mut remaining = MAX_EXTRACTED;
    for (index, entry) in tar.entries()?.enumerate() {
        if index >= MAX_ENTRIES {
            return failure("Too many Codex output entries");
        }
        let mut entry = entry?;
        let size = entry.size();
        remaining = remaining
            .checked_sub(size)
            .ok_or("Codex outputs too large")?;
        let path = entry.path()?.into_owned();
        let kind = entry.header().entry_type();
        let output = path.starts_with("deliverables");
        let single =
            LOGS.iter().any(|name| path == Path::new(name)) || path == Path::new("result.json");
        if !path.components().all(|p| matches!(p, Component::Normal(_)))
            || !(single || output)
            || !(kind.is_file() || output && kind.is_dir())
            || (path == Path::new("deliverables") && !kind.is_dir())
        {
            return failure("Unexpected Codex output path or type");
        }
        let dest = target.join(path);
        if kind.is_dir() {
            fs::create_dir_all(dest)?;
        } else {
            fs::create_dir_all(dest.parent().ok_or("Missing output parent")?)?;
            if io::copy(&mut entry, &mut File::create_new(dest)?)? != size {
                return failure("Truncated Codex output entry");
            }
        }
    }
    if tar.into_inner().limit() == 0 {
        return failure("Decoded Codex archive too large");
    }
    for name in LOGS.into_iter().chain(["result.json"]) {
        if !target.join(name).is_file() {
            return failure("Incomplete Codex outputs");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(name: &str, size: u64, kind: tar::EntryType) -> tar::Header {
        let mut header = tar::Header::new_gnu();
        header.set_path(name).unwrap();
        header.set_size(size);
        header.set_entry_type(kind);
        header.set_cksum();
        header
    }

    #[test]
    fn enforces_total_size_before_copying_an_oversized_entry() {
        let dir = tempfile::tempdir().unwrap();
        let file = tempfile::tempfile().unwrap();
        let mut tar = tar::Builder::new(GzEncoder::new(file, Compression::fast()));
        tar.append(&header(LOGS[0], 1, tar::EntryType::Regular), &b"x"[..])
            .unwrap();
        // A header alone takes the aggregate over the cap. No large fixture is needed.
        tar.append(
            &header("result.json", MAX_EXTRACTED, tar::EntryType::Regular),
            io::empty(),
        )
        .unwrap();
        let mut file = tar.into_inner().unwrap().finish().unwrap();
        file.rewind().unwrap();
        let error = unpack(file, dir.path()).unwrap_err();
        assert_eq!(error.to_string(), "Codex outputs too large");
        assert!(!dir.path().join("result.json").exists());
    }

    #[test]
    fn empty_directory_headers_also_count_toward_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let file = tempfile::tempfile().unwrap();
        let mut tar = tar::Builder::new(GzEncoder::new(file, Compression::fast()));
        let directory = header("deliverables", 0, tar::EntryType::Directory);
        for _ in 0..=MAX_ENTRIES {
            tar.append(&directory, io::empty()).unwrap();
        }
        let mut file = tar.into_inner().unwrap().finish().unwrap();
        file.rewind().unwrap();
        let error = unpack(file, dir.path()).unwrap_err();
        assert_eq!(error.to_string(), "Too many Codex output entries");
    }
}
