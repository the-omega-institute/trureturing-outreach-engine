//! Transfer only the three prepared inputs and the four Codex outputs. Never
//! unpack untrusted tar headers, links or file modes over the local workspace.
use super::{Exec, Result, Run, failure};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Seek, Write},
    path::{Component, Path},
};

const UPLOAD: usize = 30_000; // 40,000 base64 characters, leaving space for JSON and shell quoting.
const SLICE: usize = 512 * 1024;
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
    pub(super) fn upload(&self) -> Result<()> {
        let bytes = inputs(self.directory)?;
        for chunk in bytes.chunks(UPLOAD) {
            self.check_cancelled()?;
            self.checked(&format!(
                "printf %s '{}' >> \"$lock/input.b64\"",
                STANDARD.encode(chunk)
            ))?;
        }
        self.checked(&format!(
            r#"
if base64 -D </dev/null >/dev/null 2>&1; then decode=-D; else decode=-d; fi
base64 "$decode" < "$lock/input.b64" > "$lock/input.tgz"
test "$(shasum -a 256 < "$lock/input.tgz" | cut -d ' ' -f 1)" = '{:x}'
tar -xzf "$lock/input.tgz" -C "$run"
rm -f "$lock/input.b64" "$lock/input.tgz"
"#,
            Sha256::digest(&bytes)
        ))?;
        Ok(())
    }

    pub(super) fn download(&self, success: bool) -> Result<()> {
        let files = if success {
            "set -- result.json codex.jsonl codex.stderr.log\nif test -e deliverables || test -L deliverables; then set -- \"$@\" deliverables; fi"
        } else {
            "set -- codex.jsonl codex.stderr.log"
        };
        let meta = self.call(&format!(
            r#"
cd "$run"
{files}
COPYFILE_DISABLE=1 tar -czf "$lock/output.tgz" "$@"
wc -c < "$lock/output.tgz"
shasum -a 256 < "$lock/output.tgz" | cut -d ' ' -f 1
"#
        ))?;
        let mut fields = meta.split_whitespace();
        let size: usize = fields
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or("Missing output length")?;
        let expected = fields.next().ok_or("Missing output checksum")?;
        if size == 0 || expected.len() != 64 || fields.next().is_some() {
            return failure("Invalid Codex output metadata");
        }
        let temp = tempfile::tempdir_in(self.directory)?;
        let mut archive = tempfile::tempfile_in(temp.path())?;
        let mut sha = Sha256::new();
        for (index, offset) in (0..size).step_by(SLICE).enumerate() {
            self.check_cancelled()?;
            let encoded = self.call(&format!(
                "dd if=\"$lock/output.tgz\" bs={SLICE} skip={index} count=1 2>/dev/null | base64 | tr -d '\\r\\n'"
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
        unpack(archive, temp.path(), success)?;
        // result.json is the existing resume marker. Install it last, only
        // after the complete archive, session log and artifacts are in place.
        for name in LOGS {
            fs::rename(temp.path().join(name), self.directory.join(name))?;
        }
        if success {
            let outputs = temp.path().join("deliverables");
            if outputs.exists() {
                fs::rename(outputs, self.directory.join("deliverables"))?;
            }
            fs::rename(
                temp.path().join("result.json"),
                self.directory.join("result.json"),
            )?;
        }
        Ok(())
    }
}

fn unpack(archive: File, target: &Path, success: bool) -> Result<()> {
    let mut tar = tar::Archive::new(GzDecoder::new(archive));
    for entry in tar.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        let kind = entry.header().entry_type();
        let output = success && path.starts_with("deliverables");
        let single = LOGS.iter().any(|name| path == Path::new(name))
            || (success && path == Path::new("result.json"));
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
            io::copy(&mut entry, &mut File::create_new(dest)?)?;
        }
    }
    for name in LOGS.into_iter().chain(success.then_some("result.json")) {
        if !target.join(name).is_file() {
            return failure("Incomplete Codex outputs");
        }
    }
    Ok(())
}
