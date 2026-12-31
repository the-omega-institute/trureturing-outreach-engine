//! Transfer the prepared task archive and the four Codex outputs. Never
//! unpack untrusted tar headers, links or file modes over the local workspace.
use super::transport::{NYXID_COMMAND_LIMIT, wrapped_command};
use super::{Exec, Result, Run, failure, monotonic, quote};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use outreach_canon::CanonValue;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Component, Path},
    time::Duration,
};

const UPLOAD_LIMIT: usize = NYXID_COMMAND_LIMIT - 128;
// Perl is also required for the reservation identity. Decode the reassembled
// regular file in bounded reads. pack itself would accept malformed hex.
pub(super) const DECODE_HEX: &str = r#"perl -e '
    binmode STDIN;
    binmode STDOUT;
    while (1) {
        my $n = read(STDIN, my $hex, 65536);
        die unless defined $n;
        last unless $n;
        die if $n % 2 || $hex =~ /[^0-9a-f]/;
        print pack("H*", $hex) or die;
    }
    close STDOUT or die;
'"#;

pub(super) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        encoded.push(DIGITS[usize::from(byte >> 4)] as char);
        encoded.push(DIGITS[usize::from(byte & 15)] as char);
    }
    encoded
}

const SLICE: usize = 512 * 1024;
const MAX_ARCHIVE: usize = 256 * 1024 * 1024;
pub const MAX_REPAIR_BYTES: u64 = 3 * 1024 * 1024;
const LOG_SLICE: usize = SLICE / LOGS.len();
const MAX_LOG: usize = 2 * 1024 * 1024; // Per log, at most eight round trips.
const MAX_EXTRACTED: u64 = 1024 * 1024 * 1024;
const MAX_ENTRIES: usize = 20_000;
const LOGS: [&str; 2] = ["codex.jsonl", "codex.stderr.log"];

fn inputs(directory: &Path) -> Result<Vec<u8>> {
    repair_inputs(directory, None)
}

fn repair_member_metadata(path: &Path) -> io::Result<Option<fs::Metadata>> {
    match path.symlink_metadata() {
        Ok(meta) => Ok(Some(meta)),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

fn repair_member_size(directory: &Path, path: &str) -> Result<Option<u64>> {
    let Some(relative) = path.strip_prefix("deliverables/") else {
        return Ok(None);
    };
    if relative.len() > 500
        || relative
            .split('/')
            .any(|part| matches!(part, "" | "." | ".."))
        || !relative
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-/".contains(&b))
    {
        return Ok(None);
    }
    for (offset, _) in path.match_indices('/') {
        let parent = directory.join(&path[..offset]);
        if !repair_member_metadata(&parent)?.is_some_and(|meta| meta.is_dir()) {
            return Ok(None);
        }
    }
    Ok(repair_member_metadata(&directory.join(path))?
        .filter(|meta| meta.is_file())
        .map(|meta| meta.len()))
}

/// An oversized PDF may exclude the seed from transfer. The selected TeX
/// and JSON can still supply repair locations under the same path guards.
pub fn read_repair_member(directory: &Path, path: &str) -> Option<Vec<u8>> {
    let size = repair_member_size(directory, path).ok()??;
    if size > MAX_REPAIR_BYTES {
        return None;
    }
    let mut bytes = Vec::new();
    File::open(directory.join(path))
        .ok()?
        .take(size + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    (bytes.len() as u64 == size).then_some(bytes)
}

/// List only the regular files selected by the old result. None means a
/// selected member is missing or invalid, or the seed exceeds the upload
/// budget, including the result itself.
pub fn repair_members(result: &Path, directory: &Path) -> Result<Option<BTreeSet<String>>> {
    let meta = result.symlink_metadata()?;
    if !meta.is_file() {
        return failure("Invalid package repair result");
    }
    let mut remaining = MAX_REPAIR_BYTES;
    if meta.len() > remaining {
        return Ok(None);
    }
    let mut raw = String::new();
    File::open(result)?
        .take(remaining + 1)
        .read_to_string(&mut raw)?;
    let Some(budget) = remaining.checked_sub(raw.len() as u64) else {
        return Ok(None);
    };
    remaining = budget;
    let result = CanonValue::parse(&raw)?.into_value();
    let artifacts = result["artifacts"]
        .as_array()
        .ok_or("Invalid package repair result")?;
    if artifacts.len() > 100 {
        return failure("Too many package repair artifacts");
    }
    let mut members = BTreeSet::new();
    for artifact in artifacts {
        let Some(path) = artifact.get("agent_path") else {
            continue;
        };
        let Some(path) = path.as_str() else {
            return Ok(None);
        };
        if !members.insert(path.to_owned()) {
            continue;
        }
        let Some(size) = repair_member_size(directory, path)? else {
            return Ok(None);
        };
        let Some(budget) = remaining.checked_sub(size) else {
            return Ok(None);
        };
        remaining = budget;
    }
    Ok(Some(members))
}

fn repair_inputs(directory: &Path, seed: Option<&Path>) -> Result<Vec<u8>> {
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    for name in ["binding.json", "context.json", "prompt.txt"] {
        let path = directory.join(name);
        if !path.symlink_metadata()?.is_file() {
            return failure("Invalid prepared Codex input");
        }
        tar.append_file(name, &mut File::open(path)?)?;
    }
    if let Some(seed) = seed {
        if !seed.symlink_metadata()?.is_dir() {
            return failure("Invalid package repair seed");
        }
        let result = Path::new("previous-result.json");
        let members = repair_members(&seed.join(result), seed)?
            .ok_or("Package repair seed is unavailable")?;
        let mut budget = MAX_REPAIR_BYTES;
        append_repair(&mut tar, &seed.join(result), result, &mut budget)?;
        for name in members {
            append_repair(&mut tar, &seed.join(&name), Path::new(&name), &mut budget)?;
        }
    }
    let bytes = tar.into_inner()?.finish()?;
    if bytes.len() > MAX_ARCHIVE {
        return failure("Codex input exceeds archive limit");
    }
    Ok(bytes)
}

fn append_repair<W: Write>(
    tar: &mut tar::Builder<W>,
    source: &Path,
    name: &Path,
    budget: &mut u64,
) -> Result<()> {
    let meta = source.symlink_metadata()?;
    if !meta.is_file() {
        return failure("Invalid package repair member");
    }
    *budget = budget
        .checked_sub(meta.len())
        .ok_or("Package repair exceeds size limit")?;
    tar.append_file(name, &mut File::open(source)?)?;
    Ok(())
}

// Reserve all 20 decimal digits even for the first offset. A lost reply
// can be retried at that offset without appending the same bytes twice.
fn upload_part(offset: usize, data: &str) -> String {
    format!(
        r#"part="$lock/input-{offset:020}.hex"
data={}
if test -f "$part"; then
    test "$(cat "$part")" = "$data"
else
    printf %s "$data" > "$part.$$"
    mv "$part.$$" "$part"
fi"#,
        quote(data)
    )
}

impl<E: Exec> Run<'_, E> {
    // Raw bytes per command after ownership, quoting, marker and margin.
    pub(super) fn upload_capacity_bytes(&self, empty_part: &str) -> Result<usize> {
        let overhead = wrapped_command(&self.checked_script(empty_part)?)?.len();
        UPLOAD_LIMIT
            .checked_sub(overhead)
            .map(|n| n / 2)
            .filter(|n| *n > 0)
            .ok_or_else(|| "No space for NyxID upload data".into())
    }

    fn upload_parts(&self, bytes: &[u8]) -> Result<()> {
        let capacity = self.upload_capacity_bytes(&upload_part(0, ""))?;
        let mut offset = 0;
        for chunk in bytes.chunks(capacity) {
            let part = hex(chunk);
            self.checked(&upload_part(offset, &part))?;
            offset += part.len();
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn upload(&self) -> Result<()> {
        self.upload_with_repair(None)
    }

    pub(super) fn upload_with_repair(&self, seed: Option<&Path>) -> Result<()> {
        let bytes = if seed.is_some() {
            repair_inputs(self.directory, seed)?
        } else {
            inputs(self.directory)?
        };
        self.upload_parts(&bytes)?;
        self.verify_upload(&bytes)
    }

    fn verify_upload(&self, bytes: &[u8]) -> Result<()> {
        self.checked(&format!(
            r#"
export LC_ALL=C
offset=0
for part in "$lock"/input-*.hex; do
    test "$part" = "$(printf '%s/input-%020d.hex' "$lock" "$offset")"
    data=$(cat "$part")
    printf %s "$data"
    offset=$((offset + ${{#data}}))
done > "$lock/input.hex"
{DECODE_HEX} < "$lock/input.hex" > "$lock/input.tgz"
test "$(shasum -a 256 < "$lock/input.tgz" | cut -d ' ' -f 1)" = {}
tar -xzf "$lock/input.tgz" -C "$run"
rm -f "$lock/input.hex" "$lock/input.tgz"
"#,
            quote(&format!("{:x}", Sha256::digest(bytes)))
        ))?;
        Ok(())
    }

    fn log_call(
        &self,
        body: &str,
        deadline: std::time::Instant,
        interrupted: bool,
    ) -> Result<String> {
        let script = self.checked_script(body)?;
        if interrupted || monotonic() >= self.deadline {
            return self.exec.execute_until(&script, deadline);
        }
        self.exec
            .retry(&script, deadline.min(self.deadline), Some(self.cancel))
    }

    fn download_logs(&self) -> Result<()> {
        // Snapshot both tails before slicing. Fetch newest bytes first so a
        // timeout still leaves useful diagnostics from both streams.
        let start = monotonic();
        let interrupted = self.cancel.try_exists()?;
        let limit = if interrupted { LOG_SLICE } else { MAX_LOG };
        let mut deadline = start + Duration::from_secs(if interrupted { 5 } else { 20 });
        let meta = self.log_call(
            &format!(
                r#"
cd "$run"
set -- codex.jsonl codex.stderr.log
mkdir -p "$lock/logs"
for log do
    test -f "$log" && test ! -L "$log" || exit 1
    tail -c {limit} "$log" > "$lock/logs/$log"
    wc -c < "$lock/logs/$log"
done"#
            ),
            deadline,
            interrupted,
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
            let response = self.log_call(&script, deadline, interrupted)?;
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

    fn archive_slice(&self, offset: usize) -> Result<String> {
        // Both BSD and GNU tail count from one with the leading '+'.
        self.call(&format!(
            "tail -c +{} \"$lock/output.tgz\" | head -c {SLICE} | base64 | tr -d '\\r\\n'",
            offset + 1
        ))
    }

    pub(super) fn download(&self, success: bool) -> Result<()> {
        if !success {
            return self.download_logs();
        }
        self.check_cancelled()?;
        let binding = super::reservation::binding_digest(self.directory)?;
        let meta = self.call(&format!(
            r#"
cd "$run"
test ! -L binding.json && test -f binding.json || exit 1
test "$(shasum -a 256 < binding.json | cut -d ' ' -f 1)" = "{binding}"
test ! -L exit.status && test "$(cat exit.status)" = 0 || exit 1
set -- result.json codex.jsonl codex.stderr.log
if test -e deliverables || test -L deliverables; then set -- "$@" deliverables; fi
if ! test -f "$lock/output.tgz"; then
    COPYFILE_DISABLE=1 tar -czf "$lock/output.tgz.$$" "$@"
    mv "$lock/output.tgz.$$" "$lock/output.tgz"
fi
wc -c < "$lock/output.tgz"
shasum -a 256 < "$lock/output.tgz" | cut -d ' ' -f 1
"#,
        ))?;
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
        for offset in (0..size).step_by(SLICE) {
            self.check_cancelled()?;
            let encoded = self.archive_slice(offset)?;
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
    use crate::local_run::{
        Nyx, NyxRejection, check_command_patterns,
        tests::{fake, runner},
    };
    use outreach_core::local_pool::{Candidate, Pool};
    use std::cell::RefCell;

    #[cfg(unix)]
    #[test]
    fn append_repair_rejects_a_symlink() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("member");
        let link = temp.path().join("link");
        fs::write(&file, b"fixture").unwrap();
        std::os::unix::fs::symlink(file, &link).unwrap();
        let mut tar = tar::Builder::new(Vec::new());
        let mut budget = MAX_REPAIR_BYTES;
        let error = append_repair(&mut tar, &link, Path::new("deliverables/link"), &mut budget)
            .unwrap_err();
        assert_eq!(error.to_string(), "Invalid package repair member");
        assert!(tar.get_ref().is_empty());
    }

    #[test]
    fn append_repair_rejects_a_seed_over_the_remaining_budget() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("member");
        File::create(&file)
            .unwrap()
            .set_len(MAX_REPAIR_BYTES)
            .unwrap();
        let mut tar = tar::Builder::new(Vec::new());
        let mut budget = MAX_REPAIR_BYTES - 1;
        let error = append_repair(
            &mut tar,
            &file,
            Path::new("deliverables/member"),
            &mut budget,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Package repair exceeds size limit");
        assert!(tar.get_ref().is_empty());
    }

    #[test]
    fn slice_offsets_and_short_final_read_are_exact() {
        let exec = fake("");
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        run.reserve().unwrap();
        let bytes: Vec<_> = (0..2 * SLICE + 17).map(|i| (i % 251) as u8).collect();
        fs::write(home.join("fixture root's/.job.lock/output.tgz"), &bytes).unwrap();
        for (index, expected) in bytes.chunks(SLICE).enumerate() {
            let response = run.archive_slice(index * SLICE).unwrap();
            assert_eq!(STANDARD.decode(response).unwrap(), expected);
        }
        run.cleanup(None).unwrap();
    }

    #[test]
    fn retries_only_the_affected_offset_before_and_after_a_part_lands() {
        let exec = fake("part-retry");
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        let prompt: Vec<_> = (0_u32..1024)
            .flat_map(|i| Sha256::digest(i.to_le_bytes()))
            .collect();
        fs::write(home.join("prompt.txt"), &prompt).unwrap();
        let bytes = inputs(home).unwrap();
        let encoded = hex(&bytes);
        run.reserve().unwrap();
        run.upload_parts(&bytes).unwrap();
        let scripts = exec.scripts.borrow();
        let parts: Vec<_> = scripts
            .iter()
            .filter(|s| s.contains("part=\"$lock/input-"))
            .collect();
        assert!(parts.len() > 4);
        assert_eq!(parts[0], parts[1]); // Rejected before the shell ran.
        assert_ne!(parts[1], parts[2]);
        assert_eq!(parts[2], parts[3]); // Reply lost after the write.
        assert!(parts[3..].windows(2).all(|pair| pair[0] != pair[1]));
        drop(scripts);
        let joined = run.call(r#"LC_ALL=C; cat "$lock"/input-*.hex"#).unwrap();
        assert_eq!(joined, encoded);
        run.verify_upload(&bytes).unwrap();
        assert_eq!(
            fs::read(home.join("fixture root's/job-r42/prompt.txt")).unwrap(),
            prompt
        );
        run.cleanup(None).unwrap();
    }

    #[test]
    fn conflicting_replay_and_noncontiguous_offsets_fail_before_extraction() {
        let exec = fake("");
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        run.reserve().unwrap();
        let bytes = inputs(home).unwrap();
        let encoded = hex(&bytes);
        run.upload_parts(&bytes).unwrap();
        assert!(run.checked(&upload_part(0, "0000")).is_err());
        let lock = home.join("fixture root's/.job.lock");
        let first = lock.join("input-00000000000000000000.hex");
        assert!(encoded.starts_with(&fs::read_to_string(&first).unwrap()));
        // Keep the bytes and hash intact. Only the starting offset is wrong.
        fs::rename(first, lock.join("input-00000000000000000001.hex")).unwrap();
        assert!(run.verify_upload(&bytes).is_err());
        assert!(!home.join("fixture root's/job-r42/binding.json").exists());
        run.cleanup(None).unwrap();
    }

    #[test]
    fn upload_retries_stop_at_the_limit_or_cancellation() {
        for (fault, attempts) in [("part-down", 6), ("part-cancel", 1)] {
            let exec = fake(fault);
            let cancel = exec.home.path().join("stop");
            let mut run = runner(&exec, &cancel);
            run.interval = Duration::ZERO;
            let error = run.upload_parts(b"data").unwrap_err();
            assert_eq!(exec.scripts.borrow().len(), attempts);
            if fault == "part-down" {
                assert_eq!(
                    error.downcast_ref::<NyxRejection>().unwrap().http_status,
                    Some(503)
                );
            } else {
                assert_eq!(error.to_string(), "Remote run interrupted");
            }
        }
    }

    #[test]
    fn archive_commands_contain_only_the_fixed_wrapper_and_lowercase_hex() {
        let exec = fake("");
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        run.reserve().unwrap();
        let empty = run.checked_script(&upload_part(0, "")).unwrap();
        let largest = run.checked_script(&upload_part(usize::MAX, "")).unwrap();
        let overhead = wrapped_command(&empty).unwrap().len();
        assert_eq!(wrapped_command(&largest).unwrap().len(), overhead);
        let capacity = (UPLOAD_LIMIT - overhead) / 2;
        let bytes: Vec<_> = (0..=255u8).cycle().take(3 * capacity + 1).collect();
        run.upload_parts(&bytes).unwrap();
        let parts: Vec<_> = exec
            .scripts
            .borrow()
            .iter()
            .filter(|s| s.contains(r#"part="$lock/input-"#))
            .cloned()
            .collect();
        assert_eq!(parts.len(), 4);
        for (i, (part, chunk)) in parts.iter().zip(bytes.chunks(capacity)).enumerate() {
            let payload: String = chunk.iter().map(|b| format!("{b:02x}")).collect();
            let empty = run
                .checked_script(&upload_part(2 * i * capacity, ""))
                .unwrap();
            let expected = empty.replace("data=''", &format!("data='{payload}'"));
            assert_eq!(part, &expected);
            let wire = wrapped_command(part).unwrap();
            check_command_patterns(&wire).unwrap();
            assert_eq!(wire.len(), overhead + 2 * chunk.len());
            assert!(wire.len() <= 8192 - 128);
        }
        for part in parts.iter().rev() {
            exec.execute(part).unwrap();
        }
        let joined = run.call(r#"LC_ALL=C; cat "$lock"/input-*.hex"#).unwrap();
        assert_eq!(joined, hex(&bytes));
        run.cleanup(None).unwrap();
    }

    #[test]
    fn every_remote_operation_is_clean_with_long_quoted_paths_and_maximum_fields() {
        // Build real wire arguments, but stop downloads after the first slice.
        // This exercises the largest offsets without a 256 MiB archive.
        struct Audit(RefCell<Vec<usize>>);
        impl Exec for Audit {
            fn execute(&self, script: &str) -> Result<String> {
                let wire = Nyx::new("fixture", "operator").command(script)?;
                let command = wire.get_args().last().unwrap().to_str().unwrap();
                check_command_patterns(command).unwrap();
                let size = command.len();
                assert!(size <= 8192);
                if script.contains("part=\"$lock/input-") {
                    self.0.borrow_mut().push(size);
                } else if script.contains("nohup") {
                    return Ok(i32::MAX.to_string());
                } else if script.contains("echo running") {
                    return Ok("0".into());
                } else if script.contains("wc -c") {
                    return Ok(if script.contains("output.tgz") {
                        format!("{MAX_ARCHIVE}\n{}", "0".repeat(64))
                    } else {
                        format!("{MAX_LOG} {MAX_LOG}")
                    });
                } else if script.contains("tail -c +") || script.contains("base64 < slice") {
                    return failure("Reached slice");
                } else if script.contains("memory_pressure") {
                    return Ok("System-wide memory free percentage: 95%".into());
                }
                Ok(String::new())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        for name in ["binding.json", "context.json"] {
            fs::write(dir.path().join(name), "{}").unwrap();
        }
        let mut prompt = vec![0; 90_000];
        File::open("/dev/urandom")
            .unwrap()
            .read_exact(&mut prompt)
            .unwrap();
        fs::write(dir.path().join("prompt.txt"), STANDARD.encode(prompt)).unwrap();
        let exec = Audit(RefCell::default());
        let run = Run {
            exec: &exec,
            directory: dir.path(),
            root: &format!("~/{}", "operator's shared jobs/".repeat(32)),
            id: &format!("job-Hal-t_Mk.fs-{}", "i".repeat(104)),
            revision: u64::MAX,
            token: &"t".repeat(120),
            cancel: &dir.path().join("stop"),
            interval: Duration::ZERO,
            deadline: monotonic() + Duration::from_secs(60),
        };
        run.reserve().unwrap();
        run.upload().unwrap();
        let sizes = exec.0.borrow();
        assert!(sizes.len() > 15);
        assert!(sizes.iter().any(|n| *n >= UPLOAD_LIMIT - 1));
        assert!(sizes.iter().all(|n| *n <= 8192 - 128));
        let oversized = run
            .launch_script(&["read 'prompt.txt' ".repeat(64)])
            .unwrap();
        assert!(wrapped_command(&oversized).is_err());
        let launch = run
            .launch_script(&[
                "codex".into(),
                "exec".into(),
                "-s".into(),
                "workspace-write".into(),
                "--skip-git-repo-check".into(),
                "-c".into(),
                "approval_policy=\"never\"".into(),
                "-c".into(),
                "sandbox_workspace_write.network_access=true".into(),
                "-c".into(),
                "model_reasoning_effort=xhigh".into(),
                "--json".into(),
                format!(
                    "Read 'prompt.txt' and check the result. {}",
                    "x".repeat(1024)
                ),
            ])
            .unwrap();
        let pid = run.launch(&launch).unwrap();
        assert_eq!(run.poll(pid).unwrap(), 0);
        for success in [true, false] {
            assert_eq!(
                run.download(success).unwrap_err().to_string(),
                "Reached slice"
            );
        }
        assert_eq!(
            run.archive_slice(MAX_ARCHIVE - SLICE)
                .unwrap_err()
                .to_string(),
            "Reached slice"
        );
        run.cleanup(Some(pid)).unwrap();
        run.cleanup(None).unwrap();
        assert_eq!(exec.free_percent().unwrap(), Some(95));
        let mut pool = Pool::new(1, 2, 35).unwrap();
        let step = pool.step(
            0,
            std::iter::once(Candidate {
                id: run.id.into(),
                revision: run.revision,
            }),
            &Default::default(),
            &[],
            || exec.free_percent().unwrap(),
        );
        assert_eq!(step.free, Some(95));
        assert_eq!(step.start, [run.id]);
    }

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
