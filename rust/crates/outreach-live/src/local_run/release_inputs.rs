//! Private, regular Release files in the owned run, separate from the pinned
//! Git checkout and from the result channel. No provider text leaves this port.
use super::transfer::{DECODE_HEX, hex};
use super::{Exec, Result, Run, check_run_active, monotonic, transport};
use crate::{
    credentials::Environment,
    github::{Gh, InputReadError},
};
use outreach_canon::{Value, canonical, parse_unique, sha256};
use outreach_core::{
    inputs_bundle::{CAP, ReleasePlan, SAME_MACHINE_RELEASE_CAP, release_asset_id},
    s,
};
use std::{
    collections::BTreeSet,
    fmt, fs,
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::Path,
    time::{Duration, Instant},
};

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub enum ReleaseFailure {
    BlockedPath,
    Verification,
    Unavailable,
    Transient,
    Transfer(Box<dyn std::error::Error>),
}

impl fmt::Display for ReleaseFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BlockedPath => "Release input path contains a blocked pattern",
            Self::Verification => "Release input verification failed",
            Self::Unavailable => "Release input unavailable",
            Self::Transfer(error) if error.to_string() == transport::BLOCKED_COMMAND_ERROR => {
                transport::BLOCKED_COMMAND_ERROR
            }
            Self::Transfer(error) if !transport::transient(error.as_ref()) => {
                "Release input transfer failed"
            }
            _ => "Release input temporarily unavailable",
        })
    }
}

impl std::error::Error for ReleaseFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transfer(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

fn check_path(input: &Value) -> Result<()> {
    for component in [s(&input["tag"]), s(&input["name"])] {
        transport::check_command_patterns(component).map_err(|_| ReleaseFailure::BlockedPath)?;
    }
    Ok(())
}

// Validate a whole batch before the first request for any member.
pub(super) fn include(plan: &mut ReleasePlan, inputs: &Value, repo: &str) -> Result<()> {
    let added = plan
        .include(inputs, repo)
        .map_err(|_| ReleaseFailure::Verification)?;
    for path in added {
        check_path(&plan.files[&path])?;
    }
    Ok(())
}

fn file_script(input: &Value) -> Result<String> {
    check_path(input)?;
    let tag = hex(s(&input["tag"]).as_bytes());
    let name = hex(s(&input["name"]).as_bytes());
    let sha = s(&input["sha256"]);
    let size = input["bytes"].as_u64().unwrap();
    Ok(format!(
        r#"
tag=$(perl -e 'binmode STDOUT; print pack("H*",shift)' {tag})
name=$(perl -e 'binmode STDOUT; print pack("H*",shift)' {name})
for dir in "$run/assets" "$run/assets/$tag"; do
    test ! -L "$dir"
    test -d "$dir" || mkdir "$dir"
done
dest="$run/assets/$tag/$name"
part="$lock/asset-{sha}.hex"
test ! -L "$dest" && test ! -L "$part" || exit 1
for file in "$dest" "$part"; do
    if test -e "$file"; then
        test -f "$file" && perl -e 'exit((lstat($ARGV[0]))[3] != 1)' "$file" || exit 1
    fi
done
verify() {{
    test -f "$1" && test ! -L "$1" && test "$(wc -c < "$1")" -eq {size} &&
    test "$(shasum -a 256 < "$1" | cut -d ' ' -f 1)" = {sha}
}}
if verify "$dest"; then rm -f "$part"; echo verified; exit 0; fi
"#
    ))
}

// Replaying a successful append after losing its reply is a no-op. A short
// write is detected by the next offset check or by the final digest.
fn append_script(sha: &str, offset: usize, data: &str) -> String {
    format!(
        r#"part="$lock/asset-{sha}.hex"
offset={offset}
data="{data}"
test ! -L "$part" && test -f "$part" || exit 1
length=$(wc -c < "$part")
if test "$length" -eq "$offset"; then
    printf %s "$data" >> "$part"
elif test "$length" -ne "$((offset + ${{#data}}))"; then echo mismatch; fi"#
    )
}

// Both destinations read Releases on the operator machine. Only the remote
// destination needs an exec channel, reservation or worker identity.
struct ReleaseSource<'a> {
    directory: &'a Path,
    cancel: Option<&'a Path>,
    deadline: Instant,
}

const MIN_ASSET_BYTES_PER_SECOND: usize = 256 * 1024;

fn input_deadline(now: Instant, run_deadline: Instant, asset_bytes: Option<usize>) -> Instant {
    let transfer_seconds = asset_bytes
        .unwrap_or(0)
        .div_ceil(MIN_ASSET_BYTES_PER_SECOND);
    run_deadline.min(now + Duration::from_secs(60 + transfer_seconds as u64))
}

impl ReleaseSource<'_> {
    fn input_read(
        &self,
        gh: &mut Gh<Environment>,
        args: &[&str],
        asset_bytes: Option<usize>,
    ) -> Result<Vec<u8>> {
        for delay in [0, 2, 5] {
            if delay > 0 {
                transport::sleep(
                    Duration::from_secs(delay)
                        .min(self.deadline.saturating_duration_since(monotonic())),
                    self.cancel,
                );
            }
            check_run_active(self.deadline, self.cancel)?;
            let end = input_deadline(monotonic(), self.deadline, asset_bytes);
            match gh.input_read(args, end, asset_bytes) {
                Ok(raw) if raw.len() <= asset_bytes.unwrap_or(CAP) => return Ok(raw),
                Ok(_) => return Err(ReleaseFailure::Verification.into()),
                Err(InputReadError::Transient) => continue,
                Err(InputReadError::Unavailable) => return Err(ReleaseFailure::Unavailable.into()),
            }
        }
        Err(ReleaseFailure::Transient.into())
    }

    fn download_release(&self, repo: &str, input: &Value) -> Result<Vec<u8>> {
        let mut gh = Gh {
            repository: repo.into(),
            credentials: Environment,
            temporary_root: self.directory.to_owned(),
            monotonic,
        };
        let tag: String = s(&input["tag"])
            .bytes()
            .map(|b| {
                if b.is_ascii_alphanumeric() || b"._-".contains(&b) {
                    char::from(b).to_string()
                } else {
                    format!("%{b:02X}")
                }
            })
            .collect();
        let path = format!("repos/{repo}/releases/tags/{tag}");
        let listing = self.input_read(&mut gh, &["api", &path], None)?;
        let id = std::str::from_utf8(&listing)
            .ok()
            .and_then(|raw| parse_unique(raw).ok())
            .and_then(|release| release_asset_id(&release, input))
            .ok_or(ReleaseFailure::Verification)?;
        let path = format!("repos/{repo}/releases/assets/{id}");
        // The listing agrees with the plan. Bound the size before using it
        // for both the allocation and the per-attempt transfer allowance.
        let size = input["bytes"]
            .as_u64()
            .filter(|&bytes| bytes <= SAME_MACHINE_RELEASE_CAP as u64)
            .ok_or(ReleaseFailure::Verification)? as usize;
        self.input_read(
            &mut gh,
            &["api", "-H", "Accept: application/octet-stream", &path],
            Some(size),
        )
    }
}

fn verified(input: &Value, raw: &[u8]) -> bool {
    input["bytes"] == raw.len() && sha256(raw) == input["sha256"]
}

fn verified_download(
    input: &Value,
    mut download: impl FnMut() -> Result<Vec<u8>>,
) -> Result<Vec<u8>> {
    for _ in 0..2 {
        match download() {
            Ok(raw) if verified(input, &raw) => return Ok(raw),
            Err(e) if !matches!(e.downcast_ref(), Some(ReleaseFailure::Verification)) => {
                return Err(e);
            }
            _ => (),
        }
    }
    Err(ReleaseFailure::Verification.into())
}

impl<E: Exec> Run<'_, E> {
    fn send_release(&self, encoded: &str, mut offset: usize, sha: &str) -> Result<bool> {
        // Offsets count hex characters. Even a short write ending mid-byte
        // can resume after the encoded prefix has been authenticated.
        let capacity = 2 * self.upload_capacity_bytes(&append_script(sha, usize::MAX, ""))?;
        while offset < encoded.len() {
            let part = &encoded[offset..encoded.len().min(offset + capacity)];
            if !self
                .call(&append_script(sha, offset, part))?
                .trim()
                .is_empty()
            {
                return Ok(false);
            }
            offset += part.len();
        }
        Ok(true)
    }

    fn release_file(
        &self,
        input: &Value,
        download: impl FnMut() -> Result<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>> {
        let setup = file_script(input)?;
        let probe = self.call(&format!(
            r#"{setup}
if test -s "$part"; then wc -c < "$part"; shasum -a 256 < "$part"; else echo empty; fi"#
        ))?;
        if probe.trim() == "verified" {
            return Ok(None);
        }
        let sha = s(&input["sha256"]);
        let raw = verified_download(input, download)?;
        let encoded = hex(&raw);
        let mut fields = probe.split_whitespace();
        let mut offset = fields
            .next()
            .and_then(|n| n.parse().ok())
            .filter(|&n| {
                n <= encoded.len()
                    && fields.next() == Some(sha256(&encoded.as_bytes()[..n]).as_str())
            })
            .unwrap_or(0);
        for _ in 0..2 {
            if offset == 0 {
                self.checked(&format!(
                    r#"part="$lock/asset-{sha}.hex"
rm -f "$part"
set -C
: > "$part""#
                ))?;
            }
            if self.send_release(&encoded, offset, sha)? {
                let answer = self.call(&format!(
                    r#"{setup}
tmp=$(mktemp "$lock/decoded.XXXXXXXX")
if {DECODE_HEX} < "$part" > "$tmp" && verify "$tmp"; then
    mv -f "$tmp" "$dest"
    rm -f "$part"
    echo verified
else
    rm -f "$tmp"
    echo mismatch
fi"#
                ))?;
                if answer.trim() == "verified" {
                    return Ok(Some(raw));
                }
            }
            offset = 0;
        }
        Err(ReleaseFailure::Verification.into())
    }

    pub(super) fn stage_releases(&self, repo: &str, plan: ReleasePlan) -> Result<usize> {
        let source = ReleaseSource {
            directory: self.directory,
            cancel: Some(self.cancel),
            deadline: self.deadline,
        };
        source.stage(repo, plan, |input| {
            self.release_file(input, || source.download_release(repo, input))
        })
    }
}

/// Called in the private run directory while the operator holds the task lock.
pub fn stage_local_inputs(
    directory: &Path,
    repo: &str,
    inputs: &Value,
    cancel: Option<&Path>,
    deadline: Instant,
) -> Result<usize> {
    let source = ReleaseSource {
        directory,
        cancel,
        deadline,
    };
    source.stage_local(repo, inputs, |input| source.download_release(repo, input))
}

// ReleasePlan has already validated both literal path components. Inspect
// each existing entry without following links, including dangling symlinks.
fn local_file(
    directory: &Path,
    input: &Value,
    download: impl FnMut() -> Result<Vec<u8>>,
) -> Result<Vec<u8>> {
    let assets = directory.join("assets");
    let tag = assets.join(s(&input["tag"]));
    for dir in [&assets, &tag] {
        match dir.symlink_metadata() {
            Ok(meta) if meta.is_dir() => (),
            Ok(_) => return Err(ReleaseFailure::Verification.into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::DirBuilder::new().mode(0o700).create(dir)?;
            }
            Err(e) => return Err(e.into()),
        }
    }
    let path = tag.join(s(&input["name"]));
    match path.symlink_metadata() {
        Ok(meta) if !meta.is_file() || meta.nlink() != 1 => {
            return Err(ReleaseFailure::Verification.into());
        }
        Ok(meta) if input["bytes"] == meta.len() => {
            let mut raw = Vec::new();
            fs::File::open(&path)?
                .take(meta.len() + 1)
                .read_to_end(&mut raw)?;
            if verified(input, &raw) {
                return Ok(raw);
            }
        }
        Ok(_) => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    let raw = verified_download(input, download)?;
    let mut tmp = tempfile::NamedTempFile::new_in(tag)?;
    tmp.write_all(&raw)?;
    tmp.persist(path)?;
    Ok(raw)
}

impl ReleaseSource<'_> {
    fn stage_local(
        &self,
        repo: &str,
        inputs: &Value,
        mut download: impl FnMut(&Value) -> Result<Vec<u8>>,
    ) -> Result<usize> {
        let mut plan = ReleasePlan::same_machine();
        include(&mut plan, inputs, repo)?;
        if plan.files.is_empty() {
            return Ok(plan.over_cap());
        }
        self.stage(repo, plan, |input| {
            local_file(self.directory, input, || download(input)).map(Some)
        })
    }

    fn stage(
        &self,
        repo: &str,
        plan: ReleasePlan,
        install: impl FnMut(&Value) -> Result<Option<Vec<u8>>>,
    ) -> Result<usize> {
        check_run_active(self.deadline, self.cancel).map_err(ReleaseFailure::Transfer)?;
        let result = self.install_plan(repo, plan, install);
        // A final GitHub read or remote call can exhaust the run deadline
        // without another retry to check it. Only call timeouts are transient.
        check_run_active(self.deadline, self.cancel).map_err(ReleaseFailure::Transfer)?;
        result.map_err(|e| {
            if e.is::<ReleaseFailure>() {
                e
            } else {
                Box::new(ReleaseFailure::Transfer(e))
            }
        })
    }

    fn install_plan(
        &self,
        repo: &str,
        mut plan: ReleasePlan,
        mut install: impl FnMut(&Value) -> Result<Option<Vec<u8>>>,
    ) -> Result<usize> {
        if repo.split('/').count() != 2 || !repo.split('/').all(super::safe_id) {
            return Err(ReleaseFailure::Unavailable.into());
        }
        // Expand only authenticated JSON stubs. Nested Release descriptors
        // go through the same scoped selection and conflict checks.
        let mut expanded = BTreeSet::new();
        while let Some(path) = plan.offloads.pop_first() {
            if !expanded.insert(path.clone()) {
                continue;
            }
            let input = &plan.files[&path];
            let raw = match install(input)? {
                Some(bytes) => bytes,
                // A remote worker may already have a verified copy. Read
                // the original again to expand it on the operator machine.
                None => verified_download(input, || self.download_release(repo, input))?,
            };
            let nested = std::str::from_utf8(&raw)
                .ok()
                .and_then(|text| parse_unique(text).ok())
                .ok_or(ReleaseFailure::Verification)?;
            include(&mut plan, &nested, repo)?;
        }
        for (path, input) in &plan.files {
            if !expanded.contains(path) {
                install(input)?;
            }
        }
        let count = plan.over_cap();
        let assets = canonical(&Value::Array(plan.files.into_values().collect()))?;
        let path = self.directory.join("prompt.txt");
        if !path.symlink_metadata()?.is_file() {
            return Err(ReleaseFailure::Verification.into());
        }
        let text = fs::read_to_string(&path)?;
        let marker = "PRE-STAGED RELEASE INPUTS\n";
        let (before, rest) = text
            .split_once(marker)
            .ok_or(ReleaseFailure::Verification)?;
        let (_, after) = rest.split_once('\n').ok_or(ReleaseFailure::Verification)?;
        let mut tmp = tempfile::NamedTempFile::new_in(self.directory)?;
        write!(tmp, "{before}{marker}{assets}\n{after}")?;
        tmp.persist(path)?;
        Ok(count)
    }
}
