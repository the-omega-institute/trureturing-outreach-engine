use crate::{
    Cma, Error, ProblemKind, Result,
    client::{encode, id},
    transport::{Credentials, TimePort, Transport},
};
use base64::Engine;
use outreach_canon::sha256;
use outreach_core::{cma::Artifact, s};
use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};

/// Bound retained result bytes across the entire batch, not just each file.
/// The future filesystem sink can lift this while writing each verified file.
pub const MAX_ARTIFACT_BATCH_BYTES: u64 = 30 * 1024 * 1024;

impl<T: Transport, C: Credentials, P: TimePort> Cma<T, C, P> {
    /// Resolve the actual Agent worktree once. Reads are sequential by default;
    /// all workers share an abort and every file verifies its exact receipt.
    pub fn read_artifacts(&self, agent: &str, artifacts: &[Artifact]) -> Result<Vec<Vec<u8>>> {
        self.read_artifacts_for_collection(agent, artifacts)
            .map_err(|mut e| {
                // Retain the existing standalone file API's error classification.
                if e.kind == ProblemKind::FileDeferred {
                    e.kind = ProblemKind::FileCapacity;
                }
                e
            })
    }
    pub(crate) fn read_artifacts_for_collection(
        &self,
        agent: &str,
        artifacts: &[Artifact],
    ) -> Result<Vec<Vec<u8>>> {
        id(agent)?;
        if artifacts.len() > 100 {
            return Err(Error::invalid("Too many task artifacts"));
        }
        let mut total = 0u64;
        for a in artifacts {
            validate(a)?;
            total = total
                .checked_add(a.bytes)
                .filter(|n| *n <= MAX_ARTIFACT_BATCH_BYTES)
                .ok_or_else(|| Error::invalid("Agent artifact batch exceeds byte limit"))?;
        }
        if artifacts.is_empty() {
            return Ok(vec![]);
        }
        let _batch = self
            .artifact_reads
            .lock()
            .map_err(|_| Error::invalid("CMA artifact reader failed"))?;
        let agent_record = self.get(&format!("/api/v1/agents/{agent}"))?;
        let worktree = s(&agent_record["worktree"]["path"]);
        let root = worktree_root(worktree)?;
        // A fixed number of workers pull consecutive indices. Completion order
        // never changes result order and no partial success escapes a failure.
        let next = AtomicUsize::new(0);
        let abort = AtomicBool::new(false);
        let mut completed = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for _ in 0..self.config.file_workers.min(artifacts.len()) {
                let next = &next;
                let abort = &abort;
                let root = &root;
                workers.push(scope.spawn(move || {
                    let mut done = Vec::new();
                    loop {
                        if abort.load(Ordering::SeqCst) {
                            break;
                        }
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(a) = artifacts.get(index) else { break };
                        if abort.load(Ordering::SeqCst) {
                            break;
                        }
                        let read = self.read_file(agent, root, a, abort);
                        let failed = read.is_err();
                        if failed {
                            abort.store(true, Ordering::SeqCst);
                        }
                        done.push((index, read));
                        if failed {
                            break;
                        }
                    }
                    done
                }));
            }
            let mut done = Vec::new();
            for worker in workers {
                done.extend(
                    worker
                        .join()
                        .map_err(|_| Error::invalid("CMA file worker failed"))?,
                );
            }
            Ok::<_, Error>(done)
        })?;
        completed.sort_by_key(|(i, _)| *i);
        completed.into_iter().map(|(_, r)| r).collect()
    }
    fn read_file(
        &self,
        agent: &str,
        root: &str,
        a: &Artifact,
        abort: &AtomicBool,
    ) -> Result<Vec<u8>> {
        let path = if root == "." {
            a.path.clone()
        } else {
            format!("{root}/{}", a.path)
        };
        let url = format!(
            "/api/v1/agents/{agent}/files/content?path={}&max_bytes={}",
            encode(&path),
            a.bytes
        );
        let mut attempt = 0;
        let record = loop {
            match self.get(&url) {
                Ok(v) => break v,
                Err(e) if e.kind == ProblemKind::FileCapacity && attempt < 2 => {
                    let delay = Duration::from_secs([3, 10][attempt]);
                    if abort.load(Ordering::SeqCst) {
                        return Err(e);
                    }
                    if self
                        .time
                        .file_start_remaining()
                        .is_some_and(|left| left <= delay)
                    {
                        let mut deferred = e;
                        deferred.kind = ProblemKind::FileDeferred;
                        return Err(deferred);
                    }
                    self.time.sleep(delay);
                    if abort.load(Ordering::SeqCst) {
                        return Err(e);
                    }
                    attempt += 1;
                }
                // Preserve the code so the coordinator can request its one
                // repair turn on this same Agent. Never recreate the Agent.
                Err(e) => return Err(e),
            }
        };
        // Reject inflated receipts before allocating decoded bytes. Together
        // with the batch sum and wire cap this bounds retained memory even for
        // a provider response that ignores max_bytes.
        let encoded = s(&record["content_base64"]);
        if record["path"] != path
            || record["size_bytes"].as_u64() != Some(a.bytes)
            || record["sha256"] != a.sha256
            || encoded.len() as u64 != a.bytes.div_ceil(3) * 4
        {
            return Err(Error::invalid("Agent artifact readback mismatch"));
        }
        let raw = decode_python_base64(encoded)?;
        if raw.len() as u64 != a.bytes || sha256(&raw) != a.sha256 {
            return Err(Error::invalid("Agent artifact readback mismatch"));
        }
        Ok(raw)
    }
}
fn validate(a: &Artifact) -> Result<()> {
    if a.path.is_empty()
        || a.path.starts_with('/')
        || a.path.split('/').any(|p| ["", ".", ".."].contains(&p))
        || !(1..=30 * 1024 * 1024).contains(&a.bytes)
    {
        return Err(Error::invalid("Invalid Agent artifact path or size"));
    }
    Ok(())
}
fn worktree_root(path: &str) -> Result<String> {
    if !path.starts_with('/') || path.split('/').any(|p| p == "..") {
        return Err(Error::invalid("Invalid Agent worktree"));
    }
    let parts = path
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect::<Vec<_>>();
    if parts.first() != Some(&"home") {
        return Err(Error::invalid("Agent worktree is outside /home"));
    }
    if parts.len() == 1 {
        Ok(".".into())
    } else {
        Ok(parts[1..].join("/"))
    }
}
fn decode_python_base64(encoded: &str) -> Result<Vec<u8>> {
    // CPython 3.12 b64decode(validate=True) requires exact padding and
    // alphabet data, while allowing nonzero pad bits.
    use base64::{
        alphabet,
        engine::{
            DecodePaddingMode,
            general_purpose::{GeneralPurpose, GeneralPurposeConfig},
        },
    };
    let decoder = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true)
            .with_decode_padding_mode(DecodePaddingMode::RequireCanonical),
    );
    decoder
        .decode(encoded)
        .map_err(|_| Error::invalid("Invalid Agent artifact base64"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_base64_matches_python_padding_and_nonzero_pad_bits() {
        for (text, expected) in [
            ("YQ==", b"a".as_slice()),
            ("YR==", b"a".as_slice()),
            ("YWI=", b"ab".as_slice()),
            ("YWJj", b"abc".as_slice()),
        ] {
            assert_eq!(decode_python_base64(text).unwrap(), expected);
        }
        for text in [
            "=", "====", "YWJj===", "YQ=", "YQ===", "YQ==x", "Y WJj", "YWJj$", "Y",
        ] {
            assert!(decode_python_base64(text).is_err(), "{text}");
        }
    }
}
