use crate::{
    Cma, Error, ProblemKind, Result,
    client::{encode, id},
    transport::{Credentials, TimePort, Transport},
};
use base64::Engine;
use outreach_canon::sha256;
use outreach_core::{cma::Artifact, s};
use std::time::Duration;

impl<T: Transport, C: Credentials, P: TimePort> Cma<T, C, P> {
    /// Resolve the actual Agent worktree once. The workers share only this
    /// immutable observation; every file still verifies its own exact receipt.
    pub fn read_artifacts(&self, agent: &str, artifacts: &[Artifact]) -> Result<Vec<Vec<u8>>> {
        id(agent)?;
        if artifacts.len() > 100 {
            return Err(Error::invalid("Too many task artifacts"));
        }
        for a in artifacts {
            validate(a)?;
        }
        if artifacts.is_empty() {
            return Ok(vec![]);
        }
        let agent_record = self.get(&format!("/api/v1/agents/{agent}"))?;
        let worktree = s(&agent_record["worktree"]["path"]);
        let root = worktree_root(worktree)?;
        // A fixed number of workers pull consecutive indices. Completion order
        // never changes result order and no partial success escapes a failure.
        let next = std::sync::atomic::AtomicUsize::new(0);
        let mut completed = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for _ in 0..self.config.file_workers.min(artifacts.len()) {
                let next = &next;
                let root = &root;
                workers.push(scope.spawn(move || {
                    let mut done = Vec::new();
                    loop {
                        let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(a) = artifacts.get(index) else { break };
                        done.push((index, self.read_file(agent, root, a)));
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
    fn read_file(&self, agent: &str, root: &str, a: &Artifact) -> Result<Vec<u8>> {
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
                    if self.time.remaining().is_some_and(|left| left <= delay) {
                        return Err(e);
                    }
                    self.time.sleep(delay);
                    attempt += 1;
                }
                // Preserve the code so the coordinator can request its one
                // repair turn on this same Agent. Never recreate the Agent.
                Err(e) => return Err(e),
            }
        };
        let raw = decode_python_base64(s(&record["content_base64"]))?;
        if record["path"] != path
            || raw.len() as u64 != a.bytes
            || record["size_bytes"].as_u64() != Some(a.bytes)
            || sha256(&raw) != a.sha256
            || record["sha256"] != a.sha256
        {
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
