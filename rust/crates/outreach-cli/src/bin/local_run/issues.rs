//! Read-only inventory and revision-specific, owner-only cleanup diagnostics.
use super::*;
use outreach_live::local_run::{FOREIGN, ORPHAN, PERMANENT};
use std::collections::BTreeMap;

pub const EXPIRED: &str = "Remote cleanup grace period expired";
pub const MISSING: &str = "Missing local reservation";
const INVALID: &str = "Invalid local reservation";
const DIFFERENT: &str = "Different remote service, principal or root";

pub fn path(dir: &Path, revision: u64) -> PathBuf {
    dir.join(format!("quarantine-r{revision}.json"))
}

fn run(task: &Candidate) -> String {
    format!("{}-r{}", task.id, task.revision)
}

pub fn quarantine(dir: &Path, task: &Candidate, cancel: &Path, reason: &'static str) -> Result<()> {
    let mut fields = object([
        ("stage", string("cleanup")),
        ("exception_class", string("CleanupUnconfirmed")),
        ("message", string(reason)),
        ("run", string(run(task))),
        (
            "session",
            string(sha256(cancel.as_os_str().as_encoded_bytes())),
        ),
    ]);
    // Keep the original attempt (including any provider diagnosis) intact.
    // The quarantine itself is never a numbered attempt.
    if let Ok(Some(saved)) = Reservation::load(dir)
        && saved.revision == task.revision
        && saved.id == task.id
    {
        fields["target_sha256"] = string(saved.target);
    }
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    writeln!(file, "{}", dumps(&fields, SerializeOptions::default())?)?;
    file.persist(path(dir, task.revision))?;
    Ok(())
}

pub fn observe(
    dir: &Path,
    task: &Candidate,
    cancel: &Path,
    error: Option<&(dyn std::error::Error + 'static)>,
) {
    if let Some(reason) = error
        .and_then(|e| e.downcast_ref::<CleanupUnconfirmed>())
        .and_then(CleanupUnconfirmed::reason)
    {
        let _ = quarantine(dir, task, cancel, reason);
    } else if error.is_none() || !dir.join(RESERVATION).exists() {
        let _ = fs::remove_file(path(dir, task.revision));
    }
}

fn read_marker(file: &Path) -> Option<(Value, &'static str)> {
    let meta = file.symlink_metadata().ok()?;
    if !meta.is_file() || meta.len() > 4096 {
        return None;
    }
    let data = CanonValue::parse(&fs::read_to_string(file).ok()?)
        .ok()?
        .into_value();
    let reason = PERMANENT
        .iter()
        .map(|&(_, reason)| reason)
        .chain([EXPIRED, MISSING])
        .find(|r| data["message"] == *r)?;
    Some((data, reason))
}

pub fn orphan(dir: &Path, revision: u64) -> bool {
    read_marker(&path(dir, revision)).is_some_and(|(_, reason)| reason == ORPHAN)
}

#[derive(Default)]
pub struct Inventory {
    pub owned: Vec<Reservation>,
    pub blocked: BTreeSet<Candidate>,
    pub unresolved: BTreeMap<String, &'static str>,
}

impl Inventory {
    pub fn summary(&self) -> Vec<Value> {
        self.unresolved
            .iter()
            .map(|(name, reason)| object([("run", string(name)), ("reason", string(*reason))]))
            .collect()
    }

    pub fn block(&mut self, task: Candidate, reason: &'static str) {
        self.unresolved.insert(run(&task), reason);
        self.blocked.insert(task);
    }
}

// A new pool session may recheck saved ownership, or repeat preflight
// after an operator has removed an orphan. A listing never changes files.
pub fn scan(runs: &Path, target: &str, session: Option<(&Path, &Value)>) -> Result<Inventory> {
    let mut found = Inventory::default();
    if !runs.try_exists()? {
        return Ok(found);
    }
    let session = session.map(|(p, current)| (sha256(p.as_os_str().as_encoded_bytes()), current));
    for entry in runs.read_dir()? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let id = entry.file_name().to_string_lossy().into_owned();
        let dir = entry.path();
        let saved = match Reservation::load(&dir) {
            Ok(None) => None,
            Ok(Some(saved)) if saved.id == id => {
                if !target.is_empty() && saved.target != target {
                    found
                        .unresolved
                        .insert(format!("{id}-r{}", saved.revision), DIFFERENT);
                    continue;
                }
                Some(saved)
            }
            _ => {
                found
                    .unresolved
                    .insert(if safe_id(&id) { id } else { "unknown".into() }, INVALID);
                continue;
            }
        };
        if !safe_id(&id) {
            continue;
        }
        for file in dir.read_dir()? {
            let file = file?;
            let name = file.file_name();
            let Some(revision) = name
                .to_str()
                .and_then(|s| s.strip_prefix("quarantine-r"))
                .and_then(|s| s.strip_suffix(".json"))
                .and_then(|s| s.parse::<u64>().ok())
            else {
                continue;
            };
            let task = Candidate {
                id: id.clone(),
                revision,
            };
            let Some((fields, reason)) = read_marker(&file.path()) else {
                found.block(task, "Invalid quarantine diagnostic");
                continue;
            };
            let handle = saved.as_ref().is_some_and(|r| r.revision == revision);
            // Only the same revision can repeat an ownerless preflight.
            // Its successor cannot establish what happened to the old lock.
            let recheck = session.as_ref().is_some_and(|(s, current)| {
                fields["session"] != *s
                    && (handle
                        || (matches!(reason, ORPHAN | FOREIGN)
                            && fields["target_sha256"].is_null()
                            && current[&id]["task_revision"] == revision))
            });
            if !recheck {
                found.block(task, reason);
            }
        }
        if let Some(saved) = saved {
            if session.is_none() && unlocked(&dir) {
                found
                    .unresolved
                    .entry(format!("{id}-r{}", saved.revision))
                    .or_insert("Remote cleanup pending");
            }
            found.owned.push(saved);
        }
    }
    Ok(found)
}
