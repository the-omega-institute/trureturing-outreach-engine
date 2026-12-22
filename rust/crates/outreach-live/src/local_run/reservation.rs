//! The private workspace, never remote output, supplies the original owner.
//! All updates take place under the operator's per-task flock.
use super::{CleanupUnconfirmed, Exec, Result, Run, failure, monotonic, safe_id, wall_time};
use outreach_canon::{CanonValue, SerializeOptions, Value, dumps, sha256};
use outreach_core::{object, string};
use std::{
    fs,
    io::{self, Write},
    path::Path,
    time::Duration,
};

pub const RESERVATION: &str = "remote-reservation.json";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovered {
    Running,
    Collected,
    Cleaned,
}

pub struct Reservation {
    pub id: String,
    pub revision: u64,
    pub owner: String,
    pub target: String,
    binding: String,
    // Set only during the replayable Release upload, cleared durably before
    // any prompt upload or launch. Legacy handles always follow normal recovery.
    pub(super) staging: Option<String>,
    pub pid: Option<u32>,
    pub expires: Duration,
    pub cleanup: bool,
    pub failure_counted: bool,
    pub pending_since: Option<Duration>,
    pub retry_at: Option<Duration>,
}

pub(super) fn binding_digest(directory: &Path) -> Result<String> {
    let path = directory.join("binding.json");
    if !path.symlink_metadata()?.is_file() {
        return failure("Invalid local binding");
    }
    Ok(sha256(&fs::read(path)?))
}

impl Reservation {
    pub(super) fn create(run: &Run<'_, impl Exec>) -> Result<Self> {
        let record = Self {
            id: run.id.into(),
            revision: run.revision,
            owner: run.token.into(),
            target: run.exec.target(run.root),
            binding: binding_digest(run.directory)?,
            staging: None,
            pid: None,
            expires: wall_time() + run.deadline.saturating_duration_since(monotonic()),
            cleanup: false,
            failure_counted: false,
            pending_since: None,
            retry_at: None,
        };
        record.write(run.directory, true)?;
        Ok(record)
    }

    pub fn load(directory: &Path) -> Result<Option<Self>> {
        let path = directory.join(RESERVATION);
        match path.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Ok(meta) if meta.is_file() && meta.len() <= 4096 && !directory.is_symlink() => (),
            _ => return failure("Unsafe remote reservation"),
        }
        let value = CanonValue::parse(&fs::read_to_string(path)?)?.into_value();
        let field = |key: &str| {
            value[key]
                .as_str()
                .filter(|s| safe_id(s))
                .map(str::to_owned)
                .ok_or("Invalid reservation field")
        };
        let stamp = |key: &str| {
            value[key]
                .as_u64()
                .map(Duration::from_millis)
                .ok_or("Invalid reservation time")
        };
        Ok(Some(Self {
            id: field("task_id")?,
            revision: value["task_revision"]
                .as_u64()
                .filter(|n| *n > 0)
                .ok_or("Invalid reservation revision")?,
            owner: field("owner")?,
            target: field("target_sha256")?,
            binding: field("binding_sha256")?,
            staging: value["staging_sha256"]
                .as_str()
                .filter(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
                .map(str::to_owned),
            pid: if value["pid"].is_null() {
                None
            } else {
                Some(
                    value["pid"]
                        .as_u64()
                        .filter(|n| (2..=i32::MAX as u64).contains(n))
                        .ok_or("Invalid reservation PID")? as u32,
                )
            },
            expires: stamp("expires_ms")?,
            cleanup: value["cleanup"]
                .as_bool()
                .ok_or("Invalid reservation phase")?,
            // Legacy pending handles already went through failure reporting.
            failure_counted: match value.get("failure_counted") {
                Some(v) => v.as_bool().ok_or("Invalid reservation accounting")?,
                None => !value["pending_ms"].is_null(),
            },
            pending_since: if value["pending_ms"].is_null() {
                None
            } else {
                Some(stamp("pending_ms")?)
            },
            retry_at: if value["retry_ms"].is_null() {
                None
            } else {
                Some(stamp("retry_ms")?)
            },
        }))
    }

    pub fn resumable(&self, directory: &Path, target: &str, current: &Value) -> bool {
        self.staging.is_some()
            && self.target == target
            && self.pid.is_none()
            && !self.cleanup
            && self.pending_since.is_none()
            && self.expires > wall_time()
            && current["task_revision"] == self.revision
            && current["request_hash"].is_string()
            && directory
                .join("result.json")
                .symlink_metadata()
                .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
            && binding_digest(directory).is_ok_and(|digest| digest == self.binding)
            && fs::read_to_string(directory.join("binding.json"))
                .ok()
                .and_then(|raw| CanonValue::parse(&raw).ok())
                .is_some_and(|v| {
                    let b = v.into_value();
                    b["task_id"] == self.id
                        && b["task_revision"] == self.revision
                        && b["request_hash"] == current["request_hash"]
                })
    }

    fn write(&self, directory: &Path, new: bool) -> Result<()> {
        let value = object([
            ("task_id", string(&self.id)),
            ("task_revision", Value::from(self.revision)),
            ("owner", string(&self.owner)),
            ("target_sha256", string(&self.target)),
            ("binding_sha256", string(&self.binding)),
            (
                "staging_sha256",
                self.staging.as_ref().map_or(Value::Null, string),
            ),
            ("pid", self.pid.map_or(Value::Null, Value::from)),
            (
                "expires_ms",
                Value::from(u64::try_from(self.expires.as_millis())?),
            ),
            ("cleanup", Value::Bool(self.cleanup)),
            ("failure_counted", Value::Bool(self.failure_counted)),
            (
                "pending_ms",
                self.pending_since
                    .map_or(Value::Null, |t| Value::from(t.as_millis() as u64)),
            ),
            (
                "retry_ms",
                self.retry_at.map_or(Value::Null, |t| {
                    Value::from(u64::try_from(t.as_millis()).unwrap_or(u64::MAX))
                }),
            ),
        ]);
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        writeln!(file, "{}", dumps(&value, SerializeOptions::default())?)?;
        file.as_file().sync_all()?;
        let path = directory.join(RESERVATION);
        if new {
            file.persist_noclobber(path)?;
        } else {
            file.persist(path)?;
        }
        Ok(())
    }

    pub(super) fn save(&self, directory: &Path) -> Result<()> {
        self.write(directory, false)
    }

    /// The caller holds the task flock and has installed the attempt marker.
    pub fn mark_counted(&mut self, directory: &Path) -> Result<()> {
        self.failure_counted = true;
        self.save(directory)
    }

    pub(super) fn clear(&self, directory: &Path) -> Result<()> {
        fs::remove_file(directory.join(RESERVATION))?;
        Ok(())
    }

    pub(super) fn pending(
        &mut self,
        directory: &Path,
        cause: Box<dyn std::error::Error>,
    ) -> Box<dyn std::error::Error> {
        self.pending_since.get_or_insert_with(wall_time);
        self.defer(cause.as_ref());
        // A failed diagnostic update cannot remove the original owner record.
        let _ = self.save(directory);
        if cause.is::<CleanupUnconfirmed>() {
            cause
        } else {
            Box::new(CleanupUnconfirmed {
                cause: Some(cause),
                ..Default::default()
            })
        }
    }

    fn defer(&mut self, error: &(dyn std::error::Error + 'static)) {
        if let Some(delay) = error
            .downcast_ref::<super::NyxRejection>()
            .or_else(|| error.source()?.downcast_ref())
            .and_then(|e| e.retry_after)
        {
            self.retry_at = self.retry_at.max(Some(
                wall_time() + delay.min(super::transport::MAX_RETRY_AFTER),
            ));
        }
    }
}

impl<E: Exec> Run<'_, E> {
    /// A scheduler sweep observes a running worker once. A standalone
    /// caller polls the same PID through the original execution deadline.
    pub fn recover(
        &self,
        record: &mut Reservation,
        obsolete: bool,
        poll: bool,
    ) -> Result<Recovered> {
        if self.id != record.id
            || self.revision != record.revision
            || self.token != record.owner
            || self.exec.target(self.root) != record.target
        {
            return failure("Remote task is already reserved");
        }
        if let Some(at) = record.retry_at {
            let delay = at.saturating_sub(wall_time());
            if !delay.is_zero() {
                if !poll || delay >= self.deadline.saturating_duration_since(monotonic()) {
                    return Err(CleanupUnconfirmed::default().into());
                }
                super::wait(self.cancel, delay);
                self.check_active()?;
            }
            // A failed probe saves either a new hint or no hint. A crash
            // before that save leaves the original retry time in place.
            record.retry_at = None;
        }
        let outcome = self.recover_owned(record, obsolete, poll);
        // A sweep deadline is only a probe budget. A standalone poll uses
        // the original job deadline and owes the worker a safety stop.
        if poll
            && !record.cleanup
            && outcome.is_err()
            && let Err(expired) = self.check_active()
        {
            return self.finish(record, Err(expired));
        }
        if outcome.is_err() && self.directory.join(RESERVATION).exists() {
            return outcome.map_err(|e| record.pending(self.directory, e));
        }
        outcome
    }

    fn recover_owned(
        &self,
        record: &mut Reservation,
        obsolete: bool,
        poll: bool,
    ) -> Result<Recovered> {
        // A local I/O failure does not establish a mismatch. Keep the only
        // remote copy until the binding can be checked.
        let matches = !obsolete && binding_digest(self.directory)? == record.binding;
        let result = self.directory.join("result.json");
        let installed = matches && result.symlink_metadata().is_ok_and(|m| m.is_file());
        if record.cleanup || !matches || installed {
            self.finish(record, Ok(()))?;
            return Ok(if installed {
                Recovered::Collected
            } else {
                Recovered::Cleaned
            });
        }
        let response = self.request(&format!(
            r#"{}
if test ! -e "$lock" && test ! -L "$lock"; then
    if test -e "$run" || test -L "$run"; then echo orphan; else echo absent; fi
    exit 0
fi
test -d "$lock" && test ! -L "$lock" && test ! -L "$lock/owner" &&
    test "$(cat "$lock/owner")" = "$owner" || {{ echo foreign; exit 0; }}
if test ! -e "$run" && test ! -L "$run"; then echo incomplete; exit 0; fi
test ! -L "$lock/identity" && test -s "$lock/identity" &&
    test "$(run_identity)" = "$(cat "$lock/identity")" || {{ echo missing-identity; exit 0; }}
cd "$run"
if test ! -f binding.json || test -L binding.json; then echo stale; exit 0; fi
digest=$(shasum -a 256 < binding.json)
if test "${{digest%% *}}" != {}; then echo stale; exit 0; fi
if test -f "$lock/stopping"; then echo stopping; exit 0; fi
if test ! -f "$lock/pid"; then echo incomplete; exit 0; fi
test ! -L "$lock/pid" && test ! -L pid || exit 1
pid=$(cat "$lock/pid")
case "$pid" in ''|0*|*[!0-9]*) exit 1;; esac
test "$pid" -gt 1 && test "$pid" -le 2147483647 && test "$pid" = "$(cat pid)" || exit 1
if test -f exit.status; then
    test ! -L exit.status
    rc=$(cat exit.status)
    if test -f "$lock/status"; then test "$rc" = "$(cat "$lock/status")"; fi
    if test "$rc" = 0 && test -f result.json && test ! -L result.json; then echo "complete $pid"
    else echo "failed $pid"; fi
elif kill -0 "$pid" 2>/dev/null && owns_worker && test "$(ps -p "$pid" -o pgid= | tr -d ' ')" = "$pid"; then echo "active $pid"
else echo dead; fi"#,
            self.paths()?, super::quote(&record.binding)
        ))?;
        match response.trim() {
            "absent" => {
                record.clear(self.directory)?;
                return Ok(Recovered::Cleaned);
            }
            "stale" | "incomplete" | "stopping" => {
                self.finish(record, Ok(()))?;
                return Ok(Recovered::Cleaned);
            }
            marker => {
                if let Some(reason) = super::permanent(marker) {
                    return Err(self.unconfirmed(reason).into());
                }
            }
        }
        let (state, raw) = response
            .trim()
            .split_once(' ')
            .ok_or("Invalid remote reservation")?;
        let pid: u32 = raw.parse()?;
        if !(2..=i32::MAX as u32).contains(&pid)
            || record.pid.is_some_and(|expected| expected != pid)
        {
            return failure("Invalid remote PID");
        }
        if record.pid.is_none() {
            record.pid = Some(pid);
            record.save(self.directory)?;
        }
        let success = match state {
            "complete" => true,
            "failed" => false,
            "active" if wall_time() >= record.expires => {
                return self.finish(record, failure("Remote Codex timed out"));
            }
            "active" if !poll => {
                if record.pending_since.take().is_some() {
                    record.retry_at = None;
                    record.save(self.directory)?;
                }
                return Ok(Recovered::Running);
            }
            "active" => self.poll(pid)? == 0,
            _ => return failure("Invalid remote reservation"),
        };
        if !success {
            let _ = self.download(false);
            return self.finish(
                record,
                failure("Remote Codex failed; inspect private run logs"),
            );
        }
        // A crash between the deliverables and result renames can leave a
        // partial local install. Move it aside only after verifying the run.
        let partial = self.directory.join("deliverables");
        if partial.is_symlink() || partial.try_exists()? {
            let backup = tempfile::Builder::new()
                .prefix("partial-")
                .tempdir_in(self.directory)?
                .keep();
            fs::rename(partial, backup.join("deliverables"))?;
        }
        self.download(true)?;
        self.finish(record, Ok(()))?;
        Ok(Recovered::Collected)
    }

    pub(super) fn finish<T>(&self, record: &mut Reservation, result: Result<T>) -> Result<T> {
        record.cleanup = true;
        record.pending_since.get_or_insert_with(wall_time);
        record.save(self.directory)?;
        if let Err(mut cleanup) = self.cleanup(record.pid) {
            record.defer(cleanup.as_ref());
            if let Err(primary) = result
                && let Some(unconfirmed) = cleanup.downcast_mut::<CleanupUnconfirmed>()
            {
                unconfirmed.cause = Some(primary);
            }
            return Err(record.pending(self.directory, cleanup));
        }
        record.clear(self.directory)?;
        result
    }
}
