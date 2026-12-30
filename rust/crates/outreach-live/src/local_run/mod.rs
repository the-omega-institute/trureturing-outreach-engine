//! Only the Codex invocation crosses this port. The ledger, signing key and
//! publication clients are deliberately absent from its inputs.
mod release_inputs;
pub use release_inputs::{ReleaseFailure, stage_local_inputs};
mod reservation;
pub use reservation::{RESERVATION, Recovered, Reservation};
#[cfg(test)]
mod tests;
mod transfer;
pub use transfer::{MAX_REPAIR_BYTES, read_repair_member, repair_members};
mod transport;
use outreach_canon::{Value, digest};
use outreach_core::inputs_bundle::ReleasePlan;
use std::{
    fmt, fs, io,
    path::Path,
    thread,
    time::{Duration, Instant},
};
pub use transport::{
    BLOCKED_COMMAND_ERROR, Exec, Nyx, NyxRejection, check_command_patterns, monotonic, wall_time,
};

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3 * 60 * 60);
const EXEC_RETRIES: u32 = 5;

// Resolve in the remote login shell for both preflight and launch. A profile
// selects one directory under profiles/, never an arbitrary path.
const NYXID_STATE: &str = r#"nyxid_dir="$HOME/.nyxid"
case "${NYXID_PROFILE:-}" in
    "") ;;
    .|..|*/*) nyxid_dir="" ;;
    *) nyxid_dir="$nyxid_dir/profiles/$NYXID_PROFILE" ;;
esac"#;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// A confirmed refusal before mkdir. Only local, fixed messages are exposed.
#[derive(Debug)]
pub struct RemotePreflight(&'static str);

impl fmt::Display for RemotePreflight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for RemotePreflight {}

/// Safe to report through the adapter. Only the validated run basename
/// may appear here, never the configured root or remote command output.
#[derive(Debug, Default)]
pub struct CleanupUnconfirmed {
    detail: Option<(String, &'static str)>,
    cause: Option<Box<dyn std::error::Error>>,
}

pub const ORPHAN: &str = "Remote run directory without a lock";
pub const FOREIGN: &str = "Remote task is already reserved by another owner";

// These markers come only from the fixed shell probes. Never expose raw replies.
pub const PERMANENT: &[(&str, &str)] = &[
    ("orphan", ORPHAN),
    ("foreign", FOREIGN),
    ("missing-identity", "Missing or mismatched run identity"),
    ("missing-stop", "Empty group without a stopping record"),
    ("unsafe-group", "Refusing to signal unsafe process group"),
    ("dead", "Remote worker exited without status"),
];

fn permanent(marker: &str) -> Option<&'static str> {
    PERMANENT
        .iter()
        .find_map(|&(key, reason)| (marker == key).then_some(reason))
}

impl CleanupUnconfirmed {
    pub fn reason(&self) -> Option<&'static str> {
        self.detail.as_ref().map(|(_, reason)| *reason)
    }
}

impl fmt::Display for CleanupUnconfirmed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Remote cleanup unconfirmed")?;
        if let Some((run, reason)) = &self.detail {
            write!(
                f,
                " for {run}. {reason}. Manually check the reservation and process group before retrying."
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for CleanupUnconfirmed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_deref()
    }
}

fn failure<T>(reason: &'static str) -> Result<T> {
    Err(reason.into())
}

fn check_cancelled(cancel: Option<&Path>) -> Result<()> {
    if let Some(path) = cancel
        && path.try_exists()?
    {
        return failure("Remote run interrupted");
    }
    Ok(())
}

fn check_run_active(deadline: Instant, cancel: Option<&Path>) -> Result<()> {
    check_cancelled(cancel)?;
    if monotonic() >= deadline {
        return failure("Remote Codex timed out");
    }
    Ok(())
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

pub fn safe_id(id: &str) -> bool {
    !matches!(id, "" | "." | "..")
        && id.len() <= 120
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
}

fn root_expression(root: &str) -> Result<String> {
    let tail = root.strip_prefix("~/").unwrap_or(root);
    let tail = tail.trim_end_matches('/');
    if tail.is_empty()
        || root.contains(char::is_control)
        || root.split('/').any(|part| matches!(part, "." | ".."))
        || root.starts_with('~') && !root.starts_with("~/")
    {
        return failure("Unsafe remote root");
    }
    Ok(if root.starts_with("~/") {
        format!("\"$HOME\"/{}", quote(tail))
    } else if root.starts_with('/') {
        quote(tail)
    } else {
        format!("\"$PWD\"/{}", quote(tail))
    })
}

pub struct Run<'a, E> {
    pub exec: &'a E,
    pub directory: &'a Path,
    pub root: &'a str,
    pub id: &'a str,
    pub revision: u64,
    pub cancel: &'a Path,
    pub interval: Duration,
    pub deadline: Instant,
    pub token: &'a str,
}

impl<E: Exec> Run<'_, E> {
    fn unconfirmed(&self, reason: &'static str) -> CleanupUnconfirmed {
        CleanupUnconfirmed {
            detail: Some((format!("{}-r{}", self.id, self.revision), reason)),
            cause: None,
        }
    }

    fn paths(&self) -> Result<String> {
        if !safe_id(self.id) || !safe_id(self.token) || self.revision == 0 {
            return failure("Invalid remote task identity");
        }
        Ok(format!(
            r#"root={}
run="$root"/{}
lock="$root"/{}
owner={}
test ! -L "$root"
run_identity() {{
    test -d "$run" && test ! -L "$run" || return 1
    perl -e 'my @s = lstat($ARGV[0]); die unless @s; print "$s[0]:$s[1]"' "$run"
}}
owns_worker() {{
    command=$(ps -ww -p "$pid" -o command=) || return 1
    case "$command" in *" $run $lock $owner") return 0;; *) return 1;; esac
}}
"#,
            root_expression(self.root)?,
            quote(&format!("{}-r{}", self.id, self.revision)),
            quote(&format!(".{}.lock", self.id)),
            quote(self.token)
        ))
    }

    fn supersede_deliverables(&self) -> Result<()> {
        let current = self.directory.join("deliverables");
        let saved = self
            .directory
            .join(format!("deliverables.superseded-{}", self.token));
        // Inspect the directory entries themselves, including dangling links.
        match current.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
            Ok(_) => (),
        }
        match saved.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => fs::rename(current, saved)?,
            Err(e) => return Err(e.into()),
            Ok(_) => return failure("Superseded deliverables already exist"),
        }
        Ok(())
    }

    fn reserve(&self) -> Result<()> {
        // Use the worker's login PATH. Ignore startup output and emit only
        // known markers for checks that stopped before any reservation.
        let preflight = format!(
            r#"{NYXID_STATE}
command -v nyxid || exit 41
test -d "$nyxid_dir" || exit 42"#
        );
        let result = self.request(&format!(
            r#"{}
/bin/zsh -lc {} >/dev/null || {{
    case $? in
        41) echo missing-nyxid ;;
        42) echo missing-state ;;
        *) exit 1 ;;
    esac
    exit 0
}}
perl -e 'binmode STDIN; binmode STDOUT; exit(pack("H*", "61") ne "a")' 2>/dev/null || {{ echo missing-hex-decoder; exit 0; }}
mkdir -p "$root"
if ! mkdir "$lock" 2>/dev/null; then
    if test -d "$lock" && test ! -L "$lock" && test ! -L "$lock/owner" &&
       test "$(cat "$lock/owner")" = "$owner"; then
        if test ! -L "$lock/identity" && test -s "$lock/identity" &&
           test "$(run_identity)" = "$(cat "$lock/identity")"; then exit 0; fi
        echo partial; exit 0
    fi
    test -e "$lock" || test -L "$lock" || exit 1
    echo foreign; exit 0
fi
printf '%s\n' "$owner" > "$lock/owner"
if ! mkdir "$run" 2>/dev/null; then
    test ! -L "$lock" && test ! -L "$lock/owner" && test "$(cat "$lock/owner")" = "$owner" || exit 1
    rm -f "$lock/owner"; rmdir "$lock"
    test -e "$run" || test -L "$run" || exit 1
    echo orphan; exit 0
fi
run_identity > "$lock/identity"
"#,
            self.paths()?,
            quote(&preflight)
        ))?;
        match result.trim() {
            "" => Ok(()),
            "missing-nyxid" => {
                Err(RemotePreflight("nyxid is missing from the remote login PATH").into())
            }
            "missing-state" => {
                Err(RemotePreflight("Remote NyxID state directory is missing").into())
            }
            "missing-hex-decoder" => {
                Err(RemotePreflight("Remote Perl hex decoder is unavailable").into())
            }
            "partial" => failure("Incomplete remote reservation"),
            "foreign" => Err(self.unconfirmed(FOREIGN).into()),
            "orphan" => Err(self.unconfirmed(ORPHAN).into()),
            _ => failure("Invalid remote reservation reply"),
        }
    }

    fn request(&self, script: &str) -> Result<String> {
        self.check_active()?;
        self.exec.retry(script, self.deadline, Some(self.cancel))
    }

    fn call(&self, body: &str) -> Result<String> {
        self.request(&self.checked_script(body)?)
    }

    fn checked_script(&self, body: &str) -> Result<String> {
        Ok(format!(
            r#"{}
test ! -L "$lock" && test ! -L "$run" || exit 1
test ! -L "$lock/owner"
test "$(cat "$lock/owner")" = "$owner"
test ! -L "$lock/identity" && test -s "$lock/identity" || exit 1
test "$(run_identity)" = "$(cat "$lock/identity")"
{body}"#,
            self.paths()?
        ))
    }

    fn checked(&self, body: &str) -> Result<()> {
        self.call(body).map(drop)
    }

    fn check_cancelled(&self) -> Result<()> {
        check_cancelled(Some(self.cancel))
    }

    fn check_active(&self) -> Result<()> {
        check_run_active(self.deadline, Some(self.cancel))
    }

    fn launch_script(&self, args: &[String]) -> Result<String> {
        let mut argv = args.iter().map(|arg| quote(arg)).collect::<Vec<_>>();
        let setup = if matches!(args, [program, action, ..] if program == "codex" && action == "exec")
        {
            argv.insert(
                2,
                r#"-c "sandbox_workspace_write.writable_roots=$roots""#.into(),
            );
            // JSON string escapes are valid in TOML basic strings. Escape DEL
            // as well and keep the path out of both shell and JS source.
            format!(
                r#"{NYXID_STATE}
test -d "$nyxid_dir" &&
roots=$(node -p 'JSON.stringify([process.argv[1]]).replace(/\x7f/g, "\\u007f")' "$nyxid_dir") &&
"#
            )
        } else {
            String::new()
        };
        let argv = argv.join(" ");
        // setsid makes the recorded child its own process group. Its last
        // argument binds this launch to the reservation even after PID reuse.
        // Keep the shell alive through status publication and TERM so cleanup
        // can verify the leader again before escalating against descendants.
        let worker = format!(
            r#"
cd "$1" || exit 1
unset OUTREACH_REVIEW_KEY OUTREACH_REVIEW_KEY_FILE GITHUB_ACTIONS
trap ':' TERM
: > "$2/started"
rc=0
{setup}{argv} || rc=$?
printf '%s\n' "$rc" > "$2/status.tmp"
rm -f ./exit.status
printf '%s\n' "$rc" > ./exit.status
mv "$2/status.tmp" "$2/status"
while test -d "$2"; do sleep 5 || :; done
"#
        );
        self.checked_script(&format!(
            r#"
cd "$run"
# Retrying after a lost reply must only observe the original launch.
if mkdir "$lock/launch" 2>/dev/null; then
nohup perl -MPOSIX=setsid -e 'defined(setsid()) or die; exec @ARGV' \
    /bin/zsh -lc {} codex-worker "$run" "$lock" "$owner" \
    </dev/null >"$run/codex.jsonl" 2>"$run/codex.stderr.log" &
pid=$!
printf '%s\n' "$pid" > "$lock/pid"
printf '%s\n' "$pid" > "$run/pid"
fi
tries=0
until test -s "$lock/pid"; do
    test "$tries" -lt 300 || exit 1
    tries=$((tries + 1))
    sleep 0.1
done
pid=$(cat "$lock/pid")
case "$pid" in ''|0*|*[!0-9]*) exit 1;; esac
test "$pid" -gt 1
# The launcher also carries the owner argument. Wait for the login shell.
tries=0
until test -f "$lock/started"; do
    kill -0 "$pid" 2>/dev/null || exit 1
    test "$tries" -lt 300 || exit 1
    tries=$((tries + 1))
    sleep 0.1
done
kill -0 "$pid" 2>/dev/null && owns_worker || exit 1
echo "$pid"
"#,
            quote(&worker)
        ))
    }

    fn launch(&self, script: &str) -> Result<u32> {
        let response = self.request(script)?;
        response
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|p| *p > 1)
            .ok_or_else(|| "Invalid Codex PID".into())
    }

    fn poll(&self, pid: u32) -> Result<u8> {
        let probe = format!(
            r#"
pid={pid}
test "$(cat "$lock/pid")" = "$pid"
if test -f "$lock/status"; then cat "$lock/status"
elif kill -0 "$pid" 2>/dev/null && owns_worker; then echo running
elif test -f "$lock/status"; then cat "$lock/status"
else echo lost; fi
"#
        );
        loop {
            let response = self.call(&probe)?;
            if response.trim() != "running" {
                return response
                    .trim()
                    .parse::<u8>()
                    .map_err(|_| "Codex exited without a status".into());
            }
            // Leave room for a final status request inside the same budget.
            let remaining = self.deadline.saturating_duration_since(monotonic());
            let delay = self
                .interval
                .min(remaining / 2)
                .max(Duration::from_millis(50));
            wait(self.cancel, delay.min(remaining));
        }
    }

    fn cleanup_script(&self, pid: Option<u32>) -> Result<String> {
        let expected = quote(&pid.map(|p| p.to_string()).unwrap_or_default());
        Ok(format!(
            r#"{}
expected={expected}
group_alive() {{
    # Some sh builtins require the negative PID directly after the signal.
    kill -0 -- "-$pid" 2>/dev/null || kill -0 "-$pid" 2>/dev/null
}}
check_leader() {{
    kill -0 "$pid" 2>/dev/null || exit 1
    group=$(ps -p "$pid" -o pgid= | tr -d ' ')
    test "$group" = "$pid" && owns_worker || exit 1
}}
if test ! -e "$lock" && test ! -L "$lock"; then
    test ! -e "$run" && test ! -L "$run" || {{ echo orphan; exit 0; }}
else
    test -d "$lock" && test ! -L "$lock" && test ! -L "$lock/owner" &&
        test "$(cat "$lock/owner")" = "$owner" || {{ echo foreign; exit 0; }}
    if test -e "$run" || test -L "$run"; then
        test ! -L "$lock/identity" && test -s "$lock/identity" &&
            test "$(run_identity)" = "$(cat "$lock/identity")" || {{ echo missing-identity; exit 0; }}
    elif test -f "$lock/pid" && ! test -f "$lock/stopping"; then exit 1
    fi
    if test -d "$lock/launch" && ! test -s "$lock/pid"; then exit 1; fi
    if test -n "$expected" || test -f "$lock/pid"; then
        test ! -L "$lock/pid" && test ! -L "$lock/stopping" || exit 1
        pid=$(cat "$lock/pid")
        if test -e "$run/pid"; then test ! -L "$run/pid" && test "$(cat "$run/pid")" = "$pid" || exit 1; fi
        # Check the remote shell's group before even probing a negative PID.
        caller_group=$(perl -e 'print getpgrp(0)')
        case "$pid" in ''|0*|*[!0-9]*) echo unsafe-group; exit 0;; esac
        if ! test "$pid" -gt 1 || ! test "$pid" -le 2147483647 || ! test "$pid" -ne "$caller_group"; then
            echo unsafe-group
            exit 0
        fi
        test -z "$expected" || test "$pid" = "$expected"
        # Remember verification across a lost cleanup reply. An unrelated
        # PID alone cannot keep a previously stopped, empty group alive.
        if group_alive; then
            check_leader
            printf '%s\n' "$pid" > "$lock/stopping"
            kill -TERM "-$pid" 2>/dev/null || ! group_alive || exit 1
            sleep 1
            if group_alive; then
                check_leader
                kill -KILL "-$pid" 2>/dev/null || ! group_alive || exit 1
                sleep 1
            fi
        else
            if test ! -f "$lock/stopping"; then echo missing-stop; exit 0; fi
            test "$(cat "$lock/stopping")" = "$pid" || exit 1
        fi
        if group_alive; then echo group-alive; exit 0; fi
    fi
    if test -e "$run" || test -L "$run"; then
        test -s "$lock/identity"
        test "$(run_identity)" = "$(cat "$lock/identity")"
        rm -rf "$run"
    fi
    rm -rf "$lock"
fi
"#,
            self.paths()?
        ))
    }

    fn cleanup(&self, pid: Option<u32>) -> Result<()> {
        let script = self.cleanup_script(pid)?;
        let mut unconfirmed = CleanupUnconfirmed::default();
        for attempt in 0..3 {
            // A timed-out job still gets one safety stop, without extending
            // the job's retry budget. Later sweeps have their own deadline.
            let reply = if monotonic() >= self.deadline || self.cancel.exists() {
                let end = monotonic() + Duration::from_secs(30);
                self.exec.execute_until(&script, end)
            } else {
                self.exec.retry(&script, self.deadline, None)
            };
            match reply.as_deref().map(str::trim) {
                Ok("") => return Ok(()),
                Ok("group-alive")
                    if attempt < 2
                        && self.deadline.saturating_duration_since(monotonic())
                            > Duration::from_secs(1) =>
                {
                    thread::sleep(Duration::from_secs(1));
                    continue;
                }
                Ok(marker) => {
                    if let Some(reason) = permanent(marker) {
                        return Err(self.unconfirmed(reason).into());
                    }
                    break;
                }
                _ => {
                    unconfirmed.cause = reply.err();
                    break;
                }
            }
        }
        Err(unconfirmed.into())
    }

    pub fn execute(&self, argv: &[String]) -> Result<()> {
        self.execute_with_repair(argv, None)
    }

    pub fn execute_with_repair(&self, argv: &[String], seed: Option<&Path>) -> Result<()> {
        self.execute_with_inputs(argv, seed, "", &Value::Null)
            .map(drop)
    }

    pub fn execute_with_inputs(
        &self,
        argv: &[String],
        seed: Option<&Path>,
        repo: &str,
        inputs: &Value,
    ) -> Result<usize> {
        self.check_active()?;
        // Validate raw fields before path normalization or nested shell quoting.
        for value in [self.root, self.id, self.token]
            .into_iter()
            .chain(argv.iter().map(String::as_str))
        {
            check_command_patterns(value)?;
        }
        // Check the two longest fixed commands before reserving anything.
        // In particular, even a ten-digit PID must leave room for cleanup.
        let launch = self.launch_script(argv)?;
        transport::wrapped_command(&launch)?;
        transport::wrapped_command(&self.cleanup_script(Some(u32::MAX))?)?;
        let mut plan = ReleasePlan::default();
        let selection = release_inputs::include(&mut plan, inputs, repo);
        let identity = digest(&Value::Array(vec![
            repo.into(),
            Value::Array(plan.files.values().cloned().collect()),
            Value::Array(plan.offloads.iter().cloned().map(Value::from).collect()),
        ]))?;
        let (mut record, reservation) = if let Some(mut record) = Reservation::load(self.directory)?
        {
            let binding = outreach_canon::parse_unique(&fs::read_to_string(
                self.directory.join("binding.json"),
            )?)?;
            if record.owner != self.token
                || record.id != self.id
                || record.revision != self.revision
                || !record.resumable(self.directory, &self.exec.target(self.root), &binding)
            {
                return failure("Remote task is already reserved");
            }
            // Never retry an uncertain launch as input staging.
            self.checked(r#"test ! -e "$lock/launch" && test ! -e "$lock/pid" || exit 1"#)
                .map_err(|e| record.pending(self.directory, e))?;
            // A rejected selection still owes cleanup of this owned upload.
            (record, selection)
        } else {
            selection?;
            self.supersede_deliverables()?;
            let record = Reservation::create(self)?;
            let reservation = self.reserve();
            if reservation.as_ref().is_err_and(|error| {
                error.is::<RemotePreflight>() || error.is::<CleanupUnconfirmed>()
            }) {
                record.clear(self.directory)?;
                return reservation.map(|_| 0);
            }
            (record, reservation)
        };
        let mut launching = false;
        let result = (|| {
            reservation?;
            if record.staging.as_ref().is_some_and(|old| old != &identity) {
                return Err(ReleaseFailure::Verification.into());
            }
            let mut omitted = plan.over_cap();
            if !plan.files.is_empty() {
                record.staging = Some(identity);
                record.save(self.directory)?;
                omitted = self.stage_releases(repo, plan)?;
                record.staging = None;
                record.save(self.directory)?;
            }
            self.upload_with_repair(seed)?;
            self.check_active()?;
            launching = true;
            let handle = self.launch(&launch)?;
            record.pid = Some(handle);
            record.save(self.directory)?;
            let status = self.poll(handle).inspect_err(|_| {
                // Preserve diagnostics before cleanup without masking the cause.
                let _ = self.download(false);
            })?;
            if status != 0 {
                let _ = self.download(false);
                return failure("Remote Codex failed; inspect private run logs");
            }
            self.download(true).inspect_err(|_| {
                if self.cancel.exists() {
                    let _ = self.download(false);
                }
            })?;
            Ok(omitted)
        })();
        // A launch, poll or download may have succeeded remotely. Never
        // destroy the only copy of a possible result on transport exhaustion.
        if let Err(error) = &result {
            // Staging already checked the run deadline and classified it as
            // an input failure. Cancellation still takes precedence.
            let active = if error.is::<ReleaseFailure>() {
                self.check_cancelled()
            } else {
                self.check_active()
            };
            if let Err(expired) = active {
                return self.finish(&mut record, Err(expired));
            }
            if launching && transport::transient(error.as_ref()) {
                return result.map_err(|e| record.pending(self.directory, e));
            }
        }
        self.finish(&mut record, result)
    }
}

pub fn wait(cancel: &Path, duration: Duration) {
    let start = monotonic();
    while !cancel.exists() && start.elapsed() < duration {
        thread::sleep(Duration::from_millis(200).min(duration.saturating_sub(start.elapsed())));
    }
}
