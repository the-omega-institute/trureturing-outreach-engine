//! Only the Codex invocation crosses this port. The ledger, signing key and
//! publication clients are deliberately absent from its inputs.
#[cfg(test)]
mod tests;
mod transfer;
mod transport;
use std::{
    fmt, fs, io,
    path::Path,
    thread,
    time::{Duration, Instant},
};
pub use transport::{
    BLOCKED_COMMAND_ERROR, Exec, Nyx, NyxRejection, check_command_patterns, monotonic,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3 * 60 * 60);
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
    pub timeout: Option<Duration>,
    pub token: &'a str,
}

impl<E: Exec> Run<'_, E> {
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
    case "$command" in *" $owner"|"$owner") return 0;; *) return 1;; esac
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
        let result = self.exec.execute(&format!(
            r#"{}
/bin/zsh -lc {} >/dev/null || {{
    case $? in
        41) echo missing-nyxid ;;
        42) echo missing-state ;;
        *) exit 1 ;;
    esac
    exit 0
}}
mkdir -p "$root"
if ! mkdir "$lock" 2>/dev/null; then echo busy; exit 0; fi
printf '%s\n' "$owner" > "$lock/owner"
if ! mkdir "$run" 2>/dev/null; then rm -f "$lock/owner"; rmdir "$lock"; echo busy; exit 0; fi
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
            _ => failure("Remote task is already reserved"),
        }
    }

    fn call(&self, body: &str) -> Result<String> {
        self.call_until(body, None)
    }

    fn checked_script(&self, body: &str) -> Result<String> {
        Ok(format!(
            r#"{}
test ! -L "$lock" && test ! -L "$run" || exit 1
test ! -L "$lock/owner"
test "$(cat "$lock/owner")" = "$owner"
test -s "$lock/identity"
test "$(run_identity)" = "$(cat "$lock/identity")"
{body}"#,
            self.paths()?
        ))
    }

    fn call_until(&self, body: &str, deadline: Option<Instant>) -> Result<String> {
        let script = self.checked_script(body)?;
        match deadline {
            Some(end) => self.exec.execute_until(&script, end),
            None => self.exec.execute(&script),
        }
    }

    fn checked(&self, body: &str) -> Result<()> {
        self.call(body).map(drop)
    }

    fn check_cancelled(&self) -> Result<()> {
        if self.cancel.try_exists()? {
            return failure("Remote run interrupted");
        }
        Ok(())
    }

    fn check_active(&self, start: Instant) -> Result<()> {
        self.check_cancelled()?;
        if start.elapsed() >= self.timeout.unwrap_or(DEFAULT_TIMEOUT) {
            return failure("Remote Codex timed out");
        }
        Ok(())
    }

    fn retry_wait(&self, start: Instant, failures: u32) {
        let remaining = self
            .timeout
            .unwrap_or(DEFAULT_TIMEOUT)
            .saturating_sub(start.elapsed());
        wait(
            self.cancel,
            Duration::from_secs(1 << failures)
                .min(self.interval)
                .min(remaining),
        );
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
nohup perl -MPOSIX=setsid -e 'defined(setsid()) or die; exec @ARGV' \
    /bin/zsh -lc {} codex-worker "$run" "$lock" "$owner" \
    </dev/null >"$run/codex.jsonl" 2>"$run/codex.stderr.log" &
pid=$!
printf '%s\n' "$pid" > "$lock/pid"
printf '%s\n' "$pid" > "$run/pid"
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
        let response = self.exec.execute(script)?;
        response
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|p| *p > 1)
            .ok_or_else(|| "Invalid Codex PID".into())
    }

    fn poll(&self, pid: u32, start: Instant) -> Result<u8> {
        let timeout = self.timeout.unwrap_or(DEFAULT_TIMEOUT);
        let mut failures = 0;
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
            self.check_cancelled()?;
            let final_poll = start.elapsed() >= timeout;
            // Only retry failed read-only execs. An explicit lost worker
            // or malformed status is a definitive response.
            let response = match self.call(&probe) {
                Ok(response) => response,
                Err(_) if !final_poll && failures < EXEC_RETRIES => {
                    self.retry_wait(start, failures);
                    failures += 1;
                    continue;
                }
                Err(error) => return Err(error),
            };
            failures = 0;
            if response.trim() != "running" {
                return response
                    .trim()
                    .parse::<u8>()
                    .map_err(|_| "Codex exited without a status".into());
            }
            // A short run may finish between the previous poll and the
            // deadline, especially when the interval exceeds the limit.
            if final_poll {
                return failure("Remote Codex timed out");
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            wait(self.cancel, self.interval.min(remaining));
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
if test ! -d "$lock" || test -L "$lock" || test -L "$lock/owner" || test "$(cat "$lock/owner")" != "$owner"; then :; else
    if test -n "$expected" || test -f "$lock/pid"; then
        test ! -L "$lock/pid"
        pid=$(cat "$lock/pid")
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
        ! group_alive || exit 1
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
            if attempt > 0 {
                thread::sleep(Duration::from_secs(1));
            }
            let reply = self.exec.execute(&script);
            let reason = match reply.as_deref().map(str::trim) {
                Ok("") => return Ok(()),
                Ok("missing-stop") => "Empty group without a stopping record",
                Ok("unsafe-group") => "Refusing to signal unsafe process group",
                _ => {
                    unconfirmed.cause = reply.err();
                    continue;
                }
            };
            unconfirmed.detail = Some((format!("{}-r{}", self.id, self.revision), reason));
            unconfirmed.cause = None;
            break;
        }
        Err(unconfirmed.into())
    }

    pub fn execute(&self, argv: &[String]) -> Result<()> {
        let start = monotonic();
        self.check_cancelled()?;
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
        self.supersede_deliverables()?;
        let reservation = self.reserve();
        if reservation
            .as_ref()
            .is_err_and(|error| error.is::<RemotePreflight>())
        {
            return reservation;
        }
        let mut pid = None;
        let result = (|| {
            reservation?;
            self.upload(start)?;
            self.check_active(start)?;
            let handle = self.launch(&launch)?;
            pid = Some(handle);
            let status = self.poll(handle, start).inspect_err(|_| {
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
            })
        })();
        // An exec reply can be lost after mkdir or launch. Reconcile even an
        // uncertain attempt by its original token, never by starting it again.
        if let Err(mut cleanup) = self.cleanup(pid) {
            // Cleanup controls the stop signal, but an earlier run failure
            // remains the cause, even when cleanup is itself rejected.
            if let Err(primary) = result
                && let Some(unconfirmed) = cleanup.downcast_mut::<CleanupUnconfirmed>()
            {
                unconfirmed.cause = Some(primary);
            }
            return Err(cleanup);
        }
        result
    }
}

pub fn wait(cancel: &Path, duration: Duration) {
    let start = monotonic();
    while !cancel.exists() && start.elapsed() < duration {
        thread::sleep(Duration::from_millis(200).min(duration.saturating_sub(start.elapsed())));
    }
}
