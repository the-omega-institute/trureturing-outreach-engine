use super::{EXEC_RETRIES, Result, failure, quote, wait};
use outreach_canon::parse_unique;
use regex::Regex;
use std::{
    fmt,
    fs::{OpenOptions, TryLockError},
    hash::{BuildHasher, RandomState},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{LazyLock, mpsc},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub trait Exec {
    fn execute(&self, script: &str) -> Result<String>;

    fn target(&self, root: &str) -> String {
        outreach_canon::sha256(root.as_bytes())
    }

    fn attempt(&self, script: &str, deadline: Instant, _cancel: Option<&Path>) -> Result<String> {
        self.execute_until(script, deadline)
    }

    fn pause(&self, delay: Duration, cancel: Option<&Path>) {
        sleep(delay, cancel);
    }

    fn free_percent(&self) -> Result<Option<u8>> {
        self.memory(None, CALL_LIMIT)
    }

    fn memory(&self, cancel: Option<&Path>, budget: Duration) -> Result<Option<u8>> {
        Ok(outreach_core::local_pool::free_percent(&self.retry(
            "LC_ALL=C memory_pressure",
            monotonic() + budget.min(CALL_LIMIT),
            cancel,
        )?))
    }

    /// Only replay remote operations that reconcile their own lost replies.
    fn retry(&self, script: &str, deadline: Instant, cancel: Option<&Path>) -> Result<String> {
        wrapped_command(script)?;
        for attempt in 0..=EXEC_RETRIES {
            check_budget(deadline, cancel)?;
            let error = match self.attempt(script, deadline, cancel) {
                Ok(response) => return Ok(response),
                Err(error) => error,
            };
            if !transient(error.as_ref()) || attempt == EXEC_RETRIES {
                return Err(error);
            }
            let hint = error
                .downcast_ref::<NyxRejection>()
                .and_then(|e| e.retry_after);
            let delay = backoff(attempt, hint, RandomState::new().hash_one(attempt));
            if delay >= deadline.saturating_duration_since(monotonic()) {
                return Err(error);
            }
            self.pause(delay, cancel);
        }
        unreachable!()
    }

    fn execute_until(&self, script: &str, deadline: Instant) -> Result<String> {
        if monotonic() >= deadline {
            return failure("Exec deadline reached");
        }
        self.execute(script)
    }
}

pub struct Nyx<'a> {
    service: &'a str,
    principal: &'a str,
    limiter: Option<(PathBuf, Duration)>,
}

const CALL_LIMIT: Duration = Duration::from_secs(60);
pub(super) const MAX_RETRY_AFTER: Duration = Duration::from_secs(3600);

#[allow(clippy::disallowed_methods)]
pub fn wall_time() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

fn check_budget(deadline: Instant, cancel: Option<&Path>) -> Result<()> {
    if cancel.is_some_and(Path::exists) {
        return failure("Remote run interrupted");
    }
    if monotonic() >= deadline {
        return Err(io::Error::from(io::ErrorKind::TimedOut).into());
    }
    Ok(())
}

fn sleep(delay: Duration, cancel: Option<&Path>) {
    if let Some(path) = cancel {
        wait(path, delay);
    } else {
        thread::sleep(delay);
    }
}

fn backoff(attempt: u32, hint: Option<Duration>, random: u64) -> Duration {
    let base = 500 << attempt.min(4);
    let jitter = random % (base / 2 + 1);
    Duration::from_millis(base + jitter).max(hint.unwrap_or_default().min(MAX_RETRY_AFTER))
}

pub(super) fn transient(error: &(dyn std::error::Error + 'static)) -> bool {
    if let Some(e) = error.downcast_ref::<NyxRejection>() {
        return match e.http_status {
            Some(408 | 429 | 500..=599) => true,
            None => e.error_code == Some(1005),
            _ => false,
        };
    }
    use io::ErrorKind::*;
    error.downcast_ref::<io::Error>().is_some_and(|e| {
        matches!(
            e.kind(),
            TimedOut
                | ConnectionRefused
                | ConnectionReset
                | ConnectionAborted
                | NotConnected
                | BrokenPipe
                | UnexpectedEof
                | NetworkUnreachable
                | HostUnreachable
                | NetworkDown
                | Interrupted
        )
    })
}

/// Private attempt metadata. Never forward the provider's response to stdout.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NyxRejection {
    pub http_status: Option<u16>,
    pub error_code: Option<u32>,
    pub message: Option<String>,
    pub retry_after: Option<Duration>,
}

impl fmt::Display for NyxRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NyxID exec failed")
    }
}

impl std::error::Error for NyxRejection {}

const DIAGNOSTIC_LIMIT: u64 = 16 * 1024;

fn validation_message(message: &str) -> bool {
    message.len() <= 512
        && !message.contains(char::is_control)
        && (message.starts_with("Validation error:")
            || message.starts_with("Forbidden: Command contains a blocked pattern:"))
}

fn retry_after(value: &str, now: Duration) -> Option<Duration> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|c| c.is_ascii_digit()) {
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)).min(MAX_RETRY_AFTER));
    }
    let seconds = outreach_core::zenodo::rate::http_date(value)?;
    Some(
        Duration::from_secs(seconds.try_into().ok()?)
            .saturating_sub(now)
            .min(MAX_RETRY_AFTER),
    )
}

fn rejection(stderr: &[u8]) -> Option<NyxRejection> {
    static STATUS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^Error: \S+ failed \(HTTP ([45][0-9]{2})\b(.*)").expect("NyxID error prefix")
    });
    let text = std::str::from_utf8(stderr).ok()?;
    let line = text.lines().find(|s| s.starts_with("Error: "))?;
    let (status, body) = if let Some(captures) = STATUS.captures(line) {
        (
            Some(captures[1].parse().ok()?),
            captures.get(2)?.as_str().split_once("):").map(|(_, s)| s),
        )
    } else {
        // Some CLI versions omit the HTTP status on a rate-limit response.
        (None, line.split_once(" failed: ").map(|(_, s)| s))
    };
    let now = wall_time();
    let mut class = NyxRejection {
        http_status: status,
        retry_after: text
            .lines()
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("retry-after")
                    .then(|| retry_after(value, now))?
            })
            .max(),
        ..Default::default()
    };
    // Do not borrow JSON from another line, even on a matching CLI error.
    if let Some(body) = body
        && let Ok(value) = parse_unique(body.trim())
        && value["error"].is_string()
    {
        class.error_code = value["error_code"].as_u64().and_then(|n| n.try_into().ok());
        for key in [
            "retry_after",
            "retry_after_seconds",
            "retry-after",
            "Retry-After",
        ] {
            let hint = value[key]
                .as_u64()
                .map(|secs| Duration::from_secs(secs).min(MAX_RETRY_AFTER))
                .or_else(|| retry_after(value[key].as_str()?, now));
            class.retry_after = class.retry_after.max(hint);
        }
        if matches!(status, Some(400 | 403)) {
            class.message = value["message"]
                .as_str()
                .filter(|m| validation_message(m))
                .map(str::to_owned);
        }
    }
    (status.is_some() || class.error_code == Some(1005)).then_some(class)
}

fn transport_error(stderr: &[u8]) -> Option<io::Error> {
    // Classify the CLI's transport error chain only. Remote program stderr,
    // arbitrary provider text and JSON are never copied into an error.
    static NETWORK: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
        r"(?i)\b(dns (?:error|lookup|resolution)|failed to lookup address|could not resolve|name or service not known|temporary failure in name resolution|nodename nor servname|error trying to connect|error sending request|failed to connect|connect error|connection (?:refused|reset|closed|aborted)|network is unreachable|no route to host|broken pipe|unexpected eof|timed out|timeout)\b"
    ).unwrap()
    });
    let text = std::str::from_utf8(stderr).ok()?;
    let error = text.lines().find_map(|s| s.strip_prefix("Error: "))?;
    NETWORK
        .is_match(error)
        .then(|| io::ErrorKind::NotConnected.into())
}

#[allow(clippy::disallowed_methods)]
pub fn monotonic() -> Instant {
    Instant::now()
}

const OUTPUT_LIMIT: u64 = 1_048_576;
pub(super) const NYXID_COMMAND_LIMIT: usize = 8192;
pub const BLOCKED_COMMAND_ERROR: &str = "NyxID exec command contains a blocked pattern";
const BLOCKED_PATTERNS: &[&str] = &[
    "dd if=",
    "mkfs",
    "shutdown",
    "reboot",
    "halt",
    "init 0",
    "rm -rf /",
    ":(){ :|:& };:",
];

/// NyxID matches literal substrings even in quoted arguments and comments.
pub(super) fn first_blocked_pattern(text: &str) -> Option<usize> {
    let lower = text.to_ascii_lowercase();
    BLOCKED_PATTERNS.iter().filter_map(|p| lower.find(p)).min()
}

pub fn check_command_patterns(text: &str) -> Result<()> {
    if first_blocked_pattern(text).is_some() {
        return failure(BLOCKED_COMMAND_ERROR);
    }
    Ok(())
}

/// NyxID validates the single command passed to the login shell. Count UTF-8
/// bytes conservatively, including every escape and the completion marker.
pub(super) fn wrapped_command(script: &str) -> Result<String> {
    let command = format!(
        "sh -c {}",
        quote(&format!(
            "set -eu\numask 077\n(\n{script}\n)\nprintf '\\nOUTREACH_OK\\n'"
        ))
    );
    if command.len() > NYXID_COMMAND_LIMIT {
        return failure("NyxID exec command exceeds the limit");
    }
    check_command_patterns(&command)?;
    Ok(command)
}

impl<'a> Nyx<'a> {
    pub fn new(service: &'a str, principal: &'a str) -> Self {
        Self {
            service,
            principal,
            limiter: None,
        }
    }

    pub fn limited(mut self, cancel: &Path, spacing: Duration) -> Self {
        self.limiter = Some((cancel.with_extension("nyxid"), spacing));
        self
    }

    pub(super) fn command(&self, script: &str) -> Result<Command> {
        if [self.service, self.principal]
            .iter()
            .any(|s| s.trim().is_empty() || s.starts_with('-') || s.contains(char::is_control))
        {
            return failure("Invalid remote service or principal");
        }
        let command = wrapped_command(script)?;
        let mut child = Command::new("nyxid");
        child
            .args([
                "ssh",
                "exec",
                self.service,
                "--principal",
                self.principal,
                "--",
                &command,
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(child)
    }
}

impl Exec for Nyx<'_> {
    fn target(&self, root: &str) -> String {
        outreach_canon::sha256(format!("{}\0{}\0{root}", self.service, self.principal).as_bytes())
    }

    fn execute(&self, script: &str) -> Result<String> {
        self.execute_until(script, monotonic() + CALL_LIMIT)
    }

    fn execute_until(&self, script: &str, deadline: Instant) -> Result<String> {
        self.attempt(script, deadline, None)
    }

    fn attempt(&self, script: &str, deadline: Instant, cancel: Option<&Path>) -> Result<String> {
        let command = self.command(script)?;
        self.invoke(command, deadline, cancel)
    }
}

impl Nyx<'_> {
    fn acquire(&self, deadline: Instant, cancel: Option<&Path>) -> Result<Option<std::fs::File>> {
        let Some((path, spacing)) = &self.limiter else {
            return Ok(None);
        };
        // The scheduler and workers are distinct processes. The lock lives
        // beside the private cancellation file. Hold it through spawn
        // so a slow CLI startup cannot bunch several permits together.
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        let (mut file, created) = match options.create_new(true).open(path) {
            Ok(file) => (file, true),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                (options.create_new(false).open(path)?, false)
            }
            Err(e) => return Err(e.into()),
        };
        loop {
            check_budget(deadline, cancel)?;
            match file.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) => sleep(
                    Duration::from_millis(20).min(deadline.saturating_duration_since(monotonic())),
                    cancel,
                ),
                Err(TryLockError::Error(e)) => return Err(e.into()),
            }
        }
        // Only a newly created, still empty clock has no previous permit. A torn timestamp
        // costs one full interval, then invoke replaces it after spawn.
        let mut stamp = [0; 20];
        let len = file.metadata()?.len();
        if !created || len != 0 {
            if len == stamp.len() as u64 {
                file.read_exact(&mut stamp)?;
            }
            let elapsed = std::str::from_utf8(&stamp)
                .ok()
                .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|s| s.parse().ok())
                .map(|us| wall_time().saturating_sub(Duration::from_micros(us)))
                .unwrap_or_default();
            let delay = spacing.saturating_sub(elapsed);
            if delay >= deadline.saturating_duration_since(monotonic()) {
                return Err(io::Error::from(io::ErrorKind::TimedOut).into());
            }
            sleep(delay, cancel);
        }
        check_budget(deadline, cancel)?;
        file.rewind()?;
        Ok(Some(file))
    }

    fn invoke(
        &self,
        mut command: Command,
        deadline: Instant,
        cancel: Option<&Path>,
    ) -> Result<String> {
        let permit = self.acquire(deadline, cancel)?;
        check_budget(deadline, cancel)?;
        let deadline = deadline.min(monotonic() + CALL_LIMIT);
        let mut child = command.spawn().map_err(|_| "Cannot launch NyxID")?;
        if let Some(mut file) = permit
            && let Err(e) =
                write!(file, "{:020}", wall_time().as_micros()).and_then(|_| file.set_len(20))
        {
            let _ = child.kill();
            let _ = child.wait();
            return Err(e.into());
        }
        let mut out = child
            .stdout
            .take()
            .ok_or("Missing NyxID stdout")?
            .take(OUTPUT_LIMIT + 1);
        let (sender, reader) = mpsc::channel();
        thread::spawn(move || {
            let mut response = String::new();
            let _ = sender.send(out.read_to_string(&mut response).map(|_| response));
        });
        // Drain concurrently so even verbose CLI errors cannot block the child.
        let mut err = child.stderr.take().ok_or("Missing NyxID stderr")?;
        let (sender, errors) = mpsc::channel();
        thread::spawn(move || {
            let mut bytes = Vec::new();
            let result = err.by_ref().take(DIAGNOSTIC_LIMIT).read_to_end(&mut bytes);
            let _ = sender.send(result.map(|_| bytes));
            let _ = io::copy(&mut err, &mut io::sink());
        });
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if monotonic() < deadline => thread::sleep(
                    Duration::from_millis(50).min(deadline.saturating_duration_since(monotonic())),
                ),
                _ => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(io::Error::from(io::ErrorKind::TimedOut).into());
                }
            }
        };
        let output = read_after_exit(reader, deadline);
        if !status.success() {
            // A failed remote command can forward both streams. Only a CLI
            // rejection has known-empty stdout and a matching stderr line.
            if matches!(output.as_deref(), Ok(""))
                && let Ok(stderr) = read_after_exit(errors, deadline)
            {
                if let Some(class) = rejection(&stderr) {
                    return Err(class.into());
                }
                if let Some(error) = transport_error(&stderr) {
                    return Err(error.into());
                }
            }
            return failure("NyxID exec failed");
        }
        let output = output?;
        if output.len() as u64 > OUTPUT_LIMIT {
            return failure("NyxID exec exceeded the capture limit");
        }
        let output = output.trim_end();
        if output == "OUTREACH_OK" {
            return Ok(String::new());
        }
        output
            .strip_suffix("\nOUTREACH_OK")
            .map(str::to_owned)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof).into())
    }
}

fn read_after_exit<T>(reader: mpsc::Receiver<std::io::Result<T>>, deadline: Instant) -> Result<T> {
    // The process has exited, but the reader may still be draining the pipe.
    let grace = deadline
        .saturating_duration_since(monotonic())
        .max(Duration::from_secs(1));
    Ok(reader
        .recv_timeout(grace)
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nyxid_accepts_8192_characters_and_refuses_8193() {
        // Observed on 18 Dec 2026. Count the complete ASCII wire argument.
        let overhead = wrapped_command("").unwrap().len();
        let mut script = "x".repeat(8192 - overhead);
        assert_eq!(wrapped_command(&script).unwrap().chars().count(), 8192);
        script.push('x');
        assert_eq!(overhead + script.len(), 8193);
        assert_eq!(
            wrapped_command(&script).unwrap_err().to_string(),
            "NyxID exec command exceeds the limit"
        );
    }

    #[test]
    fn limit_applies_to_the_final_quoted_argument() {
        let exec = Nyx::new("fixture", "operator");
        let mut script = String::from("printf '%s' '\u{00e9}'\n");
        let space = 8192 - wrapped_command(&script).unwrap().len();
        script.push_str(&"x".repeat(space));
        let command = exec.command(&script).unwrap();
        let arg = command.get_args().last().unwrap().to_str().unwrap();
        assert_eq!(arg.len(), 8192);
        assert!(arg.starts_with("sh -c '") && arg.contains("OUTREACH_OK"));
        script.push('x');
        assert!(exec.command(&script).is_err());
        assert!(exec.command(&"'".repeat(2048)).is_err());
    }

    #[test]
    fn final_command_rejects_literal_substrings_even_in_comments_and_quotes() {
        let exec = Nyx::new("fixture", "operator");
        for pattern in [
            "DD if=",
            "mKfS.ext4",
            "shutDOWN",
            "REbootx",
            "xHaLtx",
            "Init 01",
            "rm -Rf /tmp",
            ":(){ :|:& };:",
        ] {
            for script in [format!("# {pattern}"), format!("printf %s '{pattern}'")] {
                assert_eq!(
                    exec.command(&script).unwrap_err().to_string(),
                    BLOCKED_COMMAND_ERROR
                );
            }
        }
        for script in [
            "dd  if=",
            "init  0",
            "rm -rf \"$run\"",
            "tail -c +1 file | head -c 3",
        ] {
            exec.command(script).unwrap();
        }
    }

    fn cli_error(status: u16, body: &str) -> NyxRejection {
        let reason = match status {
            400 => "Bad Request",
            403 => "Forbidden",
            _ => "Error",
        };
        let stderr = format!("Error: /ssh/fixture/exec failed (HTTP {status} {reason}): {body}\n");
        rejection(stderr.as_bytes()).unwrap()
    }

    #[test]
    fn only_bounded_top_level_validation_messages_on_400_or_403_survive() {
        for (status, code, message) in [
            (
                400,
                1008,
                "Validation error: command must not exceed 8192 characters",
            ),
            (
                403,
                1002,
                "Forbidden: Command contains a blocked pattern: dd if=",
            ),
            (
                403,
                1002,
                "Forbidden: Command contains a blocked pattern: new rule",
            ),
        ] {
            let body = format!(
                r#"{{"error":"fixture","error_code":{code},"message":"{message}","token":"private"}}"#
            );
            let class = cli_error(status, &body);
            assert_eq!(class.http_status, Some(status));
            assert_eq!(class.error_code, Some(code));
            assert_eq!(class.message.as_deref(), Some(message));
            assert_eq!(class.to_string(), "NyxID exec failed");
            for other in [401, 429, 500] {
                assert_eq!(cli_error(other, &body).message, None);
            }
        }
        for body in [
            r#"{"error":"forbidden","message":"private input"}"#,
            r#"{"error":"forbidden","message":"private Validation error: text"}"#,
            r#"{"error":"forbidden","message":"Forbidden: private"}"#,
            r#"{"error":"validation","message":"Validation error: text\nprivate"}"#,
            r#"{"error":"validation","body":{"message":"Validation error: nested"}}"#,
            r#"{"error":"validation","message":"Validation error: one","message":"Validation error: two"}"#,
            &format!(
                r#"{{"error":"validation","message":"Validation error: {}"}}"#,
                "x".repeat(512)
            ),
        ] {
            assert_eq!(cli_error(403, body).message, None);
        }
    }

    #[test]
    fn remote_output_is_not_a_cli_rejection() {
        for line in [
            "exit status 404",
            r#"{"error":"x","error_code":7}"#,
            r#"{"error":"validation_error","status":400,"error_code":1008}"#,
            "HTTP 400",
            "HTTP/1.1 400 Bad Request",
            "API error (400)",
            "status code: 400",
            "Error: HTTP 429 Too Many Requests",
            "nested Error: /ssh/fixture/exec failed (HTTP 400 Bad Request)",
            "Error: two words failed (HTTP 403 Forbidden)",
            "Error: /ssh/fixture/exec failed (HTTP 4040)",
            "Error: /ssh/fixture/exec failed (HTTP 403x)",
            "Error: /ssh/fixture/exec failed (HTTP 302 Found)",
        ] {
            assert_eq!(rejection(line.as_bytes()), None, "{line}");
        }
    }

    #[test]
    fn only_the_matched_stderr_line_supplies_numeric_metadata() {
        let stderr = br#"warning: exit status 404
Error: /ssh/fixture/exec failed (HTTP 503 Service Unavailable): {"error":"unavailable","error_code":1020,"status":400}
{"error":"x","error_code":7}"#;
        assert_eq!(
            rejection(stderr),
            Some(NyxRejection {
                http_status: Some(503),
                error_code: Some(1020),
                message: None,
                retry_after: None,
            })
        );
        for ignored in [
            "\n{\"error\":\"x\",\"error_code\":7}",
            "private input: 400",
            r#"{"error":"validation_error","message":"HTTP 400","error_code":"token"}"#,
            r#"{"error":"validation_error","error_code":-1,"status":999}"#,
            r#"{"error":"validation_error","error_code":1008,"error_code":1009}"#,
            r#"{"error":"validation_error","body":{"error_code":1008}}"#,
            r#"{"error":"validation_error","error_code":1008"#,
            r#"{"token":"private", "error_code":1008}"#,
        ] {
            let class = cli_error(429, ignored);
            assert_eq!(class.http_status, Some(429));
            assert_eq!(class.error_code, None);
        }
    }

    #[test]
    fn transport_classes_have_bounded_retry_and_deterministic_refusals_do_not() {
        use std::cell::Cell;
        struct Reject(NyxRejection, Cell<u32>);
        impl Exec for Reject {
            fn execute(&self, _: &str) -> Result<String> {
                self.1.set(self.1.get() + 1);
                Err(self.0.clone().into())
            }
            fn pause(&self, _: Duration, _: Option<&Path>) {}
        }
        for (status, calls) in [
            (400, 1),
            (401, 1),
            (403, 1),
            (404, 1),
            (408, 6),
            (409, 1),
            (429, 6),
            (500, 6),
            (502, 6),
            (503, 6),
            (504, 6),
            (599, 6),
        ] {
            let e = Reject(cli_error(status, r#"{"error":"fixture"}"#), Cell::new(0));
            let error = e.retry("true", monotonic() + CALL_LIMIT, None).unwrap_err();
            assert_eq!(e.1.get(), calls, "{status}");
            assert_eq!(error.downcast_ref::<NyxRejection>().unwrap(), &e.0);
        }
        let class = rejection(
            br#"Error: /ssh/fixture/exec failed: {"error":"rate_limit","error_code":1005}"#,
        )
        .unwrap();
        assert!(transient(&class));
        let e = Reject(class, Cell::new(0));
        for invalid in ["x".repeat(8193), "dd if=".to_owned()] {
            assert!(e.retry(&invalid, monotonic() + CALL_LIMIT, None).is_err());
        }
        assert_eq!(e.1.get(), 0);
    }

    #[test]
    fn retry_after_is_a_floor_and_never_extends_the_deadline() {
        let rate = rejection(b"Error: /ssh/fixture/exec failed (HTTP 429 Too Many Requests): {\"error\":\"rate_limit\",\"error_code\":1005}\nRetry-After: 22\r\n").unwrap();
        assert_eq!(rate.retry_after, Some(Duration::from_secs(22)));
        for raw in ["22", "\"22\""] {
            let body = format!(r#"{{"error":"rate_limit","retry_after":{raw}}}"#);
            assert_eq!(cli_error(429, &body).retry_after, rate.retry_after);
        }
        assert_eq!(
            retry_after("Thu, 01 Jan 1970 00:00:24 GMT", Duration::from_secs(2)),
            rate.retry_after
        );
        assert_eq!(retry_after("-5", Duration::ZERO), None);
        assert_eq!(
            retry_after("999999999999999999999", Duration::ZERO),
            Some(MAX_RETRY_AFTER)
        );
        assert_eq!(
            retry_after("Thu, 01 Jan 1970 02:00:00 GMT", Duration::ZERO),
            Some(MAX_RETRY_AFTER)
        );
        assert_eq!(
            cli_error(429, r#"{"error":"limit","retry_after":999999}"#).retry_after,
            Some(MAX_RETRY_AFTER)
        );
        assert_eq!(backoff(0, None, 0), Duration::from_millis(500));
        assert!(backoff(1, None, 1) > Duration::from_secs(1));
        assert_eq!(backoff(5, rate.retry_after, 42), Duration::from_secs(22));
        struct Once;
        impl Exec for Once {
            fn execute(&self, _: &str) -> Result<String> {
                Err(cli_error(429, r#"{"error":"rate_limit","retry_after":90}"#).into())
            }
            fn pause(&self, _: Duration, _: Option<&Path>) {
                panic!("would exceed budget")
            }
        }
        assert!(Once.retry("true", monotonic() + CALL_LIMIT, None).is_err());
    }

    #[test]
    fn dns_connect_and_timeout_errors_are_transient_only_in_a_cli_failure() {
        for message in [
            "dns error: failed to lookup address information",
            "error trying to connect",
            "Connection refused",
            "connection reset by peer",
            "network is unreachable",
            "Temporary failure in name resolution",
            "operation timed out",
            "request timeout",
        ] {
            let line = format!("Error: {message}");
            assert!(transient(&transport_error(line.as_bytes()).unwrap()));
            assert!(transport_error(message.as_bytes()).is_none());
        }
        assert!(transport_error(b"Error: fixture command failed").is_none());
        for stderr in [
            "Error: remote exit 1\nError: connection refused",
            "Error: remote exit 1\noperation timed out",
            "nested Error: request timeout",
            "Error: remote exit 1\nError: /ssh/fixture/exec failed (HTTP 503)",
        ] {
            assert!(transport_error(stderr.as_bytes()).is_none());
            assert!(rejection(stderr.as_bytes()).is_none());
        }
        assert!(transient(&io::Error::from(io::ErrorKind::TimedOut)));
        assert!(!transient(&io::Error::from(
            io::ErrorKind::PermissionDenied
        )));
    }

    #[test]
    fn corrupt_clock_requires_a_full_interval_before_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = dir.path().join("stop");
        let clock = cancel.with_extension("nyxid");
        let spacing = Duration::from_millis(30);
        let limiter = Nyx::new("fixture", "operator").limited(&cancel, spacing);
        for bad in [
            vec![],
            vec![0xff; 20],
            vec![b'x'; 64],
            vec![b'1'; 6],
            vec![b'9'; 20],
        ] {
            std::fs::write(&clock, bad).unwrap();
            assert!(limiter.acquire(monotonic() + spacing / 2, None).is_err());
            let mut cmd = Command::new("echo");
            cmd.arg("OUTREACH_OK")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let start = monotonic();
            limiter
                .invoke(cmd, monotonic() + Duration::from_secs(2), None)
                .unwrap();
            assert!(start.elapsed() >= spacing);
            let stamp = std::fs::read_to_string(&clock).unwrap();
            assert_eq!(stamp.len(), 20);
            assert!(stamp.parse::<u64>().is_ok());
        }
    }

    #[test]
    fn independent_workers_and_probe_share_one_permit_clock() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = dir.path().join("stop");
        let spacing = Duration::from_millis(15);
        let start = monotonic();
        let deadline = start + Duration::from_secs(5);
        thread::scope(|scope| {
            for _ in 0..11 {
                scope.spawn(|| {
                    let mut file = Nyx::new("fixture", "operator")
                        .limited(&cancel, spacing)
                        .acquire(deadline, Some(&cancel))
                        .unwrap()
                        .unwrap();
                    write!(file, "{:020}", wall_time().as_micros()).unwrap()
                });
            }
        });
        assert!(start.elapsed() >= spacing * 10);
        let limiter = Nyx::new("fixture", "operator").limited(&cancel, Duration::from_secs(30));
        assert!(limiter.acquire(deadline, None).is_err());
    }

    #[test]
    fn reader_can_finish_after_child_exits_at_deadline() {
        let (sender, reader) = mpsc::channel();
        let deadline = monotonic();
        let writer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            sender.send(Ok("OUTREACH_OK".to_owned())).unwrap();
        });
        assert_eq!(read_after_exit(reader, deadline).unwrap(), "OUTREACH_OK");
        writer.join().unwrap();
    }
}
