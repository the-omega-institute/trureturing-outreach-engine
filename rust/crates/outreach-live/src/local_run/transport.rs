use super::{Result, failure, quote};
use outreach_canon::parse_unique;
use regex::Regex;
use std::{
    fmt,
    io::{self, Read},
    process::{Command, Stdio},
    sync::{LazyLock, mpsc},
    thread,
    time::{Duration, Instant},
};

pub trait Exec {
    fn execute(&self, script: &str) -> Result<String>;

    fn free_percent(&self) -> Result<Option<u8>> {
        Ok(outreach_core::local_pool::free_percent(
            &self.execute("LC_ALL=C memory_pressure")?,
        ))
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
}

/// Private attempt metadata. Never forward the provider's response to stdout.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NyxRejection {
    pub http_status: Option<u16>,
    pub error_code: Option<u32>,
    pub message: Option<String>,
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

fn rejection(stderr: &[u8]) -> Option<NyxRejection> {
    static STATUS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?m)^Error: \S+ failed \(HTTP ([45][0-9]{2})\b(.*)")
            .expect("NyxID error prefix")
    });
    let captures = STATUS.captures(std::str::from_utf8(stderr).ok()?)?;
    let status = captures[1].parse().ok()?;
    let mut class = NyxRejection {
        http_status: Some(status),
        ..Default::default()
    };
    // Do not borrow JSON from another line, even on a matching CLI error.
    if let Some((_, body)) = captures[2].split_once("):")
        && let Ok(value) = parse_unique(body.trim())
        && value["error"].is_string()
    {
        class.error_code = value["error_code"].as_u64().and_then(|n| n.try_into().ok());
        if matches!(status, 400 | 403) {
            class.message = value["message"]
                .as_str()
                .filter(|m| validation_message(m))
                .map(str::to_owned);
        }
    }
    Some(class)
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
        Self { service, principal }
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
    fn execute(&self, script: &str) -> Result<String> {
        self.execute_until(script, monotonic() + Duration::from_secs(60))
    }

    fn execute_until(&self, script: &str, deadline: Instant) -> Result<String> {
        if monotonic() >= deadline {
            return failure("NyxID exec timed out");
        }
        let mut child = self
            .command(script)?
            .spawn()
            .map_err(|_| "Cannot launch NyxID")?;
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
                Ok(None) if monotonic() < deadline => thread::sleep(Duration::from_millis(50)),
                _ => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return failure("NyxID exec timed out");
                }
            }
        };
        let output = read_after_exit(reader, deadline);
        if !status.success() {
            // A failed remote command can forward both streams. Only a CLI
            // rejection has known-empty stdout and a matching stderr line.
            if matches!(output.as_deref(), Ok(""))
                && let Ok(stderr) = read_after_exit(errors, deadline)
                && let Some(class) = rejection(&stderr)
            {
                return Err(class.into());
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
            .ok_or_else(|| "Missing NyxID exec completion marker".into())
    }
}

fn read_after_exit<T>(reader: mpsc::Receiver<std::io::Result<T>>, deadline: Instant) -> Result<T> {
    // The process has exited, but the reader may still be draining the pipe.
    let grace = deadline
        .saturating_duration_since(monotonic())
        .max(Duration::from_secs(1));
    Ok(reader
        .recv_timeout(grace)
        .map_err(|_| "NyxID response unavailable")??)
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
