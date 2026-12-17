use super::{Result, failure, quote};
use outreach_canon::parse_unique;
use regex::Regex;
use std::{
    cell::Cell,
    io::{self, Read},
    process::{Command, Stdio},
    sync::{LazyLock, mpsc},
    thread,
    time::{Duration, Instant},
};

pub trait Exec {
    fn execute(&self, script: &str) -> Result<String>;

    fn free_percent(&self) -> Option<u8> {
        outreach_core::local_pool::free_percent(&self.execute("LC_ALL=C memory_pressure").ok()?)
    }

    /// The first provider rejection since the caller last collected diagnostics.
    fn take_rejection(&self) -> Option<NyxRejection> {
        None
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
    rejection: Cell<Option<NyxRejection>>,
}

/// Only numeric, top-level response metadata can reach the attempt record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NyxRejection {
    pub http_status: Option<u16>,
    pub error_code: Option<u32>,
}

const DIAGNOSTIC_LIMIT: u64 = 16 * 1024;

fn rejection(stderr: &[u8], stdout: &str) -> Option<NyxRejection> {
    static STATUS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?i)\b(?:HTTP(?:/[0-9.]+)?(?: error)?|status(?: code)?|API error)",
            r"[\s:=(]*([45][0-9]{2})\b"
        ))
        .expect("HTTP status pattern")
    });
    let mut class = NyxRejection::default();
    for text in [String::from_utf8_lossy(stderr).as_ref(), stdout] {
        if text.len() as u64 > DIAGNOSTIC_LIMIT {
            continue;
        }
        let (prefix, json) = text.split_at(text.find('{').unwrap_or(text.len()));
        if class.http_status.is_none()
            && let Some(captures) = STATUS.captures(prefix)
        {
            class.http_status = captures[1].parse().ok();
        }
        if let Some(end) = json.rfind('}')
            && let Ok(value) = parse_unique(&json[..=end])
            && value["error"].is_string()
        {
            class.error_code = class
                .error_code
                .or_else(|| value["error_code"].as_u64().and_then(|n| n.try_into().ok()));
            class.http_status = class.http_status.or_else(|| {
                ["http_status", "status"].into_iter().find_map(|key| {
                    value[key]
                        .as_u64()
                        .filter(|n| (400..600).contains(n))
                        .map(|n| n as u16)
                })
            });
        }
        if class.http_status.is_some() && class.error_code.is_some() {
            break;
        }
    }
    (class != NyxRejection::default()).then_some(class)
}

#[allow(clippy::disallowed_methods)]
pub fn monotonic() -> Instant {
    Instant::now()
}

const OUTPUT_LIMIT: u64 = 1_048_576;
pub(super) const NYXID_COMMAND_LIMIT: usize = 8192;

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
    Ok(command)
}

impl<'a> Nyx<'a> {
    pub fn new(service: &'a str, principal: &'a str) -> Self {
        Self {
            service,
            principal,
            rejection: Cell::new(None),
        }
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
    fn take_rejection(&self) -> Option<NyxRejection> {
        self.rejection.take()
    }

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
            if self.rejection.get().is_none() {
                let stderr = read_after_exit(errors, deadline).unwrap_or_default();
                self.rejection
                    .set(rejection(&stderr, output.as_deref().unwrap_or_default()));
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
    fn only_numeric_nyxid_response_fields_survive() {
        let json = r#"{"error":"validation_error","error_code":1008,"message":"HTTP 500 secret"}"#;
        let expected = Some(NyxRejection {
            http_status: Some(400),
            error_code: Some(1008),
        });
        for prefix in [
            "HTTP 400",
            "HTTP/1.1 400 Bad Request",
            "API error (400)",
            "status code: 400",
        ] {
            assert_eq!(rejection(prefix.as_bytes(), json), expected);
            assert_eq!(
                rejection(format!("{prefix}: {json}").as_bytes(), ""),
                expected
            );
        }
        assert_eq!(rejection(b"", json).unwrap().http_status, None);
        assert_eq!(rejection(b"HTTP 429", "invalid").unwrap().error_code, None);
        assert_eq!(
            rejection(
                b"",
                r#"{"error":"validation_error","status":400,"error_code":1008}"#
            ),
            expected
        );
        for ignored in [
            "private input: 400",
            r#"{"error":"validation_error","message":"HTTP 400","error_code":"token"}"#,
            r#"{"error":"validation_error","error_code":-1,"status":999}"#,
            r#"{"error":"validation_error","error_code":1008,"error_code":1009}"#,
            r#"{"error":"validation_error","body":{"error_code":1008}}"#,
            r#"{"error":"validation_error","error_code":1008"#,
            r#"{"token":"private", "error_code":1008}"#,
        ] {
            assert_eq!(rejection(ignored.as_bytes(), ""), None);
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
