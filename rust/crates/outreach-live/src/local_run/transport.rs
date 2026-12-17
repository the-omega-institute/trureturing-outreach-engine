use super::{Result, failure, quote};
use outreach_canon::{SerializeOptions, dumps};
use outreach_core::{object, string};
use std::{
    io::Read,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

pub trait Exec {
    fn execute(&self, script: &str) -> Result<String>;

    fn execute_until(&self, script: &str, deadline: Instant) -> Result<String> {
        if monotonic() >= deadline {
            return failure("Exec deadline reached");
        }
        self.execute(script)
    }
}

pub struct Nyx<'a> {
    pub service: &'a str,
    pub principal: &'a str,
}

#[allow(clippy::disallowed_methods)]
pub fn monotonic() -> Instant {
    Instant::now()
}

const OUTPUT_LIMIT: u64 = 1_048_576;

impl Nyx<'_> {
    pub(super) fn command(&self, script: &str) -> Result<Command> {
        if [self.service, self.principal]
            .iter()
            .any(|s| s.trim().is_empty() || s.starts_with('-') || s.contains(char::is_control))
        {
            return failure("Invalid remote service or principal");
        }
        // A final marker also detects implementations that report success for
        // a failed remote shell, or silently truncate the captured response.
        let command = format!(
            "sh -c {}",
            quote(&format!(
                "set -eu\numask 077\n(\n{script}\n)\nprintf '\\nOUTREACH_OK\\n'"
            ))
        );
        let body = object([
            ("service", string(self.service)),
            ("principal", string(self.principal)),
            ("command", string(&command)),
        ]);
        if dumps(&body, SerializeOptions::default())?.len() > 60 * 1024 {
            return failure("NyxID exec request exceeds safe size");
        }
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
            .stderr(Stdio::null());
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
        let output = read_after_exit(reader, deadline)?;
        if !status.success() || output.len() as u64 > OUTPUT_LIMIT {
            return failure("NyxID exec failed or exceeded the capture limit");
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

fn read_after_exit(
    reader: mpsc::Receiver<std::io::Result<String>>,
    deadline: Instant,
) -> Result<String> {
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
    fn reader_can_finish_after_child_exits_at_deadline() {
        let (sender, reader) = mpsc::channel();
        let deadline = monotonic();
        let writer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            sender.send(Ok("OUTREACH_OK".into())).unwrap();
        });
        assert_eq!(read_after_exit(reader, deadline).unwrap(), "OUTREACH_OK");
        writer.join().unwrap();
    }
}
