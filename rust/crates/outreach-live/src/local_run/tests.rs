use super::*;
use std::{
    cell::RefCell,
    fs,
    io::Read,
    process::{Command, Stdio},
    time::Duration,
};
use tempfile::TempDir;

// Run the actual wire commands against synthetic scratch directories only.
// Use a clean shell in place of a login profile, which may not exist on CI.
pub(super) struct Fake {
    pub(super) home: TempDir,
    pub(super) scripts: RefCell<Vec<String>>,
    deadlines: RefCell<Vec<Instant>>,
    fault: &'static str,
}

impl Exec for Fake {
    fn pause(&self, _: Duration, _: Option<&Path>) {}

    fn execute_until(&self, script: &str, deadline: Instant) -> Result<String> {
        if self.fault == "slow-status" && script.contains("echo running") {
            thread::sleep(deadline.saturating_duration_since(monotonic()));
            return Err(io::Error::from(io::ErrorKind::TimedOut).into());
        }
        if script.contains("set -- codex.jsonl") || script.contains("base64 < slice") {
            self.deadlines.borrow_mut().push(deadline);
        }
        if self.fault == "slow-logs" && self.deadlines.borrow().len() == 3 {
            // Snapshot and first slice succeeded, the next request timed out.
            return failure("NyxID exec timed out");
        }
        self.execute(script)
    }

    fn execute(&self, script: &str) -> Result<String> {
        self.scripts.borrow_mut().push(script.into());
        let count = self
            .scripts
            .borrow()
            .iter()
            .filter(|s| s.as_str() == script)
            .count();
        if self.fault == "bursts" && count <= 2
            || self.fault == "exhausted" && script.contains("tail -c +") && count <= 6
        {
            return Err(NyxRejection {
                http_status: Some(429),
                error_code: Some(1005),
                ..Default::default()
            }
            .into());
        }
        let mut lose_upload_reply = false;
        if self.fault.starts_with("part-") && script.contains("part=\"$lock/input-") {
            let attempt = self
                .scripts
                .borrow()
                .iter()
                .filter(|s| s.contains("part=\"$lock/input-"))
                .count();
            match (self.fault, attempt) {
                ("part-retry", 1) | ("part-down", _) => {
                    return Err(NyxRejection {
                        http_status: Some(if attempt == 1 { 429 } else { 503 }),
                        ..Default::default()
                    }
                    .into());
                }
                ("part-retry", 3) => lose_upload_reply = true,
                ("part-cancel", 1) => {
                    fs::write(self.home.path().join("stop"), "")?;
                    return Err(io::Error::from(io::ErrorKind::TimedOut).into());
                }
                _ => (),
            }
        }
        if script.contains("echo running") && self.fault.starts_with("poll-") {
            if self.fault == "poll-limited" {
                return Err(NyxRejection {
                    http_status: Some(429),
                    retry_after: Some(Duration::from_secs(3600)),
                    ..Default::default()
                }
                .into());
            }
            let n = self
                .scripts
                .borrow()
                .iter()
                .filter(|s| s.contains("echo running"))
                .count();
            if self.fault == "poll-recover" {
                match n {
                    6 => return Ok("running".into()),
                    12 => return Ok("0".into()),
                    _ => (),
                }
            }
            return Err(io::Error::from(io::ErrorKind::ConnectionReset).into());
        }
        // These tests supply a synthetic PID. Never send it a real signal.
        let signals = match self.fault {
            "race" => r#"printf '0\n' > "$lock/status"; return 1"#,
            "deadline" => r#"printf '0\n' > "$lock/status"; return 0"#,
            "unsafe-group" => r#"touch "$HOME/signals"; return 1"#,
            "owner" | "pgid" | "stuck" | "children" | "reuse" | "missing" => {
                r#"
                if test "$1" = -0; then
                    if test "$2" = "$pid"; then test ! -f "$HOME/gone"; return; fi
                    test ! -f "$HOME/empty"; return
                fi
                echo "$*" >> "$HOME/signals"
                if test "$1" = -KILL && test -f "$HOME/reap"; then touch "$HOME/empty"; fi
            "#
            }
            _ => "",
        };
        let script = if signals.is_empty() {
            script.to_owned()
        } else {
            format!(
                "fixture_kill() {{\n{signals}\n}}\n{}",
                script
                    .replace("kill ", "fixture_kill ")
                    .replace("perl -e 'print getpgrp(0)'", "echo 2345")
            )
        };
        let wire = Nyx::new("fixture", "operator").command(&script)?;
        let args: Vec<_> = wire.get_args().map(|s| s.to_str().unwrap()).collect();
        assert_eq!(args.len(), 7);
        assert_eq!(
            &args[..6],
            ["ssh", "exec", "fixture", "--principal", "operator", "--"]
        );
        assert!(args[6].len() <= transport::NYXID_COMMAND_LIMIT);
        check_command_patterns(args[6]).unwrap();
        // The test sandbox disallows ps. Supply its two observations, but
        // still exercise the actual detached session, signals and cleanup.
        let shell = if Path::new("/bin/zsh").is_file() {
            "/bin/zsh -lc"
        } else {
            "sh -c"
        };
        let group = if self.fault == "pgid" {
            "echo 7"
        } else {
            "echo \"$pid\""
        };
        let owner = match self.fault {
            "owner" => "echo unrelated",
            "reuse" => {
                r#"if test -f "$HOME/signals"; then echo unrelated; else echo worker "$run" "$lock" "$owner"; fi"#
            }
            _ => r#"echo worker "$run" "$lock" "$owner""#,
        };
        let mut command = args[6]
            .replace("/bin/zsh -lc", shell)
            .replace("ps -p \"$pid\" -o pgid=", group)
            .replace("ps -ww -p \"$pid\" -o command=", owner);
        if self.fault == "oversize" && script.contains("wc -c") {
            return Ok(format!("268435457\n{}", "0".repeat(64)));
        }
        if self.fault == "oversize-logs" && script.contains("wc -c") {
            return Ok(format!("16777217\n{}", "0".repeat(64)));
        }
        if self.fault == "upload" && script.contains(r#"$lock/input.hex"#) {
            command = command.replace("shasum -a 256", "echo bad");
        }
        if self.fault == "perl-unicode" {
            command = format!("PERL_UNICODE=S {command}");
        }
        let out = Command::new("sh")
            .args(["-c", &command])
            .current_dir(self.home.path())
            .env("HOME", self.home.path())
            .env("ZDOTDIR", self.home.path())
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.home.path().display()),
            )
            .env_remove("NYXID_PROFILE")
            .stdin(Stdio::null())
            .output()?;
        if !out.status.success() {
            return failure("Fixture shell failed");
        }
        if self.fault == "lost-replies" && count == 1 {
            return Err(io::Error::from(io::ErrorKind::TimedOut).into());
        }
        if lose_upload_reply {
            return Err(io::Error::from(io::ErrorKind::TimedOut).into());
        }
        assert!(out.stdout.len() < 1_048_576);
        let mut response = String::from_utf8(out.stdout)?;
        if script.contains("tail -c +") || script.contains("base64 < slice") {
            match self.fault {
                "corrupt" => response.replace_range(..2, "AA"),
                "corrupt-logs" if self.deadlines.borrow().len() == 3 => {
                    response.replace_range(..2, "XX")
                }
                "truncate" => response.truncate(100),
                "cancel-transfer" => fs::write(self.home.path().join("stop"), "")?,
                _ => (),
            }
        }
        if self.fault == "launch" && script.contains("nohup") {
            return failure("Lost launch reply");
        }
        if matches!(self.fault, "cancel" | "no-logs") && script.contains("echo running") {
            fs::write(self.home.path().join("stop"), "")?;
        }
        if matches!(self.fault, "no-logs" | "codex-no-logs") && script.contains("wc -c") {
            return failure("Unavailable logs");
        }
        if self.fault == "reserve" && script.contains("mkdir -p") {
            return failure("Lost reserve reply");
        }
        Ok(response
            .trim_end()
            .strip_suffix("\nOUTREACH_OK")
            .ok_or("Truncated")?
            .into())
    }
}

pub(super) fn fake(fault: &'static str) -> Fake {
    let fake = Fake {
        home: tempfile::tempdir().unwrap(),
        scripts: RefCell::new(vec![]),
        deadlines: RefCell::new(vec![]),
        fault,
    };
    for name in ["prompt.txt", "binding.json", "context.json", "staged.json"] {
        fs::write(fake.home.path().join(name), "{}").unwrap();
    }
    fs::create_dir(fake.home.path().join(".nyxid")).unwrap();
    std::os::unix::fs::symlink("/bin/sh", fake.home.path().join("nyxid")).unwrap();
    fake
}

pub(super) fn runner<'a>(exec: &'a Fake, cancel: &'a Path) -> Run<'a, Fake> {
    let dir = exec.home.path();
    Run {
        exec,
        directory: dir,
        root: "~/fixture root's",
        id: "job",
        revision: 42,
        token: "synthetic-nonce",
        cancel,
        interval: if exec.fault == "deadline" {
            Duration::from_secs(30)
        } else {
            Duration::from_millis(30)
        },
        deadline: monotonic()
            + match exec.fault {
                "timeout" | "slow-status" => Duration::from_secs(3),
                "deadline" => Duration::from_secs(2),
                _ => Duration::from_secs(120),
            },
    }
}

fn exercise(exec: &Fake, cmd: &str) -> Result<()> {
    runner(exec, &exec.home.path().join("stop")).execute(&["sh".into(), "-c".into(), cmd.into()])
}

fn cleaned(exec: &Fake) {
    let root = exec.home.path().join("fixture root's");
    assert_eq!(root.read_dir().unwrap().count(), 0);
}

#[test]
fn rate_bursts_and_lost_replies_at_every_step_launch_once() {
    for fault in ["bursts", "lost-replies"] {
        let exec = fake(fault);
        exercise(
            &exec,
            r#"echo one >> "$HOME/starts"; echo '{}' > result.json"#,
        )
        .unwrap();
        let home = exec.home.path();
        assert_eq!(fs::read_to_string(home.join("starts")).unwrap(), "one\n");
        assert!(home.join("result.json").exists());
        assert!(Reservation::load(home).unwrap().is_none());
        let scripts = exec.scripts.borrow();
        for command in [
            "mkdir -p",
            "part=",
            r#"$lock/input.hex"#,
            "nohup",
            "echo running",
            "COPYFILE_DISABLE",
            "tail -c +",
            "group_alive()",
        ] {
            assert!(
                scripts.iter().filter(|s| s.contains(command)).count() >= 2,
                "{command}"
            );
        }
        cleaned(&exec);
    }
}

#[test]
fn exhausted_download_reattaches_finished_result_and_all_outputs() {
    use std::os::unix::fs::PermissionsExt;
    let exec = fake("exhausted");
    let error = exercise(&exec, "echo session; echo error >&2; mkdir deliverables; echo report > deliverables/one; echo '{}' > result.json").unwrap_err();
    assert!(error.is::<CleanupUnconfirmed>());
    let home = exec.home.path();
    let cancel = home.join("stop");
    assert!(!home.join("result.json").exists());
    assert_eq!(
        fs::metadata(home.join(RESERVATION))
            .unwrap()
            .permissions()
            .mode()
            & 0o077,
        0
    );
    let mut saved = Reservation::load(home).unwrap().unwrap();
    assert!(saved.pending_since.is_some() && !saved.cleanup);
    assert_eq!(
        runner(&exec, &cancel)
            .recover(&mut saved, false, false)
            .unwrap(),
        Recovered::Collected
    );
    for (name, value) in [
        ("result.json", "{}"),
        ("codex.jsonl", "session"),
        ("codex.stderr.log", "error"),
        ("deliverables/one", "report"),
    ] {
        assert_eq!(fs::read_to_string(home.join(name)).unwrap().trim(), value);
    }
    assert_eq!(
        exec.scripts
            .borrow()
            .iter()
            .filter(|s| s.contains("nohup"))
            .count(),
        1
    );
    assert!(!home.join(RESERVATION).exists());
    cleaned(&exec);
}

#[test]
fn reattach_running_waits_on_original_pid_without_launching_again() {
    let exec = fake("");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    let mut saved = Reservation::create(&run).unwrap();
    run.reserve().unwrap();
    run.upload().unwrap();
    let launch = run
        .launch_script(&[
            "sh".into(),
            "-c".into(),
            r#"until test -f "$HOME/finish"; do sleep 0.1; done; echo '{}' > result.json"#.into(),
        ])
        .unwrap();
    let pid = run.launch(&launch).unwrap();
    assert_eq!(
        run.recover(&mut saved, false, false).unwrap(),
        Recovered::Running
    );
    assert_eq!(saved.pid, Some(pid));
    fs::write(home.join("finish"), "").unwrap();
    assert_eq!(
        run.recover(&mut saved, false, true).unwrap(),
        Recovered::Collected
    );
    assert_eq!(
        exec.scripts
            .borrow()
            .iter()
            .filter(|s| s.contains("nohup"))
            .count(),
        1
    );
    cleaned(&exec);
}

#[test]
fn obsolete_or_byte_different_binding_only_cleans_and_foreign_owner_is_untouched() {
    for fault in ["obsolete", "remote", "local", "foreign"] {
        let exec = fake("");
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        let mut saved = Reservation::create(&run).unwrap();
        run.reserve().unwrap();
        run.upload().unwrap();
        let root = home.join("fixture root's");
        let remote = root.join("job-r42");
        fs::write(remote.join("result.json"), "{}").unwrap();
        fs::write(remote.join("exit.status"), "0").unwrap();
        match fault {
            "foreign" => fs::write(root.join(".job.lock/owner"), "other").unwrap(),
            "remote" => fs::write(remote.join("binding.json"), "{}\n").unwrap(),
            "local" => fs::write(home.join("binding.json"), "{}\n").unwrap(),
            _ => (),
        }
        let result = run.recover(&mut saved, fault == "obsolete", false);
        if fault == "foreign" {
            assert!(result.unwrap_err().is::<CleanupUnconfirmed>());
            assert!(remote.join("result.json").exists());
            assert!(
                !exec
                    .scripts
                    .borrow()
                    .iter()
                    .any(|s| s.contains("kill -TERM"))
            );
        } else {
            assert_eq!(result.unwrap(), Recovered::Cleaned);
            cleaned(&exec);
        }
        assert!(!home.join("result.json").exists());
        assert!(
            !exec
                .scripts
                .borrow()
                .iter()
                .any(|s| s.contains("COPYFILE_DISABLE"))
        );
    }
}

#[test]
fn round_trip_large_compressed_files_and_detached_exit() {
    let exec = fake("");
    let path = exec.home.path();
    let mut payload = vec![0; 1_600_000];
    fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut payload)
        .unwrap();
    fs::write(path.join("prompt.txt"), &payload).unwrap();
    fs::create_dir(path.join("deliverables")).unwrap();
    fs::write(path.join("deliverables/stale"), "previous").unwrap();
    exercise(
        &exec,
        r#"
        test ! -e staged.json && test -f binding.json && test -f context.json || exit 2
        sleep 0.3
        echo '{"type":"thread.started","thread_id":"s"}'
        echo error >&2
        echo '{}' > result.json
        mkdir -p deliverables/nested
        cp prompt.txt deliverables/nested/file
    "#,
    )
    .unwrap();
    assert!(!path.join("deliverables/stale").exists());
    assert_eq!(
        fs::read_to_string(path.join("deliverables.superseded-synthetic-nonce/stale")).unwrap(),
        "previous"
    );
    assert_eq!(
        fs::read(path.join("deliverables/nested/file")).unwrap(),
        payload
    );
    assert_eq!(
        fs::read_to_string(path.join("result.json")).unwrap(),
        "{}\n"
    );
    assert_eq!(
        fs::read_to_string(path.join("codex.stderr.log")).unwrap(),
        "error\n"
    );
    assert!(
        fs::read_to_string(path.join("codex.jsonl"))
            .unwrap()
            .contains("thread.started")
    );
    let scripts = exec.scripts.borrow();
    let count = |needle: &str| scripts.iter().filter(|s| s.contains(needle)).count();
    assert!(count("part=\"$lock/input-") > 40);
    assert!(count("tail -c +") > 2);
    assert!(count("echo running") > 1);
    assert_eq!(count("/bin/zsh -lc"), 2); // Preflight and worker.
    assert_eq!(count("nohup"), 1);
    cleaned(&exec);
}

#[test]
fn missing_prerequisites_stop_in_the_reservation_call_before_mkdir() {
    for (name, message) in [
        ("nyxid", "nyxid is missing from the remote login PATH"),
        (".nyxid", "Remote NyxID state directory is missing"),
        ("perl", "Remote Perl hex decoder is unavailable"),
    ] {
        let exec = fake("");
        let home = exec.home.path();
        if name == "perl" {
            std::os::unix::fs::symlink("/usr/bin/false", home.join("perl")).unwrap();
        } else {
            fs::rename(home.join(name), home.join("absent")).unwrap();
        }
        let error = exercise(&exec, "exit 1").unwrap_err();
        assert!(error.is::<RemotePreflight>());
        assert_eq!(error.to_string(), message);
        assert_eq!(exec.scripts.borrow().len(), 1);
        assert!(!home.join("fixture root's").exists());
    }
}

#[test]
fn blocked_fields_fail_before_exec_or_superseding_deliverables() {
    let exec = fake("");
    let dir = exec.home.path();
    fs::create_dir(dir.join("deliverables")).unwrap();
    let cancel = dir.join("stop");
    for field in ["id", "root", "owner", "argv"] {
        let mut run = runner(&exec, &cancel);
        let mut args = vec!["codex".to_owned()];
        match field {
            "id" => run.id = "task-xHaLtx",
            "root" => run.root = "~/operator's jobs/rm -rf /",
            "owner" => run.token = "fixture-MKfs-nonce",
            _ => args.push("read 'rebootx'".into()),
        }
        assert_eq!(
            run.execute(&args).unwrap_err().to_string(),
            BLOCKED_COMMAND_ERROR
        );
        assert!(dir.join("deliverables").is_dir());
        assert!(exec.scripts.borrow().is_empty());
    }
}

#[test]
fn oversized_root_or_launch_is_rejected_before_reservation_or_local_changes() {
    let exec = fake("");
    let dir = exec.home.path();
    fs::create_dir(dir.join("deliverables")).unwrap();
    let cancel = dir.join("stop");
    let mut run = runner(&exec, &cancel);
    assert!(run.execute(&["'".repeat(512)]).is_err());
    let cleanup = transport::wrapped_command(&run.cleanup_script(Some(u32::MAX)).unwrap()).unwrap();
    let root = format!("{}{}", run.root, "x".repeat(8193 - cleanup.len()));
    run.root = &root;
    assert!(transport::wrapped_command(&run.launch_script(&["true".into()]).unwrap()).is_ok());
    assert!(run.execute(&["true".into()]).is_err());
    assert!(dir.join("deliverables").is_dir());
    assert!(exec.scripts.borrow().is_empty());
}

#[test]
fn refuses_to_replace_a_backup_before_reserving() {
    let exec = fake("");
    let dir = exec.home.path();
    fs::create_dir(dir.join("deliverables")).unwrap();
    fs::create_dir(dir.join("deliverables.superseded-synthetic-nonce")).unwrap();
    assert!(exercise(&exec, "exit 1").is_err());
    assert!(dir.join("deliverables").is_dir());
    assert!(exec.scripts.borrow().is_empty());
}

#[test]
fn no_partial_result_on_transport_errors_nonzero_exit_or_unsafe_output() {
    for fault in [
        "reserve", "upload", "corrupt", "truncate", "link", "codex", "oversize",
    ] {
        let exec = fake(fault);
        let command = match fault {
            "link" => {
                "mkdir deliverables; ln -s ../binding.json deliverables/bad; echo '{}' > result.json"
            }
            "codex" => "echo failed >&2; echo '{}' > result.json; exit 7",
            _ => "echo '{}' > result.json",
        };
        assert!(exercise(&exec, command).is_err(), "{fault}");
        assert!(!exec.home.path().join("result.json").exists());
        if fault == "oversize" {
            assert!(!exec.home.path().join("codex.jsonl").exists());
            assert!(
                !exec
                    .scripts
                    .borrow()
                    .iter()
                    .any(|s| s.contains("tail -c +"))
            );
        }
        if fault == "codex" {
            assert_eq!(
                fs::read_to_string(exec.home.path().join("codex.stderr.log")).unwrap(),
                "failed\n"
            );
        }
        cleaned(&exec);
    }
}

#[test]
fn failed_diagnostics_do_not_mask_a_nonzero_exit() {
    let exec = fake("codex-no-logs");
    let error = exercise(&exec, "exit 7").unwrap_err();
    assert_eq!(
        error.to_string(),
        "Remote Codex failed; inspect private run logs"
    );
    assert!(!exec.home.path().join("result.json").exists());
    cleaned(&exec);
}

#[test]
fn deadline_inside_status_call_stops_the_worker_and_reports_timeout() {
    let exec = fake("slow-status");
    let error = exercise(
        &exec,
        r#"trap 'touch "$HOME/stopped"; exit 0' TERM; sleep 30"#,
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "Remote Codex timed out");
    assert!(exec.home.path().join("stopped").exists());
    assert!(Reservation::load(exec.home.path()).unwrap().is_none());
    cleaned(&exec);
}

#[test]
fn timeout_cancellation_and_uncertain_launch_stop_only_the_recorded_group() {
    for fault in ["timeout", "cancel", "no-logs", "launch"] {
        let exec = fake(fault);
        let error = exercise(
            &exec,
            r#"trap 'touch "$HOME/stopped"; exit 0' TERM
               echo started; echo diagnostic >&2; echo incomplete > result.json; sleep 30"#,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains(match fault {
                "timeout" => "timed out",
                "cancel" | "no-logs" => "interrupted",
                _ => "Lost launch",
            }),
            "{error}"
        );
        let scripts = exec.scripts.borrow();
        let cleanup = scripts.last().unwrap();
        assert!(cleanup.contains("pid=$(cat \"$lock/pid\")"));
        assert!(cleanup.contains("kill -TERM \"-$pid\""));
        assert_eq!(scripts.iter().filter(|s| s.contains("nohup")).count(), 1);
        if fault != "launch" {
            assert_eq!(
                scripts
                    .iter()
                    .filter(|s| s.contains("set -- codex.jsonl codex.stderr.log"))
                    .count(),
                1
            );
            assert!(!exec.home.path().join("result.json").exists());
            if fault != "no-logs" {
                assert!(exec.home.path().join("codex.jsonl").is_file());
                assert!(exec.home.path().join("codex.stderr.log").is_file());
            }
        }
        if fault == "timeout" {
            assert!(exec.home.path().join("stopped").exists());
            assert_eq!(
                fs::read_to_string(exec.home.path().join("codex.stderr.log")).unwrap(),
                "diagnostic\n"
            );
        }
        cleaned(&exec);
    }
}

#[test]
fn cancellation_during_transfer_recovers_only_logs() {
    let exec = fake("cancel-transfer");
    let error = exercise(
        &exec,
        "echo diagnostic >&2; mkdir deliverables; echo '{}' > result.json",
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "Remote run interrupted");
    let home = exec.home.path();
    assert!(!home.join("result.json").exists());
    assert!(!home.join("deliverables").exists());
    assert_eq!(
        fs::read_to_string(home.join("codex.stderr.log")).unwrap(),
        "diagnostic\n"
    );
    assert_eq!(
        exec.scripts
            .borrow()
            .iter()
            .filter(|s| s.contains("set -- codex.jsonl codex.stderr.log"))
            .count(),
        1
    );
    cleaned(&exec);
}

#[test]
fn failure_logs_are_tailed_bounded_and_interruptible() {
    for fault in [
        "cancel",
        "cancel-transfer",
        "oversize-logs",
        "tails",
        "slow-logs",
        "corrupt-logs",
    ] {
        let exec = fake(fault);
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        run.reserve().unwrap();
        let dir = home.join("fixture root's/job-r42");
        let mut payload = vec![0; 3 * 1024 * 1024];
        fs::File::open("/dev/urandom")
            .unwrap()
            .read_exact(&mut payload)
            .unwrap();
        payload.extend_from_slice(b"last diagnostic");
        fs::write(dir.join("codex.jsonl"), &payload).unwrap();
        fs::write(dir.join("codex.stderr.log"), "error").unwrap();
        if fault == "cancel" {
            fs::write(&cancel, "").unwrap();
        }
        let result = run.download(false);
        let slices = exec
            .scripts
            .borrow()
            .iter()
            .filter(|s| s.contains("base64 < slice"))
            .count();
        match fault {
            "oversize-logs" => {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "Invalid Codex output metadata"
                );
                assert_eq!(slices, 0);
                continue;
            }
            "cancel-transfer" | "slow-logs" | "corrupt-logs" => {
                let reason = match fault {
                    "slow-logs" => "NyxID exec timed out",
                    "corrupt-logs" => "Invalid Codex log slice",
                    _ => "Remote run interrupted",
                };
                assert_eq!(result.unwrap_err().to_string(), reason);
                assert_eq!(slices, if fault == "corrupt-logs" { 2 } else { 1 });
            }
            _ => {
                result.unwrap();
                assert_eq!(slices, if fault == "cancel" { 1 } else { 8 });
            }
        }
        let log = fs::read(home.join("codex.jsonl")).unwrap();
        assert!(payload.ends_with(&log) && log.ends_with(b"last diagnostic"));
        assert_eq!(
            log.len(),
            if fault == "tails" {
                2 * 1024 * 1024
            } else {
                256 * 1024
            }
        );
        assert_eq!(fs::read(home.join("codex.stderr.log")).unwrap(), b"error");
        let deadlines = exec.deadlines.borrow();
        let extension = if fault == "cancel" { 0 } else { 35 };
        assert_eq!(deadlines[1] - deadlines[0], Duration::from_secs(extension));
        assert!(deadlines[1..].iter().all(|&end| end == deadlines[1]));
    }
}

#[test]
fn default_deadline_bounds_a_still_owned_worker() {
    let exec = fake("children");
    let cancel = exec.home.path().join("stop");
    let mut run = runner(&exec, &cancel);
    run.deadline = monotonic() + DEFAULT_TIMEOUT;
    run.reserve().unwrap();
    fs::write(
        exec.home.path().join("fixture root's/.job.lock/pid"),
        "4242",
    )
    .unwrap();
    run.deadline -= DEFAULT_TIMEOUT;
    let error = run.poll(4242).unwrap_err();
    assert_eq!(error.to_string(), "Remote Codex timed out");
}

#[test]
fn poll_collects_a_status_written_during_the_liveness_check() {
    let exec = fake("race");
    let cancel = exec.home.path().join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    fs::write(
        exec.home.path().join("fixture root's/.job.lock/pid"),
        "4242",
    )
    .unwrap();
    assert_eq!(run.poll(4242).unwrap(), 0);
}

#[test]
fn poll_retries_transient_exec_failures_and_resets_only_after_success() {
    for fault in ["poll-recover", "poll-down"] {
        let exec = fake(fault);
        let cancel = exec.home.path().join("stop");
        let run = runner(&exec, &cancel);
        let status = run.poll(4242);
        if fault == "poll-recover" {
            assert_eq!(status.unwrap(), 0);
            assert_eq!(exec.scripts.borrow().len(), 12);
        } else {
            assert!(transport::transient(status.unwrap_err().as_ref()));
            assert_eq!(exec.scripts.borrow().len(), 6);
        }
    }
}

#[test]
fn long_status_retry_preserves_the_worker_then_stops_it_at_the_first_due_probe() {
    let exec = fake("poll-limited");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    let err = run.execute(&["sleep".into(), "30".into()]).unwrap_err();
    assert!(err.is::<CleanupUnconfirmed>());
    let mut saved = Reservation::load(home).unwrap().unwrap();
    assert!(!saved.cleanup && saved.pid.is_some());
    assert!(saved.retry_at.unwrap() > saved.expires + Duration::from_secs(600));
    let calls = exec.scripts.borrow().len();
    assert!(run.recover(&mut saved, false, false).is_err());
    assert_eq!(exec.scripts.borrow().len(), calls);
    // Advance the fixture past both deadlines without sleeping an hour.
    saved.retry_at = Some(Duration::ZERO);
    saved.expires = Duration::ZERO;
    let err = run.recover(&mut saved, false, false).unwrap_err();
    assert_eq!(err.to_string(), "Remote Codex timed out");
    assert!(!home.join(RESERVATION).exists());
    cleaned(&exec);
}

#[test]
fn leader_stays_alive_after_publishing_status_until_verified_cleanup() {
    let exec = fake("");
    let cancel = exec.home.path().join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let pid = run
        .launch(&run.launch_script(&["true".into()]).unwrap())
        .unwrap();
    assert_eq!(run.poll(pid).unwrap(), 0);
    thread::sleep(Duration::from_millis(100));
    run.checked(&format!("kill -0 {pid}")).unwrap();
    run.cleanup(Some(pid)).unwrap();
    cleaned(&exec);
}

#[test]
fn cleanup_refuses_reserved_and_own_groups_before_probing() {
    let exec = fake("unsafe-group");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let lock = home.join("fixture root's/.job.lock");
    for pid in ["-1", "0", "1", "2345", "4294967297"] {
        fs::write(lock.join("pid"), pid).unwrap();
        let error = run.cleanup(None).unwrap_err();
        assert!(error.is::<CleanupUnconfirmed>());
        assert!(
            error
                .to_string()
                .contains("Refusing to signal unsafe process group")
        );
        assert!(!home.join("signals").exists());
        assert!(!lock.join("stopping").exists());
    }
}

#[test]
fn empty_group_without_stopping_record_preserves_reservation_and_reports_run() {
    let exec = fake("missing");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let lock = home.join("fixture root's/.job.lock");
    fs::write(lock.join("pid"), "4242").unwrap();
    fs::write(home.join("empty"), "").unwrap();
    let error = run.cleanup(Some(4242)).unwrap_err();
    assert!(error.is::<CleanupUnconfirmed>());
    assert_eq!(
        error.to_string(),
        "Remote cleanup unconfirmed for job-r42. Empty group without a stopping record. \
         Manually check the reservation and process group before retrying."
    );
    assert_eq!(exec.scripts.borrow().len(), 2); // Reservation and a single cleanup.
    assert!(lock.join("pid").is_file());
    assert!(!lock.join("stopping").exists());
    assert!(home.join("fixture root's/job-r42").is_dir());
    assert!(!home.join("signals").exists());
}

#[test]
fn cleanup_refuses_an_unowned_group_even_after_status_or_term() {
    for fault in ["missing", "reuse"] {
        let exec = fake(fault);
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        run.reserve().unwrap();
        let lock = home.join("fixture root's/.job.lock");
        fs::write(lock.join("pid"), "4242").unwrap();
        fs::write(lock.join("status"), "0").unwrap();
        if fault == "missing" {
            fs::write(home.join("gone"), "").unwrap();
        }
        assert!(run.cleanup(Some(4242)).is_err());
        assert!(home.join("fixture root's/job-r42").exists());
        if fault == "reuse" {
            assert_eq!(
                fs::read_to_string(home.join("signals")).unwrap(),
                "-TERM -4242\n"
            );
            // The original group is now empty, while the unrelated PID lives on.
            fs::write(home.join("empty"), "").unwrap();
            run.cleanup(Some(4242)).unwrap();
            cleaned(&exec);
        } else {
            assert!(!home.join("signals").exists());
        }
    }
}

#[test]
fn reused_pid_or_wrong_group_never_receives_a_signal() {
    for fault in ["owner", "pgid"] {
        let exec = fake(fault);
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        run.reserve().unwrap();
        fs::write(home.join("fixture root's/.job.lock/pid"), "4242").unwrap();
        if fault == "owner" {
            let error = run.poll(4242).unwrap_err();
            assert!(error.to_string().contains("without a status"));
        }
        assert!(run.cleanup(Some(4242)).is_err());
        assert!(!home.join("signals").exists());
        assert!(home.join("fixture root's/job-r42").exists());
    }
}

#[test]
fn cleanup_requires_the_pid_record_for_a_known_launch() {
    let exec = fake("missing");
    let cancel = exec.home.path().join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let error = run.cleanup(Some(4242)).unwrap_err();
    assert!(error.is::<CleanupUnconfirmed>());
    assert_eq!(error.to_string(), "Remote cleanup unconfirmed");
    assert!(exec.home.path().join("fixture root's/job-r42").exists());
}

#[test]
fn completed_leader_requires_an_empty_group_before_removal() {
    for fault in ["children", "stuck"] {
        let exec = fake(fault);
        let home = exec.home.path();
        let cancel = home.join("stop");
        let run = runner(&exec, &cancel);
        run.reserve().unwrap();
        let lock = home.join("fixture root's/.job.lock");
        fs::write(lock.join("pid"), "4242").unwrap();
        fs::write(lock.join("status"), "0").unwrap();
        if fault == "children" {
            fs::write(home.join("reap"), "").unwrap();
            run.cleanup(Some(4242)).unwrap();
            cleaned(&exec);
        } else {
            assert!(run.cleanup(Some(4242)).is_err());
            assert!(lock.exists());
            assert!(home.join("fixture root's/job-r42").exists());
        }
        let signals = fs::read_to_string(home.join("signals")).unwrap();
        assert_eq!(
            signals,
            "-TERM -4242\n-KILL -4242\n".repeat(if fault == "children" { 1 } else { 3 })
        );
    }
}

#[test]
fn status_written_between_polls_at_deadline_is_collected() {
    let exec = fake("deadline");
    let cancel = exec.home.path().join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    fs::write(
        exec.home.path().join("fixture root's/.job.lock/pid"),
        "4242",
    )
    .unwrap();
    // The first probe reports running while committing status. Leave time
    // for another probe even though the interval exceeds the limit.
    assert_eq!(run.poll(4242).unwrap(), 0);
    assert_eq!(
        exec.scripts
            .borrow()
            .iter()
            .filter(|s| s.contains("echo running"))
            .count(),
        2
    );
}

#[test]
fn retried_own_partial_reservation_cleans_only_verified_state() {
    for with_run in [false, true] {
        let exec = fake("");
        let root = exec.home.path().join("fixture root's");
        let lock = root.join(".job.lock");
        fs::create_dir_all(&lock).unwrap();
        fs::write(lock.join("owner"), "synthetic-nonce").unwrap();
        if with_run {
            fs::create_dir(root.join("job-r42")).unwrap();
        }
        let error = exercise(&exec, "exit 0").unwrap_err();
        assert!(!error.is::<RemotePreflight>());
        assert_eq!(lock.exists(), with_run);
        assert_eq!(root.join("job-r42").exists(), with_run);
        assert_eq!(
            Reservation::load(exec.home.path()).unwrap().is_some(),
            with_run
        );
        if with_run {
            assert_eq!(
                error.downcast_ref::<CleanupUnconfirmed>().unwrap().reason(),
                permanent("missing-identity")
            );
        }
    }
}

#[test]
fn recovery_quarantines_dead_and_foreign_workers_without_cleanup() {
    let exec = fake("missing");
    let directory = exec.home.path();
    let cancel = directory.join("stop");
    let run = runner(&exec, &cancel);
    let mut saved = Reservation::create(&run).unwrap();
    run.reserve().unwrap();
    run.upload().unwrap();
    let root = directory.join("fixture root's");
    let lock = root.join(".job.lock");
    fs::write(lock.join("pid"), "4242").unwrap();
    fs::write(root.join("job-r42/pid"), "4242").unwrap();
    fs::write(directory.join("gone"), "").unwrap();
    for marker in ["dead", "foreign"] {
        if marker == "foreign" {
            fs::write(lock.join("owner"), "other").unwrap();
        }
        let err = run.recover(&mut saved, false, false).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CleanupUnconfirmed>().unwrap().reason(),
            permanent(marker)
        );
        assert!(!directory.join("signals").exists());
        assert!(lock.exists());
    }
}

#[test]
fn another_revision_owns_the_reservation() {
    let exec = fake("");
    let root = exec.home.path().join("fixture root's");
    let lock = root.join(".job.lock");
    fs::create_dir_all(&lock).unwrap();
    fs::write(lock.join("owner"), "another-reservation").unwrap();
    fs::create_dir(root.join("job-r41")).unwrap();
    assert!(
        exercise(&exec, "exit 0")
            .unwrap_err()
            .to_string()
            .contains("reserved")
    );
    assert!(root.join("job-r41").exists());
    assert!(!root.join("job-r42").exists());
    assert_eq!(
        fs::read_to_string(lock.join("owner")).unwrap(),
        "another-reservation"
    );
    assert!(!exec.scripts.borrow().iter().any(|s| s.contains("nohup")));
}

#[test]
fn cleanup_does_not_delete_a_replacement_directory() {
    let exec = fake("");
    let root = exec.home.path().join("fixture root's");
    let directory = exec.home.path();
    let cancel = directory.join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    fs::rename(root.join("job-r42"), root.join("other")).unwrap();
    fs::create_dir(root.join("job-r42")).unwrap();
    fs::write(root.join("job-r42/foreign"), "untouched").unwrap();
    assert!(run.cleanup(None).is_err());
    assert_eq!(
        fs::read_to_string(root.join("job-r42/foreign")).unwrap(),
        "untouched"
    );
}

#[test]
fn refuses_unowned_directory_and_traversal() {
    let exec = fake("");
    let dir = exec.home.path().join("fixture root's/job-r42");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(".owner"), "elsewhere").unwrap();
    assert!(exercise(&exec, "exit 0").is_err());
    assert_eq!(fs::read_to_string(dir.join(".owner")).unwrap(), "elsewhere");
    assert!(!safe_id("../job"));
    assert!(!safe_id("job-\u{ff10}"));
    assert!(!safe_id("job-\u{00e9}"));
    assert!(safe_id("job_1.a-2"));
    assert!(root_expression("~/a/../bad").is_err());
    assert!(root_expression("/").is_err());
}
