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
struct Fake {
    home: TempDir,
    scripts: RefCell<Vec<String>>,
    fault: &'static str,
}

impl Exec for Fake {
    fn execute(&self, script: &str) -> Result<String> {
        self.scripts.borrow_mut().push(script.into());
        let wire = Nyx {
            service: "fixture",
            principal: "operator",
        }
        .command(script)?;
        let args: Vec<_> = wire.get_args().map(|s| s.to_str().unwrap()).collect();
        assert_eq!(
            &args[..5],
            ["ssh", "exec", "fixture", "--principal", "operator"]
        );
        assert!(args[5].len() < 65_536);
        // The test sandbox disallows ps. Supply its two observations, but
        // still exercise the actual detached session, signals and cleanup.
        let shell = if Path::new("/bin/zsh").is_file() {
            "/bin/zsh -lc"
        } else {
            "sh -c"
        };
        let mut command = args[5]
            .replace("/bin/zsh -lc", shell)
            .replace("ps -p \"$pid\" -o pgid=", "echo \"$pid\"")
            .replace("ps -ww -p \"$pid\" -o command=", "echo \"$owner\"");
        if self.fault == "upload" && script.contains("base64 -D") {
            command = command.replace("shasum -a 256", "echo bad");
        }
        let out = Command::new("sh")
            .args(["-c", &command])
            .current_dir(self.home.path())
            .env("HOME", self.home.path())
            .env("ZDOTDIR", self.home.path())
            .stdin(Stdio::null())
            .output()?;
        if !out.status.success() {
            return failure("Fixture shell failed");
        }
        assert!(out.stdout.len() < 1_048_576);
        let mut response = String::from_utf8(out.stdout)?;
        if script.contains("dd if=") {
            match self.fault {
                "corrupt" => response.replace_range(..2, "AA"),
                "truncate" => response.truncate(100),
                _ => (),
            }
        }
        if self.fault == "launch" && script.contains("nohup") {
            return failure("Lost launch reply");
        }
        if self.fault == "cancel" && script.contains("echo running") {
            fs::write(self.home.path().join("stop"), "")?;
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

fn fake(fault: &'static str) -> Fake {
    let fake = Fake {
        home: tempfile::tempdir().unwrap(),
        scripts: RefCell::new(vec![]),
        fault,
    };
    for name in ["prompt.txt", "binding.json", "context.json", "staged.json"] {
        fs::write(fake.home.path().join(name), "{}").unwrap();
    }
    fake
}

fn exercise(exec: &Fake, cmd: &str) -> Result<()> {
    let dir = exec.home.path();
    Run {
        exec,
        directory: dir,
        root: "~/fixture root's",
        id: "job",
        revision: 42,
        token: "synthetic-nonce",
        cancel: &dir.join("stop"),
        interval: if exec.fault == "deadline" {
            Duration::from_secs(30)
        } else {
            Duration::from_millis(30)
        },
        timeout: Some(Duration::from_secs(
            if matches!(exec.fault, "timeout" | "deadline") {
                1
            } else {
                15
            },
        )),
    }
    .execute(&["sh".into(), "-c".into(), cmd.into()])
}

fn cleaned(exec: &Fake) {
    let root = exec.home.path().join("fixture root's");
    assert_eq!(root.read_dir().unwrap().count(), 0);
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
    assert!(count(">> \"$lock/input.b64\"") > 40);
    assert!(count("dd if=") > 2);
    assert!(count("echo running") > 1);
    assert_eq!(count("/bin/zsh -lc"), 1);
    assert_eq!(count("nohup"), 1);
    cleaned(&exec);
}

#[test]
fn no_partial_result_on_transport_errors_nonzero_exit_or_unsafe_output() {
    for fault in ["reserve", "upload", "corrupt", "truncate", "link", "codex"] {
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
fn timeout_cancellation_and_uncertain_launch_stop_only_the_recorded_group() {
    for fault in ["timeout", "cancel", "launch"] {
        let exec = fake(fault);
        let error = exercise(
            &exec,
            r#"trap 'touch "$HOME/stopped"; exit 0' TERM; sleep 30"#,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains(match fault {
                "timeout" => "timed out",
                "cancel" => "interrupted",
                _ => "Lost launch",
            }),
            "{error}"
        );
        let scripts = exec.scripts.borrow();
        let cleanup = scripts.last().unwrap();
        assert!(cleanup.contains("pid=$(cat \"$lock/pid\")"));
        assert!(cleanup.contains("kill -TERM \"-$pid\""));
        assert_eq!(scripts.iter().filter(|s| s.contains("nohup")).count(), 1);
        if fault == "timeout" {
            assert!(exec.home.path().join("stopped").exists());
        }
        cleaned(&exec);
    }
}

#[test]
fn status_written_between_polls_at_deadline_is_collected() {
    let exec = fake("deadline");
    exercise(&exec, "sleep 0.2; echo '{}' > result.json").unwrap();
    assert!(exec.home.path().join("result.json").is_file());
    cleaned(&exec);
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
    let run = Run {
        exec: &exec,
        directory,
        root: "~/fixture root's",
        id: "job",
        revision: 42,
        token: "synthetic-nonce",
        cancel: &cancel,
        interval: Duration::from_secs(1),
        timeout: None,
    };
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
    assert!(root_expression("~/a/../bad").is_err());
    assert!(root_expression("/").is_err());
}
