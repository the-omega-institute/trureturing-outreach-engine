use super::*;
use crate::local_run::{
    tests::{fake, runner},
    transport::{check_command_patterns, wrapped_command},
};
use outreach_core::{object, string};
use std::cell::Cell;

fn asset(data: &[u8]) -> Value {
    object([
        ("tag", string("sample")),
        ("name", string("Invented 'draft'.pdf")),
        ("path", string("assets/sample/Invented 'draft'.pdf")),
        ("bytes", data.len().into()),
        ("sha256", string(sha256(data))),
    ])
}

#[test]
fn resume_verified_prefix_reuse_then_replace_same_size_corruption() {
    let exec = fake("");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let bytes: Vec<_> = (0..=255u8).cycle().take(35_001).collect();
    let encoded = hex(&bytes);
    let input = asset(&bytes);
    let digest = s(&input["sha256"]);
    let file = home.join("fixture root's/job-r42").join(s(&input["path"]));
    let part = home.join(format!("fixture root's/.job.lock/asset-{digest}.hex"));
    fs::write(&part, &encoded[..5999]).unwrap();
    run.release_file(&input, || Ok(bytes.clone())).unwrap();
    assert_eq!(fs::read(&file).unwrap(), bytes);
    let scripts = exec.scripts.borrow();
    let writes: Vec<_> = scripts
        .iter()
        .filter(|cmd| cmd.contains("offset="))
        .collect();
    assert!(writes.len() >= 3 && writes[0].contains("offset=5999\n"));
    for script in scripts.iter() {
        let wire = wrapped_command(script).unwrap();
        check_command_patterns(&wire).unwrap();
        assert!(wire.len() <= 8192 - 128);
        assert!(!wire.contains("draft"));
    }
    drop(scripts);
    run.release_file(&input, || panic!("must reuse verified file"))
        .unwrap();
    fs::write(&file, vec![0; bytes.len()]).unwrap();
    // A plausible length and valid hex, but the digest is wrong. Insist
    // on recreation before any append, not a retry after a bad assembly.
    fs::write(&part, "ffff").unwrap();
    exec.scripts.borrow_mut().clear();
    run.release_file(&input, || Ok(bytes.clone())).unwrap();
    let scripts = exec.scripts.borrow();
    let mut writes = scripts
        .iter()
        .filter(|s| s.contains("set -C") || s.contains("offset="));
    assert!(writes.next().unwrap().contains("set -C"));
    assert!(writes.next().unwrap().contains("offset=0\n"));
    drop(scripts);
    assert_eq!(fs::read(&file).unwrap(), bytes);
    assert!(!part.exists());
    run.cleanup(None).unwrap();
    assert!(!file.exists());
}

#[test]
fn replaying_an_append_at_the_same_offset_is_idempotent() {
    let exec = fake("");
    let cancel = exec.home.path().join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let sha = sha256(b"synthetic-part");
    let part = exec
        .home
        .path()
        .join(format!("fixture root's/.job.lock/asset-{sha}.hex"));
    fs::write(&part, "").unwrap();
    let append = append_script(&sha, 0, "deadbeef");
    for _ in 0..2 {
        run.checked(&append).unwrap();
        assert_eq!(fs::read(&part).unwrap(), b"deadbeef");
    }
    assert_eq!(
        run.call(&append_script(&sha, 1, "deadbeef"))
            .unwrap()
            .trim(),
        "mismatch"
    );
    assert_eq!(fs::read_to_string(&part).unwrap(), "deadbeef");
    run.cleanup(None).unwrap();
}

#[test]
fn unicode_perl_defaults_preserve_literal_paths_and_binary_files() {
    let exec = fake("perl-unicode");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let raw = [0, 0x80, 0xff, 0x0a];
    let mut input = asset(&raw);
    input["tag"] = string("例");
    input["name"] = string("样稿.bin");
    input["path"] = string("assets/例/样稿.bin");
    run.release_file(&input, || Ok(raw.to_vec())).unwrap();
    let file = home.join("fixture root's/job-r42").join(s(&input["path"]));
    assert_eq!(fs::read(file).unwrap(), raw);
    run.cleanup(None).unwrap();
}

#[test]
fn blocked_name_or_tag_is_refused_before_any_file_request() {
    let exec = fake("");
    let cancel = exec.home.path().join("stop");
    let run = runner(&exec, &cancel);
    for (key, literal) in [("name", "sample-MkFs 'draft'.pdf"), ("tag", "xHaLtx")] {
        let mut input = asset(b"sample");
        input[key] = string(literal);
        let err = run
            .release_file(&input, || panic!("unexpected download"))
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Release input path contains a blocked pattern"
        );
    }
    assert!(exec.scripts.borrow().is_empty());
}

#[test]
fn preflight_refusal_cleans_an_owned_interrupted_upload() {
    let exec = fake("");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    fs::write(
        home.join("binding.json"),
        r#"{"task_id":"job","task_revision":42,"request_hash":"invented"}"#,
    )
    .unwrap();
    let mut record = crate::local_run::Reservation::create(&run).unwrap();
    record.staging = Some(sha256(b"previous selection"));
    record.save(home).unwrap();
    run.reserve().unwrap();
    let input = object([
        ("release_tag", string("sample")),
        ("name", string("z-HaLt.pdf")),
        ("bytes", 0.into()),
        ("sha256", string(sha256(b""))),
    ]);
    let err = run
        .execute_with_inputs(&["codex".into()], None, "fixture/repo", &input)
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref(),
        Some(ReleaseFailure::BlockedPath)
    ));
    assert!(!home.join(crate::local_run::RESERVATION).exists());
    assert_eq!(home.join("fixture root's").read_dir().unwrap().count(), 0);
    assert!(!exec.scripts.borrow().iter().any(|s| s.contains("nohup")));
}

#[test]
fn empty_release_decodes_without_an_append_and_malformed_hex_is_refused() {
    let exec = fake("");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let input = asset(b"");
    run.release_file(&input, || Ok(Vec::new())).unwrap();
    let file = home.join("fixture root's/job-r42").join(s(&input["path"]));
    assert!(fs::read(file).unwrap().is_empty());
    assert!(!exec.scripts.borrow().iter().any(|s| s.contains("offset=")));
    let decode = format!(r#"{DECODE_HEX} < "$lock/test.hex" > /dev/null"#);
    let part = home.join("fixture root's/.job.lock/test.hex");
    fs::write(&part, "00af").unwrap();
    run.checked(&decode).unwrap();
    for bad in ["a", "00AF", "0g", "0\n"] {
        fs::write(&part, bad).unwrap();
        assert!(run.checked(&decode).is_err());
    }
    run.cleanup(None).unwrap();
}

#[test]
fn every_append_is_the_fixed_wrapper_plus_lowercase_hex() {
    let exec = fake("");
    let cancel = exec.home.path().join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let bytes: Vec<_> = (0..=255u8).cycle().take(15_123).collect();
    let input = asset(&bytes);
    let sha = s(&input["sha256"]);
    run.release_file(&input, || Ok(bytes.clone())).unwrap();
    let expected: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let capacity = 2 * run
        .upload_capacity_bytes(&append_script(sha, usize::MAX, ""))
        .unwrap();
    let scripts = exec.scripts.borrow();
    let writes: Vec<_> = scripts.iter().filter(|s| s.contains("offset=")).collect();
    assert_eq!(writes.len(), expected.len().div_ceil(capacity));
    for (i, script) in writes.into_iter().enumerate() {
        let offset = i * capacity;
        let payload = &expected[offset..expected.len().min(offset + capacity)];
        let empty = run.checked_script(&append_script(sha, offset, "")).unwrap();
        let fixed = wrapped_command(&empty).unwrap();
        let wire = wrapped_command(script).unwrap();
        assert_eq!(
            wire,
            fixed.replace("data=\"\"", &format!("data=\"{payload}\""))
        );
        check_command_patterns(&wire).unwrap();
        assert!(wire.len() <= 8192 - 128);
    }
    drop(scripts);
    run.cleanup(None).unwrap();
}

#[test]
fn quoted_root_and_maximum_fields_leave_a_full_margin_for_hex() {
    let exec = fake("");
    let cancel = exec.home.path().join("stop");
    let run = Run {
        root: &format!("~/{}", "operator's shared jobs/".repeat(32)),
        id: &"i".repeat(120),
        revision: u64::MAX,
        token: &"t".repeat(120),
        ..runner(&exec, &cancel)
    };
    let sha = "f".repeat(64);
    let capacity = run
        .upload_capacity_bytes(&append_script(&sha, usize::MAX, ""))
        .unwrap();
    let body = append_script(&sha, usize::MAX, &"ad".repeat(capacity));
    let wire = wrapped_command(&run.checked_script(&body).unwrap()).unwrap();
    assert!((8063..=8064).contains(&wire.len()));
    check_command_patterns(&wire).unwrap();
}

#[test]
fn size_and_sha_are_mandatory_before_transfer_and_after_assembly() {
    let exec = fake("");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = runner(&exec, &cancel);
    run.reserve().unwrap();
    let input = asset(b"synthetic");
    for bad in [b"syntheti".as_slice(), b"synthetic!", b"synthetiC"] {
        assert!(run.release_file(&input, || Ok(bad.to_vec())).is_err());
    }
    assert!(!exec.scripts.borrow().iter().any(|s| s.contains("offset=")));
    let target = home.join("fixture root's/job-r42/assets");
    fs::create_dir_all(target.join("sample")).unwrap();
    let outside = home.join("outside");
    fs::write(&outside, b"synthetic").unwrap();
    std::os::unix::fs::symlink(&outside, target.join("sample/Invented 'draft'.pdf")).unwrap();
    assert!(
        run.release_file(&input, || Ok(b"synthetic".to_vec()))
            .is_err()
    );
    assert_eq!(fs::read(outside).unwrap(), b"synthetic");
    run.cleanup(None).unwrap();
}

#[test]
fn transfer_model_at_bundle_cap_counts_fully_wrapped_calls() {
    struct Meter(Cell<usize>);
    impl Exec for Meter {
        fn execute(&self, script: &str) -> Result<String> {
            let wire = wrapped_command(script)?;
            assert!(wire.len() <= 8192 - 128);
            check_command_patterns(&wire)?;
            self.0.set(self.0.get() + 1);
            Ok(String::new())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let exec = Meter(Cell::new(0));
    let run = Run {
        exec: &exec,
        directory: dir.path(),
        root: "~/outreach-runs",
        id: "job-invented",
        revision: 12,
        cancel: &dir.path().join("stop"),
        interval: Duration::ZERO,
        token: "run-012345678901234567890123",
        deadline: monotonic() + Duration::from_secs(60),
    };
    let data = vec![0x89; CAP];
    let sha = sha256(&data);
    let empty = append_script(&sha, usize::MAX, "");
    let overhead = wrapped_command(&run.checked_script(&empty).unwrap())
        .unwrap()
        .len();
    let capacity = run.upload_capacity_bytes(&empty).unwrap();
    assert_eq!(capacity, (8192 - 128 - overhead) / 2);
    assert!(run.send_release(&hex(&data), 0, &sha).unwrap());
    let calls = exec.0.get();
    let slots = Duration::from_millis(500 * calls as u64);
    eprintln!(
        "cap={CAP} overhead={overhead} bytes_per_call={capacity} calls={calls} pace_ms=500 dispatch_seconds={}",
        slots.as_secs_f64()
    );
    assert_eq!(calls, CAP.div_ceil(capacity));
    assert!(slots < crate::local_run::DEFAULT_TIMEOUT / 8);
}
