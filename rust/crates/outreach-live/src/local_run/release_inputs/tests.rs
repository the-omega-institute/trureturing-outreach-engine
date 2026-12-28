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

const PROMPT: &str = "LOCAL RUNTIME:\nPRE-STAGED RELEASE INPUTS\n[]\nTask text.\n";
const REPO: &str = "fixture/repo";

fn local(directory: &Path) -> ReleaseSource<'_> {
    ReleaseSource {
        directory,
        cancel: None,
        deadline: monotonic() + Duration::from_secs(30),
    }
}

fn descriptor(name: &str, raw: &[u8]) -> Value {
    object([
        ("release_tag", string("sample")),
        ("name", string(name)),
        ("bytes", raw.len().into()),
        ("sha256", string(sha256(raw))),
    ])
}

#[test]
fn input_deadline_allows_transfer_time_only_for_assets_and_respects_the_run() {
    let now = monotonic();
    let after = |seconds| now + Duration::from_secs(seconds);
    let end = after(10_800);
    assert_eq!(input_deadline(now, end, None), after(60));
    assert_eq!(input_deadline(now, end, Some(0)), after(60));
    assert_eq!(input_deadline(now, end, Some(1)), after(61));
    assert_eq!(input_deadline(now, end, Some(9 * 1024 * 1024)), after(96));
    assert_eq!(
        input_deadline(now, end, Some(SAME_MACHINE_RELEASE_CAP)),
        after(4156)
    );
    assert_eq!(
        input_deadline(now, after(90), Some(9 * 1024 * 1024)),
        after(90)
    );
    assert_eq!(input_deadline(now, after(30), None), after(30));
}

#[test]
fn same_machine_installs_a_single_nine_mib_release() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("prompt.txt"), PROMPT).unwrap();
    let raw = vec![0x89; 9 * 1024 * 1024];
    let input = descriptor("large.bin", &raw);
    let omitted = local(dir.path())
        .stage_local(REPO, &input, |_| Ok(raw.clone()))
        .unwrap();
    assert_eq!(omitted, 0);
    assert!(fs::read(dir.path().join("assets/sample/large.bin")).unwrap() == raw);
}

#[test]
fn local_expands_verified_offloads_and_lists_only_the_selected_files() {
    let dir = tempfile::tempdir().unwrap();
    let source = local(dir.path());
    let prompt = dir.path().join("prompt.txt");
    fs::write(&prompt, PROMPT).unwrap();
    let pdf = b"%PDF-example\x00\xff";
    let file = descriptor("Invented 'draft'.pdf", pdf);
    let mut extra = descriptor("z-extra.pdf", b"");
    extra["bytes"] = (SAME_MACHINE_RELEASE_CAP - pdf.len()).into();
    let mut foreign = descriptor("foreign", b"");
    foreign["repository"] = string("fixture/other");
    let nested = Value::Array(vec![file.clone(), file, extra.clone(), extra, foreign]);
    let raw = canonical(&object([("fields", nested)])).unwrap();
    let stub = object([
        ("release_tag", string("sample")),
        ("asset", string("offload.json")),
        ("offloaded", true.into()),
        ("bytes", raw.len().into()),
        ("sha256", string(sha256(raw.as_bytes()))),
    ]);
    let inputs = Value::Array(vec![stub.clone(), stub]);
    let mut reads = Vec::new();
    let omitted = source
        .stage_local(REPO, &inputs, |input| {
            reads.push(s(&input["name"]).to_owned());
            match s(&input["name"]) {
                "offload.json" => Ok(raw.as_bytes().to_vec()),
                "Invented 'draft'.pdf" => Ok(pdf.to_vec()),
                _ => panic!("unexpected download"),
            }
        })
        .unwrap();
    assert_eq!(reads, ["offload.json", "Invented 'draft'.pdf"]);
    assert_eq!(omitted, 1);
    let offload = object([
        ("tag", string("sample")),
        ("name", string("offload.json")),
        ("path", string("assets/sample/offload.json")),
        ("bytes", raw.len().into()),
        ("sha256", string(sha256(raw.as_bytes()))),
    ]);
    let expected = canonical(&Value::Array(vec![asset(pdf), offload])).unwrap();
    let text = fs::read_to_string(&prompt).unwrap();
    assert_eq!(text, PROMPT.replace("[]", &expected));
    let path = dir.path().join("assets/sample/Invented 'draft'.pdf");
    assert_eq!(fs::read(&path).unwrap(), pdf);
    let json = dir.path().join("assets/sample/offload.json");
    assert_eq!(fs::read(&json).unwrap(), raw.as_bytes());
    assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 2);
    source
        .stage_local(REPO, &inputs, |_| panic!("reuse verified files"))
        .unwrap();
    fs::write(&path, vec![0; pdf.len()]).unwrap();
    source
        .stage_local(REPO, &inputs, |input| {
            assert_eq!(input["name"], "Invented 'draft'.pdf");
            Ok(pdf.to_vec())
        })
        .unwrap();
    assert_eq!(fs::read(path).unwrap(), pdf);
    assert_eq!(fs::read_to_string(prompt).unwrap(), text);
}

#[test]
fn local_missing_wrong_size_or_digest_never_installs_or_announces() {
    let dir = tempfile::tempdir().unwrap();
    let source = local(dir.path());
    let prompt = dir.path().join("prompt.txt");
    fs::write(&prompt, PROMPT).unwrap();
    let file = descriptor("example.pdf", b"abc");
    let path = dir.path().join("assets/sample/example.pdf");
    for bad in [b"ab".as_slice(), b"abcd", b"abC"] {
        let mut attempts = 0;
        let error = source
            .stage_local(REPO, &file, |_| {
                attempts += 1;
                Ok(bad.to_vec())
            })
            .unwrap_err();
        assert_eq!(attempts, 2);
        assert_eq!(error.to_string(), "Release input verification failed");
        assert!(!path.exists());
        assert_eq!(fs::read_to_string(&prompt).unwrap(), PROMPT);
    }
    let error = source
        .stage_local(REPO, &file, |_| Err(ReleaseFailure::Unavailable.into()))
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref(),
        Some(ReleaseFailure::Unavailable)
    ));
    assert!(!path.exists());
    assert_eq!(fs::read_to_string(prompt).unwrap(), PROMPT);
}

#[test]
fn local_rejects_linked_directories_and_destinations_before_download() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let source = local(dir.path());
    let outside = tempfile::tempdir().unwrap();
    let original = outside.path().join("original");
    fs::write(&original, b"abc").unwrap();
    let file = descriptor("example.pdf", b"abc");
    let refuse = || {
        let error = source
            .stage_local(REPO, &file, |_| panic!("unsafe path"))
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(ReleaseFailure::Verification)
        ));
    };
    let assets = dir.path().join("assets");
    let tag = assets.join("sample");
    for parent in [&assets, &tag] {
        symlink(outside.path(), parent).unwrap();
        refuse();
        fs::remove_file(parent).unwrap();
        fs::create_dir(parent).unwrap();
    }
    let dest = tag.join("example.pdf");
    symlink(&original, &dest).unwrap();
    refuse();
    fs::remove_file(&dest).unwrap();
    fs::hard_link(&original, &dest).unwrap();
    refuse();
    assert_eq!(fs::read(original).unwrap(), b"abc");
    assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 1);
}

#[test]
fn local_empty_and_over_cap_plans_need_no_files_or_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let mut large = descriptor("large", b"");
    large["bytes"] = (SAME_MACHINE_RELEASE_CAP + 1).into();
    for (inputs, count) in [(Value::Null, 0), (large, 1)] {
        let omitted = stage_local_inputs(dir.path(), REPO, &inputs, None, monotonic()).unwrap();
        assert_eq!(omitted, count);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn run_deadline_is_permanent_for_local_and_remote_release_staging() {
    let exec = fake("");
    let home = exec.home.path();
    let cancel = home.join("stop");
    let run = Run {
        deadline: monotonic(),
        ..runner(&exec, &cancel)
    };
    let file = descriptor("example.pdf", b"abc");
    let mut plan = ReleasePlan::default();
    include(&mut plan, &file, REPO).unwrap();
    for error in [
        stage_local_inputs(home, REPO, &file, None, run.deadline).unwrap_err(),
        run.stage_releases(REPO, plan).unwrap_err(),
    ] {
        assert_eq!(error.to_string(), "Release input transfer failed");
        let cause = error.source().unwrap();
        assert_eq!(cause.to_string(), "Remote Codex timed out");
        assert!(!transport::transient(cause));
    }
    assert!(exec.scripts.borrow().is_empty());
}

#[test]
fn network_failures_before_the_run_deadline_stay_transient() {
    let dir = tempfile::tempdir().unwrap();
    let source = local(dir.path());
    let file = descriptor("example.pdf", b"abc");
    for kind in [io::ErrorKind::TimedOut, io::ErrorKind::ConnectionReset] {
        let error = source
            .stage_local(REPO, &file, |_| Err(io::Error::from(kind).into()))
            .unwrap_err();
        assert_eq!(error.to_string(), "Release input temporarily unavailable");
        assert!(transport::transient(error.source().unwrap()));
    }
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
