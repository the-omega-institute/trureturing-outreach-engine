use outreach_ledger::incremental::{
    Checkpoints,
    format::Index,
    load_index,
    mock_transport::{Counters, MockTransport},
    store::{DirectoryStore, Storage},
};
use rusqlite::Connection;
use std::fs;
use tempfile::TempDir;

fn index<S: Storage>(c: &mut Checkpoints<S>) -> Index {
    let p = c.pointer().unwrap().clone();
    load_index(&mut c.store, &p.current).unwrap()
}
fn fixture(t: &TempDir, rows: usize, bytes: usize) -> Connection {
    let db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,payload BLOB)")
        .unwrap();
    for n in 0..rows {
        db.execute(
            "INSERT INTO tasks VALUES(?,zeroblob(?))",
            rusqlite::params![format!("synthetic-{n}"), bytes as i64],
        )
        .unwrap();
    }
    db
}
fn transport(t: &TempDir) -> MockTransport<DirectoryStore> {
    MockTransport::new(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        8,
        1000,
        0,
        0,
        1000,
    )
    .unwrap()
}

/// Review probe A: corruption reached by a changed save must be repaired from
/// verified local bytes, without leaving an unreconcilable pending obligation.
#[test]
fn changed_save_repairs_retained_audit_corruption_and_reopens() {
    let t = TempDir::new().unwrap();
    let mut db = fixture(&t, 80, 4096);
    let mut c = Checkpoints::open(transport(&t), &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let old = index(&mut c);
    let queue: outreach_canon::Value = outreach_canon::parse_unique(
        &fs::read_to_string(t.path().join("work/audit.json")).unwrap(),
    )
    .unwrap();
    let names = queue.as_array().unwrap();
    let target = names.last().unwrap().as_str().unwrap();
    let reference = old.closure().find(|r| r.name == target).unwrap();
    let remote = t.path().join("store").join(target);
    let mut bytes = fs::read(&remote).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&remote, bytes).unwrap();
    let mut c = Checkpoints::open(c.store, &t.path().join("work")).unwrap();
    for n in 0..names.len().div_ceil(4) {
        db.execute(
            "UPDATE tasks SET payload=? WHERE id='synthetic-0'",
            [format!("change-{n}")],
        )
        .unwrap();
        c.save(&mut db, "a").unwrap();
        assert!(c.store.pending().unwrap().is_none());
    }
    reference.verify(&fs::read(remote).unwrap()).unwrap();
    let c = Checkpoints::open(c.store, &t.path().join("work")).unwrap();
    assert_eq!(
        c.manifest().unwrap(),
        &outreach_ledger::incremental::scan::scan(&mut db).unwrap()
    );
}

#[test]
fn unrepairable_history_audit_fails_before_pending_and_preserves_queue() {
    let t = TempDir::new().unwrap();
    let mut db = fixture(&t, 80, 4096);
    let mut c = Checkpoints::open(transport(&t), &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    db.execute(
        "UPDATE tasks SET payload='first' WHERE id='synthetic-0'",
        [],
    )
    .unwrap();
    c.save(&mut db, "b").unwrap();
    let historical = index(&mut c);
    db.execute(
        "UPDATE tasks SET payload='second' WHERE id='synthetic-0'",
        [],
    )
    .unwrap();
    let parent = c.save(&mut db, "c").unwrap();
    let current = index(&mut c);
    let target = historical
        .closure()
        .find(|r| !current.closure().any(|now| now == *r))
        .unwrap();
    let queue = outreach_canon::canonical(&outreach_canon::Value::Array(vec![
        target.name.as_str().into(),
    ]))
    .unwrap();
    fs::write(t.path().join("work/audit.json"), &queue).unwrap();
    for directory in ["work", "work/cache", "work/validation/cache"] {
        let path = t.path().join(directory).join(&target.name);
        if path.exists() {
            fs::remove_file(path).unwrap();
        }
    }
    let remote = t.path().join("store").join(&target.name);
    let mut bad = fs::read(&remote).unwrap();
    *bad.last_mut().unwrap() ^= 1;
    fs::write(&remote, &bad).unwrap();
    db.execute(
        "UPDATE tasks SET payload='third' WHERE id='synthetic-0'",
        [],
    )
    .unwrap();
    assert!(c.save(&mut db, "c").is_err());
    assert!(c.store.pending().unwrap().is_none());
    assert_eq!(c.store.pointer().unwrap().unwrap(), parent.bytes().unwrap());
    assert_eq!(
        fs::read_to_string(t.path().join("work/audit.json")).unwrap(),
        queue
    );
    assert_eq!(fs::read(remote).unwrap(), bad);
    Checkpoints::open(c.store, &t.path().join("work")).unwrap();
}

/// Review probe B: the first save in a fresh hosted workspace reuses the bytes
/// that open just verified; the bootstrap only fetches history-only material.
#[test]
fn cold_writer_downloads_one_closure_then_bounded_first_save() {
    let t = TempDir::new().unwrap();
    let mut db = fixture(&t, 300, 65536);
    let mut c = Checkpoints::open(transport(&t), &t.path().join("work1")).unwrap();
    c.save(&mut db, "a").unwrap();
    let closure: u64 = index(&mut c).closure().map(|r| r.bytes).sum();
    drop(c);
    let mut c = Checkpoints::open(transport(&t), &t.path().join("work2")).unwrap();
    let open_bytes = c.store.counters.downloaded_bytes;
    assert!(open_bytes >= closure);
    db.execute("UPDATE tasks SET payload='x' WHERE id='synthetic-0'", [])
        .unwrap();
    c.store.counters = Counters::default();
    c.save(&mut db, "b").unwrap();
    let save_bytes = c.store.counters.downloaded_bytes;
    assert!(
        save_bytes < closure / 2,
        "cold save downloaded {save_bytes} of {closure}"
    );
    assert!(open_bytes + save_bytes < closure * 3 / 2);
}

#[test]
fn bootstrap_downloads_history_only_material_and_never_trusts_cache_hits() {
    let t = TempDir::new().unwrap();
    let mut db = fixture(&t, 80, 4096);
    let mut c = Checkpoints::open(transport(&t), &t.path().join("work1")).unwrap();
    c.save(&mut db, "a").unwrap();
    db.execute(
        "UPDATE tasks SET payload='first' WHERE id='synthetic-0'",
        [],
    )
    .unwrap();
    c.save(&mut db, "b").unwrap();
    let history = index(&mut c);
    db.execute(
        "UPDATE tasks SET payload='second' WHERE id='synthetic-0'",
        [],
    )
    .unwrap();
    c.save(&mut db, "c").unwrap();
    let current = index(&mut c);
    let history_only: u64 = history
        .closure()
        .filter(|r| !current.closure().any(|now| now == *r))
        .map(|r| r.bytes)
        .sum();
    assert!(history_only > 0);
    drop(c);
    let mut c = Checkpoints::open(transport(&t), &t.path().join("work2")).unwrap();
    c.store.counters = Counters::default();
    c.save(&mut db, "c").unwrap();
    let downloaded = c.store.counters.downloaded_bytes;
    assert!(downloaded >= history_only);
    assert!(downloaded < history_only + 100_000);
    assert_eq!(c.store.counters.uploaded_bytes, 0);
    // A new process with only local cache hits has no remote verification credit.
    drop(c);
    fs::remove_file(t.path().join("work2/audit.json")).unwrap();
    let mut c = Checkpoints::open(transport(&t), &t.path().join("work2")).unwrap();
    c.store.counters = Counters::default();
    c.save(&mut db, "c").unwrap();
    let closure: u64 = current.closure().map(|r| r.bytes).sum();
    assert!(c.store.counters.downloaded_bytes >= closure + history_only);
}

#[test]
fn interrupted_retained_repair_retries_under_lease_without_pending() {
    use outreach_ledger::incremental::store::FaultStore;
    let t = TempDir::new().unwrap();
    let mut db = fixture(&t, 80, 4096);
    let mut c =
        Checkpoints::open(FaultStore::new(transport(&t), None), &t.path().join("work")).unwrap();
    let parent = c.save(&mut db, "a").unwrap();
    let old = index(&mut c);
    let target = old.closure().next().unwrap();
    fs::write(
        t.path().join("work/audit.json"),
        format!("[\"{}\"]", target.name),
    )
    .unwrap();
    let path = t.path().join("store").join(&target.name);
    let mut bad = fs::read(&path).unwrap();
    *bad.last_mut().unwrap() ^= 1;
    fs::write(&path, bad).unwrap();
    c.store.fail_on = Some("delete:after".into());
    assert_eq!(
        c.save(&mut db, "a").unwrap_err().to_string(),
        "Injected storage failure"
    );
    assert!(!path.exists());
    assert!(c.store.pending().unwrap().is_none());
    let mut c = Checkpoints::open(c.store, &t.path().join("work")).unwrap();
    assert_eq!(c.save(&mut db, "a").unwrap(), parent);
    target.verify(&fs::read(path).unwrap()).unwrap();
}

#[test]
fn base_only_segment_pressure_skips_repeated_rebases_and_hard_fails_cleanly() {
    use outreach_ledger::incremental::spool::Options;
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch("CREATE TABLE pipeline_state(key TEXT PRIMARY KEY,payload BLOB)")
        .unwrap();
    for n in 0..150 {
        db.execute(
            "INSERT INTO pipeline_state VALUES(?,zeroblob(6000))",
            [format!("k{n:04}")],
        )
        .unwrap();
    }
    let options = Options {
        memory_ceiling: 65536,
        ..Default::default()
    };
    let mut c =
        Checkpoints::open_with_options(transport(&t), &t.path().join("work"), options).unwrap();
    c.save(&mut db, "a").unwrap();
    let original = index(&mut c);
    assert_eq!(original.closure().count(), 150);
    for len in [5999, 5998] {
        db.execute(
            "UPDATE pipeline_state SET payload=zeroblob(?) WHERE rowid=1",
            [len],
        )
        .unwrap();
        c.save(&mut db, "a").unwrap();
        let after = index(&mut c);
        assert_eq!(after.partitions[0].base, original.partitions[0].base);
        assert_eq!(after.closure().count(), 151);
        let usage = c.utilisation().unwrap();
        assert_eq!(usage.closure_segments, 151);
        assert_eq!(usage.index_bytes, after.bytes().unwrap().len());
        assert!(usage.closure_fraction() > 1.0);
        assert!(
            usage
                .capacity_warning
                .unwrap()
                .contains("fallback rebasing skipped")
        );
        assert!(usage.early_warning());
    }
    let parent = c.pointer().unwrap().clone();
    db.execute(
        "UPDATE pipeline_state SET payload=zeroblob(5997) WHERE rowid<=11",
        [],
    )
    .unwrap();
    assert!(
        c.save(&mut db, "a")
            .unwrap_err()
            .to_string()
            .contains("capacity exceeded")
    );
    assert!(c.store.pending().unwrap().is_none());
    assert_eq!(c.store.pointer().unwrap().unwrap(), parent.bytes().unwrap());
}

#[test]
fn index_records_writer_admission_and_default_restore_uses_it() {
    use outreach_ledger::incremental::{
        restore::{restore, restore_with_options},
        spool::Options,
    };
    let t = TempDir::new().unwrap();
    let mut db = fixture(&t, 80, 4096);
    let options = Options {
        memory_ceiling: 2 * 1024 * 1024,
        manifest_limit: 1024 * 1024,
        ..Default::default()
    };
    let mut c =
        Checkpoints::open_with_options(transport(&t), &t.path().join("work"), options.clone())
            .unwrap();
    c.save(&mut db, "a").unwrap();
    let mut i = index(&mut c);
    assert_eq!(i.admission.memory_ceiling, options.memory_ceiling);
    assert_eq!(i.admission.manifest_limit, options.manifest_limit);
    assert_eq!(Index::parse(&i.bytes().unwrap()).unwrap(), i);
    restore(&mut c.store, &i, &t.path().join("reader")).unwrap();
    i.admission.manifest_limit = 1;
    assert_eq!(
        restore(&mut c.store, &i, &t.path().join("reader"))
            .unwrap_err()
            .to_string(),
        "Capture metadata exceeds manifest limit"
    );
    // The explicit reader override still permits independently chosen limits.
    restore_with_options(&mut c.store, &i, &t.path().join("reader"), &options).unwrap();
    let mut wire =
        outreach_canon::parse_unique(std::str::from_utf8(&i.bytes().unwrap()).unwrap()).unwrap();
    wire["admission"]["ceiling"] = 1.into();
    assert!(Index::parse(outreach_canon::canonical(&wire).unwrap().as_bytes()).is_err());
}
