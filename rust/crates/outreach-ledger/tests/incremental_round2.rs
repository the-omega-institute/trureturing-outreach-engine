use outreach_ledger::incremental::{
    Checkpoints,
    format::Index,
    load_index,
    mock_transport::{Counters, MockTransport},
    routing,
    scan::{Row, Schema},
    spool::Options,
    store::{DirectoryStore, Storage},
};
use rusqlite::Connection;
use std::collections::{BTreeMap, BTreeSet};
use tempfile::TempDir;

fn index<S: Storage>(c: &mut Checkpoints<S>) -> Index {
    let p = c.pointer().unwrap().clone();
    load_index(&mut c.store, &p.current).unwrap()
}

#[test]
fn admitted_multicell_boundary_row_survives_later_saves() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    let cols: Vec<String> = (1..=14).map(|i| format!("c{i} INTEGER")).collect();
    db.execute_batch(&format!(
        "CREATE TABLE payloads({}, b BLOB)",
        cols.join(",")
    ))
    .unwrap();
    // Legacy capture admitted this exact charge, but legacy decode rejected it.
    // Keep that original counterexample as well as the new exact-boundary test.
    let ceiling = 2 * 1024 * 1024;
    let s = ceiling / 10 - 552;
    let ones = vec!["1"; 14].join(",");
    db.execute(
        &format!("INSERT INTO payloads VALUES({ones}, zeroblob({s}))"),
        [],
    )
    .unwrap();
    let options = Options {
        memory_ceiling: ceiling,
        extra_tables: BTreeSet::from(["payloads".to_string()]),
        ..Default::default()
    };
    let mut c = Checkpoints::open_with_options(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
        options,
    )
    .unwrap();
    let first = c.save(&mut db, "a");

    first.unwrap();
    db.execute("INSERT INTO payloads(c1) VALUES(2)", [])
        .unwrap();
    let second = c.save(&mut db, "a");
    second.unwrap();
    db.execute("DELETE FROM payloads WHERE c1=2", []).unwrap();
    db.execute("UPDATE payloads SET c2=5", []).unwrap();
    let third = c.save(&mut db, "a");
    third.unwrap();
}

#[test]
fn routing_rejects_short_rows_without_panicking() {
    let schema = Schema {
        entries: vec![],
        columns: BTreeMap::from([(
            "tasks".to_string(),
            vec!["id".to_string(), "payload".to_string()],
        )]),
        user_version: 0,
        application_id: 0,
        encoding: "UTF-8".into(),
    };
    let r = std::panic::catch_unwind(|| {
        routing::bucket(
            &Row {
                table: "tasks".into(),
                rowid: 1,
                values: vec![],
            },
            &schema,
            &BTreeSet::new(),
        )
    });
    assert_eq!(
        r.expect("routing must not panic").unwrap_err().to_string(),
        "Row column count mismatch"
    );
}

#[test]
fn writer_downloads_are_bounded_for_changes_and_noops() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,payload BLOB);")
        .unwrap();
    for n in 0..300 {
        db.execute(
            "INSERT INTO tasks VALUES(?,zeroblob(65536))",
            [format!("synthetic-{n}")],
        )
        .unwrap();
    }
    let store = MockTransport::new(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        32,
        1000,
        10,
        0,
        100,
    )
    .unwrap();
    let mut c = Checkpoints::open(store, &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let closure: u64 = index(&mut c).closure().map(|r| r.bytes).sum();
    db.execute("UPDATE tasks SET payload='x' WHERE id='synthetic-0'", [])
        .unwrap();
    c.store.counters = Counters::default();
    c.save(&mut db, "a").unwrap();
    assert!(
        c.store.counters.downloaded_bytes < closure / 2,
        "writer downloaded {} of {closure} bytes",
        c.store.counters.downloaded_bytes
    );
    c.store.counters = Counters::default();
    c.save(&mut db, "a").unwrap();
    assert!(c.store.counters.downloaded_bytes < closure / 2);
}

#[test]
fn closure_pressure_rebases_below_row_and_byte_thresholds() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch("CREATE TABLE pipeline_state(key TEXT PRIMARY KEY,payload BLOB);")
        .unwrap();
    let tx = db.transaction().unwrap();
    for n in 0..820 {
        tx.execute(
            "INSERT INTO pipeline_state VALUES(?,zeroblob(32768))",
            [format!("k{n:04}")],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let options = Options {
        memory_ceiling: 2 * 1024 * 1024,
        ..Default::default()
    };
    let mut c = Checkpoints::open_with_options(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
        options,
    )
    .unwrap();
    c.save(&mut db, "a").unwrap();
    let original = index(&mut c);
    assert!(original.closure().count() < 160);
    db.execute(
        "UPDATE pipeline_state SET payload=zeroblob(32767) WHERE rowid<=215",
        [],
    )
    .unwrap();
    c.save(&mut db, "a").unwrap();
    let after = index(&mut c);
    assert!(after.closure().count() <= 160);
    assert_ne!(original.partitions[0].base, after.partitions[0].base);
    assert!(after.partitions[0].delta.is_empty());
    db.execute(
        "UPDATE pipeline_state SET payload=zeroblob(32766) WHERE rowid=216",
        [],
    )
    .unwrap();
    c.save(&mut db, "a").unwrap();
    assert!(index(&mut c).closure().count() <= 160);
}

#[test]
fn exact_shared_charge_boundary_and_restore_budget() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    let columns = (1..=14)
        .map(|i| format!("c{i} INTEGER"))
        .collect::<Vec<_>>()
        .join(",");
    db.execute_batch(&format!("CREATE TABLE payloads({columns}, b BLOB)"))
        .unwrap();
    let ceiling = 2 * 1024 * 1024;
    let empty = outreach_ledger::incremental::scan::Row {
        table: "payloads".into(),
        rowid: 1,
        values: (0..14)
            .map(|_| outreach_ledger::incremental::scan::Cell::Integer(1))
            .chain([outreach_ledger::incremental::scan::Cell::Blob(vec![])])
            .collect(),
    };
    let s = ceiling / 4
        - outreach_ledger::incremental::scan::row_charge(empty.encode().len(), 15).unwrap();
    let ones = vec!["1"; 14].join(",");
    db.execute_batch(&format!(
        "INSERT INTO payloads VALUES({ones},zeroblob({s}))"
    ))
    .unwrap();
    let options = Options {
        memory_ceiling: ceiling,
        extra_tables: BTreeSet::from(["payloads".into()]),
        ..Default::default()
    };
    let mut c = Checkpoints::open_with_options(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
        options.clone(),
    )
    .unwrap();
    let p = c.save(&mut db, "a").unwrap();
    assert_eq!(c.utilisation().unwrap().row_fraction(), 1.0);
    db.execute("UPDATE payloads SET c2=2", []).unwrap();
    c.save(&mut db, "a").unwrap();
    let i = index(&mut c);
    let smaller = Options {
        memory_ceiling: ceiling - 4,
        ..options
    };
    assert_eq!(
        outreach_ledger::incremental::restore::restore_with_options(
            &mut c.store,
            &i,
            &t.path().join("reader"),
            &smaller
        )
        .unwrap_err()
        .to_string(),
        "Decoded row exceeds memory ceiling"
    );
    db.execute_batch(&format!("UPDATE payloads SET b=zeroblob({})", s + 1))
        .unwrap();
    assert_eq!(
        c.save(&mut db, "b").unwrap_err().to_string(),
        "Capture row exceeds memory ceiling"
    );
    assert!(c.store.pending().unwrap().is_none());
    assert!(c.pointer().unwrap().current.generation > p.current.generation);
}

#[test]
fn hashed_short_row_is_rejected_before_routing_during_restore() {
    use outreach_ledger::incremental::{
        format::{Reference, SEGMENT},
        restore::restore,
    };
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch(
        "CREATE TABLE tasks(id TEXT, payload BLOB); INSERT INTO tasks VALUES('synthetic', 'x')",
    )
    .unwrap();
    let mut c = Checkpoints::open(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    c.save(&mut db, "a").unwrap();
    let mut i = index(&mut c);
    let mut bytes = SEGMENT.to_vec();
    for (tag, body) in [
        (
            0u8,
            outreach_canon::canonical(&i.schema.value())
                .unwrap()
                .into_bytes(),
        ),
        (
            1,
            Row {
                table: "tasks".into(),
                rowid: 1,
                values: vec![],
            }
            .encode(),
        ),
    ] {
        bytes.push(tag);
        bytes.extend((body.len() as u64).to_be_bytes());
        bytes.extend(body);
    }
    let r = Reference::new(&bytes, false);
    c.store.create(&r.name, &bytes).unwrap();
    i.partitions
        .iter_mut()
        .find(|p| !p.base.is_empty())
        .unwrap()
        .base = vec![r];
    assert_eq!(
        restore(&mut c.store, &i, &t.path().join("reader"))
            .unwrap_err()
            .to_string(),
        "Row column count mismatch"
    );
}

#[test]
fn independent_manifest_limit_reports_warning_before_rejection() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch(
        "CREATE TABLE pipeline_state(key TEXT); INSERT INTO pipeline_state VALUES('a'),('b')",
    )
    .unwrap();
    let charge = outreach_ledger::incremental::scan::metadata_charge("pipeline_state");
    let options = Options {
        manifest_limit: charge * 3,
        ..Default::default()
    };
    let mut c = Checkpoints::open_with_options(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
        options,
    )
    .unwrap();
    let p = c.save(&mut db, "a").unwrap();
    let u = c.utilisation().unwrap();
    assert_eq!(u.manifest_fraction(), 2.0 / 3.0);
    assert!(u.early_warning());
    db.execute_batch("INSERT INTO pipeline_state VALUES('c'),('d')")
        .unwrap();
    assert_eq!(
        c.save(&mut db, "b").unwrap_err().to_string(),
        "Capture metadata exceeds manifest limit"
    );
    assert_eq!(c.store.pointer().unwrap().unwrap(), p.bytes().unwrap());
    assert!(c.store.pending().unwrap().is_none());
}

#[test]
fn base_only_index_pressure_warns_without_rebasing_small_deltas() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch(
        "CREATE TABLE pipeline_state(key TEXT); INSERT INTO pipeline_state VALUES('a')",
    )
    .unwrap();
    let mut c = Checkpoints::open(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    let run = "x".repeat(56 * 1024);
    c.save(&mut db, &run).unwrap();
    let old = index(&mut c);
    db.execute("UPDATE pipeline_state SET key='b'", []).unwrap();
    c.save(&mut db, &run).unwrap();
    let after = index(&mut c);
    assert_eq!(old.partitions[0].base, after.partitions[0].base);
    assert!(!after.partitions[0].delta.is_empty());
    let usage = c.utilisation().unwrap();
    assert!(
        usage
            .capacity_warning
            .unwrap()
            .contains("fallback rebasing skipped")
    );
    assert!(usage.index_fraction() > 1.0);
    assert!(usage.early_warning());
    db.execute("UPDATE pipeline_state SET key='c'", []).unwrap();
    c.save(&mut db, &run).unwrap();
    assert_eq!(old.partitions[0].base, index(&mut c).partitions[0].base);
}

#[test]
fn interleaved_segment_and_index_crashes_leave_parent_and_retry_exactly() {
    use outreach_ledger::incremental::store::FaultStore;
    for label in [
        "save:segment-before-write",
        "save:segment-written",
        "save:index-before-write",
        "save:index-written",
    ] {
        let t = TempDir::new().unwrap();
        let mut db = Connection::open(t.path().join("source")).unwrap();
        db.execute_batch("CREATE TABLE pipeline_state(key TEXT, payload BLOB); INSERT INTO pipeline_state VALUES('a',zeroblob(400000))").unwrap();
        let store = FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None);
        let options = Options {
            memory_ceiling: 2 * 1024 * 1024,
            ..Default::default()
        };
        let mut c =
            Checkpoints::open_with_options(store, &t.path().join("work"), options.clone()).unwrap();
        c.store.fail_on = Some(label.into());
        assert_eq!(
            c.save(&mut db, "a").unwrap_err().to_string(),
            "Injected storage failure"
        );
        assert!(c.store.pending().unwrap().is_none());
        assert!(c.store.pointer().unwrap().is_none());
        let files = fs_names(&t.path().join("work"));
        if label == "save:segment-before-write" {
            assert!(!files.iter().any(|s| s.starts_with("ledger-")));
        }
        if label == "save:segment-written" {
            assert!(files.iter().any(|s| s.starts_with("ledger-segment-")));
            assert!(!files.iter().any(|s| s.starts_with("ledger-index-")));
        }
        if label == "save:index-before-write" {
            assert!(files.iter().any(|s| s.starts_with("ledger-segment-")));
            assert!(!files.iter().any(|s| s.starts_with("ledger-index-")));
        }
        if label == "save:index-written" {
            assert!(files.iter().any(|s| s.starts_with("ledger-index-")));
        }
        drop(c);
        let mut c = Checkpoints::open_with_options(
            DirectoryStore::open(&t.path().join("store")).unwrap(),
            &t.path().join("work"),
            options,
        )
        .unwrap();
        c.save(&mut db, "a").unwrap();
        assert_eq!(
            c.manifest().unwrap(),
            &outreach_ledger::incremental::scan::scan(&mut db).unwrap()
        );
    }
}
fn fs_names(path: &std::path::Path) -> BTreeSet<String> {
    std::fs::read_dir(path)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_str().unwrap().to_owned())
        .collect()
}

#[test]
fn periodic_audit_fails_closed_without_verified_repair_copy() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch("CREATE TABLE tasks(id TEXT,payload BLOB)")
        .unwrap();
    for n in 0..80 {
        db.execute(
            "INSERT INTO tasks VALUES(?,zeroblob(4096))",
            [format!("synthetic-{n}")],
        )
        .unwrap();
    }
    let store = MockTransport::new(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        8,
        1000,
        0,
        0,
        1000,
    )
    .unwrap();
    let mut c = Checkpoints::open(store, &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let queue: outreach_canon::Value = outreach_canon::parse_unique(
        &std::fs::read_to_string(t.path().join("work/audit.json")).unwrap(),
    )
    .unwrap();
    let names = queue.as_array().unwrap();
    assert!(names.len() > 4);
    let target = names.last().unwrap().as_str().unwrap();
    let remote = t.path().join("store").join(target);
    let mut bytes = std::fs::read(&remote).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(remote, bytes).unwrap();
    // Restart the checkpoint object while retaining the provider's recorded
    // checksums. The durable audit queue must keep its place across reopen.
    let mut c = Checkpoints::open(c.store, &t.path().join("work")).unwrap();
    let good = std::fs::read(t.path().join("work/cache").join(target)).unwrap();
    for directory in ["work", "work/cache", "work/validation/cache"] {
        let path = t.path().join(directory).join(target);
        if path.exists() {
            std::fs::remove_file(path).unwrap();
        }
    }
    let mut failed = false;
    for round in 0..names.len().div_ceil(4) {
        match c.save(&mut db, "a") {
            Ok(_) => assert!(round + 1 < names.len().div_ceil(4)),
            Err(e) => {
                assert_eq!(
                    e.to_string(),
                    "Retained material corrupt; no verified local repair copy"
                );
                failed = true;
                break;
            }
        }
    }
    assert!(failed);
    // The failed audit must not rotate past the corrupt reference.
    assert_eq!(
        c.save(&mut db, "a").unwrap_err().to_string(),
        "Retained material corrupt; no verified local repair copy"
    );
    std::fs::write(t.path().join("store").join(target), good).unwrap();
    std::fs::remove_file(t.path().join("work/audit.json")).unwrap();
    c.store.counters = Counters::default();
    c.save(&mut db, "a").unwrap();
    let closure: u64 = index(&mut c).closure().map(|r| r.bytes).sum();
    assert!(c.store.counters.downloaded_bytes >= closure);
}

#[test]
fn mock_gc_uses_provider_clock_and_protects_retained_pending_and_staged_after_expiry() {
    use outreach_ledger::incremental::{format::Reference, gc, reconcile, store::FaultStore};
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch(
        "CREATE TABLE pipeline_state(key TEXT); INSERT INTO pipeline_state VALUES('a')",
    )
    .unwrap();
    let store = MockTransport::new(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        2,
        1000,
        0,
        0,
        100,
    )
    .unwrap();
    let mut c = Checkpoints::open(FaultStore::new(store, None), &t.path().join("work")).unwrap();
    let p = c.save(&mut db, "a").unwrap();
    let orphan = Reference::new(b"orphan", false);
    let staged = Reference::new(b"staged", false);
    c.store.create(&orphan.name, b"orphan").unwrap();
    c.store.create(&staged.name, b"staged").unwrap();
    assert!(c.store.list().unwrap().iter().all(|a| a.created == 1));
    c.store.inner.now = 101;
    assert_eq!(
        gc(&mut c.store, &BTreeSet::new(), 101, 100)
            .unwrap_err()
            .to_string(),
        "Writer lease expired"
    );
    c.store.inner.renew();
    assert_eq!(gc(&mut c.store, &BTreeSet::new(), 101, 100).unwrap(), 0);
    c.store.inner.now = 102;
    assert_eq!(
        gc(
            &mut c.store,
            &BTreeSet::from([staged.name.clone()]),
            102,
            100
        )
        .unwrap(),
        1
    );
    assert_eq!(c.store.read(&staged.name).unwrap(), b"staged");
    assert!(
        !c.store
            .list()
            .unwrap()
            .iter()
            .any(|a| a.name == orphan.name)
    );
    c.store.reuse(&staged.name).unwrap();
    assert_eq!(
        c.store
            .list()
            .unwrap()
            .iter()
            .find(|a| a.name == staged.name)
            .unwrap()
            .created,
        102
    );
    db.execute("UPDATE pipeline_state SET key='b'", []).unwrap();
    c.store.fail_on = Some("create:after".into());
    assert_eq!(
        c.save(&mut db, "b").unwrap_err().to_string(),
        "Injected storage failure"
    );
    let pending = c.store.pending().unwrap().unwrap();
    let uploaded = pending["staged"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| {
            let name = r["name"].as_str().unwrap();
            c.store.inner.inner.read(name).ok().map(|_| name.to_owned())
        })
        .collect::<Vec<_>>();
    assert!(!uploaded.is_empty());
    c.store.inner.now = 203;
    c.store.inner.renew();
    assert_eq!(
        gc(
            &mut c.store,
            &BTreeSet::from([staged.name.clone()]),
            203,
            100
        )
        .unwrap(),
        0
    );
    for name in uploaded {
        c.store.read(&name).unwrap();
    }
    load_index(&mut c.store, &p.current).unwrap();
    reconcile(&mut c.store, &t.path().join("work"))
        .unwrap()
        .unwrap();
    assert_eq!(gc(&mut c.store, &BTreeSet::new(), 203, 100).unwrap(), 1);
}

#[test]
fn sparse_oversize_cache_is_refetched_and_local_pruning_keeps_retained_roots() {
    use outreach_ledger::incremental::{format::Reference, restore::restore};
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch(
        "CREATE TABLE pipeline_state(key TEXT); INSERT INTO pipeline_state VALUES('a')",
    )
    .unwrap();
    let store = MockTransport::new(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        8,
        1000,
        0,
        0,
        1000,
    )
    .unwrap();
    let mut c = Checkpoints::open(store, &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let i = index(&mut c);
    restore(&mut c.store, &i, &t.path().join("reader")).unwrap();
    let r = i.closure().next().unwrap();
    std::fs::File::create(t.path().join("reader/cache").join(&r.name))
        .unwrap()
        .set_len(4 * 1024 * 1024 * 1024)
        .unwrap();
    c.store.counters = Counters::default();
    restore(&mut c.store, &i, &t.path().join("reader")).unwrap();
    assert_eq!(c.store.counters.downloaded_bytes, r.bytes);
    let old = i.closure().cloned().collect::<Vec<_>>();
    db.execute("UPDATE pipeline_state SET key='b'", []).unwrap();
    c.save(&mut db, "b").unwrap();
    let orphan = Reference::new(b"local orphan", false);
    for dir in ["work", "work/cache", "work/validation/cache"] {
        std::fs::create_dir_all(t.path().join(dir)).unwrap();
        std::fs::write(t.path().join(dir).join(&orphan.name), b"local orphan").unwrap();
        for r in &old {
            // Simulate a cache left by the older separate-validation layout.
            let copy = std::fs::read(t.path().join("work/cache").join(&r.name)).unwrap();
            std::fs::write(t.path().join(dir).join(&r.name), copy).unwrap();
            assert!(t.path().join(dir).join(&r.name).exists());
        }
    }
    c.save(&mut db, "b").unwrap();
    for dir in ["work", "work/cache", "work/validation/cache"] {
        assert!(!t.path().join(dir).join(&orphan.name).exists());
        for r in &old {
            assert!(t.path().join(dir).join(&r.name).exists());
        }
    }
    let mut extras = Vec::new();
    for n in 0u64..257 {
        let r = Reference::new(&n.to_be_bytes(), false);
        std::fs::write(t.path().join("work").join(&r.name), n.to_be_bytes()).unwrap();
        extras.push(r.name);
    }
    c.save(&mut db, "b").unwrap();
    assert_eq!(
        extras
            .iter()
            .filter(|n| t.path().join("work").join(n).exists())
            .count(),
        1
    );
    c.save(&mut db, "b").unwrap();
    assert!(
        extras
            .iter()
            .all(|n| !t.path().join("work").join(n).exists())
    );
}

#[test]
fn gc_preserves_parent_index_for_pending_provenance_after_uncertain_cas() {
    use outreach_ledger::incremental::{gc, reconcile, store::FaultStore};
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch(
        "CREATE TABLE pipeline_state(key TEXT); INSERT INTO pipeline_state VALUES('a')",
    )
    .unwrap();
    let store = FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None);
    let mut c = Checkpoints::open(store, &t.path().join("work")).unwrap();
    let parent = c.save(&mut db, "same-run").unwrap();
    db.execute("UPDATE pipeline_state SET key='b'", []).unwrap();
    c.store.fail_on = Some("cas:after".into());
    assert_eq!(
        c.save(&mut db, "same-run").unwrap_err().to_string(),
        "Injected storage failure"
    );
    let committed = c.store.pointer().unwrap().unwrap();
    assert!(c.store.pending().unwrap().is_some());
    assert_eq!(gc(&mut c.store, &BTreeSet::new(), u64::MAX, 0).unwrap(), 0);
    load_index(&mut c.store, &parent.current).unwrap();
    assert_eq!(
        reconcile(&mut c.store, &t.path().join("work"))
            .unwrap()
            .unwrap()
            .bytes()
            .unwrap(),
        committed
    );
    // The provenance pin is released once the original handle is reconciled.
    assert_eq!(gc(&mut c.store, &BTreeSet::new(), u64::MAX, 0).unwrap(), 1);
}
