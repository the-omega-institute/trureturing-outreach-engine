use outreach_ledger::incremental::{
    Checkpoints,
    format::{Index, Pointer},
    gc, load_index,
    mock_transport::{Counters, MockTransport},
    reconcile,
    restore::restore,
    routing,
    scan::{Cell, Row, scan},
    spool::Options,
    store::{DirectoryStore, FaultStore, Storage},
};
use rusqlite::Connection;
use std::{collections::BTreeSet, fs};
use tempfile::TempDir;
fn fixture() -> (TempDir, Connection) {
    let t = TempDir::new().unwrap();
    let db = Connection::open(t.path().join("source")).unwrap();
    db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,payload BLOB);CREATE TABLE pipeline_state(key TEXT PRIMARY KEY,payload BLOB);
    INSERT INTO tasks VALUES('synthetic-a',zeroblob(4096)),('synthetic-b',zeroblob(4096));INSERT INTO pipeline_state VALUES('synthetic',zeroblob(4096));").unwrap();
    (t, db)
}
fn index<S: Storage>(c: &mut Checkpoints<S>) -> Index {
    let p = c.pointer().unwrap().clone();
    load_index(&mut c.store, &p.current).unwrap()
}
fn mock(t: &TempDir, cap: usize) -> MockTransport<DirectoryStore> {
    MockTransport::new(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        2,
        cap,
        10,
        7,
        100,
    )
    .unwrap()
}
#[test]
fn cumulative_delta_replaces_reverts_and_elides_insert_delete() {
    let (t, mut db) = fixture();
    let mut c = Checkpoints::open(mock(&t, 1000), &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let base = index(&mut c);
    for n in 0..20 {
        db.execute(
            "UPDATE tasks SET payload=? WHERE id='synthetic-a'",
            [format!("change-{n}")],
        )
        .unwrap();
        c.save(&mut db, "a").unwrap();
        let i = index(&mut c);
        assert_eq!(i.partitions.iter().map(|p| p.delta.len()).sum::<usize>(), 1);
        assert_eq!(
            i.partitions.iter().map(|p| &p.base).collect::<Vec<_>>(),
            base.partitions.iter().map(|p| &p.base).collect::<Vec<_>>()
        );
    }
    db.execute_batch("UPDATE tasks SET payload=zeroblob(4096) WHERE id='synthetic-a';INSERT INTO tasks VALUES('transient','x');").unwrap();
    c.save(&mut db, "a").unwrap();
    db.execute("DELETE FROM tasks WHERE id='transient'", [])
        .unwrap();
    c.save(&mut db, "a").unwrap();
    assert!(index(&mut c).partitions.iter().all(|p| p.delta.is_empty()));
    db.execute("DELETE FROM tasks WHERE id='synthetic-a'", [])
        .unwrap();
    c.save(&mut db, "a").unwrap();
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
}
#[test]
fn routing_key_moves_both_directions_and_only_large_partition_rewrites() {
    let (t, mut db) = fixture();
    let mut c = Checkpoints::open(mock(&t, 1000), &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let before = index(&mut c);
    let schema = before.schema.clone();
    let extra = BTreeSet::new();
    let bucket = |s: &str| {
        routing::bucket(
            &Row {
                table: "tasks".into(),
                rowid: 1,
                values: vec![Cell::Text(s.as_bytes().to_vec()), Cell::Null],
            },
            &schema,
            &extra,
        )
        .unwrap()
    };
    let old = bucket("synthetic-a");
    let target = (0..1000)
        .map(|i| format!("synthetic-move-{i}"))
        .find(|s| bucket(s) != old)
        .unwrap();
    db.execute("UPDATE tasks SET id=? WHERE id='synthetic-a'", [&target])
        .unwrap();
    c.save(&mut db, "a").unwrap();
    db.execute("UPDATE tasks SET id='synthetic-a' WHERE id=?", [&target])
        .unwrap();
    c.save(&mut db, "a").unwrap();
    assert!(index(&mut c).partitions.iter().all(|p| p.delta.is_empty()));
    db.execute(
        "UPDATE tasks SET payload=zeroblob(1200000) WHERE id='synthetic-a'",
        [],
    )
    .unwrap();
    c.save(&mut db, "a").unwrap();
    let after = index(&mut c);
    for (a, b) in before.partitions.iter().zip(&after.partitions) {
        assert_eq!(a.base != b.base, a.table == "tasks" && a.bucket == old);
        assert!(b.delta.is_empty());
    }
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
}
#[test]
fn bounded_capture_far_below_dataset_and_budget_failure_before_pending() {
    let (t, mut db) = fixture();
    let tx = db.transaction().unwrap();
    for n in 0..600 {
        tx.execute(
            "INSERT INTO pipeline_state VALUES(?,zeroblob(32768))",
            [format!("synthetic-{n}")],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let options = Options {
        memory_ceiling: 2 * 1024 * 1024,
        ..Default::default()
    };
    let mut c =
        Checkpoints::open_with_options(mock(&t, 1000), &t.path().join("work"), options).unwrap();
    c.save(&mut db, "a").unwrap();
    assert!(fs::metadata(t.path().join("source")).unwrap().len() > 19 * 1024 * 1024);
    db.execute("UPDATE pipeline_state SET payload=zeroblob(32767)", [])
        .unwrap();
    c.save(&mut db, "a").unwrap();
    let p = c.pointer().unwrap().clone();
    db.execute(
        "UPDATE tasks SET payload=zeroblob(600000) WHERE id='synthetic-a'",
        [],
    )
    .unwrap();
    assert!(
        c.save(&mut db, "b")
            .unwrap_err()
            .to_string()
            .contains("memory ceiling")
    );
    assert!(c.store.pending().unwrap().is_none());
    assert_eq!(c.store.pointer().unwrap().unwrap(), p.bytes().unwrap());
}
#[test]
fn cache_verifies_every_hit_and_repairs_remote_before_publication() {
    let (t, mut db) = fixture();
    let mut c = Checkpoints::open(mock(&t, 1000), &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let i = index(&mut c);
    c.store.counters = Counters::default();
    restore(&mut c.store, &i, &t.path().join("reader")).unwrap();
    let full = c.store.counters.downloaded_bytes;
    assert!(full > 0);
    c.store.counters = Counters::default();
    restore(&mut c.store, &i, &t.path().join("reader")).unwrap();
    assert_eq!(c.store.counters.downloaded_bytes, 0);
    let r = i.closure().next().unwrap();
    fs::write(t.path().join("reader/cache").join(&r.name), b"corrupt").unwrap();
    c.store.counters = Counters::default();
    restore(&mut c.store, &i, &t.path().join("reader")).unwrap();
    assert_eq!(c.store.counters.downloaded_bytes, r.bytes);
    fs::remove_file(t.path().join("reader/cache").join(&r.name)).unwrap();
    c.store.counters = Counters::default();
    restore(&mut c.store, &i, &t.path().join("reader")).unwrap();
    assert_eq!(c.store.counters.downloaded_bytes, r.bytes);
    fs::write(t.path().join("store").join(&r.name), b"corrupt").unwrap();
    db.execute(
        "UPDATE tasks SET payload='change' WHERE id='synthetic-a'",
        [],
    )
    .unwrap();
    c.save(&mut db, "b").unwrap();
    // Publication proceeds only after verified local bytes repair the store.
    r.verify(&c.store.read(&r.name).unwrap()).unwrap();
    assert!(c.store.pending().unwrap().is_none());
}
#[test]
fn paginated_ids_admission_expiry_and_original_handle_retry() {
    let (t, mut db) = fixture();
    let mut c = Checkpoints::open(mock(&t, 18), &t.path().join("work")).unwrap();
    assert!(
        c.save(&mut db, "a")
            .unwrap_err()
            .to_string()
            .contains("capacity")
    );
    assert!(c.store.pending().unwrap().is_none());
    assert!(c.store.pointer().unwrap().is_none());
    assert!(c.store.inner.list().unwrap().is_empty());
    drop(c);
    let mut c = Checkpoints::open(mock(&t, 1000), &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    let mut cursor = 0;
    let mut all = vec![];
    loop {
        let (page, next) = c.store.page(cursor).unwrap();
        assert!(page.len() <= 2);
        all.extend(page);
        if let Some(n) = next {
            cursor = n;
        } else {
            break;
        }
    }
    assert!(c.store.counters.pages > 1);
    let asset = &all[0];
    assert_eq!(
        c.store.read_id(asset.id).unwrap().len() as u64,
        asset.asset.bytes
    );
    assert!(c.store.read_id(u64::MAX).is_err());
    assert!(gc(&mut c.store, &BTreeSet::new(), 1000, 99).is_err());
    db.execute("UPDATE tasks SET payload='next' WHERE id='synthetic-a'", [])
        .unwrap();
    c.store.expire_at_boundary = Some("restore:root-checked".into());
    assert!(
        c.save(&mut db, "b")
            .unwrap_err()
            .to_string()
            .contains("lease expired")
    );
    assert!(c.store.inner.pending().unwrap().is_none());
    c.store.renew();
    let mut fault = FaultStore::new(c.store, None);
    fault.fail_on = Some("cas:after".into());
    let mut c = Checkpoints::open(fault, &t.path().join("work")).unwrap();
    assert!(c.save(&mut db, "b").is_err());
    let pending = c.store.inner.inner.pending().unwrap().unwrap();
    let expected = Pointer::parse(
        outreach_canon::canonical(&pending["candidate"])
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    c.store.inner.now += 100;
    assert!(reconcile(&mut c.store, &t.path().join("work")).is_err());
    assert!(c.store.inner.inner.pending().unwrap().is_some());
    c.store.inner.renew();
    assert_eq!(
        reconcile(&mut c.store, &t.path().join("work"))
            .unwrap()
            .unwrap(),
        expected
    );
    assert!(c.store.inner.inner.pending().unwrap().is_none());
}
#[test]
fn registry_and_new_identifiers_fail_closed() {
    let (t, mut db) = fixture();
    db.execute("CREATE TABLE unknown_table(x)", []).unwrap();
    let mut c = Checkpoints::open(mock(&t, 1000), &t.path().join("work")).unwrap();
    assert!(
        c.save(&mut db, "a")
            .unwrap_err()
            .to_string()
            .contains("Unclassified")
    );
    assert!(c.store.pending().unwrap().is_none());
    db.execute("DROP TABLE unknown_table", []).unwrap();
    c.save(&mut db, "a").unwrap();
    let mut value: outreach_canon::Value =
        outreach_canon::parse_unique(std::str::from_utf8(&index(&mut c).bytes().unwrap()).unwrap())
            .unwrap();
    value["format"] = "outreach-ledger-index-v1".into();
    assert_eq!(
        Index::parse(outreach_canon::canonical(&value).unwrap().as_bytes())
            .unwrap_err()
            .to_string(),
        "Unknown index/routing format"
    );
    assert!(Pointer::parse(br#"{"schema_version":2,"format":"outreach-ledger-segments-v1","current":null,"run_history":[]}"#).is_err());
}

#[test]
fn lease_expiry_at_both_sides_of_commit_keeps_original_pending() {
    for label in ["save:before-cas", "save:after-cas"] {
        let (t, mut db) = fixture();
        let mut c = Checkpoints::open(mock(&t, 1000), &t.path().join("work")).unwrap();
        let parent = c.save(&mut db, "a").unwrap();
        db.execute(
            "UPDATE tasks SET payload='expiry-change' WHERE id='synthetic-a'",
            [],
        )
        .unwrap();
        c.store.expire_at_boundary = Some(label.into());
        assert!(
            c.save(&mut db, "b")
                .unwrap_err()
                .to_string()
                .contains("lease expired")
        );
        let pending = c.store.inner.pending().unwrap().unwrap();
        let expected = Pointer::parse(
            outreach_canon::canonical(&pending["candidate"])
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
        let raw = c.store.inner.pointer().unwrap().unwrap();
        assert_eq!(
            raw,
            if label == "save:after-cas" {
                expected.bytes().unwrap()
            } else {
                parent.bytes().unwrap()
            }
        );
        assert!(reconcile(&mut c.store, &t.path().join("work")).is_err());
        c.store.renew();
        assert_eq!(
            reconcile(&mut c.store, &t.path().join("work"))
                .unwrap()
                .unwrap(),
            expected
        );
    }
}
