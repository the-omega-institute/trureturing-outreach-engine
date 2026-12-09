use outreach_canon::{canonical, parse};
use outreach_ledger::incremental::{
    Checkpoints,
    format::{CHUNK, Index, Pointer, Reference, SEGMENT, parse_segment},
    gc, load_index, reconcile,
    restore::restore,
    scan::{Cell, Change, diff, scan},
    store::{DirectoryStore, FaultStore, Storage},
    verify_pointer,
};
use rusqlite::Connection;
use std::{
    collections::BTreeSet,
    fs,
    time::{SystemTime, UNIX_EPOCH},
};
use tempfile::TempDir;
fn open_test<S: Storage>(
    store: S,
    directory: &std::path::Path,
) -> outreach_ledger::Result<Checkpoints<S>> {
    let options = outreach_ledger::incremental::spool::Options {
        extra_tables: [
            "extra", "heap", "parent", "child", "p", "z", "payloads", "checked",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        ..Default::default()
    };
    Checkpoints::open_with_options(store, directory, options)
}

fn database() -> (TempDir, Connection) {
    let t = TempDir::new().unwrap();
    let db = Connection::open(t.path().join("source.sqlite3")).unwrap();
    db.execute_batch(include_str!("../src/schema.sql")).unwrap();
    db.execute_batch(include_str!("../src/queue_schema.sql"))
        .unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys=ON;
        INSERT INTO tasks VALUES('task-a',' { } ','digest','operator','research','new',1,'{}',1.25);
        INSERT INTO task_events(id,state,revision,at,data) VALUES('task-a','new',1,1.25,'{}');
        INSERT INTO items VALUES('task-a','new',1,'research','');
        INSERT INTO versions VALUES('task-a',1,'digest','workflow','{}');
        INSERT INTO research VALUES('task-a',1,'{}');
        INSERT INTO reviews VALUES('task-a',1,'{}');
        INSERT INTO policies VALUES('research',1,'{}');
        INSERT INTO attempts VALUES('task-a','attempt-a','local','new',0,1,'{}','','');
        INSERT INTO reservations VALUES('token-a','task-a');
        INSERT INTO events(at,item,action,data) VALUES(1.25,'task-a','new','{}');
        INSERT INTO pipeline_sources VALUES('source-a','identity','{}',0,'task-a');
        INSERT INTO pipeline_state VALUES('state-a','{}');
        INSERT INTO task_migrations VALUES('migration-a','done');
        INSERT INTO input_asset_receipts VALUES('receipt-a',1);
        INSERT INTO control_events VALUES('event-a','{}');",
    )
    .unwrap();
    (t, db)
}
fn assert_sql_cells_equal(source: &Connection, restored: &Connection) {
    fn rows(db: &Connection, sql: &str) -> Vec<Vec<rusqlite::types::Value>> {
        let mut statement = db.prepare(sql).unwrap();
        let columns = statement.column_count();
        statement
            .query_map([], |r| (0..columns).map(|i| r.get(i)).collect())
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }
    let schema = "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name";
    assert_eq!(rows(source, schema), rows(restored, schema));
    let mut statement = source
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap();
    for name in statement.query_map([], |r| r.get::<_, String>(0)).unwrap() {
        let name = name.unwrap().replace('"', "\"\"");
        let sql = format!("SELECT rowid,* FROM \"{name}\" ORDER BY rowid");
        // Compare SQLite's native cells directly, independently of manifest
        // hashing, segment encoding or reconstructed-root computation.
        assert_eq!(rows(source, &sql), rows(restored, &sql));
    }
}
#[allow(
    clippy::disallowed_methods,
    reason = "Test clock for filesystem asset timestamps"
)]
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
fn age_gc<S: Storage>(s: &mut S, staged: &BTreeSet<String>) -> usize {
    gc(s, staged, now() + 20_000, 10_000).unwrap()
}

#[test]
fn all_writer_cases_round_trip_with_real_schema() {
    let (t, mut db) = database();
    let store = DirectoryStore::open(&t.path().join("store")).unwrap();
    let mut c = open_test(store, &t.path().join("working")).unwrap();
    let first = c.save(&mut db, "run-a").unwrap();
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
    let baseline = c.manifest().unwrap().clone();
    let second = Connection::open(t.path().join("source.sqlite3")).unwrap();
    assert_eq!(
        second
            .query_row("PRAGMA recursive_triggers", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    second
        .execute_batch(
            "INSERT OR REPLACE INTO pipeline_state VALUES('state-a','{ \"changed\": true }');
        DELETE FROM control_events;
        UPDATE input_asset_receipts SET identity='receipt-b';
        INSERT INTO task_events(id,state,revision,at,data) VALUES('task-a','updated',2,2.5,'{}');
        DELETE FROM task_events WHERE seq=2;
        INSERT INTO task_events(id,state,revision,at,data) VALUES('task-a','updated',3,3.5,'{}');
        UPDATE tasks SET data=' { \"exact\" : 1 } '; VACUUM;",
        )
        .unwrap();
    let d = diff(&mut db, Some(&baseline)).unwrap();
    assert!(!d.reset);
    assert!(
        d.changes
            .iter()
            .any(|c| matches!(c,Change::Tombstone(t,_) if t=="pipeline_state"))
    );
    assert!(
        d.changes
            .iter()
            .any(|c| matches!(c,Change::Tombstone(t,_) if t=="control_events"))
    );
    assert!(
        d.changes
            .iter()
            .any(|c| matches!(c,Change::Upsert(r) if r.table=="sqlite_sequence"))
    );
    let p = c.save(&mut db, "run-a").unwrap();
    assert_eq!(p.current.generation, first.current.generation + 1);
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
    let restored = Connection::open(t.path().join("working/state.sqlite3")).unwrap();
    restored
        .execute(
            "INSERT INTO task_events(id,state,revision,at,data) VALUES('task-a','next',4,4.0,'{}')",
            [],
        )
        .unwrap();
    assert_eq!(restored.last_insert_rowid(), 4);
    drop(restored);
    assert_eq!(c.save(&mut db, "run-a").unwrap(), p);
    // Schema changes include empty tables, defaults, BLOB, NULL and exact reals.
    db.execute_batch("CREATE TABLE extra(k TEXT, b BLOB, n, x REAL); INSERT INTO extra VALUES('key',x'00ff',NULL,-1.25); INSERT INTO extra VALUES('infinity',x'',NULL,1e999); CREATE INDEX extra_k ON extra(k);
        CREATE VIEW extra_view AS SELECT k FROM extra;
        CREATE TRIGGER extra_insert AFTER INSERT ON extra BEGIN UPDATE extra SET n=1 WHERE rowid=new.rowid; END;").unwrap();
    c.save(&mut db, "run-b").unwrap();
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
    db.execute_batch("DROP TRIGGER extra_insert; DROP VIEW extra_view; DROP TABLE extra;")
        .unwrap();
    c.save(&mut db, "run-c").unwrap();
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
    let restored = Connection::open(t.path().join("working/state.sqlite3")).unwrap();
    assert_sql_cells_equal(&db, &restored);
}
#[test]
fn vacuum_rowid_changes_and_lazy_queue_schema_are_captured() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("db")).unwrap();
    db.execute_batch(include_str!("../src/schema.sql")).unwrap();
    db.execute_batch(
        "INSERT INTO pipeline_state(rowid,key,payload) VALUES(7,'a','{}'),(19,'b','{}');",
    )
    .unwrap();
    // Current indexed text-key tables may retain rowids during VACUUM. An
    // ordinary heap exercises SQLite's permitted rowid renumbering explicitly.
    db.execute_batch(
        "CREATE TABLE heap(payload TEXT); INSERT INTO heap(rowid,payload) VALUES(7,'a'),(19,'b');",
    )
    .unwrap();
    let b = scan(&mut db).unwrap();
    db.execute_batch("VACUUM;").unwrap();
    let d = diff(&mut db, Some(&b)).unwrap();
    assert!(
        d.changes
            .iter()
            .any(|c| matches!(c,Change::Tombstone(t,19) if t=="heap"))
    );
    let full = diff(&mut db, None).unwrap();
    assert!(full.reset && !full.changes.is_empty());
    db.execute_batch(include_str!("../src/queue_schema.sql"))
        .unwrap();
    assert!(diff(&mut db, Some(&d.manifest)).unwrap().reset);
    let store = DirectoryStore::open(&t.path().join("store")).unwrap();
    let mut c = open_test(store, &t.path().join("work")).unwrap();
    c.save(&mut db, "a").unwrap();
    db.execute_batch("DROP TABLE task_events; DROP TABLE events;")
        .unwrap();
    c.save(&mut db, "a").unwrap();
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
}
#[test]
fn oversized_row_fragments_and_corruption_preserve_visible_state() {
    let (t, mut db) = database();
    let huge = vec![b'x'; CHUNK + 12345];
    db.execute("UPDATE tasks SET data=CAST(? AS TEXT)", [&huge])
        .unwrap();
    let store = DirectoryStore::open(&t.path().join("store")).unwrap();
    let mut c = open_test(store, &t.path().join("work")).unwrap();
    let p = c.save(&mut db, "a").unwrap();
    assert_eq!(scan(&mut db).unwrap(), *c.manifest().unwrap());
    let index = load_index(&mut c.store, &p.current).unwrap();
    assert!(index.closure().count() >= 3);
    for r in index.closure() {
        let b = c.store.read(&r.name).unwrap();
        assert!(b.len() <= CHUNK);
        parse_segment(&b).unwrap();
    }
    let visible = t.path().join("work/state.sqlite3");
    let before = fs::read(&visible).unwrap();
    let r = index.closure().last().unwrap();
    fs::write(t.path().join("store").join(&r.name), b"corrupt").unwrap();
    let _ = fs::remove_dir_all(t.path().join("work/cache"));
    assert!(restore(&mut c.store, &index, &t.path().join("work")).is_err());
    assert_eq!(before, fs::read(visible).unwrap());
}
#[test]
fn strict_formats_and_references() {
    assert!(Pointer::parse(br#"{"schema_version":1,"snapshot":null}"#).is_err());
    assert!(Index::parse(&vec![b' '; 65537]).is_err());
    assert!(parse_segment(b"outreach-ledger-segment-v2\0").is_err());
    let mut unknown = SEGMENT.to_vec();
    unknown.extend([99, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert!(parse_segment(&unknown).is_err());
    assert!(parse_segment(SEGMENT).is_err());
    let (t, mut db) = database();
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    let p = c.save(&mut db, "a").unwrap();
    let index = load_index(&mut c.store, &p.current).unwrap();
    let mut v = parse(std::str::from_utf8(&index.bytes().unwrap()).unwrap()).unwrap();
    for name in [
        "../file",
        "/absolute",
        "https://invalid/asset",
        "ledger-segment-X.bin",
    ] {
        v["partitions"][0]["base"][0]["name"] = name.into();
        assert!(Index::parse(canonical(&v).unwrap().as_bytes()).is_err());
    }
    let mut v = parse(std::str::from_utf8(&index.bytes().unwrap()).unwrap()).unwrap();
    v["format"] = "unknown".into();
    assert!(Index::parse(canonical(&v).unwrap().as_bytes()).is_err());
    let mut v = parse(std::str::from_utf8(&index.bytes().unwrap()).unwrap()).unwrap();
    v["extra"] = true.into();
    assert!(Index::parse(canonical(&v).unwrap().as_bytes()).is_err());
    let mut v = parse(std::str::from_utf8(&index.bytes().unwrap()).unwrap()).unwrap();
    let duplicate = v["partitions"][0]["base"][0].clone();
    v["partitions"][0]["base"]
        .as_array_mut()
        .unwrap()
        .push(duplicate);
    assert!(Index::parse(canonical(&v).unwrap().as_bytes()).is_err());
    let raw = String::from_utf8(index.bytes().unwrap()).unwrap().replacen(
        "{",
        "{\"format\":\"duplicate\",",
        1,
    );
    assert!(Index::parse(raw.as_bytes()).is_err());
    assert!(
        Reference::parse(
            &parse(r#"{"name":"../bad","sha256":"bad","bytes":1}"#).unwrap(),
            false
        )
        .is_err()
    );
    assert!(c.store.read("../pointer.json").is_err());
    assert!(DirectoryStore::open(&t.path().join("store")).is_err());
    assert!(c.store.cas(None, &p.bytes().unwrap()).is_err());
}

#[test]
fn row_codec_preserves_types_and_rejects_truncation() {
    use outreach_ledger::incremental::scan::Row;
    let r = Row {
        table: "typed".into(),
        rowid: i64::MIN,
        values: vec![
            Cell::Null,
            Cell::Integer(i64::MAX),
            Cell::Real((-0.0_f64).to_bits()),
            Cell::Real(f64::INFINITY.to_bits()),
            Cell::Real(f64::NEG_INFINITY.to_bits()),
            Cell::Text(vec![0, 255]),
            Cell::Blob(vec![1, 2]),
        ],
    };
    let b = r.encode();
    assert_eq!(Row::decode(&b).unwrap(), r);
    for n in 0..b.len() {
        assert!(Row::decode(&b[..n]).is_err());
    }
}

#[test]
fn crash_at_every_boundary_restarts_original_candidate() {
    for delta in [false, true] {
        // Trace both a first base and a subsequent delta, including after CAS and
        // clearing pending. Compare exact pointer bytes, not just generation/root.
        let (t, mut db) = database();
        let store = FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None);
        let mut c = open_test(store, &t.path().join("work")).unwrap();
        if delta {
            c.save(&mut db, "run").unwrap();
            db.execute("UPDATE tasks SET revision=2", []).unwrap();
        }
        c.store.calls.clear();
        let expected = c.save(&mut db, "run").unwrap().bytes().unwrap();
        let labels = c.store.calls.clone();
        assert!(labels.iter().any(|s| s == "cas:after"));
        for (boundary, label) in labels.iter().enumerate() {
            let (t, mut db) = database();
            let store =
                FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None);
            let mut c = open_test(store, &t.path().join("work")).unwrap();
            if delta {
                c.save(&mut db, "run").unwrap();
                db.execute("UPDATE tasks SET revision=2", []).unwrap();
            }
            c.store.calls.clear();
            c.store.fail_at = Some(boundary);
            assert!(c.save(&mut db, "run").is_err(), "{boundary} {label}");
            drop(c); // Simulate process death; only durable files survive.
            let store = DirectoryStore::open(&t.path().join("store")).unwrap();
            let mut reopened = open_test(store, &t.path().join("work")).unwrap();
            let p = reopened.save(&mut db, "run").unwrap();
            assert_eq!(
                p.bytes().unwrap(),
                expected,
                "delta={delta} {boundary} {label}"
            );
            assert_eq!(reopened.store.pointer().unwrap().unwrap(), expected);
            assert_eq!(
                reopened.manifest().unwrap(),
                &scan(&mut db).unwrap(),
                "{boundary} {label}"
            );
        }
    }
}

#[test]
fn restore_crashes_never_expose_unchecked_rows() {
    let (t, mut db) = database();
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    let p = c.save(&mut db, "a").unwrap();
    let index = load_index(&mut c.store, &p.current).unwrap();
    let mut fault = FaultStore::new(c.store, None);
    restore(&mut fault, &index, &t.path().join("trace")).unwrap();
    let labels = fault.calls.clone();
    for (n, label) in labels.iter().enumerate() {
        let out = t.path().join(format!("restore-{n}"));
        fs::create_dir(&out).unwrap();
        fs::write(out.join("state.sqlite3"), b"old visible state").unwrap();
        fault.calls.clear();
        fault.fail_at = Some(n);
        assert!(restore(&mut fault, &index, &out).is_err(), "{label}");
        let bytes = fs::read(out.join("state.sqlite3")).unwrap();
        if bytes != b"old visible state" {
            let mut db = Connection::open(out.join("state.sqlite3")).unwrap();
            assert_eq!(scan(&mut db).unwrap().root, index.root(), "{label}");
        }
        fault.fail_at = None;
        restore(&mut fault, &index, &out).unwrap();
    }
}

#[test]
fn gc_three_roots_share_base_and_protect_all_staging() {
    let (t, mut db) = database();
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    let p1 = c.save(&mut db, "a").unwrap();
    let base = load_index(&mut c.store, &p1.current).unwrap().partitions[0]
        .base
        .clone();
    for run in ["b", "c"] {
        db.execute("UPDATE pipeline_state SET payload=?", [run])
            .unwrap();
        c.save(&mut db, run).unwrap();
    }
    let p = c.pointer().unwrap().clone();
    assert_eq!(p.history.len(), 2);
    let orphan = b"old orphan";
    let r = Reference::new(orphan, false);
    c.store.create(&r.name, orphan).unwrap();
    let staged = b"in flight";
    let s = Reference::new(staged, false);
    c.store.create(&s.name, staged).unwrap();
    assert_eq!(
        gc(&mut c.store, &BTreeSet::new(), now(), 10_000).unwrap(),
        0
    );
    assert_eq!(age_gc(&mut c.store, &BTreeSet::from([s.name.clone()])), 1);
    for r in &base {
        r.verify(&c.store.read(&r.name).unwrap()).unwrap();
    }
    for root in std::iter::once(&p.current).chain(&p.history) {
        load_index(&mut c.store, root).unwrap();
    }
    assert_eq!(age_gc(&mut c.store, &BTreeSet::new()), 1);
    verify_pointer(&mut c.store, &p).unwrap();
    // Persist a pending staged set before uploading any index; GC must mark it.
    db.execute("UPDATE pipeline_state SET payload='pending'", [])
        .unwrap();
    let mut checkpoint = open_test(FaultStore::new(c.store, None), &t.path().join("work")).unwrap();
    checkpoint.store.fail_on = Some("create:after".into());
    assert!(checkpoint.save(&mut db, "d").is_err());
    let pending = checkpoint.store.pending().unwrap().unwrap();
    let staged = pending["staged"].as_array().unwrap();
    let uploaded = staged
        .iter()
        .map(|r| r["name"].as_str().unwrap())
        .find(|n| checkpoint.store.read(n).is_ok())
        .unwrap();
    assert_eq!(age_gc(&mut checkpoint.store, &BTreeSet::new()), 0);
    checkpoint.store.read(uploaded).unwrap();
    // A lost upload's incomplete name is repaired under the same lease.
    fs::write(t.path().join("store").join(uploaded), b"partial").unwrap();
    let intended = fs::read(t.path().join("work").join(uploaded)).unwrap();
    assert_eq!(
        checkpoint
            .store
            .create(uploaded, &intended)
            .unwrap_err()
            .to_string(),
        "Immutable asset differs"
    );
    reconcile(&mut checkpoint.store, &t.path().join("work")).unwrap();
    assert!(checkpoint.store.calls.iter().any(|s| s == "delete:after"));
    let p = Pointer::parse(&checkpoint.store.pointer().unwrap().unwrap()).unwrap();
    verify_pointer(&mut checkpoint.store, &p).unwrap();
    // Unknown pointer formats cannot silently turn GC into a zero result.
    fs::write(
        t.path().join("store/pointer.json"),
        br#"{"schema_version":1,"snapshot":null}"#,
    )
    .unwrap();
    assert!(
        gc(
            &mut checkpoint.store,
            &BTreeSet::new(),
            now() + 20_000,
            10_000
        )
        .is_err()
    );
}

#[test]
fn independent_root_and_foreign_key_validation_precede_publication() {
    let (t, mut db) = database();
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    let p = c.save(&mut db, "a").unwrap();
    let mut index = load_index(&mut c.store, &p.current).unwrap();
    index.logical_root = "0".repeat(64);
    let visible = fs::read(t.path().join("work/state.sqlite3")).unwrap();
    let _ = fs::remove_dir_all(t.path().join("work/cache"));
    assert!(restore(&mut c.store, &index, &t.path().join("work")).is_err());
    assert_eq!(
        visible,
        fs::read(t.path().join("work/state.sqlite3")).unwrap()
    );
    let unchecked_writer = Connection::open(t.path().join("source.sqlite3")).unwrap();
    unchecked_writer
        .execute_batch(
            "PRAGMA foreign_keys=OFF; INSERT INTO reservations VALUES('dangling','absent');",
        )
        .unwrap();
    assert!(c.save(&mut db, "b").is_err());
    assert_eq!(c.store.pointer().unwrap().unwrap(), p.bytes().unwrap());
    assert!(c.store.pending().unwrap().is_none());
    assert_eq!(
        visible,
        fs::read(t.path().join("work/state.sqlite3")).unwrap()
    );
    drop(c);
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    assert_eq!(c.pointer(), Some(&p));
    let mut committed = Connection::open(t.path().join("work/state.sqlite3")).unwrap();
    assert_eq!(scan(&mut committed).unwrap(), *c.manifest().unwrap());
    drop(committed);
    // A connection with foreign keys disabled can damage the source, but cannot
    // poison the committed checkpoint or install a durable retry candidate.
    db.execute("DELETE FROM reservations WHERE token='dangling'", [])
        .unwrap();
    c.save(&mut db, "b").unwrap();
    assert_eq!(c.manifest().unwrap(), &scan(&mut db).unwrap());
}
#[test]
fn rollback_and_cascades_are_observed_without_connection_hooks() {
    let (t, mut db) = database();
    db.execute_batch("CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES parent(id) ON DELETE CASCADE); INSERT INTO parent VALUES(1); INSERT INTO child VALUES(1,1);").unwrap();
    let base = scan(&mut db).unwrap();
    let second = Connection::open(t.path().join("source.sqlite3")).unwrap();
    second
        .execute_batch(
            "PRAGMA foreign_keys=ON; BEGIN; UPDATE tasks SET data='temporary'; ROLLBACK;",
        )
        .unwrap();
    assert!(diff(&mut db, Some(&base)).unwrap().changes.is_empty());
    second.execute("DELETE FROM parent", []).unwrap();
    let d = diff(&mut db, Some(&base)).unwrap();
    assert_eq!(
        d.changes
            .iter()
            .filter(|c| matches!(c, Change::Tombstone(_, 1)))
            .count(),
        2
    );
}

#[test]
fn lost_pointer_response_reconciles_then_saves_later_writes() {
    let (t, mut db) = database();
    let mut c = open_test(
        FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None),
        &t.path().join("work"),
    )
    .unwrap();
    c.save(&mut db, "a").unwrap();
    db.execute("UPDATE pipeline_state SET payload='first change'", [])
        .unwrap();
    c.store.fail_on = Some("cas:after".into());
    assert!(c.save(&mut db, "b").is_err());
    let original = Pointer::parse(&c.store.pointer().unwrap().unwrap()).unwrap();
    assert_eq!(original.current.generation, 2);
    assert!(c.store.pending().unwrap().is_some());
    db.execute("UPDATE tasks SET revision=2", []).unwrap();
    drop(c);
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    assert_eq!(c.pointer(), Some(&original));
    let next = c.save(&mut db, "b").unwrap();
    assert_eq!(next.current.generation, 3);
    assert_eq!(next.history[0].run, "a");
    assert_eq!(c.manifest().unwrap(), &scan(&mut db).unwrap());
}

#[test]
fn live_source_cannot_alias_the_checkpoint_workspace() {
    let (t, mut source) = database();
    let directory = t.path().join("work");
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &directory,
    )
    .unwrap();
    let pointer = c.save(&mut source, "a").unwrap();
    let mut alias = Connection::open(directory.join("state.sqlite3")).unwrap();
    alias.execute("UPDATE tasks SET revision=9", []).unwrap();
    let changed = scan(&mut alias).unwrap();
    assert!(c.save(&mut alias, "b").is_err());
    assert_eq!(scan(&mut alias).unwrap(), changed);
    assert_eq!(
        c.store.pointer().unwrap().unwrap(),
        pointer.bytes().unwrap()
    );
}

#[test]
fn row_at_segment_header_boundary_round_trips() {
    let (t, mut db) = database();
    let d = diff(&mut db, None).unwrap();
    let row = d
        .changes
        .iter()
        .find_map(|c| match c {
            Change::Upsert(r) if r.table == "tasks" => Some(r),
            _ => None,
        })
        .unwrap();
    // The encoded record is just under 8 MiB but cannot fit together with the
    // segment format header. Encoder/decoder must agree on usable capacity.
    let previous = match &row.values[7] {
        Cell::Text(b) => b.len(),
        _ => unreachable!(),
    };
    let overhead = 9 + row.encode().len() - previous;
    let payload = vec![b'x'; CHUNK - 1 - overhead];
    db.execute("UPDATE tasks SET data=CAST(? AS TEXT)", [payload])
        .unwrap();
    let mut c = open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap();
    let p = c.save(&mut db, "a").unwrap();
    let index = load_index(&mut c.store, &p.current).unwrap();
    for r in index.closure() {
        parse_segment(&c.store.read(&r.name).unwrap()).unwrap();
    }
    assert_eq!(c.manifest().unwrap(), &scan(&mut db).unwrap());
}

fn simple_database() -> (TempDir, Connection) {
    let t = TempDir::new().unwrap();
    let db = Connection::open(t.path().join("source.sqlite3")).unwrap();
    db.execute_batch("CREATE TABLE p(id INTEGER PRIMARY KEY); INSERT INTO p VALUES(1)")
        .unwrap();
    (t, db)
}
fn checkpoints(t: &TempDir) -> Checkpoints<DirectoryStore> {
    open_test(
        DirectoryStore::open(&t.path().join("store")).unwrap(),
        &t.path().join("work"),
    )
    .unwrap()
}

#[test]
fn review_views_precede_instead_of_triggers() {
    let (t, mut db) = simple_database();
    db.execute_batch(
        "CREATE VIEW z AS SELECT id FROM p; CREATE VIEW a AS SELECT id FROM z;
        CREATE TRIGGER t INSTEAD OF INSERT ON a BEGIN INSERT INTO p VALUES(new.id); END;",
    )
    .unwrap();
    let mut c = checkpoints(&t);
    c.save(&mut db, "a").unwrap();
    let restored = Connection::open(t.path().join("work/state.sqlite3")).unwrap();
    assert_sql_cells_equal(&db, &restored);
    restored.execute("INSERT INTO a VALUES(2)", []).unwrap();
    assert_eq!(
        restored
            .query_row("SELECT count(*) FROM p", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn review_many_saves_rebase_reset_and_collect_superseded_layers() {
    let (t, mut db) = simple_database();
    let mut c = checkpoints(&t);
    let first = c.save(&mut db, "a").unwrap();
    let original = load_index(&mut c.store, &first.current).unwrap().partitions[0]
        .base
        .clone();
    // Well beyond the reproduced 147-save failure, on both sides of a reset.
    for phase in 0..2 {
        for update in 0..310 {
            db.execute("UPDATE p SET id=id+1", []).unwrap();
            c.save(&mut db, "a").unwrap();
            // Exercise collection during sustained use as well as after the
            // final reset; avoid hashing every obsolete index on every save.
            if update % 32 == 31 {
                age_gc(&mut c.store, &BTreeSet::new());
            }
        }
        let previous = c.pointer().unwrap().current.clone();
        let superseded = load_index(&mut c.store, &previous)
            .unwrap()
            .closure()
            .cloned()
            .collect::<Vec<_>>();
        db.execute_batch(if phase == 0 {
            "CREATE TABLE z(x)"
        } else {
            "DROP TABLE z"
        })
        .unwrap();
        let p = c.save(&mut db, "a").unwrap();
        let i = load_index(&mut c.store, &p.current).unwrap();
        assert!(
            i.partitions.iter().all(|p| p.delta.is_empty()),
            "reset must discard cumulative deltas"
        );
        assert_eq!(c.manifest().unwrap(), &scan(&mut db).unwrap());
        for r in &superseded {
            c.store.read(&r.name).unwrap();
        }
        assert!(age_gc(&mut c.store, &BTreeSet::new()) > 0);
        let retained: BTreeSet<_> = i.closure().map(|r| &r.name).collect();
        for r in &superseded {
            if !retained.contains(&r.name) {
                assert!(c.store.read(&r.name).is_err());
            }
        }
    }
    for r in original {
        assert!(c.store.read(&r.name).is_err());
    }
    let p = c.pointer().unwrap().clone();
    verify_pointer(&mut c.store, &p).unwrap();
}

#[test]
fn review_identical_oversized_rows_have_distinct_fragments() {
    let t = TempDir::new().unwrap();
    let mut db = Connection::open(t.path().join("source.sqlite3")).unwrap();
    db.execute_batch("CREATE TABLE payloads(data TEXT)")
        .unwrap();
    let big = "x".repeat(20 * 1024 * 1024);
    for _ in 0..2 {
        db.execute("INSERT INTO payloads VALUES(?)", [&big])
            .unwrap();
    }
    let mut c = checkpoints(&t);
    let p = c.save(&mut db, "a").unwrap();
    let i = load_index(&mut c.store, &p.current).unwrap();
    let names: BTreeSet<_> = i.closure().map(|r| &r.name).collect();
    assert_eq!(names.len(), i.closure().count());
    let restored = Connection::open(t.path().join("work/state.sqlite3")).unwrap();
    assert_sql_cells_equal(&db, &restored);
}

#[test]
fn review_recurrent_run_replaces_its_historical_entry() {
    let (t, mut db) = simple_database();
    let mut c = checkpoints(&t);
    for (n, run) in ["a", "b", "a"].into_iter().enumerate() {
        db.execute("UPDATE p SET id=id+1", []).unwrap();
        let p = c.save(&mut db, run).unwrap();
        assert_eq!(p.current.generation, n as u64 + 1);
    }
    let p = c.pointer().unwrap().clone();
    assert_eq!(
        p.history.iter().map(|r| r.run.as_str()).collect::<Vec<_>>(),
        ["b"]
    );
    assert_eq!(c.save(&mut db, "a").unwrap(), p);
    c.save(&mut db, "c").unwrap();
    let p = c.save(&mut db, "b").unwrap();
    assert_eq!(
        p.history.iter().map(|r| r.run.as_str()).collect::<Vec<_>>(),
        ["c", "a"]
    );
}

#[test]
fn review_source_integrity_and_full_candidate_validation_precede_pending() {
    let (t, mut db) = simple_database();
    db.execute_batch("CREATE TABLE checked(x INTEGER CHECK(x>0))")
        .unwrap();
    let mut c = open_test(
        FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None),
        &t.path().join("work"),
    )
    .unwrap();
    let committed = c.save(&mut db, "a").unwrap();
    db.execute_batch("PRAGMA ignore_check_constraints=ON; INSERT INTO checked VALUES(-1); PRAGMA ignore_check_constraints=OFF").unwrap();
    assert_eq!(
        c.save(&mut db, "b").unwrap_err().to_string(),
        "SQLite integrity_check failed"
    );
    assert!(c.store.pending().unwrap().is_none());
    db.execute("DELETE FROM checked", []).unwrap();
    db.execute("UPDATE p SET id=2", []).unwrap();
    c.store.fail_on = Some("restore:root-checked".into());
    assert!(c.save(&mut db, "b").is_err());
    assert!(c.store.pending().unwrap().is_none());
    assert_eq!(
        c.store.pointer().unwrap().unwrap(),
        committed.bytes().unwrap()
    );
    drop(c);
    let mut c = checkpoints(&t);
    assert_eq!(c.pointer(), Some(&committed));
    c.save(&mut db, "b").unwrap();
}

#[test]
fn review_gc_retains_superseded_base_until_last_historical_root_expires() {
    let (t, mut db) = simple_database();
    let mut c = checkpoints(&t);
    let a = c.save(&mut db, "a").unwrap();
    let base = load_index(&mut c.store, &a.current).unwrap().partitions[0]
        .base
        .clone();
    for (n, run) in ["b", "c", "d"].into_iter().enumerate() {
        // Every metadata change resets the schema/base, so these roots have no
        // accidental dependency on a's segments.
        db.pragma_update(None, "user_version", n as i32 + 1)
            .unwrap();
        c.save(&mut db, run).unwrap();
        age_gc(&mut c.store, &BTreeSet::new());
        for r in &base {
            assert_eq!(c.store.read(&r.name).is_ok(), run != "d");
        }
    }
}

#[test]
fn review_database_header_metadata_round_trips_and_changes_root() {
    for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
        let t = TempDir::new().unwrap();
        let mut db = Connection::open(t.path().join("source.sqlite3")).unwrap();
        db.execute_batch(&format!("PRAGMA encoding='{encoding}'; PRAGMA user_version=7; PRAGMA application_id=42; CREATE TABLE p(x TEXT); INSERT INTO p VALUES('synthetic λ');")).unwrap();
        let mut c = checkpoints(&t);
        let first = c.save(&mut db, "a").unwrap();
        for (user_version, application_id) in [(7, 42), (8, 42), (-3, -12)] {
            db.execute_batch(&format!(
                "PRAGMA user_version={user_version}; PRAGMA application_id={application_id};"
            ))
            .unwrap();
            let p = c.save(&mut db, "a").unwrap();
            if user_version != 7 {
                assert_ne!(p, first);
            }
            let restored = Connection::open(t.path().join("work/state.sqlite3")).unwrap();
            for pragma in ["user_version", "application_id", "encoding"] {
                let sql = format!("PRAGMA {pragma}");
                assert_eq!(
                    db.query_row(&sql, [], |r| r.get::<_, rusqlite::types::Value>(0))
                        .unwrap(),
                    restored
                        .query_row(&sql, [], |r| r.get::<_, rusqlite::types::Value>(0))
                        .unwrap(),
                    "{pragma} {encoding}"
                );
            }
            assert_sql_cells_equal(&db, &restored);
        }
    }
}

#[test]
fn review_repair_preserves_occupant_when_spool_is_invalid() {
    for missing in [false, true] {
        let (t, mut db) = simple_database();
        let mut c = open_test(
            FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None),
            &t.path().join("work"),
        )
        .unwrap();
        c.store.fail_on = Some("create:after".into());
        assert!(c.save(&mut db, "a").is_err());
        let pending = c.store.pending().unwrap().unwrap();
        let name = pending["staged"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .find(|n| c.store.read(n).is_ok())
            .unwrap();
        let intended = fs::read(t.path().join("work").join(name)).unwrap();
        // Recorded listing checksums can match even after same-length byte
        // corruption. Repair must verify reads and preserve this occupant
        // until the replacement spool has itself passed verification.
        let occupant = vec![b'?'; intended.len()];
        fs::write(t.path().join("store").join(name), &occupant).unwrap();
        let listed = c.store.list().unwrap();
        let asset = listed.iter().find(|a| a.name == name).unwrap();
        assert_eq!(asset.bytes, intended.len() as u64);
        assert_eq!(asset.digest, Some(outreach_canon::sha256(&intended)));
        if missing {
            fs::remove_file(t.path().join("work").join(name)).unwrap();
        } else {
            fs::write(t.path().join("work").join(name), b"broken spool").unwrap();
        }
        assert!(reconcile(&mut c.store, &t.path().join("work")).is_err());
        assert_eq!(c.store.read(name).unwrap(), occupant);
        fs::write(t.path().join("work").join(name), intended).unwrap();
        reconcile(&mut c.store, &t.path().join("work")).unwrap();
    }
}

#[test]
fn review_restore_refuses_old_sqlite_sidecars() {
    let (t, mut db) = simple_database();
    let mut c = checkpoints(&t);
    let p = c.save(&mut db, "a").unwrap();
    let i = load_index(&mut c.store, &p.current).unwrap();
    for suffix in ["-journal", "-wal", "-shm"] {
        let out = t.path().join(format!("sidecars-state.sqlite3{suffix}"));
        fs::create_dir(&out).unwrap();
        fs::write(out.join("state.sqlite3"), b"old authoritative bytes").unwrap();
        let sidecar = out.join(format!("state.sqlite3{suffix}"));
        fs::write(&sidecar, b"synthetic crashed writer").unwrap();
        assert!(restore(&mut c.store, &i, &out).is_err(), "{suffix}");
        assert_eq!(
            fs::read(out.join("state.sqlite3")).unwrap(),
            b"old authoritative bytes"
        );
        assert!(sidecar.exists());
        fs::remove_file(sidecar).unwrap();
        restore(&mut c.store, &i, &out).unwrap();
    }
}

#[test]
fn review_recorded_listing_digest_cannot_hide_reachable_corruption() {
    let (t, mut db) = simple_database();
    let mut c = checkpoints(&t);
    let committed = c.save(&mut db, "a").unwrap();
    let i = load_index(&mut c.store, &committed.current).unwrap();
    let segment = &i.partitions[0].base[0];
    let mut corrupt = c.store.read(&segment.name).unwrap();
    corrupt[0] ^= 1;
    fs::write(t.path().join("store").join(&segment.name), corrupt).unwrap();
    let listed = c.store.list().unwrap();
    let asset = listed.iter().find(|a| a.name == segment.name).unwrap();
    assert_eq!(asset.bytes, segment.bytes);
    assert_eq!(asset.digest.as_ref(), Some(&segment.sha256));
    // Without a verified local recovery copy this audit must fail closed.
    for directory in ["work", "work/cache", "work/validation/cache"] {
        let path = t.path().join(directory).join(&segment.name);
        if path.exists() {
            fs::remove_file(path).unwrap();
        }
    }
    assert_eq!(
        c.save(&mut db, "a").unwrap_err().to_string(),
        "Retained material corrupt; no verified local repair copy"
    );
    assert_eq!(
        c.store.pointer().unwrap().unwrap(),
        committed.bytes().unwrap()
    );
    drop(c);
    // A verified warm local cache can still restore. Cold acquisition must
    // detect the corrupt store. This small closure is fully covered by one
    // periodic writer audit; larger closures rotate through bounded batches.
    fs::remove_dir_all(t.path().join("work/cache")).unwrap();
    assert!(
        open_test(
            DirectoryStore::open(&t.path().join("store")).unwrap(),
            &t.path().join("work"),
        )
        .is_err()
    );
}

#[test]
fn review_temporary_hot_journals_recover_pending_and_refresh() {
    const CHILD_DATABASE: &str = "OUTREACH_LEDGER_TEST_HOT_JOURNAL";
    if let Some(path) = std::env::var_os(CHILD_DATABASE) {
        let db = Connection::open(path).unwrap();
        // Spill dirty pages so SQLite fsyncs a nonzero, valid rollback-journal
        // header. Exit without dropping the connection or rolling back.
        db.execute_batch(
            "PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA cache_size=8;
            CREATE TABLE crash_pad(payload BLOB);
            WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<64)
            INSERT INTO crash_pad SELECT zeroblob(4096) FROM n;
            BEGIN IMMEDIATE; UPDATE crash_pad SET payload=randomblob(4096);",
        )
        .unwrap();
        std::process::exit(86);
    }
    let (t, mut db) = simple_database();
    let mut c = open_test(
        FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None),
        &t.path().join("work"),
    )
    .unwrap();
    c.save(&mut db, "a").unwrap();
    db.execute("UPDATE p SET id=2", []).unwrap();
    c.store.fail_on = Some("create:before".into());
    assert!(c.save(&mut db, "b").is_err());
    let candidate = Pointer::parse(
        canonical(&c.store.pending().unwrap().unwrap()["candidate"])
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    drop(c);
    for directory in [t.path().join("work"), t.path().join("work/validation")] {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "review_temporary_hot_journals_recover_pending_and_refresh",
                "--nocapture",
            ])
            .env(CHILD_DATABASE, directory.join("state.next.sqlite3"))
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(86), "{child:?}");
        let journal = fs::read(directory.join("state.next.sqlite3-journal")).unwrap();
        assert!(journal.len() > 512);
        assert_eq!(
            &journal[..8],
            &[0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7]
        );
        // All temporary side files are disposable, including stale WAL mode
        // files beside a crashed temporary rollback-mode reconstruction.
        for suffix in ["-wal", "-shm"] {
            fs::write(
                directory.join(format!("state.next.sqlite3{suffix}")),
                b"stale",
            )
            .unwrap();
        }
    }
    let mut c = checkpoints(&t);
    assert_eq!(c.pointer(), Some(&candidate));
    assert!(c.store.pending().unwrap().is_none());
    assert_eq!(c.manifest().unwrap(), &scan(&mut db).unwrap());
    for directory in [t.path().join("work"), t.path().join("work/validation")] {
        for suffix in ["", "-journal", "-wal", "-shm"] {
            assert!(
                !directory
                    .join(format!("state.next.sqlite3{suffix}"))
                    .exists()
            );
        }
    }
    db.execute("UPDATE p SET id=3", []).unwrap();
    let saved = c.save(&mut db, "c").unwrap();
    assert_eq!(saved.current.generation, candidate.current.generation + 1);
    assert_eq!(c.manifest().unwrap(), &scan(&mut db).unwrap());
}

#[test]
fn review_reusing_old_material_refreshes_gc_age() {
    let t = TempDir::new().unwrap();
    let mut s = DirectoryStore::open(&t.path().join("store")).unwrap();
    let b = b"synthetic staged reuse";
    let r = Reference::new(b, false);
    s.create(&r.name, b).unwrap();
    fs::File::open(t.path().join("store").join(&r.name))
        .unwrap()
        .set_modified(UNIX_EPOCH + std::time::Duration::from_secs(1))
        .unwrap();
    s.create(&r.name, b).unwrap();
    assert_eq!(gc(&mut s, &BTreeSet::new(), now(), 10_000).unwrap(), 0);
    assert_eq!(s.read(&r.name).unwrap(), b);
    assert_eq!(age_gc(&mut s, &BTreeSet::new()), 1);
    drop(s);

    let (t, mut db) = simple_database();
    let mut c = open_test(
        FaultStore::new(DirectoryStore::open(&t.path().join("store")).unwrap(), None),
        &t.path().join("work"),
    )
    .unwrap();
    c.store.fail_on = Some("cas:before".into());
    assert!(c.save(&mut db, "a").is_err());
    let pending = c.store.pending().unwrap().unwrap();
    let names: BTreeSet<_> = pending["staged"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["name"].as_str().unwrap().to_owned())
        .collect();
    for name in &names {
        fs::File::open(t.path().join("store").join(name))
            .unwrap()
            .set_modified(UNIX_EPOCH + std::time::Duration::from_secs(1))
            .unwrap();
    }
    let reuse_start = now();
    reconcile(&mut c.store, &t.path().join("work")).unwrap();
    for a in c.store.list().unwrap() {
        if names.contains(&a.name) {
            assert!(a.created >= reuse_start);
        }
    }
}
