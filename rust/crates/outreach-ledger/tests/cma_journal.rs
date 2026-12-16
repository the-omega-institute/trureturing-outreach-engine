use outreach_canon::{Value, canonical, parse};
use outreach_ledger::checkpoint::Pointer;
use outreach_ledger::cma_journal::restore;
use outreach_model::cma_journal::{name, request};
use rusqlite::Connection;

#[test]
fn prepare_rejects_stale_intent_even_before_snapshot_fallback() {
    let mut input = parse(include_str!("../../../../scenarios/cma-journal.json")).unwrap();
    input["operation"] = "prepare".into();
    for field in ["revision", "request_hash"] {
        for source in ["intent", "current", "delta"] {
            let mut stale = input.clone();
            let row = if source == "delta" {
                &mut stale["delta"]["tasks"][0]
            } else {
                &mut stale[source]
            };
            row[field] = if field == "revision" {
                4.into()
            } else {
                "other".into()
            };
            assert!(request(&stale).is_err());
            stale["end"][0] = 99.into();
            assert!(request(&stale).is_err());
        }
    }
}

#[test]
fn replay_exact_command_once_and_refuse_stale_base() {
    let mut input = parse(include_str!("../../../../scenarios/cma-journal.json")).unwrap();
    input["operation"] = "prepare".into();
    let receipt = request(&input).unwrap();
    let raw = canonical(&receipt).unwrap();
    let mut asset = parse(r#"{"id":1}"#).unwrap();
    asset["name"] = name(&receipt).unwrap().into();
    input["operation"] = "commit".into();
    input["receipt"] = receipt;
    input["asset"] = asset;
    input["readback"] = raw.clone().into();
    let mut pointer = request(&input).unwrap();
    assert_eq!(pointer["schema_version"], 2);
    Pointer::parse(pointer.clone()).unwrap();
    let mut invalid = pointer.clone();
    invalid["schema_version"] = 1.into();
    assert!(Pointer::parse(invalid).is_err());
    let mut missing = input["pointer"].clone();
    missing["schema_version"] = 2.into();
    assert!(Pointer::parse(missing).is_err());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE tasks(id PRIMARY KEY,request,request_hash,owner,kind,state,revision,data,updated);
        CREATE TABLE pipeline_state(key PRIMARY KEY,payload);
        CREATE TABLE task_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,id,state,revision,at,data);
        CREATE TABLE input_asset_receipts(identity PRIMARY KEY,generation);
        INSERT INTO tasks(id,request_hash,revision) VALUES('job','synthetic',1);").unwrap();
    let read = |_: &str| Ok(raw.as_bytes().to_vec());
    assert!(restore(&path, &pointer, read).is_err());
    db.execute("UPDATE tasks SET revision=2", []).unwrap();
    for _ in 0..2 {
        restore(&path, &pointer, read).unwrap();
    }
    let query = |sql: &str| {
        db.query_row(sql, [], |row| row.get::<_, String>(0))
            .unwrap()
    };
    let data = parse(&query("SELECT data FROM tasks")).unwrap();
    assert_eq!(data["repairs"][0]["command_key"], "retry");
    assert_eq!(data["repairs"][0]["prompt"], "exact\ncorrection");
    assert_eq!(
        parse(&query("SELECT payload FROM pipeline_state")).unwrap()[0]["intent"]["key"],
        "resume"
    );
    assert_eq!(query("SELECT CAST(count(*) AS TEXT) FROM task_events"), "1");
    let mut generic = parse(include_str!("../../../../scenarios/generic-journal.json")).unwrap();
    generic["pointer"] = pointer;
    let delta = request(&generic).unwrap();
    assert_eq!(delta["kind"], "generic");
    assert!(delta.get("intent").is_none());
    let mut invalid = delta.clone();
    invalid["intent"] = input["intent"].clone();
    assert!(name(&invalid).is_err());
    invalid.as_object_mut().unwrap().shift_remove("kind");
    invalid.as_object_mut().unwrap().shift_remove("intent");
    assert!(name(&invalid).is_err());
    let second = canonical(&delta).unwrap();
    generic["operation"] = "commit".into();
    generic["asset"]["id"] = 2.into();
    generic["asset"]["name"] = name(&delta).unwrap().into();
    generic["receipt"] = delta;
    generic["readback"] = second.clone().into();
    pointer = request(&generic).unwrap();
    let read = |name: &str| {
        Ok(if name == generic["asset"]["name"] {
            second.as_bytes().to_vec()
        } else {
            raw.as_bytes().to_vec()
        })
    };
    for _ in 0..2 {
        restore(&path, &pointer, read).unwrap();
    }
    assert_eq!(
        query("SELECT payload FROM pipeline_state WHERE key='pending'"),
        r#"{"key":"original"}"#
    );
    assert_eq!(
        query("SELECT CAST(count(*) AS TEXT) FROM input_asset_receipts"),
        "2"
    );
    let mut rows = parse(include_str!(
        "../../../../scenarios/ledger-rows-journal.json"
    ))
    .unwrap();
    rows["pointer"] = pointer;
    let receipt = request(&rows).unwrap();
    let third = canonical(&receipt).unwrap();
    rows["operation"] = "commit".into();
    rows["asset"]["id"] = 3.into();
    rows["asset"]["name"] = name(&receipt).unwrap().into();
    rows["receipt"] = receipt;
    rows["readback"] = third.clone().into();
    pointer = request(&rows).unwrap();
    let mixed = |asset: &str| {
        if asset == rows["asset"]["name"] {
            Ok(third.as_bytes().to_vec())
        } else {
            read(asset)
        }
    };
    db.execute_batch(
        "CREATE TABLE control_events(id PRIMARY KEY,payload);
        CREATE TABLE pipeline_sources(result_id PRIMARY KEY,identity,payload,baseline,task_id);
        CREATE TABLE items(id PRIMARY KEY,state,version,kind,reason);
        CREATE TABLE versions(item,version,hash,workflow,packet,PRIMARY KEY(item,version));",
    )
    .unwrap();
    // Fail near the end. Earlier writes and receipt coverage must roll back.
    assert!(restore(&path, &pointer, mixed).is_err());
    assert_eq!(
        query("SELECT CAST(count(*) AS TEXT) FROM control_events"),
        "0"
    );
    db.execute_batch("CREATE TABLE reviews(item,version,envelope,PRIMARY KEY(item,version));")
        .unwrap();
    for _ in 0..2 {
        restore(&path, &pointer, mixed).unwrap();
    }
    assert_eq!(
        query("SELECT payload FROM control_events"),
        r#"{ "sample": true }"#
    );
    assert_eq!(query("SELECT task_id FROM pipeline_sources"), "job");
    assert_eq!(
        query("SELECT envelope FROM reviews"),
        r#"{ "approved": true }"#
    );
    assert_eq!(
        query("SELECT CAST(count(*) AS TEXT) FROM input_asset_receipts"),
        "3"
    );
    pointer["generation"] = Value::from(8);
    assert!(restore(&path, &pointer, mixed).is_err());
}

#[test]
fn extended_capture_rejects_missing_writes_and_stale_intent() {
    let mut input = parse(include_str!("../../../../scenarios/cma-journal.json")).unwrap();
    input["operation"] = "prepare".into();
    input["delta"] = parse(
        r#"{"rows":[{"table":"tasks","old":["job",2,"synthetic",1],
        "new":["job","{}","synthetic","owner","research","admitting",3,"{}",123.5,1]}]}"#,
    )
    .unwrap();
    input["end"][0] = 3.into();
    let receipt = request(&input).unwrap();
    assert_eq!(receipt["schema"], "outreach.cma-journal.v2");
    let mut invalid = receipt.clone();
    invalid["schema"] = "outreach.cma-journal.v1".into();
    assert!(name(&invalid).is_err());
    invalid = receipt;
    invalid["rows"][0]["table"] = "unknown".into();
    assert!(name(&invalid).is_err());
    input["end"][0] = 4.into();
    assert_eq!(request(&input).unwrap(), "untracked-write total_changes");
    input["delta"]["rows"][0]["new"][6] = 4.into();
    assert!(request(&input).is_err());
}
