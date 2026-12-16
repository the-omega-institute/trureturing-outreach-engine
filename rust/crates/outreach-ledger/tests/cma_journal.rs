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
    pointer["generation"] = Value::from(8);
    assert!(restore(&path, &pointer, read).is_err());
}
