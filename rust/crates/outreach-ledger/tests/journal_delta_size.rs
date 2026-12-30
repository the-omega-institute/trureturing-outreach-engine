use outreach_canon::{Value, canonical, parse};
use outreach_ledger::cma_journal::{read_bounded, restore};
use outreach_ledger::incremental::scan::{Change, diff, scan};
use outreach_model::cma_journal::{MAX_BYTES, large_diagnostic, name, request, verify};
use rusqlite::Connection;

fn input() -> Value {
    parse(
        r#"{"operation":"prepare-generic",
            "pointer":{"schema_version":1,"generation":1,"snapshot":{"sha256":"base"}},
            "start":[0,1,1],"end":[2,1,1],"delta":{"rows":[
              {"table":"pipeline_state","old":null,"new":["mailbox",""]}]}}"#,
    )
    .unwrap()
}

fn commit_and_replay(mut input: Value, expected: &str, initial: Option<&str>) {
    let receipt = request(&input).unwrap();
    let raw = canonical(&receipt).unwrap();
    let asset_name = name(&receipt).unwrap();
    input["operation"] = "commit".into();
    input["receipt"] = receipt.clone();
    input["asset"]["id"] = 1.into();
    input["asset"]["name"] = asset_name.clone().into();
    input["readback"] = raw.clone().into();
    let pointer = request(&input).unwrap();
    assert_eq!(verify(&pointer, 0, &raw).unwrap(), receipt);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("base.sqlite3");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE pipeline_state(key TEXT PRIMARY KEY,payload TEXT NOT NULL);
         CREATE TABLE input_asset_receipts(identity PRIMARY KEY,generation);",
    )
    .unwrap();
    if let Some(initial) = initial {
        db.execute("INSERT INTO pipeline_state VALUES('mailbox',?)", [initial])
            .unwrap();
    }
    for _ in 0..2 {
        restore(&path, &pointer, |name| {
            assert_eq!(name, asset_name);
            read_bounded(raw.as_bytes())
        })
        .unwrap();
        let actual: String = db
            .query_row(
                "SELECT payload FROM pipeline_state WHERE key='mailbox'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(actual.as_bytes(), expected.as_bytes());
        assert_eq!(
            db.query_row("SELECT count(*) FROM input_asset_receipts", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}

#[test]
fn exact_receipt_bounds_prepare_name_commit_verify_and_restore_for_both_schemas() {
    assert_eq!(MAX_BYTES, 8 * 1024 * 1024);
    for legacy in [false, true] {
        for size in [
            MAX_BYTES / 2,
            MAX_BYTES * 3 / 4,
            MAX_BYTES * 3 / 4 + 1,
            MAX_BYTES,
        ] {
            let mut input = input();
            if legacy {
                input["delta"] =
                    parse(r#"{"tasks":[],"events":[],"state":[{"key":"mailbox","payload":""}]}"#)
                        .unwrap();
                input["counts"]["state"] = 1.into();
            }
            let overhead = canonical(&request(&input).unwrap()).unwrap().len();
            let payload = "x".repeat(size - overhead);
            if legacy {
                input["delta"]["state"][0]["payload"] = payload.clone().into();
            } else {
                input["delta"]["rows"][0]["new"][1] = payload.clone().into();
            }
            let receipt = request(&input).unwrap();
            assert_eq!(canonical(&receipt).unwrap().len(), size);
            assert_eq!(
                large_diagnostic(&receipt).unwrap(),
                (size > MAX_BYTES * 3 / 4).then(|| format!(
                    "journal-receipt-large bytes={size} bound={MAX_BYTES} largest_table=pipeline_state"
                ))
            );
            commit_and_replay(input.clone(), &payload, None);

            if size == MAX_BYTES {
                let mut over = receipt;
                if legacy {
                    input["delta"]["state"][0]["payload"] = format!("{payload}x").into();
                    over["state"][0]["payload"] = format!("{payload}x").into();
                } else {
                    input["delta"]["rows"][0]["new"][1] = format!("{payload}x").into();
                    over["rows"][0]["new"][1] = format!("{payload}x").into();
                }
                assert_eq!(canonical(&over).unwrap().len(), MAX_BYTES + 1);
                assert!(name(&over).is_err());
                let over_raw = canonical(&over).unwrap();
                assert!(read_bounded(over_raw.as_bytes()).is_err());
                let mut pointer = input["pointer"].clone();
                pointer["schema_version"] = 2.into();
                pointer["cma_journal"] = parse(r#"[{"name":""}]"#).unwrap();
                pointer["cma_journal"][0]["name"] = format!(
                    "cma-journal-{}.json",
                    outreach_canon::digest(&over).unwrap()
                )
                .into();
                assert!(verify(&pointer, 0, &over_raw).is_err());
                assert_eq!(
                    request(&input).unwrap(),
                    if legacy {
                        Value::Null
                    } else {
                        format!("oversized bytes={}", MAX_BYTES + 1).into()
                    }
                );
            }
        }
    }
}

#[test]
fn warning_starts_one_byte_above_three_quarters_and_aggregates_only_validated_table_names() {
    let mut input = input();
    let overhead = canonical(&request(&input).unwrap()).unwrap().len();
    input["delta"]["rows"][0]["new"][1] = "x".repeat(MAX_BYTES * 3 / 4 + 1 - overhead).into();
    let mut receipt = request(&input).unwrap();
    assert_eq!(
        large_diagnostic(&receipt).unwrap(),
        Some(format!(
            "journal-receipt-large bytes={} bound={MAX_BYTES} largest_table=pipeline_state",
            MAX_BYTES * 3 / 4 + 1
        ))
    );
    receipt["rows"][0]["table"] = "untrusted-content".into();
    assert!(large_diagnostic(&receipt).is_err());

    // The largest table is the sum of its encoded changes, even when another
    // table has the largest individual row. No keys or payloads enter the line.
    let mut input = input;
    input["end"][0] = 6.into();
    input["delta"]["rows"] = parse(
        r#"[{"table":"pipeline_state","old":null,"new":["first",""]},
            {"table":"pipeline_state","old":null,"new":["second",""]},
            {"table":"control_events","old":null,"new":["event",""]}]"#,
    )
    .unwrap();
    for (index, size) in [(0, 1_600_000), (1, 1_600_000), (2, 3_100_000)] {
        input["delta"]["rows"][index]["new"][1] = "x".repeat(size).into();
    }
    let receipt = request(&input).unwrap();
    assert_eq!(
        large_diagnostic(&receipt).unwrap(),
        Some(format!(
            "journal-receipt-large bytes={} bound={MAX_BYTES} largest_table=pipeline_state",
            canonical(&receipt).unwrap().len()
        ))
    );
}

#[test]
fn cursor_change_repeats_full_text_payload_in_both_delta_formats() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE pipeline_state(key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        .unwrap();
    let mut payload = parse(r#"{"through":1,"inventory":""}"#).unwrap();
    // A synthetic quote-heavy inventory fits in SQLite's TEXT column but
    // crossed the old receipt bound when that JSON string was encoded again.
    // The TEXT row is about 4.2 MB; the new 8 MiB receipt bound contains it.
    payload["inventory"] = format!("{}{}", "\"".repeat(1_100_000), "x".repeat(2_000_000)).into();
    db.execute(
        "INSERT INTO pipeline_state VALUES('mailbox', ?)",
        [canonical(&payload).unwrap()],
    )
    .unwrap();
    let mut base = scan(&mut db).unwrap();
    for cutoff in [2, 3] {
        let initial = canonical(&payload).unwrap();
        payload["through"] = cutoff.into();
        let text = canonical(&payload).unwrap();
        assert!((4_200_000..4_250_000).contains(&text.len()));
        assert!(text.len() < MAX_BYTES);
        db.execute(
            "UPDATE pipeline_state SET payload=? WHERE key='mailbox'",
            [&text],
        )
        .unwrap();
        let delta = diff(&mut db, Some(&base)).unwrap();
        assert!(!delta.reset);
        let [Change::Upsert(row)] = delta.changes.as_slice() else {
            panic!("Expected exactly one changed row");
        };
        assert_eq!(row.table, "pipeline_state");
        assert!(row.encode().len() > text.len());
        let mut input = input();
        input["delta"]["rows"][0]["old"] = Value::Array(vec!["mailbox".into()]);
        input["delta"]["rows"][0]["new"] =
            Value::Array(vec!["mailbox".into(), text.clone().into()]);
        // prepare runs rows::compact before measuring the complete receipt.
        let receipt = request(&input).unwrap();
        assert!(receipt.is_object());
        assert!(canonical(&receipt).unwrap().len() > MAX_BYTES / 2);
        assert!(canonical(&receipt).unwrap().len() < MAX_BYTES);
        commit_and_replay(input, &text, Some(&initial));
        base = delta.manifest;
        assert!(diff(&mut db, Some(&base)).unwrap().changes.is_empty());
    }
}
