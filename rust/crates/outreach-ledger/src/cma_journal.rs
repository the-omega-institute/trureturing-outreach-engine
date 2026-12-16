//! Replay into the verified working copy before opening either writer.
//! SQLite row text is opaque: no reserialization of commands or task events.
use crate::{Result, writer::ensure};
use outreach_canon::{Value, input_identity};
use outreach_model::cma_journal::{assets, verify};
use rusqlite::{Connection, OpenFlags, params};
use std::path::Path;

fn text(v: &Value) -> Result<&str> {
    v.as_str().ok_or_else(|| "Invalid journal text".into())
}
fn integer(v: &Value) -> Result<i64> {
    v.as_i64().ok_or_else(|| "Invalid journal revision".into())
}
fn time(v: &Value) -> Result<f64> {
    v.as_f64().ok_or_else(|| "Invalid journal time".into())
}

pub fn restore(
    path: &Path,
    pointer: &Value,
    mut read: impl FnMut(&str) -> Result<Vec<u8>>,
) -> Result<()> {
    let list = assets(pointer)?;
    if list.is_empty() {
        return Ok(());
    }
    let mut db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let tx = db.transaction()?;
    for (index, asset) in list.iter().enumerate() {
        let bytes = read(text(&asset["name"])?)?;
        let receipt = verify(
            pointer,
            index,
            std::str::from_utf8(&bytes).map_err(|_| "Invalid journal bytes")?,
        )?;
        let identity = input_identity(asset)?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM input_asset_receipts WHERE identity=?)",
            [&identity],
            |row| row.get::<_, bool>(0),
        )? {
            continue;
        }
        for row in receipt["tasks"].as_array().unwrap() {
            let n = tx.execute("UPDATE tasks SET request=?,request_hash=?,owner=?,kind=?,state=?,revision=?,data=?,updated=?
                WHERE id=? AND revision=? AND request_hash=?",params![
                text(&row["request"])?,text(&row["request_hash"])?,text(&row["owner"])?,text(&row["kind"])?,
                text(&row["state"])?,integer(&row["revision"])?,text(&row["data"])?,time(&row["updated"])?,
                text(&row["id"])?,integer(&row["old_revision"])?,text(&row["old_hash"])?])?;
            ensure(n == 1, "CMA task base changed")?;
        }
        for row in receipt["events"].as_array().unwrap() {
            tx.execute(
                "INSERT INTO task_events(seq,id,state,revision,at,data) VALUES(?,?,?,?,?,?)",
                params![
                    integer(&row["seq"])?,
                    text(&row["id"])?,
                    text(&row["state"])?,
                    integer(&row["revision"])?,
                    time(&row["at"])?,
                    text(&row["data"])?
                ],
            )?;
        }
        for row in receipt["state"].as_array().unwrap() {
            let key = text(&row["key"])?;
            if row["payload"].is_null() {
                tx.execute("DELETE FROM pipeline_state WHERE key=?", [key])?;
            } else {
                tx.execute(
                    "INSERT OR REPLACE INTO pipeline_state(key,payload) VALUES(?,?)",
                    [key, text(&row["payload"])?],
                )?;
            }
        }
        let intent = &receipt["intent"];
        if let Some(id) = intent["task_id"].as_str() {
            ensure(tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND revision=? AND request_hash=?)",
                params![id,integer(&intent["revision"])?,text(&intent["request_hash"])?], |r|r.get::<_,bool>(0))?, "CMA intent changed")?;
        }
        tx.execute(
            "INSERT INTO input_asset_receipts VALUES(?,?)",
            params![
                identity,
                integer(&pointer["generation"])?
                    .checked_add(1)
                    .ok_or("Generation overflow")?
            ],
        )?;
    }
    tx.commit()?;
    Ok(())
}
