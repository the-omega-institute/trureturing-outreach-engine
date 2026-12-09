//! Measured, versioned routing. Table identity and rowid remain independent.
use super::{
    format::put_bytes,
    scan::{Cell, Row, Schema},
};
use crate::{Result, writer::ensure};
use outreach_canon::sha256;
use std::collections::BTreeSet;
pub const ROUTING: &str = "outreach-ledger-routing-v1";

pub fn rule(table: &str, extra: &BTreeSet<String>) -> Result<(u64, Option<&'static str>)> {
    Ok(match table {
        "tasks" => (16, Some("id")),
        "task_events" => (4, Some("id")),
        "versions" => (4, Some("item")),
        "control_events" => (4, Some("id")),
        "items"
        | "research"
        | "reviews"
        | "attempts"
        | "reservations"
        | "events"
        | "pipeline_sources"
        | "input_asset_receipts"
        | "pipeline_state"
        | "policies"
        | "task_migrations"
        | "sqlite_sequence" => (1, None),
        _ if extra.contains(table) => (1, None),
        _ => return Err("Unclassified routing table".into()),
    })
}
pub fn partitions(schema: &Schema, extra: &BTreeSet<String>) -> Result<Vec<(String, u64)>> {
    let mut result = Vec::new();
    for table in schema.columns.keys() {
        let (count, key) = rule(table, extra)?;
        if let Some(key) = key {
            ensure(
                schema.columns[table].iter().any(|s| s == key),
                "Missing routing key",
            )?;
        }
        for bucket in 0..count {
            result.push((table.clone(), bucket));
        }
    }
    Ok(result)
}
pub fn bucket(row: &Row, schema: &Schema, extra: &BTreeSet<String>) -> Result<u64> {
    let columns = schema.columns.get(&row.table).ok_or("Unknown row table")?;
    ensure(
        row.values.len() == columns.len(),
        "Row column count mismatch",
    )?;
    let (count, key) = rule(&row.table, extra)?;
    let Some(key) = key else {
        return Ok(0);
    };
    let column = columns
        .iter()
        .position(|s| s == key)
        .ok_or("Missing routing key")?;
    let mut b = Vec::new();
    match &row.values[column] {
        Cell::Text(v) => {
            b.push(3);
            put_bytes(&mut b, v);
        }
        Cell::Integer(v) => {
            b.push(1);
            b.extend(v.to_be_bytes());
        }
        Cell::Null => b.push(0),
        _ => return Err("Unsupported routing key type".into()),
    }
    let digest = sha256(&b);
    Ok(u64::from_str_radix(&digest[..16], 16).map_err(|_| "Invalid routing digest")? % count)
}
