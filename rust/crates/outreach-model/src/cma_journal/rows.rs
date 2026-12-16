//! The capture and replay column lists are one wire contract. Only these
//! static identifiers can reach SQL. All receipt values are bound parameters.
use super::check;
use outreach_canon::{Result, Value};

pub const SCHEMA: &str = "outreach.cma-journal.v2";

pub struct Table {
    pub name: &'static str,
    pub keys: &'static str,
    pub columns: &'static str,
}

const fn table(name: &'static str, keys: &'static str, columns: &'static str) -> Table {
    Table {
        name,
        keys,
        columns,
    }
}

// Include the task's physical arrival order and the optimistic update guard.
// For both event streams seq is already an alias of rowid.
const TABLES: &[Table] = &[
    table(
        "tasks",
        "id,revision,request_hash,rowid",
        "id,request,request_hash,owner,kind,state,revision,data,updated,rowid",
    ),
    table("task_events", "seq", "seq,id,state,revision,at,data"),
    table("pipeline_state", "key", "key,payload"),
    table("control_events", "id", "id,payload"),
    table(
        "pipeline_sources",
        "result_id",
        "result_id,identity,payload,baseline,task_id",
    ),
    table("input_asset_receipts", "identity", "identity,generation"),
    table("items", "id", "id,state,version,kind,reason"),
    table(
        "versions",
        "item,version",
        "item,version,hash,workflow,packet",
    ),
    table("research", "item,version", "item,version,report"),
    table("reviews", "item,version", "item,version,envelope"),
    table("policies", "kind", "kind,revision,snapshot"),
    table(
        "attempts",
        "item",
        "item,key,transport,status,calls,policy_revision,authority,locator,readback",
    ),
    table("reservations", "token", "token,item"),
    table("events", "seq", "seq,at,item,action,data"),
];

fn capture(prefix: &str, columns: &str) -> String {
    let args = columns
        .split(',')
        .map(|c| format!("{prefix}.{c}"))
        .collect::<Vec<_>>();
    format!("cma_row({})", args.join(","))
}

pub(super) fn tracking(tables: &Value) -> Result<Value> {
    let mut sql = String::new();
    let mut incompatible = Vec::new();
    for (name, columns) in tables
        .as_object()
        .ok_or_else(|| outreach_canon::Error::new("Missing tables"))?
    {
        // Unknown and incompatible tables get diagnostic triggers only. The total_changes
        // check independently catches writes even without such a trigger.
        if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || name.starts_with("sqlite_")
        {
            continue;
        }
        let spec = TABLES.iter().find(|t| t.name == name);
        let capture_spec = spec.filter(|t| {
            columns.as_array().is_some_and(|cols| {
                cols.iter().map(Value::as_str).eq(t
                    .columns
                    .split(',')
                    .filter(|c| *c != "rowid")
                    .map(Some))
            })
        });
        if spec.is_some() && capture_spec.is_none() {
            incompatible.push(name.as_str());
        }
        for op in ["INSERT", "UPDATE", "DELETE"] {
            sql.push_str(&format!(
                "DROP TRIGGER IF EXISTS temp.\"cma_{name}_{op}\";\n"
            ));
            // Two NULLs identify a write without a replayable row image.
            let old = capture_spec
                .filter(|_| op != "INSERT")
                .map_or("NULL".into(), |t| capture("OLD", t.keys));
            let new = capture_spec
                .filter(|_| op != "DELETE")
                .map_or("NULL".into(), |t| capture("NEW", t.columns));
            sql.push_str(&format!(
                r#"CREATE TEMP TRIGGER "cma_{name}_{op}" AFTER {op} ON main."{name}"
                BEGIN INSERT INTO cma_changes VALUES('{name}',{old},{new}); END;
"#
            ));
        }
    }
    let mut plan = Value::Null;
    plan["sql"] = sql.into();
    plan["incompatible"] = incompatible.into();
    Ok(plan)
}

// Accounting always covers every write. For a series of in-place task
// edits, publish just the first guard and final image, retaining all events.
pub(super) fn compact(delta: &mut Value) {
    let changes = delta["rows"].as_array_mut().expect("checked journal rows");
    let mut edits = std::collections::BTreeMap::<String, usize>::new();
    let mut out = Vec::<Value>::new();
    for mut change in changes.drain(..) {
        if change["table"] == "tasks" {
            let old = &change["old"];
            let new = &change["new"];
            if old[0] == new[0] && old[3] == new[9] {
                let id = old[0].as_str().expect("validated task id");
                if let Some(&index) = edits.get(id) {
                    let prior = &out[index]["new"];
                    if prior[6] == old[1] && prior[2] == old[2] && prior[9] == old[3] {
                        out[index]["new"] = change["new"].take();
                        continue;
                    }
                }
                edits.insert(id.to_owned(), out.len());
            } else {
                edits.clear();
            }
        }
        out.push(change);
    }
    *changes = out;
}

pub fn validate(change: &Value) -> Result<&'static Table> {
    let spec = TABLES
        .iter()
        .find(|t| change["table"] == t.name)
        .ok_or_else(|| outreach_canon::Error::new("Unknown journal table"))?;
    let old = &change["old"];
    let new = &change["new"];
    check(
        change.get("old").is_some()
            && change.get("new").is_some()
            && !(old.is_null() && new.is_null()),
    )?;
    for (row, columns) in [(old, spec.keys), (new, spec.columns)] {
        if row.is_null() {
            continue;
        }
        let values = row
            .as_array()
            .ok_or_else(|| outreach_canon::Error::new("Invalid journal row"))?;
        check(values.len() == columns.split(',').count())?;
        for (v, c) in values.iter().zip(columns.split(',')) {
            check(match c {
                "rowid" | "seq" | "revision" | "generation" | "baseline" | "version" | "calls"
                | "policy_revision" => v.as_i64().is_some(),
                "updated" | "at" => v.as_f64().is_some(),
                "task_id" => v.is_string() || v.is_null(),
                _ => v.is_string(),
            })?;
        }
    }
    Ok(spec)
}

pub(super) fn refusal(input: &Value) -> Result<Option<String>> {
    let start = &input["start"];
    let end = &input["end"];
    let changes = input["delta"]["rows"]
        .as_array()
        .ok_or_else(|| outreach_canon::Error::new("Missing journal rows"))?;
    let mut expected = start[0].as_u64();
    let intent = &input["intent"];
    let mut current = None;
    for change in changes {
        let table = &change["table"];
        if table == "tasks" && intent.get("task_id").is_some() {
            let id = &intent["task_id"];
            if change["old"][0] == *id || change["new"][0] == *id {
                // A failed capture is not a deletion. The caller has already
                // validated the live task binding before checking coverage.
                current = (change["new"] != "unserializable").then_some(&change["new"]);
            }
        }
        // The task cache invalidator writes one additional TEMP row.
        expected = expected.and_then(|n| n.checked_add(if table == "tasks" { 3 } else { 2 }));
    }
    if let Some(row) = current {
        check(
            row[0] == intent["task_id"]
                && row[6] == intent["revision"]
                && row[2] == intent["request_hash"],
        )?;
    }
    let reason = if changes.iter().any(|r| r["table"] == "task_migrations") {
        "migration task_migrations"
    } else if !start[2].is_number() || start[2] != end[2] {
        "schema-change main"
    } else if !start[1].is_number() || start[1] != end[1] {
        "external-write data_version"
    } else if let Some(r) = changes.iter().find(|r| {
        (r["old"].is_null() && r["new"].is_null()) || !TABLES.iter().any(|t| r["table"] == t.name)
    }) {
        return Ok(Some(format!(
            "untracked-table:{} write",
            r["table"].as_str().unwrap_or("unknown")
        )));
    } else if let Some(r) = changes
        .iter()
        .find(|r| r["old"] == "unserializable" || r["new"] == "unserializable")
    {
        return Ok(Some(format!(
            "unserializable {}",
            r["table"].as_str().unwrap()
        )));
    } else if expected.is_none() || expected != end[0].as_u64() {
        "untracked-write total_changes"
    } else if changes.iter().any(|r| validate(r).is_err()) {
        "untracked-write invalid-row"
    } else {
        return Ok(None);
    };
    Ok(Some(reason.into()))
}
