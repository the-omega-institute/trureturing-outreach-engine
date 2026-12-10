//! Evidence-bearing citation and collaboration registers. All policy is pure:
//! adapters supply tables and UTC time; ordering never grants execution authority.
use crate::{
    array, gates, object, s, string,
    validation::{iso_day, require},
};
use outreach_canon::{Result, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub const SCHEMA: &str = "outreach.engagements.v1";
pub const TABLES: [&str; 2] = ["citations", "collaborations"];
pub const ERROR: &str = "Engagement registers unavailable";
const MISSING: i64 = i64::MAX;
pub type Urgency = (u8, u8, i64, i64);
pub const NEUTRAL: Urgency = (2, 0, MISSING, MISSING);

#[cfg(test)]
mod tests;

fn day(value: &Value) -> Option<i64> {
    let text = value.as_str()?;
    (text.len() == 10 && text.as_bytes()[4] == b'-' && text.as_bytes()[7] == b'-')
        .then(|| iso_day(text))
        .flatten()
}

pub fn today(now: f64) -> i64 {
    ((now / 86400.).floor() as i64).saturating_add(719_163)
}

fn nonempty(value: &Value) -> bool {
    value.as_str().is_some_and(|v| !v.trim().is_empty())
}

fn timestamp(value: &Value) -> bool {
    day(value).is_some()
        || (crate::regex(
            r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$",
        )
        .is_ok_and(|pattern| pattern.is_match(s(value)))
            && gates::instant_micros(value).is_some())
}

/// Missing optional files are represented by absent keys, never malformed/null tables.
pub fn validate(tables: &Value) -> Result<()> {
    let contacts: BTreeSet<_> = array(&tables["contacts"]["contacts"])
        .iter()
        .map(|r| s(&r["id"]))
        .collect();
    for name in TABLES {
        let Some(table) = tables.get(name) else {
            continue;
        };
        require(
            table["schema_version"].as_u64() == Some(1) && table[name].is_array(),
            "Invalid engagement table schema_version or rows",
        )?;
        let mut ids = BTreeSet::new();
        for row in array(&table[name]) {
            require(
                row.is_object()
                    && crate::regex(r"^(cit|collab)-[a-z0-9-]{1,80}$")?.is_match(s(&row["id"])),
                "Invalid engagement row id",
            )?;
            require(ids.insert(s(&row["id"])), "Duplicate engagement row id")?;
            for key in [
                "contact_ids",
                "ball",
                "waiting_since",
                "deadline",
                "deadline_evidence",
                "evidence",
                "next_action",
                "updated_at",
            ] {
                require(
                    row.get(key).is_some(),
                    format!("Missing engagement field: {key}"),
                )?;
            }
            require(
                ["us", "them", "none"].contains(&s(&row["ball"])),
                "Invalid engagement ball",
            )?;
            require(
                row["contact_ids"].is_array(),
                "Invalid engagement contact_ids",
            )?;
            let mut seen = BTreeSet::new();
            for id in array(&row["contact_ids"]) {
                require(
                    nonempty(id) && seen.insert(s(id)),
                    "Invalid or duplicate engagement contact id",
                )?;
                require(
                    tables.get("contacts").is_none() || contacts.contains(s(id)),
                    "Unknown engagement contact id",
                )?;
            }
            for key in ["waiting_since", "deadline"] {
                require(
                    row[key].is_null() || day(&row[key]).is_some(),
                    "Invalid engagement ISO date",
                )?;
            }
            require(
                row["ball"] != "us" || day(&row["waiting_since"]).is_some(),
                "Our engagement needs waiting_since",
            )?;
            require(
                row["deadline_evidence"].is_null() || row["deadline_evidence"].is_string(),
                "Invalid engagement deadline evidence",
            )?;
            require(
                row["deadline"].is_null() || nonempty(&row["deadline_evidence"]),
                "Engagement deadline requires evidence",
            )?;
            require(
                row["evidence"].is_array()
                    && !array(&row["evidence"]).is_empty()
                    && array(&row["evidence"]).iter().all(nonempty),
                "Engagement requires evidence references",
            )?;
            require(
                row["next_action"].is_string() && timestamp(&row["updated_at"]),
                "Invalid engagement next_action or updated_at",
            )?;
            for key in ["thread_id", "conversation_id"] {
                if let Some(value) = row.get(key) {
                    require(nonempty(value), "Invalid engagement thread identity")?;
                }
            }
            let (fields, statuses): (&[&str], &[&str]) = if name == "citations" {
                require(
                    ["request", "published"].contains(&s(&row["kind"])),
                    "Invalid citation kind",
                )?;
                (
                    &["citing_party", "citing_work", "cited_item"],
                    &[
                        "requested",
                        "link-provided",
                        "cited-preprint",
                        "cited-published",
                        "candidate",
                        "rejected",
                    ],
                )
            } else {
                require(
                    row.get("kind").is_none_or(|value| value == "collaboration"),
                    "Invalid collaboration kind",
                )?;
                for key in ["last_inbound_at", "last_outbound_at"] {
                    require(
                        row.get(key).is_some() && (row[key].is_null() || timestamp(&row[key])),
                        "Invalid collaboration correspondence timestamp",
                    )?;
                }
                (
                    &[
                        "title",
                        "our_part",
                        "their_part",
                        "authorship",
                        "shared_location",
                    ],
                    &[
                        "proposed",
                        "active",
                        "drafting",
                        "submitted",
                        "published",
                        "paused",
                        "closed",
                    ],
                )
            };
            for key in fields {
                require(
                    row[*key].is_string(),
                    format!("Missing engagement text field: {key}"),
                )?;
            }
            require(
                statuses.contains(&s(&row["status"])),
                "Invalid engagement status",
            )?;
            require(
                name == "citations" && row["kind"] == "published"
                    || !array(&row["contact_ids"]).is_empty(),
                "Engagement requires a contact",
            )?;
            require(
                if name == "citations" {
                    nonempty(&row["cited_item"]) && nonempty(&row["citing_party"])
                } else {
                    nonempty(&row["title"])
                },
                "Missing engagement subject",
            )?;
        }
    }
    Ok(())
}

/// Kind precedence applies only to tier 1. Deadlines win throughout tier 0.
pub fn urgency(row: &Value, now: f64) -> Urgency {
    let deadline = day(&row["deadline"]).unwrap_or(MISSING);
    let waiting = day(&row["waiting_since"]).unwrap_or(MISSING);
    let tier = if row["ball"] != "us" {
        2
    } else if deadline != MISSING && deadline <= today(now).saturating_add(7) {
        0
    } else {
        1
    };
    let kind = u8::from(tier == 1 && row["kind"] != "request");
    (tier, kind, deadline, waiting)
}

pub fn overdue(row: &Value, table: &str, now: f64) -> bool {
    row["ball"] == "us"
        && (urgency(row, now).0 == 0
            || day(&row["waiting_since"]).is_some_and(|date| {
                (table == "collaborations" || row["kind"] == "request")
                    && today(now).saturating_sub(date) > if table == "citations" { 2 } else { 3 }
            }))
}

/// Match the owning identity, then every scope carried by the register row.
/// Never match only a co-recipient or let a different conversation raise urgency.
fn identities(tables: &Value) -> Result<BTreeMap<String, String>> {
    validate(tables)?;
    // Registry owners are merged person ids. Resolve every historical record id
    // through the same explicit aliases/refusal evidence as registry.people().
    let mut identities = BTreeMap::new();
    if tables.get("contacts").is_some() {
        let mut source = tables.clone();
        if source.get("refusals").is_none() {
            source["refusals"] = object([("refusals", Value::Array(vec![]))]);
        }
        let persons = crate::registry::people(&source)?;
        for person in &persons {
            for record in array(&person["records"]) {
                identities.insert(s(&record["id"]).to_owned(), s(&person["id"]).to_owned());
            }
        }
    }
    Ok(identities)
}

/// Validate and merge identities once per scheduling batch. A register fault
/// removes every hint, rather than stopping a coordinator phase.
pub fn task_keys(tasks: &[Value], tables: &Value, now: f64) -> BTreeMap<String, Urgency> {
    if !present(tables) {
        return BTreeMap::new();
    }
    let Ok(identities) = identities(tables) else {
        return BTreeMap::new();
    };
    tasks
        .iter()
        .map(|task| {
            (
                s(&task["id"]).to_owned(),
                scoped_urgency(task, tables, &identities, now),
            )
        })
        .collect()
}

pub fn task_urgency(task: &Value, tables: &Value, now: f64) -> Urgency {
    task_keys(std::slice::from_ref(task), tables, now)
        .get(s(&task["id"]))
        .copied()
        .unwrap_or(NEUTRAL)
}

fn scoped_urgency(
    task: &Value,
    tables: &Value,
    identities: &BTreeMap<String, String>,
    now: f64,
) -> Urgency {
    if task["kind"] != "reply" {
        return NEUTRAL;
    }
    let person = |id: &Value| {
        identities
            .get(s(id))
            .map(String::as_str)
            .unwrap_or(s(id))
            .to_owned()
    };
    let owner = person(&task["owner"]);
    let inputs = crate::results::effective_inputs(task);
    let thread = [
        &inputs["thread_id"],
        &task["data"]["result"]["packet"]["thread_id"],
    ]
    .into_iter()
    .find(|value| nonempty(value))
    .map(s)
    .unwrap_or_default();
    let conversation = [
        &inputs["conversation_id"],
        &inputs["conversationId"],
        &inputs["thread"]["conversationId"],
        &task["data"]["resolved_thread"]["thread"]["conversationId"],
        &task["data"]["result"]["packet"]["conversationId"],
        &inputs["thread_id"],
        &task["data"]["result"]["packet"]["thread_id"],
    ]
    .into_iter()
    .find(|value| nonempty(value));
    TABLES
        .into_iter()
        .flat_map(|table| array(&tables[table][table]))
        .filter(|row| {
            array(&row["contact_ids"])
                .iter()
                .any(|id| person(id) == owner)
                && row.get("thread_id").is_none_or(|id| s(id) == thread)
                && row
                    .get("conversation_id")
                    .is_none_or(|id| Some(id) == conversation)
        })
        .map(|row| urgency(row, now))
        .min()
        .unwrap_or(NEUTRAL)
}

pub fn key_value(key: Urgency) -> Value {
    Value::Array(vec![key.0.into(), key.1.into(), key.2.into(), key.3.into()])
}

pub fn projected_key(task: &Value) -> Urgency {
    let key = &task["engagement_urgency"];
    match (
        key[0].as_u64(),
        key[1].as_u64(),
        key[2].as_i64(),
        key[3].as_i64(),
    ) {
        (Some(tier @ 0..=2), Some(kind @ 0..=1), Some(deadline), Some(waiting)) => {
            (tier as u8, kind as u8, deadline, waiting)
        }
        _ => NEUTRAL,
    }
}

/// Exchange only queued reply positions. Other lanes, active collection and
/// owner/capacity gates retain their existing positions and authority.
pub fn queued_order(rows: &[Value]) -> Vec<Value> {
    queued_order_deferred(rows, &BTreeMap::new())
}

pub fn queued_order_deferred(rows: &[Value], deferred: &BTreeMap<String, usize>) -> Vec<Value> {
    let eligible = |row: &&Value| row["kind"] == "reply" && row["state"] == "queued";
    let class = |row: &Value| {
        (
            crate::truth(&row["request"]["inputs"]["automation_parent"]),
            crate::truth(&row["request"]["inputs"]["owner_ids"]),
        )
    };
    let mut groups: BTreeMap<_, VecDeque<Value>> = BTreeMap::new();
    for row in rows.iter().filter(eligible) {
        groups.entry(class(row)).or_default().push_back(row.clone());
    }
    for replies in groups.values_mut() {
        replies.make_contiguous().sort_by_key(|row| {
            (
                deferred
                    .get(s(&row["id"]))
                    .copied()
                    .unwrap_or(deferred.len()),
                projected_key(row),
            )
        });
    }
    rows.iter()
        .map(|row| {
            if eligible(&row) {
                groups
                    .get_mut(&class(row))
                    .expect("reply priority class")
                    .pop_front()
                    .expect("reply position")
            } else {
                row.clone()
            }
        })
        .collect()
}

pub fn present(tables: &Value) -> bool {
    TABLES.iter().any(|name| tables.get(name).is_some())
}

pub fn public_id(id: &Value) -> String {
    format!("row-{}", &outreach_canon::sha256(s(id).as_bytes())[..12])
}

/// Public-safe health: hashed row ids, table identifiers and counts only.
pub fn health(tables: &Value, now: f64) -> Value {
    if validate(tables).is_err() {
        return object([
            ("counts", object(TABLES.map(|name| (name, 0.into())))),
            ("items", Value::Array(vec![])),
            ("error", string(ERROR)),
            ("error_count", 1.into()),
        ]);
    }
    let mut items = Vec::new();
    for table in TABLES {
        let mut rows: Vec<_> = array(&tables[table][table])
            .iter()
            .filter(|row| overdue(row, table, now))
            .collect();
        rows.sort_by_key(|row| (urgency(row, now), s(&row["id"])));
        items.extend(rows.into_iter().map(|row| {
            object([
                ("table", string(table)),
                ("id", string(public_id(&row["id"]))),
            ])
        }));
    }
    object([
        (
            "counts",
            object(TABLES.map(|name| {
                (
                    name,
                    items.iter().filter(|r| r["table"] == name).count().into(),
                )
            })),
        ),
        ("items", Value::Array(items)),
    ])
}

fn cell(value: &Value) -> String {
    let text = if value.is_null() {
        String::new()
    } else if let Some(v) = value.as_str() {
        v.to_owned()
    } else {
        array(value).iter().map(cell).collect::<Vec<_>>().join("; ")
    };
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('|', "&#124;")
        .replace(['\n', '\r'], "<br>")
}

pub fn views(tables: &Value) -> Value {
    let mut outputs = object([]);
    for table in TABLES {
        // Checked views describe the register snapshot, never the wall clock.
        let snapshot_micros = array(&tables[table][table])
            .iter()
            .filter_map(|row| {
                gates::instant_micros(&row["updated_at"])
                    .or_else(|| day(&row["updated_at"]).map(|d| (d - 719_163) * 86_400_000_000))
            })
            .max()
            .unwrap_or(0);
        let now = snapshot_micros.div_euclid(86_400_000_000) as f64 * 86400.;
        let (title, headings, fields): (&str, &str, &[&str]) = if table == "citations" {
            (
                "4 · 引用与可引用地址",
                "编号 | 类别 | 引用方 | 引用作品 | 我方成果",
                &["id", "kind", "citing_party", "citing_work", "cited_item"],
            )
        } else {
            (
                "5 · 合作项目",
                "编号 | 题目 | 我方工作 | 对方工作 | 署名约定 | 共享位置 | 最近来信 | 最近发信",
                &[
                    "id",
                    "title",
                    "our_part",
                    "their_part",
                    "authorship",
                    "shared_location",
                    "last_inbound_at",
                    "last_outbound_at",
                ],
            )
        };
        let mut lines = vec![
            format!("# {title}"),
            String::new(),
            "提醒与排序截至本表最近更新的 UTC 日期；当前逾期状态见健康输出。署名决定仍由所有者作出。登记不授予发送或发表权限。".into(),
            String::new(),
            format!(
                "| {headings} | 联系人编号 | 状态 | 下一步归属 | 我方等待起日 | 对方截止日 | 截止依据 | 证据 | 下一步 | 更新时间 | 提醒 |"
            ),
            format!("| {} |", vec!["---"; fields.len() + 10].join(" | ")),
        ];
        let mut rows: Vec<_> = array(&tables[table][table]).iter().collect();
        rows.sort_by_key(|row| (!overdue(row, table, now), urgency(row, now), s(&row["id"])));
        for row in rows {
            let mut values: Vec<_> = fields.iter().map(|key| cell(&row[*key])).collect();
            values.extend(
                [
                    "contact_ids",
                    "status",
                    "ball",
                    "waiting_since",
                    "deadline",
                    "deadline_evidence",
                    "evidence",
                    "next_action",
                    "updated_at",
                ]
                .into_iter()
                .map(|key| cell(&row[key])),
            );
            values.push(
                if overdue(row, table, now) {
                    "逾期／临近截止"
                } else {
                    ""
                }
                .into(),
            );
            lines.push(format!("| {} |", values.join(" | ")));
        }
        outputs[format!("tables/{}.md", table.to_uppercase())] = string(lines.join("\n") + "\n");
    }
    outputs
}

/// Full-row upserts are replayable; evidence is mandatory and old provenance
/// cannot be erased. Both tables validate before any adapter writes either one.
pub fn patch(tables: &Value, changes: &Value) -> Result<Value> {
    require(
        changes.is_object()
            && changes
                .as_object()
                .is_some_and(|o| o.keys().all(|k| TABLES.contains(&k.as_str()))),
        "Invalid engagement patch tables",
    )?;
    validate(tables)?;
    let mut result = tables.clone();
    for table in TABLES {
        let Some(rows) = changes.get(table) else {
            continue;
        };
        require(rows.is_array(), "Engagement patch rows must be a list")?;
        if result.get(table).is_none() {
            result[table] = object([("schema_version", 1.into()), (table, Value::Array(vec![]))]);
        }
        let mut seen = BTreeSet::new();
        for row in array(rows) {
            require(
                nonempty(&row["id"]) && seen.insert(s(&row["id"])),
                "Duplicate engagement patch id",
            )?;
            let current = result[table][table]
                .as_array_mut()
                .expect("validated table rows");
            if let Some(old) = current.iter_mut().find(|old| old["id"] == row["id"]) {
                require(
                    array(&old["evidence"])
                        .iter()
                        .all(|e| array(&row["evidence"]).contains(e)),
                    "Engagement patch cannot erase evidence",
                )?;
                let instant = |value: &Value| {
                    gates::instant_micros(value)
                        .or_else(|| day(value).map(|d| (d - 719_163) * 86_400_000_000))
                };
                require(
                    instant(&row["updated_at"]) >= instant(&old["updated_at"]),
                    "Stale engagement patch",
                )?;
                *old = row.clone();
            } else {
                current.push(row.clone());
            }
        }
    }
    validate(&result)?;
    Ok(result)
}

pub fn sourced_patch(tables: &Value, changes: &Value, source_refs: &Value) -> Result<Value> {
    let references: Vec<_> = array(source_refs).iter().filter(|v| nonempty(v)).collect();
    require(
        !references.is_empty(),
        "Engagement registry patch requires incoming evidence",
    )?;
    let result = patch(tables, changes)?;
    for table in TABLES {
        for row in array(&changes[table]) {
            require(
                array(&row["evidence"])
                    .iter()
                    .any(|reference| references.contains(&reference)),
                "Engagement evidence must identify the incoming message",
            )?;
        }
    }
    Ok(result)
}

pub fn request(input: &Value) -> Result<Value> {
    require(
        input["schema"] == SCHEMA,
        "Invalid engagement request schema",
    )?;
    let now = input["now"].as_f64().filter(|n| n.is_finite());
    require(
        now.is_some(),
        "Engagement request requires explicit UTC time",
    )?;
    let now = now.unwrap_or_default();
    let tables = &input["tables"];
    require(tables.is_object(), "Invalid engagement tables")?;
    validate(tables)?;
    let value = match s(&input["operation"]) {
        "validate" => object(TABLES.map(|name| (name, array(&tables[name][name]).len().into()))),
        "urgency" => key_value(urgency(&input["row"], now)),
        "keys" => Value::Object(
            task_keys(array(&input["tasks"]), tables, now)
                .into_iter()
                .map(|(id, key)| (id, key_value(key)))
                .collect(),
        ),
        "queued-order" => Value::Array(
            queued_order_deferred(
                array(&input["tasks"]),
                &input["deferred"]
                    .as_object()
                    .map(|values| {
                        values
                            .iter()
                            .filter_map(|(id, value)| {
                                value.as_u64().map(|n| (id.clone(), n as usize))
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
            )
            .into_iter()
            .map(|row| row["id"].clone())
            .collect(),
        ),
        "health" => health(tables, now),
        "views" => views(tables),
        "patch" => {
            if let Some(source_refs) = input.get("source_refs") {
                sourced_patch(tables, &input["patch"], source_refs)?
            } else {
                patch(tables, &input["patch"])?
            }
        }
        _ => return Err(outreach_canon::Error::new("Unknown engagement operation")),
    };
    Ok(object([("schema", string(SCHEMA)), ("value", value)]))
}
