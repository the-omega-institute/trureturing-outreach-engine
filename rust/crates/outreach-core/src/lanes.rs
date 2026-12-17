use crate::*;
use outreach_model::{TaskKind, TaskState};
use std::collections::{BTreeMap, BTreeSet};
fn note(row: &Value) -> bool {
    row["kind"] == "shortnote" || row["kind"] == "mathesis"
}
fn ids(values: &[&Value]) -> BTreeSet<String> {
    let mut result = BTreeSet::new();
    for v in values {
        for key in ["result_id", "problem_id", "id", "result_ids", "problem_ids"] {
            let value = &v[key];
            if value.is_array() {
                result.extend(
                    array(value)
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                );
            } else if let Some(s) = value.as_str()
                && !s.is_empty()
            {
                result.insert(s.into());
            }
        }
    }
    result
}
pub fn linked(rows: &[Value], env: &Environment) -> Result<BTreeSet<String>> {
    let mut output = BTreeSet::new();
    if !truth(&env.config["sandbox_pool"]["prioritize_correspondence_notes"])
        || !rows.iter().any(note)
    {
        return Ok(output);
    }
    let persons = registry::people(&env.tables)?;
    let contact = |row: &Value| {
        let email = registry::address(&row["request"]["inputs"]["mailbox_observation"]["email"]);
        persons
            .iter()
            .find(|p| array(&p["emails"]).iter().any(|a| s(a) == email))
            .or_else(|| {
                persons
                    .iter()
                    .find(|p| array(&p["records"]).iter().any(|r| r["id"] == row["owner"]))
            })
            .map(|p| s(&p["id"]).to_owned())
            .unwrap_or_else(|| s(&row["owner"]).into())
    };
    let open: BTreeSet<_> = rows
        .iter()
        .filter(|r| {
            r["kind"] == "reply"
                && (s(&r["state"])
                    .parse::<TaskState>()
                    .is_ok_and(TaskState::active)
                    || [
                        "queued",
                        "awaiting-review",
                        "approved",
                        "awaiting-mailbox",
                        "owner-draft",
                        "awaiting-user",
                        "decision-recorded",
                        "bounced",
                    ]
                    .contains(&s(&r["state"])))
        })
        .map(contact)
        .collect();
    let mut problems = BTreeSet::new();
    for p in &persons {
        if open.contains(s(&p["id"])) {
            for r in array(&p["records"]) {
                problems.extend(
                    array(&r["problem_ids"])
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned),
                );
            }
        }
    }
    let by_id: BTreeMap<_, _> = rows.iter().map(|r| (s(&r["id"]), r)).collect();
    for row in rows.iter().filter(|r| note(r)) {
        let mut pending = vec![row];
        let mut seen = BTreeSet::new();
        let mut found = false;
        while let Some(ancestor) = pending.pop() {
            if !seen.insert(s(&ancestor["id"])) {
                continue;
            }
            if ancestor["kind"] == "reply" {
                found = true;
                break;
            }
            let inputs = &ancestor["request"]["inputs"];
            let data = &ancestor["data"];
            let delivery = &data["mathesis_delivery"];
            let metadata =
                &fallback(&[&delivery["collection_envelope"], &delivery["envelope"]])["metadata"];
            let mut found_ids = ids(&[
                inputs,
                &inputs["pipeline"],
                &inputs["result"],
                &data["publication_loop"],
                &metadata["origin"],
                &metadata["review"]["record"],
            ]);
            if let Some(id) = s(&ancestor["owner"]).strip_prefix("result-") {
                found_ids.insert(id.into());
            }
            if !found_ids.is_disjoint(&problems) {
                found = true;
                break;
            }
            if let Some(r) = by_id.get(s(&inputs["reply_origin_task_id"]))
                && r["kind"] == "reply"
            {
                pending.push(r);
            }
            for (key, field) in [
                ("automation_parent", "task_id"),
                ("pipeline", "note_task_id"),
            ] {
                if let Some(r) = by_id.get(s(&inputs[key][field])) {
                    pending.push(r);
                }
            }
            for link in array(&inputs["note_sources"]) {
                if let Some(r) = by_id.get(s(&link["task_id"]))
                    && r["kind"] == "shortnote"
                {
                    pending.push(r);
                }
            }
        }
        if found {
            output.insert(s(&row["id"]).into());
        }
    }
    Ok(output)
}
pub fn validate(config: &Value) -> Result<()> {
    if !config.is_object() {
        return Err(Error::new("Config must be an object"));
    }
    validate_advance(config)?;
    if let Some(v) = config.get("followup_lane")
        && !v.is_boolean()
    {
        return Err(Error::new("followup_lane must be a boolean"));
    }
    let pool = &config["sandbox_pool"];
    if truth(pool) && !pool.is_object() {
        return Err(Error::new("sandbox_pool must be an object"));
    }
    if pool.get("groups").is_some()
        || pool.get("prioritize_correspondence_notes").is_some()
        || pool.get("local_kinds").is_some()
    {
        validate_groups(config)?;
    }
    if let Some(v) = config.get("kind_quota") {
        if v != "equal" {
            return Err(Error::new("kind_quota must be equal"));
        }
        if config["max_active"].as_i64().is_none_or(|n| n < 0) {
            return Err(Error::new("max_active must be a nonnegative integer"));
        }
        let kinds = config["kinds"]
            .as_object()
            .ok_or_else(|| Error::new("Missing kinds object"))?;
        for kind in kinds.keys() {
            kind.parse::<TaskKind>()?;
        }
    }
    Ok(())
}
pub fn validate_advance(config: &Value) -> Result<Option<f64>> {
    let Some(section) = config.get("advance") else {
        return Ok(None);
    };
    if !section.is_object() {
        return Err(Error::new("advance must be an object"));
    }
    let fraction = section
        .get("retire_budget_fraction")
        .map_or(Some(0.5), Value::as_f64)
        .filter(|f| f.is_finite() && *f > 0. && *f <= 1.)
        .ok_or_else(|| Error::new("Invalid advance.retire_budget_fraction"))?;
    Ok(Some(fraction))
}
fn validate_groups(config: &Value) -> Result<()> {
    crate::sandbox_pool::group_config(&config["sandbox_pool"], &config["kinds"])
        .map(|_| ())
        .map_err(|error| Error::new(s(&error.summary["reason"])))
}

pub fn summary(rows: &[Value], env: &Environment) -> Result<Value> {
    let config = &env.config;
    let mut result = Value::Object(Default::default());
    if config.get("kind_quota").is_none() {
        return Ok(result);
    }
    validate_groups(config)?;
    let pool = &config["sandbox_pool"];
    let mut limits = BTreeMap::new();
    let mut groups = BTreeMap::new();
    let mut order = Vec::new();
    for group in array(&pool["groups"]) {
        let name = s(&group["name"]);
        let host = group.get("host").map(s).unwrap_or(name);
        let owner = array(&pool["groups"])
            .iter()
            .find(|g| s(&g["name"]) == host)
            .ok_or_else(|| Error::new("Unknown Sandbox group host"))?;
        let limit = owner["max_sandboxes"]
            .as_i64()
            .ok_or_else(|| Error::new("Invalid sandbox group capacity"))?;
        let fixed = pool["agents_per_sandbox"]
            .as_i64()
            .ok_or_else(|| Error::new("Missing agents_per_sandbox integer"))?;
        let cap = group
            .get("agents_per_sandbox")
            .and_then(Value::as_i64)
            .unwrap_or(fixed)
            .min(fixed);
        let capacity = limit
            .checked_mul(cap)
            .ok_or_else(|| Error::new("Sandbox capacity overflow"))?;
        if name.trim().is_empty() || limits.insert(name, capacity).is_some() {
            return Err(Error::new("Invalid sandbox group name"));
        }
        for kind in array(&group["kinds"]) {
            let kind = s(kind);
            kind.parse::<TaskKind>()?;
            if groups.insert(kind, name).is_some() {
                return Err(Error::new("Task kind belongs to multiple Sandbox groups"));
            }
        }
    }
    let kinds = config["kinds"]
        .as_object()
        .ok_or_else(|| Error::new("Missing kinds"))?;
    let mut lanes: BTreeMap<Option<&str>, BTreeSet<&str>> = BTreeMap::new();
    for (kind, enabled) in kinds {
        if !truth(enabled)
            || array(&pool["local_kinds"])
                .iter()
                .any(|local| local == kind)
        {
            continue;
        }
        kind.parse::<TaskKind>()?;
        if truth(&pool["groups"]) && !groups.contains_key(kind.as_str()) {
            return Err(Error::new("Enabled task kinds missing from Sandbox groups"));
        }
        let group = groups.get(kind.as_str()).copied();
        if !lanes.contains_key(&group) {
            order.push(group);
        }
        let names = lanes.entry(group).or_default();
        names.insert(kind);
        if truth(&config["followup_lane"]) && ["shortnote", "mathesis"].contains(&kind.as_str()) {
            names.insert("followup");
        }
    }
    let priority = truth(&pool["prioritize_correspondence_notes"]);
    if priority
        && lanes
            .values()
            .any(|names| names.contains("shortnote") || names.contains("mathesis"))
    {
        let group = groups.get("reply").copied().ok_or_else(|| {
            Error::new("Correspondence note priority requires a Sandbox group for reply")
        })?;
        if !lanes.contains_key(&Some(group)) {
            order.push(Some(group));
        }
        lanes
            .entry(Some(group))
            .or_default()
            .insert("correspondence");
    }
    let correspondence = linked(rows, env)?;
    let mut active: BTreeMap<(Option<&str>, &str), i64> = BTreeMap::new();
    let mut queued = active.clone();
    for row in rows {
        if crate::sandbox_pool::local_queued(row, config) {
            continue;
        }
        let state: TaskState = s(&row["state"]).parse()?;
        let kind = s(&row["kind"]);
        kind.parse::<TaskKind>()?;
        let is_correspondence = if state == TaskState::Queued {
            correspondence.contains(s(&row["id"]))
        } else {
            row["data"]["pool_lane"] == "correspondence"
        };
        let triage = kind == "research" && row["request"]["inputs"]["kind_tag"] == "triage";
        let lane = if triage {
            "reply"
        } else if is_correspondence {
            "correspondence"
        } else if truth(&config["followup_lane"])
            && note(row)
            && truth(&row["request"]["inputs"]["owner_ids"])
        {
            "followup"
        } else {
            kind
        };
        let group = if state == TaskState::Queued {
            groups
                .get(if triage || correspondence.contains(s(&row["id"])) {
                    "reply"
                } else {
                    kind
                })
                .copied()
        } else {
            row["data"]["pool_group"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| groups.get(if triage { "reply" } else { kind }).copied())
        };
        if state.active() {
            *active.entry((group, lane)).or_default() += 1;
        } else if state == TaskState::Queued {
            *queued.entry((group, lane)).or_default() += 1;
        }
    }
    for group in order {
        let names = &lanes[&group];
        let capacity = match group {
            None => config["max_active"].as_i64().unwrap_or(0),
            Some(g) => limits[g],
        };
        for (index, name) in names.iter().enumerate() {
            let quota = capacity / names.len() as i64
                + i64::from((index as i64) < capacity % names.len() as i64);
            let a = *active.get(&(group, *name)).unwrap_or(&0);
            let q = *queued.get(&(group, *name)).unwrap_or(&0);
            if result.get(*name).is_none() {
                result[*name] = object([
                    ("active", 0.into()),
                    ("queued", 0.into()),
                    ("quota", 0.into()),
                    ("borrowing", 0.into()),
                ]);
            }
            for (key, n) in [
                ("active", a),
                ("queued", q),
                ("quota", quota),
                ("borrowing", (a - quota).max(0)),
            ] {
                let previous = result[*name][key].as_i64().unwrap();
                result[*name][key] = (previous + n).into();
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod advance_config_tests {
    use super::*;

    #[test]
    fn summary_excludes_local_triage_and_linked_notes_but_counts_live_cma_work() {
        let config = outreach_canon::parse(
            r#"{
            "kind_quota":"equal","max_active":6,"followup_lane":true,
            "kinds":{"reply":true,"research":true,"shortnote":true,"mathesis":true},
            "sandbox_pool":{"local_kinds":["research","shortnote"],"max_sandboxes":1,
                "agents_per_sandbox":6,"prioritize_correspondence_notes":true,
                "groups":[{"name":"mail","kinds":["reply","mathesis"],"max_sandboxes":1}]}
        }"#,
        )
        .unwrap();
        let rows = outreach_canon::parse(r#"[
            {"id":"reply","state":"queued","kind":"reply"},
            {"id":"triage","state":"queued","kind":"research","request":{"inputs":{"kind_tag":"triage"}}},
            {"id":"note","state":"queued","kind":"shortnote","request":{"inputs":{"reply_origin_task_id":"reply"}}},
            {"id":"live","state":"running","kind":"shortnote","data":{"pool_lane":"correspondence","pool_group":"mail"}}
        ]"#).unwrap();
        let env = Environment {
            config,
            tables: outreach_canon::parse(
                r#"{"contacts":{"contacts":[]},"refusals":{"refusals":[]}}"#,
            )
            .unwrap(),
            workflow: &|_| unreachable!(),
        };
        let result = summary(array(&rows), &env).unwrap();
        assert!(result.get("research").is_none() && result.get("shortnote").is_none());
        assert_eq!(result["reply"]["queued"], 1);
        assert_eq!(result["correspondence"]["queued"], 0);
        assert_eq!(result["correspondence"]["active"], 1);
    }

    #[test]
    fn rejects_invalid_advance_sections_before_a_tick() {
        for raw in ["true", "false", "null", "[]", "\"enabled\""] {
            let config = outreach_canon::parse_unique(&format!("{{\"advance\":{raw}}}")).unwrap();
            assert_eq!(
                validate(&config).unwrap_err().to_string(),
                "advance must be an object"
            );
        }
        for raw in ["true", "false", "null", "\"0.5\"", "0", "-0.1", "1.01"] {
            let config = outreach_canon::parse_unique(&format!(
                "{{\"advance\":{{\"retire_budget_fraction\":{raw}}}}}"
            ))
            .unwrap();
            assert_eq!(
                validate(&config).unwrap_err().to_string(),
                "Invalid advance.retire_budget_fraction"
            );
        }
        for (raw, expected) in [
            ("{}", None),
            ("{\"advance\":{}}", Some(0.5)),
            ("{\"advance\":{\"retire_budget_fraction\":1}}", Some(1.)),
            (
                "{\"advance\":{\"retire_budget_fraction\":0.01}}",
                Some(0.01),
            ),
        ] {
            let config = outreach_canon::parse_unique(raw).unwrap();
            validate(&config).unwrap();
            assert_eq!(validate_advance(&config).unwrap(), expected);
        }
    }
}
