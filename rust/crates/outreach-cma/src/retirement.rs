//! managed/cma.py:202–599, with request-then-observe retirement. No sleep or
//! in-place polling. Accepted/uncertain effects retain the original handles.
use crate::{
    Cma, Error, ProblemKind, Result,
    client::{encode, id},
    transport::{Credentials, TimePort, Transport},
};
use outreach_canon::Value;
use outreach_core::{
    array,
    cma::RetireIntent,
    object, s,
    sandbox_lifecycle::cleanup::{self, WAIT_SECONDS},
    truth,
};
use std::collections::{BTreeMap, BTreeSet};
pub(crate) struct Sweep<'a> {
    pub agent: Option<&'a str>,
    pub sandbox: &'a str,
    pub key: &'a str,
    pub previous: &'a Value,
    pub dead_ok: bool,
    pub finished: &'a BTreeSet<String>,
    pub task_ids: &'a BTreeSet<String>,
    pub max_deletions: Option<i64>,
    pub sweep_owned: bool,
    pub now: &'a Value,
}
fn remove(v: &mut Value, key: &str) {
    if let Some(v) = v.as_object_mut() {
        v.shift_remove(key);
    }
}
fn clear_write_state(result: &mut Value, action: &str) {
    for suffix in ["outcome", "key", "transport_error"] {
        remove(result, &format!("{action}_{suffix}"));
    }
}
fn deterministic_refusal(e: &Error) -> bool {
    e.status
        .is_some_and(|c| (400..500).contains(&c) && ![408, 425, 429].contains(&c))
}
fn sandbox_gone(result: &mut Value, sandbox: &str) {
    clear_write_state(result, "sandbox_delete");
    remove(result, "sandbox_transport_error");
    result["sandbox_id"] = sandbox.into();
    result["sandbox_retired"] = true.into();
    result["sandbox_status"] = "gone".into();
    result["sandbox_gone"] = true.into();
    result["sandbox_delete_outcome"] = "gone".into();
    result["sandbox_delete_requested"] = true.into();
    remove(result, "operator_check");
}
fn operator(agent: &str, reason: &str, sandbox: Option<&str>) -> Value {
    let mut v = object([
        ("kind", "cma-agent-cleanup".into()),
        ("agents", Value::Array(vec![agent.into()])),
        ("reason", reason.into()),
    ]);
    if let Some(s) = sandbox {
        v["sandbox_id"] = s.into();
    }
    v
}
fn observation(
    mut result: Value,
    now: &Value,
    sandbox: Option<&str>,
    error: Option<&Error>,
) -> Value {
    if let Some(e) = error {
        result["observation_error"] = e.observation("get");
        if e.status
            .is_some_and(|c| (400..500).contains(&c) && ![408, 425, 429].contains(&c))
        {
            result["operator_check"] = operator(
                s(&result["agent_id"]),
                "Agent cleanup observation was refused; verify CMA routing/resource state",
                sandbox,
            );
        }
    }
    if truth(&result["deleted"]) {
        remove(&mut result, "operator_check");
    } else if now.as_f64().unwrap_or(0.) - result["cleanup_started_at"].as_f64().unwrap_or(0.)
        >= WAIT_SECONDS
    {
        result["operator_check"] = operator(
            s(&result["agent_id"]),
            "Agent cleanup is still pending after 24 hours of observation",
            sandbox,
        );
    }
    result
}
fn set_status(result: &mut Value, status: &Value) {
    result["status"] = status.clone();
    result["stopped"] = ["stopped", "stopping", "deleting", "deleted"]
        .contains(&s(status))
        .into();
    result["deleted"] = (status == "deleted").into();
}
fn mark_gone(result: &mut Value) {
    clear_write_state(result, "stop");
    clear_write_state(result, "delete");
    result["stopped"] = true.into();
    result["deleted"] = true.into();
    result["status"] = "gone".into();
    result["gone"] = true.into();
    remove(result, "operator_check");
}
fn valid_now(now: &Value) -> Result<()> {
    if !now.as_f64().is_some_and(f64::is_finite) {
        return Err(Error::invalid("CMA cleanup requires explicit time"));
    }
    Ok(())
}
impl<T: Transport, C: Credentials, P: TimePort> Cma<T, C, P> {
    pub(crate) fn retire_agent(
        &self,
        agent_id: &str,
        key: &str,
        listed: Option<&Value>,
        sandbox_context: Option<(&str, Option<&Value>)>,
        previous: &Value,
        now: &Value,
    ) -> Result<Value> {
        valid_now(now)?;
        id(agent_id)?;
        let sandbox = sandbox_context.map(|(id, _)| id);
        let was_gone = truth(&previous["deleted"]) && truth(&previous["gone"]);
        let mut result = object([
            ("agent_id", agent_id.into()),
            ("stopped", false.into()),
            ("deleted", false.into()),
            ("errors", Value::Array(vec![])),
            (
                "cleanup_started_at",
                previous.get("cleanup_started_at").unwrap_or(now).clone(),
            ),
        ]);
        for field in [
            "delete_outcome",
            "delete_requested_at",
            "operator_check",
            "stop_outcome",
            "stop_key",
            "delete_key",
            "stop_transport_error",
            "delete_transport_error",
        ] {
            if let Some(v) = previous.get(field) {
                result[field] = v.clone();
            }
        }
        let observing =
            previous["delete_outcome"] == "accepted" || truth(&previous["operator_check"]);
        let fresh = observing
            || was_gone
            || truth(&previous["not_ready_pending"])
            || previous.get("stop_outcome").is_some()
            || previous["delete_outcome"] == "uncertain"
            || listed.is_none()
            || listed.is_some_and(|v| ["ready", "stopped"].contains(&s(&v["status"])));
        let agent = if fresh {
            match self.get(&format!("/api/v1/agents/{agent_id}")) {
                Ok(v) => v,
                Err(e) if self.health.is_some() && e.kind == ProblemKind::Deadline => {
                    return Err(e);
                }
                Err(e) if e.kind == ProblemKind::Gone => {
                    mark_gone(&mut result);
                    return Ok(result);
                }
                Err(e)
                    if observing
                        || previous.get("stop_outcome").is_some()
                        || previous["delete_outcome"] == "uncertain" =>
                {
                    result["status"] = previous["status"].clone();
                    return Ok(observation(result, now, sandbox, Some(&e)));
                }
                Err(e) => return Err(e),
            }
        } else {
            listed.cloned().unwrap_or(Value::Null)
        };
        let sandbox = sandbox.or_else(|| agent["sandbox"]["id"].as_str());
        let status = &agent["status"];
        set_status(&mut result, status);
        if truth(&result["deleted"]) || observing || status == "deleting" {
            return Ok(observation(result, now, sandbox, None));
        }
        if truth(&previous["not_ready_pending"]) && status != "ready" {
            let view = if let Some((_, Some(view))) = sandbox_context {
                view.clone()
            } else if let Some(sid) =
                sandbox.or_else(|| previous["observation_sandbox_id"].as_str())
            {
                id(sid)?;
                match self.get(&format!("/api/v1/sandboxes/{sid}")) {
                    Ok(v) => v,
                    Err(e) if e.kind == ProblemKind::Gone || e.status == Some(404) => {
                        return Ok(cleanup::wait_error(
                            result,
                            previous,
                            sid,
                            e.kind == ProblemKind::Gone,
                            now.as_f64().unwrap_or_default(),
                        )?);
                    }
                    Err(e) => return Err(e),
                }
            } else {
                Value::Null
            };
            if cleanup::wait(&agent, &view) {
                result["errors"] = previous["errors"].clone();
                return Ok(observation(result, now, sandbox, None));
            }
        }
        let terminal = cleanup::terminal(status);
        // A prior successful stop owns subsequent observation. Stale ready/
        // working GETs cannot trigger a replacement stop or an unsafe DELETE.
        if previous["stop_outcome"] == "accepted" && status != "stopped" && !terminal {
            return Ok(observation(result, now, sandbox, None));
        }
        if status != "stopped"
            && status != "stopping"
            && previous["stop_outcome"] != "accepted"
            && previous["delete_outcome"] != "uncertain"
        {
            match self.write(
                &format!("/api/v1/agents/{agent_id}/stop"),
                "POST",
                Some(&object([])),
                previous["stop_key"]
                    .as_str()
                    .unwrap_or(&format!("{key}-stop")),
            ) {
                Ok(v) => {
                    result["stop_outcome"] = "accepted".into();
                    remove(&mut result, "stop_transport_error");
                    if !s(&v["status"]).is_empty() {
                        set_status(&mut result, &v["status"]);
                    }
                    result["deleted"] = false.into();
                    if result["status"] == "deleted" {
                        result["status"] = "stopping".into();
                    }
                    // Always return to the coordinator after an accepted stop.
                    // Its next saved call GETs the original Agent to confirm it.
                    return Ok(observation(result, now, sandbox, None));
                }
                Err(e) if e.kind == ProblemKind::Gone => {
                    clear_write_state(&mut result, "stop");
                    result["operator_check"] = operator(
                        agent_id,
                        "Sandbox disappeared while stopping the Agent",
                        sandbox,
                    );
                    return Ok(result);
                }
                Err(e) if deterministic_refusal(&e) => {
                    clear_write_state(&mut result, "stop");
                    let benign = terminal && cleanup::not_ready(&e.observation("stop"));
                    if !benign {
                        result["errors"]
                            .as_array_mut()
                            .expect("errors")
                            .push(e.observation("stop"));
                    }
                    if !terminal {
                        return Ok(observation(result, now, sandbox, None));
                    }
                }
                Err(e) if self.health.is_some() && e.kind == ProblemKind::Deadline => {
                    return Err(e);
                }
                Err(e) if e.uncertain_write() => {
                    result["stop_outcome"] = "uncertain".into();
                    result["stop_key"] = previous
                        .get("stop_key")
                        .cloned()
                        .unwrap_or_else(|| format!("{key}-stop").into());
                    result["stop_transport_error"] = e.observation("stop");
                    return Ok(observation(result, now, sandbox, None));
                }
                Err(e) => return Err(e),
            }
        }
        if status == "stopping"
            || (previous["delete_outcome"] == "uncertain" && status != "stopped" && !terminal)
        {
            return Ok(observation(result, now, sandbox, None));
        }
        match self.write(
            &format!("/api/v1/agents/{agent_id}"),
            "DELETE",
            None,
            previous["delete_key"]
                .as_str()
                .unwrap_or(&format!("{key}-delete")),
        ) {
            Ok(_) => {
                result["delete_outcome"] = "accepted".into();
                remove(&mut result, "delete_transport_error");
                result["delete_requested_at"] = now.clone();
                result["errors"] = Value::Array(vec![]);
                // DELETE receipts acknowledge admission, not observed deletion.
                // A subsequent call must GET the original handle, even if the
                // receipt claimed deleted or the Agent vanished from inventory.
            }
            Err(e) if e.kind == ProblemKind::Gone => {
                mark_gone(&mut result);
                result["delete_outcome"] = "gone".into();
            }
            Err(e) if deterministic_refusal(&e) => {
                clear_write_state(&mut result, "delete");
                result["errors"]
                    .as_array_mut()
                    .expect("errors")
                    .push(e.observation("delete"));
            }
            Err(e) if self.health.is_some() && e.kind == ProblemKind::Deadline => return Err(e),
            Err(e) if e.uncertain_write() => {
                result["delete_outcome"] = "uncertain".into();
                result["delete_key"] = previous
                    .get("delete_key")
                    .cloned()
                    .unwrap_or_else(|| format!("{key}-delete").into());
                result["delete_transport_error"] = e.observation("delete");
            }
            Err(e) => return Err(e),
        }
        Ok(observation(result, now, sandbox, None))
    }
    pub(crate) fn retire_task(&self, i: &RetireIntent) -> Result<Value> {
        let mut result = match self.retire_agent(
            &i.agent,
            &i.key,
            None,
            i.owned_sandbox.as_deref().map(|id| (id, None)),
            &i.previous,
            &i.now,
        ) {
            Ok(v) => v,
            Err(e) if e.status == Some(404) && i.owned_sandbox.is_some() => object([
                ("agent_id", i.agent.as_str().into()),
                ("stopped", false.into()),
                ("deleted", false.into()),
                ("status", "routing-404".into()),
                ("errors", Value::Array(vec![])),
                (
                    "operator_check",
                    operator(
                        &i.agent,
                        "Agent GET returned an unclassified 404; verify CMA routing/resource shape",
                        i.owned_sandbox.as_deref(),
                    ),
                ),
            ]),
            Err(e) => return Err(e),
        };
        if let Some(sandbox) = &i.owned_sandbox
            && !truth(&result["sandbox_gone"])
            && ((truth(&result["deleted"]) && !truth(&result["operator_check"]))
                || result["status"] == "routing-404")
        {
            let mut prior = i.previous.clone();
            if !prior.is_object() {
                prior = object([]);
            }
            for (k, v) in result.as_object().expect("result") {
                prior[k] = v.clone();
            }
            for k in ["operator_check", "cleanup_error"] {
                if result.get(k).is_none() {
                    remove(&mut prior, k);
                }
            }
            result = self.cleanup_sandbox(Sweep {
                agent: Some(&i.agent),
                sandbox,
                key: &i.key,
                previous: &prior,
                dead_ok: false,
                finished: &BTreeSet::new(),
                task_ids: &i.task_ids,
                max_deletions: None,
                sweep_owned: i.sweep_owned,
                now: &i.now,
            })?;
        }
        remove(&mut result, "_agent_deletions");
        Ok(result)
    }
    pub(crate) fn cleanup_sandbox(&self, i: Sweep<'_>) -> Result<Value> {
        valid_now(i.now)?;
        id(i.sandbox)?;
        let mut result = if i.previous.is_object() {
            i.previous.clone()
        } else {
            object([])
        };
        // Older pool rows could mark a DELETE requested on a retiring GET
        // followed by an inventory error. A recorded refusal takes precedence.
        let requested =
            truth(&result["sandbox_delete_requested"]) && !truth(&result["sandbox_delete_error"]);
        if requested && result.get("sandbox_delete_started_at").is_none() {
            result["sandbox_delete_started_at"] =
                result.get("cleanup_started_at").unwrap_or(i.now).clone();
        }
        let sandbox = match self.get(&format!("/api/v1/sandboxes/{}", i.sandbox)) {
            Ok(v) => v,
            Err(e) if e.kind == ProblemKind::Gone => {
                if requested {
                    sandbox_gone(&mut result, i.sandbox);
                    return Ok(result);
                }
                result["sandbox_id"] = i.sandbox.into();
                result["sandbox_retired"] = true.into();
                result["operator_check"] = cleanup::sandbox_check(i.sandbox, true);
                return Ok(result);
            }
            Err(e) => return Err(e),
        };
        let retired = sandbox["status"] == "retired";
        if result["require_retire_action"] == true
            && !retired
            && !outreach_core::sandbox_lifecycle::retire_allowed(&sandbox)
        {
            result["sandbox_id"] = i.sandbox.into();
            result["sandbox_retired"] = false.into();
            result["reason"] = "CMA lifecycle does not advertise retire".into();
            return Ok(result);
        }
        if retired
            && !array(&result["agent_cleanup"])
                .iter()
                .any(|a| !truth(&a["deleted"]))
        {
            result["sandbox_id"] = i.sandbox.into();
            result["sandbox_retired"] = true.into();
            return Ok(result);
        }
        let query = format!("sandbox={}&limit=100", encode(i.sandbox));
        let mut agents = if retired {
            object([("items", Value::Array(vec![]))])
        } else {
            self.get(&format!("/api/v1/agents?{query}"))?
        };
        let mut items = inventory(&agents)?.to_vec();
        for _ in 0..if i.dead_ok { 20 } else { 0 } {
            if !truth(&agents["next"]) {
                break;
            }
            agents = self.get(&format!(
                "/api/v1/agents?{query}&cursor={}",
                encode(s(&agents["next"]))
            ))?;
            items.extend_from_slice(inventory(&agents)?);
        }
        let mut owned_ids = i.finished.clone();
        if let Some(agent) = i.agent {
            owned_ids.insert(agent.into());
        }
        let ours = |a: &Value| {
            owned_ids.contains(s(&a["id"]))
                || (i.sweep_owned
                    && i.task_ids
                        .iter()
                        .any(|t| a["name"] == format!("outreach-{t}")))
        };
        let previous_checks = result["operator_check"].clone();
        let checked = array(&previous_checks["agents"])
            .iter()
            .map(|v| s(v).to_owned())
            .collect::<BTreeSet<_>>();
        let preserve = result["status"] == "routing-404";
        let mut owned = items
            .iter()
            .filter(|a| ours(a))
            .cloned()
            .collect::<Vec<_>>();
        // Preserve Python's first-seen outcome order, while indexing by ID.
        let mut outcomes = array(&result["agent_cleanup"]).to_vec();
        let mut indices = BTreeMap::new();
        for (n, a) in outcomes.iter().enumerate() {
            indices.insert(s(&a["agent_id"]).to_owned(), n);
        }
        let listed = owned
            .iter()
            .map(|a| s(&a["id"]).to_owned())
            .collect::<BTreeSet<_>>();
        for prior in &outcomes {
            let aid = s(&prior["agent_id"]);
            if !aid.is_empty()
                && !listed.contains(aid)
                && !truth(&prior["deleted"])
                && (prior["delete_outcome"] == "accepted"
                    || prior["delete_outcome"] == "uncertain"
                    || prior.get("stop_outcome").is_some()
                    || truth(&prior["not_ready_pending"])
                    || truth(&prior["operator_check"])
                    || checked.contains(aid))
            {
                owned.push(object([
                    ("id", aid.into()),
                    ("status", prior["status"].clone()),
                ]));
            }
        }
        let mut pending = Vec::new();
        let mut checks = BTreeSet::new();
        let mut processed = 0i64;
        let mut processed_ids = BTreeSet::new();
        remove(&mut result, "operator_check");
        if preserve {
            result["operator_check"] = previous_checks.clone();
        }
        for item in &owned {
            let aid = s(&item["id"]);
            if aid.is_empty() {
                continue;
            }
            let mut prior = indices
                .get(aid)
                .map(|n| outcomes[*n].clone())
                .unwrap_or_else(|| object([]));
            if item["status"] == "deleted" {
                if let Some(n) = indices.get(aid) {
                    prior["deleted"] = true.into();
                    prior["status"] = "deleted".into();
                    remove(&mut prior, "operator_check");
                    outcomes[*n] = prior;
                }
                continue;
            }
            if item["id"] == result["agent_id"] && truth(&result["deleted"]) {
                continue;
            }
            if checked.contains(aid) && !truth(&prior["operator_check"]) {
                prior["operator_check"] = operator(
                    aid,
                    "Agent cleanup requires an operator check; observing the original handle",
                    Some(i.sandbox),
                );
            }
            if i.max_deletions.is_some_and(|max| processed >= max)
                || i.now.as_f64().unwrap_or_default()
                    < prior["next_at"].as_f64().unwrap_or_default()
            {
                if truth(&prior["operator_check"]) {
                    checks.insert(aid.to_owned());
                } else {
                    pending.push(aid.to_owned());
                }
                continue;
            }
            processed += 1;
            processed_ids.insert(aid.to_owned());
            let key = format!("{}-agent-{aid}{}", i.key, cleanup::retry_suffix(&prior));
            let outcome = match self.retire_agent(
                aid,
                &key,
                Some(item),
                Some((i.sandbox, Some(&sandbox))),
                &prior,
                i.now,
            ) {
                Ok(v) => v,
                Err(e) if self.health.is_some() && e.kind == ProblemKind::Deadline => {
                    return Err(e);
                }
                Err(e) => {
                    let mut v = prior.clone();
                    v["agent_id"] = aid.into();
                    v["stopped"] = false.into();
                    v["deleted"] = false.into();
                    v["status"] = item["status"].clone();
                    v["errors"] = Value::Array(vec![e.observation("retire")]);
                    v
                }
            };
            let outcome = cleanup::outcome(
                &prior,
                outcome,
                &item["id"],
                false,
                Some(i.sandbox),
                i.now.as_f64().unwrap_or_default(),
            )?;
            if truth(&outcome["operator_check"]) {
                checks.insert(aid.to_owned());
            } else if !truth(&outcome["deleted"]) {
                pending.push(aid.to_owned());
            }
            if let Some(n) = indices.get(aid) {
                outcomes[*n] = outcome;
            } else {
                indices.insert(aid.into(), outcomes.len());
                outcomes.push(outcome);
            }
        }
        for a in &owned {
            let aid = s(&a["id"]);
            if !aid.is_empty()
                && a["status"] != "deleted"
                && !processed_ids.contains(aid)
                && !checks.contains(aid)
                && !pending.iter().any(|s| s == aid)
            {
                pending.push(aid.into());
            }
        }
        if !outcomes.is_empty() {
            result["agent_cleanup"] = Value::Array(outcomes.clone());
        }
        result["sandbox_id"] = i.sandbox.into();
        result["sandbox_retired"] = false.into();
        result["_agent_deletions"] = processed.into();
        if !checks.is_empty() || preserve {
            result["operator_check"] = if preserve {
                previous_checks
            } else {
                object([
                    ("kind", "cma-agent-cleanup".into()),
                    ("sandbox_id", i.sandbox.into()),
                    (
                        "agents",
                        Value::Array(checks.iter().map(|s| s.as_str().into()).collect()),
                    ),
                    (
                        "reason",
                        "Engine-owned Agent cleanup requires an operator check; see agent outcomes"
                            .into(),
                    ),
                ])
            };
            result["agent_cleanup"] = Value::Array(outcomes);
            if !pending.is_empty() {
                result["owned_agents_pending"] =
                    Value::Array(pending.into_iter().map(Value::from).collect());
            }
            return Ok(result);
        }
        if !pending.is_empty() || truth(&agents["next"]) {
            result["agent_cleanup"] = Value::Array(outcomes);
            result["owned_agents_pending"] =
                Value::Array(pending.into_iter().map(Value::from).collect());
            result["reason"] = "Engine Agent cleanup pending".into();
            if truth(&agents["next"]) {
                result["agent_inventory_pending"] = true.into();
            }
            return Ok(result);
        }
        remove(&mut result, "owned_agents_pending");
        remove(&mut result, "agent_inventory_pending");
        if retired {
            result["sandbox_retired"] = true.into();
            return Ok(result);
        }
        let has_foreign = items.iter().any(|a| !ours(a) && a["status"] != "deleted");
        let foreign = items
            .iter()
            .filter(|a| !ours(a) && a["status"] != "deleted")
            .filter_map(|a| a["id"].as_str())
            .collect::<Vec<_>>();
        if has_foreign {
            result["reason"] = "Other Agent work found; retained Sandbox".into();
            result["foreign_agents"] = Value::Array(foreign.iter().map(|s| (*s).into()).collect());
            if result.get("foreign_agents_since").is_none() {
                result["foreign_agents_since"] = i.now.clone();
            }
            if i.sweep_owned
                || i.now.as_f64().unwrap_or(0.)
                    - result["foreign_agents_since"].as_f64().unwrap_or(0.)
                    >= WAIT_SECONDS
            {
                result["operator_check"] = object([
                    ("kind", "cma-sandbox-cleanup".into()),
                    ("sandbox_id", i.sandbox.into()),
                    ("agents", result["foreign_agents"].clone()),
                    (
                        "reason",
                        "Foreign Agents remain; operator must reconcile them before Sandbox DELETE"
                            .into(),
                    ),
                ]);
            }
            return Ok(result);
        }
        let workspaces = self.workspaces(i.sandbox)?;
        if truth(&workspaces["next"]) || inventory(&workspaces)?.len() > 1 {
            result["reason"] = "Additional workspaces found; retained Sandbox".into();
            return Ok(result);
        }
        for k in ["reason", "foreign_agents", "foreign_agents_since"] {
            remove(&mut result, k);
        }
        // A retiring GET after a lost response starts the observation clock
        // without claiming acceptance. A recorded refusal still needs its
        // next numbered attempt, even when the GET says retiring.
        let observing = sandbox["status"] == "retiring"
            && (self.health.is_some() || requested)
            && !truth(&result["sandbox_delete_error"]);
        if observing && result.get("sandbox_delete_started_at").is_none() {
            result["sandbox_delete_started_at"] = i.now.clone();
        }
        if (observing || requested)
            && let Some(check) = cleanup::sandbox_wait_check(
                i.sandbox,
                &result["sandbox_delete_started_at"],
                i.now.as_f64().unwrap_or_default(),
            )
        {
            result["operator_check"] = check;
            return Ok(result);
        }
        if observing {
            return Ok(result);
        }
        let attempts = result["sandbox_delete_attempts"].as_i64().unwrap_or(0);
        let retry_key = format!(
            "{}-sandbox-delete{}",
            i.key,
            if attempts > 0 {
                format!("-retry-{attempts}")
            } else {
                String::new()
            }
        );
        let key = result["sandbox_delete_key"]
            .as_str()
            .unwrap_or(&retry_key)
            .to_owned();
        match self.write(
            &format!("/api/v1/sandboxes/{}", i.sandbox),
            "DELETE",
            None,
            &key,
        ) {
            Ok(_) => {
                result["sandbox_delete_outcome"] = "accepted".into();
                result["sandbox_delete_requested"] = true.into();
                result["sandbox_delete_key"] = key.into();
                if result.get("sandbox_delete_started_at").is_none() {
                    result["sandbox_delete_started_at"] = i.now.clone();
                }
                remove(&mut result, "sandbox_transport_error");
                remove(&mut result, "sandbox_delete_error");
            }
            Err(e) if e.kind == ProblemKind::Gone => {
                sandbox_gone(&mut result, i.sandbox);
            }
            Err(e) if self.health.is_some() && e.kind == ProblemKind::Deadline => return Err(e),
            Err(e) if e.uncertain_write() => {
                remove(&mut result, "sandbox_delete_error");
                result["sandbox_delete_outcome"] = "uncertain".into();
                result["sandbox_delete_requested"] = true.into();
                result["sandbox_delete_key"] = key.into();
                if result.get("sandbox_delete_started_at").is_none() {
                    result["sandbox_delete_started_at"] = i.now.clone();
                }
                result["sandbox_transport_error"] = e.observation("delete");
            }
            Err(e) if deterministic_refusal(&e) => {
                clear_write_state(&mut result, "sandbox_delete");
                remove(&mut result, "sandbox_transport_error");
                remove(&mut result, "sandbox_delete_started_at");
                result["sandbox_delete_attempts"] = (attempts + 1).into();
                result["sandbox_delete_error"] = e.observation("delete");
                result["sandbox_delete_requested"] = false.into();
                if attempts + 1 >= 3 {
                    result["operator_check"] = object([
                        ("kind", "cma-sandbox-cleanup".into()),
                        ("sandbox_id", i.sandbox.into()),
                        (
                            "reason",
                            "Sandbox DELETE was refused after three bounded attempts".into(),
                        ),
                    ]);
                }
            }
            Err(e) => return Err(e),
        }
        Ok(result)
    }
}
fn inventory(v: &Value) -> Result<&[Value]> {
    v["items"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| Error::invalid("Incomplete CMA inventory"))
}
