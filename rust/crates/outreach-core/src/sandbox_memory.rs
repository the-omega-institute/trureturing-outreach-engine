//! Memory admission policy. Adapters supply one optional resource observation
//! per Sandbox per tick; only the serialized coordinator persists the result.
use crate::{Value, array, object, s, string};
use outreach_canon::{Error, Result, float};

#[derive(Clone, Debug)]
pub struct Config {
    pub red_line: f64,
    pub maximum: u64,
    pub step: u64,
    pub max_age: u64,
    pub floor: u64,
    pub cooldown: u64,
}

impl Config {
    pub fn parse(value: &Value) -> Result<Self> {
        let fail = || Error::new("Invalid sandbox_pool.memory_admission configuration");
        let fields = value.as_object().ok_or_else(fail)?;
        let defaults = [
            ("max_agents_per_sandbox", 16),
            ("step_per_tick", 2),
            ("reading_max_age_seconds", 900),
            ("min_agent_bytes", 536870912),
            ("oom_cooldown_seconds", 1800),
        ];
        if fields.keys().any(|key| {
            key != "red_line_free_fraction" && !defaults.iter().any(|(name, _)| key == name)
        }) {
            return Err(fail());
        }
        let red_line = match value.get("red_line_free_fraction") {
            Some(v) => v
                .as_f64()
                .filter(|n| n.is_finite() && *n >= 0. && *n < 1.)
                .ok_or_else(fail)?,
            None => 0.2,
        };
        let mut numbers = Vec::new();
        for (key, default) in defaults {
            let n = match value.get(key) {
                Some(v) => v.as_u64().filter(|n| *n > 0).ok_or_else(fail)?,
                None => default,
            };
            numbers.push(n);
        }
        if numbers[0] > 16 || numbers[1] > 16 {
            return Err(fail());
        }
        Ok(Self {
            red_line,
            maximum: numbers[0],
            step: numbers[1],
            max_age: numbers[2],
            floor: numbers[3],
            cooldown: numbers[4],
        })
    }
}

const NUMBERS: &[&str] = &[
    "cpu_millis_limit",
    "memory_bytes_used",
    "memory_bytes_limit",
    "memory_bytes_peak",
    "allocation_failures",
    "kills",
];

fn reading(value: &Value, id: &str) -> Option<Value> {
    if !value.is_object() || value.get("sandbox_id").is_some_and(|v| v != id) {
        return None;
    }
    if NUMBERS.iter().any(|key| {
        value.get(*key).is_none() || (!value[*key].is_null() && value[*key].as_u64().is_none())
    }) {
        return None;
    }
    if value["memory_bytes_limit"] == 0
        || matches!((value["memory_bytes_used"].as_u64(), value["memory_bytes_limit"].as_u64()), (Some(used), Some(limit)) if used > limit)
    {
        return None;
    }
    // Preserve only the documented, public-safe resource fields.
    let mut result = object([("sandbox_id", string(id))]);
    for key in NUMBERS {
        result[*key] = value[*key].clone();
    }
    Some(result)
}

/// Validate resource JSON without converting an omitted nullable field into null.
pub fn resource_observation(value: &Value) -> crate::sandbox_pool::AgentResources {
    use crate::sandbox_pool::{AgentResources, SandboxResources};
    let id = value
        .get("sandbox_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    let Some(value) = reading(value, id) else {
        return AgentResources::Unknown { status: None };
    };
    AgentResources::Available(SandboxResources {
        sandbox_id: value["sandbox_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned),
        memory_bytes_used: value["memory_bytes_used"].as_u64(),
        memory_bytes_limit: value["memory_bytes_limit"].as_u64(),
        memory_bytes_peak: value["memory_bytes_peak"].as_u64(),
        kills: value["kills"].as_u64(),
        allocation_failures: value["allocation_failures"].as_u64(),
        cpu_millis_limit: value["cpu_millis_limit"].as_u64(),
    })
}

pub fn resource_value(observation: crate::sandbox_pool::AgentResources, id: &str) -> Value {
    use crate::sandbox_pool::AgentResources;
    match observation {
        AgentResources::Available(v) => object([
            ("sandbox_id", string(v.sandbox_id.as_deref().unwrap_or(id))),
            ("memory_bytes_used", v.memory_bytes_used.into()),
            ("memory_bytes_limit", v.memory_bytes_limit.into()),
            ("memory_bytes_peak", v.memory_bytes_peak.into()),
            ("kills", v.kills.into()),
            ("allocation_failures", v.allocation_failures.into()),
            ("cpu_millis_limit", v.cpu_millis_limit.into()),
        ]),
        _ => Value::Null,
    }
}

/// Healthy memory preserves fixed capacity and permits bounded growth above it.
/// A frozen growth budget survives task completions during the tick. Adapters
/// report every new reservation, including a creation whose outcome is unknown.
pub fn limit(decision: &Value, current: u64, placed: u64) -> u64 {
    let fixed = decision["fixed_limit"].as_u64().unwrap_or(0);
    if decision["cooldown_seconds"].as_f64().unwrap_or(0.) > 0. {
        return current.min(fixed);
    }
    if decision["source"] == "fallback" {
        return fixed;
    }
    if decision["reason"] == "below_red_line" {
        return current;
    }
    let new = decision["allowed_new_agents"]
        .as_u64()
        .unwrap_or(0)
        .saturating_sub(placed);
    let initial = decision["live_agents"]
        .as_u64()
        .unwrap_or(0)
        .saturating_add(decision["allowed_new_agents"].as_u64().unwrap_or(0));
    decision["ceiling"]
        .as_u64()
        .unwrap_or(0)
        .min(fixed.max(initial))
        .min(fixed.max(current.saturating_add(new)))
}

/// Keep the memory growth allowance distinct from the remaining admission slots,
/// which can include healthy fixed capacity. Both adapters publish this shape.
pub fn telemetry(decision: &Value, current: u64, placed: u64) -> Value {
    let cap = limit(decision, current, placed);
    let mut value = decision.clone();
    value["live_agents"] = current.into();
    value["admission_limit"] = cap.into();
    value["remaining_admissions"] = cap.saturating_sub(current).into();
    value["placed_this_tick"] = placed.into();
    value
}

pub fn observe(config: &Config, input: &Value, now: f64) -> Result<Value> {
    let entry = &input["entry"];
    let id = s(&entry["sandbox_id"]);
    let previous = &input["previous"];
    let mut state = if previous.is_object() {
        previous.clone()
    } else {
        object([])
    };
    let before = reading(&previous["reading"], id);
    let received = reading(&input["resources"], id);
    let mut until = previous["cooldown_until"]
        .as_f64()
        .filter(|n| n.is_finite())
        .unwrap_or(0.);
    if let Some(ref fresh) = received {
        if let Some(ref before) = before {
            let increased = ["kills", "allocation_failures"].iter().any(|key| {
                match (before[*key].as_u64(), fresh[*key].as_u64()) {
                    (Some(a), Some(b)) => b > a,
                    _ => false,
                }
            });
            if increased {
                until = now + config.cooldown as f64;
                state["oom_observed_at"] = float(now)?;
            }
        }
        state["reading"] = fresh.clone();
        state["reading_at"] = float(now)?;
    }
    state["cooldown_until"] = float(until)?;
    if let Some(maximum) = input["sandbox"]["limits"]["max_agents_per_workspace"]
        .as_u64()
        .filter(|n| *n > 0)
    {
        state["workspace_agent_limit"] = maximum.into();
    }
    let ceiling = config.maximum.min(
        state["workspace_agent_limit"]
            .as_u64()
            .unwrap_or(config.maximum),
    );
    let age = state["reading_at"]
        .as_f64()
        .map(|time| now - time)
        .filter(|n| n.is_finite() && *n >= 0.);
    // A failed live read must fall back even when the saved reading is fresh.
    let fresh = (received.is_some() || input["attempted"] != true)
        && age.is_some_and(|n| n <= config.max_age as f64);
    let usable = reading(&state["reading"], id).filter(|v| {
        fresh
            && v["memory_bytes_used"].as_u64().is_some()
            && v["memory_bytes_limit"].as_u64().is_some()
    });
    let live = input["live_agents"].as_u64().unwrap_or(0);
    let fixed = input["fixed_limit"].as_u64().unwrap_or(0);
    let mut allowed = 0;
    let mut decision = object([
        (
            "source",
            string(if usable.is_some() { "cma" } else { "fallback" }),
        ),
        ("reason", string("reading_unavailable")),
        (
            "reading_age_seconds",
            age.map(float).transpose()?.unwrap_or(Value::Null),
        ),
        ("used", Value::Null),
        ("limit", Value::Null),
        ("peak", Value::Null),
        ("free_fraction", Value::Null),
        ("cpu_millis_limit", Value::Null),
        ("live_agents", live.into()),
        ("ceiling", ceiling.into()),
        ("fixed_limit", fixed.into()),
        ("cooldown_seconds", float((until - now).max(0.))?),
    ]);
    if let Some(reading) = usable {
        let used = reading["memory_bytes_used"].as_u64().unwrap_or(0);
        let memory = reading["memory_bytes_limit"].as_u64().unwrap_or(1);
        let free = (memory - used) as f64 / memory as f64;
        let estimate = (config.floor as f64).max(if live > 0 {
            used as f64 / live as f64
        } else {
            0.
        });
        decision["reason"] = string("below_red_line");
        if free >= config.red_line {
            decision["reason"] = string("healthy");
            // At most 16 candidates: evaluate the specified inequality directly
            // to avoid a floor rounding error at an exact red-line boundary.
            for n in 1..=config.step.min(ceiling.saturating_sub(live)) {
                if (used as f64 + n as f64 * estimate) / memory as f64 <= 1. - config.red_line {
                    allowed = n;
                }
            }
        }
        decision["used"] = used.into();
        decision["limit"] = memory.into();
        decision["peak"] = reading["memory_bytes_peak"].clone();
        decision["free_fraction"] = float(free)?;
        decision["cpu_millis_limit"] = reading["cpu_millis_limit"].clone();
        decision["estimated_agent_bytes"] = float(estimate)?;
    }
    allowed = allowed.min(ceiling.saturating_sub(live));
    if until > now {
        allowed = 0;
        decision["reason"] = string("oom_cooldown");
    }
    decision["allowed_new_agents"] = allowed.into();
    decision["admission_limit"] = limit(&decision, live, 0).into();
    state["decision"] = decision;
    state["observed_at"] = float(now)?;
    Ok(state)
}

/// Bounded native adapter protocol, also used by Python's serialized writer.
pub fn request(input: &Value) -> Result<Value> {
    let config = Config::parse(&input["config"])?;
    if input["operation"] == "validate" {
        return Ok(object([]));
    }
    if input["operation"] == "limits" {
        let mut result = object([]);
        for item in array(&input["sandboxes"]) {
            let current = item["live_agents"].as_u64().unwrap_or(0);
            let cap = limit(
                &item["state"]["decision"],
                current,
                item["placed"].as_u64().unwrap_or(0),
            );
            result[s(&item["entry"]["sandbox_id"])] = object([
                ("admission_limit", cap.into()),
                (
                    "telemetry",
                    telemetry(
                        &item["state"]["decision"],
                        current,
                        item["placed"].as_u64().unwrap_or(0),
                    ),
                ),
            ]);
        }
        return Ok(result);
    }
    if input["operation"] != "observe" {
        return Err(Error::new("Invalid memory policy operation"));
    }
    let now = input["now"]
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.)
        .ok_or_else(|| Error::new("Invalid memory observation time"))?;
    let mut result = object([]);
    for item in array(&input["sandboxes"]) {
        result[s(&item["entry"]["sandbox_id"])] = observe(&config, item, now)?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::CanonValue;

    fn json(raw: &str) -> Value {
        CanonValue::parse(raw).unwrap().into_value()
    }

    #[test]
    fn exact_red_line_projection_is_admitted_but_growth_is_not_refilled() {
        let config = Config::parse(&json(r#"{"min_agent_bytes":100,"step_per_tick":16}"#)).unwrap();
        let input = json(
            r#"{"entry":{"sandbox_id":"sbx_test"},"live_agents":2,
            "resources":{"sandbox_id":"sbx_test","memory_bytes_used":400,"memory_bytes_limit":1000,"memory_bytes_peak":null,"cpu_millis_limit":null,"kills":0,"allocation_failures":0},
            "attempted":true,"fixed_limit":2}"#,
        );
        let state = observe(&config, &input, 1000.).unwrap();
        assert_eq!(state["decision"]["allowed_new_agents"], 2);
        assert_eq!(limit(&state["decision"], 3, 1), 4);
        assert_eq!(limit(&state["decision"], 4, 0), 4);
        assert_eq!(limit(&state["decision"], 2, 2), 2);
    }

    #[test]
    fn healthy_floor_growth_projection_and_red_line_are_distinct() {
        let config = Config::parse(&json(r#"{"min_agent_bytes":100}"#)).unwrap();
        let mut input = json(
            r#"{"entry":{"sandbox_id":"sbx_test"},"live_agents":3,
            "resources":{"memory_bytes_used":200,"memory_bytes_limit":1000,"memory_bytes_peak":null,"cpu_millis_limit":null,"kills":0,"allocation_failures":0},
            "attempted":true,"fixed_limit":10}"#,
        );
        for (live, used, cap, allowed, reason) in [
            (3, 200, 10, 2, "healthy"),
            (10, 200, 12, 2, "healthy"),
            (10, 650, 11, 1, "healthy"),
            (10, 750, 10, 0, "healthy"),
            (3, 800, 10, 0, "healthy"),
            (3, 801, 3, 0, "below_red_line"),
            (17, 900, 17, 0, "below_red_line"),
        ] {
            input["live_agents"] = live.into();
            input["resources"]["memory_bytes_used"] = used.into();
            let state = observe(&config, &input, 1000.).unwrap();
            let decision = &state["decision"];
            assert_eq!(decision["reason"], reason);
            assert_eq!(decision["allowed_new_agents"], allowed);
            assert_eq!(decision["admission_limit"], cap);
            assert_eq!(limit(decision, live, 0), cap);
        }
    }

    #[test]
    fn healthy_completions_refill_fixed_slots_but_never_refill_growth() {
        let decision = json(
            r#"{"source":"cma","reason":"healthy","fixed_limit":10,"ceiling":16,
            "live_agents":10,"allowed_new_agents":2,"cooldown_seconds":0}"#,
        );
        assert_eq!(limit(&decision, 12, 2), 12);
        assert_eq!(limit(&decision, 11, 2), 11);
        assert_eq!(limit(&decision, 8, 2), 10);
        let report = telemetry(&decision, 8, 2);
        assert_eq!(report["admission_limit"], 10);
        assert_eq!(report["allowed_new_agents"], 2);
        assert_eq!(report["remaining_admissions"], 2);
    }

    #[test]
    fn nullable_metrics_are_valid_and_unrecognized_payload_is_not_persisted() {
        let config = Config::parse(&object([])).unwrap();
        let input = json(
            r#"{"entry":{"sandbox_id":"sbx_test"},"live_agents":0,
            "resources":{"sandbox_id":"sbx_test","memory_bytes_used":0,"memory_bytes_limit":8589934592,
                "memory_bytes_peak":null,"cpu_millis_limit":null,"kills":null,"allocation_failures":null,"extra":"discard"},
            "attempted":true,"fixed_limit":6}"#,
        );
        let state = observe(&config, &input, 1000.).unwrap();
        assert_eq!(state["decision"]["source"], "cma");
        assert_eq!(state["decision"]["allowed_new_agents"], 2);
        assert!(state["reading"].get("extra").is_none());
        assert!(state["reading"].get("agent_id").is_none());
    }

    #[test]
    fn fallback_uses_fixed_capacity_and_cooldown_never_admits() {
        let decision = json(
            r#"{"source":"fallback","fixed_limit":6,"ceiling":4,
            "live_agents":4,"allowed_new_agents":0,"cooldown_seconds":0}"#,
        );
        assert_eq!(limit(&decision, 2, 0), 6);
        assert_eq!(limit(&decision, 8, 0), 6);
        let mut cooling = decision;
        cooling["cooldown_seconds"] = 10.into();
        assert_eq!(limit(&cooling, 2, 0), 2);
        assert_eq!(limit(&cooling, 8, 0), 6);
    }
}
