//! Independently declared contracts and live legacy-Python envelope expectations
//! run through the real bounded native CLI. This is not full reducer parity.
use outreach_canon::{Value, canonical, digest, parse};
use outreach_core::{object, string};
use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn python_first_note_chain_scenarios() {
    for case in python_cases() {
        let value = invoke(&case["input"]);
        let expected = &case["expected"];
        let row = case["input"]["snapshot"]["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .find(|r| r["id"] == case["input"]["task_id"])
            .expect("note");
        assert_eq!(
            Value::Bool(outreach_core::note_chain::owns(row)),
            expected["owns"],
            "{}",
            case["id"]
        );
        assert_eq!(value["schema"], "outreach.note-chain.v1");
        assert_eq!(
            value["effect"].get("kind").unwrap_or(&Value::Null),
            &expected["effect"],
            "{}: {value}",
            case["id"]
        );
        let states: Vec<_> = value["edits"]
            .as_array()
            .expect("edits")
            .iter()
            .map(|v| v["state"].clone())
            .collect();
        assert_eq!(
            Value::Array(states),
            expected["states"],
            "{}: {value}",
            case["id"]
        );
        if let Some(reason) = expected.get("reason") {
            assert_eq!(&value["reason"], reason, "{}", case["id"]);
        }
        if let Some(envelope) = expected.get("envelope") {
            let actual = if value["shadow"]["outcome"] == "would-deliver" {
                &value["shadow"]["envelope"]
            } else if value["effect"].is_null() {
                &value["edits"][0]["data"]["mathesis_delivery"]["envelope"]
            } else {
                &value["effect"]["payload"]
            };
            assert_eq!(
                canonical(actual).expect("envelope"),
                canonical(envelope).expect("Python envelope"),
                "{}",
                case["id"]
            );
        }
        if let Some(blocked) = expected.get("blocked") {
            assert_eq!(
                Value::Bool(!value["blocked"].is_null()),
                *blocked,
                "{}: {value}",
                case["id"]
            );
        }
        if let Some(outcome) = expected.get("shadow") {
            assert_eq!(
                value["shadow"]["outcome"], *outcome,
                "{}: {value}",
                case["id"]
            );
            assert!(value["reservation"].is_null());
            assert!(value["edits"].as_array().expect("edits").is_empty());
        }
        if expected["rescope"] == true {
            let scoped = metadata_rescope(&case["input"]);
            let held = invoke(&scoped);
            assert_eq!(held["reason"], expected["reason"], "{}", case["id"]);
            assert!(held["edits"].as_array().expect("edits").is_empty());
            assert!(held["reservation"].is_null());
            assert!(held["effect"].is_null(), "no POST: {held}");
        }
    }
}

fn python_cases() -> Vec<Value> {
    let output = Command::new("python3.12")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../scenarios/note_chain_cases.py"
        ))
        .arg("--jsonl")
        .output()
        .expect("independent Python expectations");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::str::from_utf8(&output.stdout)
        .expect("UTF-8")
        .lines()
        .map(|line| parse(line).expect("Python contract"))
        .collect()
}
fn invoke(input: &Value) -> Value {
    invoke_args(input, &[])
}
fn invoke_args(input: &Value, args: &[&str]) -> Value {
    let mut child = Command::new(env!("CARGO_BIN_EXE_outreach-note-chain"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("native CLI");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(canonical(input).expect("canonical input").as_bytes())
        .expect("write");
    let output = child.wait_with_output().expect("output");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    parse(std::str::from_utf8(&output.stdout).expect("UTF-8")).expect("response")
}
fn project(input: &Value, plan: &Value) -> Value {
    let mut request = input.clone();
    request["snapshot"]["rows"]
        .as_array_mut()
        .expect("rows")
        .retain(|r| {
            plan["rows"]
                .as_array()
                .expect("selected rows")
                .contains(&r["id"])
        });
    request["snapshot"]["tables"] = plan["tables"].clone();
    request["snapshot"]["ledger_tables"]["pipeline_state"]["rows"]
        .as_array_mut()
        .expect("states")
        .retain(|r| {
            plan["state_keys"]
                .as_array()
                .expect("state keys")
                .contains(&r["key"])
        });
    request["snapshot"]["scope"] = object([
        ("identifiers", plan["identifiers"].clone()),
        ("work_id", plan["work_id"].clone()),
    ]);
    request
}
fn metadata_rescope(input: &Value) -> Value {
    let plan = invoke_args(input, &["--plan"]);
    assert_eq!(
        plan["plans"][0]["rows"],
        Value::Array(vec![input["task_id"].clone()])
    );
    let pending = invoke(&project(input, &plan["plans"][0]));
    assert!(pending["edits"].as_array().expect("edits").is_empty());
    assert!(pending["reservation"].is_null());
    assert_eq!(pending["effect"]["kind"], "rescope");
    let mut request = input.clone();
    request["scope"] = pending["effect"]["payload"].clone();
    let expanded = invoke_args(&request, &["--rescope"]);
    assert!(
        expanded["plans"][0]["rows"]
            .as_array()
            .expect("rows")
            .contains(&string("metadata-family"))
    );
    project(input, &expanded["plans"][0])
}
fn apply(input: &mut Value, response: &Value) {
    for edit in response["edits"].as_array().expect("edits") {
        let row = input["snapshot"]["rows"]
            .as_array_mut()
            .expect("rows")
            .iter_mut()
            .find(|r| r["id"] == edit["id"])
            .expect("existing row");
        assert_eq!(row["revision"], edit["revision"]);
        row["revision"] = (row["revision"].as_u64().expect("revision") + 1).into();
        row["state"] = edit["state"].clone();
        row["data"] = edit["data"].clone();
    }
    if let Some(key) = response["reservation"]["key"].as_str() {
        input["snapshot"]["reservations"][key] = response["reservation"]["value"].clone();
    }
    if let Some(key) = response["blocked"]["key"].as_str() {
        let id = key
            .strip_prefix("note-chain-blocked:")
            .expect("blocked key");
        if input["snapshot"]["blocked"].is_null() {
            input["snapshot"]["blocked"] = object([]);
        }
        input["snapshot"]["blocked"][id] = response["blocked"]["value"].clone();
    }
    input["saved"] = Value::Null;
}
fn acknowledge(input: &mut Value) {
    input["saved"] = object([
        (
            "snapshot_hash",
            string(digest(&input["snapshot"]).expect("snapshot hash")),
        ),
        ("generation", 3.into()),
        ("sha256", string("1".repeat(64))),
    ]);
}
#[test]
fn lost_post_receipt_readback_and_reading_link_sequence() {
    let cases = python_cases();
    let base = cases
        .iter()
        .find(|c| c["id"] == "reserve-exact-passed-files")
        .expect("base");
    let mut input = base["input"].clone();
    let envelope = &base["expected"]["envelope"];
    let response = invoke(&input);
    assert_eq!(response["reason"], "reserved");
    apply(&mut input, &response);
    assert_eq!(invoke(&input)["effect"]["kind"], "save");
    acknowledge(&mut input);
    assert_eq!(invoke(&input)["effect"]["payload"], *envelope);
    // Accepted POST, lost response, fresh process with unsaved ledger edits.
    input["saved"] = Value::Null;
    input["resources"] = object([]);
    input["observation"] = object([]);
    input["snapshot"]["rows"]
        .as_array_mut()
        .expect("rows")
        .push(object([
            ("id", string("unrelated-unsaved")),
            ("kind", string("daily")),
            ("state", string("queued")),
            ("data", object([])),
            ("request", object([])),
        ]));
    assert_eq!(invoke(&input)["effect"]["kind"], "download");
    input["resources"] = base["input"]["resources"].clone();
    let validation = invoke(&input);
    assert_eq!(validation["effect"]["kind"], "validate-package");
    input["observation"]["validated_package"] =
        string(digest(&validation["effect"]["payload"]).expect("package"));
    assert_eq!(invoke(&input)["effect"]["kind"], "save");
    acknowledge(&mut input);
    let replay = invoke(&input);
    assert_eq!(replay["effect"]["kind"], "post");
    assert_eq!(replay["effect"]["payload"], *envelope);
    let receipt_case = cases
        .iter()
        .find(|c| c["id"] == "record-original-receipt")
        .expect("receipt");
    input["observation"]["receipt"] = receipt_case["input"]["observation"]["receipt"].clone();
    let receipt = invoke(&input);
    assert_eq!(receipt["reason"], "receipt recorded");
    apply(&mut input, &receipt);
    assert_eq!(invoke(&input)["effect"]["kind"], "readback");
    // Failed readback repeats that exact handle without another POST.
    assert_eq!(invoke(&input)["effect"]["kind"], "readback");
    let public = cases
        .iter()
        .find(|c| c["id"] == "public-byte-readback-completes")
        .expect("public bytes");
    input["observation"]["paper"] = public["input"]["observation"]["paper"].clone();
    for kind in ["pdf", "source"] {
        input["resources"][format!("public:{kind}")] =
            public["input"]["resources"][format!("public:{kind}")].clone();
    }
    let delivered = invoke(&input);
    assert_eq!(delivered["reason"], "delivered");
    apply(&mut input, &delivered);
    assert_eq!(invoke(&input)["effect"]["kind"], "save");
    acknowledge(&mut input);
    let link = invoke(&input);
    assert_eq!(link["effect"]["kind"], "queue-public-link");
    assert_eq!(link["effect"]["payload"]["envelope"], *envelope);
    input["observation"]["public_link"] = object([
        ("phase", string("queued")),
        ("request", string("request-synthetic-link.json")),
        ("revision", 1.into()),
    ]);
    let linked = invoke(&input);
    apply(&mut input, &linked);
    assert_eq!(
        input["snapshot"]["rows"][0]["data"]["mathesis_delivery"]["public_link"]["phase"],
        "queued"
    );
    let done = invoke(&input);
    assert!(done["effect"].is_null());
    assert!(done["edits"].as_array().expect("edits").is_empty());
    input["snapshot"]["config"]["note_chain"]["mathesis"] = string("shadow");
    for _ in 0..3 {
        let plan = invoke_args(&input, &["--plan"]);
        assert!(plan["plans"].as_array().unwrap().is_empty());
        assert_eq!(plan["completed"], 1);
    }
    // A delivered legacy handle has the same bounded telemetry treatment.
    input["snapshot"]["rows"][0]["data"]["note_chain"] = Value::Null;
    let plan = invoke_args(&input, &["--plan"]);
    assert!(plan["plans"].as_array().unwrap().is_empty());
    assert_eq!(plan["completed"], 1);
    input["snapshot"]["rows"][0]["data"]["mathesis_delivery"]["public_link"] = Value::Null;
    let plan = invoke_args(&input, &["--plan"]);
    assert_eq!(plan["plans"][0]["id"], input["task_id"]);
    assert_eq!(plan["completed"], 0);
}

#[test]
fn blocked_cache_skips_io_until_deciding_inputs_change() {
    let cases = python_cases();
    let mut input = cases
        .iter()
        .find(|c| c["id"] == "prior-evidence-required")
        .expect("prior fixture")["input"]
        .clone();
    let rows = input["snapshot"]["rows"].clone();
    let held = invoke(&input);
    assert!(held["blocked"].is_object());
    apply(&mut input, &held);
    assert_eq!(input["snapshot"]["rows"], rows);
    input["resources"] = object([]);
    let cached = invoke(&input);
    assert_eq!(cached["reason"], "blocked unchanged");
    assert!(cached["effect"].is_null() && cached["blocked"].is_null());
    input["snapshot"]["tables"]["decisions"]["short_note_publication"]["decision_ref"] =
        string("synthetic:new-decision");
    assert_eq!(invoke(&input)["effect"]["kind"], "download");
    // Metadata-only family coverage survives the next process/tick.
    let full = &cases
        .iter()
        .find(|c| c["id"] == "metadata-family-hold")
        .expect("metadata fixture")["input"];
    let mut scoped = metadata_rescope(full);
    let held = invoke(&scoped);
    apply(&mut scoped, &held);
    scoped["resources"] = object([]);
    assert_eq!(invoke(&scoped)["reason"], "blocked unchanged");
    scoped["snapshot"]["rows"][1]["data"]["review"]["verdict"] = string("PASS");
    assert_eq!(invoke(&scoped)["effect"]["kind"], "download");
}

#[test]
fn shadow_observes_bytes_without_ownership_then_enabled_claims() {
    let cases = python_cases();
    let mut input = cases
        .iter()
        .find(|c| c["id"] == "legacy-unstarted")
        .expect("legacy fixture")["input"]
        .clone();
    input["snapshot"]["config"]["note_chain"]["mathesis"] = string("shadow");
    let resources = input["resources"].clone();
    let before = input["snapshot"].clone();
    input["resources"] = object([]);
    input["observation"] = object([]);
    let download = invoke(&input);
    assert_eq!(download["effect"]["kind"], "download");
    input["resources"] = resources;
    let validation = invoke(&input);
    assert_eq!(validation["effect"]["kind"], "validate-package");
    input["observation"]["validated_package"] =
        string(digest(&validation["effect"]["payload"]).expect("package"));
    let shadow = invoke(&input);
    assert_eq!(shadow["reason"], "would-deliver");
    assert!(shadow["edits"].as_array().expect("edits").is_empty());
    assert!(shadow["reservation"].is_null() && shadow["effect"].is_null());
    assert_eq!(input["snapshot"], before);
    let envelope = shadow["shadow"]["envelope"].clone();
    assert!(shadow["blocked"].is_object());
    apply(&mut input, &shadow);
    input["resources"] = object([]);
    let cached = invoke(&input);
    assert_eq!(cached["reason"], "blocked unchanged");
    assert_eq!(cached["shadow"], shadow["shadow"]);
    assert!(cached["effect"].is_null());
    input["resources"] = base_resources(&cases, "legacy-unstarted");
    input["snapshot"]["config"]["note_chain"]["mathesis"] = true.into();
    let enabled = invoke(&input);
    assert_eq!(enabled["reason"], "reserved");
    assert_eq!(
        enabled["edits"][0]["data"]["mathesis_delivery"]["envelope"],
        envelope
    );
    assert_eq!(enabled["edits"][1]["state"], "superseded");
    apply(&mut input, &enabled);
    assert_eq!(invoke(&input)["effect"]["kind"], "save");
    acknowledge(&mut input);
    assert_eq!(invoke(&input)["effect"]["kind"], "post");
}

fn base_resources(cases: &[Value], id: &str) -> Value {
    cases.iter().find(|c| c["id"] == id).expect("fixture")["input"]["resources"].clone()
}

#[test]
fn true_to_shadow_keeps_claimed_handles_without_observation() {
    let cases = python_cases();
    for id in [
        "saved-original-post",
        "lost-readback-retains-receipt",
        "conflict-never-reposted",
        "delivered-queues-public-reading-link",
    ] {
        let mut input = cases.iter().find(|c| c["id"] == id).expect("claim")["input"].clone();
        input["snapshot"]["config"]["note_chain"]["mathesis"] = string("shadow");
        input["resources"] = object([]);
        let plan = invoke_args(&input, &["--plan"]);
        assert_eq!(plan["plans"][0]["id"], input["task_id"]);
        let result = invoke(&input);
        assert_eq!(result["shadow"]["outcome"], "claimed", "{id}");
        assert_eq!(
            result["shadow"]["envelope"],
            input["snapshot"]["rows"][0]["data"]["mathesis_delivery"]["envelope"]
        );
        assert!(result["effect"].is_null() && result["blocked"].is_null());
        assert!(result["edits"].as_array().unwrap().is_empty());
    }
}

#[test]
fn engine_revision_invalidates_refusals_and_would_deliver_results() {
    let cases = python_cases();
    for id in ["prior-evidence-required", "shadow-exact-envelope"] {
        let mut input =
            cases.iter().find(|c| c["id"] == id).expect("cache fixture")["input"].clone();
        input["snapshot"]["engine_revision"] = string("a".repeat(40));
        let first = invoke(&input);
        assert!(first["blocked"].is_object());
        apply(&mut input, &first);
        input["resources"] = object([]);
        assert_eq!(invoke(&input)["reason"], "blocked unchanged");
        input["snapshot"]["engine_revision"] = string("b".repeat(40));
        assert_eq!(invoke(&input)["effect"]["kind"], "download");
    }
}

#[test]
fn scoped_cache_ignores_unrelated_rows_and_operational_configuration() {
    let cases = python_cases();
    let mut full = cases
        .iter()
        .find(|c| c["id"] == "shadow-exact-envelope")
        .expect("shadow")["input"]
        .clone();
    let first_plan = invoke_args(&full, &["--plan"])["plans"][0].clone();
    let scoped = project(&full, &first_plan);
    let rescope = invoke(&scoped);
    assert_eq!(rescope["effect"]["kind"], "rescope");
    full["scope"] = rescope["effect"]["payload"].clone();
    let plan = invoke_args(&full, &["--rescope"])["plans"][0].clone();
    let mut scoped = project(&full, &plan);
    let ready = invoke(&scoped);
    assert_eq!(ready["shadow"]["outcome"], "would-deliver");
    apply(&mut scoped, &ready);
    full["snapshot"]["blocked"] = scoped["snapshot"]["blocked"].clone();
    for kind in ["mathesis", "reply"] {
        full["snapshot"]["rows"]
            .as_array_mut()
            .unwrap()
            .push(object([
                ("id", string(format!("unrelated-{kind}"))),
                ("kind", string(kind)),
                ("state", string("verified")),
                ("request", object([])),
                (
                    "data",
                    object([
                        (
                            "sent_receipt",
                            object([("remote_id", string("synthetic-sent"))]),
                        ),
                        (
                            "mathesis_delivery",
                            object([(
                                "envelope",
                                object([("metadata", object([("work_id", string("other-work"))]))]),
                            )]),
                        ),
                    ]),
                ),
            ]));
    }
    full["snapshot"]["config"]["sandbox_pool"] = object([("capacity", 99.into())]);
    full["snapshot"]["config"]["mathesis"]["max_publications_per_tick"] = 97.into();
    full["snapshot"]["config"]["note_chain"]["firstcontact"] = true.into();
    let plan = invoke_args(&full, &["--plan"])["plans"][0].clone();
    assert_eq!(plan["rows"], first_plan["rows"]);
    let mut scoped = project(&full, &plan);
    scoped["resources"] = object([]);
    assert_eq!(invoke(&scoped)["reason"], "blocked unchanged");
}

#[test]
fn public_aggregates_private_bound_and_stable_refusal_status() {
    let cases = python_cases();
    let mut input = cases
        .iter()
        .find(|c| c["id"] == "shadow-privacy-refused")
        .expect("privacy")["input"]
        .clone();
    let refused = invoke(&input);
    apply(&mut input, &refused);
    let status = object([(
        "cached",
        Value::Array(vec![object([
            ("row", input["snapshot"]["rows"][0].clone()),
            ("cache", input["snapshot"]["blocked"]["note-1"].clone()),
        ])]),
    )]);
    assert_eq!(invoke_args(&status, &["--status"])["privacy"], 1);
    let mut stale = status.clone();
    stale["cached"][0]["row"]["data"]["result"]["report"] = string("new reviewed result");
    assert_eq!(invoke_args(&stale, &["--status"])["privacy"], 0);
    let mut ready = refused["shadow"].clone();
    ready["note_id"] = string("synthetic-large");
    ready["outcome"] = string("would-deliver");
    ready["reason"] = string("");
    ready["envelope"] = string("x".repeat(2 * 1024 * 1024));
    let report = invoke_args(
        &object([
            (
                "planned",
                Value::Array(vec![
                    string("note-1"),
                    string("synthetic-large"),
                    string("synthetic-deferred"),
                ]),
            ),
            (
                "candidates",
                Value::Array(vec![refused["shadow"].clone(), ready]),
            ),
        ]),
        &["--report"],
    );
    assert_eq!(report["counts"]["refused"]["privacy"], 1);
    assert_eq!(report["counts"]["would-deliver"], 1);
    assert_eq!(report["counts"]["deferred"], 1);
    assert_eq!(report["artifact"]["omitted_candidates"], 1);
    assert!(canonical(&report["artifact"]).unwrap().len() <= 2 * 1024 * 1024);
    let public = canonical(&report["counts"]).unwrap();
    assert!(
        !public.contains("note-1") && !public.contains("synthetic") && !public.contains("envelope")
    );
}

#[test]
fn shadow_deferral_keeps_legacy_executor_eligible_in_same_tick() {
    let cases = python_cases();
    let mut input = cases
        .iter()
        .find(|c| c["id"] == "legacy-unstarted")
        .expect("legacy")["input"]
        .clone();
    input["snapshot"]["config"]["note_chain"]["mathesis"] = string("shadow");
    let policy = invoke_args(&object([]), &["--policy"]);
    assert_eq!(policy["budget_seconds"], 10);
    let before = input["snapshot"]["rows"].clone();
    // An allowance expires before validation. Its aggregate accounts for the
    // candidate; neither planning nor deferral acquires a delivery claim.
    assert!(
        !invoke_args(&input, &["--plan"])["plans"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let report = invoke_args(
        &object([
            ("planned", Value::Array(vec![input["task_id"].clone()])),
            ("candidates", Value::Array(vec![])),
        ]),
        &["--report"],
    );
    assert_eq!(report["counts"]["deferred"], 1);
    let rows = input["snapshot"]["rows"].as_array().unwrap();
    let note = &rows[0];
    let child = rows.iter().find(|r| r["kind"] == "mathesis").unwrap();
    assert!(!outreach_core::note_chain::owns(note));
    assert!(outreach_core::note_chain::legacy_source(child, note));
    assert!(outreach_core::ingest::unstarted(child));
    assert_eq!(input["snapshot"]["rows"], before);
}

#[test]
fn planner_follows_reverse_ordered_dependencies_coverage_and_identity_edges() {
    let cases = python_cases();
    let mut input = cases
        .iter()
        .find(|c| c["id"] == "shadow-exact-envelope")
        .unwrap()["input"]
        .clone();
    let root = input["snapshot"]["rows"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let make_row = |id: String, inputs: Value| {
        object([
            ("id", string(id)),
            ("kind", string("shortnote")),
            ("state", string("queued")),
            ("request", object([("inputs", inputs)])),
            ("data", object([("result", object([]))])),
        ])
    };
    let rows = input["snapshot"]["rows"].as_array_mut().unwrap();
    // Reverse arrival order forces a scan-based closure to revisit the whole
    // ledger at every depth. Coverage links the far end to another identity.
    rows.push(make_row(
        "synthetic-family".into(),
        object([("problem_id", string("synthetic-covered"))]),
    ));
    for index in (0..1024).rev() {
        let parent = if index == 0 {
            root.clone()
        } else {
            format!("synthetic-chain-{}", index - 1)
        };
        rows.push(make_row(
            format!("synthetic-chain-{index}"),
            object([(
                "note_sources",
                Value::Array(vec![object([("task_id", string(parent))])]),
            )]),
        ));
    }
    let expected: Vec<_> = rows.iter().map(|row| row["id"].clone()).collect();
    rows.push(make_row("synthetic-unrelated".into(), object([])));
    input["snapshot"]["ledger_tables"]["pipeline_state"]["rows"] = Value::Array(vec![object([
        ("key", string("note-coverage:synthetic-chain-1023")),
        (
            "payload",
            object([
                ("result_hash", string(digest(&object([])).unwrap())),
                (
                    "problem_ids",
                    Value::Array(vec![string("synthetic-covered")]),
                ),
            ]),
        ),
    ])]);
    let plan = invoke_args(&input, &["--plan"]);
    assert_eq!(plan["plans"].as_array().unwrap().len(), 1);
    assert_eq!(plan["plans"][0]["rows"], Value::Array(expected));
    assert_eq!(
        plan["plans"][0]["state_keys"],
        Value::Array(vec![string("note-coverage:synthetic-chain-1023")])
    );
}
