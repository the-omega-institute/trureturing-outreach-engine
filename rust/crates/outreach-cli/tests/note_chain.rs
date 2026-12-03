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
    request["snapshot"]["scope"] = object([("identifiers", plan["identifiers"].clone())]);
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
