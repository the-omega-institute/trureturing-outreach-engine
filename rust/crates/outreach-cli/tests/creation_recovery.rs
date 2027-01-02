//! Recovery schemas must respect the bounded CLI before policy dispatch.
use outreach_canon::{Value, canonical, parse};
use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn note_bindings_port_pins_sent_firstcontact_and_matches_core_canonical_bytes() {
    let mut request = parse(
        r#"{"schema":"outreach.note-bindings.v1",
        "task":{"kind":"reply","owner":"contact-fixture"},
        "tasks":[{"id":"note-fixture","kind":"shortnote","owner":"result-fixture",
        "state":"verified","revision":3,"updated":1,
        "request":{"workflow_hash":"fixture-workflow","inputs":{"owner_ids":[]}},
        "data":{"result":{"outcome":"completed","headline":"Synthetic result"},
        "review":{"reviewer":"hosted-cma-review","verdict":"PASS","binding":{
        "task_id":"note-fixture","workflow_hash":"fixture-workflow","result_hash":""}}}}]}"#,
    )
    .unwrap();
    request["tasks"][0]["data"]["review"]["binding"]["result_hash"] =
        outreach_canon::digest(&request["tasks"][0]["data"]["result"])
            .unwrap()
            .into();
    let mut firstcontact = parse(
        r#"{"id":"firstcontact-fixture","kind":"firstcontact","owner":"contact-fixture",
        "request":{"inputs":{"pipeline":{"note_task_id":"note-fixture","note_result_hash":""}}},
        "data":{"sent_receipt":{"remote_id":"sent-fixture","evidence_ref":"fixture:sent"}}}"#,
    )
    .unwrap();
    firstcontact["request"]["inputs"]["pipeline"]["note_result_hash"] =
        request["tasks"][0]["data"]["review"]["binding"]["result_hash"].clone();
    request["tasks"].as_array_mut().unwrap().push(firstcontact);
    let expected = outreach_core::source_notes::bindings::resolve(&request).unwrap();
    assert_eq!(expected["entries"].as_array().unwrap().len(), 1);
    assert_eq!(expected["entries"][0]["pinned"], true);
    let mut child = Command::new(env!("CARGO_BIN_EXE_outreach-creation-recovery"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(canonical(&request).unwrap().as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    assert_eq!(
        output.stdout,
        format!("{}\n", canonical(&expected).unwrap()).as_bytes()
    );
}

#[test]
fn large_sibling_ledger_matches_core_without_relaxing_other_schema_bounds() {
    let mut request = parse(r#"{"schema":"outreach.sibling-inventory.v1","task_id":"current","tasks":[{"id":"current","kind":"shortnote","request":{"inputs":{"result_id":"current","previous_result":{"report":"Source arXiv:2601.00001."}}}}]}"#).unwrap();
    let report = format!(
        "Source arXiv:2601.00002. {}",
        "Synthetic later reference to arXiv:2601.00001. ".repeat(400)
    );
    for n in 0..2048 {
        let mut row = request["tasks"][0].clone();
        row["id"] = format!("synthetic-note-{n}").into();
        row["request"]["inputs"] = outreach_core::object([("result_id", row["id"].clone())]);
        row["data"] = outreach_core::object([(
            "result",
            outreach_core::object([("report", report.clone().into())]),
        )]);
        request["tasks"].as_array_mut().unwrap().push(row);
    }
    let expected = outreach_core::source_notes::siblings::resolve(&request).unwrap();
    assert!(expected["entries"].as_array().unwrap().is_empty());
    for sibling_schema in [true, false] {
        request["schema"] = if sibling_schema {
            "outreach.sibling-inventory.v1"
        } else {
            "outreach.shortnote-siblings.v1"
        }
        .into();
        let raw = canonical(&request).unwrap();
        assert!(raw.len() > 32 * 1024 * 1024);
        let mut child = Command::new(env!("CARGO_BIN_EXE_outreach-creation-recovery"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(raw.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.success(), sibling_schema);
        if sibling_schema {
            assert_eq!(
                parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap(),
                expected
            );
        } else {
            assert!(output.stdout.is_empty());
        }
    }
}

#[test]
#[allow(clippy::disallowed_methods)]
fn sibling_inventory_handles_a_source_free_chain_below_dispatch_timeout() {
    let mut input = parse(r#"{"schema":"outreach.sibling-inventory.v1","task_id":"current","tasks":[{"id":"current","kind":"shortnote","request":{"inputs":{"result_id":"current","source_arxiv":"2601.00001"}}}]}"#).unwrap();
    for n in 0..2400 {
        input["tasks"]
            .as_array_mut()
            .unwrap()
            .push(outreach_core::object([
                ("id", format!("synthetic-{n}").into()),
                ("kind", "shortnote".into()),
                ("state", "round-complete".into()),
                (
                    "request",
                    outreach_core::object([(
                        "inputs",
                        outreach_core::object([("result_id", format!("question-{n}").into())]),
                    )]),
                ),
                (
                    "parents",
                    Value::Array(if n == 0 {
                        vec![]
                    } else {
                        vec![format!("synthetic-{}", n - 1).into()]
                    }),
                ),
            ]));
    }
    let raw = canonical(&input).unwrap();
    let started = std::time::Instant::now();
    let mut child = Command::new(env!("CARGO_BIN_EXE_outreach-creation-recovery"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(raw.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let inventory = parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
    assert_eq!(inventory["scope"], "same source and input IDs");
    assert!(inventory["entries"].as_array().unwrap().is_empty());
    assert_eq!(inventory["omitted"], 0);
    assert!(
        started.elapsed().as_secs_f64() < 10.0,
        "long-chain helper exceeded ten seconds"
    );
}

#[test]
fn new_recovery_schemas_enforce_the_existing_input_bound() {
    for request in [
        r#"{"schema":"outreach.zenodo-windows.v1"}"#,
        r#"{"schema":"outreach.zenodo-rate.v1","observed_at":"2026-12-18T00:00:00Z"}"#,
        r#"{"schema":"outreach.newversion-draft.v1","prior":{"id":1},"versions":{},"revision":"2","note_id":"example-note"}"#,
        r#"{"schema":"outreach.empty-creation.v1","entry":{"requested_at":"2026-01-01T00:00:00Z"},"inventory":{"complete":true,"full":true,"draft_candidates":0,"published_candidates":0,"unsubmitted_keywords":[]},"note_id":"example-note","recovery_seconds":3600,"observed_at":"2026-02-01T00:00:00Z"}"#,
    ] {
        let mut request = parse(request).unwrap();
        request["padding"] = Value::from("");
        let base_len = canonical(&request).unwrap().len();
        for size in [128 * 1024, 128 * 1024 + 1] {
            request["padding"] = "x".repeat(size - base_len).into();
            let raw = canonical(&request).unwrap();
            assert_eq!(raw.len(), size);
            let mut child = Command::new(env!("CARGO_BIN_EXE_outreach-creation-recovery"))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(raw.as_bytes())
                .unwrap();
            let output = child.wait_with_output().unwrap();
            assert_eq!(output.status.success(), size == 128 * 1024);
            if output.status.success() {
                let response = parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
                assert_eq!(response["schema"], request["schema"]);
            } else {
                assert!(
                    output.stdout.is_empty(),
                    "oversize input established no admission"
                );
            }
        }
    }
}
