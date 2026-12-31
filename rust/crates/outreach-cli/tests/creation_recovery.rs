//! Recovery schemas must respect the bounded CLI before policy dispatch.
use outreach_canon::{Value, canonical, parse};
use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn note_bindings_port_matches_core_canonical_bytes() {
    let mut request = parse(
        r#"{"schema":"outreach.note-bindings.v1",
        "task":{"kind":"reply","owner":"contact-fixture"},
        "tasks":[{"id":"note-fixture","kind":"shortnote","owner":"contact-fixture",
        "state":"verified","revision":3,"updated":1,
        "request":{"workflow_hash":"fixture-workflow","inputs":{}},
        "data":{"result":{"outcome":"completed","headline":"Synthetic result"},
        "review":{"reviewer":"hosted-cma-review","verdict":"PASS","binding":{
        "task_id":"note-fixture","workflow_hash":"fixture-workflow","result_hash":""}}}}]}"#,
    )
    .unwrap();
    request["tasks"][0]["data"]["review"]["binding"]["result_hash"] =
        outreach_canon::digest(&request["tasks"][0]["data"]["result"])
            .unwrap()
            .into();
    let expected = outreach_core::source_notes::bindings::resolve(&request).unwrap();
    assert_eq!(expected["entries"].as_array().unwrap().len(), 1);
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
