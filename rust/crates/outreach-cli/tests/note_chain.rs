//! The same Python-first expectations run through the real bounded native CLI.
use outreach_canon::{Value, canonical, parse};
use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn python_first_note_chain_scenarios() {
    let cases =
        parse(include_str!("../../../../scenarios/note-chain.json")).expect("synthetic cases");
    for case in cases.as_array().expect("cases") {
        let mut child = Command::new(env!("CARGO_BIN_EXE_outreach-note-chain"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("native CLI");
        child
            .stdin
            .take()
            .expect("stdin")
            .write_all(
                canonical(&case["input"])
                    .expect("canonical input")
                    .as_bytes(),
            )
            .expect("write");
        let output = child.wait_with_output().expect("output");
        assert!(
            output.status.success(),
            "{}: {}",
            case["id"],
            String::from_utf8_lossy(&output.stderr)
        );
        let value = parse(std::str::from_utf8(&output.stdout).expect("UTF-8")).expect("response");
        let expected = &case["expected"];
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
            let actual = if value["effect"].is_null() {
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
        if case["id"] == "predecessor-collected" {
            assert_eq!(
                value["edits"][0]["data"]["mathesis_delivery"]["envelope"]["metadata"]["previous_version"],
                1
            );
        }
    }
}
