use super::*;

fn fixture() -> Result<Value> {
    let mut input = outreach_canon::parse(include_str!(
        "../../../../parity/paper_held_cc_history.json"
    ))?;
    let mut row = outreach_canon::parse(
        r#"{
        "id":"invented-held", "kind":"firstcontact", "state":"held", "revision":2,
        "data":{"reason":"paper-author-already-contacted","excluded_contact_ids":["invented-alden"]}
    }"#,
    )?;
    row["request"]["inputs"] = input["inputs"].clone();
    input["rows"] = vec![row].into();
    Ok(input)
}

fn check_plan(plan: &Value, case: &Value) {
    assert_eq!(array(&plan["to"]), ["alden@example.invalid"]);
    assert_eq!(
        array(&plan["author_emails"]),
        [
            "alden@example.invalid",
            "briar@example.invalid",
            "celyn@example.invalid"
        ]
    );
    if let Some(reason) = case.get("reason") {
        assert_eq!(
            array(&plan["cc"]),
            ["celyn@example.invalid"],
            "{}",
            case["name"]
        );
        assert_eq!(
            array(&plan["excluded_cc"]),
            [object([
                ("email", string("briar@example.invalid")),
                ("name", string("Briar Vale")),
                ("reason", reason.clone())
            ])],
            "{}",
            case["name"]
        );
    } else {
        assert_eq!(
            array(&plan["cc"]),
            ["briar@example.invalid", "celyn@example.invalid"],
            "{}",
            case["name"]
        );
        assert!(plan.get("excluded_cc").is_none());
    }
}

#[test]
fn shared_cc_history_planning() -> Result<()> {
    let fixture = fixture()?;
    for case in array(&fixture["planning"]) {
        let mut input = fixture.clone();
        let contacts = input["tables"]["contacts"]["contacts"]
            .as_array_mut()
            .unwrap();
        if let Some(patch) = case["contact"].as_object() {
            contacts[1].as_object_mut().unwrap().extend(patch.clone());
        }
        if let Some(alias) = case.get("alias") {
            contacts.push(alias.clone());
        }
        if let Some(thread) = case.get("thread") {
            input["tables"]["threads"]["lines"]
                .as_array_mut()
                .unwrap()
                .push(thread.clone());
        }
        let messages = case
            .get("message")
            .map_or_else(|| array(&case["messages"]), std::slice::from_ref);
        if !messages.is_empty() {
            let history = &mut input["rows"][0]["data"]["mailbox_history"];
            history["complete"] = true.into();
            history["messages"] = messages.to_vec().into();
            history["recipient_addresses"] = fixture["recipient_addresses"].clone();
        }
        let edits = plan(&input)?;
        check_plan(&edits[0]["selection"]["converted_firstcontact"], case);
    }
    Ok(())
}

fn held_conversion() -> Result<Value> {
    let mut input = fixture()?;
    let mut reply = outreach_canon::parse(
        r#"{
        "id":"invented-reply", "state":"held", "revision":5,
        "delivery_attempted":false, "has_predecessor":true,
        "data":{"hold_kind":"delivery-terminal","thread_inputs":{"user_decision_ever":true}}
    }"#,
    )?;
    reply["request"]["inputs"]["converted_firstcontact"] =
        plan(&input)?[0]["selection"]["converted_firstcontact"].clone();
    input["rows"][0]["state"] = string("superseded");
    input["rows"][0]["data"]["successor"] = reply["id"].clone();
    input["converted_replies"] = vec![reply].into();
    Ok(input)
}

#[test]
fn shared_cc_history_supersessions() -> Result<()> {
    let fixture = held_conversion()?;
    for case in array(&fixture["holds"]) {
        let mut input = fixture.clone();
        let data = &mut input["converted_replies"][0]["data"];
        data["hold_reason"] = case["hold_reason"].clone();
        if let Some(kind) = case.get("hold_kind") {
            data["hold_kind"] = kind.clone();
        }
        assert!(array(&plan(&input)?).is_empty());
        let edits = supersessions(&input)?;
        if case.get("reason").is_none() {
            assert!(array(&edits).is_empty(), "{}", case["name"]);
            continue;
        }
        assert_eq!(
            edits,
            outreach_canon::parse(
                r#"[{
            "id":"invented-reply", "revision":5, "supersede":{
                "reason":"planned-recipient-history", "affected_addresses":["briar@example.invalid"]
            }
        }]"#
            )?
        );
        let old = &mut input["converted_replies"][0];
        old["state"] = string("superseded");
        old["revision"] = 6.into();
        old["data"]
            .as_object_mut()
            .unwrap()
            .extend(edits[0]["supersede"].as_object().unwrap().clone());
        assert!(array(&supersessions(&input)?).is_empty());
        input["budget"] = 0.into();
        assert!(array(&plan(&input)?).is_empty());
        input["budget"] = 1.into();
        let edits = plan(&input)?;
        let selection = &edits[0]["selection"];
        assert_eq!(selection["carry_from"][0]["id"], "invented-reply");
        assert_eq!(selection["carry_from"][0]["revision"], 6);
        assert_eq!(selection["user_decision_ever"], true);
        check_plan(&selection["converted_firstcontact"], case);
    }
    Ok(())
}

#[test]
fn history_never_overrides_a_to_recipient_or_an_effect_barrier() -> Result<()> {
    let mut input = held_conversion()?;
    input["converted_replies"][0]["data"]["hold_reason"] = input["holds"][0]["hold_reason"].clone();
    assert_eq!(array(&supersessions(&input)?).len(), 1);
    for key in [
        "draft_intent",
        "draft_revision_intent",
        "stale_draft_conflict",
        "draft_receipt",
        "sent_receipt",
        "packet_override",
        "owner_draft_close",
        "send_journal_quarantine",
        "send_journal_retired",
    ] {
        let mut protected = input.clone();
        protected["converted_replies"][0]["data"][key] = Value::Null;
        assert!(array(&supersessions(&protected)?).is_empty(), "{key}");
    }
    for (key, value) in [
        ("delivery_attempted", true),
        ("send_pending", true),
        ("has_predecessor", false),
    ] {
        let mut protected = input.clone();
        protected["converted_replies"][0][key] = value.into();
        assert!(array(&supersessions(&protected)?).is_empty(), "{key}");
    }
    for (key, recipients) in [
        ("to", Value::Null),
        ("to", Value::Array(vec![])),
        ("to", Value::Array(vec![Value::Null])),
        (
            "to",
            Value::Array(vec![string("Briar Vale <briar@example.invalid>")]),
        ),
        (
            "cc",
            Value::Array(vec![string("briar@example.invalid"), Value::Null]),
        ),
    ] {
        let mut malformed = input.clone();
        malformed["converted_replies"][0]["request"]["inputs"]["converted_firstcontact"][key] =
            recipients;
        assert!(array(&supersessions(&malformed)?).is_empty(), "{key}");
    }
    input["converted_replies"][0]["request"]["inputs"]["converted_firstcontact"]["to"] =
        vec![string("BRIAR@example.invalid")].into();
    assert!(array(&supersessions(&input)?).is_empty());
    // A separate address change must not turn the To block into a retry.
    input["tables"]["contacts"]["contacts"][2]["hub"]["undeliverable_addresses"] =
        vec![object([("email", string("celyn@example.invalid"))])].into();
    assert!(array(&supersessions(&input)?).is_empty());
    Ok(())
}
