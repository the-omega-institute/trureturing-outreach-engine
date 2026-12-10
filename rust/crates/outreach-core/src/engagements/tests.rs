use super::*;
use outreach_canon::parse;

fn citation() -> Value {
    parse(r#"{"id":"cit-a","kind":"request","contact_ids":["contact-a"],
      "citing_party":"Synthetic correspondent","citing_work":"Synthetic work","cited_item":"result-a",
      "status":"requested","ball":"us","waiting_since":"2026-12-07","deadline":null,
      "deadline_evidence":null,"evidence":["synthetic:inbound"],"next_action":"Provide address",
      "updated_at":"2026-12-10T00:00:00Z"}"#).unwrap()
}
fn tables(row: Value) -> Value {
    object([
        (
            "contacts",
            object([(
                "contacts",
                Value::Array(vec![object([
                    ("id", string("contact-a")),
                    ("name", string("Synthetic A")),
                    ("email", string("a@example.invalid")),
                ])]),
            )]),
        ),
        (
            "citations",
            object([
                ("schema_version", 1.into()),
                ("citations", Value::Array(vec![row])),
            ]),
        ),
    ])
}
fn now() -> f64 {
    gates::stamp(&string("2026-12-10T12:00:00Z")).unwrap()
}

#[test]
fn absent_and_empty_are_valid_but_present_null_is_not() {
    validate(&object([])).unwrap();
    let mut t = tables(citation());
    validate(&t).unwrap();
    t["citations"]["citations"] = Value::Array(vec![]);
    validate(&t).unwrap();
    t["citations"] = Value::Null;
    assert!(validate(&t).is_err());
}

#[test]
fn duplicate_ids_schema_types_and_required_fields_fail() {
    let mut t = tables(citation());
    t["citations"]["citations"]
        .as_array_mut()
        .unwrap()
        .push(citation());
    assert!(validate(&t).is_err());
    for version in [Value::Bool(true), 2.into(), string("1")] {
        let mut t = tables(citation());
        t["citations"]["schema_version"] = version;
        assert!(validate(&t).is_err());
    }
    for key in [
        "kind",
        "cited_item",
        "waiting_since",
        "deadline",
        "next_action",
        "updated_at",
        "status",
    ] {
        let mut row = citation();
        row.as_object_mut().unwrap().shift_remove(key);
        assert!(validate(&tables(row)).is_err(), "{key}");
    }
}

#[test]
fn enums_contacts_and_date_evidence_are_checked() {
    for (key, value) in [
        ("kind", string("other")),
        ("status", string("sent")),
        ("ball", string("owner")),
        ("contact_ids", Value::Array(vec![string("missing")])),
        ("waiting_since", string("2026-02-29")),
        ("waiting_since", Value::Null),
        ("deadline", string("2026-12-11")),
        ("updated_at", string("bad-date")),
        ("updated_at", string("2026-12-10T00:00:00+01:99")),
        ("evidence", Value::Array(vec![])),
    ] {
        let mut row = citation();
        row[key] = value;
        assert!(validate(&tables(row)).is_err(), "{key}");
    }
    let mut published = citation();
    published["kind"] = string("published");
    published["contact_ids"] = Value::Array(vec![]);
    validate(&tables(published)).unwrap();
}

#[test]
fn deadline_seven_day_boundary_and_waiting_tiebreak() {
    let mut row = citation();
    assert_eq!(urgency(&row, now()).0, 1);
    row["deadline"] = string("2026-12-18");
    assert_eq!(urgency(&row, now()).0, 1);
    row["deadline"] = string("2026-12-17");
    assert_eq!(urgency(&row, now()).0, 0);
    row["deadline"] = string("2026-11-01");
    assert_eq!(urgency(&row, now()).0, 0);
    row["ball"] = string("them");
    assert_eq!(urgency(&row, now()).0, 2);
    let mut older = citation();
    older["waiting_since"] = string("2026-12-06");
    assert!(urgency(&older, now()) < urgency(&citation(), now()));
}

#[test]
fn kind_precedence_only_applies_without_near_deadline() {
    let cite = citation();
    let mut collaboration = cite.clone();
    collaboration.as_object_mut().unwrap().shift_remove("kind");
    collaboration["waiting_since"] = string("2026-11-01");
    assert!(urgency(&cite, now()) < urgency(&collaboration, now()));
    collaboration["deadline"] = string("2026-12-11");
    let mut later = cite;
    later["deadline"] = string("2026-12-12");
    assert!(urgency(&collaboration, now()) < urgency(&later, now()));
}

#[test]
fn owner_and_every_supplied_conversation_scope_must_match() {
    let mut cite = citation();
    cite["thread_id"] = string("thread-a");
    cite["conversation_id"] = string("thread-a");
    let t = tables(cite);
    let mut task = object([
        ("kind", string("reply")),
        ("owner", string("contact-a")),
        (
            "request",
            object([("inputs", object([("thread_id", string("thread-a"))]))]),
        ),
    ]);
    assert_eq!(task_urgency(&task, &t, now()).0, 1);
    task["request"]["inputs"]["thread_id"] = string("other");
    assert_eq!(task_urgency(&task, &t, now()), NEUTRAL);
    task["request"]["inputs"]["thread_id"] = string("thread-a");
    task["owner"] = string("contact-b");
    assert_eq!(task_urgency(&task, &t, now()), NEUTRAL);
    task["owner"] = string("contact-a");
    task["kind"] = string("firstcontact");
    assert_eq!(task_urgency(&task, &t, now()), NEUTRAL);
}

#[test]
fn health_thresholds_and_output_do_not_include_content() {
    let mut row = citation();
    row["waiting_since"] = string("2026-12-08");
    assert!(!overdue(&row, "citations", now()));
    row["waiting_since"] = string("2026-12-07");
    assert!(overdue(&row, "citations", now()));
    assert!(!overdue(&row, "collaborations", now()));
    row["waiting_since"] = string("2026-12-06");
    assert!(overdue(&row, "collaborations", now()));
    let h = health(&tables(row), now());
    assert_eq!(h["counts"]["citations"], 1);
    assert_eq!(
        h["items"][0],
        object([
            ("table", string("citations")),
            ("id", string(public_id(&string("cit-a"))))
        ])
    );
    assert!(!outreach_canon::canonical(&h).unwrap().contains("Synthetic"));
}

#[test]
fn views_escape_cells_and_put_due_rows_first() {
    let mut first = citation();
    first["id"] = string("cit-fresh");
    first["ball"] = string("them");
    let mut due = citation();
    due["citing_work"] = string("A | B\n<script>");
    let mut t = tables(first);
    t["citations"]["citations"]
        .as_array_mut()
        .unwrap()
        .push(due);
    let v = views(&t);
    let text = s(&v["tables/CITATIONS.md"]);
    assert!(text.find("cit-a").unwrap() < text.find("cit-fresh").unwrap());
    assert!(text.contains("A &#124; B<br>&lt;script&gt;"));
    let lines: Vec<_> = text.lines().filter(|l| l.starts_with('|')).collect();
    assert!(
        lines
            .iter()
            .all(|l| l.matches('|').count() == lines[0].matches('|').count())
    );
    assert!(s(&v["tables/COLLABORATIONS.md"]).contains("5 ·"));
}

#[test]
fn upserts_are_idempotent_and_reject_stale_or_erased_provenance() {
    let t = tables(citation());
    let changes = object([("citations", Value::Array(vec![citation()]))]);
    assert_eq!(patch(&t, &changes).unwrap(), t);
    let mut bad = citation();
    bad["updated_at"] = string("2026-12-01");
    assert!(patch(&t, &object([("citations", Value::Array(vec![bad]))])).is_err());
    let mut bad = citation();
    bad["evidence"] = Value::Array(vec![string("different")]);
    assert!(patch(&t, &object([("citations", Value::Array(vec![bad]))])).is_err());
    let mut changes = changes;
    changes["collaborations"] = Value::Array(vec![object([])]);
    assert!(patch(&t, &changes).is_err());
    assert_eq!(t, tables(citation()));
}

#[test]
fn reconciliation_binds_every_upsert_to_the_actual_incoming_reference() {
    let changes = object([("citations", Value::Array(vec![citation()]))]);
    assert!(sourced_patch(&object([]), &changes, &Value::Array(vec![])).is_err());
    assert!(
        sourced_patch(
            &object([]),
            &changes,
            &Value::Array(vec![string("unrelated")])
        )
        .is_err()
    );
    assert!(
        sourced_patch(
            &object([]),
            &changes,
            &Value::Array(vec![Value::Null, string("synthetic:inbound")])
        )
        .is_ok()
    );
}

#[test]
fn ids_are_bounded_and_public_health_uses_only_stable_hashes() {
    for id in [
        "cit-",
        "cite-a",
        "cit-A",
        "cit-a_b",
        "cit-a\n",
        &format!("cit-{}", "a".repeat(81)),
    ] {
        let mut row = citation();
        row["id"] = string(id);
        assert!(validate(&tables(row)).is_err());
    }
    let row = citation();
    let id = public_id(&row["id"]);
    assert_eq!(id.len(), 16);
    let h = health(&tables(row), now());
    assert_eq!(s(&h["items"][0]["id"]), id);
    assert!(!outreach_canon::canonical(&h).unwrap().contains("cit-a"));
}

#[test]
fn invalid_register_is_neutral_for_scheduling_and_a_fixed_health_error() {
    let mut row = citation();
    row["deadline"] = string("2026-12-11");
    let t = tables(row);
    let task = object([("kind", string("reply")), ("owner", string("contact-a"))]);
    assert!(validate(&t).is_err());
    assert_eq!(task_urgency(&task, &t, now()), NEUTRAL);
    let h = health(&t, now());
    assert_eq!(h["error"], ERROR);
    assert_eq!(h["error_count"], 1);
    assert!(array(&h["items"]).is_empty());
    assert!(!outreach_canon::canonical(&h).unwrap().contains("cit-a"));
}

#[test]
fn alias_and_newly_merged_owner_ids_resolve_through_registry_people() {
    let mut row = citation();
    row["contact_ids"] = vec![string("contact-b")].into();
    row["conversation_id"] = string("thread-b");
    let mut t = tables(row);
    t["contacts"]["contacts"] = parse(
        r#"[
        {"id":"contact-a","name":"Synthetic A","email":"a@example.invalid"},
        {"id":"contact-b","name":"Synthetic B","email":"b@example.invalid",
         "relationship":{"alias_of":"a@example.invalid"}}]"#,
    )
    .unwrap();
    let mut task = parse(
        r#"{"kind":"reply","owner":"contact-a",
        "request":{"inputs":{"thread_id":"thread-b"}}}"#,
    )
    .unwrap();
    validate(&t).unwrap();
    assert_eq!(task_urgency(&task, &t, now()).0, 1);
    // An old task owner also resolves after a merge.
    task["owner"] = string("contact-b");
    assert_eq!(task_urgency(&task, &t, now()).0, 1);
    task["request"]["inputs"]["thread_id"] = string("other");
    assert_eq!(task_urgency(&task, &t, now()), NEUTRAL);
}

#[test]
fn deferred_reply_turn_precedes_urgency_inside_admission_classes() {
    let rows = parse(
        r#"[
        {"id":"ordinary","kind":"reply","state":"queued","request":{"inputs":{}},
         "engagement_urgency":[2,0,0,0]},
        {"id":"due","kind":"reply","state":"queued","request":{"inputs":{}},
         "engagement_urgency":[0,0,0,0]}]"#,
    )
    .unwrap();
    let deferred = BTreeMap::from([("ordinary".to_owned(), 0)]);
    assert_eq!(queued_order(array(&rows))[0]["id"], "due");
    assert_eq!(
        queued_order_deferred(array(&rows), &deferred)[0]["id"],
        "ordinary"
    );
    for enabled in [false, true] {
        let config = object([(
            "sandbox_pool",
            object([("prioritize_correspondence_notes", enabled.into())]),
        )]);
        let order = crate::admission::dispatch_order(
            array(&rows),
            &config,
            &BTreeSet::new(),
            &deferred,
            &BTreeSet::new(),
        );
        assert_eq!(order[0]["id"], "ordinary");
    }
}

#[test]
fn snapshot_renderer_uses_latest_utc_update_including_date_only_updates() {
    let mut row = citation();
    row["updated_at"] = string("2026-12-08");
    let first = views(&tables(row.clone()));
    assert!(!s(&first["tables/CITATIONS.md"]).contains("| 逾期／临近截止 |"));
    row["updated_at"] = string("2026-12-11T00:30:00+02:00");
    let second = views(&tables(row.clone()));
    assert!(s(&second["tables/CITATIONS.md"]).contains("| 逾期／临近截止 |"));
    row["updated_at"] = string("2026-12-10");
    assert_eq!(
        views(&tables(row))["tables/CITATIONS.md"],
        second["tables/CITATIONS.md"]
            .as_str()
            .unwrap()
            .replace("2026-12-11T00:30:00+02:00", "2026-12-10")
    );
}
