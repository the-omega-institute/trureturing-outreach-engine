use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{
    collections::VecDeque,
    io::Write,
    process::{Command, Stdio},
};
#[derive(Default)]
struct Fake {
    responses: VecDeque<Value>,
    calls: Vec<Value>,
}
impl HttpTransport for Fake {
    fn execute(&mut self, r: HttpRequest) -> Result<HttpResponse, TransportError> {
        let headers: BTreeMap<_, _> = r
            .headers
            .iter()
            .filter(|(k, _)| !k.eq_ignore_ascii_case("authorization"))
            .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
            .collect();
        let body = r
            .body
            .as_ref()
            .map(|b| {
                if headers
                    .get("content-type")
                    .is_some_and(|s| s == "text/plain")
                {
                    oracle(object([
                        ("mime_only", true.into()),
                        (
                            "raw",
                            STANDARD
                                .encode(STANDARD.decode(b).expect("MIME base64"))
                                .into(),
                        ),
                    ]))
                } else {
                    outreach_canon::parse(std::str::from_utf8(b).unwrap_or(""))
                        .unwrap_or_else(|_| object([("bytes", STANDARD.encode(b).into())]))
                }
            })
            .unwrap_or(Value::Null);
        let mut h = object([]);
        for (k, v) in headers {
            h[&k] = v.into();
        }
        self.calls.push(object([
            ("url", r.url.into()),
            ("method", r.method.into()),
            ("headers", h),
            ("body", body),
            ("timeout", r.timeout_seconds.into()),
        ]));
        let v = self.responses.pop_front().expect("Unexpected HTTP request");
        if v["error"] == "timeout" {
            return Err(TransportError::Timeout);
        }
        if v["error"] == "connection" {
            return Err(TransportError::Connection);
        }
        let body = if v.get("raw").is_some() {
            STANDARD.decode(s(&v["raw"])).expect("raw response")
        } else {
            json(v.get("body").unwrap_or(&object([]))).expect("response JSON")
        };
        Ok(HttpResponse {
            status: v["status"].as_u64().unwrap_or(200) as u16,
            headers: v["headers"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| (k.clone(), s(v).to_owned()))
                .collect(),
            body,
        })
    }
}
struct Credential;
impl Credentials for Credential {
    fn access_token(&mut self) -> StageResult<String> {
        Ok("synthetic-placeholder".into())
    }
}
#[derive(Default)]
struct Time {
    sleeps: Vec<u64>,
    defer: bool,
}
impl Runtime for Time {
    fn now(&mut self) -> f64 {
        2_000_000_000.
    }
    fn sleep(&mut self, s: u64) {
        self.sleeps.push(s);
    }
    fn random_byte(&mut self) -> StageResult<u8> {
        Ok(0)
    }
    fn before_next_page(&mut self) -> bool {
        !self.defer
    }
}
fn oracle(case: Value) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/python_oracle.py");
    let mut child = Command::new("python3.12")
        .arg(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("Python 3.12");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(&json(&case).expect("JSON"))
        .expect("write oracle");
    let out = child.wait_with_output().expect("oracle");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    outreach_canon::parse(std::str::from_utf8(&out.stdout).expect("UTF8")).expect("oracle JSON")
}
fn parsed(raw: &str) -> Value {
    outreach_canon::parse(raw).expect("synthetic JSON")
}
fn response(v: Value) -> Value {
    object([("body", v)])
}
fn page(rows: Vec<Value>) -> Value {
    response(object([("value", rows.into())]))
}
fn box_with(rows: Vec<Value>) -> GraphMailbox<Fake, Credential, Time> {
    GraphMailbox::new(
        Graph::new(
            Fake {
                responses: rows.into(),
                calls: vec![],
            },
            Credential,
            Time::default(),
        ),
        parsed(r#"{"account":"sender@example.invalid","reconciled":true}"#),
    )
    .expect("adapter")
}
fn packet() -> Value {
    parsed(include_str!(
        "../../../../../managed/tests/fixtures/letter.json"
    ))
}
fn message(p: &Value) -> Value {
    let recipient = |a: &Value| object([("emailAddress", object([("address", a.clone())]))]);
    object([
        ("id", "draft /+".into()),
        ("internetMessageId", "<synthetic@example.invalid>".into()),
        ("conversationId", "thread".into()),
        ("createdDateTime", "2033-05-18T03:33:20Z".into()),
        ("sentDateTime", "2033-05-18T03:33:21Z".into()),
        ("isDraft", true.into()),
        ("from", recipient(&p["sender"])),
        (
            "toRecipients",
            array(&p["to"])
                .iter()
                .map(recipient)
                .collect::<Vec<_>>()
                .into(),
        ),
        (
            "ccRecipients",
            array(&p["cc"])
                .iter()
                .map(recipient)
                .collect::<Vec<_>>()
                .into(),
        ),
        ("subject", p["subject"].clone()),
        (
            "body",
            object([
                ("contentType", "text".into()),
                ("content", p["body"].clone()),
            ]),
        ),
        (
            "internetMessageHeaders",
            vec![object([
                ("name", "X-Outreach-Attempt".into()),
                ("value", "stable-attempt".into()),
            ])]
            .into(),
        ),
    ])
}
fn attachment(p: &Value) -> Value {
    let a = &p["attachments"][0];
    object([
        ("id", "file /+".into()),
        ("@odata.type", FILE_ATTACHMENT.into()),
        ("name", a["name"].clone()),
        ("contentType", a["media_type"].clone()),
        ("contentBytes", a["content_b64"].clone()),
        ("isInline", false.into()),
    ])
}
fn parity(
    op: &str,
    args: Vec<Value>,
    responses: Vec<Value>,
    run: impl FnOnce(&mut GraphMailbox<Fake, Credential, Time>) -> StageResult<Value>,
) {
    let expected = oracle(object([
        ("op", op.into()),
        ("args", args.into()),
        ("responses", responses.clone().into()),
    ]));
    let mut b = box_with(responses);
    let result = run(&mut b);
    let (transport, _, time) = b.into_graph().into_parts();
    let mut actual = object([
        ("calls", transport.calls.into()),
        (
            "sleeps",
            time.sleeps
                .into_iter()
                .map(Value::from)
                .collect::<Vec<_>>()
                .into(),
        ),
    ]);
    match result {
        Ok(v) => actual["result"] = v,
        Err(e) => actual["error"] = e.summary["type"].clone(),
    };
    assert_eq!(actual, expected, "Python parity: {op}");
}
#[test]
fn python_parity_exact_query_encoding_paging_and_identity() {
    parity(
        "verify_owner",
        vec![],
        vec![response(parsed(r#"{"mail":"SENDER@example.invalid"}"#))],
        |b| Ok(b.owner()?.into()),
    );
    parity("messages",vec!["inbox".into(),object([("$filter","receivedDateTime ge 2026-11-01T00:00:00Z and receivedDateTime le 2026-11-02T00:00:00Z".into())])],vec![response(object([("value",vec![parsed(r#"{"id":"one"}"#)].into()),("@odata.nextLink",format!("{BASE}/me/mailFolders/inbox/messages?$skiptoken=x%2By").into())])),page(vec![])],|b|Ok(b.messages("inbox",&[("$filter","receivedDateTime ge 2026-11-01T00:00:00Z and receivedDateTime le 2026-11-02T00:00:00Z".into())],false)?.into()));
    parity(
        "sent_events_page",
        vec!["2026-11-01T00:00:00Z".into(), "2026-11-02T00:00:00Z".into()],
        vec![page(vec![])],
        |b| {
            let p = sent_events::Mailbox::sent_events_page(
                b,
                "2026-11-01T00:00:00Z",
                "2026-11-02T00:00:00Z",
                &Value::Null,
            )?;
            Ok(vec![Value::Array(p.messages), p.next_link].into())
        },
    );
    parity(
        "conversation_messages",
        vec!["quote ' /+".into()],
        vec![page(vec![])],
        |b| Ok(b.conversation("quote ' /+")?.into()),
    );
    parity(
        "sent_message_by_internet_id",
        vec!["<a'b@example.invalid>".into()],
        vec![page(vec![])],
        |b| intake::Mailbox::read(b, intake::Read::SentById("<a'b@example.invalid>".into())),
    );
    parity(
        "recipient_history",
        vec!["author@example.invalid".into()],
        vec![page(vec![]), page(vec![]), page(vec![])],
        |b| b.history("author@example.invalid", false),
    );
    parity(
        "_read_sent_subjects",
        vec![
            2_000_000_000_000_000_i64.into(),
            2_000_000_100_000_000_i64.into(),
        ],
        vec![page(vec![])],
        |b| {
            intake::Mailbox::read(
                b,
                intake::Read::SentSubjects {
                    start: 2_000_000_000_000_000,
                    end: 2_000_000_100_000_000,
                    incremental: false,
                },
            )
        },
    );
}
#[test]
fn python_parity_matching_and_readback() {
    let p = packet();
    let m = message(&p);
    let a = attachment(&p);
    parity(
        "matches",
        vec![m.clone(), p.clone()],
        vec![page(vec![a.clone()])],
        |b| Ok(b.matches(&m, &p, false)?.into()),
    );
    let mut edited = m.clone();
    edited["body"]["content"] = "Web edited by owner".into();
    parity(
        "own_draft",
        vec![edited.clone(), p.clone(), "stable-attempt".into()],
        vec![response(parsed(r#"{"mail":"sender@example.invalid"}"#))],
        |b| b.own(&edited, &p, "stable-attempt").map(|()| Value::Null),
    );
    let mut sent = m.clone();
    sent["isDraft"] = false.into();
    let responses = vec![
        page(vec![object([("id", m["id"].clone())])]),
        response(sent.clone()),
        page(vec![a]),
    ];
    parity(
        "lookup",
        vec![p.clone(), "stable-attempt".into()],
        responses,
        |b| {
            delivery::Mailbox::observe(
                b,
                delivery::MailboxRead::Lookup {
                    packet: p,
                    key: "stable-attempt".into(),
                },
            )
        },
    );
}
#[test]
fn python_parity_create_draft_json_and_mime() {
    let p = packet();
    let m = message(&p);
    let a = attachment(&p);
    parity(
        "create_draft",
        vec![p.clone(), "stable-attempt".into()],
        vec![
            page(vec![]),
            response(object([("id", m["id"].clone())])),
            response(m),
            page(vec![a]),
        ],
        |b| b.create(&p, "stable-attempt", None),
    );
    let mut p = packet();
    p["kind"] = "reply".into();
    p["thread_id"] = "thread".into();
    p["latest_inbound_message_id"] = "<inbound@example.invalid>".into();
    let mut source = message(&p);
    source["id"] = "incoming".into();
    source["internetMessageId"] = p["latest_inbound_message_id"].clone();
    source["isDraft"] = false.into();
    source["from"]["emailAddress"]["address"] = p["to"][0].clone();
    source["internetMessageHeaders"] = Value::Array(vec![]);
    let m = message(&p);
    let a = attachment(&p);
    parity(
        "create_draft",
        vec![p.clone(), "stable-attempt".into()],
        vec![
            page(vec![source.clone()]),
            response(source),
            response(object([("id", m["id"].clone())])),
            response(m),
            page(vec![a]),
        ],
        |b| b.create(&p, "stable-attempt", None),
    );
}
struct Refuse {
    called: usize,
}
impl delivery::SendBoundary for Refuse {
    fn before_send(&mut self, _: &str) -> StageResult<()> {
        self.called += 1;
        Err(error("GateError", "Reviewed version changed"))
    }
}
#[test]
fn refused_reviewed_version_and_owner_route_never_reach_send() {
    let p = packet();
    let m = message(&p);
    let a = attachment(&p);
    let mut b = box_with(vec![
        page(vec![]),
        response(object([("id", m["id"].clone())])),
        response(m),
        page(vec![a]),
    ]);
    let mut boundary = Refuse { called: 0 };
    assert!(
        b.submit_reviewed(&p, "stable-attempt", &mut boundary)
            .is_err()
    );
    assert_eq!(boundary.called, 1);
    assert!(
        b.graph
            .transport
            .calls
            .iter()
            .all(|c| !s(&c["url"]).ends_with("/send"))
    );
    for field in ["routing", "user_decision_ever"] {
        let mut p = p.clone();
        if field == "routing" {
            p["routing"] = object([("mail", "owner".into())]);
        } else {
            p[field] = true.into();
        }
        let mut b = box_with(vec![]);
        assert!(
            b.submit_reviewed(&p, "stable-attempt", &mut boundary)
                .is_err()
        );
        assert!(b.graph.transport.calls.is_empty());
    }
}
#[test]
fn successful_send_is_single_call_and_only_lookup_returns_verified_receipt() {
    struct Allow;
    impl delivery::SendBoundary for Allow {
        fn before_send(&mut self, _: &str) -> StageResult<()> {
            Ok(())
        }
    }
    let p = packet();
    let m = message(&p);
    let a = attachment(&p);
    let mut b = box_with(vec![
        page(vec![]),
        response(object([("id", m["id"].clone())])),
        response(m),
        page(vec![a]),
        response(object([])),
    ]);
    let accepted = b
        .submit_reviewed(&p, "stable-attempt", &mut Allow)
        .expect("acceptance");
    assert!(accepted.get("evidence_ref").is_none());
    assert!(accepted.get("content_hash").is_none());
    assert_eq!(
        b.graph
            .transport
            .calls
            .iter()
            .filter(|c| s(&c["url"]).ends_with("/send"))
            .count(),
        1
    );
    assert!(
        s(&b.graph.transport.calls.last().expect("send")["url"]).contains("draft%20%2F%2B/send")
    );
}
#[test]
fn retry_policy_does_not_repeat_writes_or_429_and_secrets_are_not_echoed() {
    for (method, status, count) in [("GET", 503, 3), ("GET", 429, 1), ("POST", 503, 1)] {
        let mut b = box_with(vec![
            object([
                ("status", status.into()),
                ("headers", object([("Retry-After", "19".into())]))
            ]);
            count
        ]);
        let e = b
            .graph
            .request("/me/messages", method, None)
            .expect_err("HTTP error");
        assert_eq!(b.graph.transport.calls.len(), count);
        assert_eq!(e.summary["retry_after"], 19);
        assert!(
            !String::from_utf8(json(&e.summary).expect("error JSON"))
                .expect("UTF8")
                .contains("synthetic-placeholder")
        );
        if count == 3 {
            assert_eq!(b.graph.runtime.sleeps, vec![2, 4]);
        } else {
            assert!(b.graph.runtime.sleeps.is_empty());
        }
    }
    let mut b = box_with(vec![object([("error", "timeout".into())]); 3]);
    assert!(b.graph.request("/me/messages", "GET", None).is_err());
    assert_eq!(b.graph.runtime.sleeps, vec![2, 4]);
}
#[test]
fn hostile_next_links_and_sent_folder_changes_are_rejected() {
    for link in [
        "https://evil.example/messages",
        "https://graph.microsoft.com/v1.0/me/mailFolders/inbox/messages?x=1",
    ] {
        let mut b = box_with(vec![response(object([
            ("value", Value::Array(vec![])),
            ("@odata.nextLink", link.into()),
        ]))]);
        assert!(sent_events::Mailbox::sent_events_page(&mut b, "a", "b", &Value::Null).is_err());
        assert_eq!(b.graph.transport.calls.len(), 1);
    }
    let mut b = box_with(vec![]);
    assert!(
        sent_events::Mailbox::sent_events_page(&mut b, "a", "b", &"https://evil.example/".into())
            .is_err()
    );
    assert!(b.graph.transport.calls.is_empty());
}
#[test]
fn changed_attachment_bytes_and_to_cc_swap_cannot_match() {
    let mut p = packet();
    p["cc"] = vec!["cc@example.invalid"].into();
    let m = message(&p);
    let mut a = attachment(&p);
    a["contentBytes"] = STANDARD.encode(b"tampered").into();
    let mut b = box_with(vec![page(vec![a])]);
    assert!(!b.matches(&m, &p, true).expect("compare"));
    let mut m = m;
    m["toRecipients"] = m["ccRecipients"].clone();
    m["ccRecipients"] = vec![object([(
        "emailAddress",
        object([("address", p["to"][0].clone())]),
    )])]
    .into();
    let mut b = box_with(vec![]);
    assert!(!b.matches(&m, &p, true).expect("compare"));
}

#[test]
fn actual_core_send_checkpoint_refusal_prevents_http_send() {
    use outreach_core::{
        Environment,
        ingest::Replay,
        mathesis_delivery::{DeliveryServices, LinkIntent, SourceFile},
        persistence::{Ledger, Persisted, SavedSnapshot},
    };
    struct Saver {
        refused: bool,
        saved: usize,
    }
    impl DeliveryServices for Saver {
        fn ledger_tag(&self) -> &str {
            "synthetic"
        }
        fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
            if array(&tables["events"]["rows"])
                .last()
                .is_some_and(|e| e["action"] == "send-call")
            {
                self.refused = true;
                return Err(error("GateError", "Reviewed version checkpoint refused"));
            }
            self.saved += 1;
            Ok(SavedSnapshot {
                generation: self.saved as u64,
                digest: outreach_canon::digest(tables)?,
            })
        }
        fn save(&mut self, _: &Value) -> StageResult<()> {
            Ok(())
        }
        fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
            panic!("No artifacts expected")
        }
        fn allow(&mut self, _: &str, _: &str) -> bool {
            true
        }
        fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
            panic!("No publication expected")
        }
    }
    struct Registry;
    impl delivery::MailRegistry for Registry {
        fn register(&mut self, _: &Value) -> StageResult<Option<Value>> {
            Ok(None)
        }
    }
    let case = parsed(include_str!(
        "../../../../../scenarios/cases/delivery-test_automation-AutomationTests-test_non_home_domain_with_similar_suffix_still_auto_sends-1.json"
    ));
    let mut tables = object([]);
    for (path, encoded) in case["initial_files"].as_object().expect("synthetic files") {
        let name = path.trim_start_matches("tables/").trim_end_matches(".json");
        let raw = STANDARD.decode(s(encoded)).expect("fixture");
        tables[name] = parsed(std::str::from_utf8(&raw).expect("UTF8"));
    }
    let workflow = |_: &str| Ok(case["workflow"].clone());
    let env = Environment {
        config: case["config"].clone(),
        tables,
        workflow: &workflow,
    };
    let resource = |_: &Value| panic!("No resource expected");
    let mut replay = Replay::new(
        case["initial_rows"].clone(),
        1,
        case["now"].as_f64().expect("now"),
        &env,
        &resource,
    );
    let p = case["initial_rows"]["tasks"]["rows"][0]["data"]["result"]["packet"].clone();
    let mut source = message(&p);
    source["id"] = "source".into();
    source["internetMessageId"] = p["latest_inbound_message_id"].clone();
    source["conversationId"] = p["thread_id"].clone();
    source["isDraft"] = false.into();
    source["from"]["emailAddress"]["address"] = p["to"][0].clone();
    source["toRecipients"] = vec![object([(
        "emailAddress",
        object([("address", p["sender"].clone())]),
    )])]
    .into();
    source["receivedDateTime"] = "2033-05-18T03:30:00Z".into();
    let mut m = message(&p);
    m["conversationId"] = p["thread_id"].clone();
    let a = attachment(&p);
    // Preflight owner+thread; draft guard; reply source+MIME; exact draft readback.
    let mut b = box_with(vec![
        response(object([("mail", p["sender"].clone())])),
        page(vec![source.clone()]),
        page(vec![]),
        page(vec![source.clone()]),
        response(source),
        response(object([("id", m["id"].clone())])),
        response(m),
        page(vec![a]),
    ]);
    let mut ledger = Ledger::new(Saver {
        refused: false,
        saved: 0,
    });
    delivery::advance(
        &mut replay,
        &mut b,
        &mut Registry,
        &mut ledger,
        &delivery::Options {
            queue_now: 2_000_000_000.,
            ..Default::default()
        },
    )
    .expect("stage handles refusal");
    assert!(
        ledger.services().refused,
        "Actual core SendBoundary must be reached"
    );
    assert!(
        b.graph
            .transport
            .calls
            .iter()
            .all(|c| !s(&c["url"]).ends_with("/send"))
    );
    assert!(
        !array(&replay.tables["tasks"]["rows"])
            .iter()
            .any(|r| r["state"] == "completed")
    );
}

#[test]
fn upload_sessions_resume_lost_chunks_without_bearer_and_require_exact_ranges() {
    let raw = vec![b'a'; 5 * 1024 * 1024];
    let a = object([
        ("name", "large.pdf".into()),
        ("media_type", "application/pdf".into()),
    ]);
    let chunk = 12 * 320 * 1024;
    let session = response(object([(
        "uploadUrl",
        "https://outlook.office.com/upload?session=synthetic".into(),
    )]));
    let mut b = box_with(vec![
        session.clone(),
        object([("status", 429.into())]),
        response(object([(
            "nextExpectedRanges",
            vec![format!("{chunk}-")].into(),
        )])),
        object([("status", 201.into())]),
    ]);
    b.upload_attachment("draft /+", &a, &raw)
        .expect("resumed upload");
    assert_eq!(b.graph.runtime.sleeps, vec![1]);
    let calls = &b.graph.transport.calls;
    assert_eq!(calls[0]["body"]["AttachmentItem"]["name"], "large.pdf");
    assert!(s(&calls[0]["url"]).contains("draft%20%2F%2B/attachments/createUploadSession"));
    assert_eq!(
        calls.iter().map(|c| s(&c["method"])).collect::<Vec<_>>(),
        vec!["POST", "PUT", "GET", "PUT"]
    );
    assert_eq!(
        calls[3]["headers"]["content-range"],
        format!("bytes {chunk}-{}/{}", raw.len() - 1, raw.len())
    );
    for c in &calls[1..] {
        assert!(c["headers"].get("authorization").is_none());
        assert!(c["headers"].get("prefer").is_none());
    }
    let mut b = box_with(vec![
        session.clone(),
        response(object([("nextExpectedRanges", vec!["1-"].into())])),
    ]);
    assert!(b.upload_attachment("draft", &a, &raw).is_err());
    let raw = vec![b'a'; THRESHOLD];
    let mut b = box_with(vec![
        session,
        object([("error", "connection".into())]),
        object([("status", 410.into())]),
    ]);
    b.upload_attachment("draft", &a, &raw)
        .expect("lost final response uses later draft readback");
    assert_eq!(b.graph.transport.calls.len(), 3);
}
#[test]
fn large_attachment_readback_compares_bytes_and_total_limit_is_enforced() {
    let raw = vec![b'a'; THRESHOLD];
    let mut p = packet();
    p["attachments"][0]["content_b64"] = STANDARD.encode(&raw).into();
    let m = message(&p);
    let mut a = attachment(&p);
    a.as_object_mut()
        .expect("attachment")
        .shift_remove("contentBytes");
    a["size"] = (raw.len() + 161).into();
    let mut b = box_with(vec![
        page(vec![a.clone()]),
        object([("raw", STANDARD.encode(&raw).into())]),
    ]);
    assert!(b.matches(&m, &p, true).expect("exact large bytes"));
    assert!(
        s(&b.graph.transport.calls[0]["url"])
            .ends_with("?$top=100&$select=id,name,size,contentType,isInline")
    );
    assert!(s(&b.graph.transport.calls[1]["url"]).contains("file%20%2F%2B/$value"));
    let mut b = box_with(vec![
        page(vec![a]),
        object([("raw", STANDARD.encode(b"changed").into())]),
    ]);
    assert!(!b.matches(&m, &p, true).expect("changed bytes"));
    b.settings["max_total_attachment_bytes"] = 1.into();
    assert!(b.create(&p, "stable", None).is_err());
}
#[test]
fn draft_scan_failure_is_shared_only_until_next_tick_and_page_limit_is_bounded() {
    let mut b = box_with(vec![object([("status", 403.into())])]);
    assert!(b.reply_drafts().is_err());
    assert!(b.reply_drafts().is_err());
    assert_eq!(b.graph.transport.calls.len(), 1);
    b.begin_history_tick();
    b.graph.transport.responses.push_back(page(vec![]));
    assert!(b.reply_drafts().expect("fresh tick").is_empty());
    let repeated = response(object([
        ("value", Value::Array(vec![])),
        (
            "@odata.nextLink",
            format!("{BASE}/me/mailFolders/drafts/messages?$skiptoken=x").into(),
        ),
    ]));
    let mut b = box_with(vec![repeated; 200]);
    assert!(
        b.graph
            .pages("/me/mailFolders/drafts/messages?$top=100")
            .is_err()
    );
    assert_eq!(b.graph.transport.calls.len(), 200);
}

#[test]
fn preflight_reply_all_and_explicit_recipient_exceptions_match_python() {
    for (body, remove_sender) in [
        ("Please copy added@example.invalid", false),
        ("Please reply to added@example.invalid", true),
        ("Please do not reply to added@example.invalid", true),
        (
            "Earlier. Please reply to added@example.invalid and never call.",
            true,
        ),
        ("Forward it to me at added@example.invalid", true),
    ] {
        let mut p = packet();
        p["kind"] = "reply".into();
        p["thread_id"] = "thread".into();
        p["latest_inbound_message_id"] = "<inbound>".into();
        p["cc"] = vec!["cc@example.invalid", "added@example.invalid"].into();
        let mut latest = message(&p);
        latest["id"] = "inbound".into();
        latest["internetMessageId"] = "<inbound>".into();
        latest["isDraft"] = false.into();
        latest["from"]["emailAddress"]["address"] = "author@example.invalid".into();
        latest["toRecipients"] = vec![object([(
            "emailAddress",
            object([("address", p["sender"].clone())]),
        )])]
        .into();
        latest["ccRecipients"] = vec![object([(
            "emailAddress",
            object([("address", "cc@example.invalid".into())]),
        )])]
        .into();
        latest["body"] = object([("contentType", "text".into()), ("content", body.into())]);
        latest["receivedDateTime"] = "2033-05-18T03:00:00Z".into();
        if remove_sender {
            p["to"] = vec!["added@example.invalid"].into();
            p["cc"] = vec!["cc@example.invalid"].into();
        }
        let request = object([("inputs", object([]))]);
        parity(
            "preflight",
            vec![p.clone(), request.clone()],
            vec![
                response(object([("mail", p["sender"].clone())])),
                page(vec![latest]),
            ],
            |b| b.preflight(&p, &request, None),
        );
    }
}
#[test]
fn genuine_inbound_thread_index_matches_python_and_long_values_stay_raw() {
    let mut parent = vec![1, 1, 0xdc, 0x4a, 0, 0];
    parent.extend(0_u8..16);
    parent.extend([0_u8; 50]);
    let now = 2_000_000_000.;
    let child = crate::mime::child_index(&STANDARD.encode(&parent), now, 0).expect("index");
    let bytes = STANDARD.decode(&child).expect("child");
    assert_eq!(&bytes[..parent.len()], parent);
    assert_eq!(bytes.len(), parent.len() + 5);
    let mut p = packet();
    p["kind"] = "reply".into();
    p["latest_inbound_message_id"] = "<inbound>".into();
    p["body"] = format!("{}\n\n", s(&p["body"])).into();
    let source = object([(
        "internetMessageHeaders",
        vec![
            object([
                ("name", "Thread-Index".into()),
                ("value", STANDARD.encode(parent).into()),
            ]),
            object([
                ("name", "Thread-Topic".into()),
                ("value", "Original topic".into()),
            ]),
        ]
        .into(),
    )]);
    let mime = crate::mime::reply(&p, "stable-attempt", &source, &[], now, 0).expect("MIME");
    assert!(String::from_utf8_lossy(&mime).contains(&format!("Thread-Index: {child}\r\n")));
    let decoded = oracle(object([
        ("mime_only", true.into()),
        ("raw", STANDARD.encode(mime).into()),
    ]));
    assert_eq!(decoded["mime"]["thread-index"], child);
    assert_eq!(decoded["body"], p["body"]);
    assert!(crate::mime::child_index("invalid!", now, 0).is_none());
}
