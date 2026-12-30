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
    at: Option<f64>,
    sleeps: Vec<u64>,
    defer: bool,
    random_error: Option<Value>,
}
impl Runtime for Time {
    fn now(&mut self) -> f64 {
        self.at.unwrap_or(2_000_000_000.)
    }
    fn sleep(&mut self, s: u64) {
        self.sleeps.push(s);
    }
    fn random_byte(&mut self) -> StageResult<u8> {
        self.random_error
            .clone()
            .map_or(Ok(0), |summary| Err(StageError { summary }))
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
fn html_source(mut source: Value) -> Value {
    let text = s(&source["body"]["content"]);
    source["body"] = object([
        ("contentType", "html".into()),
        (
            "content",
            crate::presentation::render_body(text, crate::presentation::DEFAULT_HTML_STYLE)
                .expect("HTML")
                .into(),
        ),
    ]);
    source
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
    let kwargs = if op == "create_draft" {
        object([("quote_source", false.into())])
    } else {
        object([])
    };
    parity_with_kwargs(op, args, kwargs, responses, run);
}
fn parity_with_kwargs(
    op: &str,
    args: Vec<Value>,
    kwargs: Value,
    responses: Vec<Value>,
    run: impl FnOnce(&mut GraphMailbox<Fake, Credential, Time>) -> StageResult<Value>,
) {
    parity_with_settings(op, args, kwargs, responses, box_with(vec![]).settings, run);
}
fn parity_with_settings(
    op: &str,
    args: Vec<Value>,
    kwargs: Value,
    responses: Vec<Value>,
    settings: Value,
    run: impl FnOnce(&mut GraphMailbox<Fake, Credential, Time>) -> StageResult<Value>,
) {
    let expected = oracle(object([
        ("op", op.into()),
        ("args", args.into()),
        ("kwargs", kwargs),
        ("responses", responses.clone().into()),
        ("settings", settings.clone()),
    ]));
    let mut b = box_with(responses);
    b.settings = settings;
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
fn python_parity_owner_key_outside_batch_and_failed_batch_use_individual_lookup() {
    for failed in [false, true] {
        let p = packet();
        let mut sent = message(&p);
        sent["isDraft"] = false.into();
        let attempts = vec![object([
            (
                "key",
                (if failed {
                    "stable-attempt".to_owned()
                } else {
                    "a".repeat(64)
                })
                .into(),
            ),
            ("started", 2_000_000_000.0.into()),
        ])];
        let first = if failed {
            object([("status", 400.into()), ("json", object([]))])
        } else {
            page(vec![])
        };
        parity(
            "batch_then_lookup",
            vec![attempts.clone().into(), p.clone(), "stable-attempt".into()],
            vec![
                first,
                page(vec![object([("id", sent["id"].clone())])]),
                response(sent),
                page(vec![attachment(&p)]),
            ],
            |b| {
                let _ = delivery::Mailbox::observe(
                    b,
                    delivery::MailboxRead::PrepareSentReadback(attempts.into()),
                );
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
}

#[test]
fn python_parity_five_sent_readbacks_share_one_scan_and_recheck_identity() {
    for changed in [false, true] {
        let p = packet();
        let mut attempts = vec![];
        let mut messages = vec![];
        for i in 0..5 {
            let key = format!("{i:064x}");
            attempts.push(object([
                ("key", key.clone().into()),
                ("started", 2_000_000_000.0.into()),
            ]));
            let mut m = message(&p);
            m["id"] = format!("sent-{i}").into();
            m["isDraft"] = false.into();
            m["internetMessageHeaders"][0]["value"] = key.into();
            messages.push(m);
        }
        let mut responses = vec![page(messages.clone())];
        for mut m in messages {
            if changed {
                m["internetMessageHeaders"] = Value::Array(vec![]);
            }
            responses.push(response(m));
            responses.push(page(vec![attachment(&p)]));
        }
        let packets = vec![p.clone(); 5];
        parity(
            "batch_lookup",
            vec![attempts.clone().into(), packets.clone().into()],
            responses,
            |b| {
                delivery::Mailbox::observe(
                    b,
                    delivery::MailboxRead::PrepareSentReadback(attempts.clone().into()),
                )?;
                let mut result = vec![];
                for (attempt, packet) in attempts.iter().zip(packets) {
                    result.push(delivery::Mailbox::observe(
                        b,
                        delivery::MailboxRead::Lookup {
                            packet,
                            key: s(&attempt["key"]).into(),
                        },
                    )?);
                }
                Ok(result.into())
            },
        );
    }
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
        |b| b.create(&p, "stable-attempt", None, false),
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
        |b| b.create(&p, "stable-attempt", None, false),
    );
}
#[test]
fn owner_and_engine_reply_mime_preserve_headers_and_review_identity() {
    for quote_source in [false, true] {
        let p = reply_packet();
        let original_hash = outreach_canon::digest(&p).expect("packet hash");
        let mut source = inbound(&p);
        let mut index = vec![1, 1, 220, 74, 0, 0];
        index.extend(0..16);
        let parent = STANDARD.encode(&index);
        source["internetMessageHeaders"] = vec![
            object([("name", "Thread-Index".into()), ("value", parent.into())]),
            object([
                ("name", "Thread-Topic".into()),
                ("value", "Original topic".into()),
            ]),
        ]
        .into();
        source["sentDateTime"] = "2026-12-01T00:58:59Z".into();
        source["ccRecipients"] = Value::Array(vec![]);
        let mut observed = message(&p);
        let source_body = if quote_source {
            html_source(source.clone())
        } else {
            source.clone()
        };
        let bodies = crate::presentation::draft_bodies(
            s(&p["body"]),
            &source_body,
            s(&source["body"]["content"]),
            quote_source,
            crate::presentation::DEFAULT_HTML_STYLE,
            crate::presentation::DEFAULT_DISPLAY_TIMEZONE,
        )
        .expect("presentation");
        observed["body"]["content"] = bodies.0.clone().into();
        observed["internetMessageHeaders"]
            .as_array_mut()
            .expect("headers")
            .push(object([
                ("name", crate::presentation::HTML_FORMAT_HEADER.into()),
                (
                    "value",
                    if quote_source {
                        crate::presentation::HTML_QUOTED
                    } else {
                        crate::presentation::HTML_LETTER
                    }
                    .into(),
                ),
            ]));
        parity_with_kwargs(
            "create_draft",
            vec![p.clone(), "stable-attempt".into()],
            object([("quote_source", quote_source.into())]),
            vec![
                page(vec![source]),
                response(source_body),
                response(object([("id", observed["id"].clone())])),
                response(observed),
                page(vec![attachment(&p)]),
            ],
            |b| {
                let result = b.create(&p, "stable-attempt", None, quote_source)?;
                let calls = &b.graph.transport.calls;
                let mime = &calls[2]["body"];
                assert_eq!(
                    mime["body"],
                    format!("{}\n", bodies.0.trim_end_matches('\n'))
                );
                assert_eq!(mime["html"], format!("{}\n", bodies.1));
                let headers = &mime["mime"];
                assert_eq!(headers["in-reply-to"], p["latest_inbound_message_id"]);
                assert_eq!(headers["references"], p["latest_inbound_message_id"]);
                assert_eq!(headers["thread-topic"], "Original topic");
                assert_eq!(headers["x-outreach-attempt"], "stable-attempt");
                let child = STANDARD
                    .decode(s(&headers["thread-index"]))
                    .expect("child index");
                assert_eq!(&child[..child.len() - 5], index);
                assert_eq!(
                    s(&calls[1]["headers"]["prefer"]).contains("\"html\""),
                    quote_source
                );
                if quote_source {
                    assert!(
                        s(&mime["html"])
                            .contains("<b>Sent:</b> Tuesday, December 1, 2026 8:58 AM<br>")
                    );
                    assert!(!s(&mime["html"]).contains("<b>Cc:</b>"));
                } else {
                    assert_eq!(
                        crate::presentation::reviewed_text(s(&mime["body"])),
                        s(&p["body"]).trim_end_matches('\n')
                    );
                    assert!(!s(&mime["html"]).contains("appendonsend"));
                }
                assert_eq!(
                    outreach_canon::digest(&p).expect("packet hash"),
                    original_hash
                );
                Ok(result)
            },
        );
    }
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
fn refused_reviewed_version_never_reaches_send() {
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
}
#[test]
fn two_sends_each_read_drafts_immediately_with_separate_fresh_preflights() {
    struct Allow;
    impl delivery::SendBoundary for Allow {
        fn before_send(&mut self, _: &str) -> StageResult<()> {
            Ok(())
        }
    }
    let first = packet();
    let mut second = first.clone();
    second["to"] = vec![Value::from("second@example.invalid")].into();
    let mut responses = vec![response(object([(
        "mail",
        "sender@example.invalid".into(),
    )]))];
    for (index, p) in [&first, &second].iter().enumerate() {
        // Three history searches and one immediate full Drafts read per send.
        responses.extend([page(vec![]), page(vec![]), page(vec![]), page(vec![])]);
        let mut m = message(p);
        m["id"] = format!("draft-{index}").into();
        responses.extend([
            response(object([("id", m["id"].clone())])),
            response(m),
            page(vec![attachment(p)]),
            response(object([])),
        ]);
    }
    let mut b = box_with(responses);
    for (index, p) in [&first, &second].iter().enumerate() {
        let policy = b
            .preflight(p, &object([("inputs", object([]))]), None)
            .expect("own preflight");
        assert_eq!(
            policy["expires_at"].as_f64().unwrap() - policy["checked_at"].as_f64().unwrap(),
            60.
        );
        b.submit_reviewed(p, &format!("attempt-{index}"), &mut Allow)
            .expect("send");
    }
    assert_eq!(
        b.graph
            .transport
            .calls
            .iter()
            .filter(|c| s(&c["url"]).ends_with("/send"))
            .count(),
        2
    );
    let full = b
        .graph
        .transport
        .calls
        .iter()
        .filter(|c| {
            s(&c["url"]).contains("/mailFolders/drafts/messages?")
                && !s(&c["url"]).contains("%24search")
        })
        .count();
    assert_eq!(full, 2);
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

fn inbound(p: &Value) -> Value {
    let mut m = message(p);
    m["id"] = "source".into();
    m["internetMessageId"] = p["latest_inbound_message_id"].clone();
    m["conversationId"] = p["thread_id"].clone();
    m["isDraft"] = false.into();
    m["from"]["emailAddress"]["address"] = p["to"][0].clone();
    m["toRecipients"] = vec![object([(
        "emailAddress",
        object([("address", p["sender"].clone())]),
    )])]
    .into();
    m["receivedDateTime"] = "2033-05-18T03:30:00Z".into();
    m
}
fn reply_packet() -> Value {
    let mut p = packet();
    p["kind"] = "reply".into();
    p["thread_id"] = "thread".into();
    p["latest_inbound_message_id"] = "<inbound>".into();
    p
}
#[test]
fn auto_routed_reviewed_letter_with_user_decision_history_is_submitted() {
    // This committed scenario contains a reviewed auto route and real user
    // decision history, with intact workflow/review bindings.
    let case = parsed(include_str!(
        "../../../../../scenarios/cases/delivery-test_automation-AutomationTests-test_actual_user_answer_produces_new_reviewed_academic_letter-1.json"
    ));
    let row = array(&case["initial_rows"]["tasks"]["rows"])
        .iter()
        .find(|r| r["state"] == "awaiting-mailbox")
        .expect("reviewed task");
    assert_eq!(row["data"]["result"]["routing"]["mail"], "auto");
    let p = &row["data"]["result"]["packet"];
    assert_eq!(p["user_decision_ever"], true);
    let source = inbound(p);
    let mut draft = message(p);
    draft["conversationId"] = p["thread_id"].clone();
    let mut b = box_with(vec![
        response(object([("mail", p["sender"].clone())])),
        page(vec![source.clone()]),
        page(vec![]),
        page(vec![source.clone()]),
        response(html_source(source)),
        response(object([("id", draft["id"].clone())])),
        response(draft),
        page(vec![attachment(p)]),
        response(object([])),
    ]);
    let (tables, refused) = core_delivery(&case, &mut b, false);
    assert!(!refused);
    assert!(
        array(&tables["attempts"]["rows"])
            .iter()
            .any(|a| a["status"] == "accepted")
    );
    assert_eq!(
        b.graph
            .transport
            .calls
            .iter()
            .filter(|c| s(&c["url"]).ends_with("/send"))
            .count(),
        1
    );
    assert!(b.graph.transport.responses.is_empty());
}

#[test]
fn not_sent_preserves_original_preparation_reason_truncated_to_300_characters() {
    for (message, kind) in [
        ("Invalid attachment base64".to_owned(), "ValueError"),
        ("é".repeat(350), "OSError"),
        (String::new(), "OSError"),
    ] {
        let p = reply_packet();
        let source = inbound(&p);
        let mut b = box_with(vec![
            page(vec![source.clone()]),
            response(html_source(source)),
        ]);
        b.graph.runtime.random_error = Some(error(kind, &message).summary);
        let mut boundary = Refuse { called: 0 };
        let e = b
            .submit_reviewed(&p, "stable-attempt", &mut boundary)
            .expect_err("NotSent");
        assert_eq!(e.summary["type"], "NotSent");
        let expected = if message.is_empty() {
            kind.to_owned()
        } else {
            message
        };
        assert_eq!(
            e.summary["message"],
            expected.chars().take(300).collect::<String>()
        );
        assert_eq!(boundary.called, 0);
        assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
    }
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

fn core_delivery(
    case: &Value,
    b: &mut GraphMailbox<Fake, Credential, Time>,
    refuse_checkpoint: bool,
) -> (Value, bool) {
    use outreach_core::{
        Environment,
        ingest::Replay,
        mathesis_delivery::{DeliveryServices, LinkIntent, SourceFile},
        persistence::{Ledger, Persisted, SavedSnapshot},
    };
    struct Saver {
        refuse_checkpoint: bool,
        refused: bool,
        saved: usize,
    }
    impl DeliveryServices for Saver {
        fn ledger_tag(&self) -> &str {
            "synthetic"
        }
        fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
            if self.refuse_checkpoint
                && array(&tables["events"]["rows"])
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
    let mut ledger = Ledger::new(Saver {
        refuse_checkpoint,
        refused: false,
        saved: 0,
    });
    delivery::advance(
        &mut replay,
        b,
        &mut Registry,
        &mut ledger,
        &delivery::Options {
            queue_now: 2_000_000_000.,
            ..Default::default()
        },
    )
    .expect("stage handles refusal");
    (replay.tables, ledger.services().refused)
}

#[test]
fn actual_core_send_checkpoint_refusal_prevents_http_send() {
    let case = parsed(include_str!(
        "../../../../../scenarios/cases/delivery-test_automation-AutomationTests-test_non_home_domain_with_similar_suffix_still_auto_sends-1.json"
    ));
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
        response(html_source(source)),
        response(object([("id", m["id"].clone())])),
        response(m),
        page(vec![a]),
    ]);
    let (tables, refused) = core_delivery(&case, &mut b, true);
    assert!(refused, "Actual core SendBoundary must be reached");
    assert!(
        b.graph
            .transport
            .calls
            .iter()
            .all(|c| !s(&c["url"]).ends_with("/send"))
    );
    assert!(
        !array(&tables["tasks"]["rows"])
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
    assert!(b.create(&p, "stable", None, false).is_err());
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
fn shared_history_keeps_each_preflight_inside_original_sixty_seconds() {
    // Same Python-first case as test_shared_folder_reads_expire_without_extending_preflight.
    let unrelated = object([
        ("id", "unrelated".into()),
        (
            "from",
            object([(
                "emailAddress",
                object([("address", "other@example.invalid".into())]),
            )]),
        ),
    ]);
    let mut responses = vec![response(object([(
        "mail",
        "sender@example.invalid".into(),
    )]))];
    for _ in 0..3 {
        responses.push(page(vec![unrelated.clone(); 1000]));
        responses.push(page(vec![]));
    }
    let mut b = box_with(responses);
    b.graph.runtime.at = Some(1000.);
    let mut p = packet();
    let first = b
        .preflight(&p, &object([("inputs", object([]))]), None)
        .expect("first preflight");
    b.graph.runtime.at = Some(1020.);
    p["to"] = vec![Value::from("second@example.invalid")].into();
    let second = b
        .preflight(&p, &object([("inputs", object([]))]), None)
        .expect("separate preflight");
    assert_eq!(first["checked_at"], 1000.);
    assert_eq!(second["expires_at"], 1060.);
    assert_eq!(b.graph.transport.calls.len(), 7);
    b.graph.runtime.at = Some(1060.);
    for _ in 0..3 {
        b.graph
            .transport
            .responses
            .push_back(page(vec![unrelated.clone(); 1000]));
        b.graph.transport.responses.push_back(page(vec![]));
    }
    let fresh = b
        .preflight(&p, &object([("inputs", object([]))]), None)
        .expect("expired scans read again");
    assert_eq!(fresh["checked_at"], 1060.);
    assert_eq!(b.graph.transport.calls.len(), 13);
    b.begin_history_tick();
    assert!(b.history.is_empty());
}

#[test]
fn drafts_cache_does_not_age_preflight_and_new_owner_draft_blocks_creation() {
    let p = packet();
    let mut owner = message(&p);
    owner["id"] = "owner-draft".into();
    let mut b = box_with(vec![
        page(vec![]),
        response(object([("mail", "sender@example.invalid".into())])),
        page(vec![]),
        page(vec![]),
        page(vec![owner.clone()]),
        page(vec![owner]),
    ]);
    b.graph.runtime.at = Some(1000.);
    b.complete_history_folder("drafts")
        .expect("shared snapshot");
    b.graph.runtime.at = Some(1050.);
    let policy = b
        .preflight(&p, &object([("inputs", object([]))]), None)
        .unwrap();
    assert_eq!(policy["checked_at"], 1050.);
    assert_eq!(policy["expires_at"], 1110.);
    let conflicts = b.history(s(&p["to"][0]), true).unwrap();
    assert_eq!(conflicts[0]["id"], "owner-draft");
    let e = b
        .create(&p, "automatic-attempt", None, false)
        .expect_err("owner draft veto");
    assert_eq!(
        e.summary["message"],
        "A server draft for this recipient already exists; preserve it"
    );
    assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
    assert!(b.graph.transport.responses.is_empty());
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
    let bodies = (
        s(&p["body"]).to_owned(),
        crate::presentation::render_body(s(&p["body"]), crate::presentation::DEFAULT_HTML_STYLE)
            .expect("HTML"),
    );
    let mime = crate::mime::reply(&p, "stable-attempt", &source, &bodies, &[], now, 0, false)
        .expect("MIME");
    assert!(String::from_utf8_lossy(&mime).contains(&format!("Thread-Index: {child}\r\n")));
    let decoded = oracle(object([
        ("mime_only", true.into()),
        ("raw", STANDARD.encode(mime).into()),
    ]));
    assert_eq!(decoded["mime"]["thread-index"], child);
    assert_eq!(decoded["body"], p["body"]);
    assert!(crate::mime::child_index("invalid!", now, 0).is_none());
}

fn check_auto_reply(case: &Value, inbox: Vec<Value>, sent: Vec<Value>) -> Value {
    let p = &case["initial_rows"]["tasks"]["rows"][0]["data"]["result"]["packet"];
    let mut b = box_with(vec![
        response(object([("mail", p["sender"].clone())])),
        page(vec![inbound(p)]),
        page(inbox),
        page(sent),
        page(vec![]),
    ]);
    b.settings["cross_conversation_guard"] = true.into();
    let (tables, _) = core_delivery(case, &mut b, false);
    assert!(array(&tables["attempts"]["rows"]).is_empty());
    assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
    tables
}

fn held_auto_reply() -> (Value, Value, Value) {
    let mut case = parsed(include_str!(
        "../../../../../scenarios/cases/delivery-test_automation-AutomationTests-test_non_home_domain_with_similar_suffix_still_auto_sends-1.json"
    ));
    let original = case["initial_rows"]["tasks"]["rows"][0].clone();
    let p = &original["data"]["result"]["packet"];
    let mut newer = inbound(p);
    newer["id"] = "newer".into();
    newer["internetMessageId"] = "<remark@example.invalid>".into();
    newer["conversationId"] = "another-thread".into();
    newer["receivedDateTime"] = "2033-05-18T03:31:00Z".into();
    let tables = check_auto_reply(&case, vec![newer.clone()], vec![]);
    let task = &tables["tasks"]["rows"][0];
    assert_eq!(task["state"], "held");
    assert_eq!(task["data"]["hold_kind"], "delivery-terminal");
    assert_eq!(
        task["data"]["hold_reason"],
        format!(
            "A newer incoming message from {} in another conversation requires a new reply/review",
            s(&p["to"][0])
        )
    );
    case["initial_rows"] = tables;
    case["now"] = 2_000_001_800.into();
    let mut remark = parsed(
        r#"{
        "id":"remark","kind":"reply","state":"no-reply",
        "request":{"inputs":{"thread_id":"old-thread"}},
        "data":{"result":{"outcome":"no-reply","routing":{"mail":"none"}},
                "review":{"verdict":"PASS","binding":{"task_id":"remark"}}}
    }"#,
    );
    remark["request"]["workflow_hash"] = case["workflow"].clone();
    remark["data"]["review"]["binding"]["workflow_hash"] = case["workflow"].clone();
    remark["data"]["review"]["binding"]["result_hash"] =
        outreach_canon::digest(&remark["data"]["result"])
            .unwrap()
            .into();
    remark["data"]["thread_inputs"] = object([
        ("thread_id", newer["conversationId"].clone()),
        (
            "latest_inbound_message_id",
            newer["internetMessageId"].clone(),
        ),
    ]);
    case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .push(remark);
    (case, newer, original)
}

#[test]
fn cross_conversation_auto_reply_recovers_only_after_the_newer_message_is_handled() {
    let (mut case, newer, original) = held_auto_reply();
    let recovered = check_auto_reply(&case, vec![newer.clone()], vec![]);
    let row = &recovered["tasks"]["rows"][0];
    assert_eq!(row["state"], "awaiting-mailbox");
    assert_eq!(row["data"], original["data"]);
    // A full ledger must hash its own result even if a projected digest is supplied.
    let mut tampered = case.clone();
    let remark = &mut tampered["initial_rows"]["tasks"]["rows"][1];
    remark["result_digest"] = remark["data"]["review"]["binding"]["result_hash"].clone();
    remark["data"]["result"]["report"] = "Edited after review.".into();
    assert_eq!(
        check_auto_reply(&tampered, vec![newer.clone()], vec![])["tasks"]["rows"][0]["state"],
        "held"
    );
    let mut sent = message(&original["data"]["result"]["packet"]);
    // A stale PASS left on a pending or held task cannot release this letter.
    for state in [
        "queued",
        "running",
        "awaiting-review",
        "bounced",
        "held",
        "approved",
        "superseded",
    ] {
        case["initial_rows"]["tasks"]["rows"][1]["state"] = state.into();
        assert_eq!(
            check_auto_reply(&case, vec![newer.clone()], vec![])["tasks"]["rows"][0]["state"],
            "held",
            "{state}"
        );
    }
    sent["isDraft"] = false.into();
    sent["conversationId"] = newer["conversationId"].clone();
    assert_eq!(
        check_auto_reply(&case, vec![newer], vec![sent])["tasks"]["rows"][0]["state"],
        "awaiting-mailbox"
    );
}

#[test]
fn cross_conversation_no_reply_requires_matching_conversation_and_normalized_message_id() {
    let (case, mut newer, _) = held_auto_reply();
    for (field, value) in [
        ("conversationId", "unrelated"),
        ("internetMessageId", "<different@example.invalid>"),
        ("internetMessageId", "graph-object-id"),
    ] {
        let mut other = newer.clone();
        other[field] = value.into();
        assert_eq!(
            check_auto_reply(&case, vec![other], vec![])["tasks"]["rows"][0]["state"],
            "held",
            "{field}"
        );
    }
    newer["internetMessageId"] = " remark@example.invalid ".into();
    assert_eq!(
        check_auto_reply(&case, vec![newer], vec![])["tasks"]["rows"][0]["state"],
        "awaiting-mailbox"
    );
}

#[test]
fn cross_conversation_later_reply_owns_the_decision_even_when_the_thread_differs() {
    let (mut case, newer, _) = held_auto_reply();
    let later = parsed(
        r#"{
        "id":"replacement","kind":"reply","state":"queued",
        "request":{"inputs":{"thread_id":"another-thread","latest_inbound_message_id":"<remark@example.invalid>"}},
        "data":{"queue_order":1}
    }"#,
    );
    case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .push(later);
    for thread in ["another-thread", "unrelated"] {
        case["initial_rows"]["tasks"]["rows"][2]["request"]["inputs"]["thread_id"] = thread.into();
        assert_eq!(
            check_auto_reply(&case, vec![newer.clone()], vec![])["tasks"]["rows"][0]["state"],
            "held",
            "{thread}"
        );
    }
}

fn staged_inbound(id: &str) -> Value {
    let mut staged = parsed(
        r#"{
        "id":"restaged","kind":"reply","state":"queued",
        "request":{"inputs":{"thread_ref":{"inbound":true}}},"data":{}
    }"#,
    );
    staged["request"]["inputs"]["thread_ref"]["internetMessageIds"] = vec![id].into();
    staged
}

#[test]
fn cross_conversation_stage_inbound_claim_survives_failure_until_replaced() {
    let (mut case, newer, _) = held_auto_reply();
    case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .push(staged_inbound(" remark@example.invalid "));
    for state in ["queued", "held", "failed"] {
        let restage = &mut case["initial_rows"]["tasks"]["rows"][2];
        restage["state"] = state.into();
        if state == "held" {
            restage["data"]["reason"] = "Synthetic admission hold".into();
        }
        let tables = check_auto_reply(&case, vec![newer.clone()], vec![]);
        let held = &tables["tasks"]["rows"][0];
        assert_eq!(held["state"], "held", "{state}");
        assert_claim(held, "restaged");
    }
    // A later exact decision can still replace the failed selection.
    case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .swap(1, 2);
    assert_eq!(
        check_auto_reply(&case, vec![newer], vec![])["tasks"]["rows"][0]["state"],
        "awaiting-mailbox"
    );
}

fn assert_claim(held: &Value, id: &str) {
    let reason = s(&held["data"]["hold_reason"]);
    assert!(reason.contains(&format!("task {id}")), "{reason}");
    assert!(!reason.contains('@'), "{reason}");
    assert_eq!(held["data"]["last_error"], reason);
    assert!(delivery::owner_drafts::held_candidate(held));
}

#[test]
fn cross_conversation_failed_history_needs_a_newer_selection_for_the_same_owner_and_record() {
    let (mut case, newer, _) = held_auto_reply();
    let mut failed = parsed(
        r#"{
        "id":"failed-history","kind":"reply","state":"failed","data":{},
        "request":{"owner":"contact-a","inputs":{
            "thread_record":{"id":"history"},
            "thread_ref":{"thread_id":"history","internetMessageIds":[]}
        }}
    }"#,
    );
    failed["request"]["inputs"]["thread_record"]["correspondent"]["email"] =
        newer["from"]["emailAddress"]["address"].clone();
    let rows = case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap();
    rows.push(failed);
    let replacement = parsed(
        r#"{"id":"replacement","kind":"reply","state":"verified","data":{},
             "request":{"owner":"contact-a","inputs":{
                 "thread_ref":{"thread_id":"history"},"thread_id":"resolved"}}}"#,
    );
    for (owner, registry) in [("contact-b", "history"), ("contact-a", "other")] {
        let mut unrelated = replacement.clone();
        unrelated["request"]["owner"] = owner.into();
        unrelated["request"]["inputs"]["thread_ref"]["thread_id"] = registry.into();
        let mut changed = case.clone();
        changed["initial_rows"]["tasks"]["rows"]
            .as_array_mut()
            .unwrap()
            .push(unrelated);
        let tables = check_auto_reply(&changed, vec![newer.clone()], vec![]);
        assert_claim(&tables["tasks"]["rows"][0], "failed-history");
    }
    case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .push(replacement);
    assert_eq!(
        check_auto_reply(&case, vec![newer], vec![])["tasks"]["rows"][0]["state"],
        "awaiting-mailbox"
    );
}

#[test]
fn cross_conversation_unresolved_stage_thread_blocks_only_its_participants() {
    let (mut case, newer, original) = held_auto_reply();
    let check = |case: &Value| {
        check_auto_reply(case, vec![newer.clone()], vec![])["tasks"]["rows"][0]["state"].clone()
    };
    let mut staged = parsed(
        r#"{
        "id":"historical","kind":"reply","state":"queued","data":{},
        "request":{"owner":"contact-a","inputs":{
            "thread_record":{"id":"history"},
            "thread_ref":{"thread_id":"history","internetMessageIds":["<older@example.invalid>"]}
        }}
    }"#,
    );
    let recipient = s(&newer["from"]["emailAddress"]["address"]).to_uppercase();
    let participant = object([("email", format!(" {recipient} ").into())]);
    staged["request"]["inputs"]["thread_record"]["correspondent"] = participant.clone();
    case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .push(staged);
    assert_eq!(check(&case), "held");
    let mut sent = message(&original["data"]["result"]["packet"]);
    sent["isDraft"] = false.into();
    sent["conversationId"] = newer["conversationId"].clone();
    assert_eq!(
        check_auto_reply(&case, vec![newer.clone()], vec![sent])["tasks"]["rows"][0]["state"],
        "awaiting-mailbox"
    );

    let staged = &mut case["initial_rows"]["tasks"]["rows"][2];
    staged["state"] = "credit-wait".into();
    let inputs = &mut staged["request"]["inputs"];
    inputs["thread_ref"]["internetMessageIds"] = Value::Array(vec![]);
    inputs["thread_record"]["last_in"] = object([("ROWID", 42.into())]);
    inputs["thread_record"]["correspondent"]["email"] = "other@example.invalid".into();
    assert_eq!(check(&case), "awaiting-mailbox");
    for field in ["co_correspondents", "mail_match"] {
        let mut changed = case.clone();
        let record =
            &mut changed["initial_rows"]["tasks"]["rows"][2]["request"]["inputs"]["thread_record"];
        record[field] = if field == "mail_match" {
            object([("emails", vec![recipient.clone()].into())])
        } else {
            vec![participant.clone()].into()
        };
        assert_eq!(check(&changed), "held", "{field}");
        changed["initial_rows"]["tasks"]["rows"][2]["data"]["thread_inputs"] =
            object([("thread_id", "resolved-elsewhere".into())]);
        assert_eq!(check(&changed), "awaiting-mailbox");
    }
    // Older records can lack addresses. Scope that fallback to the same owner.
    case["initial_rows"]["tasks"]["rows"][2]["request"]["inputs"]["thread_record"] =
        object([("id", "history".into())]);
    assert_eq!(check(&case), "held");
    case["initial_rows"]["tasks"]["rows"][2]["request"]["owner"] = "other".into();
    assert_eq!(check(&case), "awaiting-mailbox");
}

fn auto_reply_with_earlier_claim() -> (Value, Vec<Value>, Value) {
    let (mut case, newer, original) = held_auto_reply();
    let mut earlier = newer.clone();
    earlier["id"] = "earlier".into();
    earlier["internetMessageId"] = "<earlier@example.invalid>".into();
    earlier["receivedDateTime"] = "2033-05-18T03:30:30Z".into();
    let inbox = vec![earlier, newer];
    let previous = parsed(
        r#"{
        "id":"earlier-reply","kind":"reply","state":"held","revision":1,
        "request":{"inputs":{"thread_id":"another-thread",
            "latest_inbound_message_id":"<earlier@example.invalid>"}},
        "data":{"hold_kind":"delivery-terminal",
                "hold_reason":"A newer incoming message requires a new reply/review"}
    }"#,
    );
    let rows = case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap();
    rows[1]["data"]["thread_inputs"]["thread"] = inbox.clone().into();
    rows.insert(1, previous);
    (case, inbox, original)
}

#[test]
fn cross_conversation_newer_review_cannot_cover_an_earlier_owner_action() {
    let (mut case, inbox, _) = auto_reply_with_earlier_claim();
    let rows = &mut case["initial_rows"]["tasks"]["rows"];
    rows[1]["data"] = object([]);
    assert!(outreach_core::ingest::newer_reply(&rows[2], &rows[1]));
    for state in [
        "queued",
        "running",
        "awaiting-user",
        "decision-recorded",
        "owner-draft",
    ] {
        case["initial_rows"]["tasks"]["rows"][1]["state"] = state.into();
        let tables = check_auto_reply(&case, inbox.clone(), vec![]);
        let letter = &tables["tasks"]["rows"][0];
        if matches!(state, "queued" | "running") {
            assert_eq!(letter["state"], "awaiting-mailbox", "{state}");
        } else {
            assert_eq!(letter["state"], "held", "{state}");
            assert_claim(letter, "earlier-reply");
            assert_eq!(tables["tasks"]["rows"][1]["state"], state);
        }
    }
}

#[test]
fn cross_conversation_newer_review_covers_the_earlier_held_reply_in_its_snapshot() {
    let (mut case, inbox, original) = auto_reply_with_earlier_claim();
    let previous = case["initial_rows"]["tasks"]["rows"][1].clone();
    let tables = check_auto_reply(&case, inbox.clone(), vec![]);
    assert_eq!(tables["tasks"]["rows"][0]["state"], "awaiting-mailbox");
    assert_eq!(tables["tasks"]["rows"][0]["data"], original["data"]);
    assert_eq!(tables["tasks"]["rows"][1], previous);

    // A later restage, another claimant in a different conversation, and
    // simultaneous receipts all lack the required supersession.
    let mut restaged = case.clone();
    restaged["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .swap(1, 2);
    let tables = check_auto_reply(&restaged, inbox.clone(), vec![]);
    assert_claim(&tables["tasks"]["rows"][0], "earlier-reply");
    let mut other = previous;
    other["id"] = "other-claim".into();
    other["request"]["inputs"]["thread_id"] = "unrelated".into();
    let mut multiple = case.clone();
    multiple["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .insert(1, other);
    let tables = check_auto_reply(&multiple, inbox.clone(), vec![]);
    assert_claim(&tables["tasks"]["rows"][0], "other-claim");
    let mut tied = inbox;
    tied[0]["receivedDateTime"] = tied[1]["receivedDateTime"].clone();
    case["initial_rows"]["tasks"]["rows"][2]["data"]["thread_inputs"]["thread"] =
        tied.clone().into();
    let tables = check_auto_reply(&case, tied, vec![]);
    assert_claim(&tables["tasks"]["rows"][0], "earlier-reply");
}

#[test]
fn cross_conversation_no_reply_covers_only_earlier_inbox_messages_in_its_snapshot() {
    let (mut case, newer, original) = held_auto_reply();
    let mut earlier = newer.clone();
    earlier["id"] = "earlier".into();
    earlier["internetMessageId"] = "<earlier@example.invalid>".into();
    earlier["receivedDateTime"] = "2033-05-18T03:30:30Z".into();
    let inbox = vec![earlier, newer];
    let check = |case: &Value| {
        check_auto_reply(case, inbox.clone(), vec![])["tasks"]["rows"][0]["state"].clone()
    };
    assert_eq!(check(&case), "held");
    case["initial_rows"]["tasks"]["rows"][1]["data"]["thread_inputs"]["thread"] =
        inbox.clone().into();
    assert_eq!(check(&case), "awaiting-mailbox");
    let mut open = case.clone();
    let mut previous = staged_inbound(" earlier@example.invalid ");
    previous["state"] = "held".into();
    open["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .insert(1, previous);
    assert_eq!(check(&open), "held");
    open["initial_rows"]["tasks"]["rows"][1]["state"] = "superseded".into();
    assert_eq!(check(&open), "awaiting-mailbox");
    for (field, value) in [
        ("conversationId", "unrelated".into()),
        (
            "from",
            message(&original["data"]["result"]["packet"])["from"].clone(),
        ),
        ("folder", "sentitems".into()),
        ("folder", "drafts".into()),
        ("receivedDateTime", "2033-05-18T03:30:31Z".into()),
        ("receivedDateTime", "2033-05-18T03:31:01Z".into()),
        ("receivedDateTime", Value::Null),
        ("isDraft", true.into()),
    ] {
        let mut changed = case.clone();
        changed["initial_rows"]["tasks"]["rows"][1]["data"]["thread_inputs"]["thread"][0][field] =
            value;
        assert_eq!(check(&changed), "held", "{field}");
    }
    // Membership alone cannot cover a message received after the selected one.
    let mut late = inbox.clone();
    late[0]["receivedDateTime"] = "2033-05-18T03:31:01Z".into();
    let mut after = case.clone();
    after["initial_rows"]["tasks"]["rows"][1]["data"]["thread_inputs"]["thread"] =
        late.clone().into();
    assert_eq!(
        check_auto_reply(&after, late, vec![])["tasks"]["rows"][0]["state"],
        "held"
    );
    case["initial_rows"]["tasks"]["rows"]
        .as_array_mut()
        .unwrap()
        .push(staged_inbound("earlier@example.invalid"));
    assert_eq!(check(&case), "held");
}

#[test]
fn cross_conversation_saved_owner_coverage_matches_python() {
    for owner in [false, true] {
        for evidence in [
            "none",
            "draft",
            "manual",
            "equal-time",
            "wrong-conversation",
            "receipt",
            "receipt-deleted",
            "receipt-sent",
            "receipt-moved",
            "observation-only",
            "header-deleted",
            "header-sent",
            "header-moved",
            "header-stripped",
            "header-wrong-id",
        ] {
            let p = reply_packet();
            let source = inbound(&p);
            let mut newer = source.clone();
            newer["id"] = "newer".into();
            newer["conversationId"] = "another-thread".into();
            newer["receivedDateTime"] = "2033-05-18T03:31:00Z".into();
            let mut draft = message(&p);
            draft["parentFolderId"] = "drafts-folder".into();
            draft["conversationId"] = if evidence == "wrong-conversation" {
                "unrelated-thread".into()
            } else {
                newer["conversationId"].clone()
            };
            if evidence == "equal-time" {
                draft["createdDateTime"] = newer["receivedDateTime"].clone();
            }
            if evidence == "manual" {
                draft["internetMessageHeaders"] = Value::Array(vec![]);
            }
            let drafts = if ["draft", "manual", "equal-time", "wrong-conversation"]
                .contains(&evidence)
                || evidence.starts_with("header-")
            {
                vec![draft.clone()]
            } else {
                vec![]
            };
            let receipt = evidence.starts_with("receipt") || evidence == "observation-only";
            let mut request = object([("inputs", object([]))]);
            if owner {
                request["owner_draft"] = object([(
                    "saved_replies",
                    if receipt {
                        vec![object([
                            ("remote_id", draft["id"].clone()),
                            ("conversationId", newer["conversationId"].clone()),
                            ("sender", p["sender"].clone()),
                            ("recipients", p["to"].clone()),
                            ("saved_at", 2_000_000_000.into()),
                        ])]
                        .into()
                    } else {
                        Value::Array(vec![])
                    },
                )]);
            }
            let mut responses = vec![
                response(object([("mail", p["sender"].clone())])),
                page(vec![source]),
                page(vec![newer]),
                page(vec![]),
                page(drafts),
            ];
            if owner
                && (receipt
                    || ["draft", "equal-time"].contains(&evidence)
                    || evidence.starts_with("header-"))
            {
                match evidence {
                    "receipt-deleted" | "header-deleted" => {
                        responses.push(object([("status", 404.into())]))
                    }
                    _ => {
                        if ["receipt-sent", "header-sent"].contains(&evidence) {
                            draft["isDraft"] = false.into();
                        }
                        if ["receipt-moved", "header-moved"].contains(&evidence) {
                            draft["parentFolderId"] = "deleted-folder".into();
                        }
                        if evidence == "header-stripped" {
                            draft["internetMessageHeaders"] = Value::Array(vec![]);
                        }
                        if evidence == "header-wrong-id" {
                            draft["id"] = "different-id".into();
                        }
                        if evidence == "observation-only" {
                            draft["createdDateTime"] = Value::Null;
                            request["owner_draft"]["saved_replies"][0]
                                .as_object_mut()
                                .unwrap()
                                .shift_remove("saved_at");
                            request["owner_draft"]["saved_replies"][0]["at"] = 2_000_000_000.into();
                        }
                        responses.push(response(draft));
                        if !["receipt-sent", "header-sent", "header-wrong-id"].contains(&evidence) {
                            responses.push(response(object([("id", "drafts-folder".into())])));
                        }
                    }
                }
            }
            let mut settings = box_with(vec![]).settings;
            settings["cross_conversation_guard"] = true.into();
            parity_with_settings(
                "preflight",
                vec![p.clone(), request.clone()],
                object([]),
                responses,
                settings,
                |b| {
                    let result = b.preflight(&p, &request, None);
                    assert_eq!(
                        result.is_ok(),
                        owner && ["draft", "receipt"].contains(&evidence),
                        "owner={owner}, evidence={evidence}"
                    );
                    result
                },
            );
        }
    }
}

#[test]
fn cross_conversation_sent_failure_includes_recipient_exactly() {
    let p = reply_packet();
    let source = inbound(&p);
    let mut sent = message(&p);
    sent["isDraft"] = false.into();
    sent["conversationId"] = "another-thread".into();
    let mut b = box_with(vec![
        response(object([("mail", p["sender"].clone())])),
        page(vec![source]),
        page(vec![]),
        page(vec![sent]),
        page(vec![]),
    ]);
    b.settings["cross_conversation_guard"] = true.into();
    let e = b
        .preflight(&p, &object([("inputs", object([]))]), None)
        .expect_err("already sent");
    assert_eq!(
        e.summary["message"],
        format!(
            "Actual Sent to {} after the latest incoming message in another conversation; re-check whether this reply is still needed",
            s(&p["to"][0])
        )
    );
}

#[test]
fn preflight_uses_first_maximum_for_incoming_and_sent_ties() {
    let p = reply_packet();
    let source = inbound(&p);
    let mut other = source.clone();
    other["internetMessageId"] = "<second-incoming>".into();
    let mut sent = message(&p);
    sent["isDraft"] = false.into();
    let mut other_sent = sent.clone();
    other_sent["internetMessageId"] = "<second-sent>".into();
    let request = object([(
        "inputs",
        object([("latest_sent_message_id", sent["internetMessageId"].clone())]),
    )]);
    parity(
        "preflight",
        vec![p.clone(), request.clone()],
        vec![
            response(object([("mail", p["sender"].clone())])),
            page(vec![source, other, sent, other_sent]),
        ],
        |b| b.preflight(&p, &request, None),
    );
}

#[test]
fn sent_to_uses_first_maximum_on_equal_timestamps() {
    let p = packet();
    let mut first = message(&p);
    first["isDraft"] = false.into();
    first["conversationId"] = "first".into();
    let mut second = first.clone();
    second["conversationId"] = "second".into();
    let mut b = box_with(vec![
        page(vec![first.clone(), second]),
        page(vec![first.clone()]),
    ]);
    let rows = intake::Mailbox::read(&mut b, intake::Read::SentTo(s(&p["to"][0]).into()))
        .expect("Sent context");
    assert_eq!(rows[0]["conversationId"], "first");
    assert!(s(&b.graph.transport.calls[1]["url"]).contains("first"));
}

#[test]
fn preflight_rejects_invalid_timestamps_in_every_freshness_path() {
    for invalid in [
        Value::Null,
        "".into(),
        "not-a-date".into(),
        "2033-05-18T03:30:00".into(),
    ] {
        for path in ["incoming", "sent", "other-incoming", "other-sent"] {
            let p = reply_packet();
            let source = inbound(&p);
            let mut bad = if path.ends_with("incoming") {
                source.clone()
            } else {
                message(&p)
            };
            bad["isDraft"] = false.into();
            let field = if path.ends_with("incoming") {
                "receivedDateTime"
            } else {
                "sentDateTime"
            };
            bad[field] = invalid.clone();
            let elsewhere = path.starts_with("other-");
            let mut rows = vec![source];
            let mut b = if elsewhere {
                bad["conversationId"] = "elsewhere".into();
                // Missing cross-thread dates are skipped by Python; malformed
                // nonempty dates must fail even when an older valid row exists.
                if s(&invalid).is_empty() {
                    continue;
                }
                box_with(vec![
                    response(object([("mail", p["sender"].clone())])),
                    page(rows),
                    page(if path.ends_with("incoming") {
                        vec![bad.clone()]
                    } else {
                        vec![]
                    }),
                    page(if path.ends_with("sent") {
                        vec![bad]
                    } else {
                        vec![]
                    }),
                    page(vec![]),
                ])
            } else {
                rows.push(bad);
                box_with(vec![
                    response(object([("mail", p["sender"].clone())])),
                    page(rows),
                ])
            };
            b.settings["cross_conversation_guard"] = elsewhere.into();
            let e = b
                .preflight(&p, &object([("inputs", object([]))]), None)
                .expect_err("invalid timestamp");
            assert_eq!(
                e.summary["message"], "Invalid mailbox timestamp; a timezone is required",
                "{path}: {invalid:?}"
            );
        }
    }
}

#[test]
fn thread_contacts_require_conversation_and_body_source_identity() {
    let p = reply_packet();
    let mut latest = inbound(&p);
    latest["conversationId"] = Value::Null;
    assert!(
        array(&preflight::thread_contacts(&[latest.clone()], &latest, &p).expect("contacts"))
            .is_empty()
    );
    latest["conversationId"] = "thread".into();
    latest["id"] = Value::Null;
    latest["internetMessageId"] = Value::Null;
    latest["from"] = Value::Null;
    latest["body"]["content"] = format!("New Person <{}>", s(&p["to"][0])).into();
    assert!(array(&preflight::thread_contacts(&[], &latest, &p).expect("contacts")).is_empty());
    // Python also accepts Internet Message-ID as the source identity.
    latest["internetMessageId"] = "<body-source>".into();
    assert_eq!(
        preflight::thread_contacts(&[], &latest, &p).expect("contacts")[0]["name"],
        "New Person"
    );
}

#[test]
fn mime_thread_topic_uses_packet_subject_and_recipient_headers_fold() {
    let mut p = reply_packet();
    for field in ["to", "cc"] {
        p[field] = (0..100)
            .map(|i| Value::from(format!("{field}-{i:03}@example.invalid")))
            .collect::<Vec<_>>()
            .into();
    }
    let mut parent = vec![1, 1, 0xdc, 0x4a, 0, 0];
    parent.extend(0_u8..16);
    let source = object([
        ("subject", Value::Null),
        (
            "internetMessageHeaders",
            vec![object([
                ("name", "Thread-Index".into()),
                ("value", STANDARD.encode(parent).into()),
            ])]
            .into(),
        ),
    ]);
    let bodies = (
        s(&p["body"]).to_owned(),
        crate::presentation::render_body(s(&p["body"]), crate::presentation::DEFAULT_HTML_STYLE)
            .expect("HTML"),
    );
    let raw = crate::mime::reply(
        &p,
        "stable-attempt",
        &source,
        &bodies,
        &[],
        2_000_000_000.,
        0,
        false,
    )
    .expect("MIME");
    let text = std::str::from_utf8(&raw).expect("UTF8");
    assert!(text.split("\r\n").all(|line| line.len() <= 998));
    let decoded = oracle(object([
        ("mime_only", true.into()),
        ("raw", STANDARD.encode(raw).into()),
    ]));
    assert_eq!(decoded["mime"]["thread-topic"], p["subject"]);
    for field in ["to", "cc"] {
        let addresses: Vec<_> = s(&decoded["mime"][field])
            .split(',')
            .map(str::trim)
            .collect();
        assert_eq!(
            addresses,
            array(&p[field]).iter().map(s).collect::<Vec<_>>()
        );
    }
}

#[test]
fn python_parity_html_owner_readback_and_pasted_headers() {
    use crate::presentation::{HTML_FORMAT_HEADER, HTML_LETTER};
    let mut p = packet();
    p["attachments"] = Value::Array(vec![]);
    p["body"] = "  x  <  y & 🙂\n\tα = β  \n\n\n \t\nAfter.".into();
    let mut m = message(&p);
    m["internetMessageHeaders"]
        .as_array_mut()
        .expect("headers")
        .push(object([
            ("name", HTML_FORMAT_HEADER.into()),
            ("value", HTML_LETTER.into()),
        ]));
    // Synthetic Exchange projection of the rendered HTML, including NBSPs.
    m["body"]["content"] = "\u{a0}\u{a0}x\u{a0}\u{a0}<\u{a0}\u{a0}y & 🙂\n\u{a0}\u{a0}\u{a0}\u{a0}\u{a0}\u{a0}\u{a0}\u{a0}α = β\n\n\n\nAfter.".into();
    parity(
        "matches",
        vec![m.clone(), p.clone()],
        vec![page(vec![])],
        |b| {
            let result = b.matches(&m, &p, false)?;
            assert!(result);
            Ok(result.into())
        },
    );
    let pasted =
        "\n\n________________________________\nFrom: Example\nSent: date\nTo: Owner\nOld body.";
    m["body"]["content"] = format!("{}{pasted}", s(&m["body"]["content"])).into();
    parity("matches", vec![m.clone(), p.clone()], vec![], |b| {
        let result = b.matches(&m, &p, false)?;
        assert!(!result);
        Ok(result.into())
    });
    p["body"] = format!("{}{pasted}", s(&p["body"])).into();
    parity(
        "matches",
        vec![m.clone(), p.clone()],
        vec![page(vec![])],
        |b| {
            let result = b.matches(&m, &p, false)?;
            assert!(result);
            Ok(result.into())
        },
    );
    // Unmarked legacy plain text still requires the exact reviewed spacing.
    m["internetMessageHeaders"] = Value::Array(vec![]);
    parity("matches", vec![m.clone(), p.clone()], vec![], |b| {
        let result = b.matches(&m, &p, false)?;
        assert!(!result);
        Ok(result.into())
    });
}

#[test]
fn python_parity_small_and_empty_attachment_readback_failures_remove_created_draft() {
    for small_attachment in [false, true] {
        let mut p = packet();
        if !small_attachment {
            p["attachments"] = Value::Array(vec![]);
        }
        let mut m = message(&p);
        m["body"]["content"] = "Changed after creation.".into();
        parity(
            "create_draft",
            vec![p.clone(), "stable-attempt".into()],
            vec![
                page(vec![]),
                response(object([("id", m["id"].clone())])),
                response(m.clone()),
                response(m.clone()),
                response(object([])),
            ],
            |b| {
                let result = b.create(&p, "stable-attempt", None, false);
                assert!(result.is_err());
                assert_eq!(
                    b.graph.transport.calls.last().expect("cleanup")["method"],
                    "DELETE"
                );
                result
            },
        );
    }
}

#[test]
fn python_parity_exchange_quote_projection_at_creation() {
    use crate::presentation::{HTML_FORMAT_HEADER, HTML_QUOTED};
    let mut p = reply_packet();
    p["body"] = "Reviewed word.\n\nSecond paragraph.".into();
    let mut source = inbound(&p);
    source["subject"] = "Source topic".into();
    source["sentDateTime"] = "2033-05-18T03:30:00Z".into();
    source["ccRecipients"] = parsed(r#"[{"emailAddress":{"address":"copy@example.invalid"}}]"#);
    // Force verification against the filtered HTML, independently of the plain alternative.
    source["body"]["content"] = "Different plain alternative.".into();
    let mut html = html_source(source.clone());
    html["body"]["content"] = concat!(
        "<div>Quoted word.</div><hr>",
        r#"<div><a href="mailto:sender@example.invalid">Contact</a> "#,
        r#"<a href="http://old.example.invalid">www.example.invalid</a></div>"#,
        r#"<div><a href="https://notice.example.invalid">Safety notice</a></div>"#,
    )
    .into();
    let projection = concat!(
        "Reviewed word.\n\nSecond paragraph.\n\n________________________________\n",
        "From: author@example.invalid\nSent: Wednesday, May 18, 2033 11:30 AM\n",
        "To: sender@example.invalid\nCc: copy@example.invalid\nSubject: Source topic\n\n",
        "Quoted word.\n\n________________________________\n\n",
        "Contact<mailto:sender@example.invalid> www.example.invalid<http://old.example.invalid>\n\n",
        "Safety notice<https://notice.example.invalid>",
    );
    for (before, after) in [
        ("", ""),
        ("Reviewed", "Edited"),
        ("Cc: copy", "Cc: other"),
        (
            "Subject: Source topic",
            "Subject: Source topic<https://other.invalid>",
        ),
        ("Quoted", "Changed"),
        ("Contact", "Changed"),
        ("mailto:sender", "mailto:other"),
        ("http://old.", "http://new."),
        (
            "Quoted word.",
            "Quoted word.<https://notice.example.invalid>",
        ),
        ("Quoted", "Q<https://a.invalid>u<https://b.invalid>oted"),
        ("Contact<", "Contact <"),
    ] {
        let accepted = before.is_empty();
        let mut observed = message(&p);
        observed["body"]["content"] = projection.replacen(before, after, 1).into();
        observed["internetMessageHeaders"]
            .as_array_mut()
            .expect("headers")
            .push(object([
                ("name", HTML_FORMAT_HEADER.into()),
                ("value", HTML_QUOTED.into()),
            ]));
        let mut responses = vec![
            page(vec![source.clone()]),
            response(html.clone()),
            response(object([("id", observed["id"].clone())])),
            response(observed.clone()),
        ];
        if accepted {
            responses.push(page(vec![attachment(&p)]));
        } else {
            responses.extend([response(observed), response(object([]))]);
        }
        parity_with_kwargs(
            "create_draft",
            vec![p.clone(), "stable-attempt".into()],
            object([("quote_source", true.into())]),
            responses,
            |b| {
                let result = b.create(&p, "stable-attempt", None, true);
                assert_eq!(result.is_ok(), accepted, "changing {before:?}: {result:?}");
                if let Err(e) = &result {
                    assert_eq!(
                        e.summary["message"],
                        "Created draft differs from the reviewed packet; do not send"
                    );
                    assert_eq!(b.graph.transport.calls.last().unwrap()["method"], "DELETE");
                }
                result
            },
        );
    }
}

#[test]
fn exchange_target_before_visible_url() {
    use crate::presentation::*;
    let target = "https://www.example.org/Seeds/";
    let label = "https://example.org/Seeds/";
    let other = "https://example.org/Tools/";
    let projected =
        format!("Spring list\nSeeds: <{target}> {label}\nTools: <{other}> {other}\n\nEnd of list.");
    let fragment = format!(
        "<div>Spring list</div>\
         <div>Seeds: <a href=\"{target}\"></a><a href=\"{label}\"><span>{label}</span></a></div>\
         <div><span>Tools: <a href=\"{other}\"></a></span><span><a href=\"{other}\">{other}</a></span></div>\
         <div>&nbsp;</div><div>End of list.</div>"
    );
    let suffixes = link_suffixes(&fragment, &projected);
    let text = format!("Reviewed.{}", suffixes[0]);
    let matches = |text: &str| letter_matches(text, "Reviewed.", true, &suffixes);
    assert!(matches(&text));
    assert_eq!(
        normalize_html_text(&suffixes[2]),
        normalize_html_text(&suffixes[0])
    );
    for changed in [
        text.replace("Reviewed.", "Edited."),
        text.replace("Spring list", "Autumn list"),
        text.replace(target, "https://www.example.org/Weeds/"),
        text.replace(label, other),
        text.replace(
            &format!("<{target}> {label}\nTools: <{other}>"),
            &format!("<{other}> {label}\nTools: <{target}>"),
        ),
        text.replace(
            &format!("<{target}> {label}"),
            &format!("{label} <{target}>"),
        ),
        format!("{text}\nAnother item."),
    ] {
        assert!(!matches(&changed), "{changed}");
    }
    // A conflicting target in the plain source cannot authorize itself.
    let mut forged = suffixes;
    forged[0] = forged[0].replace(target, label);
    let text = format!("Reviewed.{}", forged[0]);
    assert!(!letter_matches(&text, "Reviewed.", true, &forged));
}

fn link_suffixes(fragment: &str, plain: &str) -> Vec<String> {
    use crate::presentation::*;
    let mut source = html_source(inbound(&reply_packet()));
    source["body"]["content"] = fragment.into();
    quote_suffixes(
        &source,
        plain,
        DEFAULT_HTML_STYLE,
        DEFAULT_DISPLAY_TIMEZONE,
        DEFAULT_MAX_QUOTED_HTML_BYTES,
    )
    .expect("HTML quote")
}

#[test]
fn moved_label_prefix_requires_whitespace_boundary() {
    use crate::presentation::letter_matches;
    let target = "https://t.example.org/a";
    let label = "https://l.example.org/b";
    let single = format!(r#"<a href="{target}">{label}</a>"#);
    let empty = format!(r#"<a href="{target}"></a>"#);
    let linked = format!(r#"<a href="{label}">{label}</a>"#);
    let split = format!("{empty}{linked}");
    let forged = format!(r#"<a href="{target}">Index:</a> {label}"#);
    let moved = &link_suffixes(&forged, "Plain alternative.")[2];
    assert!(moved.ends_with(&format!("Index:<{target}> {label}")));
    for link in [&single, &split] {
        let suffixes = link_suffixes(&format!("Index:{link}"), "Plain alternative.");
        assert!(
            !letter_matches(&format!("Letter{moved}"), "Letter", true, &suffixes),
            "{link}"
        );
    }

    let matches = |fragment: &str, body: &str| {
        let suffixes = link_suffixes(fragment, body);
        letter_matches(&format!("Letter{}", suffixes[0]), "Letter", true, &suffixes)
    };
    let prefix = format!("Index: <{target}> {label}");
    let attached = format!("Index: {label}<{target}>");
    assert!(matches(&format!("Index: {single}"), &attached));
    assert!(!matches(&format!("Index: {single}"), &prefix));
    assert!(matches(&format!("Index: {empty}&#127;{linked}"), &prefix));
    assert!(!matches(
        &format!("Index:<span>&#127;</span>{split}"),
        &format!("Index:<{target}> {label}"),
    ));
    assert!(matches(
        &format!("Index: {single}<br>Index: {split}"),
        &format!("{attached}\n{prefix}"),
    ));
    for space in [' ', '\u{a0}', '\u{2003}', '\x1c', '\x1d', '\x1e', '\x1f'] {
        assert!(matches(
            &format!("Index:{space}{split}"),
            &format!("Index:{space}<{target}> {label}")
        ));
    }
}

#[test]
fn exchange_relative_href_must_stay_at_its_label() {
    use crate::presentation::letter_matches;
    let path = "docs/paper1_2000.pdf";
    let target = format!("<{path}>");
    let projected = format!(
        "A. Example, B. Example, Sample title, Example Journal{target} 1 (2000) 1--2.\n\
         Index<https://example.org/Index>"
    );
    let fragment = format!(
        "<div class=\"citation\">A. Example, <b>B. Example</b>, Sample title, \
         <a href=\"{path}\" id=\"sample-link\">Example Journal</a> \
         1 (2000) 1--2.</div><div><a href=\"https://example.org/Index\">Index</a></div>"
    );
    let suffixes = link_suffixes(&fragment, &projected);
    let text = format!("Reviewed.{}", suffixes[0]);
    let matches = |text: &str| letter_matches(text, "Reviewed.", true, &suffixes);
    assert!(matches(&text));
    assert!(suffixes[2].ends_with(&projected));
    for changed in [
        text.replace("paper1", "paper2"),
        text.replace(
            &format!("Example Journal{target}"),
            &format!("Example{target} Journal"),
        ),
        text.replace(&target, ""),
    ] {
        assert!(!matches(&changed), "{changed}");
    }
}

fn plain_quote_matches(fragment: &str, plain: &str) -> bool {
    let suffixes = link_suffixes(fragment, plain);
    crate::presentation::letter_matches(
        &format!("Letter{}", suffixes[0]),
        "Letter",
        true,
        &suffixes,
    )
}

#[test]
fn exchange_list_markers_and_link_targets_are_bound_to_the_quoted_html() {
    use crate::presentation::letter_matches;
    let fragment = concat!(
        "<ul><li><p>Water the beds.</p></li><li><p>Check the soil.</p></li></ul>",
        r#"<div><a href="https://example.invalid/map">Map</a></div>"#,
    );
    let projected =
        "  *   Water the beds.\n\n  *   Check the soil.\nMap<https://example.invalid/map>";
    let suffixes = link_suffixes(fragment, projected);
    let letter = "The garden plan is ready.\n\nRegards,\nMira and Lane";
    let quote = suffixes[0].trim_start_matches('\n');
    let matches = |text: &str| letter_matches(text, letter, true, &suffixes);
    let text = format!("{letter}\n{quote}");
    assert!(matches(&text));
    assert!(matches(&format!("{letter}\n\n{quote}")));
    assert!(!matches(letter));
    assert!(!matches(&format!("{letter}{quote}")));
    assert!(!matches(&format!("{letter}\nExtra line.\n{quote}")));
    assert!(!matches(&text.replace("ready", "late")));
    assert!(!matches(&text.replace("\n\nRegards", "\nRegards")));
    assert!(!matches(&text.replace("*   Water", "Water")));
    assert!(!matches(&text.replace("<https://example.invalid/map>", "")));
    assert!(!matches(&text.replace("/map", "/other")));
    // Even a matching plain source cannot supply a target or a list marker.
    assert!(!plain_quote_matches(
        fragment,
        &projected.replace("/map", "/other")
    ));
    assert!(!plain_quote_matches(
        &fragment.replace("ul>", "ol>"),
        projected
    ));
}

#[test]
fn list_markers_follow_spacers_and_precede_split_link_prefixes() {
    let target = "https://example.invalid/seed";
    let url = "https://example.invalid/iris";
    let fragment = format!(
        r#"<div>Guide</div><ul><li>&nbsp;<span>X</span></li><li>&nbsp;<a href="{target}"></a><a href="{url}">{url}</a></li><li><a href="https://example.invalid/map">Map</a></li></ul>"#
    );
    let prefix = format!("<{target}> {url}");
    let attached = "Map<https://example.invalid/map>";
    let marked = format!("Guide\n* X\n* {prefix}\n* {attached}");
    assert!(plain_quote_matches(&fragment, &marked));
    assert!(!plain_quote_matches(
        &fragment,
        &marked.replace(&format!("* <{target}>"), &format!("<{target}> *"))
    ));
    // Matching ignores blank lines, so check the exact insertion and candidate order too.
    let suffixes = link_suffixes(&fragment, &marked);
    let bodies: Vec<_> = suffixes[1..]
        .iter()
        .map(|s| s.split_once("Guide\n").unwrap().1)
        .collect();
    assert_eq!(
        bodies,
        [
            format!("X\n{url}\nMap"),
            format!("X\n{url}\n{attached}"),
            format!("\nX\n\n{prefix}\n{attached}"),
            format!("* X\n* {url}\n* {attached}"),
            format!("\n* X\n\n* {prefix}\n* {attached}"),
        ]
    );
}

#[test]
fn list_markers_without_links_or_plain_markers() {
    use crate::presentation::letter_matches;
    let plain = "White iris\nBlue sage";
    let suffixes = link_suffixes("<ul><li>White iris</li><li>Blue sage</li></ul>", plain);
    assert_eq!(suffixes.len(), 3);
    let marked = format!(
        "Letter{}",
        suffixes[0].replace(plain, "* White iris\n* Blue sage")
    );
    assert!(letter_matches(&marked, "Letter", true, &suffixes));
    assert!(!letter_matches(
        &marked.replace("* Blue", "Blue"),
        "Letter",
        true,
        &suffixes
    ));
}

#[test]
fn hidden_list_tags_and_trailing_text_respect_pending_markers() {
    let html = "<head><ul><li></head>Outside<ul><li><head></li></ul></head>Water</li><li>Soil";
    let (visible, marked) =
        crate::html_text::project(html, Some(crate::presentation::QUOTE_SEPARATOR));
    assert_eq!(visible, "Outside\nWater\nSoil");
    assert_eq!(marked, ["Outside\n* Water\n* Soil"]);
}

#[test]
fn visible_angle_brackets_preserve_the_plain_list_projection() {
    for prose in ["vector<int>", "(<g>)", "<1/2>", "<www.example.org>"] {
        let escaped = prose.replace('<', "&lt;").replace('>', "&gt;");
        let html = format!("<ul><li>item one</li></ul><p>use {escaped} here</p>");
        assert!(
            plain_quote_matches(&html, &format!("* item one\nuse {prose} here")),
            "{prose}"
        );
    }
}

#[test]
fn relative_targets_require_html_even_when_the_plain_source_agrees() {
    let bare = r#"<a href="file">Doc</a> here"#;
    assert!(plain_quote_matches(bare, "Doc<file> here"));
    assert!(!plain_quote_matches(bare, "Doc<file2> here"));
    assert!(!plain_quote_matches(
        "vector&lt;int&gt; Doc here",
        "vector<int> Doc<file> here"
    ));
    let visible = "<ul><li>Doc&lt;https://example.invalid/guide&gt;</li></ul>";
    assert!(plain_quote_matches(
        visible,
        "* Doc<https://example.invalid/guide>"
    ));
    assert!(!plain_quote_matches(
        visible,
        "* Doc<https://example.invalid/other>"
    ));
    let link = r#"<a href="../Papers/Doc%20One.pdf">Doc</a> here"#;
    let target = "<../Papers/Doc%20One.pdf>";
    assert!(plain_quote_matches(link, &format!("Doc{target} here")));
    assert!(!plain_quote_matches(
        link,
        &format!("Doc{} here", target.to_lowercase())
    ));
    assert!(!plain_quote_matches(link, &format!("Doc here{target}")));
    for plain in [
        &format!("Doc {target} here"),
        "Doc <Doc.pdf> here",
        "Doc<file> here",
        "Doc<dir/%40user> here",
    ] {
        assert!(!plain_quote_matches("Doc here", plain), "{plain}");
    }
    assert!(plain_quote_matches("Doc here", "Doc<dir/@user> here"));
    for plain in [
        "Author <name@example.org>",
        "Author<name@example.org>",
        "A < B",
        "See <section>",
    ] {
        assert!(plain_quote_matches("Different HTML.", plain), "{plain}");
    }
}

#[test]
fn relative_href_boundaries() {
    let suffixes = |href: &str| {
        link_suffixes(
            &format!(r#"<a href="{href}">Doc</a>"#),
            "Different plain alternative.",
        )
    };
    for path in [
        "file",
        "Doc.pdf",
        "./Doc",
        "../Papers/Doc",
        "2/a_b-~.%2f%3A",
    ] {
        assert!(
            suffixes(path)
                .last()
                .unwrap()
                .ends_with(&format!("Doc<{path}>"))
        );
    }
    for href in [
        "",
        "/Papers/Doc",
        "//cdn.example.org/x",
        "?q=1",
        "#x",
        "x?q=1",
        "x#p",
        "Papers/a:b",
        "Docs/λ",
        ".hidden",
        "_doc",
        "~doc",
        "-doc",
        "%41",
        "a%",
        "a%2",
        "a%GG",
        "a@b",
        "a b",
        "a&#9;b",
        "a&nbsp;b",
        "a&lt;b",
        "a&gt;b",
        "javascript:x",
        "data:text/plain,x",
        "FTP://example.org",
        "x+1.2-test:foo",
    ] {
        assert_eq!(suffixes(href).len(), 2, "{href}");
    }
}

#[test]
fn unrendered_relative_hrefs_preserve_matching_plain_source() {
    for href in [
        "/papers/x.pdf",
        "docs/x.pdf?dl=1",
        "?q=1",
        "//cdn.example.org/x",
        "docs/λ.pdf",
        "docs/a:b",
        "docs/x.pdf#p2",
    ] {
        let html = format!(r#"<p>See <a href="{href}">Doc</a> now</p>"#);
        assert!(
            plain_quote_matches(&html, &format!("See Doc<{href}> now")),
            "{href}"
        );
    }
}

#[test]
fn unrendered_hrefs_do_not_change_absolute_link_projection() {
    for href in ["//cdn.example.org/x", "?q=1"] {
        let html = format!(r#"<a href="https://example.org/A">A</a> and <a href="{href}">X</a>"#);
        assert!(
            plain_quote_matches(&html, "A<https://example.org/A> and X"),
            "{href}"
        );
    }
}

#[test]
fn quoted_targets_must_match_the_rendered_anchor_at_its_label() {
    use crate::presentation::*;
    let mut source = html_source(inbound(&reply_packet()));
    source["body"]["content"] = concat!(
        r#"<div><A title="a>b" HREF='HT&#9;TPS://example.invalid/Doc?a=1&amp;b=2'><b>Doc</b></A> "#,
        r#"<a href=mailto:a@example.invalid>Contact</a> Site</div>"#,
        r#"<script><a href="https://hidden.invalid">Hidden</a></script>"#,
    )
    .into();
    let doc = "<HTTPS://example.invalid/Doc?a=1&b=2>";
    let mail = "<mailto:a@example.invalid>";
    let projected = format!("Doc{doc} Contact{mail} Site");
    let conflict = format!("Doc<https://wrong.invalid> Contact{mail} Site");
    let suffixes = quote_suffixes(
        &source,
        &conflict,
        DEFAULT_HTML_STYLE,
        DEFAULT_DISPLAY_TIMEZONE,
        DEFAULT_MAX_QUOTED_HTML_BYTES,
    )
    .expect("filtered HTML quote");
    let matches = |body: &str| {
        let text = format!("Letter{}", suffixes[0].replace(&conflict, body));
        letter_matches(&text, "Letter", true, &suffixes)
    };
    assert!(matches(&projected));
    assert!(matches("Doc Contact Site"));
    for changed in [
        conflict.clone(),
        projected.replace("/Doc", "/doc"),
        projected.replace("&b=2", "&b=3"),
        format!("Doc{mail} Contact{doc} Site"),
        format!("D{doc}oc Contact{mail} Site"),
        format!("{projected}{doc}"),
        format!("{projected}<https://hidden.invalid>"),
        format!("Doc {doc} Contact{mail} Site"),
    ] {
        assert!(!matches(&changed), "{changed}");
    }
}

#[test]
fn quoted_targets_in_escaped_fallback_are_literal_text() {
    use crate::presentation::*;
    let mut source = html_source(inbound(&reply_packet()));
    source["body"]["content"] =
        r#"<p><a href="https://html.example.invalid">Original HTML over the limit</a></p>"#.into();
    for limit in [0, 64] {
        let suffixes = quote_suffixes(
            &source,
            "Visit<https://text.example.invalid>",
            DEFAULT_HTML_STYLE,
            DEFAULT_DISPLAY_TIMEZONE,
            limit,
        )
        .expect("escaped plain quote");
        let text = format!("Letter{}", suffixes[0]);
        assert!(letter_matches(&text, "Letter", true, &suffixes));
        for replacement in [
            "",
            "<https://html.example.invalid>",
            "<https://other.invalid>",
        ] {
            let changed = text.replace("<https://text.example.invalid>", replacement);
            assert!(!letter_matches(&changed, "Letter", true, &suffixes));
        }
    }
}

#[test]
fn python_parity_engine_quote_is_recomputed_for_the_exact_source() {
    use crate::presentation::{HTML_FORMAT_HEADER, HTML_QUOTED};
    let mut p = reply_packet();
    p["attachments"] = Value::Array(vec![]);
    p["body"] = "Reviewed.\n\nFrom: Reviewed example\nSent: Reviewed date\nTo: Owner\nEnd.".into();
    let source = inbound(&p);
    let mut html = html_source(source.clone());
    html["body"]["content"] = "<head><style>global</style><body><p>Rendered &amp; 🙂 source.</p><script>hidden</script></body>".into();
    let suffix = crate::presentation::quote_suffixes(
        &html,
        s(&source["body"]["content"]),
        crate::presentation::DEFAULT_HTML_STYLE,
        crate::presentation::DEFAULT_DISPLAY_TIMEZONE,
        crate::presentation::DEFAULT_MAX_QUOTED_HTML_BYTES,
    )
    .expect("source quote")
    .remove(1);
    let mut m = message(&p);
    m["body"]["content"] = format!("{}\n{suffix}", s(&p["body"])).into();
    m["internetMessageHeaders"]
        .as_array_mut()
        .expect("headers")
        .push(object([
            ("name", HTML_FORMAT_HEADER.into()),
            ("value", HTML_QUOTED.into()),
        ]));
    for changed in [false, true] {
        let mut observed = m.clone();
        if changed {
            observed["body"]["content"] = format!(
                "{}\nFrom: Unrelated\nSent: date\nTo: Owner\nOther source.",
                s(&observed["body"]["content"])
            )
            .into();
        }
        let mut responses = vec![page(vec![source.clone()]), response(html.clone())];
        if !changed {
            responses.push(page(vec![]));
        }
        parity(
            "matches",
            vec![observed.clone(), p.clone()],
            responses,
            |b| {
                let result = b.matches(&observed, &p, false)?;
                assert_eq!(result, !changed);
                Ok(result.into())
            },
        );
    }
}

#[test]
fn python_parity_new_recipient_suppresses_source_in_both_alternatives() {
    let mut p = reply_packet();
    p["attachments"] = Value::Array(vec![]);
    let source = inbound(&p);
    p["cc"] = vec![Value::from("new@example.invalid")].into();
    let mut observed = message(&p);
    observed["internetMessageHeaders"]
        .as_array_mut()
        .expect("headers")
        .push(object([
            ("name", crate::presentation::HTML_FORMAT_HEADER.into()),
            ("value", crate::presentation::HTML_LETTER.into()),
        ]));
    parity_with_kwargs(
        "create_draft",
        vec![p.clone(), "stable-attempt".into()],
        object([("quote_source", true.into())]),
        vec![
            page(vec![source.clone()]),
            response(html_source(source)),
            response(object([("id", observed["id"].clone())])),
            response(observed),
            page(vec![]),
        ],
        |b| {
            let result = b.create(&p, "stable-attempt", None, true)?;
            let mime = &b.graph.transport.calls[2]["body"];
            assert_eq!(
                mime["body"],
                format!("{}\n", s(&p["body"]).trim_end_matches('\n'))
            );
            assert!(!s(&mime["html"]).contains("appendonsend"));
            assert_eq!(
                mime["mime"][crate::presentation::HTML_FORMAT_HEADER],
                crate::presentation::HTML_LETTER
            );
            Ok(result)
        },
    );
}

#[test]
fn saved_owner_mathesis_and_receipt_read_bound_match_python() {
    for (bound, introduction_only) in [(false, false), (true, false), (false, true)] {
        let mut p = reply_packet();
        if !bound {
            p["body"] = format!(
                "{}\nYou may submit a short note or a conjecture",
                s(&p["body"])
            )
            .into();
        }
        let mut newer = inbound(&p);
        newer["id"] = "newer".into();
        newer["conversationId"] = "another-thread".into();
        newer["receivedDateTime"] = if introduction_only {
            inbound(&p)["receivedDateTime"].clone()
        } else {
            "2033-05-18T03:31:00Z".into()
        };
        let count = if bound {
            delivery::owner_drafts::RECEIPT_READ_LIMIT + 1
        } else {
            1
        };
        let receipts: Vec<_> = (0..count)
            .map(|i| {
                object([
                    ("remote_id", format!("saved-{i}").into()),
                    ("conversationId", newer["conversationId"].clone()),
                    ("sender", p["sender"].clone()),
                    ("recipients", p["to"].clone()),
                ])
            })
            .collect();
        let mut request = object([
            ("inputs", object([])),
            ("owner_draft", object([("saved_replies", receipts.into())])),
        ]);
        if introduction_only {
            request["owner_draft"]["introduction_drafts"] =
                request["owner_draft"]["saved_replies"].clone();
            request["owner_draft"]["saved_replies"] = Value::Array(vec![]);
        }
        let mut responses = vec![
            response(object([("mail", p["sender"].clone())])),
            page(vec![inbound(&p)]),
            page(vec![newer.clone()]),
            page(vec![]),
            page(vec![]),
        ];
        if introduction_only {
            responses.extend([page(vec![newer.clone()]), page(vec![]), page(vec![])]);
        }
        for i in 0..count.min(delivery::owner_drafts::RECEIPT_READ_LIMIT) {
            let mut draft = message(&p);
            draft["id"] = format!("saved-{i}").into();
            draft["conversationId"] = "another-thread".into();
            draft["parentFolderId"] = "drafts-folder".into();
            if bound {
                draft["createdDateTime"] = "2033-05-18T03:30:00Z".into();
            }
            responses.push(response(draft));
            if i == 0 {
                responses.push(response(object([("id", "drafts-folder".into())])));
            }
        }
        if !bound && !introduction_only {
            responses.extend([page(vec![newer]), page(vec![]), page(vec![])]);
        }
        let mut settings = box_with(vec![]).settings;
        settings["cross_conversation_guard"] = true.into();
        parity_with_settings(
            "preflight",
            vec![p.clone(), request.clone()],
            object([]),
            responses,
            settings,
            |b| {
                let result = b.preflight(&p, &request, None);
                assert!(result.is_err());
                assert!(
                    format!("{:?}", result.as_ref().unwrap_err().summary).contains(if bound {
                        "receipt read bound"
                    } else {
                        "Another saved owner draft contains the Mathesis paragraph"
                    })
                );
                result
            },
        );
    }
}

#[test]
fn sent_mathesis_evidence_takes_priority_over_unsent_drafts() {
    let mut p = reply_packet();
    p["body"] = format!(
        "{}\nYou may submit a short note or a conjecture",
        s(&p["body"])
    )
    .into();
    let mut sent = message(&p);
    sent["isDraft"] = false.into();
    sent["internetMessageId"] = "<sent-introduction>".into();
    let request = object([
        (
            "inputs",
            object([("latest_sent_message_id", sent["internetMessageId"].clone())]),
        ),
        (
            "owner_draft",
            object([(
                "saved_replies",
                vec![object([
                    ("remote_id", "unsent-introduction".into()),
                    ("conversationId", "another-thread".into()),
                    ("sender", p["sender"].clone()),
                    ("recipients", p["to"].clone()),
                ])]
                .into(),
            )]),
        ),
    ]);
    parity(
        "preflight",
        vec![p.clone(), request.clone()],
        vec![
            response(object([("mail", p["sender"].clone())])),
            page(vec![inbound(&p), sent]),
        ],
        |b| {
            let result = b.preflight(&p, &request, None);
            assert!(
                format!("{:?}", result.as_ref().unwrap_err().summary).contains(
                    "Mathesis was already introduced to this correspondent in <sent-introduction>"
                )
            );
            result
        },
    );
}

#[test]
fn mathesis_citations_and_invitations_match_python_preflight() {
    let root = "https://mathesis.example.org/";
    let citation = "See https://mathesis.example.org/papers/invented-note?version=3.";
    let invitation = "We recently launched Mathesis (https://mathesis.example.org/). You may submit a short note or a conjecture bothering you.";
    for (earlier, outgoing, blocked) in [
        (invitation, citation, false),
        (invitation, root, true),
        (invitation, "https://mathesis.example.org", true),
        (
            invitation,
            "You may submit a short note or a conjecture bothering you.",
            true,
        ),
        (citation, invitation, false),
    ] {
        let mut p = reply_packet();
        p["sender"] = "owner@example.org".into();
        p["to"] = vec![Value::from("author@example.org")].into();
        p["cc"] = Value::Array(vec![]);
        p["body"] = outgoing.into();
        let mut sent = message(&p);
        sent["isDraft"] = false.into();
        sent["internetMessageId"] = "<earlier@example.org>".into();
        sent["body"]["content"] = earlier.into();
        let request = object([(
            "inputs",
            object([("latest_sent_message_id", sent["internetMessageId"].clone())]),
        )]);
        let mut responses = vec![
            response(object([("mail", p["sender"].clone())])),
            page(vec![inbound(&p), sent]),
        ];
        if earlier == citation {
            responses.extend([page(vec![]), page(vec![]), page(vec![])]);
        }
        let settings = object([
            ("account", p["sender"].clone()),
            ("reconciled", true.into()),
            ("mathesis_base_url", root.into()),
        ]);
        parity_with_settings(
            "preflight",
            vec![p.clone(), request.clone()],
            object([]),
            responses,
            settings,
            |b| {
                let result = b.preflight(&p, &request, None);
                assert_eq!(result.is_err(), blocked);
                if blocked {
                    assert_eq!(
                        result.as_ref().unwrap_err().summary["reason"],
                        "Mathesis was already introduced to this correspondent in <earlier@example.org> at 2033-05-18T03:33:21Z; revise the letter without the Mathesis paragraph"
                    );
                }
                result
            },
        );
    }
}

#[test]
fn saved_mathesis_citations_and_invitations_match_python_preflight() {
    let root = "https://mathesis.example.org/";
    let citation = "See https://mathesis.example.org/papers/invented-note?version=3.";
    let invitation = "You may submit a short note or a conjecture bothering you.";
    for (saved, outgoing, blocked) in [
        (citation, invitation, false),
        (invitation, citation, false),
        (invitation, invitation, true),
    ] {
        let mut p = reply_packet();
        p["sender"] = "owner@example.org".into();
        p["to"] = vec![Value::from("author@example.org")].into();
        p["cc"] = Value::Array(vec![]);
        p["body"] = outgoing.into();
        let mut draft = message(&p);
        draft["id"] = "saved-draft".into();
        draft["conversationId"] = "other".into();
        draft["parentFolderId"] = "drafts-folder".into();
        draft["body"]["content"] = saved.into();
        let request = object([
            ("inputs", object([])),
            (
                "owner_draft",
                object([(
                    "introduction_drafts",
                    vec![object([
                        ("remote_id", draft["id"].clone()),
                        ("conversationId", draft["conversationId"].clone()),
                        ("sender", p["sender"].clone()),
                        ("recipients", p["to"].clone()),
                    ])]
                    .into(),
                )]),
            ),
        ]);
        let mut responses = vec![
            response(object([("mail", p["sender"].clone())])),
            page(vec![inbound(&p)]),
        ];
        if outgoing == invitation {
            responses.extend([
                page(vec![]),
                page(vec![]),
                page(vec![]),
                response(draft),
                response(object([("id", "drafts-folder".into())])),
            ]);
        }
        let settings = object([
            ("account", p["sender"].clone()),
            ("reconciled", true.into()),
            ("mathesis_base_url", root.into()),
        ]);
        parity_with_settings(
            "preflight",
            vec![p.clone(), request.clone()],
            object([]),
            responses,
            settings,
            |b| {
                let result = b.preflight(&p, &request, None);
                assert_eq!(result.is_err(), blocked);
                if blocked {
                    assert_eq!(
                        result.as_ref().unwrap_err().summary["reason"],
                        "Another saved owner draft contains the Mathesis paragraph in saved-draft; retry after that paragraph is removed or the draft is resolved"
                    );
                }
                result
            },
        );
    }
}

fn reviewed_replacement(fixture: &Value, chain: bool, anchor: &Value) -> (Value, Value, Value) {
    let mut case = parsed(
        r#"{
        "config":{"firstcontact":{"paper_held":{"mode":"thread-reply"}},
            "kinds":{"reply":true,"firstcontact":true},"automation":{"automatic_mail":true}},
        "now":2000000000,"initial_files":{},
        "initial_rows":{"task_events":{"rows":[]},"pipeline_state":{"rows":[]},
            "sqlite_sequence":{"rows":[]},"tasks":{"rows":[{
            "id":"invented-reply","kind":"reply","state":"awaiting-mailbox","revision":2,
            "request":{"id":"invented-reply","kind":"reply","owner":"invented-alden","inputs":{}},
            "data":{"result":{"outcome":"completed","routing":{"mail":"auto"}},
                "review":{"verdict":"PASS","binding":{"task_id":"invented-reply"}}}
        }]}}
    }"#,
    );
    let mut tables = fixture["tables"].clone();
    let contacts = tables["contacts"]["contacts"].as_array_mut().unwrap();
    contacts[0]["hub"]["undeliverable_addresses"] = parsed(r#"[{"email":"old@example.invalid"}]"#);
    let mut predecessor = 0;
    for address in ["mid@example.invalid", "new@example.invalid"] {
        if !chain && address == "mid@example.invalid" {
            continue;
        }
        let old = &mut contacts[predecessor];
        old["relationship"]["aliases"] = vec![Value::from(address)].into();
        old["hub"]["superseded_addresses"] = vec![object([
            ("email", old["email"].clone()),
            ("current", address.into()),
            ("evidence", "https://example.invalid/profile".into()),
        ])]
        .into();
        predecessor = contacts.len();
        contacts.push(object([
            ("id", address.into()),
            ("name", "Alden Rowan".into()),
            ("email", address.into()),
        ]));
    }
    let mut prior = parsed(
        r#"{"id":"invented-held","kind":"firstcontact","state":"held",
        "revision":2,"data":{"reason":"paper-author-already-contacted"}}"#,
    );
    prior["request"]["inputs"] = fixture["inputs"].clone();
    let edits = outreach_core::paper_held::plan(&object([
        ("rows", vec![prior].into()),
        ("config", case["config"].clone()),
        ("tables", tables.clone()),
    ]))
    .unwrap();
    let plan = &edits[0]["selection"]["converted_firstcontact"];
    assert_eq!(plan["to"], parsed(r#"["new@example.invalid"]"#));
    let mut p = reply_packet();
    p["to"] = plan["to"].clone();
    p["cc"] = plan["cc"].clone();
    p["thread_id"] = anchor["conversationId"].clone();
    p["latest_inbound_message_id"] = anchor["internetMessageId"].clone();
    p["user_decision_ever"] = false.into();
    p["attachments"] = Value::Array(vec![]);
    case["workflow"] = "a".repeat(64).into();
    let hash = case["workflow"].clone();
    let row = &mut case["initial_rows"]["tasks"]["rows"][0];
    row["request"]["workflow_hash"] = hash.clone();
    row["request"]["inputs"]["converted_firstcontact"] = plan.clone();
    row["request"]["inputs"]["thread_record"] = tables["threads"]["lines"][0].clone();
    row["data"]["thread_inputs"]["latest_sent_message_id"] =
        fixture["sent"]["internetMessageId"].clone();
    row["data"]["result"]["packet"] = p.clone();
    row["data"]["review"]["binding"]["workflow_hash"] = hash;
    row["data"]["review"]["binding"]["result_hash"] =
        outreach_canon::digest(&row["data"]["result"])
            .unwrap()
            .into();

    (case, tables, p)
}

fn replacement_responses(packet: &Value, thread: Vec<Value>, anchor: &Value) -> Vec<Value> {
    let mut draft = message(packet);
    draft["conversationId"] = packet["thread_id"].clone();
    let mut responses = vec![
        response(object([("mail", packet["sender"].clone())])),
        page(thread.clone()),
    ];
    // The replacement and any new Cc each need three history reads
    // and a fresh draft conflict check.
    for _ in array(&packet["to"]).iter().chain(array(&packet["cc"])) {
        responses.extend([page(vec![]), page(vec![]), page(vec![]), page(vec![])]);
    }
    responses.extend([
        page(thread),
        response(anchor.clone()),
        response(object([("id", draft["id"].clone())])),
        response(draft),
        page(vec![]),
        response(object([])),
    ]);
    responses
}

#[test]
fn converted_review_keeps_new_mail_and_planned_cc_bounces() {
    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_supersession.json"
    ));
    for vector in array(&fixture["keep_inbound"]) {
        let mut input = fixture.clone();
        if let Some(cc) = vector.get("cc") {
            input["tables"]["contacts"]["contacts"]
                .as_array_mut()
                .unwrap()
                .push(object([
                    ("id", "invented-briar".into()),
                    ("name", "Briar Vale".into()),
                    ("email", cc.clone()),
                ]));
            input["inputs"]["recipient_emails"]
                .as_array_mut()
                .unwrap()
                .push(cc.clone());
        }
        let (mut case, mut tables, packet) = reviewed_replacement(&input, false, &fixture["sent"]);
        let contacts = tables["contacts"]["contacts"].as_array_mut().unwrap();
        if let Some(cc) = vector.get("cc") {
            assert_eq!(array(&packet["cc"]), std::slice::from_ref(cc));
            if vector["recorded"] == true {
                let row = contacts.iter_mut().find(|r| r["email"] == *cc).unwrap();
                row["hub"]["undeliverable_addresses"] =
                    vec![object([("email", cc.clone())])].into();
            }
        }
        if let Some(sender) = vector.get("register") {
            contacts.push(object([
                ("id", "invented-celyn".into()),
                ("name", "Celyn Vale".into()),
                ("email", sender.clone()),
            ]));
        }
        if let Some(sender) = vector.get("alias") {
            contacts[0]["relationship"]["aliases"]
                .as_array_mut()
                .unwrap()
                .push(sender.clone());
        }
        // Staged inputs cannot supply or override the writer's registry context.
        case["initial_rows"]["tasks"]["rows"][0]["request"]["bounce_context"] = parsed(
            r#"{"registered_senders":[],"planned":["unrelated@example.invalid"],"reply_refusals":[],
                "unavailable":["old@example.invalid","briar@example.invalid"]}"#,
        );
        for (name, table) in tables.as_object().unwrap() {
            case["initial_files"][format!("tables/{name}.json")] =
                STANDARD.encode(json(table).unwrap()).into();
        }
        let mut incoming = fixture["newer"].clone();
        for (key, value) in vector["patch"].as_object().unwrap() {
            incoming[key] = value.clone();
        }
        let mut sent = fixture["sent"].clone();
        let mut b = box_with(if vector["keep"] == false {
            replacement_responses(&packet, vec![sent.clone(), incoming], &sent)
        } else {
            sent["ccRecipients"] = message(&packet)["ccRecipients"].clone();
            vec![
                response(object([("mail", packet["sender"].clone())])),
                page(vec![sent, incoming]),
            ]
        });
        let (ledger, _) = core_delivery(&case, &mut b, false);
        let row = &ledger["tasks"]["rows"][0];
        assert!(b.graph.transport.responses.is_empty(), "{}", vector["name"]);
        if vector["keep"] == false {
            assert_eq!(
                ledger["attempts"]["rows"][0]["status"], "accepted",
                "{}",
                vector["name"]
            );
            continue;
        }
        assert_eq!(row["state"], "held", "{}", vector["name"]);
        assert_eq!(
            row["data"]["hold_reason"], "A newer incoming message requires a new reply/review",
            "{}",
            vector["name"]
        );
        assert!(array(&ledger["attempts"]["rows"]).is_empty());
        assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
    }
}

#[test]
fn converted_hydration_ignores_the_bounce_before_attachment_selection() -> StageResult<()> {
    use intake::attachments::{InputFile, Inputs};
    use outreach_core::{Environment, ingest::Replay};
    struct NoAttachments;
    impl Inputs for NoAttachments {
        fn assets(&mut self, _: &str) -> StageResult<Value> {
            panic!("Unexpected attachment lookup")
        }
        fn download(&mut self, _: &str, _: &str) -> StageResult<Vec<u8>> {
            panic!("Unexpected attachment download")
        }
        fn upload(&mut self, _: Vec<InputFile>, _: &str, _: &mut Value) -> StageResult<()> {
            panic!("Unexpected attachment upload")
        }
    }
    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_supersession.json"
    ));
    let sent = &fixture["sent"];
    let (case, tables, _) = reviewed_replacement(&fixture, false, sent);
    let mut row = case["initial_rows"]["tasks"]["rows"][0].clone();
    let record = &tables["threads"]["lines"][0];
    row["request"]["inputs"]["thread_ref"] = object([
        ("thread_id", record["id"].clone()),
        ("last_out", record["last_out"].clone()),
        (
            "internetMessageIds",
            vec![sent["internetMessageId"].clone()].into(),
        ),
    ]);
    let env = Environment {
        config: case["config"].clone(),
        tables,
        workflow: &|_| unreachable!(),
    };
    let mut replay = Replay::new(
        case["initial_rows"].clone(),
        0,
        1.,
        &env,
        &|_| unreachable!(),
    );
    for incoming in [false, true] {
        let mut messages = vec![sent.clone()];
        if incoming {
            messages.push(fixture["incoming"].clone());
        }
        let expected = messages.clone();
        messages.push(fixture["bounce"].clone());
        let mut b = box_with(vec![
            response(object([("mail", "sender@example.invalid".into())])),
            page(vec![sent.clone()]),
            page(messages),
        ]);
        let resolved = intake::resolve(&row, &mut replay, &mut b, &mut NoAttachments, false)?;
        assert_eq!(array(&resolved["thread"]), expected);
        assert_eq!(
            resolved["latest_inbound_message_id"],
            expected.last().unwrap()["internetMessageId"]
        );
        assert_eq!(resolved["reply_source_direction"] == "outgoing", !incoming);
        assert!(b.graph.transport.responses.is_empty());
    }
    let mut newer = fixture["newer"].clone();
    newer["subject"] = "Returned mail: my old address".into();
    let mut b = box_with(vec![
        response(object([("mail", "sender@example.invalid".into())])),
        page(vec![sent.clone()]),
        page(vec![sent.clone(), newer.clone()]),
    ]);
    let err = intake::resolve(&row, &mut replay, &mut b, &mut NoAttachments, false).unwrap_err();
    assert_eq!(
        err.summary["reason"],
        "Latest sender is outside the selected thread correspondents"
    );

    newer["from"] = fixture["incoming"]["from"].clone();
    newer["hasAttachments"] = true.into();
    let mut b = box_with(vec![
        response(object([("mail", "sender@example.invalid".into())])),
        page(vec![sent.clone()]),
        page(vec![sent.clone(), newer.clone()]),
        page(array(&fixture["bounce"]["attachments"]).to_vec()),
    ]);
    let err = intake::resolve(&row, &mut replay, &mut b, &mut NoAttachments, false).unwrap_err();
    assert_eq!(err.summary["type"], "UnsupportedThreadAttachments");
    assert!(b.graph.transport.responses.is_empty());

    let mut env = env;
    env.tables["refusals"]["refusals"] =
        parsed(r#"[{"id":"invented-stop","active":true,"emails":["briar@example.invalid"]}]"#);
    let mut replay = Replay::new(
        case["initial_rows"].clone(),
        0,
        1.,
        &env,
        &|_| unreachable!(),
    );
    newer["hasAttachments"] = false.into();
    newer["ccRecipients"] = parsed(r#"[{"emailAddress":{"address":"briar@example.invalid"}}]"#);
    let mut b = box_with(vec![
        response(object([("mail", "sender@example.invalid".into())])),
        page(vec![sent.clone()]),
        page(vec![sent.clone(), newer]),
    ]);
    let err = intake::resolve(&row, &mut replay, &mut b, &mut NoAttachments, false).unwrap_err();
    assert_eq!(
        err.summary["reason"],
        "Current conversation has an active table-3 refusal: briar@example.invalid"
    );
    // The unregistered postmaster's off-plan notice would otherwise be
    // omitted, including its attachment and the refused Cc.
    let mut bounce = fixture["bounce"].clone();
    bounce["ccRecipients"] = parsed(r#"[{"emailAddress":{"address":"briar@example.invalid"}}]"#);
    let mut b = box_with(vec![
        response(object([("mail", "sender@example.invalid".into())])),
        page(vec![sent.clone()]),
        page(vec![sent.clone(), bounce]),
    ]);
    let err = intake::resolve(&row, &mut replay, &mut b, &mut NoAttachments, false).unwrap_err();
    assert_eq!(
        err.summary["reason"],
        "Current conversation has an active table-3 refusal: briar@example.invalid"
    );
    assert!(b.graph.transport.responses.is_empty());
    Ok(())
}

#[test]
fn converted_preflight_checks_refusals_before_excluding_a_bounce() {
    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_supersession.json"
    ));
    for emails in [
        parsed(r#"["dara@example.invalid"]"#),
        parsed(r#"["postmaster@example.invalid","dara@example.invalid"]"#),
    ] {
        let (mut case, mut tables, packet) =
            reviewed_replacement(&fixture, false, &fixture["sent"]);
        tables["refusals"]["refusals"] = vec![object([
            ("id", "invented-stop".into()),
            ("active", true.into()),
            ("emails", emails),
        ])]
        .into();
        for (name, table) in tables.as_object().unwrap() {
            case["initial_files"][format!("tables/{name}.json")] =
                STANDARD.encode(json(table).unwrap()).into();
        }
        let mut bounce = fixture["bounce"].clone();
        bounce["ccRecipients"] = parsed(r#"[{"emailAddress":{"address":"dara@example.invalid"}}]"#);
        let mut b = box_with(vec![
            response(object([("mail", packet["sender"].clone())])),
            page(vec![fixture["sent"].clone(), bounce]),
        ]);
        let (ledger, _) = core_delivery(&case, &mut b, false);
        let row = &ledger["tasks"]["rows"][0];
        assert_eq!(row["state"], "held");
        assert_eq!(
            row["data"]["hold_reason"],
            "Current conversation has an active table-3 refusal: dara@example.invalid"
        );
        assert!(array(&ledger["attempts"]["rows"]).is_empty());
        assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
    }
}

fn replacement_request(case: &Value, tables: Value) -> Value {
    let row = &case["initial_rows"]["tasks"]["rows"][0];
    let mut request = row["request"].clone();
    request["inputs"]["latest_sent_message_id"] =
        row["data"]["thread_inputs"]["latest_sent_message_id"].clone();
    let context = outreach_core::paper_held::recipient_check(&object([
        ("phase", "mailbox-context".into()),
        ("tables", tables),
        (
            "converted",
            request["inputs"]["converted_firstcontact"].clone(),
        ),
    ]));
    for (key, value) in context["context"].as_object().unwrap() {
        request[key] = value.clone();
    }
    request
}

#[test]
fn converted_preflight_and_draft_require_refusal_list() {
    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_supersession.json"
    ));
    let sent = &fixture["sent"];
    let (case, tables, packet) = reviewed_replacement(&fixture, false, sent);
    let request = replacement_request(&case, tables);
    let mut missing = request["bounce_context"].clone();
    assert_eq!(missing["reply_refusals"], parsed("[]"));
    missing
        .as_object_mut()
        .unwrap()
        .shift_remove("reply_refusals");
    for invalid in [
        Value::Null,
        object([]),
        missing,
        parsed(r#"{"reply_refusals":null}"#),
        parsed(r#"{"reply_refusals":{}}"#),
        parsed(r#"{"reply_refusals":[null]}"#),
    ] {
        let mut incomplete = request.clone();
        incomplete["bounce_context"] = invalid.clone();
        let mut b = box_with(vec![
            response(object([("mail", packet["sender"].clone())])),
            page(vec![sent.clone()]),
        ]);
        let err = b.preflight(&packet, &incomplete, None).unwrap_err();
        assert!(s(&err.summary["reason"]).contains("reply_refusals"));
        assert!(b.converted_reply_packet.is_none());
        assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));

        let mut b = box_with(vec![
            response(object([("mail", packet["sender"].clone())])),
            page(vec![sent.clone()]),
            page(vec![]),
            page(vec![]),
            page(vec![]),
            page(vec![sent.clone()]),
        ]);
        b.preflight(&packet, &request, None).unwrap();
        b.converted_reply_packet.as_mut().unwrap().bounce_context = invalid;
        let err = b
            .create(&packet, "invented-attempt", None, false)
            .unwrap_err();
        assert!(s(&err.summary["reason"]).contains("reply_refusals"));
        assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
    }
}

#[test]
fn converted_draft_rechecks_newer_inbound_and_refusals_for_both_anchor_directions() {
    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_supersession.json"
    ));
    for incoming in [false, true] {
        let mut rows = vec![fixture["sent"].clone()];
        if incoming {
            rows.push(fixture["incoming"].clone());
        }
        let mut source = rows.last().unwrap().clone();
        let (case, mut tables, packet) = reviewed_replacement(&fixture, false, &source);
        tables["refusals"]["refusals"] =
            parsed(r#"[{"id":"invented-stop","active":true,"emails":["dara@example.invalid"]}]"#);
        rows.push(fixture["bounce"].clone());
        let request = replacement_request(&case, tables);
        let draft_error = |reads: Vec<Value>| {
            let mut responses = vec![
                response(object([("mail", packet["sender"].clone())])),
                page(rows.clone()),
                page(vec![]),
                page(vec![]),
                page(vec![]),
            ];
            responses.extend(reads);
            let mut b = box_with(responses);
            b.preflight(&packet, &request, None).unwrap();
            let err = b
                .create(&packet, "invented-attempt", None, true)
                .unwrap_err();
            assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
            assert!(b.graph.transport.responses.is_empty());
            err.summary
        };
        let mut later = fixture["newer"].clone();
        later["subject"] = "Returned mail: a correction".into();
        let mut fresh = rows.clone();
        fresh.push(later);
        assert_eq!(
            draft_error(vec![page(fresh)])["message"],
            "A newer incoming message requires a new reply/review"
        );

        // The anchor can stay unchanged while a refused Cc first appears
        // on the excluded notice or on the final read of the source.
        let refusal = "Current conversation has an active table-3 refusal: dara@example.invalid";
        let copied = parsed(r#"[{"emailAddress":{"address":"dara@example.invalid"}}]"#);
        let mut older = rows.clone();
        let bounce = older.last_mut().unwrap();
        bounce["receivedDateTime"] = "2026-11-30T00:00:00Z".into();
        bounce["ccRecipients"] = copied.clone();
        assert_eq!(draft_error(vec![page(older)])["reason"], refusal);
        source["ccRecipients"] = copied;
        assert_eq!(
            draft_error(vec![page(rows.clone()), response(source)])["reason"],
            refusal
        );
    }
}

#[test]
fn only_converted_replies_turn_a_refresh_block_into_a_terminal_hold() {
    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_supersession.json"
    ));
    let mut source = fixture["incoming"].clone();
    source["from"]["emailAddress"]["address"] = "new@example.invalid".into();
    let mut newer = source.clone();
    newer["internetMessageId"] = "<later@example.invalid>".into();
    newer["receivedDateTime"] = "2026-12-04T00:00:00Z".into();
    for converted in [false, true] {
        let (mut case, tables, p) = reviewed_replacement(&fixture, false, &source);
        if !converted {
            case["initial_rows"]["tasks"]["rows"][0]["request"]["inputs"]
                .as_object_mut()
                .unwrap()
                .shift_remove("converted_firstcontact");
        }
        for (name, table) in tables.as_object().unwrap() {
            case["initial_files"][format!("tables/{name}.json")] =
                STANDARD.encode(json(table).unwrap()).into();
        }
        let mut b = box_with(vec![
            response(object([("mail", p["sender"].clone())])),
            page(vec![fixture["sent"].clone(), source.clone()]),
            page(vec![]),
            page(vec![fixture["sent"].clone(), source.clone(), newer.clone()]),
        ]);
        // Only 15 seconds remain when the queue checks the preflight window.
        b.graph.runtime.at = Some(2_000_000_000. - 45.);
        let (ledger, _) = core_delivery(&case, &mut b, false);
        let row = &ledger["tasks"]["rows"][0];
        assert_eq!(
            row["data"]["last_error"],
            "A newer incoming message requires a new reply/review"
        );
        assert_eq!(
            row["state"],
            if converted {
                "held"
            } else {
                "awaiting-mailbox"
            }
        );
        assert_eq!(row["data"]["hold_kind"] == "delivery-terminal", converted);
        assert!(array(&ledger["attempts"]["rows"]).is_empty());
        assert!(b.graph.transport.responses.is_empty());
        assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
    }
}

#[test]
fn converted_reply_checks_supersession_against_the_live_thread_and_registry() {
    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_supersession.json"
    ));
    for mode in [
        "direct",
        "chain",
        "inbound",
        "bounce",
        "inbound-bounce",
        "inbound-old-event",
        "inbound-new-event",
        "inbound-legacy-event",
        "unlinked",
        "bounced",
        "different-contact",
        "contacted",
    ] {
        let mut thread = vec![fixture["sent"].clone()];
        if mode.starts_with("inbound") {
            thread.push(fixture["incoming"].clone());
        }
        let anchor = thread.last().unwrap().clone();
        if mode.ends_with("bounce") {
            thread.push(fixture["bounce"].clone());
        }
        let (mut case, mut tables, p) = reviewed_replacement(&fixture, mode == "chain", &anchor);
        let scholar =
            outreach_canon::digest(&parsed(r#"["firstcontact-scholar","invented-alden"]"#))
                .unwrap();
        case["initial_rows"]["reservations"]["rows"] = vec![object([
            ("token", scholar.clone().into()),
            ("item", "invented-original".into()),
        ])]
        .into();
        let contacts = &mut tables["contacts"]["contacts"];
        let hold = match mode {
            "inbound-old-event" | "inbound-new-event" | "inbound-legacy-event" => {
                let evidence = match mode {
                    "inbound-old-event" => {
                        r#"{"sender":"old@example.invalid","message_id":"<answer@example.invalid>","evidence_ref":"graph:thread:invented-inbound"}"#
                    }
                    "inbound-new-event" => {
                        r#"{"sender":"new@example.invalid","message_id":"<another@example.invalid>","evidence_ref":"graph:thread:invented-another"}"#
                    }
                    _ => "graph:thread:invented-inbound; <answer@example.invalid>",
                };
                // Reconciliation can store mail from OLD on NEW's alias row.
                contacts[1]["hub"]["events"] = vec![object([
                    ("kind", "reply".into()),
                    ("at", "2026-12-02".into()),
                    ("evidence", evidence.into()),
                ])]
                .into();
                (mode != "inbound-old-event").then_some("already-contacted-use-the-existing-thread")
            }
            "unlinked" => {
                // A staged projection cannot outlive the registry link.
                case["initial_rows"]["tasks"]["rows"][0]["request"]["to_predecessors"] =
                    parsed(r#"{"new@example.invalid":["old@example.invalid"]}"#);
                contacts[0]["hub"]["superseded_addresses"] = Value::Array(vec![]);
                Some("absent from the conversation")
            }
            "different-contact" => {
                contacts[0]["relationship"]["aliases"] = Value::Array(vec![]);
                Some("absent from the conversation")
            }
            "bounced" => {
                contacts[1]["hub"]["undeliverable_addresses"] =
                    parsed(r#"[{"email":"new@example.invalid"}]"#);
                Some("undeliverable-address")
            }
            "contacted" => {
                contacts[1]["relationship"]["last_sent"] = "2026-11-01".into();
                contacts[1]["relationship"]["last_sent_message_id"] =
                    "<other@example.invalid>".into();
                Some("already-contacted-use-the-existing-thread")
            }
            _ => None,
        };
        for (name, table) in tables.as_object().unwrap() {
            case["initial_files"][format!("tables/{name}.json")] =
                STANDARD.encode(json(table).unwrap()).into();
        }
        let mut b = box_with(replacement_responses(&p, thread, &anchor));
        let (ledger, _) = core_delivery(&case, &mut b, false);
        let row = &ledger["tasks"]["rows"][0];
        if let Some(reason) = hold {
            assert_eq!(row["state"], "held", "{mode}: {row}");
            assert!(
                s(&row["data"]["hold_reason"]).contains(reason),
                "{mode}: {row}"
            );
            assert!(b.graph.transport.calls.iter().all(|c| c["method"] == "GET"));
        } else {
            assert_eq!(
                ledger["attempts"]["rows"][0]["status"], "accepted",
                "{mode}: {row}"
            );
            assert_eq!(row["data"]["recipient_exception"]["added"], p["to"]);
            assert_eq!(
                row["data"]["recipient_exception"]["superseded_to"],
                parsed(r#"{"new@example.invalid":["old@example.invalid"]}"#)
            );
            let reservations = array(&ledger["reservations"]["rows"]);
            assert_eq!(
                reservations.iter().find(|r| r["token"] == scholar).unwrap()["item"],
                "invented-original"
            );
            let pair = outreach_canon::digest(&parsed(
                r#"["firstcontact","new@example.invalid","invented-result"]"#,
            ))
            .unwrap();
            assert!(
                reservations
                    .iter()
                    .any(|r| r["token"] == pair && r["item"] == row["id"])
            );
            assert!(b.graph.transport.responses.is_empty());
            let mime = &b
                .graph
                .transport
                .calls
                .iter()
                .find(|c| c["method"] == "POST")
                .unwrap()["body"];
            assert_eq!(mime["mime"]["in-reply-to"], anchor["internetMessageId"]);
            assert_eq!(
                mime["mime"][presentation::HTML_FORMAT_HEADER],
                presentation::HTML_LETTER
            );
            for part in ["body", "html"] {
                assert!(!s(&mime[part]).contains(s(&anchor["body"]["content"])));
                assert!(!s(&mime[part]).contains("Final-Recipient"));
            }
            if mode.starts_with("inbound") {
                assert!(presentation::can_quote(
                    &anchor,
                    &["old@example.invalid".into()]
                ));
                assert!(!presentation::can_quote(&anchor, array(&p["to"])));
            }
        }
    }
}

#[test]
fn converted_reply_recipient_and_sent_anchor_parity() {
    let mut p = reply_packet();
    p["sender"] = "sender@example.org".into();
    p["to"] = vec![Value::from("alden@example.org")].into();
    p["cc"] = vec![Value::from("briar@example.org")].into();
    p["latest_inbound_message_id"] = "<invented-anchor@example.org>".into();
    p["attachments"] = Value::Array(vec![]);
    let mut incoming = inbound(&p);
    incoming["ccRecipients"] = parsed(r#"[{"emailAddress":{"address":"observer@example.org"}}]"#);
    let mut sent = message(&p);
    sent["id"] = "invented-sent".into();
    sent["internetMessageId"] = p["latest_inbound_message_id"].clone();
    sent["isDraft"] = false.into();
    sent["ccRecipients"] = Value::Array(vec![]);
    sent["internetMessageHeaders"] = Value::Array(vec![]);
    let settings = parsed(r#"{"account":"sender@example.org","reconciled":true}"#);
    let owner = response(parsed(r#"{"mail":"sender@example.org"}"#));
    for (source, outgoing) in [(incoming, false), (sent.clone(), true)] {
        assert!(!presentation::can_quote(
            &source,
            &[
                Value::from("alden@example.org"),
                Value::from("briar@example.org")
            ],
        ));
        let replaced = if outgoing {
            Value::Array(vec![])
        } else {
            parsed(r#"["observer@example.org"]"#)
        };
        let mut request = parsed(
            r#"{"inputs":{"converted_firstcontact":{"to":["alden@example.org"],"cc":["briar@example.org"]}}}"#,
        );
        if outgoing {
            request["inputs"]["latest_sent_message_id"] = source["internetMessageId"].clone();
        }
        request["bounce_context"]["reply_refusals"] = Value::Array(vec![]);
        for cc in [
            p["cc"].clone(),
            Value::Array(vec![]),
            vec![
                Value::from("briar@example.org"),
                Value::from("observer@example.org"),
            ]
            .into(),
        ] {
            let mut packet = p.clone();
            packet["cc"] = cc.clone();
            parity_with_settings(
                "preflight",
                vec![packet.clone(), request.clone()],
                object([]),
                if cc == p["cc"] {
                    vec![
                        owner.clone(),
                        page(vec![source.clone()]),
                        page(vec![]),
                        page(vec![]),
                        page(vec![]),
                    ]
                } else {
                    vec![owner.clone(), page(vec![source.clone()])]
                },
                settings.clone(),
                |b| {
                    let result = b.preflight(&packet, &request, None);
                    if cc == p["cc"] {
                        let exception = &result.as_ref().expect("accepted")["recipient_exception"];
                        assert_eq!(exception["basis"], "converted-firstcontact");
                        assert_eq!(exception["replaced"], replaced);
                    } else {
                        assert!(result.is_err());
                    }
                    result
                },
            );
        }
    }

    let fixture = parsed(include_str!(
        "../../../../parity/paper_held_conversion.json"
    ));
    let absent = &fixture["absent_to_author"];
    let mut packet = p.clone();
    packet["to"] = absent["plan"]["to"].clone();
    packet["cc"] = absent["plan"]["cc"].clone();
    let mut request = object([(
        "inputs",
        object([
            ("latest_sent_message_id", sent["internetMessageId"].clone()),
            ("converted_firstcontact", absent["plan"].clone()),
        ]),
    )]);
    request["bounce_context"]["reply_refusals"] = Value::Array(vec![]);
    parity_with_settings(
        "preflight",
        vec![packet.clone(), request.clone()],
        object([]),
        vec![owner.clone(), page(vec![sent.clone()])],
        settings.clone(),
        |b| {
            let result = b.preflight(&packet, &request, None);
            let error = result.as_ref().unwrap_err();
            assert_eq!(error.summary["type"], "GateError");
            assert_eq!(error.summary["message"], absent["error"]);
            result
        },
    );

    let mut draft = message(&p);
    draft["internetMessageId"] = "<invented-draft@example.org>".into();
    draft["internetMessageHeaders"] =
        parsed(r#"[{"name":"In-Reply-To","value":"<invented-anchor@example.org>"}]"#);
    let mut b = box_with(vec![
        owner,
        page(vec![sent.clone()]),
        page(vec![]),
        page(vec![]),
        page(vec![]),
        page(vec![sent.clone()]),
        response(sent),
        response(object([("id", draft["id"].clone())])),
        response(draft),
        page(vec![]),
    ]);
    b.settings = settings;
    let mut req = parsed(
        r#"{"inputs":{"latest_sent_message_id":"<invented-anchor@example.org>","converted_firstcontact":{"to":["alden@example.org"],"cc":["briar@example.org"]}}}"#,
    );
    req["bounce_context"]["reply_refusals"] = Value::Array(vec![]);
    b.preflight(&p, &req, None).expect("preflight");
    b.create(&p, "invented-attempt", None, true)
        .expect("MIME follow-up draft");
    let post = b
        .graph
        .transport
        .calls
        .iter()
        .find(|c| c["method"] == "POST")
        .expect("MIME draft");
    assert_eq!(
        post["body"]["mime"]["in-reply-to"],
        p["latest_inbound_message_id"]
    );
}
