use crate::{
    credentials::{Credentials, Secret},
    delivery::{Admission, Persistence, Services},
    error,
    github::ReleaseStore,
    http::{Request, Response, Transport},
    mathesis::Mathesis,
    shortnotes::{Notes, PythonValidators, Validators},
};
use outreach_canon::{Value, canonical, digest, parse, sha256};
use outreach_core::{
    Environment, array, ingest::Replay, mathesis_delivery::*, object,
    publication::ShortNoteService, s, string,
};
use std::collections::{BTreeMap, VecDeque};

fn fixture() -> Value {
    parse(include_str!("../../../../scenarios/cases/mathesis-exact_envelope_pass_authors_hashes_decisions_and_pinned_lean-1.json")).unwrap()
}
fn unbase64(raw: &str) -> Vec<u8> {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let (mut bits, mut count, mut output) = (0_u32, 0, vec![]);
    for byte in raw.bytes().take_while(|b| *b != b'=') {
        let n = alphabet.iter().position(|b| *b == byte).unwrap();
        bits = (bits << 6) | n as u32;
        count += 6;
        if count >= 8 {
            count -= 8;
            output.push((bits >> count) as u8);
        }
    }
    output
}
fn file(value: &Value) -> SourceFile {
    SourceFile {
        name: s(value.get("$file").unwrap_or(&value["name"])).into(),
        bytes: unbase64(s(&value["base64"])),
    }
}
struct Identity;
impl Credentials for Identity {
    fn mathesis(&mut self) -> StageResult<Secret> {
        Secret::new("synthetic-identity".into())
    }
}
#[derive(Default)]
struct FakeHttp {
    responses: VecDeque<StageResult<Response>>,
    requests: Vec<Request>,
}
impl Transport for FakeHttp {
    fn send(&mut self, request: Request) -> StageResult<Response> {
        self.requests.push(request);
        self.responses
            .pop_front()
            .expect("unexpected HTTP operation")
    }
}
fn response(value: &Value) -> StageResult<Response> {
    Ok(Response {
        status: 200,
        body: canonical(value).unwrap().into_bytes(),
    })
}
fn client(http: FakeHttp) -> Mathesis<FakeHttp, Identity> {
    Mathesis::new(
        http,
        Identity,
        "https://mathesis.example.invalid",
        "https://mathesis.example.invalid",
        "verified-owner",
    )
    .unwrap()
}
fn collection_http(case: &Value, lost: bool) -> FakeHttp {
    let mut responses = VecDeque::from([
        response(&object([("id", string("verified-owner"))])),
        response(&object([("id", string("verified-owner"))])),
    ]);
    if lost {
        responses.push_back(Err(error("TimeoutError", "HTTP transport failed")));
    } else {
        for call in array(&case["script"])
            .iter()
            .filter(|c| c["adapter"] == "mathesis" && c["method"] != "verify_owner")
        {
            let result = &call["result"];
            responses.push_back(if let Some(bytes) = result["$bytes"].as_str() {
                Ok(Response {
                    status: 200,
                    body: unbase64(bytes),
                })
            } else {
                response(result)
            });
        }
    }
    FakeHttp {
        responses,
        requests: vec![],
    }
}
#[derive(Default)]
struct Store {
    files: BTreeMap<(String, String), Vec<u8>>,
    release: Value,
    uploads: usize,
    saves: Vec<Value>,
    fail_readback: bool,
}
impl ReleaseStore for Store {
    fn release(&mut self, _: &str) -> StageResult<Value> {
        Ok(self.release.clone())
    }
    fn download(&mut self, tag: &str, name: &str) -> StageResult<SourceFile> {
        let mut bytes = self
            .files
            .get(&(tag.into(), name.into()))
            .expect("unexpected artifact")
            .clone();
        if self.fail_readback && name.starts_with("request-") {
            bytes = b"{}".to_vec();
        }
        Ok(SourceFile {
            name: name.into(),
            bytes,
        })
    }
    fn upload_link(
        &mut self,
        permit: Persisted<LinkIntent>,
        tag: &str,
        file: SourceFile,
    ) -> StageResult<()> {
        assert!(permit.generation() > 0);
        assert_eq!(permit.snapshot_digest().len(), 64);
        self.uploads += 1;
        self.files
            .insert((tag.into(), file.name.clone()), file.bytes);
        self.release["assets"]
            .as_array_mut()
            .unwrap()
            .push(object([("name", string(file.name))]));
        Ok(())
    }
    fn save_link_receipt(
        &mut self,
        permit: Persisted<LinkIntent>,
        _: &str,
        state: &Value,
    ) -> StageResult<()> {
        assert!(permit.generation() > 0);
        self.saves.push(state.clone());
        Ok(())
    }
}
fn store(case: &Value) -> Store {
    let mut store = Store::default();
    for call in array(&case["script"]) {
        if call["adapter"] == "releases" && call.get("download").is_some() {
            let file = file(&call["download"]);
            store
                .files
                .insert((s(&call["args"][2]).into(), file.name), file.bytes);
        }
        if call["adapter"] == "publication" {
            if call["method"] == "release" {
                store.release = call["result"].clone();
            }
            if call["method"] == "download" && call["args"][1] == "note-v1.json" {
                let file = file(&call["result"]);
                store
                    .files
                    .insert(("short-note-alpha".into(), file.name), file.bytes);
            }
        }
    }
    store
}
struct Saver {
    generation: u64,
    fail: bool,
}
impl Persistence for Saver {
    fn restored_snapshot(&mut self) -> StageResult<Option<(SavedSnapshot, String)>> {
        Ok(None)
    }
    fn ledger_tag(&self) -> &str {
        "synthetic-only"
    }
    fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
        if self.fail {
            return Err(error("OSError", "synthetic failed save"));
        }
        self.generation += 1;
        Ok(SavedSnapshot {
            generation: self.generation,
            digest: digest(tables)?,
        })
    }
    fn save(&mut self, _: &Value) -> StageResult<()> {
        Ok(())
    }
}
struct Allow;
impl Admission for Allow {
    fn allow(&mut self, _: &str, _: &str) -> bool {
        true
    }
    fn previous(&self, _: &str) -> Vec<String> {
        vec![]
    }
}
type TestServices = Services<Saver, Allow, Store, Value>;
fn services(case: &Value) -> TestServices {
    Services {
        persistence: Saver {
            generation: 0,
            fail: false,
        },
        admission: Allow,
        releases: store(case),
        catalog: parse(
            &String::from_utf8(unbase64(s(
                &case["initial_files"]["tables/publications.json"],
            )))
            .unwrap(),
        )
        .unwrap(),
    }
}
fn environment(case: &Value) -> Environment<'_> {
    let mut tables = object([]);
    for (path, bytes) in case["initial_files"].as_object().unwrap() {
        if let Some(key) = path
            .strip_prefix("tables/")
            .and_then(|p| p.strip_suffix(".json"))
        {
            tables[key] = parse(&String::from_utf8(unbase64(s(bytes))).unwrap()).unwrap();
        }
    }
    tables["data_repo"] = string("example/outreach");
    let mut config = case["config"].clone();
    config["identity"] = case["installation"]["identity"].clone();
    Environment {
        tables,
        config,
        workflow: &|_| {
            Ok(string(
                "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            ))
        },
    }
}
fn replay<'a>(case: &Value, env: &'a Environment<'a>) -> Replay<'a> {
    Replay::new(
        case["initial_rows"].clone(),
        0,
        case["now"].as_f64().unwrap(),
        env,
        &|_| Ok(vec![]),
    )
}
#[test]
fn real_collection_adapter_runs_through_sealed_core_and_matches_python_request_bytes() {
    let case = fixture();
    let env = environment(&case);
    let mut replay = replay(&case, &env);
    let mut ledger = Ledger::new(services(&case));
    let mut client = client(collection_http(&case, false));
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    let delivery = &replay.rows("tasks")[0]["data"]["mathesis_delivery"];
    assert_eq!(delivery["phase"], "delivered");
    assert_eq!(delivery["public_link"]["phase"], "queued");
    assert_eq!(replay.rows("tasks")[0]["state"], "verified");
    let upload = array(&case["script"])
        .iter()
        .find(|e| e["adapter"] == "publication" && e["method"] == "upload")
        .unwrap();
    let expected = file(&upload["args"][1]);
    assert_eq!(
        ledger.services().releases.files[&("short-note-alpha".into(), expected.name)],
        expected.bytes
    );
    let requests = &client.transport().requests;
    assert_eq!(requests.len(), 6);
    let post = &requests[2];
    assert_eq!(post.method, "POST");
    assert!(post.url.ends_with("/api/v1/pre-reviewed-deliveries"));
    let boundary = post.headers["Content-Type"]
        .strip_prefix("multipart/form-data; boundary=")
        .unwrap();
    let intent = array(&case["script"])
        .iter()
        .find(|e| e["method"] == "deliver_pre_reviewed")
        .unwrap();
    let mut expected_body = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"metadata\"\r\nContent-Type: application/json\r\n\r\n{}\r\n", canonical(&intent["args"][0]).unwrap()).into_bytes();
    for (kind, mime, index) in [
        ("pdf", "application/pdf", 1),
        ("source", "application/zip", 2),
    ] {
        let file = file(&intent["args"][index]);
        expected_body.extend(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{kind}\"; filename=\"{}\"\r\nContent-Type: {mime}\r\n\r\n", file.name).as_bytes());
        expected_body.extend(file.bytes);
        expected_body.extend(b"\r\n");
    }
    expected_body.extend(format!("--{boundary}--\r\n").as_bytes());
    assert_eq!(post.body.as_ref().unwrap(), &expected_body);
    for request in requests {
        assert_eq!(request.timeout_seconds, 60);
        assert!(!request.follow_redirects);
    }
    assert!(!requests[4].headers.contains_key("Authorization"));
    assert!(!requests[5].headers.contains_key("Authorization"));
}
#[test]
fn uncertain_post_reuses_immutable_bytes_and_original_version() {
    let case = fixture();
    let env = environment(&case);
    let mut replay = replay(&case, &env);
    let mut ledger = Ledger::new(services(&case));
    let mut client = client(collection_http(&case, true));
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    assert_eq!(
        replay.rows("tasks")[0]["data"]["mathesis_delivery"]["phase"],
        "pending"
    );
    let original = client.transport().requests[2].body.clone();
    client.transport_mut().responses = collection_http(&case, false).responses;
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    assert_eq!(client.transport().requests[5].body, original);
    assert_eq!(replay.rows("tasks")[0]["state"], "verified");
}
#[test]
fn failed_checkpoint_and_changed_artifact_never_post() {
    for fail_save in [true, false] {
        let case = fixture();
        let env = environment(&case);
        let mut replay = replay(&case, &env);
        let mut services = services(&case);
        services.persistence.fail = fail_save;
        if !fail_save {
            services
                .releases
                .files
                .get_mut(&("outreach-task-mathesis-1".into(), "source-v1.zip".into()))
                .unwrap()
                .push(0);
        }
        let mut ledger = Ledger::new(services);
        let mut client = client(collection_http(&case, false));
        advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
        assert!(
            client
                .transport()
                .requests
                .iter()
                .all(|r| r.method == "GET")
        );
        assert_ne!(replay.rows("tasks")[0]["state"], "verified");
    }
}
#[test]
fn readback_failure_retains_receipt_and_recovers_while_paused_without_post() {
    let case = fixture();
    let mut env = environment(&case);
    let mut ledger = Ledger::new(services(&case));
    let mut http = collection_http(&case, false);
    http.responses[4] = Ok(Response {
        status: 200,
        body: b"changed".to_vec(),
    });
    let mut client = client(http);
    let rows = {
        let mut replay = replay(&case, &env);
        advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
        assert_ne!(replay.rows("tasks")[0]["state"], "verified");
        assert!(!replay.rows("tasks")[0]["data"]["mathesis_delivery"]["receipt"].is_null());
        replay.tables
    };
    env.config["paused"] = true.into();
    let mut responses = VecDeque::from([response(&object([("id", string("verified-owner"))]))]);
    responses.extend(collection_http(&case, false).responses.into_iter().skip(3));
    client.transport_mut().responses = responses;
    let mut replay = Replay::new(rows, 0, case["now"].as_f64().unwrap(), &env, &|_| {
        Ok(vec![])
    });
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    assert_eq!(replay.rows("tasks")[0]["state"], "verified");
    assert_eq!(
        client
            .transport()
            .requests
            .iter()
            .filter(|r| r.method == "POST")
            .count(),
        1
    );
}
#[test]
fn endpoints_owner_errors_and_bounds_follow_python() {
    let mut client = client(FakeHttp {
        responses: VecDeque::from([
            response(&object([])),
            response(&object([])),
            response(&object([])),
            Ok(Response {
                status: 409,
                body: br#"{"code":"immutable","title":" synthetic-identity ","detail":"private"}"#
                    .to_vec(),
            }),
        ]),
        requests: vec![],
    });
    client
        .find(
            &parse(r#"{"producer":"a b/α","work_id":"x?","paper":{"purpose":"review_only"}}"#)
                .unwrap(),
        )
        .unwrap();
    client
        .status(&ReceiptHandle {
            submission: "a/b? α".into(),
            version: 7,
        })
        .unwrap();
    client.collected("alpha", &1.into()).unwrap();
    assert!(
        client.transport().requests[0]
            .url
            .ends_with("producer=a+b%2F%CE%B1&work_id=x%3F&purpose=review_only")
    );
    assert!(
        client.transport().requests[1]
            .url
            .ends_with("/a%2Fb%3F%20%CE%B1/delivery?version=7")
    );
    let error = client.verify_owner().unwrap_err();
    assert_eq!(error.status(), Some(409));
    assert_eq!(error.summary["title"], "[REDACTED]");
    assert!(error.summary.get("detail").is_none());
    assert!(client.collected_file("../alpha", &1.into(), "pdf").is_err());
    assert!(client.collected_file("alpha", &true.into(), "pdf").is_err());
    assert_eq!(client.transport().requests.len(), 4);
    client
        .transport_mut()
        .responses
        .push_back(response(&object([("id", string("wrong-owner"))])));
    assert!(client.verify_owner().is_err());
    client.transport_mut().responses.push_back(Ok(Response {
        status: 302,
        body: vec![],
    }));
    assert_eq!(
        client.verify_owner().unwrap_err().summary["type"],
        "RuntimeError"
    );
    client.transport_mut().responses.push_back(Ok(Response {
        status: 200,
        body: vec![0; crate::mathesis::MAX_FILE + 1],
    }));
    assert!(client.collected_file("alpha", &1.into(), "pdf").is_err());
}

#[test]
fn ordinary_manuscript_uses_exact_json_base64_and_original_receipt_handle() {
    let case = parse(include_str!("../../../../scenarios/cases/mathesis-pass_signed_selection_and_persisted_receipt_finish_without_platform_review-1.json")).unwrap();
    let env = environment(&case);
    let mut replay = replay(&case, &env);
    let mut responses = VecDeque::from([
        response(&object([("id", string("verified-owner"))])),
        response(&object([("id", string("verified-owner"))])),
    ]);
    for call in array(&case["script"])
        .iter()
        .filter(|e| e["adapter"] == "mathesis" && e["method"] != "verify_owner")
    {
        responses.push_back(response(&call["result"]));
    }
    let mut client = client(FakeHttp {
        responses,
        requests: vec![],
    });
    let mut services = services(&fixture());
    let ordinary_store = store(&case);
    services.releases.files.extend(ordinary_store.files);
    let mut ledger = Ledger::new(services);
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    assert_eq!(replay.rows("tasks")[0]["state"], "verified");
    let call = array(&case["script"])
        .iter()
        .find(|c| c["method"] == "deliver")
        .unwrap();
    let post = &client.transport().requests[2];
    let body = parse(std::str::from_utf8(post.body.as_ref().unwrap()).unwrap()).unwrap();
    assert_eq!(body["metadata"], call["args"][0]);
    assert_eq!(body["filename"], call["args"][1]["$file"]);
    assert_eq!(body["source_base64"], call["args"][1]["base64"]);
    assert_eq!(post.headers["Content-Type"], "application/json");
    assert!(
        client.transport().requests[3]
            .url
            .ends_with("/original-submission/delivery?version=1")
    );
}

#[test]
fn conflict_never_retries_or_allocates_another_collection_version() {
    let case = fixture();
    let env = environment(&case);
    let mut replay = replay(&case, &env);
    let mut http = collection_http(&case, false);
    http.responses[2] = Ok(Response {
        status: 409,
        body: br#"{"code":"conflict","title":"Version exists"}"#.to_vec(),
    });
    let mut client = client(http);
    let mut ledger = Ledger::new(services(&case));
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    assert_eq!(client.transport().requests.len(), 3);
    assert_eq!(
        replay.rows("tasks")[0]["data"]["mathesis_delivery"]["last_error"]["http_status"],
        409
    );
    assert_ne!(replay.rows("tasks")[0]["state"], "verified");
}

#[test]
fn lost_link_readback_reuses_staged_request_without_another_post_or_upload() {
    let case = fixture();
    let env = environment(&case);
    let mut replay = replay(&case, &env);
    let mut services = services(&case);
    services.releases.fail_readback = true;
    let mut ledger = Ledger::new(services);
    let mut client = client(collection_http(&case, false));
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    assert_ne!(replay.rows("tasks")[0]["state"], "verified");
    assert_eq!(ledger.services().releases.uploads, 1);
    ledger.services_mut().releases.fail_readback = false;
    let mut responses = VecDeque::from([response(&object([("id", string("verified-owner"))]))]);
    responses.extend(collection_http(&case, false).responses.into_iter().skip(3));
    client.transport_mut().responses = responses;
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    assert_eq!(replay.rows("tasks")[0]["state"], "verified");
    assert_eq!(ledger.services().releases.uploads, 1);
    assert_eq!(
        client
            .transport()
            .requests
            .iter()
            .filter(|r| r.method == "POST")
            .count(),
        1
    );
}

#[test]
fn wrong_owner_or_receipt_cannot_mark_delivery_verified() {
    for wrong_owner in [true, false] {
        let case = fixture();
        let env = environment(&case);
        let mut replay = replay(&case, &env);
        let mut http = collection_http(&case, false);
        if wrong_owner {
            http.responses[1] = response(&object([("id", string("other-owner"))]));
        } else {
            let mut receipt = array(&case["script"])
                .iter()
                .find(|c| c["method"] == "deliver_pre_reviewed")
                .unwrap()["result"]
                .clone();
            receipt["pdf_sha256"] = string("a".repeat(64));
            http.responses[2] = response(&receipt);
        }
        let mut ledger = Ledger::new(services(&case));
        let mut client = client(http);
        advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
        assert_ne!(replay.rows("tasks")[0]["state"], "verified");
        assert_eq!(ledger.services().releases.uploads, 0);
        if wrong_owner {
            assert!(
                client
                    .transport()
                    .requests
                    .iter()
                    .all(|r| r.method == "GET")
            );
        }
    }
}

fn validators() -> PythonValidators {
    PythonValidators {
        engine_root: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.."),
        temporary_root: std::env::temp_dir(),
        python: "python3.12".into(),
    }
}
fn package_row(store: &mut Store) -> Value {
    let tag = "outreach-task-package";
    let mut artifacts = vec![];
    for (name, role, original_tag) in [
        ("note-v1.json", "evidence", "short-note-alpha"),
        ("note-v1.pdf", "note-pdf", "outreach-task-mathesis-1"),
        (
            "source-v1.zip",
            "source-archive",
            "outreach-task-mathesis-1",
        ),
    ] {
        let bytes = store.files[&(original_tag.into(), name.into())].clone();
        artifacts.push(object([
            ("name", string(name)),
            ("role", string(role)),
            ("release_tag", string(tag)),
            ("bytes", Value::from(bytes.len())),
            ("sha256", string(sha256(&bytes))),
        ]));
        store.files.insert((tag.into(), name.into()), bytes);
    }
    object([
        ("id", string("package")),
        ("kind", string("shortnote")),
        (
            "data",
            object([("result", object([("artifacts", Value::Array(artifacts))]))]),
        ),
    ])
}
#[test]
fn native_package_preserves_zip_and_matches_python_prepared_bytes() {
    let mut store = store(&fixture());
    let row = package_row(&mut store);
    let original = store.files[&("short-note-alpha".into(), "note-v1.json".into())].clone();
    let source = store.files[&("outreach-task-package".into(), "source-v1.zip".into())].clone();
    let mut notes = Notes {
        releases: store,
        validators: validators(),
    };
    let package = notes.package(&row).unwrap();
    assert_eq!(package.files["source-v1.zip"].bytes, source);
    assert_eq!(package.files["note-v1.json"].bytes, original);
    assert!(package.has_lean);
    let mut bad_source = SourceFile {
        name: "source.zip".into(),
        bytes: source,
    };
    bad_source.bytes[0] = 0;
    assert!(
        notes
            .validators
            .validate(
                &package.metadata,
                &package.files["note-v1.pdf"],
                &bad_source
            )
            .is_err()
    );
}

#[test]
fn legacy_evidence_projection_and_role_selected_handoff_match_canonical_package() {
    for handoff in [false, true] {
        let mut store = store(&fixture());
        let mut row = package_row(&mut store);
        let expected =
            store.files[&("outreach-task-package".into(), "note-v1.json".into())].clone();
        let package = parse(std::str::from_utf8(&expected).unwrap()).unwrap();
        let (name, document) = if handoff {
            (
                "handoff.json",
                object([
                    ("schema_version", string("outreach-mathesis-handoff.v1")),
                    ("private_correspondence_included", false.into()),
                    ("source_note", package["metadata"].clone()),
                    ("files", package["files"].clone()),
                ]),
            )
        } else {
            let mut metadata = package["metadata"].clone();
            metadata["finite_checks"] = object([("checked", true.into())]);
            ("metadata.json", metadata)
        };
        let raw = canonical(&document).unwrap().into_bytes();
        let descriptor = &mut row["data"]["result"]["artifacts"][0];
        descriptor["name"] = string(name);
        descriptor["bytes"] = raw.len().into();
        descriptor["sha256"] = string(sha256(&raw));
        store
            .files
            .insert(("outreach-task-package".into(), name.into()), raw);
        let mut notes = Notes {
            releases: store,
            validators: validators(),
        };
        let prepared = notes.package(&row).unwrap();
        assert_eq!(prepared.files["note-v1.json"].bytes, expected);
        if !handoff {
            assert_eq!(
                prepared.diagnostic["dropped_metadata_keys"],
                Value::Array(vec![string("finite_checks")])
            );
        }
    }
}
#[test]
fn package_keeps_non_zip_wait_and_rejects_duplicate_json_or_changed_source() {
    let mut store = store(&fixture());
    let mut row = package_row(&mut store);
    let manifest = parse(
        &String::from_utf8(
            store.files[&("outreach-task-package".into(), "note-v1.json".into())].clone(),
        )
        .unwrap(),
    )
    .unwrap();
    let metadata = canonical(&manifest["metadata"]).unwrap().into_bytes();
    let artifacts = row["data"]["result"]["artifacts"].as_array_mut().unwrap();
    artifacts[0]["name"] = string("metadata.json");
    artifacts[0]["bytes"] = metadata.len().into();
    artifacts[0]["sha256"] = string(sha256(&metadata));
    artifacts[2]["name"] = string("source.tar.gz");
    store.files.insert(
        ("outreach-task-package".into(), "metadata.json".into()),
        metadata,
    );
    let mut notes = Notes {
        releases: store,
        validators: validators(),
    };
    assert_eq!(
        notes.package(&row).err().unwrap().summary["type"],
        "GateError"
    );
    row["kind"] = string("mathesis");
    assert_eq!(
        notes.package(&row).err().unwrap().summary["type"],
        "InvalidPackage"
    );
    let bad = b"{\"id\":\"alpha\",\"id\":\"beta\"}".to_vec();
    row["data"]["result"]["artifacts"][0]["bytes"] = bad.len().into();
    row["data"]["result"]["artifacts"][0]["sha256"] = string(sha256(&bad));
    notes.releases.files.insert(
        ("outreach-task-package".into(), "metadata.json".into()),
        bad,
    );
    assert_eq!(
        notes.package(&row).err().unwrap().summary["type"],
        "InvalidPackage"
    );
}

#[test]
fn zip_path_validation_preserves_python_reason_and_does_not_repack() {
    let mut store = store(&fixture());
    let row = package_row(&mut store);
    let manifest = parse(
        std::str::from_utf8(&store.files[&("short-note-alpha".into(), "note-v1.json".into())])
            .unwrap(),
    )
    .unwrap();
    let pdf = SourceFile {
        name: "note.pdf".into(),
        bytes: store.files[&("outreach-task-package".into(), "note-v1.pdf".into())].clone(),
    };
    let source = &mut store
        .files
        .get_mut(&("outreach-task-package".into(), "source-v1.zip".into()))
        .unwrap();
    for offset in 0..source.len().saturating_sub(7) {
        if &source[offset..offset + 8] == b"note.tex" {
            source[offset..offset + 8].copy_from_slice(b"../x.tex");
        }
    }
    let error = validators()
        .validate(
            &manifest["metadata"],
            &pdf,
            &SourceFile {
                name: "source.zip".into(),
                bytes: source.to_vec(),
            },
        )
        .unwrap_err();
    assert_eq!(error.summary["type"], "InvalidPackage");
    assert_eq!(
        error.summary["reason"],
        "Unsafe or duplicate source archive path"
    );
    let _ = row;
}

#[test]
fn withdrawal_uses_original_submission_only_after_collection_readback() {
    let case = parse(include_str!("../../../../scenarios/cases/mathesis-collection_is_delivered_and_read_back_before_withdrawal-1.json")).unwrap();
    let env = environment(&case);
    let mut replay = replay(&case, &env);
    let mut responses = VecDeque::new();
    for call in array(&case["script"])
        .iter()
        .filter(|e| e["adapter"] == "mathesis")
    {
        if call["method"] == "verify_owner" {
            responses.push_back(response(&object([("id", string("verified-owner"))])));
        } else {
            if call["method"] == "deliver_pre_reviewed" {
                responses.push_back(response(&object([("id", string("verified-owner"))])));
            }
            let result = &call["result"];
            responses.push_back(if let Some(raw) = result["$bytes"].as_str() {
                Ok(Response {
                    status: 200,
                    body: unbase64(raw),
                })
            } else {
                response(result)
            });
        }
    }
    let mut client = client(FakeHttp {
        requests: vec![],
        responses,
    });
    let mut ledger = Ledger::new(services(&case));
    advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
    let requests = &client.transport().requests;
    let withdraw = requests
        .iter()
        .position(|r| r.url.ends_with("/legacy-submission/withdraw"))
        .unwrap();
    assert_eq!(requests[withdraw].method, "POST");
    assert!(requests[withdraw].body.is_none());
    assert!(
        requests[withdraw - 1]
            .url
            .ends_with("/files/source?version=1")
    );
    assert!(
        requests[withdraw + 1]
            .url
            .ends_with("/legacy-submission/delivery?version=1")
    );
    assert_eq!(replay.rows("tasks")[0]["state"], "verified");
    assert!(client.transport().responses.is_empty());
}

struct RecordServices {
    inner: TestServices,
    public: crate::shortnotes::PublicMathesis<FakeHttp>,
    corrupt: bool,
}
impl DeliveryServices for RecordServices {
    fn ledger_tag(&self) -> &str {
        self.inner.ledger_tag()
    }
    fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
        self.inner.save_forced(tables)
    }
    fn save(&mut self, tables: &Value) -> StageResult<()> {
        self.inner.save(tables)
    }
    fn source(&mut self, descriptor: &Value) -> StageResult<SourceFile> {
        self.inner.source(descriptor)
    }
    fn allow(&mut self, lane: &str, key: &str) -> bool {
        self.inner.allow(lane, key)
    }
    fn queue_public_link(&mut self, permit: Persisted<LinkIntent>) -> StageResult<Value> {
        if self.corrupt {
            self.public.transport.responses[1] = Ok(Response {
                status: 200,
                body: b"corrupt".to_vec(),
            });
        }
        crate::shortnotes::record_mathesis(
            &mut self.inner.releases,
            &self.inner.catalog,
            &mut self.public,
            permit,
        )
    }
}
#[test]
fn record_mathesis_checks_public_bytes_before_preserving_zenodo_receipts() {
    for corrupt in [false, true] {
        let case = fixture();
        let env = environment(&case);
        let mut replay = replay(&case, &env);
        let mut inner = services(&case);
        inner.releases.release["body"] = string(canonical(&parse(r#"{"schema_version":"short-note-state.v1","id":"alpha","versions":{"1":{"record_id":123,"doi":"10.5281/zenodo.123"}},"zenodo_api":"https://zenodo.org/api","preferred":"note"}"#).unwrap()).unwrap());
        let http = FakeHttp {
            responses: collection_http(&case, false)
                .responses
                .into_iter()
                .skip(3)
                .collect(),
            requests: vec![],
        };
        let public = crate::shortnotes::PublicMathesis {
            transport: http,
            base: "https://mathesis.example.invalid".into(),
        };
        let mut ledger = Ledger::new(RecordServices {
            inner,
            public,
            corrupt,
        });
        let mut client = client(collection_http(&case, false));
        advance(&mut replay, &mut client, &mut ledger, b"secret").unwrap();
        let saved = &ledger.services().inner.releases.saves;
        if corrupt {
            assert!(saved.is_empty());
        } else {
            assert_eq!(saved.len(), 1);
            assert_eq!(saved[0]["versions"]["1"]["record_id"], 123);
            assert_eq!(saved[0]["mathesis_publication"]["mathesis_version"], 1);
        }
        for request in &ledger.services().public.transport.requests {
            assert!(!request.headers.contains_key("Authorization"));
            assert_eq!(request.timeout_seconds, 30);
        }
    }
}
