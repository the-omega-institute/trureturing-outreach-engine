use super::*;
use crate::{
    Issues, Proxy,
    transport::{Failure, download_redirect},
};
use outreach_core::formalization_requests::GitHubIssues;
use std::collections::VecDeque;
struct TestCredentials;
impl Credentials for TestCredentials {
    fn token(&self) -> StageResult<Secret> {
        Secret::new("synthetic-credential".into())
    }
    fn available(&self) -> bool {
        true
    }
}
#[derive(Default)]
struct Clock {
    sleeps: Vec<u64>,
    expire: bool,
}
impl Runtime for Clock {
    fn timeout(&mut self, default: Option<Duration>) -> StageResult<Option<Duration>> {
        if self.expire {
            return Err(error(
                "TimeoutError",
                "Artifact collection deadline reached",
            ));
        }
        Ok(default)
    }
    fn sleep(&mut self, duration: Duration) -> StageResult<()> {
        self.sleeps.push(duration.as_secs());
        Ok(())
    }
    fn today(&self) -> i64 {
        outreach_core::validation::iso_day("2026-12-02").unwrap()
    }
}
#[derive(Default)]
struct Fake {
    responses: VecDeque<Result<Response, Failure>>,
    requests: Vec<Request>,
}
impl Transport for Fake {
    fn execute(&mut self, r: &Request) -> Result<Response, Failure> {
        self.requests.push(Request {
            method: r.method.clone(),
            url: r.url.clone(),
            headers: r.headers.clone(),
            body: r.body.clone(),
            timeout: r.timeout,
            max_response_bytes: r.max_response_bytes,
            follow_download_redirects: r.follow_download_redirects,
        });
        self.responses.pop_front().expect("unexpected HTTP request")
    }
}
fn response(status: u16, body: &str) -> Result<Response, Failure> {
    Ok(Response {
        status,
        headers: BTreeMap::new(),
        body: body.as_bytes().to_vec(),
    })
}
fn value(text: &str) -> Value {
    parse(text).unwrap()
}
fn fixture(responses: Vec<Result<Response, Failure>>) -> Releases<Fake, TestCredentials, Clock> {
    Releases::new(
        Fake {
            responses: responses.into(),
            requests: vec![],
        },
        TestCredentials,
        Clock::default(),
        "owner/private",
        "data branch",
    )
    .unwrap()
}
fn asset() -> Value {
    object([
        ("id", 7.into()),
        ("name", string("note.json")),
        ("size", 3.into()),
        ("state", string("uploaded")),
        ("digest", string(format!("sha256:{}", sha256(b"abc")))),
    ])
}
fn json_response(value: &Value) -> Result<Response, Failure> {
    response(200, &canonical(value).unwrap())
}
fn file() -> SourceFile {
    SourceFile {
        name: "note.json".into(),
        bytes: b"abc".to_vec(),
    }
}
fn listing() -> Result<Response, Failure> {
    json_response(&Value::Array(vec![asset()]))
}
fn tag() -> Result<Response, Failure> {
    response(200, r#"{"id":12,"tag_name":"a/b","assets":[]}"#)
}
fn metadata() -> Value {
    value(
        r#"{"id":"alpha","revision":1,"problem_ids":["problem"],"topic":"Topic","title":"Title","creators":[{"name":"Researcher","affiliation":"Chrono AI, Singapore"}],"abstract":"Abstract","summary":"Summary","license":"cc-by-4.0","evidence_url":"https://example.org/proof"}"#,
    )
}
fn catalog() -> Value {
    value(
        r#"{"schema_version":"research-publication.v1","notes":[],"publications":[],"collaborations":[]}"#,
    )
}
fn contents(catalog: &Value) -> Result<Response, Failure> {
    json_response(&object([
        ("sha", string("original-sha")),
        (
            "content",
            string(base64_encode(canonical(catalog).unwrap().as_bytes())),
        ),
    ]))
}
#[test]
fn pagination_follows_exact_link_including_short_pages_and_preserves_order() {
    let mut first = listing().unwrap();
    first.headers.insert("Link".into(), "<https://api.github.com/repos/owner/private/releases/12/assets?per_page=30&page=2>; rel=\"next\", <https://api.github.com/repos/owner/private/releases/12/assets?page=9>; rel=\"last\"".into());
    let mut second = asset();
    second["id"] = 8.into();
    second["name"] = string("second.json");
    let mut client = fixture(vec![
        tag(),
        Ok(first),
        json_response(&Value::Array(vec![second.clone()])),
    ]);
    assert_eq!(
        client.full_release("a/b").unwrap()["assets"],
        Value::Array(vec![asset(), second])
    );
    let (fake, _, _) = client.into_parts();
    assert_eq!(
        fake.requests[0].url,
        "https://api.github.com/repos/owner/private/releases/tags/a%2Fb"
    );
    assert_eq!(
        fake.requests[1].url,
        "https://api.github.com/repos/owner/private/releases/12/assets?per_page=100"
    );
    assert_eq!(
        fake.requests[2].url,
        "https://api.github.com/repos/owner/private/releases/12/assets?per_page=30&page=2"
    );
}
fn private_repo() -> Result<Response, Failure> {
    response(200, r#"{"private":true,"id":212613049}"#)
}
fn control_tag(pointer: &Value) -> Result<Response, Failure> {
    json_response(&object([
        ("id", 12.into()),
        ("tag_name", string("outreach-control")),
        ("body", string(canonical(pointer).unwrap())),
    ]))
}
fn empty_pointer() -> Value {
    value(r#"{"schema_version":1,"snapshot":null}"#)
}
#[test]
fn real_numeric_repository_links_match_the_private_repository_id_and_preserve_queries() {
    let mut first = listing().unwrap();
    first.headers.insert("link".into(), "<https://api.github.com/repositories/212613049/releases/458733665/assets?per_page=2&page=2>; rel=\"next\"".into());
    let mut second = asset();
    second["id"] = 8.into();
    second["name"] = string("second.json");
    let mut client = CoordinatorReleases::new(
        fixture(vec![
            private_repo(),
            response(200, r#"{"id":458733665,"tag_name":"outreach-control"}"#),
            Ok(first),
            json_response(&Value::Array(vec![second.clone()])),
        ]),
        "outreach-control",
    );
    assert_eq!(
        client.release().unwrap()["assets"],
        Value::Array(vec![asset(), second])
    );
    let (fake, _, _) = client.into_parts();
    assert_eq!(
        fake.requests.len(),
        4,
        "reuse the repository ID read by private()"
    );
    assert!(
        fake.requests[2]
            .url
            .ends_with("/releases/458733665/assets?per_page=100")
    );
    assert_eq!(
        fake.requests[3].url,
        "https://api.github.com/repositories/212613049/releases/458733665/assets?per_page=2&page=2"
    );
}
#[test]
fn numeric_pagination_rejects_wrong_repository_release_host_fragment_and_duplicate_next() {
    for link in [
        "<https://api.github.com/repositories/212613050/releases/12/assets?page=2>; rel=\"next\"",
        "<https://api.github.com/repositories/not-numeric/releases/12/assets?page=2>; rel=\"next\"",
        "<https://api.github.com/repositories/212613049/releases/13/assets?page=2>; rel=\"next\"",
        "<https://evil.invalid/repositories/212613049/releases/12/assets?page=2>; rel=\"next\"",
        "<https://api.github.com/repositories/212613049/releases/12/assets?page=2#fragment>; rel=\"next\"",
        "<https://api.github.com/repositories/212613049/releases/12/assets?page=2>; rel=\"next\", <https://api.github.com/repositories/212613049/releases/12/assets?page=3>; rel=\"next\"",
    ] {
        let mut page = listing().unwrap();
        page.headers.insert("link".into(), link.into());
        let mut client = CoordinatorReleases::new(
            fixture(vec![private_repo(), tag(), Ok(page)]),
            "outreach-control",
        );
        assert!(client.release().is_err(), "{link}");
        assert_eq!(client.into_parts().0.requests.len(), 3);
    }
}
#[test]
fn public_numeric_pagination_resolves_repository_id_once_and_rejects_repeated_link() {
    let mut page = listing().unwrap();
    page.headers.insert(
        "link".into(),
        "<https://api.github.com/repositories/212613049/releases/12/assets?page=2>; rel=\"next\""
            .into(),
    );
    let mut last = response(200, "[]").unwrap();
    last.headers = page.headers.clone();
    let mut client = fixture(vec![Ok(page), private_repo(), Ok(last)]);
    assert!(client.assets("12").is_err());
    let (fake, _, _) = client.into_parts();
    assert_eq!(fake.requests.len(), 3);
    assert_eq!(
        fake.requests[1].url,
        "https://api.github.com/repos/owner/private"
    );
}
#[test]
fn inventory_rejects_duplicate_ids_or_names_within_and_across_pages() {
    for across_pages in [false, true] {
        for same_id in [false, true] {
            let mut duplicate = asset();
            if same_id {
                duplicate["name"] = string("other.json");
            } else {
                duplicate["id"] = 8.into();
            }
            let responses = if across_pages {
                let mut first = listing().unwrap();
                first.headers.insert("link".into(), "<https://api.github.com/repos/owner/private/releases/12/assets?page=2>; rel=\"next\"".into());
                vec![Ok(first), json_response(&Value::Array(vec![duplicate]))]
            } else {
                vec![json_response(&Value::Array(vec![asset(), duplicate]))]
            };
            let expected = responses.len();
            let mut client = fixture(responses);
            assert!(client.assets("12").is_err());
            assert_eq!(client.into_parts().0.requests.len(), expected);
        }
    }
}
#[test]
fn malicious_and_repeated_pagination_fail_before_more_reads() {
    for target in [
        "https://evil.invalid/repos/owner/private/releases/12/assets?page=2",
        "https://api.github.com/repos/other/repo/releases/12/assets?page=2",
        "https://api.github.com/repos/owner/private/releases/12/assets?per_page=100",
    ] {
        let mut page = listing().unwrap();
        page.headers
            .insert("link".into(), format!("<{target}>; rel=\"next\""));
        let mut client = fixture(vec![Ok(page)]);
        assert!(client.assets("12").is_err());
        assert_eq!(client.into_parts().0.requests.len(), 1);
    }
}
#[test]
fn missing_tag_only_404_is_missing_and_api_reads_never_retry() {
    let mut client = fixture(vec![
        response(404, "missing"),
        response(403, "denied"),
        response(500, "failure"),
    ]);
    assert!(client.full_release("missing").unwrap().is_null());
    assert_eq!(
        client.full_release("denied").unwrap_err().summary["status"],
        403
    );
    assert_eq!(
        client.full_release("failure").unwrap_err().summary["status"],
        500
    );
    assert!(client.into_parts().2.sleeps.is_empty());
}
#[test]
fn upload_reads_exact_handle_and_verifies_all_receipt_fields() {
    let mut client = fixture(vec![
        tag(),
        response(200, "[]"),
        json_response(&asset()),
        json_response(&asset()),
    ]);
    assert_eq!(
        client.upload_file("a/b", &file(), false).unwrap(),
        Asset::parse(&asset()).unwrap()
    );
    let (fake, _, clock) = client.into_parts();
    assert_eq!(fake.requests.len(), 4);
    assert_eq!(
        fake.requests[2].url,
        "https://uploads.github.com/repos/owner/private/releases/12/assets?name=note.json"
    );
    assert_eq!(fake.requests[2].body, b"abc");
    assert_eq!(fake.requests[2].headers["Content-Type"], "application/json");
    assert!(fake.requests[3].url.ends_with("/releases/assets/7"));
    assert!(clock.sleeps.is_empty());
}
#[test]
fn upload_mismatched_post_or_readback_fails_without_reupload() {
    for readback in [false, true] {
        for field in ["id", "name", "size", "digest", "state"] {
            if !readback && ["id", "digest"].contains(&field) {
                continue;
            }
            let mut changed = asset();
            changed[field] = match field {
                "id" => 9.into(),
                "size" => 4.into(),
                _ => string("different"),
            };
            let mut responses = vec![tag(), response(200, "[]")];
            if readback {
                responses.push(json_response(&asset()));
            }
            responses.push(json_response(&changed));
            let mut client = fixture(responses);
            assert!(
                client.upload_file("a/b", &file(), false).is_err(),
                "{field}"
            );
            assert_eq!(
                client
                    .into_parts()
                    .0
                    .requests
                    .iter()
                    .filter(|r| r.method == "POST")
                    .count(),
                1
            );
        }
    }
}
#[test]
fn private_immutable_replay_skips_upload_only_for_equal_name_size_and_digest() {
    let mut client = fixture(vec![tag(), listing()]);
    client.upload_file("a/b", &file(), true).unwrap();
    assert_eq!(client.into_parts().0.requests.len(), 2);
    let mut changed = asset();
    changed["digest"] = string("sha256:different");
    let mut client = fixture(vec![tag(), json_response(&Value::Array(vec![changed]))]);
    assert!(client.upload_file("a/b", &file(), true).is_err());
}
#[test]
fn already_exists_is_a_422_error_never_clobber_or_synthetic_success() {
    for immutable in [false, true] {
        let mut client = fixture(vec![
            tag(),
            response(200, "[]"),
            response(
                422,
                r#"{"message":"synthetic secret echo","errors":[{"code":"already_exists"}]}"#,
            ),
        ]);
        let failure = client.upload_file("a/b", &file(), immutable).err().unwrap();
        assert_eq!(failure.summary["status"], 422);
        assert_eq!(failure.summary["code"], "already_exists");
        assert!(!canonical(&failure.summary).unwrap().contains("secret echo"));
        let (fake, _, clock) = client.into_parts();
        assert_eq!(fake.requests.len(), 3);
        assert!(clock.sleeps.is_empty());
    }
}
#[test]
fn writes_never_retry_uncertain_transport_or_server_rejection() {
    for failure in [
        Err(Failure::Network),
        Err(Failure::Timeout),
        response(503, "unavailable"),
    ] {
        let mut client = fixture(vec![tag(), response(200, "[]"), failure]);
        assert!(client.upload_file("a/b", &file(), false).is_err());
        let (fake, _, clock) = client.into_parts();
        assert_eq!(fake.requests.len(), 3);
        assert!(clock.sleeps.is_empty());
    }
}
#[test]
fn coordinator_download_5xx_retries_two_five_then_verifies_digest() {
    let mut client = fixture(vec![
        response(500, "large failure body"),
        response(502, "failure"),
        response(200, "abc"),
    ]);
    assert_eq!(
        client
            .download_bytes(&Asset::parse(&asset()).unwrap(), None, Retry::Download)
            .unwrap(),
        b"abc"
    );
    let (fake, _, clock) = client.into_parts();
    assert_eq!(clock.sleeps, vec![2, 5]);
    assert_eq!(fake.requests.len(), 3);
    assert_eq!(fake.requests[2].max_response_bytes, Some(3));
    assert_eq!(
        fake.requests[2].headers["Accept"],
        "application/octet-stream"
    );
}
#[test]
fn publications_download_has_no_retry_and_client_limits_are_not_retried() {
    for (retry, status) in [
        (Retry::Never, 500),
        (Retry::Download, 401),
        (Retry::Download, 403),
        (Retry::Download, 429),
    ] {
        let mut client = fixture(vec![response(status, "failure")]);
        assert!(
            client
                .download_bytes(&Asset::parse(&asset()).unwrap(), None, retry)
                .is_err()
        );
        assert!(client.into_parts().2.sleeps.is_empty());
    }
}
#[test]
fn ranges_require_206_exact_content_range_and_length() {
    let selected = Asset::parse(&asset()).unwrap();
    for (status, header, bytes, accepted) in [
        (206, "bytes 1-2/3", "bc", true),
        (200, "bytes 1-2/3", "bc", false),
        (206, "bytes 0-1/3", "bc", false),
        (206, "bytes 1-2/3", "b", false),
    ] {
        let mut response = response(status, bytes).unwrap();
        response
            .headers
            .insert("content-range".into(), header.into());
        let mut client = fixture(vec![Ok(response)]);
        assert_eq!(
            client
                .download_bytes(
                    &selected,
                    Some(ByteRange { start: 1, end: 2 }),
                    Retry::Download
                )
                .is_ok(),
            accepted
        );
        assert_eq!(
            client.into_parts().0.requests[0].headers["Range"],
            "bytes=1-2"
        );
    }
    let mut client = fixture(vec![]);
    assert!(
        client
            .download_bytes(
                &selected,
                Some(ByteRange { start: 2, end: 1 }),
                Retry::Download
            )
            .is_err()
    );
    assert!(
        client
            .download_bytes(
                &selected,
                Some(ByteRange { start: 0, end: 3 }),
                Retry::Download
            )
            .is_err()
    );
}
#[test]
fn full_download_rejects_changed_bytes_short_body_and_partial_receipts() {
    for (status, body) in [(200, "abd"), (200, "ab"), (206, "abc")] {
        let mut client = fixture(vec![response(status, body)]);
        assert!(
            client
                .download_bytes(&Asset::parse(&asset()).unwrap(), None, Retry::Never)
                .is_err()
        );
    }
}
#[test]
fn download_asset_refuses_delete_and_reupload_under_same_name_and_changed_metadata() {
    let selected = Asset::parse(&asset()).unwrap();
    for field in ["deleted", "id", "name", "size", "digest", "state"] {
        let mut current = asset();
        match field {
            "id" => current["id"] = 8.into(),
            "size" => current["size"] = 4.into(),
            "deleted" => (),
            _ => current[field] = string("different"),
        }
        let assets = if field == "deleted" {
            vec![]
        } else {
            vec![current]
        };
        let mut client = CoordinatorReleases::new(
            fixture(vec![
                private_repo(),
                tag(),
                json_response(&Value::Array(assets)),
            ]),
            "outreach-control",
        );
        assert!(client.download_asset(&selected, None).is_err(), "{field}");
        let (fake, _, _) = client.into_parts();
        assert_eq!(fake.requests.len(), 3);
        assert!(fake.requests.iter().all(|r| !r.follow_download_redirects));
    }
}
#[test]
fn coordinator_download_retries_tag_and_each_inventory_page_before_bytes() {
    let mut page = listing().unwrap();
    page.headers.insert("link".into(), "<https://api.github.com/repositories/212613049/releases/12/assets?per_page=2&page=2>; rel=\"next\"".into());
    for by_handle in [false, true] {
        let mut client = CoordinatorReleases::new(
            fixture(vec![
                private_repo(),
                response(500, "tag failed"),
                response(503, "tag failed"),
                tag(),
                response(500, "page one failed"),
                response(503, "page one failed"),
                Ok(Response {
                    status: page.status,
                    headers: page.headers.clone(),
                    body: page.body.clone(),
                }),
                response(500, "page two failed"),
                response(503, "page two failed"),
                response(200, "[]"),
                response(500, "bytes failed"),
                response(503, "bytes failed"),
                response(200, "abc"),
            ]),
            "outreach-control",
        );
        let bytes = if by_handle {
            client.download_asset(&Asset::parse(&asset()).unwrap(), None)
        } else {
            client.download_task("a/b", "note.json", None)
        }
        .unwrap();
        assert_eq!(bytes, b"abc");
        let (fake, _, clock) = client.into_parts();
        assert_eq!(fake.requests.len(), 13);
        assert_eq!(clock.sleeps, [2, 5, 2, 5, 2, 5, 2, 5]);
        assert!(fake.requests[7..10].iter().all(|r| r.url == "https://api.github.com/repositories/212613049/releases/12/assets?per_page=2&page=2"));
        assert!(
            fake.requests[10..]
                .iter()
                .all(|r| r.url.ends_with("/releases/assets/7"))
        );
    }
}
#[test]
fn coordinator_download_metadata_retry_is_bounded_and_skips_client_or_transport_errors() {
    for page in [false, true] {
        for status in [401, 403, 404, 429, 500] {
            let mut responses = vec![private_repo()];
            if page {
                responses.push(tag());
            }
            responses.push(response(status, "failure"));
            if status == 500 {
                responses.extend([response(502, "failure"), response(503, "failure")]);
            }
            let expected = responses.len();
            let mut client = CoordinatorReleases::new(fixture(responses), "outreach-control");
            assert!(client.download("note.json", None).is_err());
            let (fake, _, clock) = client.into_parts();
            assert_eq!(fake.requests.len(), expected);
            assert_eq!(
                clock.sleeps,
                if status == 500 { vec![2, 5] } else { vec![] }
            );
        }
        for failure in [Failure::Network, Failure::Timeout] {
            let mut responses = vec![private_repo()];
            if page {
                responses.push(tag());
            }
            responses.push(Err(failure));
            let expected = responses.len();
            let mut client = CoordinatorReleases::new(fixture(responses), "outreach-control");
            assert!(client.download("note.json", None).is_err());
            let (fake, _, clock) = client.into_parts();
            assert_eq!(fake.requests.len(), expected);
            assert!(clock.sleeps.is_empty());
        }
    }
}
#[test]
fn handle_download_verifies_callers_digest_and_range_without_listing_twice() {
    for range in [None, Some(ByteRange { start: 1, end: 2 })] {
        let mut bytes = response(
            if range.is_some() { 206 } else { 200 },
            if range.is_some() { "bc" } else { "abc" },
        )
        .unwrap();
        if range.is_some() {
            bytes
                .headers
                .insert("content-range".into(), "bytes 1-2/3".into());
        }
        let mut client = CoordinatorReleases::new(
            fixture(vec![private_repo(), tag(), listing(), Ok(bytes)]),
            "outreach-control",
        );
        assert_eq!(
            client
                .download_asset(&Asset::parse(&asset()).unwrap(), range)
                .unwrap(),
            if range.is_some() {
                b"bc".to_vec()
            } else {
                b"abc".to_vec()
            }
        );
        assert_eq!(client.into_parts().0.requests.len(), 4);
    }
    for digest in [Value::Null, string("sha256:wrong")] {
        let mut selected = asset();
        selected["digest"] = digest;
        let mut client = CoordinatorReleases::new(
            fixture(vec![
                private_repo(),
                tag(),
                json_response(&Value::Array(vec![selected.clone()])),
                response(200, "abc"),
            ]),
            "outreach-control",
        );
        assert!(
            client
                .download_asset(&Asset::parse(&selected).unwrap(), None)
                .is_err()
        );
    }
}
#[test]
fn upload_validates_names_before_requests_and_requires_uploaded_state_and_readback_digest() {
    for name in [
        "",
        ".note",
        "note.",
        "note + ü.json",
        "a/b",
        "a\\b",
        "line\nbreak",
        "..",
        "~note",
    ] {
        let invalid = SourceFile {
            name: name.into(),
            bytes: b"abc".to_vec(),
        };
        let mut client = fixture(vec![]);
        assert!(
            client.upload_file("a/b", &invalid, false).is_err(),
            "{name}"
        );
        assert!(client.into_parts().0.requests.is_empty());
        let mut client = CoordinatorReleases::new(fixture(vec![]), "outreach-control");
        assert!(client.preserve_task("a/b", &invalid).is_err());
        assert!(client.into_parts().0.requests.is_empty());
    }
    let mut no_digest = asset();
    no_digest["digest"] = Value::Null;
    let mut client = fixture(vec![
        tag(),
        response(200, "[]"),
        json_response(&no_digest),
        json_response(&asset()),
    ]);
    client.upload_file("a/b", &file(), false).unwrap();
    let mut client = fixture(vec![
        tag(),
        response(200, "[]"),
        json_response(&no_digest),
        json_response(&no_digest),
    ]);
    assert!(client.upload_file("a/b", &file(), false).is_err());
    assert_eq!(client.into_parts().0.requests.len(), 4);
    for state in [Value::Null, string("starter"), string("uploading")] {
        let mut incomplete = asset();
        incomplete["state"] = state;
        let mut client = fixture(vec![json_response(&Value::Array(vec![incomplete]))]);
        assert!(client.assets("12").is_err());
    }
    for name in ["Note_1.2-3.json", "a", "a..b"] {
        asset_name(name).unwrap();
    }
}
#[test]
fn secondary_and_primary_rate_limits_return_metadata_without_sleep_or_body() {
    for status in [403, 429] {
        let mut response = response(status, "credential echo").unwrap();
        response.headers = BTreeMap::from([
            ("Retry-After".into(), "60".into()),
            ("x-ratelimit-reset".into(), "12345".into()),
            ("x-ratelimit-remaining".into(), "0".into()),
        ]);
        let mut client = fixture(vec![Ok(response)]);
        let failure = client.tag("tag").unwrap_err();
        assert_eq!(failure.summary["retry_after"], 60);
        assert_eq!(failure.summary["rate_reset"], 12345);
        assert!(
            !canonical(&failure.summary)
                .unwrap()
                .contains("credential echo")
        );
        assert!(client.into_parts().2.sleeps.is_empty());
    }
}
#[test]
fn nyxid_issue_inventory_uses_original_query_and_gateway_retry_policy() {
    let fake = Fake {
        responses: vec![
            Err(Failure::Network),
            response(503, "gateway"),
            response(200, "[]"),
        ]
        .into(),
        requests: vec![],
    };
    let mut client = Issues::new(
        fake,
        TestCredentials,
        Clock::default(),
        Proxy::new("https://nyx.example.invalid", "github", "service-id").unwrap(),
    );
    assert!(client.page(1).unwrap().is_array());
    let (fake, _, clock) = client.into_parts();
    assert_eq!(clock.sleeps, vec![2, 5]);
    assert_eq!(
        fake.requests[0].url,
        "https://nyx.example.invalid/api/v1/proxy/s/github/repos/the-omega-institute/trureturing-requests/issues?state=all&sort=created&direction=asc&per_page=100&page=1&_nyxid_via=service-id"
    );
    assert_eq!(
        fake.requests[0].headers["User-Agent"],
        "trureturing-outreach/credentials"
    );
    assert_eq!(fake.requests[0].timeout, Some(Duration::from_secs(30)));
}
#[test]
fn issue_post_is_never_retried_and_payload_and_marker_survive() {
    for failure in [Err(Failure::Network), response(503, "gateway")] {
        let fake = Fake {
            responses: vec![failure].into(),
            requests: vec![],
        };
        let mut client = Issues::new(
            fake,
            TestCredentials,
            Clock::default(),
            Proxy::new("https://nyx.example.invalid", "github", "id").unwrap(),
        );
        let payload = object([
            ("title", string("Exact statement")),
            (
                "body",
                string("<!-- outreach-formalization:original-key -->"),
            ),
        ]);
        assert!(client.post(&payload).is_err());
        let (fake, _, clock) = client.into_parts();
        assert_eq!(fake.requests.len(), 1);
        assert!(clock.sleeps.is_empty());
        assert_eq!(decode(&fake.requests[0].body).unwrap(), payload);
        assert!(fake.requests[0].url.ends_with("/issues?_nyxid_via=id"));
    }
}
#[test]
fn contents_update_preserves_branch_sha_and_only_changes_note_enrollment() {
    let mut original = catalog();
    original["notes"] =
        value(r#"[{"id":"zeta","problem_ids":["zeta"],"paused":true,"project_id":"project"}]"#);
    let mut client = fixture(vec![contents(&original), response(200, "{}")]);
    let updated = client.register(&metadata()).unwrap();
    assert_eq!(updated["notes"][1], original["notes"][0]);
    let (fake, _, _) = client.into_parts();
    assert!(
        fake.requests[0]
            .url
            .ends_with("contents/tables/publications.json?ref=data%20branch")
    );
    let body = decode(&fake.requests[1].body).unwrap();
    assert_eq!(body["sha"], "original-sha");
    assert_eq!(body["branch"], "data branch");
    assert_eq!(
        decode(&base64_decode(body["content"].as_str().unwrap()).unwrap()).unwrap(),
        updated
    );
}
#[test]
fn contents_noop_pause_link_conflict_and_concurrency_conflict_never_write_twice() {
    let mut original = catalog();
    original["notes"] = value(
        r#"[{"id":"alpha","problem_ids":["problem"],"paused":false,"next_problem_ids":["next"]}]"#,
    );
    let mut client = fixture(vec![contents(&original)]);
    assert_eq!(client.register(&metadata()).unwrap(), original);
    assert_eq!(client.into_parts().0.requests.len(), 1);
    for paused in [false, true] {
        original["notes"][0]["paused"] = paused.into();
        let mut note = metadata();
        if !paused {
            note["problem_ids"] = value(r#"["unreviewed"]"#);
        }
        let mut client = fixture(vec![contents(&original)]);
        assert!(client.register(&note).is_err());
        assert_eq!(client.into_parts().0.requests.len(), 1);
    }
    let mut client = fixture(vec![contents(&catalog()), response(409, "conflict")]);
    assert!(client.register(&metadata()).is_err());
    let (fake, _, clock) = client.into_parts();
    assert_eq!(fake.requests.len(), 2);
    assert!(clock.sleeps.is_empty());
}
#[test]
fn private_guard_precedes_all_storage_reads_and_writes() {
    let mut client = CoordinatorReleases::new(
        fixture(vec![response(200, r#"{"private":false}"#)]),
        "outreach-control",
    );
    assert!(client.ensure().is_err());
    assert_eq!(client.into_parts().0.requests.len(), 1);
}
#[test]
fn ensure_only_looks_up_the_tag_and_never_lists_assets() {
    for missing in [false, true] {
        let mut responses = vec![
            private_repo(),
            if missing {
                response(404, "missing")
            } else {
                tag()
            },
        ];
        if missing {
            responses.push(response(201, r#"{"id":12,"tag_name":"outreach-control"}"#));
        }
        let mut client = CoordinatorReleases::new(fixture(responses), "outreach-control");
        client.ensure().unwrap();
        let (fake, _, _) = client.into_parts();
        assert_eq!(fake.requests.len(), if missing { 3 } else { 2 });
        assert!(fake.requests.iter().all(|r| !r.url.contains("/assets")));
    }
}
#[test]
fn preserve_task_reuses_one_inventory_for_existing_new_and_batch_uploads() {
    for (exists, replay) in [(true, true), (true, false), (false, false)] {
        let mut responses = vec![
            private_repo(),
            if exists {
                tag()
            } else {
                response(404, "missing")
            },
        ];
        if exists {
            responses.push(if replay {
                listing()
            } else {
                response(200, "[]")
            });
        } else {
            responses.push(response(201, r#"{"id":12,"tag_name":"a/b"}"#));
        }
        if !replay {
            responses.extend([json_response(&asset()), json_response(&asset())]);
        }
        let mut client = CoordinatorReleases::new(fixture(responses), "outreach-control");
        client.preserve_task("a/b", &file()).unwrap();
        let (fake, _, _) = client.into_parts();
        assert_eq!(fake.requests.len(), if replay { 3 } else { 5 });
        assert_eq!(
            fake.requests
                .iter()
                .filter(|r| r.url.contains("/assets?per_page="))
                .count(),
            usize::from(exists)
        );
        assert_eq!(
            fake.requests
                .iter()
                .filter(|r| r.url.contains("/releases/tags/"))
                .count(),
            1
        );
    }
    for task in [false, true] {
        let second = SourceFile {
            name: "second.json".into(),
            bytes: b"abc".to_vec(),
        };
        let mut second_asset = asset();
        second_asset["id"] = 8.into();
        second_asset["name"] = string(&second.name);
        let mut client = CoordinatorReleases::new(
            fixture(vec![
                private_repo(),
                tag(),
                response(200, "[]"),
                json_response(&asset()),
                json_response(&asset()),
                json_response(&second_asset),
                json_response(&second_asset),
            ]),
            "outreach-control",
        );
        let files = [file(), second];
        let receipts = if task {
            client.preserve_task_batch("a/b", &files)
        } else {
            client.upload_batch(&files)
        }
        .unwrap();
        assert_eq!(receipts.len(), 2);
        let (fake, _, _) = client.into_parts();
        assert_eq!(fake.requests.len(), 7);
        assert_eq!(
            fake.requests
                .iter()
                .filter(|r| r.url.contains("/assets?per_page="))
                .count(),
            1
        );
    }
}
#[test]
fn disposable_deletion_refuses_missing_id_changed_name_non_disposable_and_current_snapshot() {
    for reason in [
        "missing-id",
        "changed-name",
        "non-disposable",
        "current-snapshot",
        "missing-pointer",
        "invalid-pointer",
    ] {
        let mut selected = asset();
        selected["name"] = string("state-old.sqlite3");
        let mut current = selected.clone();
        let mut pointer = empty_pointer();
        match reason {
            "missing-id" => current["id"] = 8.into(),
            "changed-name" => current["name"] = string("state-renamed.sqlite3"),
            "non-disposable" => {
                selected["name"] = string("important.json");
                current = selected.clone();
            }
            "current-snapshot" => {
                pointer["snapshot"] = object([("name", selected["name"].clone())])
            }
            "invalid-pointer" => pointer = object([]),
            _ => (),
        }
        let release = if reason == "missing-pointer" {
            tag()
        } else {
            control_tag(&pointer)
        };
        let mut client = CoordinatorReleases::new(
            fixture(vec![
                private_repo(),
                release,
                json_response(&Value::Array(vec![current])),
            ]),
            "outreach-control",
        );
        assert!(
            client
                .delete_disposable(&Asset::parse(&selected).unwrap())
                .is_err(),
            "{reason}"
        );
        let (fake, _, _) = client.into_parts();
        assert_eq!(fake.requests.len(), 3);
        assert!(fake.requests.iter().all(|r| r.method == "GET"));
        assert!(
            fake.requests[1]
                .url
                .ends_with("/releases/tags/outreach-control")
        );
    }
}
#[test]
fn disposable_deletion_accepts_each_control_class_and_refreshes_inventory_each_time() {
    for prefix in ["tick-log-", "run-log-", "state-"]
        .iter()
        .chain(INPUT_PREFIXES)
    {
        let mut selected = asset();
        selected["name"] = string(format!("{prefix}old.json"));
        let mut client = CoordinatorReleases::new(
            fixture(vec![
                private_repo(),
                control_tag(&empty_pointer()),
                json_response(&Value::Array(vec![selected.clone()])),
                response(204, ""),
                control_tag(&empty_pointer()),
                response(200, "[]"),
            ]),
            "outreach-control",
        );
        let selected = Asset::parse(&selected).unwrap();
        client.delete_disposable(&selected).unwrap();
        assert!(client.delete_disposable(&selected).is_err());
        let (fake, _, _) = client.into_parts();
        assert_eq!(fake.requests.len(), 6);
        assert_eq!(
            fake.requests[3].url,
            "https://api.github.com/repos/owner/private/releases/assets/7"
        );
        assert_eq!(fake.requests[3].method, "DELETE");
    }
}
#[test]
fn pointer_compares_patch_receipt_before_exact_release_id_readback() {
    let pointer = empty_pointer();
    let correct = object([
        ("id", 12.into()),
        ("body", string(canonical(&pointer).unwrap())),
    ]);
    for phase in ["patch", "readback", "success"] {
        for field in ["id", "body"] {
            let mut changed = correct.clone();
            changed[field] = if field == "id" {
                13.into()
            } else {
                string("changed")
            };
            let mut responses = vec![private_repo(), tag()];
            responses.push(json_response(if phase == "patch" {
                &changed
            } else {
                &correct
            }));
            if phase != "patch" {
                responses.push(json_response(if phase == "readback" {
                    &changed
                } else {
                    &correct
                }));
            }
            let mut client = CoordinatorReleases::new(fixture(responses), "outreach-control");
            assert_eq!(client.pointer(&pointer).is_ok(), phase == "success");
            let (fake, _, _) = client.into_parts();
            assert_eq!(fake.requests.len(), if phase == "patch" { 3 } else { 4 });
            assert_eq!(fake.requests[2].method, "PATCH");
            assert_eq!(
                decode(&fake.requests[2].body).unwrap()["body"],
                canonical(&pointer).unwrap()
            );
            assert!(
                fake.requests[2..]
                    .iter()
                    .all(|r| r.url.ends_with("/releases/12"))
            );
        }
    }
}
#[test]
fn release_creation_matches_publication_and_private_task_flags() {
    for private in [false, true] {
        let mut client = fixture(vec![response(201, r#"{"id":12,"tag_name":"a/b"}"#)]);
        client
            .create_release("a/b", "Title", "Notes", private)
            .unwrap();
        let (fake, _, _) = client.into_parts();
        let body = decode(&fake.requests[0].body).unwrap();
        assert_eq!(body["target_commitish"], "data branch");
        assert_eq!(body["make_latest"], "false");
        assert_eq!(
            body.get("prerelease"),
            if private {
                Some(&Value::Bool(true))
            } else {
                None
            }
        );
    }
}
#[test]
fn repository_dispatch_acceptance_is_one_post_with_no_run_success_claim() {
    for result in [
        response(204, ""),
        response(503, "unavailable"),
        Err(Failure::Network),
    ] {
        let accepted = result.as_ref().is_ok_and(|r| r.status == 204);
        let mut client = CoordinatorReleases::new(fixture(vec![result]), "tag");
        assert_eq!(
            client
                .repository_dispatch("owner/pages", "research-updates")
                .is_ok(),
            accepted
        );
        let (fake, _, clock) = client.into_parts();
        assert_eq!(fake.requests.len(), 1);
        assert_eq!(fake.requests[0].method, "POST");
        assert_eq!(
            fake.requests[0].url,
            "https://api.github.com/repos/owner/pages/dispatches"
        );
        assert_eq!(
            decode(&fake.requests[0].body).unwrap(),
            object([("event_type", string("research-updates"))])
        );
        assert!(clock.sleeps.is_empty());
    }
}
#[test]
fn download_redirect_strips_credentials_and_rejects_insecure_targets() {
    let request = Request {
        method: "GET".into(),
        url: "https://api.github.com/repos/o/r/releases/assets/7".into(),
        headers: BTreeMap::from([
            ("Authorization".into(), "synthetic-credential".into()),
            ("Range".into(), "bytes=0-1".into()),
        ]),
        body: vec![],
        timeout: None,
        max_response_bytes: Some(2),
        follow_download_redirects: true,
    };
    let same = download_redirect(&request, "/assets/7").unwrap();
    assert!(same.headers.contains_key("Authorization"));
    let external = download_redirect(
        &request,
        "https://release-assets.githubusercontent.com/file?signature=synthetic",
    )
    .unwrap();
    assert!(!external.headers.contains_key("Authorization"));
    assert_eq!(external.headers["Range"], "bytes=0-1");
    for url in [
        "http://example.org/file",
        "https://user:password@example.org/file",
        "//evil.invalid/file",
    ] {
        assert!(download_redirect(&request, url).is_err());
    }
}
#[test]
fn expired_budget_stops_before_transport_and_invalid_json_errors_are_content_free() {
    let mut client = fixture(vec![]);
    client.github.runtime.expire = true;
    assert_eq!(
        client.tag("tag").unwrap_err().summary["type"],
        "TimeoutError"
    );
    assert!(client.into_parts().0.requests.is_empty());
    let mut client = fixture(vec![response(200, "synthetic-private-body")]);
    let failure = client.tag("tag").unwrap_err();
    assert_eq!(failure.summary["type"], "JSONDecodeError");
    assert!(
        !canonical(&failure.summary)
            .unwrap()
            .contains("private-body")
    );
}
#[test]
fn base64_contents_roundtrip_all_byte_values_and_padding() {
    for length in 0..260 {
        let bytes: Vec<_> = (0..length).map(|n| n as u8).collect();
        assert_eq!(base64_decode(&base64_encode(&bytes)).unwrap(), bytes);
    }
    for malformed in ["A", "====", "AA=A", "AA==AAAA", "AAAA!==="] {
        assert!(base64_decode(malformed).is_err());
    }
    assert_eq!(base64_encode(b"abc"), "YWJj");
    assert_eq!(base64_decode("YQ==\n").unwrap(), b"a");
}

struct Saver {
    fail: bool,
    saved: usize,
}
impl outreach_core::mathesis_delivery::DeliveryServices for Saver {
    fn ledger_tag(&self) -> &str {
        "synthetic"
    }
    fn save_forced(
        &mut self,
        tables: &Value,
    ) -> StageResult<outreach_core::persistence::SavedSnapshot> {
        if self.fail {
            return Err(error("TimeoutError", "synthetic save failure"));
        }
        self.saved += 1;
        Ok(outreach_core::persistence::SavedSnapshot {
            generation: self.saved as u64,
            digest: outreach_canon::digest(tables)?,
        })
    }
    fn save(&mut self, _: &Value) -> StageResult<()> {
        Ok(())
    }
    fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
        unreachable!()
    }
    fn allow(&mut self, _: &str, _: &str) -> bool {
        true
    }
    fn queue_public_link(
        &mut self,
        _: Persisted<outreach_core::mathesis_delivery::LinkIntent>,
    ) -> StageResult<Value> {
        unreachable!()
    }
}
#[test]
fn real_core_mints_issue_permit_after_save_and_reconciles_lost_post_by_original_marker() {
    use outreach_core::{Environment, formalization_requests, ingest::Replay, persistence::Ledger};
    let case = value(include_str!(
        "../../../../scenarios/cases/formalization-test_formalization_requests-FilingTests-test_lost_post_is_reconciled_after_restoring_snapshot-2.json"
    ));
    for save_fails in [false, true] {
        let environment = Environment {
            config: case["config"].clone(),
            tables: object([]),
            workflow: &|_| Ok(string("synthetic")),
        };
        let mut replay = Replay::new(
            case["initial_rows"].clone(),
            0,
            case["now"].as_f64().unwrap(),
            &environment,
            &|_| unreachable!(),
        );
        replay
            .stage_update_times
            .push_back((replay.now, replay.now));
        let responses = if save_fails {
            vec![response(200, "[]")]
        } else {
            vec![response(200, "[]"), Err(Failure::Network)]
        };
        let fake = Fake {
            responses: responses.into(),
            requests: vec![],
        };
        let mut client = Issues::new(
            fake,
            TestCredentials,
            Clock::default(),
            Proxy::new("https://nyx.example.invalid", "github", "id").unwrap(),
        );
        let mut ledger = Ledger::new(Saver {
            fail: save_fails,
            saved: 0,
        });
        formalization_requests::advance(&mut replay, &mut client, &mut ledger).unwrap();
        let (fake, _, _) = client.into_parts();
        assert_eq!(
            fake.requests.iter().filter(|r| r.method == "POST").count(),
            usize::from(!save_fails)
        );
        if !save_fails {
            let original_payload = decode(&fake.requests[1].body).unwrap();
            assert_eq!(original_payload, case["script"][2]["args"][2]);
            let mut receipt = original_payload;
            receipt["html_url"] =
                string("https://github.com/the-omega-institute/trureturing-requests/issues/7");
            replay.now += 1801.;
            replay.clock_value = outreach_canon::float(replay.now).unwrap();
            replay
                .stage_update_times
                .push_back((replay.now, replay.now));
            let fake = Fake {
                responses: vec![json_response(&Value::Array(vec![receipt]))].into(),
                requests: vec![],
            };
            let mut client = Issues::new(
                fake,
                TestCredentials,
                Clock::default(),
                Proxy::new("https://nyx.example.invalid", "github", "id").unwrap(),
            );
            formalization_requests::advance(&mut replay, &mut client, &mut ledger).unwrap();
            assert_eq!(client.into_parts().0.requests.len(), 1);
            assert_eq!(
                replay.tables["tasks"]["rows"][0]["data"]["formalization_requests"][0]["state"],
                "filed"
            );
        }
    }
}

#[test]
fn nyxid_timeout_500_403_and_429_are_not_gateway_retries() {
    for failure in [
        Err(Failure::Timeout),
        response(500, "failure"),
        response(403, "limit"),
        response(429, "limit"),
    ] {
        let fake = Fake {
            responses: vec![failure].into(),
            requests: vec![],
        };
        let mut client = Issues::new(
            fake,
            TestCredentials,
            Clock::default(),
            Proxy::new("https://nyx.example.invalid", "github", "id").unwrap(),
        );
        assert!(client.page(1).is_err());
        let (fake, _, clock) = client.into_parts();
        assert_eq!(fake.requests.len(), 1);
        assert!(clock.sleeps.is_empty());
    }
}
#[test]
fn capacity_rejection_is_typed_for_caller_retention_without_automatic_cleanup() {
    let mut client = fixture(vec![
        tag(),
        response(200, "[]"),
        response(
            422,
            r#"{"errors":[{"field":"file_count","code":"limited"}]}"#,
        ),
    ]);
    let failure = client.upload_file("a/b", &file(), true).unwrap_err();
    assert_eq!(failure.summary["code"], "file_count limited");
    assert_eq!(client.into_parts().0.requests.len(), 3);
}

#[test]
fn authentication_headers_follow_direct_gh_and_nyxid_credential_paths() {
    let mut client = fixture(vec![response(404, "missing")]);
    client.tag("tag").unwrap();
    let (fake, _, _) = client.into_parts();
    assert_eq!(
        fake.requests[0].headers["Authorization"],
        "token synthetic-credential"
    );
    assert_eq!(
        fake.requests[0].headers["Accept"],
        "application/vnd.github.v3+json"
    );
    let fake = Fake {
        responses: vec![response(302, "")].into(),
        requests: vec![],
    };
    let mut client = Issues::new(
        fake,
        TestCredentials,
        Clock::default(),
        Proxy::new("https://nyx.example.invalid", "github", "id").unwrap(),
    );
    let failure = client.page(1).unwrap_err();
    assert!(failure.is_a("RuntimeError"));
    assert_eq!(failure.status(), None);
    let (fake, _, clock) = client.into_parts();
    assert_eq!(
        fake.requests[0].headers["Authorization"],
        "Bearer synthetic-credential"
    );
    assert!(clock.sleeps.is_empty());
}

#[test]
fn catalog_keeps_existing_public_entries_and_rejects_duplicate_aliases_and_future_dates() {
    let paper = value(
        r#"{"id":"paper","problem_ids":["problem"],"topic":"Topic","title":"Paper","authors":"Researcher","date":"2026-12-01","url":"https://arxiv.org/abs/2401.12345v2","venue":"arXiv","status":"preprint","summary":"Summary","evidence_url":"https://example.org/evidence"}"#,
    );
    let mut original = catalog();
    original["publications"] = Value::Array(vec![paper.clone()]);
    let mut client = fixture(vec![contents(&original), response(200, "{}")]);
    let updated = client.register(&metadata()).unwrap();
    assert_eq!(updated["publications"], original["publications"]);
    for duplicate in [true, false] {
        let mut original = original.clone();
        if duplicate {
            let mut alias = paper.clone();
            alias["id"] = string("other-paper");
            alias["url"] = string("https://doi.org/10.48550/arXiv.2401.12345");
            original["publications"].as_array_mut().unwrap().push(alias);
        } else {
            original["publications"][0]["date"] = string("2026-12-03");
        }
        let mut client = fixture(vec![contents(&original)]);
        assert!(client.register(&metadata()).is_err());
        assert_eq!(client.into_parts().0.requests.len(), 1);
    }
    for (name, expected) in [
        ("note.json", "application/json"),
        ("note.pdf", "application/pdf"),
        ("source.zip", "application/zip"),
        ("state.sqlite3", "application/octet-stream"),
        ("tick.log", "text/plain; charset=utf-8"),
    ] {
        assert_eq!(upload_content_type(name), expected);
    }
}
