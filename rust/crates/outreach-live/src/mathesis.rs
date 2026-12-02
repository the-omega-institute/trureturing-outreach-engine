//! managed/mathesis.py:24–158. No adapter retry/backoff or version allocation.
use crate::{
    check,
    credentials::{Credentials, Secret},
    http::{self, Request, Transport},
    matches,
};
use outreach_canon::{Value, canonical, sha256};
use outreach_core::{
    mathesis_delivery::{
        self, CollectionIntent, ManuscriptIntent, MathesisClient, Persisted, ReceiptHandle,
        StageResult, WithdrawIntent,
    },
    object, s, string,
};
use std::collections::BTreeMap;
pub const MAX_FILE: usize = 30 * 1024 * 1024;

pub struct Mathesis<T, C> {
    transport: T,
    credentials: C,
    base: String,
    owner: String,
    token: Option<Secret>,
}
impl<T: Transport, C: Credentials> Mathesis<T, C> {
    /// Settings must come from the same verified installation config as Python.
    pub fn new(
        transport: T,
        credentials: C,
        configured_base: &str,
        base: &str,
        owner: &str,
    ) -> StageResult<Self> {
        check(
            base == configured_base && base.starts_with("https://"),
            "GateError",
            "Use the verified Mathesis deployment",
        )?;
        Ok(Self {
            transport,
            credentials,
            base: base.into(),
            owner: owner.into(),
            token: None,
        })
    }
    pub fn transport(&self) -> &T {
        &self.transport
    }
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }
    fn request(
        &mut self,
        path: &str,
        method: &'static str,
        body: Option<Vec<u8>>,
        content_type: Option<&str>,
        auth: bool,
        limit: Option<usize>,
    ) -> StageResult<Vec<u8>> {
        check(
            path.starts_with("/api/v1/") && !path.contains(".."),
            "GateError",
            "Use the existing Mathesis API",
        )?;
        let mut headers =
            BTreeMap::from([("User-Agent".into(), "trureturing-outreach/mathesis".into())]);
        if auth && self.token.is_none() {
            self.token = Some(self.credentials.mathesis()?);
        }
        let secret = if auth { self.token.as_ref() } else { None };
        if let Some(secret) = &secret {
            headers.insert(
                "Authorization".into(),
                format!("Bearer {}", secret.expose()),
            );
        }
        if let Some(mime) = content_type {
            headers.insert("Content-Type".into(), mime.into());
        }
        let response = self.transport.send(Request {
            url: self.base.clone() + path,
            method,
            headers,
            body,
            timeout_seconds: 60,
            follow_redirects: false,
            read_limit: limit,
        })?;
        check(
            !(response.has_location && matches!(response.status, 301 | 302 | 303 | 307 | 308)),
            "RuntimeError",
            "CMA credentials cannot follow redirects",
        )?;
        http::success(response, secret.map(|s| s.expose()))
    }
    fn value(
        &mut self,
        path: &str,
        method: &'static str,
        body: Option<Value>,
    ) -> StageResult<Value> {
        let raw = body
            .as_ref()
            .map(canonical)
            .transpose()?
            .map(String::into_bytes);
        let mime = body.as_ref().map(|_| "application/json");
        let bytes = self.request(path, method, raw, mime, true, None)?;
        if bytes.is_empty() {
            Ok(object([]))
        } else {
            http::json(&bytes)
        }
    }
    /// Same readback used by core before it records a delivered collection.
    pub fn readback(&mut self, metadata: &Value) -> StageResult<Value> {
        mathesis_delivery::readback(self, metadata)
    }
    fn post_collection(&mut self, intent: &CollectionIntent) -> StageResult<Value> {
        // MIME boundary is transport-only; immutable identity is metadata, names,
        // and exact bytes (managed/recording.py ignores the random boundary).
        let metadata = canonical(&intent.metadata)?;
        let mut boundary = format!("outreach-{}", &sha256(metadata.as_bytes())[..32]);
        while [
            metadata.as_bytes(),
            intent.pdf.bytes.as_slice(),
            intent.source.bytes.as_slice(),
        ]
        .iter()
        .any(|b| b.windows(boundary.len()).any(|w| w == boundary.as_bytes()))
        {
            boundary.push('x');
        }
        let mut body = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"metadata\"\r\nContent-Type: application/json\r\n\r\n{metadata}\r\n").into_bytes();
        for (kind, file, magic, extension, mime) in [
            (
                "pdf",
                &intent.pdf,
                b"%PDF-".as_slice(),
                ".pdf",
                "application/pdf",
            ),
            (
                "source",
                &intent.source,
                b"PK\x03\x04".as_slice(),
                ".zip",
                "application/zip",
            ),
        ] {
            check(
                matches(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,199}\z", &file.name)
                    && file.name.to_ascii_lowercase().ends_with(extension)
                    && file.bytes.starts_with(magic)
                    && !file.bytes.is_empty()
                    && file.bytes.len() <= MAX_FILE
                    && intent.metadata["review"][format!("{kind}_sha256")] == sha256(&file.bytes),
                "GateError",
                "Pre-reviewed upload differs from the exact PASS file",
            )?;
            body.extend(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{kind}\"; filename=\"{}\"\r\nContent-Type: {mime}\r\n\r\n", file.name).as_bytes());
            body.extend(&file.bytes);
            body.extend(b"\r\n");
        }
        body.extend(format!("--{boundary}--\r\n").as_bytes());
        self.verify_owner()?;
        let raw = self.request(
            "/api/v1/pre-reviewed-deliveries",
            "POST",
            Some(body),
            Some(&format!("multipart/form-data; boundary={boundary}")),
            true,
            None,
        )?;
        mathesis_delivery::collection_receipt(&http::json(&raw)?, &intent.metadata)
    }
}
impl<T: Transport, C: Credentials> MathesisClient for Mathesis<T, C> {
    fn verify_owner(&mut self) -> StageResult<()> {
        let me = self.value("/api/v1/me", "GET", None)?;
        check(
            me["id"] == self.owner,
            "GateError",
            "Mathesis authenticated another submitting account",
        )
    }
    fn find(&mut self, metadata: &Value) -> StageResult<Value> {
        self.value(
            &format!(
                "/api/v1/manuscript-deliveries?producer={}&work_id={}&purpose={}",
                http::quote(s(&metadata["producer"]), true),
                http::quote(s(&metadata["work_id"]), true),
                http::quote(s(&metadata["paper"]["purpose"]), true)
            ),
            "GET",
            None,
        )
    }
    fn status(&mut self, handle: &ReceiptHandle) -> StageResult<Value> {
        self.value(
            &format!(
                "/api/v1/submissions/{}/delivery{}",
                http::quote(&handle.submission, false),
                if handle.version != 0 {
                    format!("?version={}", handle.version)
                } else {
                    String::new()
                }
            ),
            "GET",
            None,
        )
    }
    fn deliver(&mut self, permit: Persisted<ManuscriptIntent>) -> StageResult<Value> {
        let intent = permit.intent();
        check(
            !intent.source.bytes.is_empty() && intent.source.bytes.len() <= MAX_FILE,
            "GateError",
            "Mathesis accepts at most 30 MiB of source",
        )?;
        self.verify_owner()?;
        let receipt = self.value(
            "/api/v1/manuscript-deliveries",
            "POST",
            Some(object([
                ("metadata", intent.metadata.clone()),
                ("filename", string(&intent.source.name)),
                ("source_base64", string(base64(&intent.source.bytes))),
            ])),
        )?;
        check(
            receipt["schema"] == "mathesis.manuscript-receipt.v1"
                && ["producer", "work_id"]
                    .iter()
                    .all(|k| receipt[k] == intent.metadata[k])
                && receipt["upstream_version"] == intent.metadata["version"]
                && receipt["source_sha256"] == sha256(&intent.source.bytes),
            "GateError",
            "Mathesis receipt does not match the delivered source identity",
        )?;
        check(
            intent.metadata["paper"]["purpose"] != "review_only"
                || receipt["publication"].is_null(),
            "GateError",
            "A private review unexpectedly has a publication",
        )?;
        Ok(receipt)
    }
    fn deliver_pre_reviewed(&mut self, permit: Persisted<CollectionIntent>) -> StageResult<Value> {
        self.post_collection(permit.intent())
    }
    fn withdraw(&mut self, permit: Persisted<WithdrawIntent>) -> StageResult<Value> {
        self.value(
            &format!(
                "/api/v1/submissions/{}/withdraw",
                http::quote(&permit.intent().submission, false)
            ),
            "POST",
            None,
        )
    }
    fn collected(&mut self, work: &str, version: &Value) -> StageResult<Value> {
        check(
            matches(r"\A[a-z0-9-]{1,160}\z", work),
            "GateError",
            "Invalid collected work slug",
        )?;
        self.value(
            &format!(
                "/api/v1/collected-papers/{work}{}",
                if version.is_null() {
                    String::new()
                } else {
                    format!(
                        "?version={}",
                        http::quote(&outreach_core::py_str(version), true)
                    )
                }
            ),
            "GET",
            None,
        )
    }
    fn collected_file(&mut self, work: &str, version: &Value, kind: &str) -> StageResult<Vec<u8>> {
        check(
            matches(r"\A[a-z0-9-]{1,160}\z", work)
                && version.as_u64().is_some_and(|n| n > 0)
                && ["pdf", "source"].contains(&kind),
            "GateError",
            "Read an exact collected file version",
        )?;
        let raw = self.request(
            &format!("/api/v1/collected-papers/{work}/files/{kind}?version={version}"),
            "GET",
            None,
            None,
            false,
            Some(MAX_FILE),
        )?;
        check(
            !raw.is_empty() && raw.len() <= MAX_FILE,
            "GateError",
            "Invalid collected file size",
        )?;
        Ok(raw)
    }
}
pub(crate) fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut result = String::new();
    for chunk in bytes.chunks(3) {
        let bits = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for i in 0..4 {
            result.push(if i > chunk.len() {
                '='
            } else {
                ALPHABET[((bits >> (18 - i * 6)) & 63) as usize] as char
            });
        }
    }
    result
}
