use super::reads::replies;
use super::*;
use crate::presentation::{self, HTML_FORMAT_HEADER, HTML_LETTER, HTML_QUOTED};
use base64::{Engine, engine::general_purpose::STANDARD};
impl<T: HttpTransport, C: Credentials, R: Runtime> GraphMailbox<T, C, R> {
    pub(super) fn attachment_limit(&self, total: usize) -> StageResult<()> {
        let limit = match self.settings.get("max_total_attachment_bytes") {
            None => 25 * 1024 * 1024,
            Some(v) => v
                .as_u64()
                .ok_or_else(|| error("GateError", "Invalid mailbox.max_total_attachment_bytes"))?,
        };
        check(
            total as u64 <= limit,
            "Total message attachment size exceeds the mailbox limit",
        )
    }
    pub(super) fn decoded(&self, p: &Value) -> StageResult<Vec<(Value, Vec<u8>)>> {
        let decoded = array(&p["attachments"])
            .iter()
            .map(|a| {
                STANDARD
                    .decode(s(&a["content_b64"]))
                    .map(|raw| (a.clone(), raw))
                    .map_err(|_| error("ValueError", "Invalid attachment base64"))
            })
            .collect::<StageResult<Vec<_>>>()?;
        self.attachment_limit(decoded.iter().map(|(_, r)| r.len()).sum())?;
        Ok(decoded)
    }
    fn quote_suffixes(&mut self, m: &Value, p: &Value) -> StageResult<Vec<String>> {
        if !header(m, HTML_FORMAT_HEADER)
            .iter()
            .any(|v| v == HTML_QUOTED)
        {
            return Ok(vec![]);
        }
        let identity = (
            s(&p["thread_id"]).to_owned(),
            s(&p["latest_inbound_message_id"]).to_owned(),
        );
        if !self.quote_sources.contains_key(&identity) {
            let rows = self.thread(&identity.0)?;
            let sources: Vec<_> = rows
                .iter()
                .filter(|m| {
                    m["internetMessageId"] == identity.1
                        && m["isDraft"] != true
                        && address(&m["from"]) != s(&p["sender"])
                })
                .collect();
            check(
                sources.len() == 1,
                "Quoted reply source is missing or ambiguous",
            )?;
            check(
                lower(s(&sources[0]["body"]["contentType"])) == "text",
                "Graph did not return plain-text body",
            )?;
            let text = s(&sources[0]["body"]["content"])
                .replace("\r\n", "\n")
                .trim_end_matches('\n')
                .to_owned();
            let source = self.message_body(s(&sources[0]["id"]), true)?;
            check(
                source["internetMessageId"] == identity.1
                    && source["conversationId"] == identity.0
                    && source["isDraft"] != true
                    && address(&source["from"]) != s(&p["sender"]),
                "Quoted reply source identity changed",
            )?;
            self.quote_sources.insert(identity.clone(), (source, text));
        }
        let (source, text) = &self.quote_sources[&identity];
        let recipients: Vec<_> = array(&p["to"])
            .iter()
            .chain(array(&p["cc"]))
            .cloned()
            .collect();
        if !presentation::can_quote(source, &recipients) {
            return Ok(vec![]);
        }
        presentation::quote_suffixes(
            source,
            text,
            self.settings
                .get("html_style")
                .map(s)
                .unwrap_or(presentation::DEFAULT_HTML_STYLE),
            self.settings
                .get("display_timezone")
                .map(s)
                .unwrap_or(presentation::DEFAULT_DISPLAY_TIMEZONE),
            self.settings
                .get("max_quoted_html_bytes")
                .map(presentation::validate_quote_limit)
                .transpose()?
                .unwrap_or(presentation::DEFAULT_MAX_QUOTED_HTML_BYTES),
        )
    }
    pub(super) fn matches(&mut self, m: &Value, p: &Value, exact: bool) -> StageResult<bool> {
        let sorted = |v: &Value, graph: bool| {
            let mut out: Vec<_> = array(v)
                .iter()
                .map(|a| if graph { address(a) } else { s(a).to_owned() })
                .collect();
            out.sort();
            out
        };
        if address(&m["from"]) != s(&p["sender"])
            || sorted(&m["toRecipients"], true) != sorted(&p["to"], false)
            || sorted(&m["ccRecipients"], true) != sorted(&p["cc"], false)
            || m["subject"] != p["subject"]
        {
            return Ok(false);
        }
        check(
            lower(s(&m["body"]["contentType"])) == "text",
            "Graph did not return plain-text body",
        )?;
        let suffixes = self.quote_suffixes(m, p)?;
        if !presentation::letter_matches(
            s(&m["body"]["content"]),
            s(&p["body"]),
            presentation::is_html_letter(m),
            &suffixes,
        ) {
            return Ok(false);
        }
        let mut expected: BTreeMap<_, _> = self
            .decoded(p)?
            .into_iter()
            .map(|(a, r)| {
                (
                    s(&a["name"]).to_owned(),
                    (s(&a["media_type"]).to_owned(), r),
                )
            })
            .collect();
        let path = format!("/me/messages/{}/attachments", quote(s(&m["id"])));
        let query = if expected.values().any(|(_, r)| r.len() >= THRESHOLD) {
            "?$top=100&$select=id,name,size,contentType,isInline"
        } else {
            "?$top=100"
        };
        for value in self.graph.pages(&format!("{path}{query}"))? {
            let Some((media, raw)) = expected.remove(s(&value["name"])) else {
                return Ok(false);
            };
            if value["@odata.type"] != FILE_ATTACHMENT || value["isInline"] == true {
                return Ok(false);
            }
            if raw.len() >= THRESHOLD {
                if !value["size"]
                    .as_u64()
                    .is_some_and(|n| n >= raw.len() as u64 && n <= (raw.len() + 64 * 1024) as u64)
                {
                    return Ok(false);
                }
                if exact
                    && self.graph.request_bytes(
                        &format!("{path}/{}/$value", quote(s(&value["id"]))),
                        "GET",
                        None,
                    )? != raw
                {
                    return Ok(false);
                }
            } else {
                let encoded = if value["contentBytes"].is_null() {
                    self.attachment(m, &value)?
                } else {
                    value["contentBytes"].clone()
                };
                let bytes = STANDARD
                    .decode(s(&encoded))
                    .map_err(|_| error("ValueError", "Invalid attachment base64"))?;
                if value["contentType"] != media || bytes != raw {
                    return Ok(false);
                }
            }
        }
        Ok(expected.is_empty())
    }
    pub(super) fn own(&mut self, m: &Value, p: &Value, key: &str) -> StageResult<()> {
        check(
            self.owner()? == s(&p["sender"]),
            "Draft cleanup mailbox owner changed",
        )?;
        check(
            m["isDraft"] == true
                && header(m, "x-outreach-attempt") == vec![key.to_owned()]
                && self.matches(m, p, true)?,
            "Attempt draft is not our unchanged unsent draft; preserve the user version",
        )
    }
    pub(super) fn create(
        &mut self,
        p: &Value,
        key: &str,
        replacing: Option<&str>,
        mut quote_source: bool,
    ) -> StageResult<Value> {
        let decoded = self.decoded(p)?;
        let source = if p["kind"] == "reply" {
            let mut rows = self.thread(s(&p["thread_id"]))?;
            check(
                !rows
                    .iter()
                    .any(|m| m["isDraft"] == true && replacing.is_none_or(|id| s(&m["id"]) != id)),
                "A server draft already exists; preserve the user draft",
            )?;
            let digest = outreach_canon::digest(p)?;
            let converted = self
                .converted_reply_packet
                .as_ref()
                .filter(|proof| proof.digest == digest)
                .cloned();
            let outgoing = converted.as_ref().is_some_and(|proof| proof.outgoing);
            if let Some(proof) = &converted {
                check(
                    self.preflight_expires
                        .is_some_and(|at| self.graph.runtime.now() < at),
                    "Mailbox preflight expired; repeat fresh checks",
                )?;
                intake::check_reply_refusals(&rows, s(&p["sender"]), &proof.bounce_context)?;
                rows.retain(|m| {
                    !intake::inbound_delivery_failure(m, s(&p["sender"]), &proof.bounce_context)
                });
                let (latest, date, _) = Self::reply_source(&rows, s(&p["sender"]), true)?;
                check(
                    (date == "sentDateTime") == outgoing
                        && latest["internetMessageId"] == p["latest_inbound_message_id"],
                    "A newer incoming message requires a new reply/review",
                )?;
                quote_source &= !outgoing;
            }
            let sources: Vec<_> = rows
                .iter()
                .filter(|m| {
                    m["internetMessageId"] == p["latest_inbound_message_id"]
                        && m["isDraft"] != true
                        && (address(&m["from"]) == s(&p["sender"])) == outgoing
                })
                .collect();
            check(
                sources.len() == 1,
                "Latest inbound message is missing or ambiguous in the reply conversation",
            )?;
            check(
                lower(s(&sources[0]["body"]["contentType"])) == "text",
                "Graph did not return plain-text body",
            )?;
            let source_text = s(&sources[0]["body"]["content"])
                .replace("\r\n", "\n")
                .trim_end_matches('\n')
                .to_owned();
            let source = self.message_body(s(&sources[0]["id"]), quote_source)?;
            if let Some(proof) = &converted {
                intake::check_reply_refusals(
                    std::slice::from_ref(&source),
                    s(&p["sender"]),
                    &proof.bounce_context,
                )?;
            }
            check(
                source["internetMessageId"] == p["latest_inbound_message_id"]
                    && source["conversationId"] == p["thread_id"]
                    && source["isDraft"] != true
                    && converted.as_ref().is_none_or(|proof| {
                        address(&source["from"]) == address(&sources[0]["from"])
                            && !intake::inbound_delivery_failure(
                                &source,
                                s(&p["sender"]),
                                &proof.bounce_context,
                            )
                    })
                    && (address(&source["from"]) == s(&p["sender"])) == outgoing,
                "Reply source identity changed while reading threading headers",
            )?;
            let recipients: Vec<_> = array(&p["to"])
                .iter()
                .chain(array(&p["cc"]))
                .cloned()
                .collect();
            quote_source &= presentation::can_quote(&source, &recipients);
            if quote_source {
                self.quote_sources.insert(
                    (
                        s(&p["thread_id"]).into(),
                        s(&p["latest_inbound_message_id"]).into(),
                    ),
                    (source.clone(), source_text.clone()),
                );
            }
            Some((source, source_text))
        } else {
            let wanted: BTreeSet<_> = array(&p["to"])
                .iter()
                .chain(array(&p["cc"]))
                .map(s)
                .collect();
            for row in self.messages("drafts", &[], false)? {
                if replacing == Some(s(&row["id"])) {
                    continue;
                }
                check(
                    !recipients(&row).iter().any(|a| wanted.contains(a.as_str())),
                    "A server draft for this recipient already exists; preserve it",
                )?;
            }
            None
        };
        let small: Vec<_> = decoded
            .iter()
            .filter(|(_, r)| r.len() < THRESHOLD)
            .cloned()
            .collect();
        let large: Vec<_> = decoded
            .iter()
            .filter(|(_, r)| r.len() >= THRESHOLD)
            .cloned()
            .collect();
        self.drafts = None;
        let style = self
            .settings
            .get("html_style")
            .map(s)
            .unwrap_or(crate::presentation::DEFAULT_HTML_STYLE);
        let draft = if let Some((source, source_text)) = source {
            let zone = self
                .settings
                .get("display_timezone")
                .map(s)
                .unwrap_or(crate::presentation::DEFAULT_DISPLAY_TIMEZONE);
            let bodies = crate::presentation::draft_bodies_bounded(
                s(&p["body"]),
                &source,
                &source_text,
                quote_source,
                style,
                zone,
                self.settings
                    .get("max_quoted_html_bytes")
                    .map(presentation::validate_quote_limit)
                    .transpose()?
                    .unwrap_or(presentation::DEFAULT_MAX_QUOTED_HTML_BYTES),
            )?;
            let now = self.graph.runtime.now();
            let random = self.graph.runtime.random_byte()?;
            let encoded = STANDARD.encode(crate::mime::reply(
                p,
                key,
                &source,
                &bodies,
                &small,
                now,
                random,
                quote_source,
            )?);
            check(
                encoded.len() <= 4 * 1024 * 1024,
                "MIME draft exceeds Graph upload limit",
            )?;
            self.graph.mime(encoded.into_bytes())?
        } else {
            let recipient =
                |a: &Value| object([("emailAddress", object([("address", a.clone())]))]);
            let body = object([
                ("subject", p["subject"].clone()),
                (
                    "body",
                    object([
                        ("contentType", "HTML".into()),
                        (
                            "content",
                            crate::presentation::render_body(s(&p["body"]), style)?.into(),
                        ),
                    ]),
                ),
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
                (
                    "internetMessageHeaders",
                    vec![
                        object([("name", "x-outreach-attempt".into()), ("value", key.into())]),
                        object([
                            ("name", HTML_FORMAT_HEADER.into()),
                            ("value", HTML_LETTER.into()),
                        ]),
                    ]
                    .into(),
                ),
                (
                    "attachments",
                    small
                        .iter()
                        .map(|(a, _)| {
                            object([
                                ("@odata.type", FILE_ATTACHMENT.into()),
                                ("name", a["name"].clone()),
                                ("contentType", a["media_type"].clone()),
                                ("contentBytes", a["content_b64"].clone()),
                            ])
                        })
                        .collect::<Vec<_>>()
                        .into(),
                ),
            ]);
            self.graph.request("/me/messages", "POST", Some(&body))?
        };
        let id = s(&draft["id"]).to_owned();
        check(!id.is_empty(), "Created draft has no ID")?;
        let result = (|| {
            for (a, raw) in &large {
                self.upload_attachment(&id, a, raw)?;
            }
            let observed = self.message(&id)?;
            check(
                self.matches(&observed, p, false)?
                    && (large.is_empty() || observed["isDraft"] == true),
                "Created draft differs from the reviewed packet; do not send",
            )?;
            if p["kind"] == "reply" {
                check(
                    replies(&observed, p),
                    "Created reply is not in the original conversation",
                )?;
            }
            self.remember_history_write("drafts", &observed, false);
            Ok(observed)
        })();
        if result.is_err() {
            let cleanup = match self.message(&id) {
                Ok(m) => check(
                    m["id"] == id && m["isDraft"] == true,
                    "Created message is no longer a draft",
                )
                .and_then(|()| self.delete(&id).map(|_| ())),
                Err(e) if e.summary["http_status"] == 404 => Ok(()),
                Err(e) => Err(e),
            };
            if cleanup.is_err() {
                return Err(error(
                    "GateError",
                    "Incomplete draft could not be removed; retain original operation handle",
                ));
            }
        }
        result
    }
    pub(super) fn upload_attachment(&mut self, id: &str, a: &Value, raw: &[u8]) -> StageResult<()> {
        let size = raw.len();
        let session = self.graph.request(
            &format!("/me/messages/{}/attachments/createUploadSession", quote(id)),
            "POST",
            Some(&object([(
                "AttachmentItem",
                object([
                    ("attachmentType", "file".into()),
                    ("name", a["name"].clone()),
                    ("size", size.into()),
                    ("contentType", a["media_type"].clone()),
                ]),
            )])),
        )?;
        let url = s(&session["uploadUrl"]);
        let mut offset = 0;
        while offset < size {
            let mut end = (offset + 12 * 320 * 1024).min(size);
            for attempt in 0..3 {
                let result = (|| {
                    if attempt > 0 {
                        let state = match self.graph.upload(url, "GET", None, 0, 0) {
                            Err(e)
                                if end == size
                                    && [404, 410]
                                        .iter()
                                        .any(|s| e.summary["http_status"] == *s) =>
                            {
                                return Ok(());
                            }
                            result => result?.1,
                        };
                        let resume = upload_offset(&state)?;
                        check(
                            offset <= resume && resume <= end,
                            "Graph attachment upload returned an unexpected offset",
                        )?;
                        if resume == end {
                            return Ok(());
                        }
                        offset = resume;
                        end = (offset + 12 * 320 * 1024).min(size);
                    }
                    let (status, state) =
                        self.graph
                            .upload(url, "PUT", Some(&raw[offset..end]), offset, size)?;
                    if end == size {
                        check(
                            status == 201,
                            "Graph attachment upload did not confirm completion",
                        )?;
                    } else {
                        check(
                            [200, 202].contains(&status) && upload_offset(&state)? == end,
                            "Graph attachment upload did not confirm the chunk range",
                        )?;
                    }
                    Ok(())
                })();
                match result {
                    Ok(()) => break,
                    Err(e) if crate::graph::retryable_upload(&e) && attempt < 2 => {
                        self.graph.runtime.sleep(attempt + 1)
                    }
                    Err(e) => return Err(e),
                }
            }
            offset = end;
        }
        Ok(())
    }
    pub(super) fn delete(&mut self, id: &str) -> StageResult<Value> {
        check(!id.trim().is_empty(), "Missing draft remote ID")?;
        self.drafts = None;
        let deleted = self
            .graph
            .request(&format!("/me/messages/{}", quote(id)), "DELETE", None)?;
        self.remember_history_write("drafts", &object([("id", id.into())]), true);
        Ok(deleted)
    }
    // Private: there is no public unpermitted send or raw Graph escape hatch on
    // GraphMailbox. The core's send permit is the sole public caller.
    pub(super) fn submit_reviewed(
        &mut self,
        p: &Value,
        key: &str,
        boundary: &mut dyn delivery::SendBoundary,
    ) -> StageResult<Value> {
        let draft = self.create(p, key, None, true).map_err(|e| {
            let message = e
                .summary
                .get("message")
                .map(s)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| s(&e.summary["reason"]));
            let reason = if message.is_empty() {
                s(&e.summary["type"])
            } else {
                message
            };
            error("NotSent", &reason.chars().take(300).collect::<String>())
        })?;
        let id = s(&draft["id"]);
        check(
            self.preflight_expires
                .is_none_or(|expires| self.graph.runtime.now() < expires),
            "Missing, expired or mis-scoped send authority",
        )?;
        boundary.before_send(id)?;
        self.drafts = None;
        self.graph.request(
            &format!("/me/messages/{}/send", quote(id)),
            "POST",
            Some(&object([])),
        )?;
        self.remember_history_write("drafts", &draft, true);
        let mut sent = draft.clone();
        sent["isDraft"] = false.into();
        sent["sentDateTime"] = stamp(self.graph.runtime.now())?.into();
        self.remember_history_write("sentitems", &sent, false);
        self.sent = None;
        Ok(object([("locator", id.into())]))
    }
}
fn upload_offset(v: &Value) -> StageResult<usize> {
    let rows = array(&v["nextExpectedRanges"]);
    check(
        rows.len() == 1 && rows[0].is_string(),
        "Graph attachment upload did not return one expected range",
    )?;
    let re = regex::Regex::new(r"^([0-9]{1,12})(?:-[0-9]*)?$").expect("constant regex");
    let found = re.captures(s(&rows[0])).ok_or_else(|| {
        error(
            "GateError",
            "Graph attachment upload returned an invalid expected range",
        )
    })?;
    found[1]
        .parse()
        .map_err(|_| error("GateError", "Invalid upload offset"))
}
