use super::*;
impl<T: HttpTransport, C: Credentials, R: Runtime> GraphMailbox<T, C, R> {
    pub(super) fn history(&mut self, recipient: &str, drafts_only: bool) -> StageResult<Value> {
        if drafts_only {
            let recipient = folded(recipient);
            return Ok(self
                .messages("drafts", &[], false)?
                .into_iter()
                .filter_map(|mut row| {
                    if recipients(&row).contains(&recipient) || address(&row["from"]) == recipient {
                        row["folder"] = "drafts".into();
                        Some(row)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>()
                .into());
        }
        self.history_folders(recipient, &["inbox", "sentitems", "drafts"])
    }
    fn history_folders(&mut self, recipient: &str, folders: &[&str]) -> StageResult<Value> {
        let recipient = folded(recipient);
        let mut out = vec![];
        for &folder in folders {
            let now = self.history_window();
            let rows = if let Some(saved) = self.history.get(folder) {
                if folder != "drafts" {
                    self.preflight_started = self
                        .preflight_started
                        .min(self.history_observed.get(folder).copied().unwrap_or(now));
                }
                saved.clone().map_err(|summary| StageError { summary })?
            } else {
                if folder != "drafts" {
                    self.preflight_started = self.preflight_started.min(now);
                }
                let search = outreach_canon::dumps(
                    &Value::from(format!("participants:{recipient}")),
                    SerializeOptions::default(),
                )?;
                let rows = self.messages(
                    folder,
                    &[("$search", search), ("$select", HISTORY.into())],
                    false,
                )?;
                if rows.len() >= 1000 {
                    let rows = self.messages(folder, &[("$select", HISTORY.into())], false);
                    self.history_observed.insert(folder.into(), now);
                    self.history.insert(
                        folder.into(),
                        rows.as_ref()
                            .map(Clone::clone)
                            .map_err(|e| e.summary.clone()),
                    );
                    rows?
                } else {
                    rows
                }
            };
            for mut row in rows {
                if recipients(&row).contains(&recipient) || address(&row["from"]) == recipient {
                    row["folder"] = folder.into();
                    out.push(row);
                }
            }
        }
        Ok(out.into())
    }
    pub fn reply_drafts(&mut self) -> StageResult<Vec<Value>> {
        if self.drafts.is_none() {
            let result = self.messages(
                "drafts",
                &[
                    ("$select", DRAFT_HISTORY.into()),
                    ("$expand", "attachments($select=id,isInline)".into()),
                ],
                false,
            );
            self.drafts = Some(result.map_err(|e| e.summary));
        }
        self.drafts
            .as_ref()
            .expect("loaded drafts")
            .clone()
            .map_err(|summary| StageError { summary })
    }
    fn sent_by_id(&mut self, id: &str) -> StageResult<Value> {
        check(!id.trim().is_empty(), "Missing Sent Internet Message-ID")?;
        let mut rows = self.messages(
            "sentitems",
            &[
                (
                    "$filter",
                    format!("internetMessageId eq '{}'", id.replace('\'', "''")),
                ),
                ("$top", "10".into()),
            ],
            false,
        )?;
        rows.retain(|m| m["isDraft"] != true && m["internetMessageId"] == id);
        Ok(if rows.len() == 1 {
            rows.remove(0)
        } else {
            Value::Null
        })
    }
    fn subjects(&mut self, start: i64, end: i64, incremental: bool) -> StageResult<Value> {
        let rows=self.messages("sentitems",&[("$select","id,sentDateTime,toRecipients,ccRecipients,subject,internetMessageId,conversationId".into()),("$filter",format!("sentDateTime {} {} and sentDateTime le {} and isDraft eq false",if incremental {"gt"} else {"ge"},stamp(start as f64/1_000_000.)?,stamp(end as f64/1_000_000.)?)),("$orderby","sentDateTime desc".into())],false)?;
        let mut out = object([]);
        for row in rows {
            let key = intake::triage::normalized(s(&row["subject"]));
            let at = instant(&row["sentDateTime"]);
            if key.is_empty()
                || row["isDraft"] == true
                || at < start
                || at > end
                || (incremental && at == start)
            {
                continue;
            }
            let mut compact = object([]);
            for k in [
                "id",
                "sentDateTime",
                "toRecipients",
                "ccRecipients",
                "subject",
                "internetMessageId",
                "conversationId",
            ] {
                if row[k].is_string() || row.get(k).is_some_and(Value::is_null) {
                    compact[k] = row[k].clone();
                }
            }
            for k in ["toRecipients", "ccRecipients"] {
                compact[k] = array(&row[k])
                    .iter()
                    .map(|v| object([("emailAddress", object([("address", address(v).into())]))]))
                    .collect::<Vec<_>>()
                    .into();
            }
            if out.get(&key).is_none() {
                out[&key] = Value::Array(vec![]);
            }
            out[&key]
                .as_array_mut()
                .expect("subject rows")
                .push(compact);
        }
        Ok(out)
    }
    fn match_sent(&mut self, m: &Value, persons: &[Value], subjects: &Value) -> StageResult<Value> {
        let account = lower(s(&self.settings["account"]));
        let registered = |sent: &Value| -> Option<Value> {
            array(&sent["toRecipients"])
                .iter()
                .chain(array(&sent["ccRecipients"]))
                .map(address)
                .filter(|a| !a.is_empty() && a != &account)
                .find_map(|a| {
                    persons
                        .iter()
                        .find(|p| array(&p["emails"]).contains(&Value::from(a.clone())))
                        .cloned()
                })
        };
        let ids = regex::Regex::new(r"<[^<>\s]+>|[^\s,<>]+@[^\s,<>]+").expect("constant regex");
        for name in ["in-reply-to", "references"] {
            for value in header(m, name) {
                for id in ids.find_iter(&value) {
                    let id = if id.as_str().starts_with('<') {
                        id.as_str().to_owned()
                    } else {
                        format!("<{}>", id.as_str().trim_end_matches(['.', ',', ';']))
                    };
                    let sent = self.sent_by_id(&id)?;
                    if !sent.is_null()
                        && let Some(person) = registered(&sent)
                    {
                        return Ok(object([
                            ("match", "internet-message-id".into()),
                            ("sent", sent),
                            ("person", person),
                        ]));
                    }
                }
            }
        }
        if intake::sent_subject_requirement(m).is_some() {
            return Ok(Value::Null);
        }
        let end = instant(&m["receivedDateTime"]);
        let start = end.saturating_sub(90 * 86400 * 1_000_000);
        let index = self.subjects(start, end, false)?;
        let key = intake::triage::normalized(s(&m["subject"]));
        let mut candidates = array(&subjects[&key]).to_vec();
        candidates.extend(
            array(&index[&key])
                .iter()
                .filter(|v| (start..=end).contains(&instant(&v["sentDateTime"])))
                .map(|v| object([("sent", v.clone())])),
        );
        Ok(intake::match_sent_subject(m, persons, &account, &candidates).1)
    }
}
impl<T: HttpTransport, C: Credentials, R: Runtime> intake::Mailbox for GraphMailbox<T, C, R> {
    fn settings(&self) -> &Value {
        &self.settings
    }
    fn supports(&self, name: &str) -> bool {
        [
            "attachment_content",
            "native_matching",
            "sent_snapshot",
            "sent_message_by_internet_id",
            "match_inbound_sent",
            "sent_messages_to",
            "conversation_for_message",
            "research_thread",
            "thread",
        ]
        .contains(&name)
    }
    fn read(&mut self, read: intake::Read) -> StageResult<Value> {
        use intake::Read;
        match read {
            Read::VerifyOwner => Ok(self.owner()?.into()),
            Read::Inbox { since, through } => Ok(self
                .messages(
                    "inbox",
                    &[(
                        "$filter",
                        format!("receivedDateTime ge {since} and receivedDateTime le {through}"),
                    )],
                    false,
                )?
                .into()),
            Read::Thread {
                conversation,
                bounce_context,
            } => Ok(self
                .research_thread(&conversation, bounce_context.as_ref())?
                .into()),
            Read::SentSnapshot => Ok(self
                .sent
                .as_ref()
                .map(|(_, r)| r.clone())
                .unwrap_or_default()
                .into()),
            Read::SentById(id) => self.sent_by_id(&id),
            Read::SentTo(recipient) => {
                let recipient = lower(&recipient);
                let search = outreach_canon::dumps(
                    &Value::from(format!("participants:{recipient}")),
                    SerializeOptions::default(),
                )?;
                let rows = self.messages(
                    "sentitems",
                    &[("$search", search), ("$top", "25".into())],
                    false,
                )?;
                let latest = latest_message(
                    rows.iter()
                        .filter(|m| m["isDraft"] != true && recipients(m).contains(&recipient)),
                    "sentDateTime",
                )?;
                if let Some(m) = latest {
                    check(
                        !s(&m["conversationId"]).is_empty(),
                        "Sent context has no conversation identity",
                    )?;
                    Ok(self.thread(s(&m["conversationId"]))?.into())
                } else {
                    Ok(Value::Array(vec![]))
                }
            }
            Read::Locate(id) => {
                check(!s(&id).trim().is_empty(), "Missing internetMessageId")?;
                let rows = self.graph.pages(&format!(
                    "/me/messages?{}",
                    query(&[
                        (
                            "$filter",
                            format!("internetMessageId eq '{}'", s(&id).replace('\'', "''"))
                        ),
                        ("$select", "id,internetMessageId,conversationId".into()),
                        ("$top", "100".into())
                    ])
                ))?;
                let conversations: BTreeSet<_> = rows
                    .iter()
                    .filter(|m| m["internetMessageId"] == id)
                    .map(|m| s(&m["conversationId"]).to_owned())
                    .collect();
                check(
                    conversations.is_empty()
                        || (conversations.len() == 1 && !conversations.contains("")),
                    "internetMessageId resolves to ambiguous conversations",
                )?;
                Ok(conversations
                    .into_iter()
                    .next()
                    .map(Value::from)
                    .unwrap_or(Value::Null))
            }
            Read::SentSubjects {
                start,
                end,
                incremental,
            } => self.subjects(start, end, incremental),
            Read::Attachment {
                message,
                attachment,
            } => self.attachment(&message, &attachment),
            Read::MatchSent {
                message,
                persons,
                subjects,
                ..
            } => self.match_sent(&message, &persons, &subjects),
        }
    }
}
impl<T: HttpTransport, C: Credentials, R: Runtime> delivery::Mailbox for GraphMailbox<T, C, R> {
    fn supports(&self, _: delivery::MailboxFeature) -> bool {
        true
    }
    fn attempt_started(&mut self, at: f64) {
        self.attempt_started = at;
    }
    fn readback_clock(&mut self) -> f64 {
        self.graph.runtime.now()
    }
    fn record_readback(&mut self, task: &str, seconds: f64) {
        eprintln!("delivery-row {task} readback {seconds:.3}s");
    }
    fn observe(&mut self, read: delivery::MailboxRead) -> StageResult<Value> {
        use delivery::MailboxRead as Read;
        match read {
            Read::PrepareSentReadback(attempts) => {
                self.send_readback = None;
                self.send_readback_attempts = Value::Null;
                if array(&attempts).is_empty() {
                    return Ok(Value::Null);
                }
                let since = array(&attempts)
                    .iter()
                    .filter_map(|a| a["started"].as_f64())
                    .fold(f64::INFINITY, f64::min);
                let messages = self.messages(
                    "sentitems",
                    &[(
                        "$filter",
                        format!("sentDateTime ge {}", stamp(since - 300.)?),
                    )],
                    false,
                )?;
                self.send_readback = Some(outreach_core::send_journal::sent_matches(&object([
                    ("attempts", attempts.clone()),
                    ("messages", messages.into()),
                ]))?);
                self.send_readback_attempts = attempts;
                Ok(Value::Null)
            }
            Read::Preflight {
                packet,
                request,
                allow_draft,
            } => self.preflight(&packet, &request, allow_draft.as_deref()),
            Read::Lookup { packet, key } => {
                let m = if let Some(matches) = self.send_readback.as_ref().filter(|_| {
                    array(&self.send_readback_attempts)
                        .iter()
                        .any(|a| a["key"] == key)
                }) {
                    let ids = array(&matches[&key]);
                    check(
                        ids.len() <= 1,
                        "Multiple mailbox copies share an attempt; reconcile manually",
                    )?;
                    let id = ids.first().cloned();
                    if let Some(id) = id {
                        let m = self.message(s(&id))?;
                        let attempts = array(&self.send_readback_attempts)
                            .iter()
                            .filter(|a| a["key"] == key)
                            .cloned()
                            .collect::<Vec<_>>();
                        let correlated = outreach_core::send_journal::sent_matches(&object([
                            ("attempts", attempts.into()),
                            ("messages", vec![m.clone()].into()),
                        ]))?;
                        check(
                            m["id"] == id && array(&correlated[&key]) == [id],
                            "Sent identity changed after batch scan",
                        )?;
                        m
                    } else {
                        Value::Null
                    }
                } else {
                    self.find("sentitems", &key)?
                };
                if m.is_null() {
                    return Ok(m);
                }
                check(
                    m["isDraft"] != true && self.matches(&m, &packet, true)?,
                    "Actual Sent differs from the reviewed packet",
                )?;
                check(
                    !s(&m["internetMessageId"]).is_empty() && !s(&m["sentDateTime"]).is_empty(),
                    "Sent receipt is incomplete",
                )?;
                Ok(object([
                    ("idempotency_key", key.into()),
                    ("content_hash", outreach_canon::digest(&packet)?.into()),
                    ("remote_id", m["id"].clone()),
                    (
                        "evidence_ref",
                        format!("graph:sent:{}", s(&m["internetMessageId"])).into(),
                    ),
                    ("at", m["sentDateTime"].clone()),
                ]))
            }
            Read::LegacyNotSent { packet, key } => {
                if packet["kind"] != "reply" {
                    return Ok(Value::Null);
                }
                let m = self.find("drafts", &key)?;
                if m.is_null() {
                    return Ok(m);
                }
                self.own(&m, &packet, &key)?;
                Ok(
                    if !s(&m["conversationId"]).is_empty() && !replies(&m, &packet) {
                        format!("Created reply is not in the original conversation; verified own unsent draft {}",s(&m["id"])).into()
                    } else {
                        Value::Null
                    },
                )
            }
            Read::Find { folder, key } => self.find(&folder, &key),
            Read::DraftsFor(a) => self.history(&a, true),
            Read::RecipientHistory(a) => self.history(&a, false),
            Read::Thread(id) => Ok(self.thread(&id)?.into()),
            Read::ConversationMessages(id) => Ok(self.conversation(&id)?.into()),
            Read::Message(id) => self.message(&id),
            Read::SentItems(since) => self.sent_items(since),
            Read::DraftsFolder => self.folder("drafts"),
            Read::DeletedFolder => self.folder("deleteditems"),
            Read::VerifyOwner => Ok(self.owner()?.into()),
            Read::Matches { draft, packet } => Ok(self.matches(&draft, &packet, false)?.into()),
            Read::OwnDraft { draft, packet, key } => {
                self.own(&draft, &packet, &key)?;
                Ok(Value::Null)
            }
            Read::Messages(folder) => Ok(self.messages(&folder, &[], false)?.into()),
        }
    }
    fn save_draft(
        &mut self,
        intent: outreach_core::persistence::Persisted<delivery::DraftIntent>,
    ) -> StageResult<Value> {
        let i = intent.intent();
        let mut m = self.find("drafts", &i.key)?;
        let existing = !m.is_null();
        if !existing {
            check(
                !i.recovery,
                "Draft outcome unknown; retain intent and check the original attempt",
            )?;
            m = self.create(&i.packet, &i.key, None, false)?;
        }
        check(
            m["isDraft"] == true && self.matches(&m, &i.packet, existing)?,
            "Server draft was edited; preserve the user version",
        )?;
        Ok(object([
            ("remote_id", m["id"].clone()),
            ("attempt_key", i.key.clone().into()),
            (
                "evidence_ref",
                format!("graph:draft:{}", s(&m["id"])).into(),
            ),
            ("content_hash", outreach_canon::digest(&i.packet)?.into()),
            ("saved_at", m["createdDateTime"].clone()),
            ("conversationId", m["conversationId"].clone()),
        ]))
    }
    fn submit(
        &mut self,
        intent: outreach_core::persistence::Persisted<delivery::SendIntent>,
        boundary: &mut dyn delivery::SendBoundary,
    ) -> StageResult<Value> {
        let i = intent.intent();
        self.submit_reviewed(&i.packet, &i.key, boundary)
    }
    fn discard_draft(
        &mut self,
        intent: outreach_core::persistence::Persisted<delivery::DraftAttempt>,
    ) -> StageResult<Value> {
        let i = intent.intent();
        let m = self.find("drafts", &i.key)?;
        if !m.is_null() {
            let m = self.message(s(&m["id"]))?;
            self.own(&m, &i.packet, &i.key)?;
            self.delete(s(&m["id"]))?;
        }
        check(
            self.find("drafts", &i.key)?.is_null(),
            "Attempt draft cleanup is not yet confirmed",
        )?;
        Ok("Own unsent attempt draft removed or confirmed absent".into())
    }
    fn create_draft(
        &mut self,
        intent: outreach_core::persistence::Persisted<delivery::ReplacementIntent>,
    ) -> StageResult<Value> {
        let i = intent.intent();
        self.create(&i.packet, &i.key, Some(&i.replacing), false)
    }
    fn delete_draft(
        &mut self,
        intent: outreach_core::persistence::Persisted<delivery::DraftId>,
    ) -> StageResult<Value> {
        self.delete(&intent.intent().remote_id)
    }
    fn move_draft(
        &mut self,
        intent: outreach_core::persistence::Persisted<delivery::DraftId>,
    ) -> StageResult<Value> {
        let id = &intent.intent().remote_id;
        check(!id.trim().is_empty(), "Missing draft remote ID")?;
        self.drafts = None;
        let moved = self.graph.request(
            &format!("/me/messages/{}/move", quote(id)),
            "POST",
            Some(&object([("destinationId", "deleteditems".into())])),
        )?;
        self.remember_history_write("drafts", &object([("id", id.clone().into())]), true);
        Ok(moved)
    }
}
pub(super) fn replies(m: &Value, p: &Value) -> bool {
    m["conversationId"] == p["thread_id"]
        || header(m, "in-reply-to") == vec![s(&p["latest_inbound_message_id"]).to_owned()]
}
