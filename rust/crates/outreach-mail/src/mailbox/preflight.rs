use super::*;
impl<T: HttpTransport, C: Credentials, R: Runtime> GraphMailbox<T, C, R> {
    pub(super) fn preflight(
        &mut self,
        p: &Value,
        request: &Value,
        allow: Option<&str>,
    ) -> StageResult<Value> {
        self.preflight_started = self.graph.runtime.now();
        self.owner_receipt_cache.clear();
        self.outgoing_reply_packet = None;
        let mut outgoing = false;
        if self
            .history_observed
            .iter()
            .filter(|(folder, _)| folder.as_str() != "drafts")
            .map(|(_, at)| at)
            .any(|at| self.preflight_started - at > 30.)
        {
            self.history.clear();
            self.history_observed.clear();
            self.history_started = None;
        }
        let account = self.owner()?;
        check(
            account == s(&p["sender"]),
            "Approved sender differs from actual mailbox owner",
        )?;
        check(
            self.settings["reconciled"] == true,
            "Complete Inbox/Sent reconciliation before any mailbox write",
        )?;
        self.decoded(p)?;
        let mut evidence = object([]);
        if p["kind"] == "firstcontact" {
            let wanted: BTreeSet<_> = array(&p["to"])
                .iter()
                .chain(array(&p["cc"]))
                .map(s)
                .collect();
            for recipient in wanted {
                let rows = self.history(recipient, false)?;
                check(
                    !array(&rows).iter().any(|r| r["folder"] == "sentitems"),
                    "Actual Sent already contains contact with this recipient",
                )?;
                check(
                    !array(&rows)
                        .iter()
                        .any(|r| r["folder"] == "inbox" && address(&r["from"]) == recipient),
                    "Actual Inbox already contains correspondence; use the existing thread",
                )?;
            }
        } else {
            let rows = self.thread(s(&p["thread_id"]), false)?;
            check(
                !rows
                    .iter()
                    .any(|m| m["isDraft"] == true && allow.is_none_or(|id| s(&m["id"]) != id)),
                "A server draft already exists; preserve the user draft",
            )?;
            let converted = &request["inputs"]["converted_firstcontact"];
            let (latest, date, sent) = Self::reply_source(&rows, &account, !converted.is_null())?;
            outgoing = date == "sentDateTime";
            check(
                latest["internetMessageId"] == p["latest_inbound_message_id"],
                "A newer incoming message requires a new reply/review",
            )?;
            self.no_newer(p, latest, &account, request, date)?;
            if let Some(exception) = recipient_exception(
                p,
                latest,
                &account,
                &rows,
                &self.settings["team_addresses"],
                converted,
            )? {
                if !converted.is_null() {
                    for value in array(&exception["added"]) {
                        let recipient = s(value);
                        let history = self.history(recipient, false)?;
                        let prefix = format!(
                            "{}{recipient}: ",
                            outreach_core::paper_held::RECIPIENT_BLOCK
                        );
                        check(
                            !array(&history).iter().any(|r| r["folder"] == "sentitems"),
                            &format!("{prefix}already-contacted-in-sent"),
                        )?;
                        check(
                            !array(&history).iter().any(|r| {
                                r["folder"] == "inbox" && address(&r["from"]) == recipient
                            }),
                            &format!("{prefix}already-contacted-in-inbox"),
                        )?;
                    }
                }
                evidence["recipient_exception"] = exception;
            }
            evidence["mail_thread_contacts"] = thread_contacts(&rows, latest, p)?;
            check(
                sent.map(|m| &m["internetMessageId"])
                    .unwrap_or(&Value::Null)
                    == &request["inputs"]["latest_sent_message_id"],
                "Actual Sent changed or its source identity was not captured",
            )?;
            let base_url = s(&self.settings["mathesis_base_url"]).to_owned();
            if delivery::mathesis::contains_invitation(s(&p["body"]), &base_url) {
                delivery::mathesis::require_once(
                    self,
                    p,
                    &Value::Array(rows),
                    &account,
                    &self.settings["team_addresses"].clone(),
                    &base_url,
                    !converted.is_null(),
                )?;
                let mut drafts = vec![];
                let recipients: BTreeSet<_> = array(&p["to"])
                    .iter()
                    .chain(array(&p["cc"]).iter().filter(|_| !converted.is_null()))
                    .map(|a| folded(s(a)))
                    .filter(|a| {
                        a != &account
                            && !array(&self.settings["team_addresses"])
                                .iter()
                                .any(|t| folded(s(t)) == *a)
                    })
                    .collect();
                let mut context = request["owner_draft"].clone();
                if context.is_object() {
                    let mut saved = array(&context["saved_replies"]).to_vec();
                    saved.extend(array(&context["introduction_drafts"]).iter().cloned());
                    context["saved_replies"] = saved.into();
                }
                for recipient in recipients {
                    drafts.extend(self.owner_receipt_messages(
                        &context,
                        &account,
                        &recipient,
                        &Value::Null,
                        allow,
                    )?);
                }
                delivery::mathesis::require_unsent_once(&drafts, &account, &base_url)?;
            }
        }
        let now = self.graph.runtime.now();
        let expires = self.preflight_started + 60.;
        check(
            now < expires,
            "Mailbox preflight expired; repeat fresh checks",
        )?;
        self.preflight_expires = Some(expires);
        if outgoing {
            self.outgoing_reply_packet = Some(outreach_canon::digest(p)?);
        }
        evidence["checked_at"] = outreach_canon::float(self.preflight_started)?;
        evidence["expires_at"] = outreach_canon::float(expires)?;
        evidence["complete"] = true.into();
        evidence["paused"] = false.into();
        evidence["contacts"] = object([]);
        for a in array(&p["to"]).iter().chain(array(&p["cc"])) {
            evidence["contacts"][s(a)] = "clear".into();
        }
        Ok(evidence)
    }
    fn owner_receipt_messages(
        &mut self,
        context: &Value,
        account: &str,
        recipient: &str,
        conversation: &Value,
        exclude: Option<&str>,
    ) -> StageResult<Vec<Value>> {
        let mut live = vec![];
        for receipt in delivery::owner_drafts::receipts(context, account, recipient, conversation) {
            let id = s(&receipt["remote_id"]);
            if exclude == Some(id) {
                continue;
            }
            if !self.owner_receipt_cache.contains_key(id) {
                check(
                    self.owner_receipt_cache.len() < delivery::owner_drafts::RECEIPT_READ_LIMIT,
                    "Owner-draft receipt read bound exceeded",
                )?;
                self.owner_receipt_cache.insert(id.into(), Value::Null);
                let mut message = match self.message(id) {
                    Err(e) if e.summary["http_status"] == 404 => continue,
                    result => result?,
                };
                if message["id"] == id
                    && message["isDraft"] == true
                    && message["parentFolderId"] == self.folder("drafts")?
                {
                    message["folder"] = "drafts".into();
                    self.owner_receipt_cache.insert(id.into(), message);
                }
            }
            let message = &self.owner_receipt_cache[id];
            if message.is_object()
                && message["conversationId"] == receipt["conversationId"]
                && address(&message["from"]) == account
                && array(&message["toRecipients"])
                    .iter()
                    .chain(array(&message["ccRecipients"]))
                    .any(|a| address(a) == recipient)
            {
                live.push(message.clone());
            }
        }
        Ok(live)
    }
    fn no_newer(
        &mut self,
        p: &Value,
        latest: &Value,
        account: &str,
        request: &Value,
        source_date: &str,
    ) -> StageResult<()> {
        if self.settings["cross_conversation_guard"] != true {
            return Ok(());
        }
        let owner_draft = &request["owner_draft"];
        let handled = &request["handled_inbound"];
        let unresolved = &request["unresolved_reply_recipients"];
        let team: BTreeSet<_> = array(&self.settings["team_addresses"])
            .iter()
            .map(|a| folded(s(a)))
            .collect();
        let since = checked_instant(&latest[source_date])?;
        let primary: BTreeSet<_> = array(&p["to"]).iter().map(|a| folded(s(a))).collect();
        let wanted: BTreeSet<_> = array(&p["to"])
            .iter()
            .chain(array(&p["cc"]))
            .map(|a| folded(s(a)))
            .filter(|a| a != account && !team.contains(a))
            .collect();
        for recipient in wanted {
            let historical = unresolved.get(&recipient);
            let allow_no_reply =
                historical.is_none() && !array(unresolved).iter().any(|a| a == &recipient);
            let history = self.history(&recipient, false)?;
            let rows = array(&history);
            let replied: Vec<_> = rows
                .iter()
                .filter(|r| {
                    r["folder"] == "sentitems"
                        && r["isDraft"] != true
                        && !s(&r["sentDateTime"]).is_empty()
                })
                .map(|r| checked_instant(&r["sentDateTime"]))
                .collect::<StageResult<_>>()?;
            if primary.contains(&recipient) {
                let incoming: Vec<_> = rows
                    .iter()
                    .filter(|r| {
                        r["folder"] == "inbox"
                            && r["isDraft"] != true
                            && address(&r["from"]) == recipient
                            && !s(&r["receivedDateTime"]).is_empty()
                    })
                    .map(|r| Ok((r, checked_instant(&r["receivedDateTime"])?)))
                    .collect::<StageResult<Vec<_>>>()?
                    .into_iter()
                    .filter(|(_, at)| *at > since)
                    .collect();
                for r in rows {
                    if r["folder"] == "sentitems"
                        && r["isDraft"] != true
                        && !s(&r["sentDateTime"]).is_empty()
                        && r["conversationId"] != p["thread_id"]
                    {
                        let at = checked_instant(&r["sentDateTime"])?;
                        check(
                            at <= since
                                || incoming.iter().any(|(m, received)| {
                                    m["conversationId"] == r["conversationId"] && *received < at
                                }),
                            &format!(
                                "Actual Sent to {recipient} after the latest incoming message in another conversation; re-check whether this reply is still needed"
                            ),
                        )?;
                    }
                }
            }
            for r in rows {
                if r["folder"] == "inbox"
                    && r["isDraft"] != true
                    && r["conversationId"] != p["thread_id"]
                    && address(&r["from"]) == recipient
                    && !s(&r["receivedDateTime"]).is_empty()
                {
                    let at = checked_instant(&r["receivedDateTime"])?;
                    if at <= since || replied.iter().any(|sent| *sent > at) {
                        continue;
                    }
                    let reviewed = delivery::owner_drafts::handles_inbound(handled, r, at);
                    if allow_no_reply && reviewed {
                        continue;
                    }
                    let covered = if owner_draft.is_object() {
                        let candidates = delivery::owner_drafts::coverage_receipts(
                            owner_draft,
                            rows,
                            r,
                            account,
                            &recipient,
                        );
                        let evidence = self.owner_receipt_messages(
                            &object([("saved_replies", candidates.into())]),
                            account,
                            &recipient,
                            &r["conversationId"],
                            None,
                        )?;
                        delivery::owner_drafts::covered(
                            owner_draft,
                            &evidence,
                            r,
                            account,
                            &recipient,
                        )
                    } else {
                        false
                    };
                    if !covered {
                        let claimant = if reviewed {
                            historical
                        } else {
                            delivery::owner_drafts::inbound_claim(&request["blocked_inbound"], r)
                        };
                        return Err(error(
                            "GateError",
                            &delivery::owner_drafts::hold_reason(&recipient, claimant),
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}
fn body_addresses(m: &Value) -> BTreeSet<String> {
    if folded(s(&m["body"]["contentType"])) != "text" {
        return BTreeSet::new();
    }
    regex::Regex::new(r"[\w.!#$%&'*+/=?^`{|}~-]+@[\w-]+(?:\.[\w-]+)+")
        .expect("constant regex")
        .find_iter(s(&m["body"]["content"]))
        .map(|m| folded(m.as_str().trim_end_matches('.')))
        .collect()
}
fn recipient_exception(
    p: &Value,
    latest: &Value,
    account: &str,
    rows: &[Value],
    team: &Value,
    converted: &Value,
) -> StageResult<Option<Value>> {
    let sender = address(&latest["from"]);
    let mut expected = recipients(latest);
    expected.insert(sender.clone());
    expected.remove(account);
    let actual: BTreeSet<_> = array(&p["to"])
        .iter()
        .chain(array(&p["cc"]))
        .map(|a| s(a).to_owned())
        .collect();
    let added: BTreeSet<_> = actual.difference(&expected).cloned().collect();
    let removed: BTreeSet<_> = expected.difference(&actual).cloned().collect();
    if !converted.is_null() {
        use outreach_core::paper_held::{RECIPIENT_BLOCK, packet_recipients};
        packet_recipients(converted, p).map_err(|err| error("GateError", &err.to_string()))?;
        let to: BTreeSet<_> = array(&converted["to"])
            .iter()
            .map(|v| s(v).to_owned())
            .collect();
        let cc: BTreeSet<_> = array(&converted["cc"])
            .iter()
            .map(|v| s(v).to_owned())
            .collect();
        for message in rows.iter().filter(|m| m["isDraft"] != true) {
            expected.insert(address(&message["from"]));
            expected.extend(recipients(message));
        }
        expected.remove(account);
        check(
            to.is_subset(&expected),
            &format!(
                "{RECIPIENT_BLOCK}plan includes a To author who is absent from the conversation"
            ),
        )?;
        // Earlier To participants already belong to this conversation.
        let added: Vec<_> = added
            .intersection(&cc)
            .map(|a| Value::from(a.as_str()))
            .collect();
        return Ok((!added.is_empty() || !removed.is_empty()).then(|| {
            object([
                ("basis", "converted-firstcontact".into()),
                ("message_id", latest["id"].clone()),
                ("internet_message_id", latest["internetMessageId"].clone()),
                ("added", Value::Array(added)),
                (
                    "replaced",
                    Value::Array(removed.into_iter().map(Value::from).collect()),
                ),
            ])
        }));
    }
    if added.is_empty() && removed.is_empty() {
        return Ok(None);
    }
    let mentioned = body_addresses(latest);
    let mut ours: BTreeSet<_> = rows
        .iter()
        .filter(|m| m["isDraft"] != true && address(&m["from"]) == account)
        .flat_map(recipients)
        .collect();
    ours.remove(account);
    ours.extend(array(team).iter().map(|a| lower(s(a))));
    let text = s(&latest["body"]["content"]);
    // Rust regex has no lookaround: the prefix is matched first, then Python's
    // negative sentence and address-boundary checks are evaluated explicitly.
    let redirected=added.iter().any(|a| {
        let pattern=format!(r"(?i)(?:^|[.!?\n]\s*|\bplease\s+|\b(?:could|can) you\s+|\byou can\s+)(?P<action>(?:(?:send|forward)\b[^\n.!?]{{0,160}}\bto\s+(?:me\s+(?:at|on)\s*)?|(?:contact|reach|e-?mail)\s+me\s+(?:at|on)|(?:reply|respond|write|use)\s+(?:(?:to|at)\s+)?(?:me\s+(?:at|on)\s*)?)\s*<?{})",regex::escape(a));
        regex::Regex::new(&pattern).is_ok_and(|re|re.captures_iter(text).any(|captures| {
            let m=captures.get(0).expect("match");
            let tail=&text[m.end()..];
            let continuation=regex::Regex::new(r"^(?:[\w@+\-]|\.[\w-])").expect("constant regex").is_match(tail);
            let sentence=text[captures.name("action").expect("action").start()..].split(['\n','.','!','?']).next().unwrap_or("");
            !continuation && !regex::Regex::new(r"(?i)\b(?:not|never|don't)\b").expect("constant regex").is_match(sentence)
        }))
    });
    check(
        added
            .iter()
            .all(|a| mentioned.contains(a) || ours.contains(a))
            && (removed.is_empty()
                || (removed == BTreeSet::from([sender]) && !added.is_empty() && redirected)),
        "Reply-all recipients differ from the latest incoming message",
    )?;
    Ok(Some(object([
        (
            "basis",
            if added.is_subset(&mentioned) {
                "latest-incoming-body"
            } else {
                "earlier-sent-in-thread"
            }
            .into(),
        ),
        ("message_id", latest["id"].clone()),
        ("internet_message_id", latest["internetMessageId"].clone()),
        (
            "added",
            added
                .into_iter()
                .map(Value::from)
                .collect::<Vec<_>>()
                .into(),
        ),
        (
            "replaced",
            removed
                .into_iter()
                .map(Value::from)
                .collect::<Vec<_>>()
                .into(),
        ),
    ])))
}
pub(super) fn thread_contacts(rows: &[Value], latest: &Value, p: &Value) -> StageResult<Value> {
    if s(&latest["conversationId"]).is_empty() {
        return Ok(Value::Array(vec![]));
    }
    let wanted: BTreeSet<_> = array(&p["to"])
        .iter()
        .chain(array(&p["cc"]))
        .map(|a| folded(s(a)))
        .collect();
    let mut found: Vec<Value> = vec![];
    for m in rows {
        if m["conversationId"] != latest["conversationId"]
            || m["isDraft"] == true
            || (s(&m["id"]).is_empty() && s(&m["internetMessageId"]).is_empty())
        {
            continue;
        }
        for field in ["from", "toRecipients", "ccRecipients"] {
            let values = if field == "from" {
                vec![&m[field]]
            } else {
                array(&m[field]).iter().collect()
            };
            for value in values {
                let address = folded(s(&value["emailAddress"]["address"]));
                if !wanted.contains(&address) {
                    continue;
                }
                let name = s(&value["emailAddress"]["name"]).trim();
                let name = if name.is_empty() { &address } else { name };
                let entry = object([
                    ("email", address.clone().into()),
                    ("name", name.into()),
                    (
                        "evidence",
                        object([
                            ("message_id", m["id"].clone()),
                            ("internet_message_id", m["internetMessageId"].clone()),
                            ("thread_id", latest["conversationId"].clone()),
                            ("field", field.into()),
                        ]),
                    ),
                ]);
                if let Some(old) = found.iter_mut().find(|v| v["email"] == address) {
                    if old["name"] == address {
                        *old = entry;
                    }
                } else {
                    found.push(entry);
                }
            }
        }
    }
    let mentioned = if s(&latest["id"]).is_empty() && s(&latest["internetMessageId"]).is_empty() {
        BTreeSet::new()
    } else {
        body_addresses(latest)
    };
    for a in wanted.intersection(&mentioned) {
        if found.iter().any(|v| v["email"] == *a) {
            continue;
        }
        let re = regex::Regex::new(&format!(
            r"([A-Z][\w'-]*(?: [A-Z][\w'-]*){{1,5}})\s*[<(]\s*{}\s*[>)]",
            regex::escape(a)
        ))
        .map_err(|_| error("GateError", "Invalid contact pattern"))?;
        let name = re
            .captures(s(&latest["body"]["content"]))
            .map(|c| c[1].to_owned())
            .unwrap_or_else(|| a.clone());
        found.push(object([
            ("email", a.clone().into()),
            ("name", name.into()),
            (
                "evidence",
                object([
                    ("message_id", latest["id"].clone()),
                    ("internet_message_id", latest["internetMessageId"].clone()),
                    ("thread_id", latest["conversationId"].clone()),
                    ("field", "body".into()),
                ]),
            ),
        ]));
    }
    Ok(found.into())
}
