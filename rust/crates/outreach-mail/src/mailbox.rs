use crate::{graph::BASE, *};
use outreach_core::{delivery, mailbox as intake, sent_events};
use std::collections::BTreeMap;
mod preflight;
mod reads;
mod writes;
const FIELDS: &str = "id,internetMessageId,conversationId,from,toRecipients,ccRecipients,subject,receivedDateTime,sentDateTime,isDraft,internetMessageHeaders";
const HISTORY: &str = "id,internetMessageId,conversationId,from,toRecipients,ccRecipients,subject,receivedDateTime,sentDateTime,createdDateTime,isDraft,bodyPreview,internetMessageHeaders";
const DRAFT_HISTORY: &str = "id,internetMessageId,conversationId,from,toRecipients,ccRecipients,subject,receivedDateTime,sentDateTime,createdDateTime,isDraft,bodyPreview,internetMessageHeaders,lastModifiedDateTime,bccRecipients,body,hasAttachments";
const FILE_ATTACHMENT: &str = "#microsoft.graph.fileAttachment";
const MAX_ATTACHMENT: usize = 30 * 1024 * 1024;
const THRESHOLD: usize = 3 * 1024 * 1024;

pub struct GraphMailbox<T, C, R> {
    graph: Graph<T, C, R>,
    settings: Value,
    identity: Option<Value>,
    attempt_started: f64,
    sent: Option<(Option<String>, Vec<Value>)>,
    send_readback: Option<Value>,
    send_readback_attempts: Value,
    history: BTreeMap<String, Result<Vec<Value>, Value>>,
    history_started: Option<f64>,
    history_observed: BTreeMap<String, f64>,
    preflight_started: f64,
    preflight_expires: Option<f64>,
    converted_reply_packet: Option<ConvertedReply>,
    owner_receipt_cache: BTreeMap<String, Value>,
    drafts: Option<Result<Vec<Value>, Value>>,
    folders: BTreeMap<String, String>,
    quote_sources: BTreeMap<(String, String), (Value, String)>,
}
#[derive(Clone)]
struct ConvertedReply {
    digest: String,
    outgoing: bool,
    bounce_context: Value,
}
impl<T: HttpTransport, C: Credentials, R: Runtime> GraphMailbox<T, C, R> {
    /// The caller supplies the already reconciled settings from the operations
    /// boundary; no config, data checkout or credentials are discovered here.
    pub fn new(mut graph: Graph<T, C, R>, settings: Value) -> StageResult<Self> {
        check(
            !s(&settings["account"]).is_empty(),
            "Configure and verify the mailbox owner",
        )?;
        if let Some(style) = settings.get("html_style") {
            check(style.is_string(), "Invalid mail.html_style")?;
            crate::presentation::validate_style(s(style))?;
        }
        if let Some(zone) = settings.get("display_timezone") {
            check(zone.is_string(), "Invalid mail.display_timezone")?;
            crate::presentation::display_offset(s(zone))?;
        }
        if let Some(limit) = settings.get("max_quoted_html_bytes") {
            crate::presentation::validate_quote_limit(limit)?;
        }
        let attempt_started = graph.runtime.now();
        Ok(Self {
            graph,
            settings,
            identity: None,
            attempt_started,
            sent: None,
            send_readback: None,
            send_readback_attempts: Value::Array(vec![]),
            history: BTreeMap::new(),
            history_started: None,
            history_observed: BTreeMap::new(),
            preflight_started: attempt_started,
            preflight_expires: None,
            converted_reply_packet: None,
            owner_receipt_cache: BTreeMap::new(),
            drafts: None,
            folders: BTreeMap::new(),
            quote_sources: BTreeMap::new(),
        })
    }
    pub fn into_graph(self) -> Graph<T, C, R> {
        self.graph
    }
    fn reply_source<'a>(
        rows: &'a [Value],
        account: &str,
        converted: bool,
    ) -> StageResult<(&'a Value, &'static str, Option<&'a Value>)> {
        let incoming = latest_message(
            rows.iter()
                .filter(|m| m["isDraft"] != true && address(&m["from"]) != account),
            "receivedDateTime",
        )?;
        let sent = latest_message(
            rows.iter()
                .filter(|m| m["isDraft"] != true && address(&m["from"]) == account),
            "sentDateTime",
        )?;
        let (source, date) = intake::reply_source(incoming, sent, converted)
            .ok_or_else(|| error("GateError", "Actual reply thread has no incoming message"))?;
        Ok((source, date, sent))
    }

    pub fn begin_history_tick(&mut self) {
        self.history.clear();
        self.history_observed.clear();
        self.history_started = None;
        self.drafts = None;
        self.send_readback = None;
        self.send_readback_attempts = Value::Array(vec![]);
    }
    fn remember_history_write(&mut self, folder: &str, message: &Value, remove: bool) {
        if let Some(Ok(rows)) = self.history.get_mut(folder) {
            rows.retain(|row| row["id"] != message["id"]);
            if !remove {
                rows.push(message.clone());
            }
        }
    }
    fn history_window(&mut self) -> f64 {
        let now = self.graph.runtime.now();
        if self
            .history_started
            .is_none_or(|started| now - started >= 60.)
        {
            self.history.clear();
            self.history_observed.clear();
            self.history_started = Some(now);
        }
        now
    }
    #[cfg(test)]
    fn complete_history_folder(&mut self, folder: &str) -> StageResult<Vec<Value>> {
        let now = self.history_window();
        if !self.history.contains_key(folder) {
            self.history_observed.insert(folder.into(), now);
            let rows = self.messages(folder, &[("$select", HISTORY.into())], false);
            self.history
                .insert(folder.into(), rows.map_err(|e| e.summary));
        }
        self.history[folder]
            .clone()
            .map_err(|summary| StageError { summary })
    }
    fn owner(&mut self) -> StageResult<String> {
        if self.identity.is_none() {
            self.identity = Some(self.graph.request(
                "/me?$select=id,mail,userPrincipalName",
                "GET",
                None,
            )?);
        }
        let account = lower(s(&self.settings["account"]));
        let identity = self.identity.as_ref().expect("loaded identity");
        check(
            ["mail", "userPrincipalName"]
                .iter()
                .any(|k| lower(s(&identity[*k])) == account),
            "Connected Graph mailbox is not the configured owner",
        )?;
        Ok(account)
    }
    fn messages(
        &mut self,
        folder: &str,
        extra: &[(&str, String)],
        unique: bool,
    ) -> StageResult<Vec<Value>> {
        check(
            ["inbox", "sentitems", "drafts"].contains(&folder),
            "Invalid mailbox folder",
        )?;
        let fields = if unique {
            format!("{FIELDS},uniqueBody")
        } else {
            FIELDS.to_owned()
        };
        let mut pairs = vec![("$select", fields), ("$top", "100".into())];
        for (k, v) in extra {
            if let Some(p) = pairs.iter_mut().find(|p| p.0 == *k) {
                p.1 = v.clone();
            } else {
                pairs.push((k, v.clone()));
            }
        }
        let admit = folder == "drafts" && extra.iter().any(|(k, _)| *k == "$expand");
        self.graph.pages_with_admission(
            &format!("/me/mailFolders/{folder}/messages?{}", query(&pairs)),
            admit,
        )
    }
    fn message(&mut self, id: &str) -> StageResult<Value> {
        self.message_body(id, false)
    }
    fn message_body(&mut self, id: &str, html: bool) -> StageResult<Value> {
        let mut fields = "id,internetMessageId,conversationId,from,toRecipients,ccRecipients,bccRecipients,subject,body,isDraft,internetMessageHeaders,sentDateTime,parentFolderId,createdDateTime,lastModifiedDateTime".to_owned();
        if html {
            fields.push_str(",receivedDateTime");
        }
        let path = format!(
            "/me/messages/{}?{}",
            quote(id),
            query(&[("$select", fields)])
        );
        if html {
            self.graph.request_html(&path)
        } else {
            self.graph.request(&path, "GET", None)
        }
    }
    fn folder(&mut self, name: &str) -> StageResult<Value> {
        if !self.folders.contains_key(name) {
            let value =
                self.graph
                    .request(&format!("/me/mailFolders/{name}?$select=id"), "GET", None)?;
            check(
                !s(&value["id"]).is_empty(),
                "Graph folder identity is missing",
            )?;
            self.folders.insert(name.into(), s(&value["id"]).into());
        }
        Ok(self.folders[name].clone().into())
    }
    fn conversation(&mut self, id: &str) -> StageResult<Vec<Value>> {
        self.graph.pages(&format!("/me/messages?{}",query(&[("$filter",format!("conversationId eq '{}'",id.replace('\'',"''"))),("$top","100".into()),("$select","id,internetMessageId,conversationId,from,toRecipients,ccRecipients,subject,body,receivedDateTime,sentDateTime,isDraft,hasAttachments,internetMessageHeaders,parentFolderId".into())])))
    }
    fn thread(&mut self, id: &str) -> StageResult<Vec<Value>> {
        let mut rows = self.conversation(id)?;
        if rows
            .iter()
            .any(|m| m["isDraft"] == true && !s(&m["parentFolderId"]).is_empty())
        {
            let folder = self.folder("drafts")?;
            rows.retain(|m| {
                m["isDraft"] != true
                    || s(&m["parentFolderId"]).is_empty()
                    || m["parentFolderId"] == folder
            });
        }
        Ok(rows)
    }
    fn research_thread(
        &mut self,
        id: &str,
        bounce_context: Option<&Value>,
    ) -> StageResult<Vec<Value>> {
        let mut rows = self.thread(id)?;
        let account = lower(s(&self.settings["account"]));
        let mut unsupported = vec![];
        for m in &mut rows {
            if m["hasAttachments"] == true
                && !bounce_context
                    .is_some_and(|ctx| intake::inbound_delivery_failure(m, &account, ctx))
            {
                let attachments = self.graph.pages(&format!(
                    "/me/messages/{}/attachments?{}",
                    quote(s(&m["id"])),
                    query(&[
                        ("$top", "100".into()),
                        ("$select", "id,name,size,contentType".into())
                    ])
                ))?;
                for a in &attachments {
                    if a["@odata.type"] != FILE_ATTACHMENT
                        || a["size"].as_u64().is_none_or(|n| n > MAX_ATTACHMENT as u64)
                    {
                        unsupported.push(object([
                            ("message_id", m["id"].clone()),
                            ("name", a["name"].clone()),
                            ("type", a["@odata.type"].clone()),
                            ("size", a["size"].clone()),
                        ]));
                    }
                }
                m["attachments"] = attachments.into();
            }
        }
        if !unsupported.is_empty() {
            return Err(StageError {
                summary: object([
                    ("type", "UnsupportedThreadAttachments".into()),
                    ("attachments", unsupported.into()),
                ]),
            });
        }
        Ok(rows)
    }
    fn sent_items(&mut self, since: Option<f64>) -> StageResult<Value> {
        let start = since
            .map(|at| stamp(at - 86400.).map(|v| format!("{}T00:00:00Z", &v[..10])))
            .transpose()?;
        let reuse = self.sent.as_ref().is_some_and(|(old, _)| {
            old.is_none() || matches!((&start,old),(Some(new),Some(old)) if old<=new)
        });
        if !reuse {
            let extra = start
                .as_ref()
                .map(|s| vec![("$filter", format!("sentDateTime ge {s}"))])
                .unwrap_or_default();
            let rows = self.messages("sentitems", &extra, true)?;
            self.sent = Some((start, rows));
        }
        Ok(self.sent.as_ref().expect("loaded sent").1.clone().into())
    }
    fn attachment(&mut self, message: &Value, a: &Value) -> StageResult<Value> {
        let result = self.graph.request(
            &format!(
                "/me/messages/{}/attachments/{}",
                quote(s(&message["id"])),
                quote(s(&a["id"]))
            ),
            "GET",
            None,
        )?;
        check(
            result["contentBytes"].is_string(),
            "Thread attachment content is unavailable",
        )?;
        Ok(result["contentBytes"].clone())
    }
    fn find(&mut self, folder: &str, key: &str) -> StageResult<Value> {
        let field = if folder == "sentitems" {
            "sentDateTime"
        } else {
            "createdDateTime"
        };
        let rows = self.messages(
            folder,
            &[(
                "$filter",
                format!("{field} ge {}", stamp(self.attempt_started - 300.)?),
            )],
            false,
        )?;
        let mut found = vec![];
        for row in rows {
            let m = self.message(s(&row["id"]))?;
            if header(&m, "x-outreach-attempt")
                .last()
                .is_some_and(|v| v == key)
            {
                found.push(m);
            }
        }
        check(
            found.len() <= 1,
            "Multiple mailbox copies share an attempt; reconcile manually",
        )?;
        Ok(found.pop().unwrap_or(Value::Null))
    }
}
impl<T: HttpTransport, C: Credentials, R: Runtime> sent_events::Mailbox for GraphMailbox<T, C, R> {
    fn settings(&self) -> &Value {
        &self.settings
    }
    fn verify_owner(&mut self) -> StageResult<String> {
        self.owner()
    }
    fn sent_events_page(
        &mut self,
        since: &str,
        until: &str,
        next: &Value,
    ) -> StageResult<sent_events::SentPage> {
        let valid = |link: &str| {
            [
                format!("{BASE}/me/mailFolders/sentitems/messages?"),
                format!("{BASE}/me/mailFolders('sentitems')/messages?"),
            ]
            .iter()
            .any(|p| link.starts_with(p))
        };
        let path = if !s(next).is_empty() {
            check(valid(s(next)), "Sent pagination changed origin or folder")?;
            s(next)[BASE.len()..].to_owned()
        } else {
            format!("/me/mailFolders/sentitems/messages?{}",query(&[("$select","id,internetMessageId,conversationId,from,toRecipients,ccRecipients,bccRecipients,subject,sentDateTime,createdDateTime,isDraft".into()),("$filter",format!("sentDateTime ge {since} and sentDateTime le {until}")),("$orderby","sentDateTime desc".into()),("$top","100".into())]))
        };
        let page = self.graph.request(&path, "GET", None)?;
        check(
            page["value"].is_array() && array(&page["value"]).len() <= 100,
            "Sent metadata page exceeds its bound",
        )?;
        let link = page["@odata.nextLink"].clone();
        check(
            link.is_null() || s(&link).is_empty() || valid(s(&link)),
            "Sent pagination changed origin or folder",
        )?;
        Ok(sent_events::SentPage {
            messages: array(&page["value"]).to_vec(),
            next_link: link,
        })
    }
}

#[cfg(test)]
mod tests;
