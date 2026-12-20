//! Mailbox policy shared with a future Graph adapter. Only the author's own
//! text counts, and correspondence in another conversation counts as well.
use super::*;
pub const DEFAULT_BASE_URL: &str = "https://mathesis-omega-research.apps.chrono-ai.fun/";
const INVITATION_PREFIX: &str = "you may submit a short note or a conjecture";

/// Configured deployment, with the standing public URL for legacy callers.
pub fn base_url(config: &Value) -> &str {
    config["mathesis"]["base_url"]
        .as_str()
        .filter(|url| !url.is_empty())
        .unwrap_or(DEFAULT_BASE_URL)
}

/// Only the standing invitation or a link to the site root counts. Published
/// note URLs may appear in later letters (owner decision 2026-12-12).
/// This boundary has no compose policy; use the standing sentence prefix.
pub fn contains_invitation(text: &str, base_url: &str) -> bool {
    let text = casefold(own_text(text));
    if text.contains(INVITATION_PREFIX) {
        return true;
    }
    let root = casefold(if base_url.is_empty() {
        DEFAULT_BASE_URL
    } else {
        base_url
    });
    let root = root.trim_end_matches('/');
    let urls = crate::regex(r#"https?://[^\s\x1c-\x1f<>"']+"#).expect("constant regex");
    urls.find_iter(&text).any(|m| {
        let url = m
            .as_str()
            .trim_end_matches(['.', ',', ';', ':', '!', '?', ')', ']', '}']);
        let path = url.split(['?', '#']).next().unwrap_or("");
        path == root || path.strip_suffix('/') == Some(root)
    })
}

pub(crate) fn own_text(text: &str) -> &str {
    let quoted=crate::regex(r"(?m)^(?:From: |-----Original Message|_{20,}|On .{1,240} wrote:|Le .{1,240} a écrit|În .{1,240} a scris:|Am .{1,240} schrieb|El .{1,240} escribió)").expect("constant regex");
    quoted.find(text).map_or(text, |m| &text[..m.start()])
}
/// HTML duplicate guards must ignore the quoted source in Outlook replies.
pub fn reviewed_html(content: &str) -> &str {
    let quote = crate::regex(r#"(?i)<div\b[^>]*\bid\s*=\s*["'](?:appendonsend|divRplyFwdMsg)["']"#)
        .expect("constant regex");
    quote
        .find(content)
        .map_or(content, |m| &content[..m.start()])
}
pub fn introduced(messages: &Value, account: &str, base_url: &str) -> Value {
    let mut found = vec![];
    for message in array(messages) {
        if truth(&message["isDraft"]) || address(&message["from"]) != account {
            continue;
        }
        let mut content = s(&message["body"]["content"]).to_owned();
        if casefold(s(&message["body"]["contentType"])) == "html" {
            content = reviewed_html(&content).into();
            content = crate::regex("<[^>]+>")
                .expect("constant regex")
                .replace_all(&content, " ")
                .into_owned();
        }
        if contains_invitation(&content, base_url) {
            found.push(object([
                (
                    "sent_at",
                    message["sentDateTime"]
                        .as_str()
                        .map(string)
                        .unwrap_or_else(|| string("")),
                ),
                (
                    "message_id",
                    message["internetMessageId"]
                        .as_str()
                        .map(string)
                        .unwrap_or_else(|| string("")),
                ),
            ]));
        }
    }
    found.sort_by(|a, b| s(&a["sent_at"]).cmp(s(&b["sent_at"])));
    found.into_iter().next().unwrap_or(Value::Null)
}
pub fn require_once(
    box_: &mut impl Mailbox,
    p: &Value,
    rows: &Value,
    account: &str,
    team: &Value,
    base_url: &str,
    converted: bool,
) -> StageResult<()> {
    if !contains_invitation(s(&p["body"]), base_url) {
        return Ok(());
    }
    let team: BTreeSet<_> = array(team).iter().map(|a| casefold(s(a))).collect();
    let mut prior = introduced(rows, account, base_url);
    let recipients: BTreeSet<_> = array(&p["to"])
        .iter()
        .chain(array(&p["cc"]).iter().filter(|_| converted))
        .map(|a| casefold(s(a)))
        .filter(|a| !team.contains(a) && a != account)
        .collect();
    for recipient in recipients {
        if truth(&prior) {
            break;
        }
        let history = box_.observe(MailboxRead::RecipientHistory(recipient))?;
        for row in array(&history) {
            if row["folder"] != "sentitems"
                || truth(&row["isDraft"])
                || row["conversationId"] == p["thread_id"]
                || !truth(&row["id"])
            {
                continue;
            }
            prior = introduced(
                &Value::Array(vec![
                    box_.observe(MailboxRead::Message(s(&row["id"]).into()))?,
                ]),
                account,
                base_url,
            );
            if truth(&prior) {
                break;
            }
        }
    }
    check(
        !truth(&prior),
        &format!(
            "Mathesis was already introduced to this correspondent in {} at {}; revise the letter without the Mathesis paragraph",
            s(&prior["message_id"]),
            s(&prior["sent_at"])
        ),
    )
}

/// Unsent introduction text is a retryable blocker, distinct from Sent evidence.
pub fn require_unsent_once(drafts: &[Value], account: &str, base_url: &str) -> StageResult<()> {
    let messages: Vec<_> = drafts
        .iter()
        .cloned()
        .map(|mut draft| {
            draft["isDraft"] = false.into();
            draft["sentDateTime"] = draft["createdDateTime"].clone();
            draft["internetMessageId"] = draft["id"].clone();
            draft
        })
        .collect();
    let pending = introduced(&messages.into(), account, base_url);
    check(
        !truth(&pending),
        &format!(
            "Another saved owner draft contains the Mathesis paragraph in {}; retry after that paragraph is removed or the draft is resolved",
            s(&pending["message_id"])
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    const ROOT: &str = "https://mathesis.example.org/";
    const ACCOUNT: &str = "owner@example.org";
    const INVITATION: &str = "We recently launched Mathesis (https://mathesis.example.org/). You may submit a short note or a conjecture bothering you.";
    const CITATION: &str = "See https://mathesis.example.org/papers/invented-note?version=3.";

    fn sent(content: &str) -> Value {
        object([
            (
                "from",
                object([("emailAddress", object([("address", ACCOUNT.into())]))]),
            ),
            (
                "body",
                object([("contentType", "text".into()), ("content", content.into())]),
            ),
            ("sentDateTime", "2026-12-01T01:00:00Z".into()),
            ("internetMessageId", "<earlier@example.org>".into()),
        ])
    }

    #[test]
    fn shared_invitation_vectors() {
        let vectors =
            outreach_canon::parse(include_str!("../../../../parity/mathesis_invitation.json"))
                .expect("synthetic vectors");
        for case in array(&vectors) {
            assert_eq!(
                contains_invitation(s(&case["text"]), s(&case["base_url"])),
                case["expected"] == true,
                "{}",
                s(&case["name"])
            );
        }
    }

    #[test]
    fn citation_history_does_not_introduce_and_first_invitation_wins() {
        assert!(introduced(&vec![sent(CITATION)].into(), ACCOUNT, ROOT).is_null());
        let mut later = sent(INVITATION);
        later["sentDateTime"] = "2026-12-02T01:00:00Z".into();
        later["internetMessageId"] = "<later@example.org>".into();
        assert_eq!(
            introduced(
                &vec![later, sent(CITATION), sent(INVITATION)].into(),
                ACCOUNT,
                ROOT
            )["message_id"],
            "<earlier@example.org>"
        );
    }

    #[test]
    fn html_quotes_incoming_and_unsent_messages_do_not_introduce() {
        let mut html = sent(CITATION);
        html["body"]["contentType"] = "html".into();
        html["body"]["content"] =
            format!("<p>{CITATION}</p><div id=\"divRplyFwdMsg\">History</div><p>{INVITATION}</p>")
                .into();
        let mut incoming = sent(INVITATION);
        incoming["from"]["emailAddress"]["address"] = "author@example.org".into();
        let mut draft = sent(INVITATION);
        draft["isDraft"] = true.into();
        assert!(introduced(&vec![html.clone(), incoming, draft].into(), ACCOUNT, ROOT).is_null());
        html["body"]["content"] =
            format!("<p>{INVITATION}</p><div id=\"appendonsend\">History</div>").into();
        assert!(!introduced(&vec![html].into(), ACCOUNT, ROOT).is_null());
    }

    #[test]
    fn saved_citation_does_not_block_but_saved_invitation_keeps_existing_error() {
        assert!(require_unsent_once(&[sent(CITATION)], ACCOUNT, ROOT).is_ok());
        let mut draft = sent(INVITATION);
        draft["id"] = "saved-draft".into();
        let error = require_unsent_once(&[draft], ACCOUNT, ROOT).unwrap_err();
        assert_eq!(
            error.summary["reason"],
            "Another saved owner draft contains the Mathesis paragraph in saved-draft; retry after that paragraph is removed or the draft is resolved"
        );
    }
}
