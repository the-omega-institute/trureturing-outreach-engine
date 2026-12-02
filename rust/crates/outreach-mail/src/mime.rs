//! MIME replies mirror managed/mailbox.py:1009-1071: source Message-ID in
//! In-Reply-To/References, optional valid MS-OXOMSG index and alternative bodies.
use crate::*;
use base64::{Engine, engine::general_purpose::STANDARD};
pub(crate) fn child_index(value: &str, now: f64, random: u8) -> Option<String> {
    let compact: String = value.chars().filter(|c| !c.is_whitespace()).collect();
    let mut parent = STANDARD.decode(compact).ok()?;
    if parent.len() < 22 || !(parent.len() - 22).is_multiple_of(5) || parent[0] != 1 {
        return None;
    }
    let root = parent[1..6]
        .iter()
        .fold(0u64, |n, b| (n << 8) | u64::from(*b))
        << 24;
    let filetime = (now * 10_000_000.) as i128 + 116_444_736_000_000_000;
    let delta = filetime.saturating_sub(i128::from(root)).max(0) as u128;
    let shift = if delta < (1 << 49) { 18 } else { 23 };
    if delta >> shift >= 1 << 31 {
        return None;
    }
    let code = ((u32::from(shift == 23)) << 31) | (delta >> shift) as u32;
    let level = ((parent.len() - 22) / 5) & 15;
    parent.extend_from_slice(&code.to_be_bytes());
    parent.push((random & 0xf0) | level as u8);
    Some(STANDARD.encode(parent))
}
fn safe(text: &str) -> StageResult<()> {
    check(!text.contains(['\r', '\n', '\0']), "Invalid MIME header")
}
fn encoded_header(value: &str) -> String {
    if value.is_ascii() {
        return value.to_owned();
    }
    let mut parts = vec![];
    let mut chunk = String::new();
    for c in value.chars() {
        if chunk.len() + c.len_utf8() > 42 {
            parts.push(format!("=?utf-8?b?{}?=", STANDARD.encode(chunk.as_bytes())));
            chunk.clear();
        }
        chunk.push(c);
    }
    if !chunk.is_empty() {
        parts.push(format!("=?utf-8?b?{}?=", STANDARD.encode(chunk.as_bytes())));
    }
    parts.join("\r\n ")
}
fn address_header(name: &str, value: &str) -> StageResult<String> {
    let mut out = format!("{name}:");
    let mut width = out.len();
    let mut addresses = value.split(", ").peekable();
    while let Some(address) = addresses.next() {
        let comma = if addresses.peek().is_some() { "," } else { "" };
        let token = format!("{}{comma}", encoded_header(address));
        if width + 1 + token.len() > 78 {
            out.push_str("\r\n");
            width = 0;
        }
        out.push(' ');
        out.push_str(&token);
        width += 1 + token.len();
    }
    check(
        out.split("\r\n").all(|line| line.len() <= 998),
        "MIME recipient header exceeds the line length limit",
    )?;
    out.push_str("\r\n");
    Ok(out)
}
fn lines(raw: &[u8]) -> String {
    let encoded = STANDARD.encode(raw);
    encoded
        .as_bytes()
        .chunks(76)
        .map(|s| format!("{}\r\n", std::str::from_utf8(s).expect("base64 ASCII")))
        .collect()
}
#[allow(clippy::too_many_arguments)]
pub(crate) fn reply(
    packet: &Value,
    key: &str,
    source: &Value,
    bodies: &(String, String),
    small: &[(Value, Vec<u8>)],
    now: f64,
    random: u8,
    quote_source: bool,
) -> StageResult<Vec<u8>> {
    let mut out = String::new();
    for (name, value) in [
        ("From", s(&packet["sender"]).to_owned()),
        (
            "To",
            array(&packet["to"])
                .iter()
                .map(s)
                .collect::<Vec<_>>()
                .join(", "),
        ),
        (
            "Cc",
            array(&packet["cc"])
                .iter()
                .map(s)
                .collect::<Vec<_>>()
                .join(", "),
        ),
        ("Subject", s(&packet["subject"]).to_owned()),
        (
            "In-Reply-To",
            s(&packet["latest_inbound_message_id"]).to_owned(),
        ),
        (
            "References",
            s(&packet["latest_inbound_message_id"]).to_owned(),
        ),
        ("X-Outreach-Attempt", key.to_owned()),
    ] {
        safe(&value)?;
        if !value.is_empty() {
            if ["To", "Cc"].contains(&name) {
                out.push_str(&address_header(name, &value)?);
            } else {
                out.push_str(&format!("{name}: {}\r\n", encoded_header(&value)));
            }
        }
    }
    if let Some(index) = header(source, "thread-index")
        .last()
        .and_then(|s| child_index(s, now, random))
    {
        let topic = header(source, "thread-topic")
            .last()
            .filter(|topic| !topic.is_empty())
            .cloned()
            .or_else(|| {
                (!s(&source["subject"]).is_empty()).then(|| s(&source["subject"]).to_owned())
            })
            .unwrap_or_else(|| s(&packet["subject"]).to_owned());
        safe(&topic)?;
        out.push_str(&format!(
            "Thread-Index: {index}\r\nThread-Topic: {}\r\n",
            encoded_header(&topic)
        ));
    }
    out.push_str(&format!(
        "{}: {}\r\n",
        crate::presentation::HTML_FORMAT_HEADER,
        if quote_source {
            crate::presentation::HTML_QUOTED
        } else {
            crate::presentation::HTML_LETTER
        }
    ));
    out.push_str("MIME-Version: 1.0\r\n");
    let alternative = format!(
        "outreach-alt-{}",
        outreach_canon::sha256(format!("{key}:{random}").as_bytes())
    );
    let mut text =
        format!("Content-Type: multipart/alternative; boundary=\"{alternative}\"\r\n\r\n");
    for (subtype, body) in [("plain", &bodies.0), ("html", &bodies.1)] {
        let mut content = body.replace("\r\n", "\n");
        if !content.ends_with('\n') {
            content.push('\n');
        }
        text.push_str(&format!("--{alternative}\r\nContent-Type: text/{subtype}; charset=\"utf-8\"\r\nContent-Transfer-Encoding: base64\r\n\r\n{}", lines(content.replace('\n', "\r\n").as_bytes())));
    }
    text.push_str(&format!("--{alternative}--\r\n"));
    if small.is_empty() {
        out.push_str(&text);
    } else {
        let boundary = format!(
            "outreach-{}",
            outreach_canon::sha256(format!("{key}:{random}").as_bytes())
        );
        out.push_str(&format!(
            "Content-Type: multipart/mixed; boundary=\"{boundary}\"\r\n\r\n--{boundary}\r\n{text}"
        ));
        for (a, raw) in small {
            let media = s(&a["media_type"]);
            safe(media)?;
            check(
                media.contains('/') && !media.contains([';', '"']),
                "Invalid attachment media type",
            )?;
            safe(s(&a["name"]))?;
            out.push_str(&format!("--{boundary}\r\nContent-Type: {media}\r\nContent-Transfer-Encoding: base64\r\nContent-Disposition: attachment; filename*=utf-8''{}\r\n\r\n{}",quote(s(&a["name"])),lines(raw)));
        }
        out.push_str(&format!("--{boundary}--\r\n"));
    }
    Ok(out.into_bytes())
}
