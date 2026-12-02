//! Pure rendering of the reviewed packet and the source's unmodified HTML fragment.
use crate::*;
pub use outreach_core::delivery::mathesis::reviewed_html;
use regex::Regex;

pub const DEFAULT_HTML_STYLE: &str = "font-family:Aptos,Aptos_EmbeddedFont,Aptos_MSFontService,Calibri,Helvetica,sans-serif; font-size:12pt; color:rgb(0,0,0)";
pub const QUOTE_SEPARATOR: &str = "________________________________";
pub const DEFAULT_DISPLAY_TIMEZONE: &str = "Asia/Singapore";

/// Explicit modern fixed offsets shared with Python; no host zone or DST data.
pub fn display_offset(zone: &str) -> StageResult<i64> {
    let offset = match zone {
        "Asia/Singapore" => Some(480),
        "Etc/UTC" | "Etc/GMT" => Some(0),
        _ => zone.strip_prefix("Etc/GMT").and_then(|suffix| {
            let (sign, digits) = suffix.split_at_checked(1)?;
            let hour = digits.parse::<i64>().ok()?;
            if digits != hour.to_string() || hour < 1 {
                return None;
            }
            match sign {
                "+" if hour <= 12 => Some(-hour * 60),
                "-" if hour <= 14 => Some(hour * 60),
                _ => None,
            }
        }),
    };
    offset.ok_or_else(|| error("GateError", "Invalid mail.display_timezone"))
}

/// English Outlook date, independent of the process locale and time zone.
pub fn format_sent(value: &str, display_timezone: &str) -> StageResult<String> {
    let offset = display_offset(display_timezone)?;
    if value.is_empty() {
        return Ok(String::new());
    }
    let timestamp = Regex::new(r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2})\z").expect("constant regex");
    let invalid = || error("GateError", "Invalid reply source timestamp");
    check(timestamp.is_match(value), "Invalid reply source timestamp")?;
    if !value.ends_with('Z') {
        let n = value.len();
        check(
            value[n - 5..n - 3].parse::<u32>().unwrap_or(99) <= 23
                && value[n - 2..].parse::<u32>().unwrap_or(99) <= 59,
            "Invalid reply source timestamp",
        )?;
    }
    let micros = outreach_core::gates::instant_micros(&value.into()).ok_or_else(invalid)?
        + offset * 60_000_000;
    check(
        (-62_135_596_800_000_000..253_402_300_800_000_000).contains(&micros),
        "Invalid reply source timestamp",
    )?;
    let local = outreach_core::mailbox::utc_stamp_micros(micros);
    let number = |start, end| local[start..end].parse::<usize>().expect("ISO date");
    let weekdays = [
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
        "Monday",
        "Tuesday",
        "Wednesday",
    ];
    let months = [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    let hour = number(11, 13);
    Ok(format!(
        "{}, {} {}, {} {}:{} {}",
        weekdays[micros.div_euclid(86_400_000_000).rem_euclid(7) as usize],
        months[number(5, 7) - 1],
        number(8, 10),
        &local[..4],
        if hour.is_multiple_of(12) {
            12
        } else {
            hour % 12
        },
        &local[14..16],
        if hour < 12 { "AM" } else { "PM" },
    ))
}

pub fn validate_style(style: &str) -> StageResult<&str> {
    let pattern = Regex::new(r"\Afont-family:[A-Za-z][A-Za-z0-9_ -]*(?:,[A-Za-z][A-Za-z0-9_ -]*)*; font-size:([0-9]{1,2})pt; color:rgb\(([0-9]{1,3}),([0-9]{1,3}),([0-9]{1,3})\)\z").expect("constant regex");
    let valid = style.len() <= 512
        && pattern.captures(style).is_some_and(|c| {
            let n = |i: usize| c[i].parse::<u16>().unwrap_or(u16::MAX);
            (6..=36).contains(&n(1)) && (2..=4).all(|i| n(i) <= 255)
        });
    check(valid, "Invalid mail.html_style")?;
    Ok(style)
}
fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}
pub fn render_body(text: &str, style: &str) -> StageResult<String> {
    validate_style(style)?;
    let text = text.replace("\r\n", "\n");
    let trailing = Regex::new(r"\n[ \t\n]*\z").expect("constant regex");
    let text = trailing.replace(&text, "");
    let paragraphs = Regex::new(r"\n[ \t]*\n(?:[ \t]*\n)*").expect("constant regex");
    let div = format!("<div style=\"{style}\">");
    Ok(paragraphs
        .split(&text)
        .map(|p| format!("{div}{}</div>", escape(p).replace('\n', "<br>")))
        .collect::<Vec<_>>()
        .join(&format!("{div}<br></div>")))
}
pub fn reviewed_text(text: &str) -> String {
    let text = text.replace("\r\n", "\n");
    // No lookahead in Rust regex: match the same header prefix and cut at its start.
    let quoted = Regex::new(r"(?m)^[ \t]*(?:_{20,}|-----Original Message-----)[ \t]*\n[ \t\n]*From:|^[ \t]*From:[^\n]*\n[ \t]*(?:Sent|Date):[^\n]*\n[ \t]*To:").expect("constant regex");
    let end = quoted.find(&text).map_or(text.len(), |m| m.start());
    text[..end].trim_end_matches('\n').into()
}
/// CPython str.split whitespace, including its four extra ASCII separators.
pub fn normalized_reviewed_text(text: &str) -> String {
    reviewed_text(text)
        .split(|c: char| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c))
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}
/// Remove only actual document wrapper tokens and the head, preserving raw bytes.
/// Comments and script/style raw text are skipped when locating wrapper tokens.
pub fn html_fragment(content: &str) -> String {
    let tags = Regex::new(r#"(?is)<!--.*?-->|<![^>]*>|<\s*(/?)\s*([a-z][a-z0-9]*)(?:\s+(?:[^>"']|"[^"]*"|'[^']*')*)?\s*/?>"#).expect("constant regex");
    let mut removed = vec![];
    let mut head = None;
    let mut raw: Option<String> = None;
    for c in tags.captures_iter(content) {
        let m = c.get(0).expect("whole tag");
        let Some(tag) = c.get(2) else { continue };
        let tag = tag.as_str().to_ascii_lowercase();
        let closing = &c[1] == "/";
        if let Some(active) = &raw {
            if closing && active == &tag {
                raw = None;
            }
            continue;
        }
        if !closing && ["script", "style"].contains(&tag.as_str()) {
            raw = Some(tag.clone());
        }
        if tag == "head" {
            if closing {
                removed.push((head.unwrap_or(m.start()), m.end()));
                head = None;
            } else if head.is_none() {
                head = Some(m.start());
            }
        } else if ["html", "body"].contains(&tag.as_str()) && head.is_none() {
            removed.push((m.start(), m.end()));
        }
    }
    if let Some(start) = head {
        removed.push((start, content.len()));
    }
    let mut out = String::new();
    let mut previous = 0;
    for (start, end) in removed {
        out.push_str(&content[previous..start]);
        previous = end;
    }
    out.push_str(&content[previous..]);
    out
}
fn recipient(value: &Value) -> String {
    let fields = &value["emailAddress"];
    let address = s(&fields["address"]);
    let name = s(&fields["name"]);
    if !name.is_empty() && name != address {
        format!("{name} <{address}>")
    } else {
        address.into()
    }
}
pub fn reply_bodies(
    body: &str,
    source: &Value,
    source_text: &str,
    style: &str,
    display_timezone: &str,
) -> StageResult<(String, String)> {
    check(
        outreach_core::lower(s(&source["body"]["contentType"])) == "html",
        "Graph did not return HTML reply source",
    )?;
    let sent = if s(&source["sentDateTime"]).is_empty() {
        s(&source["receivedDateTime"])
    } else {
        s(&source["sentDateTime"])
    };
    let recipients = |key| {
        array(&source[key])
            .iter()
            .map(recipient)
            .collect::<Vec<_>>()
            .join("; ")
    };
    let mut fields = vec![
        ("From", recipient(&source["from"])),
        ("Sent", format_sent(sent, display_timezone)?),
        ("To", recipients("toRecipients")),
    ];
    if !array(&source["ccRecipients"]).is_empty() {
        fields.push(("Cc", recipients("ccRecipients")));
    }
    fields.push(("Subject", s(&source["subject"]).into()));
    let plain = format!(
        "{}\n\n{QUOTE_SEPARATOR}\n{}\n{source_text}",
        body,
        fields
            .iter()
            .map(|(k, v)| format!("{k}: {v}\n"))
            .collect::<String>()
    );
    let html = format!(
        "{}<div id=\"appendonsend\"></div><hr tabindex=\"-1\" style=\"display:inline-block; width:98%\"><div id=\"divRplyFwdMsg\" dir=\"ltr\"><font face=\"Calibri, sans-serif\" color=\"#000000\" style=\"font-size:11pt\">{}</font> <div>&nbsp;</div></div><div>{}</div>",
        render_body(body, style)?,
        fields
            .iter()
            .map(|(k, v)| format!("<b>{k}:</b> {}", escape(v)))
            .collect::<Vec<_>>()
            .join("<br>"),
        html_fragment(s(&source["body"]["content"]))
    );
    Ok((plain, html))
}

/// Owner composers contain only the letter; engine sends include the source.
pub fn draft_bodies(
    body: &str,
    source: &Value,
    source_text: &str,
    quote_source: bool,
    style: &str,
    display_timezone: &str,
) -> StageResult<(String, String)> {
    display_offset(display_timezone)?;
    if quote_source {
        reply_bodies(body, source, source_text, style, display_timezone)
    } else {
        Ok((body.into(), render_body(body, style)?))
    }
}
