//! Pure rendering and comparison of reviewed letters and sanitized source quotes.
use crate::*;
pub use outreach_core::delivery::mathesis::reviewed_html;
use regex::Regex;
use std::collections::BTreeSet;

pub const DEFAULT_HTML_STYLE: &str = "font-family:Aptos,Aptos_EmbeddedFont,Aptos_MSFontService,Calibri,Helvetica,sans-serif; font-size:12pt; color:rgb(0,0,0)";
pub const QUOTE_SEPARATOR: &str = "________________________________";
pub const DEFAULT_DISPLAY_TIMEZONE: &str = "Asia/Singapore";
pub const DEFAULT_MAX_QUOTED_HTML_BYTES: u64 = 256 * 1024;
pub const HTML_FORMAT_HEADER: &str = "x-outreach-body-format";
pub const HTML_LETTER: &str = "html-letter-v1";
pub const HTML_QUOTED: &str = "html-quoted-v1";

pub fn validate_quote_limit(value: &Value) -> StageResult<u64> {
    value
        .as_u64()
        .filter(|n| *n <= DEFAULT_MAX_QUOTED_HTML_BYTES)
        .ok_or_else(|| error("GateError", "Invalid mail.max_quoted_html_bytes"))
}

/// Same strict mail block and defaults as the live Python configured adapter.
pub fn mail_settings(config: &Value) -> StageResult<Value> {
    let empty = object([]);
    let mail = config.get("mail").unwrap_or(&empty);
    check(
        mail.as_object().is_some_and(|m| {
            m.keys().all(|k| {
                ["html_style", "display_timezone", "max_quoted_html_bytes"].contains(&k.as_str())
            })
        }),
        "Invalid mail configuration",
    )?;
    let style = mail
        .get("html_style")
        .cloned()
        .unwrap_or(DEFAULT_HTML_STYLE.into());
    check(style.is_string(), "Invalid mail.html_style")?;
    validate_style(s(&style))?;
    let zone = mail
        .get("display_timezone")
        .cloned()
        .unwrap_or(DEFAULT_DISPLAY_TIMEZONE.into());
    check(zone.is_string(), "Invalid mail.display_timezone")?;
    display_offset(s(&zone))?;
    let limit = mail
        .get("max_quoted_html_bytes")
        .cloned()
        .unwrap_or(DEFAULT_MAX_QUOTED_HTML_BYTES.into());
    validate_quote_limit(&limit)?;
    Ok(object([
        ("html_style", style),
        ("display_timezone", zone),
        ("max_quoted_html_bytes", limit),
    ]))
}

pub fn can_quote(source: &Value, recipients: &[Value]) -> bool {
    let participants: BTreeSet<_> = std::iter::once(&source["from"])
        .chain(array(&source["toRecipients"]))
        .chain(array(&source["ccRecipients"]))
        .map(address)
        .collect();
    recipients
        .iter()
        .all(|a| participants.contains(&outreach_core::casefold(s(a))))
}

pub fn is_html_letter(message: &Value) -> bool {
    lower(s(&message["body"]["contentType"])) == "html"
        || header(message, HTML_FORMAT_HEADER)
            .iter()
            .any(|v| [HTML_LETTER, HTML_QUOTED].contains(&v.as_str()))
}

/// HTML equality alone folds NBSP, horizontal runs, line ends and blank runs.
/// Never use this for packet hashes or legacy plain-text letters.
pub fn normalize_html_text(text: &str) -> String {
    let text = text.replace("\r\n", "\n").replace('\u{a0}', " ");
    let horizontal = Regex::new(r"[ \t]+").expect("constant regex");
    let text = text
        .split('\n')
        .map(|line| {
            horizontal
                .replace_all(line, " ")
                .trim_matches(' ')
                .to_owned()
        })
        .collect::<Vec<_>>()
        .join("\n");
    Regex::new(r"\n{2,}")
        .expect("constant regex")
        .replace_all(&text, "\n")
        .trim_matches('\n')
        .into()
}

pub fn letter_matches(
    actual: &str,
    expected: &str,
    html_letter: bool,
    quote_suffixes: &[String],
) -> bool {
    let normalize = |text: &str| {
        if html_letter {
            normalize_html_text(text)
        } else {
            text.replace("\r\n", "\n").trim_end_matches('\n').into()
        }
    };
    let actual = normalize(actual);
    let expected = normalize(expected);
    actual == expected
        || quote_suffixes.iter().any(|suffix| {
            let suffix = normalize(suffix);
            !suffix.is_empty()
                && actual.ends_with(&format!("\n{suffix}"))
                && normalize(&actual[..actual.len() - suffix.len()]) == expected
        })
}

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
    let mut lines: Vec<String> = text
        .split('\n')
        .map(|line| {
            let mut out = String::new();
            let mut column = 0;
            for c in line.chars() {
                if c == '\t' {
                    let count = 8 - column % 8;
                    out.push_str(&" ".repeat(count));
                    column += count;
                } else {
                    out.push(c);
                    column = if c == '\r' { 0 } else { column + 1 };
                }
            }
            out.trim_end_matches(' ').into()
        })
        .collect();
    while lines.last().is_some_and(|line| line.is_empty()) {
        lines.pop();
    }
    let div = format!("<div style=\"{style}\">");
    let spaces = Regex::new(r"^ +| {2,}").expect("constant regex");
    let mut result = String::new();
    let mut paragraph = vec![];
    for line in lines {
        if line.is_empty() {
            if !paragraph.is_empty() {
                result.push_str(&format!("{div}{}</div>", paragraph.join("<br>")));
                paragraph.clear();
            }
            result.push_str(&format!("{div}<br></div>"));
        } else {
            paragraph.push(
                spaces
                    .replace_all(&escape(&line), |c: &regex::Captures<'_>| {
                        "&nbsp;".repeat(c[0].len())
                    })
                    .into_owned(),
            );
        }
    }
    if !paragraph.is_empty() {
        result.push_str(&format!("{div}{}</div>", paragraph.join("<br>")));
    }
    if result.is_empty() {
        result = format!("{div}<br></div>");
    }
    Ok(result)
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
fn url(value: &str) -> String {
    crate::html_text::unescape(value.trim_matches(['\"', '\'']))
        .chars()
        .filter(|c| *c > '\u{20}')
        .flat_map(char::to_lowercase)
        .collect()
}
pub use crate::html_text::html_text;
/// Strip active/global markup and unsafe attributes, retaining safe raw tokens.
pub fn html_fragment(content: &str) -> String {
    let tags = Regex::new(
        r#"(?is)<!--.*?-->|<![^>]*>|<\s*(/?)\s*([a-z][a-z0-9]*)\b(?:[^>"']|"[^"]*"|'[^']*')*>"#,
    )
    .expect("constant regex");
    let attrs = Regex::new(r#"[\s/]+([^\s=/>]+)(?:\s*=\s*("[^"]*"|'[^']*'|[^\s>]+))?"#)
        .expect("constant regex");
    let mut out = String::new();
    let mut previous = 0;
    let mut head = false;
    let mut hidden: Option<String> = None;
    for c in tags.captures_iter(content) {
        let m = c.get(0).expect("whole tag");
        let tag = c
            .get(2)
            .map_or(String::new(), |v| v.as_str().to_ascii_lowercase());
        let closing = c.get(1).is_some_and(|v| v.as_str() == "/");
        if let Some(active) = &hidden {
            if closing && active == &tag {
                hidden = None;
            }
            previous = m.end();
            continue;
        }
        if head
            && (tag.is_empty()
                || closing
                || [
                    "html", "head", "title", "base", "basefont", "bgsound", "link", "meta",
                    "noscript", "noframes", "style", "script", "template",
                ]
                .contains(&tag.as_str()))
        {
            if closing && tag == "head" {
                head = false;
            } else if !closing && ["script", "style", "title"].contains(&tag.as_str()) {
                hidden = Some(tag);
            }
            previous = m.end();
            continue;
        }
        if head {
            previous = m.start();
        }
        head = false;
        out.push_str(&content[previous..m.start()]);
        previous = m.end();
        if tag == "head" && !closing {
            head = true;
        } else if ["script", "style"].contains(&tag.as_str()) {
            if !closing {
                hidden = Some(tag);
            }
        } else if !["html", "head", "body", "link", "meta", "base"].contains(&tag.as_str()) {
            if !tag.is_empty() && !closing {
                if tag == "img"
                    && attrs.captures_iter(m.as_str()).any(|a| {
                        a[1].eq_ignore_ascii_case("src")
                            && a.get(2)
                                .is_some_and(|v| url(v.as_str()).starts_with("cid:"))
                    })
                {
                    continue;
                }
                out.push_str(&attrs.replace_all(m.as_str(), |a: &regex::Captures<'_>| {
                    if a[1].to_ascii_lowercase().starts_with("on")
                        || a.get(2)
                            .is_some_and(|v| url(v.as_str()).starts_with("javascript:"))
                    {
                        String::new()
                    } else {
                        a[0].to_owned()
                    }
                }));
            } else {
                out.push_str(m.as_str());
            }
        }
    }
    if !head && hidden.is_none() {
        out.push_str(&content[previous..]);
    }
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
    reply_bodies_bounded(
        body,
        source,
        source_text,
        style,
        display_timezone,
        DEFAULT_MAX_QUOTED_HTML_BYTES,
    )
}
pub fn quote_fields(
    source: &Value,
    display_timezone: &str,
) -> StageResult<Vec<(&'static str, String)>> {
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
    Ok(fields)
}
pub fn quote_suffixes(
    source: &Value,
    source_text: &str,
    style: &str,
    display_timezone: &str,
    limit: u64,
) -> StageResult<Vec<String>> {
    let (plain, html) =
        reply_bodies_bounded("", source, source_text, style, display_timezone, limit)?;
    Ok(vec![plain, html_text(&html)])
}
pub fn reply_bodies_bounded(
    body: &str,
    source: &Value,
    source_text: &str,
    style: &str,
    display_timezone: &str,
    limit: u64,
) -> StageResult<(String, String)> {
    validate_quote_limit(&limit.into())?;
    check(
        lower(s(&source["body"]["contentType"])) == "html",
        "Graph did not return HTML reply source",
    )?;
    let fields = quote_fields(source, display_timezone)?;
    let plain = format!(
        "{}\n\n{QUOTE_SEPARATOR}\n{}\n{source_text}",
        body,
        fields
            .iter()
            .map(|(k, v)| format!("{k}: {v}\n"))
            .collect::<String>()
    );
    let content = s(&source["body"]["content"]);
    let mut fragment = if content.len() as u64 <= limit {
        html_fragment(content)
    } else {
        render_body(source_text, style)?
    };
    if fragment.len() as u64 > limit {
        fragment = render_body(source_text, style)?;
    }
    let html = format!(
        "{}<div id=\"appendonsend\"></div><hr tabindex=\"-1\" style=\"display:inline-block; width:98%\"><div id=\"divRplyFwdMsg\" dir=\"ltr\"><font face=\"Calibri, sans-serif\" color=\"#000000\" style=\"font-size:11pt\">{}</font> <div>&nbsp;</div></div><div>{}</div>",
        render_body(body, style)?,
        fields
            .iter()
            .map(|(k, v)| format!("<b>{k}:</b> {}", escape(v)))
            .collect::<Vec<_>>()
            .join("<br>"),
        fragment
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
    draft_bodies_bounded(
        body,
        source,
        source_text,
        quote_source,
        style,
        display_timezone,
        DEFAULT_MAX_QUOTED_HTML_BYTES,
    )
}
#[allow(clippy::too_many_arguments)]
pub fn draft_bodies_bounded(
    body: &str,
    source: &Value,
    source_text: &str,
    quote_source: bool,
    style: &str,
    display_timezone: &str,
    limit: u64,
) -> StageResult<(String, String)> {
    display_offset(display_timezone)?;
    validate_quote_limit(&limit.into())?;
    if quote_source {
        reply_bodies_bounded(body, source, source_text, style, display_timezone, limit)
    } else {
        Ok((body.into(), render_body(body, style)?))
    }
}
