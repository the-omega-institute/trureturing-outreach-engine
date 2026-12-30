//! Pure rendering and comparison of reviewed letters and sanitized source quotes.
use crate::*;
pub use outreach_core::delivery::mathesis::reviewed_html;
use regex::Regex;
use std::{collections::BTreeSet, sync::LazyLock};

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
/// Blank runs become one blank line, preserving single-newline boundaries.
/// Exchange may add spaces at paragraph edges, so indentation is ignored too.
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
        .replace_all(&text, "\n\n")
        .trim_matches('\n')
        .into()
}

fn quoted_lines<'a>(lines: impl Iterator<Item = &'a str>) -> impl Iterator<Item = &'a str> {
    lines.filter(|line| !line.trim_matches('_').is_empty())
}

static RELATIVE_HREF: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A(?:[A-Za-z0-9]|\.\.?/)(?:[A-Za-z0-9._~/-]|%[0-9A-Fa-f]{2})*\z")
        .expect("constant regex")
});

fn requires_html(text: &str, visible: &str) -> bool {
    static SCHEME_TARGET: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<[A-Za-z][A-Za-z0-9+.-]*:[^<>]*>").expect("constant regex"));
    // Capture the href after a label, or a detached path or filename.
    static RELATIVE_TARGET: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"[^\s\x1c-\x1f<>]<([^<>]+)>|<([^<>/]+/[^<>]*|[^<>.]+\.[^<>]+)>")
            .expect("constant regex")
    });
    // Keep the plain source for visible prose such as vector<int> and for
    // relative hrefs the HTML renderer cannot attach. Always check schemes.
    SCHEME_TARGET.is_match(text)
        || RELATIVE_TARGET.captures_iter(text).any(|target| {
            let (token, [href]) = target.extract();
            RELATIVE_HREF.is_match(href) && !visible.contains(token)
        })
}

fn quote_matches(actual: &str, suffixes: &[String]) -> bool {
    // Both recomputed alternatives must agree on the entire header before
    // allowing projection differences. HTML flattens embedded newlines in
    // field values, so a stray "Subject:" in a name cannot end it early.
    let mut observed = actual.split('\n');
    let mut sources: Vec<_> = suffixes.iter().map(|s| s.split('\n')).collect();
    if observed.next() != Some(QUOTE_SEPARATOR)
        || !sources
            .iter_mut()
            .all(|s| s.next() == Some(QUOTE_SEPARATOR))
    {
        return false;
    }
    for line in observed.by_ref() {
        if !sources.iter_mut().all(|s| s.next() == Some(line)) {
            return false;
        }
        if line.starts_with("Subject:") {
            // The plain source can itself contain projected (or rewritten)
            // targets. Only the rendered HTML can vouch for their positions
            // and exact values. Never strip anything from the readback.
            let visible = suffixes.get(1).map_or("", String::as_str);
            let skip_plain = observed.clone().any(|line| requires_html(line, visible));
            return sources
                .into_iter()
                .skip(usize::from(skip_plain))
                .any(|source| quoted_lines(observed.clone()).eq(quoted_lines(source)));
        }
    }
    false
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
    if quote_suffixes.is_empty() {
        return actual == expected;
    }
    let Some(rest) = actual
        .strip_prefix(&expected)
        .and_then(|s| s.strip_prefix('\n'))
    else {
        return false;
    };
    let quote = rest.trim_start_matches('\n');
    if quote.is_empty() {
        return false;
    }
    let suffixes: Vec<_> = quote_suffixes.iter().map(|s| normalize(s)).collect();
    if !html_letter {
        return suffixes.iter().any(|s| s == quote);
    }
    // A single caller-supplied suffix has no separate HTML alternative.
    // Recomputed quotes always require agreement across the source headers.
    (suffixes.len() == 1 && quote == suffixes[0] && !requires_html(quote, ""))
        || quote_matches(quote, &suffixes)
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
fn strip_url_controls(mut url: String) -> String {
    url.retain(|c| c > '\u{20}');
    url
}
fn url(value: &str) -> String {
    strip_url_controls(crate::html_text::unescape(value.trim_matches(['\"', '\'']))).to_lowercase()
}
pub use crate::html_text::html_text;

const RAW_TEXT: &[&str] = &[
    "script",
    "style",
    "textarea",
    "title",
    "xmp",
    "iframe",
    "noembed",
    "noframes",
    "noscript",
    "plaintext",
];

fn html_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\r' | b'\n' | b'\x0c')
}

/// HTML5 comment start/end states, including abrupt and nested endings.
fn comment_end(content: &str, start: usize) -> usize {
    let bytes = content.as_bytes();
    let mut i = start + 4;
    if bytes[i..].starts_with(b">") {
        return i + 1;
    }
    if bytes[i..].starts_with(b"->") {
        return i + 2;
    }
    while i < bytes.len() {
        if bytes[i..].starts_with(b"-->") {
            return i + 3;
        }
        if bytes[i..].starts_with(b"--!>") {
            return i + 4;
        }
        i += 1;
    }
    i // An unterminated comment consumes the rest of the input.
}

struct FragmentAttribute<'a> {
    start: usize,
    end: usize,
    name: &'a str,
    value: &'a str,
}

struct FragmentTag<'a> {
    end: usize,
    name: String,
    closing: bool,
    self_closing: bool,
    attrs: Vec<FragmentAttribute<'a>>,
}

/// Match HTMLParser's start tags. A trailing slash can belong to an unquoted value.
pub(crate) fn opens_element(token: &str) -> bool {
    fragment_tag(token, 0)
        .is_some_and(|tag| !tag.closing && !tag.self_closing && tag.end == token.len())
}

/// Read decoded attributes with the same boundaries as the fragment filter.
pub(crate) fn element_attributes(token: &str) -> Option<Vec<(String, String)>> {
    let tag = fragment_tag(token, 0)?;
    if tag.closing || tag.end != token.len() {
        return None;
    }
    Some(
        tag.attrs
            .iter()
            .map(|attr| {
                let raw = attr.value;
                let value = if raw.starts_with(['"', '\'']) {
                    &raw[1..raw.len() - 1]
                } else {
                    raw
                };
                (
                    attr.name.to_ascii_lowercase(),
                    crate::html_text::unescape(value),
                )
            })
            .collect(),
    )
}

/// Read the actual, filtered attribute with the fragment tokenizer. Decode
/// entities once and preserve case throughout the URL, including its path.
pub(crate) fn anchor_href(token: &str) -> Option<String> {
    static HREF: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\A(?i-u:https?|mailto):[^\s\x1c-\x1f<>]+\z").expect("constant regex")
    });
    let tag = fragment_tag(token, 0)?;
    if tag.name != "a" || tag.closing || tag.self_closing || tag.end != token.len() {
        return None;
    }
    let mut hrefs = tag
        .attrs
        .iter()
        .filter(|a| a.name.eq_ignore_ascii_case("href"));
    let raw = hrefs.next()?.value;
    if hrefs.next().is_some() {
        return None;
    }
    let value = if raw.starts_with(['"', '\'']) {
        &raw[1..raw.len() - 1]
    } else {
        raw
    };
    let href = crate::html_text::unescape(value);
    // Project paths verbatim. Only the existing schemes tolerate embedded spaces.
    if RELATIVE_HREF.is_match(&href) {
        return Some(href);
    }
    let href = strip_url_controls(href);
    HREF.is_match(&href).then_some(href)
}

/// Follow HTML's attribute value boundaries and slash recovery (<p/onload=x>).
/// Reject malformed names/values; callers escape their '<' and keep scanning.
fn fragment_tag(content: &str, start: usize) -> Option<FragmentTag<'_>> {
    let bytes = content.as_bytes();
    let mut i = start + 1;
    let closing = bytes.get(i) == Some(&b'/');
    i += usize::from(closing);
    let name_start = i;
    if !bytes.get(i)?.is_ascii_alphabetic() {
        return None;
    }
    while i < bytes.len() && !html_space(bytes[i]) && !b"/>".contains(&bytes[i]) {
        if !(bytes[i].is_ascii_alphanumeric() || b"-:_.".contains(&bytes[i])) {
            return None;
        }
        i += 1;
    }
    let name = content[name_start..i].to_ascii_lowercase();
    let mut attrs = Vec::new();
    while i < bytes.len() {
        let attr_start = i;
        while i < bytes.len() && (html_space(bytes[i]) || bytes[i] == b'/') {
            if bytes[i..].starts_with(b"/>") {
                return Some(FragmentTag {
                    end: i + 2,
                    name,
                    closing,
                    self_closing: true,
                    attrs,
                });
            }
            i += 1;
        }
        let c = *bytes.get(i)?;
        if c == b'>' {
            return Some(FragmentTag {
                end: i + 1,
                name,
                closing,
                self_closing: false,
                attrs,
            });
        }
        let name_start = i;
        while i < bytes.len() && !html_space(bytes[i]) && !b"=/>".contains(&bytes[i]) {
            if b"\"'<`\0".contains(&bytes[i]) {
                return None;
            }
            i += 1;
        }
        if i == name_start {
            return None;
        }
        let attr_name = &content[name_start..i];
        let name_end = i;
        while i < bytes.len() && html_space(bytes[i]) {
            i += 1;
        }
        let mut value = "";
        if bytes.get(i) == Some(&b'=') {
            i += 1;
            while i < bytes.len() && html_space(bytes[i]) {
                i += 1;
            }
            let c = *bytes.get(i)?;
            let value_start = i;
            if b"\"'".contains(&c) {
                let end = i + 1 + bytes[i + 1..].iter().position(|b| *b == c)?;
                if bytes[i..end].contains(&0) {
                    return None;
                }
                i = end + 1;
                // Removing an event attribute from <s onload="x"cript> must
                // never manufacture <script>; reject the missing separator.
                if i < bytes.len() && !html_space(bytes[i]) && !b"/>".contains(&bytes[i]) {
                    return None;
                }
            } else {
                while i < bytes.len() && !html_space(bytes[i]) && bytes[i] != b'>' {
                    if b"\"'<`=\0".contains(&bytes[i]) {
                        return None;
                    }
                    i += 1;
                }
                if i == value_start {
                    return None;
                }
            }
            value = &content[value_start..i];
        } else {
            i = name_end;
        }
        attrs.push(FragmentAttribute {
            start: attr_start,
            end: i,
            name: attr_name,
            value,
        });
    }
    None
}

/// Strip active/global markup and unsafe attributes, retaining safe raw tokens.
pub fn html_fragment(content: &str) -> String {
    let mut out = String::new();
    let mut i = 0;
    let mut head = false;
    let mut hidden: Option<String> = None;
    while i < content.len() {
        let Some(start) = content[i..].find('<').map(|offset| i + offset) else {
            if !head && hidden.is_none() {
                out.push_str(&content[i..]);
            }
            break;
        };
        if !head && hidden.is_none() {
            out.push_str(&content[i..start]);
        }
        i = start;
        if let Some(active) = &hidden {
            // Raw text ignores comments/nested tags; only its own complete end
            // tag resumes output. Plaintext is handled by dropping through EOF.
            let token = if content[i..].starts_with("</") {
                fragment_tag(content, i)
            } else {
                None
            };
            if let Some(token) = token.filter(|token| token.closing && token.name == *active) {
                i = token.end;
                hidden = None;
            } else {
                i += 1;
            }
            continue;
        }
        if content[i..].starts_with("<!--") {
            i = comment_end(content, i);
            continue;
        }
        if content[i..].starts_with("<!")
            || content[i..].starts_with("<?")
            || content[i..].starts_with("</")
                && !content
                    .as_bytes()
                    .get(i + 2)
                    .is_some_and(u8::is_ascii_alphabetic)
        {
            // Bogus comments end at the first '>', regardless of quotes.
            i = content[i + 2..]
                .find('>')
                .map_or(content.len(), |end| i + 3 + end);
            continue;
        }
        let Some(token) = fragment_tag(content, i) else {
            if !head {
                out.push_str("&lt;");
            }
            i += 1;
            continue;
        };
        let tag = token.name.as_str();
        let closing = token.closing;
        i = token.end;
        if head
            && (closing
                || [
                    "html", "head", "title", "base", "basefont", "bgsound", "link", "meta",
                    "noscript", "noframes", "style", "script", "template",
                ]
                .contains(&tag))
        {
            if closing && tag == "head" {
                head = false;
            } else if !closing && RAW_TEXT.contains(&tag) {
                hidden = Some(tag.into());
            }
            continue;
        }
        // A body or content element terminates an unclosed head.
        head = false;
        if tag == "head" && !closing {
            head = true;
        } else if RAW_TEXT.contains(&tag) {
            if !closing {
                if tag == "plaintext" {
                    break;
                }
                hidden = Some(tag.into());
            }
        } else if !["html", "head", "body", "link", "meta", "base"].contains(&tag) {
            if tag == "img"
                && !closing
                && token
                    .attrs
                    .iter()
                    .any(|a| a.name.eq_ignore_ascii_case("src") && url(a.value).starts_with("cid:"))
            {
                continue;
            }
            let mut previous = start;
            for a in &token.attrs {
                if a.name.to_ascii_lowercase().starts_with("on")
                    || url(a.value).starts_with("javascript:")
                {
                    out.push_str(&content[previous..a.start]);
                    previous = a.end;
                }
            }
            out.push_str(&content[previous..token.end]);
        }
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
    // Without links or scheme-like visible targets, Exchange's list formatting
    // normally relies on the plain-text candidate. All other candidates come
    // from the bounded HTML, including the escaped-text fallback.
    let (visible, projections) = crate::html_text::project(&html, Some(QUOTE_SEPARATOR));
    let mut suffixes = vec![plain, visible];
    suffixes.extend(projections);
    Ok(suffixes)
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
