//! Pure rendering and comparison of reviewed letters and sanitized source quotes.
use crate::*;
pub use outreach_core::delivery::mathesis::reviewed_html;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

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

/// Remove C0 controls except HT, LF and CR without changing packet identity.
pub fn clean_body(text: &str) -> String {
    text.chars()
        .filter(|c| *c >= ' ' || matches!(c, '\t' | '\n' | '\r'))
        .collect()
}

/// Exchange folds NBSP to space; retain indentation, space and blank runs.
pub fn normalize_html_text(text: &str) -> String {
    let text = clean_body(text)
        .replace('\u{a0}', " ")
        .replace("\r\n", "\n")
        .replace('\r', "\n");
    text.split('\n')
        .map(str::trim_end)
        .collect::<Vec<_>>()
        .join("\n")
        .trim_end()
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
            clean_body(text)
                .replace("\r\n", "\n")
                .trim_end_matches('\n')
                .into()
        }
    };
    let actual = normalize(actual);
    let expected = if html_letter {
        normalize(&body_lines(expected).join("\n"))
    } else {
        normalize(expected)
    };
    if !html_letter || quote_suffixes.is_empty() {
        return actual == expected
            || quote_suffixes.iter().any(|suffix| {
                let suffix = normalize(suffix);
                !suffix.is_empty()
                    && actual.ends_with(&format!("\n{suffix}"))
                    && normalize(&actual[..actual.len() - suffix.len()]) == expected
            });
    }
    static HEADER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"^(?:[ \t]*_{20,}\n+)?(?P<fields>From:[^\n]*\nSent:[^\n]*\nTo:[^\n]*\n(?:Cc:[^\n]*\n)?Subject:[^\n]*)"
        )
        .expect("constant regex")
    });
    // Only source/bound suffixes authorize a quote; never infer its boundary
    // from a generic From/Sent/To pattern inside the reviewed letter.
    let Some(quoted) = actual.strip_prefix(&expected) else {
        return false;
    };
    if !expected.is_empty() && !quoted.starts_with('\n') {
        return false;
    }
    let Some(observed) = HEADER.captures(quoted.trim_start_matches('\n')) else {
        return false;
    };
    quote_suffixes.iter().any(|suffix| {
        let suffix = normalize(suffix);
        let suffix = suffix.trim_start_matches('\n');
        // Exchange may omit the HR or project it as underscores with surrounding
        // blank lines. Every generated field must still match the send binding
        // (or source). Third-party history after Subject is outside this guard.
        HEADER
            .captures(suffix)
            .is_some_and(|header| observed["fields"] == header["fields"])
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
/// The renderer's text transformations, shared with HTML-letter comparison.
fn body_lines(text: &str) -> Vec<String> {
    let text = clean_body(text).replace("\r\n", "\n");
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
    lines
}

pub fn render_body(text: &str, style: &str) -> StageResult<String> {
    validate_style(style)?;
    let lines = body_lines(text);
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
    "object",
    "applet",
    "frameset",
];
const VOID: &[&str] = &[
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source",
    "track", "wbr", "frame", "basefont", "bgsound", "keygen",
];
const UNWRAP: &[&str] = &[
    "form", "button", "select", "input", "option", "optgroup", "label",
];

fn css_trim(text: &str) -> &str {
    text.trim_matches([' ', '\t', '\r', '\n', '\x0c'])
}

fn css_unescape(value: &str) -> String {
    static ESCAPE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\\(?:([0-9a-fA-F]{1,6})(?:\r\n|[ \t\r\n\x0c])?|(\r\n|[\r\n\x0c])|([\s\S]))")
            .expect("constant regex")
    });
    ESCAPE
        .replace_all(value, |c: &regex::Captures<'_>| {
            if let Some(hex) = c.get(1) {
                let code = u32::from_str_radix(hex.as_str(), 16).expect("hex escape");
                char::from_u32(code)
                    .filter(|c| *c != '\0')
                    .unwrap_or('\u{fffd}')
                    .to_string()
            } else {
                c.get(3).map_or("", |m| m.as_str()).to_owned()
            }
        })
        .into_owned()
}

/// Split before decoding escapes: quoted/function/escaped semicolons are data.
fn css_declarations(value: &str) -> Vec<String> {
    let mut declarations = Vec::new();
    let mut declaration = String::new();
    let mut quote = None;
    let mut depth = 0;
    let mut chars = value.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' && chars.peek().is_some() {
            declaration.push(c);
            declaration.push(chars.next().expect("escaped character"));
            continue;
        }
        if let Some(active) = quote {
            if c == active {
                quote = None;
            }
        } else if matches!(c, '\"' | '\'') {
            quote = Some(c);
        } else if c == '/' && chars.peek() == Some(&'*') {
            chars.next();
            while let Some(c) = chars.next() {
                if c == '*' && chars.peek() == Some(&'/') {
                    chars.next();
                    break;
                }
            }
            declaration.push(' ');
            continue;
        } else if c == '(' {
            depth += 1;
        } else if c == ')' && depth > 0 {
            depth -= 1;
        } else if c == ';' && depth == 0 {
            declarations.push(std::mem::take(&mut declaration));
            continue;
        }
        declaration.push(c);
    }
    declarations.push(declaration);
    declarations
}

/// Subtree hiding and inheritable visibility/font-size overrides.
fn style_visibility(value: &str) -> (bool, Option<bool>, Option<bool>) {
    static IMPORTANT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"![ \t\r\n\x0c]*important[ \t\r\n\x0c]*\z").expect("constant regex")
    });
    static ZERO: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"\A[+-]?(?:0+(?:\.0*)?|\.0+)(?:px|pt|pc|em|rem|ex|ch|in|cm|mm|q|vh|vw|vmin|vmax|%)?\z",
        )
        .expect("constant regex")
    });
    static ZERO_OPACITY: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\A[+-]?(?:0+(?:\.0*)?|\.0+)%?\z").expect("constant regex"));
    static FONT_ABSOLUTE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"\A\+?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:px|pt|pc|rem|in|cm|mm|q|vh|vw|vmin|vmax)\z",
        )
        .expect("constant regex")
    });
    let bytes = value.as_bytes();
    let value = if bytes.len() >= 2 && b"\"'".contains(&bytes[0]) && bytes.last() == bytes.first() {
        &value[1..value.len() - 1]
    } else {
        value
    };
    let decoded = crate::html_text::unescape(value);
    let mut properties = BTreeMap::new();
    for declaration in css_declarations(&decoded) {
        let Some((name, value)) = declaration.split_once(':') else {
            continue;
        };
        let name = css_trim(&css_unescape(name).to_lowercase()).to_owned();
        let value = css_unescape(value).to_lowercase();
        let value = css_trim(&value);
        let important = IMPORTANT.find(value);
        let value = important.map_or(value, |m| css_trim(&value[..m.start()]));
        // Keep CSS's last declaration at the winning importance level.
        if !properties.contains_key(&name)
            || important.is_some()
            || !properties.get(&name).is_some_and(|(_, priority)| *priority)
        {
            properties.insert(name, (value.to_owned(), important.is_some()));
        }
    }
    let css = |name: &str| properties.get(name).map_or("", |(value, _)| value.as_str());
    let zero = |name| ZERO.is_match(css(name));
    let hard = css("display") == "none"
        || css("mso-hide") == "all"
        || (zero("height") || zero("max-height"))
            && ["hidden", "hidden hidden"].contains(&css("overflow"))
        || ZERO_OPACITY.is_match(css("opacity"));
    let visibility = match css("visibility") {
        "hidden" | "collapse" => Some(true),
        "visible" | "initial" => Some(false),
        _ => None,
    };
    let font = if zero("font-size") {
        Some(true)
    } else if FONT_ABSOLUTE.is_match(css("font-size"))
        || [
            "xx-small",
            "x-small",
            "small",
            "medium",
            "large",
            "x-large",
            "xx-large",
            "xxx-large",
            "initial",
        ]
        .contains(&css("font-size"))
    {
        Some(false)
    } else {
        None
    };
    (hard, visibility, font)
}

#[derive(Clone, Copy, Default)]
struct FragmentVisibility {
    hard: bool,
    visibility: bool,
    font: bool,
}

impl FragmentVisibility {
    fn text_visible(self) -> bool {
        !self.hard && !self.visibility && !self.font
    }

    fn element(mut self, attrs: &[FragmentAttribute<'_>]) -> Self {
        // aria-hidden alone affects accessibility, not visual visibility.
        for a in attrs {
            if a.name.eq_ignore_ascii_case("hidden") {
                self.hard = true;
            } else if a.name.eq_ignore_ascii_case("style") {
                let (hard, visibility, font) = style_visibility(a.value);
                self.hard |= hard;
                if let Some(visibility) = visibility {
                    self.visibility = visibility;
                }
                if let Some(font) = font {
                    self.font = font;
                }
            }
        }
        self
    }
}

struct OpenElement {
    tag: String,
    state: FragmentVisibility,
}

fn current_visibility(stack: &[OpenElement]) -> FragmentVisibility {
    stack
        .last()
        .map_or_else(FragmentVisibility::default, |element| element.state)
}

fn pop_scope(stack: &mut Vec<OpenElement>, names: &[&str], boundaries: &[&str]) {
    for index in (0..stack.len()).rev() {
        let tag = stack[index].tag.as_str();
        if names.contains(&tag) {
            stack.truncate(index);
            break;
        }
        if boundaries.contains(&tag) {
            break;
        }
    }
}

/// Pop optional-end-tag scopes, including their unclosed hidden descendants.
fn implied_ends(stack: &mut Vec<OpenElement>, tag: &str, closing: bool) {
    if !closing
        && [
            "address",
            "article",
            "aside",
            "blockquote",
            "center",
            "details",
            "dialog",
            "dir",
            "div",
            "dl",
            "dt",
            "dd",
            "fieldset",
            "figcaption",
            "figure",
            "footer",
            "form",
            "h1",
            "h2",
            "h3",
            "h4",
            "h5",
            "h6",
            "header",
            "hgroup",
            "hr",
            "li",
            "main",
            "menu",
            "nav",
            "ol",
            "p",
            "pre",
            "search",
            "section",
            "summary",
            "table",
            "ul",
        ]
        .contains(&tag)
    {
        pop_scope(stack, &["p"], &["html", "table", "td", "th", "button"]);
    }
    if !closing && tag == "li" || closing && ["ul", "ol", "menu"].contains(&tag) {
        pop_scope(stack, &["li"], &["ul", "ol", "menu"]);
    }
    if !closing && ["td", "th", "tr", "tbody", "thead", "tfoot"].contains(&tag)
        || closing && ["tr", "table", "tbody", "thead", "tfoot"].contains(&tag)
    {
        pop_scope(stack, &["td", "th"], &["tr", "table"]);
    }
    if !closing && ["tr", "tbody", "thead", "tfoot"].contains(&tag)
        || closing && ["table", "tbody", "thead", "tfoot"].contains(&tag)
    {
        pop_scope(stack, &["tr"], &["table"]);
    }
    if !closing && ["tbody", "thead", "tfoot"].contains(&tag) {
        pop_scope(stack, &["tbody", "thead", "tfoot"], &["table"]);
    }
    if !closing && ["option", "optgroup"].contains(&tag)
        || closing && ["optgroup", "select"].contains(&tag)
    {
        pop_scope(stack, &["option"], &["optgroup", "select"]);
    }
    if !closing && tag == "optgroup" {
        pop_scope(stack, &["optgroup"], &["select"]);
    }
}

#[derive(Default)]
struct SelectText {
    start: Option<usize>,
    option: bool,
    text: String,
}

impl SelectText {
    fn append(&mut self, out: &mut String, text: &str) {
        out.push_str(text);
        if self.start.is_some() && self.option {
            self.text.push_str(text);
        }
    }
}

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
    attrs: Vec<FragmentAttribute<'a>>,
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
    let mut stack = Vec::new();
    let mut select = SelectText::default();
    while i < content.len() {
        let Some(start) = content[i..].find('<').map(|offset| i + offset) else {
            if !head && hidden.is_none() && current_visibility(&stack).text_visible() {
                select.append(&mut out, &content[i..]);
            }
            break;
        };
        if !head && hidden.is_none() && current_visibility(&stack).text_visible() {
            select.append(&mut out, &content[i..start]);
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
            if !head && current_visibility(&stack).text_visible() {
                select.append(&mut out, "&lt;");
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
        if select.start.is_some() && ["option", "optgroup"].contains(&tag) {
            select.option = false;
        }
        implied_ends(&mut stack, tag, closing);
        let mut state = current_visibility(&stack);
        if closing {
            if let Some(index) = stack.iter().rposition(|element| element.tag == tag) {
                state = stack[index].state;
                stack.truncate(index);
            }
        } else if !RAW_TEXT.contains(&tag) && tag != "head" {
            state = state.element(&token.attrs);
            if !VOID.contains(&tag) {
                stack.push(OpenElement {
                    tag: tag.into(),
                    state,
                });
            }
        }
        if tag == "head" && !closing {
            head = state.text_visible();
        } else if RAW_TEXT.contains(&tag) {
            if !closing {
                if tag == "plaintext" {
                    break;
                }
                hidden = Some(tag.into());
            }
        } else if !(state.text_visible()
            || tag == "img" && !closing && !state.hard && !state.visibility)
        {
            // Font size hides text, not replaced content such as an image.
            // A visible select must still finalize its option projection.
            if tag == "select"
                && closing
                && let Some(start) = select.start
            {
                out.truncate(start);
                out.push_str(&select.text);
                select = SelectText::default();
            }
        } else if tag == "select" {
            if closing {
                if let Some(start) = select.start {
                    out.truncate(start);
                    out.push_str(&select.text);
                    select = SelectText::default();
                }
            } else if select.start.is_none() {
                select.start = Some(out.len());
                select.option = false;
                select.text.clear();
            }
        } else if tag == "option" {
            select.option = !closing;
        } else if ![
            "html", "head", "body", "link", "meta", "base", "embed", "frame",
        ]
        .contains(&tag)
            && !UNWRAP.contains(&tag)
        {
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
                if a.name.eq_ignore_ascii_case("style")
                    || a.name.to_ascii_lowercase().starts_with("on")
                    || url(a.value).starts_with("javascript:")
                {
                    out.push_str(&content[previous..a.start]);
                    previous = a.end;
                }
            }
            out.push_str(&content[previous..token.end]);
        }
    }
    // An unclosed select retains sanitized text outside options too, rather
    // than suppressing the remaining source through EOF.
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
        clean_body(body),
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

// Frozen header projection for quote-readback-v1; never use current settings.
fn quote_header_projection_v1(fields: &Value) -> String {
    html_text(
        &array(fields)
            .iter()
            .map(|f| format!("<b>{}:</b> {}", s(&f[0]), escape(s(&f[1]))))
            .collect::<Vec<_>>()
            .join("<br>"),
    )
}

/// Private send-call evidence: exact headers and the filtered HTML's visible tail.
pub fn quote_binding(
    source: &Value,
    source_text: &str,
    style: &str,
    zone: &str,
    limit: u64,
) -> StageResult<Value> {
    let fields: Value = quote_fields(source, zone)?
        .into_iter()
        .map(|(name, value)| Value::Array(vec![name.into(), value.into()]))
        .collect::<Vec<_>>()
        .into();
    let suffixes = quote_suffixes(source, source_text, style, zone, limit)?;
    let prefix = format!("\n\n{}", quote_header_projection_v1(&fields));
    let tail = suffixes[1]
        .strip_prefix(&prefix)
        .ok_or_else(|| error("GateError", "Quoted header projection changed"))?;
    Ok(object([
        ("version", "quote-readback-v1".into()),
        ("fields", fields),
        ("html_style", style.into()),
        ("display_timezone", zone.into()),
        ("sanitizer_version", "quote-sanitizer-v2".into()),
        ("max_quoted_html_bytes", limit.into()),
        ("plain_tail", source_text.into()),
        ("html_tail", tail.into()),
    ]))
}

/// Replay the recorded fields and tails without current settings or sanitizer.
pub fn bound_quote_suffixes(binding: &Value) -> StageResult<Vec<String>> {
    let fields = &binding["fields"];
    let names: Vec<_> = array(fields).iter().map(|f| s(&f[0])).collect();
    check(
        binding["version"] == "quote-readback-v1"
            && fields.is_array()
            && array(fields).iter().all(|f| {
                f.is_array() && array(f).len() == 2 && array(f).iter().all(Value::is_string)
            })
            && (names == ["From", "Sent", "To", "Subject"]
                || names == ["From", "Sent", "To", "Cc", "Subject"])
            && binding["plain_tail"].is_string()
            && binding["html_tail"].is_string(),
        "Invalid quote readback binding",
    )?;
    let plain = format!(
        "\n\n{QUOTE_SEPARATOR}\n{}\n{}",
        array(fields)
            .iter()
            .map(|f| format!("{}: {}\n", s(&f[0]), s(&f[1])))
            .collect::<String>(),
        s(&binding["plain_tail"])
    );
    Ok(vec![
        plain,
        format!(
            "\n\n{}{}",
            quote_header_projection_v1(fields),
            s(&binding["html_tail"])
        ),
    ])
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
        Ok((clean_body(body), render_body(body, style)?))
    }
}
