//! Visible HTML projection mirroring managed.firstcontact_history._body_text.
//! The entity table comes from Python 3.12's public HTML5 standard-library data.
use crate::*;
use regex::Regex;
use std::sync::LazyLock;

static ENTITIES: LazyLock<Value> = LazyLock::new(|| {
    outreach_canon::parse(include_str!("html_entities.json")).expect("HTML5 entity table")
});

pub(crate) fn unescape(text: &str) -> String {
    static REFERENCES: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"&(#[0-9]+;?|#[xX][0-9a-fA-F]+;?|[^\t\n\x0c <&#;]{1,32};?)")
            .expect("constant regex")
    });
    REFERENCES
        .replace_all(text, |c: &regex::Captures<'_>| {
            let reference = &c[1];
            if let Some(digits) = reference.strip_prefix('#') {
                let digits = digits.trim_end_matches(';');
                let number = if digits.starts_with(['x', 'X']) {
                    u32::from_str_radix(&digits[1..], 16)
                } else {
                    digits.parse::<u32>()
                };
                let Ok(number) = number else {
                    return "\u{fffd}".into();
                };
                if number < 160 {
                    return s(&ENTITIES["numeric"][&number.to_string()]).to_owned();
                }
                if (0xfdd0..=0xfdef).contains(&number)
                    || number <= 0x10ffff && number & 0xffff >= 0xfffe
                {
                    return String::new();
                }
                return char::from_u32(number).unwrap_or('\u{fffd}').to_string();
            }
            // HTML permits legacy names without a semicolon and longest-prefix matches.
            for end in (1..=reference.len())
                .rev()
                .filter(|i| reference.is_char_boundary(*i))
            {
                if let Some(value) = ENTITIES["named"].get(&reference[..end]) {
                    return format!("{}{}", s(value), &reference[end..]);
                }
            }
            c[0].to_owned()
        })
        .into_owned()
}

fn line_break(out: &mut String, count: usize) {
    let trailing = out.len() - out.trim_end_matches('\n').len();
    if trailing < count {
        out.push_str(&"\n".repeat(count - trailing));
    }
}

fn data(out: &mut String, text: &str) {
    static SPACE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[ \t\r\n\x0c]+").expect("constant regex"));
    let text = unescape(text);
    let text = SPACE.replace_all(&text, " ");
    if text
        .chars()
        .any(|c| !(c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)))
        || !out.is_empty() && !out.ends_with('\n')
    {
        out.push_str(&text);
    }
}

pub fn html_text(content: &str) -> String {
    project(content, None).0
}

/// Quote readback also accepts Exchange's `label<href>` projection. Construct
/// that alternative at closing anchors, never by guessing from visible text.
pub(crate) fn project(content: &str, rule: Option<&str>) -> (String, Option<String>) {
    static TAGS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r#"(?is)<!--.*?-->|<![^>]*>|<\s*(/?)\s*([a-z][a-z0-9_.:-]*)(?:[\s/](?:[^>"']|"[^"]*"|'[^']*')*)?>"#,
        )
        .expect("constant regex")
    });
    let mut out = String::new();
    let mut anchor = None;
    let mut linked = String::new();
    let mut copied = 0;
    let mut previous = 0;
    let mut hidden: Option<String> = None;
    for c in TAGS.captures_iter(content) {
        let token = c.get(0).expect("whole token");
        if hidden.is_none() {
            data(&mut out, &content[previous..token.start()]);
        }
        previous = token.end();
        let Some(tag) = c.get(2) else {
            continue;
        };
        let tag = tag.as_str().to_ascii_lowercase();
        let closing = &c[1] == "/";
        if let Some(active) = &hidden {
            if closing && tag == *active {
                hidden = None;
            }
        } else if !closing && ["head", "script", "style"].contains(&tag.as_str()) {
            hidden = Some(tag);
        } else if !closing && tag == "br" {
            out.push('\n');
        } else if tag == "a" && rule.is_some() {
            if !closing {
                anchor = presentation::anchor_href(token.as_str()).map(|href| (out.len(), href));
            } else if let Some((start, href)) = anchor.take() {
                let label = &out[start..];
                if label != href
                    && label.ends_with(|c: char| {
                        !c.is_whitespace() && !matches!(c, '\u{1c}'..='\u{1f}' | '<' | '>')
                    })
                {
                    linked.push_str(&out[copied..]);
                    linked.push('<');
                    linked.push_str(&href);
                    linked.push('>');
                    copied = out.len();
                }
            }
        } else if !closing
            && tag == "hr"
            && let Some(rule) = rule
        {
            line_break(&mut out, 1);
            out.push_str(rule);
            out.push('\n');
        } else if tag == "p" {
            line_break(&mut out, 2);
        } else if ["div", "li", "tr", "table", "blockquote"].contains(&tag.as_str()) {
            line_break(&mut out, 1);
        }
    }
    if hidden.is_none() {
        data(&mut out, &content[previous..]);
    }
    let finish = |text: &str| {
        text.replace("\r\n", "\n")
            .replace('\r', "\n")
            .trim_end_matches('\n')
            .to_owned()
    };
    let projected = (!linked.is_empty()).then(|| {
        linked.push_str(&out[copied..]);
        finish(&linked)
    });
    (finish(&out), projected)
}
