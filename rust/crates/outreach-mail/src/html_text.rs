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

// Python str.isspace() includes four additional ASCII separators.
fn whitespace(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

fn data(
    out: &mut String,
    text: &str,
    pending_bullet: &mut bool,
    bullets: &mut Vec<(usize, String)>,
) {
    static SPACE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[ \t\r\n\x0c]+").expect("constant regex"));
    let text = SPACE.replace_all(text, " ");
    let visible = text.chars().any(|c| !whitespace(c));
    // A leading <p> can add line breaks before the first visible character.
    if *pending_bullet && visible {
        bullets.push((out.len(), "* ".to_owned()));
        *pending_bullet = false;
    }
    if visible || !out.is_empty() && !out.ends_with('\n') {
        out.push_str(&text);
    }
}

pub fn html_text(content: &str) -> String {
    project(content, None).0
}

/// Construct complete projections at rendered anchor and list item boundaries.
pub(crate) fn project(content: &str, rule: Option<&str>) -> (String, Vec<String>) {
    static WEB_URL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\A(?i-u:https?)://[^\s\x1c-\x1f<>]+\z").expect("constant regex")
    });
    static TAGS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r#"(?is)<!--.*?-->|<![^>]*>|<\s*(/?)\s*([a-z][a-z0-9_.:-]*)(?:[\s/](?:[^>"']|"[^"]*"|'[^']*')*)?>"#,
        )
        .expect("constant regex")
    });
    let mut out = String::new();
    let mut anchor = None;
    let mut empty_anchor = None;
    let mut attached = Vec::new();
    let mut prefixed = Vec::new();
    // Mark only <ul> items whose first visible text is in the item itself.
    // Leave <ol> numbering and other list shapes out until we have live evidence.
    // Follow HTMLParser for <li/>: the empty pair leaves no pending marker.
    let mut lists = Vec::new();
    let mut pending_bullet = false;
    let mut bullets = Vec::new();
    let mut has_prefix = false;
    let mut previous = 0;
    let mut hidden: Option<String> = None;
    for c in TAGS.captures_iter(content) {
        let token = c.get(0).expect("whole token");
        if hidden.is_none() {
            let text = unescape(&content[previous..token.start()]);
            // Preserve Outlook's standalone &nbsp; spacer only for byte-identical
            // projection output. Blank lines are ignored by HTML quote matching.
            if rule.is_some() && text == "\u{a0}" && out.ends_with('\n') {
                prefixed.push((out.len(), "\n".to_owned()));
            }
            data(&mut out, &text, &mut pending_bullet, &mut bullets);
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
        } else if rule.is_some() && matches!(tag.as_str(), "ul" | "ol") {
            pending_bullet = false;
            if presentation::opens_element(token.as_str()) {
                lists.push(tag);
            } else if closing && lists.last() == Some(&tag) {
                lists.pop();
            }
        } else if tag == "a" && rule.is_some() {
            if !closing {
                let prior = empty_anchor.take();
                anchor =
                    presentation::anchor_href(token.as_str()).map(|href| (out.len(), href, prior));
            } else if let Some((start, href, prior)) = anchor.take() {
                let label = &out[start..];
                // Exchange can split a link into an empty target anchor and
                // a self-linked URL at the very same visible position.
                if label.is_empty() {
                    empty_anchor = Some((start, href));
                } else if label == href {
                    // Otherwise Index:<target> URL could also mean a link on "Index:".
                    if let Some((offset, target)) = prior
                        && offset == start
                        && out[..start].chars().next_back().is_none_or(whitespace)
                        && WEB_URL.is_match(&target)
                        && WEB_URL.is_match(label)
                    {
                        has_prefix = true;
                        prefixed.push((start, format!("<{target}> ")));
                    }
                } else if label.ends_with(|c| !whitespace(c) && !matches!(c, '<' | '>')) {
                    let target = (out.len(), format!("<{href}>"));
                    prefixed.push(target.clone());
                    attached.push(target);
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
            if tag == "li" {
                pending_bullet = lists.last().is_some_and(|kind| kind == "ul")
                    && presentation::opens_element(token.as_str());
            }
        }
    }
    if hidden.is_none() {
        data(
            &mut out,
            &unescape(&content[previous..]),
            &mut pending_bullet,
            &mut bullets,
        );
    }
    let finish = |text: &str| {
        text.replace("\r\n", "\n")
            .replace('\r', "\n")
            .trim_end_matches('\n')
            .to_owned()
    };
    let project = |insertions: &mut [(usize, String)]| {
        // At a shared position, put the spacer before the marker, then the split-link prefix.
        insertions.sort_by_key(|(offset, text)| {
            let category = match text.as_str() {
                "\n" => 0,
                "* " => 1,
                _ => 2,
            };
            (*offset, category)
        });
        let mut linked = String::new();
        let mut copied = 0;
        for (offset, target) in insertions {
            debug_assert!(*offset >= copied);
            linked.push_str(&out[copied..*offset]);
            linked.push_str(target);
            copied = *offset;
        }
        linked.push_str(&out[copied..]);
        finish(&linked)
    };
    let mut projected = Vec::new();
    if !attached.is_empty() {
        projected.push(project(&mut attached));
    }
    if has_prefix {
        projected.push(project(&mut prefixed));
    }
    // Keep each marked projection complete, including every attached target.
    if !bullets.is_empty() {
        if has_prefix {
            prefixed.extend(bullets.clone());
        }
        attached.extend(bullets);
        projected.push(project(&mut attached));
        if has_prefix {
            projected.push(project(&mut prefixed));
        }
    }
    (finish(&out), projected)
}
