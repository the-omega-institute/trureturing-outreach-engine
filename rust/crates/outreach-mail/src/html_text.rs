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

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum InsertionCategory {
    Spacer,
    Marker,
    Target,
}

#[derive(Clone, PartialEq)]
struct Insertion {
    offset: usize,
    category: InsertionCategory,
    text: String,
}

fn data(
    out: &mut String,
    text: &str,
    pending_marker: &mut Option<(usize, String)>,
    markers: &mut Vec<(Insertion, usize)>,
) {
    static SPACE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[ \t\r\n\x0c]+").expect("constant regex"));
    let text = SPACE.replace_all(text, " ");
    let visible = text.chars().any(|c| !whitespace(c));
    // A leading <p> can add line breaks before the first visible character.
    if visible && let Some((owner, marker)) = pending_marker.take() {
        markers.push((
            Insertion {
                offset: out.len(),
                category: InsertionCategory::Marker,
                text: marker,
            },
            owner,
        ));
    }
    if visible || !out.is_empty() && !out.ends_with('\n') {
        out.push_str(&text);
    }
}

pub fn html_text(content: &str) -> String {
    project(content, None).0
}

struct List {
    ordered: bool,
    next: Option<u64>,
}

fn ordered_start(attrs: &[(String, String)]) -> Option<u64> {
    if attrs
        .iter()
        .any(|(name, value)| name == "reversed" || name == "type" && value != "1")
    {
        return None;
    }
    let mut starts = attrs.iter().filter(|(name, _)| name == "start");
    let start = starts.next().map_or("1", |(_, value)| value.as_str());
    let start = start.trim_matches([' ', '\t', '\r', '\n', '\x0c']);
    let start = start.strip_prefix('+').unwrap_or(start);
    if starts.next().is_some() || start.is_empty() || !start.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let start = start.trim_start_matches('0');
    let start = if start.is_empty() { "0" } else { start };
    // Cap normalized starts at nine digits to bound per-item marker expansion.
    (start.len() <= 9).then(|| start.parse().expect("bounded decimal start"))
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
    // Mark <ul> and supported decimal <ol> items at their first visible text.
    // Retain list state so a later <li value/type> invalidates all its numbers.
    // Follow HTMLParser for <li/>: the empty pair leaves no pending marker.
    let mut lists: Vec<List> = Vec::new();
    let mut stack: Vec<usize> = Vec::new();
    let mut pending_marker = None;
    let mut markers = Vec::new();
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
                prefixed.push(Insertion {
                    offset: out.len(),
                    category: InsertionCategory::Spacer,
                    text: "\n".to_owned(),
                });
            }
            data(&mut out, &text, &mut pending_marker, &mut markers);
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
            pending_marker = None;
            if presentation::opens_element(token.as_str()) {
                let ordered = tag == "ol";
                let next = if ordered {
                    presentation::element_attributes(token.as_str())
                        .and_then(|attrs| ordered_start(&attrs))
                } else {
                    None
                };
                stack.push(lists.len());
                lists.push(List { ordered, next });
            } else if closing
                && stack
                    .last()
                    .is_some_and(|owner| lists[*owner].ordered == (tag == "ol"))
            {
                stack.pop();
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
                        prefixed.push(Insertion {
                            offset: start,
                            category: InsertionCategory::Target,
                            text: format!("<{target}> "),
                        });
                    }
                } else if label.ends_with(|c| !whitespace(c) && !matches!(c, '<' | '>')) {
                    let target = Insertion {
                        offset: out.len(),
                        category: InsertionCategory::Target,
                        text: format!("<{href}>"),
                    };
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
                pending_marker = None;
                if !closing && let Some(&owner) = stack.last() {
                    let list = &mut lists[owner];
                    let marker = if !list.ordered {
                        Some("* ".to_owned())
                    } else {
                        if presentation::element_attributes(token.as_str()).is_none_or(|attrs| {
                            attrs
                                .iter()
                                .any(|(name, _)| matches!(name.as_str(), "value" | "type"))
                        }) {
                            list.next = None;
                        }
                        list.next.as_mut().map(|number| {
                            let marker = format!("{number}. ");
                            *number += 1;
                            marker
                        })
                    };
                    if presentation::opens_element(token.as_str()) {
                        pending_marker = marker.map(|marker| (owner, marker));
                    }
                }
            }
        }
    }
    if hidden.is_none() {
        data(
            &mut out,
            &unescape(&content[previous..]),
            &mut pending_marker,
            &mut markers,
        );
    }
    let finish = |text: &str| {
        text.replace("\r\n", "\n")
            .replace('\r', "\n")
            .trim_end_matches('\n')
            .to_owned()
    };
    let project = |insertions: &mut [Insertion]| {
        // At a shared position, put the spacer before the marker, then the split-link prefix.
        insertions.sort_by_key(|insertion| (insertion.offset, insertion.category));
        let mut linked = String::new();
        let mut copied = 0;
        for insertion in insertions {
            debug_assert!(insertion.offset >= copied);
            linked.push_str(&out[copied..insertion.offset]);
            linked.push_str(&insertion.text);
            copied = insertion.offset;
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
    let bullets: Vec<_> = markers
        .iter()
        .filter(|(_, owner)| !lists[*owner].ordered)
        .map(|(insertion, _)| insertion.clone())
        .collect();
    let supported: Vec<_> = markers
        .iter()
        .filter(|(_, owner)| !lists[*owner].ordered || lists[*owner].next.is_some())
        .map(|(insertion, _)| insertion.clone())
        .collect();
    // Unordered-only candidates first, then the complete candidates with ordered markers.
    let mut variants = Vec::new();
    if !bullets.is_empty() {
        variants.push(&bullets);
    }
    if !supported.is_empty() && supported != bullets {
        variants.push(&supported);
    }
    for variant in variants {
        let mut marked = attached.clone();
        marked.extend(variant.iter().cloned());
        projected.push(project(&mut marked));
        if has_prefix {
            let mut marked = prefixed.clone();
            marked.extend(variant.iter().cloned());
            projected.push(project(&mut marked));
        }
    }
    (finish(&out), projected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_start_limit_applies_after_decimal_normalization() {
        for (start, first, second) in [
            ("999999999".to_owned(), 999999999, 1000000000),
            ("+000999999999".to_owned(), 999999999, 1000000000),
            (format!("{}9", "0".repeat(8000)), 9, 10),
            ("0".repeat(8000), 0, 1),
        ] {
            let fragment = format!("<ol start=\"{start}\"><li>Seeds</li><li>Water</li></ol>");
            let (visible, candidates) = project(&fragment, Some("___"));
            assert_eq!(visible, "\nSeeds\nWater");
            assert_eq!(candidates, [format!("\n{first}. Seeds\n{second}. Water")]);
        }
    }

    #[test]
    fn long_ordered_start_with_many_items_has_linear_candidate_size() {
        let mut sizes = Vec::new();
        for count in [4000, 8000] {
            let fragment = format!(
                "<ol start=\"{}\">{}</ol><a href=\"mailto:cora@example.invalid\">Cora</a>",
                "9".repeat(8000),
                "<li>Seed</li>".repeat(count),
            );
            assert!(fragment.len() < presentation::DEFAULT_MAX_QUOTED_HTML_BYTES as usize);
            let (visible, candidates) = project(&fragment, Some("___"));
            assert_eq!(visible, format!("\n{}Cora", "Seed\n".repeat(count)));
            assert_eq!(
                candidates,
                [format!("{visible}<mailto:cora@example.invalid>")]
            );
            let size = visible.len() + candidates.iter().map(String::len).sum::<usize>();
            assert!(size <= 3 * fragment.len());
            sizes.push(size);
        }
        assert!(sizes[1] <= 2 * sizes[0]);
    }

    #[test]
    fn ordered_attributes_use_ascii_token_boundaries_and_decode_once() {
        for space in ['\u{a0}', '\u{2003}', '\u{2028}', '\u{1c}'] {
            for (attrs, item_attrs, first) in [
                (format!("start=3{space}"), String::new(), None),
                (format!("type=1{space}"), String::new(), None),
                (format!("reversed{space}"), String::new(), Some(1)),
                ("start=3".to_owned(), format!("value{space}"), Some(3)),
                ("start=3".to_owned(), format!("data=x{space}type"), Some(3)),
                (
                    "type=\"&#49;\" start=\"&#51;\"".to_owned(),
                    String::new(),
                    Some(3),
                ),
                (
                    "type=\"&amp;#49;\" start=\"&#51;\"".to_owned(),
                    String::new(),
                    None,
                ),
            ] {
                let fragment =
                    format!("<ol {attrs}><li>Seeds</li><li {item_attrs}>Water</li></ol>");
                let (_, candidates) = project(&fragment, Some("___"));
                let expected: Vec<_> = first
                    .into_iter()
                    .map(|n| format!("\n{n}. Seeds\n{}. Water", n + 1))
                    .collect();
                assert_eq!(candidates, expected, "{fragment}");
            }
        }
    }

    #[test]
    fn any_li_type_invalidates_numbering_for_its_whole_list() {
        for attrs in ["type=a", "type=1", "type=\"\"", "type"] {
            for items in [
                format!("<li {attrs}>Seeds</li><li>Water</li>"),
                format!("<li>Seeds</li><li {attrs}>Water</li>"),
            ] {
                let fragment = format!("<ol>{items}</ol><ul><li>Gate</li></ul>");
                let (_, candidates) = project(&fragment, Some("___"));
                assert_eq!(candidates, ["\nSeeds\nWater\n* Gate"], "{fragment}");
            }
        }
    }
}
