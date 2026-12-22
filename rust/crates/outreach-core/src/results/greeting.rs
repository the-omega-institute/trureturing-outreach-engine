//! Keep title projection and greeting matching aligned with managed/firstcontact_greeting.py.
use crate::{array, casefold, registry, s, text};
use outreach_canon::{Error, Result, Value};
use std::collections::BTreeSet;
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

fn normalize(value: &str) -> String {
    value
        .nfc()
        .collect::<String>()
        .replace(['‘', '’'], "'")
        .replace(['‐', '‑'], "-")
}

fn title(word: &str) -> Option<&'static str> {
    match word {
        "professor" | "prof." | "prof" => Some("Professor"),
        "dr." | "dr" => Some("Dr."),
        _ => None,
    }
}

fn plural_title(word: &str) -> Option<&'static str> {
    match word {
        "professors" => Some("Professor"),
        "drs." | "drs" => Some("Dr."),
        _ => None,
    }
}

fn surname_word(word: &str) -> bool {
    word.chars().all(|c| {
        !c.is_numeric()
            && (text::alphanumeric(c) || is_combining_mark(c) || matches!(c, '\'' | '-'))
    }) && word.chars().filter(|&c| text::alphanumeric(c)).count() >= 2
}

fn ascii_spelling(recorded: &str, word: &str) -> bool {
    recorded.is_ascii()
        && !word.is_ascii()
        && (word
            .nfd()
            .filter(|&c| !is_combining_mark(c))
            .eq(recorded.chars())
            || word
                .replace('ä', "ae")
                .replace('ö', "oe")
                .replace('ü', "ue")
                == recorded)
}

fn without_suffix<'a>(parts: &[&'a str]) -> Vec<&'a str> {
    let mut parts = parts.to_vec();
    if parts.last().is_some_and(|part| {
        matches!(
            casefold(part).trim_end_matches('.'),
            "jr" | "sr" | "ii" | "iii" | "iv" | "v"
        )
    }) {
        parts.pop();
    }
    parts
}

struct Recipient {
    surname: String,
    parts: Vec<String>,
    expected: Option<&'static str>,
    allow_prefix: bool,
}

impl Recipient {
    fn from_record(record: &Value) -> Option<Self> {
        let salutation = &record["salutation"];
        if salutation["verified"] != true {
            return None;
        }
        let raw = &salutation["title"];
        let expected = if raw.is_null()
            || raw
                .as_str()
                .is_some_and(|v| v.trim_matches(text::whitespace).is_empty())
        {
            None
        } else {
            Some(title(&casefold(
                raw.as_str()?.trim_matches(text::whitespace),
            ))?)
        };
        let name = normalize(s(&record["name"]));
        let mut fields: Vec<Vec<_>> = name
            .split(',')
            .map(|field| {
                field
                    .split(text::whitespace)
                    .filter(|w| !w.is_empty())
                    .collect()
            })
            .collect();
        if fields.len() > 1 && without_suffix(fields.last()?).is_empty() {
            fields.pop();
        }
        let parts = match fields.as_slice() {
            [name] => without_suffix(name),
            [family, given] if !family.is_empty() && !given.is_empty() => {
                let mut parts = given.clone();
                parts.extend(without_suffix(family));
                parts
            }
            _ => return None,
        };
        let surname = *parts.last()?;
        if parts.len() < 2 || !surname_word(surname) {
            return None;
        }
        Some(Self {
            surname: surname.into(),
            parts: parts.iter().map(|part| casefold(part)).collect(),
            expected,
            allow_prefix: fields.len() == 1,
        })
    }

    fn matches(&self, name: &[&str], titled: bool) -> bool {
        let Some(&last) = name.last() else {
            return false;
        };
        let parts = &self.parts;
        let surname = parts[parts.len() - 1].as_str();
        let suffix = |end: usize| end >= name.len() && parts[end - name.len()..end] == *name;
        // Without an explicit "Surname, Given" order the family may come first.
        if titled
            && self.allow_prefix
            && parts.len() >= name.len()
            && parts[..name.len()] == *name
            && name
                .iter()
                .all(|w| w.chars().count() > 1 && !w.contains('.'))
        {
            return true;
        }
        if name.len() > 1
            && name.len() <= parts.len()
            && last == surname
            && name[..name.len() - 1].iter().zip(parts).all(|(w, p)| {
                let initial = w.strip_suffix('.').unwrap_or(w);
                initial.chars().count() == 1 && p.starts_with(initial)
            })
        {
            return true;
        }
        // A compound surname may be one word longer or shorter in the letter.
        suffix(parts.len())
            || name == [parts[0].as_str(), surname]
            || (name.len() == 1 && ascii_spelling(surname, last))
            || (name.len() == 2 && name[0] == surname && surname_word(last))
            || (parts.len() > name.len() + 1
                && suffix(parts.len() - 1)
                && last.chars().count() > 1
                && !last.contains('.')
                && !matches!(
                    last,
                    "van" | "der" | "de" | "von" | "di" | "da" | "la" | "del"
                ))
    }
}

pub(super) fn check(line: &str, packet: &Value, tables: &Value) -> Result<()> {
    let people = registry::people(tables)?;
    let mut recipients = Vec::new();
    let mut addressed = BTreeSet::new();
    for raw in array(&packet["to"]).iter().chain(array(&packet["cc"])) {
        let address = registry::email(raw)?;
        let Some(person) = people
            .iter()
            .find(|p| array(&p["emails"]).iter().any(|a| a == &address))
        else {
            continue;
        };
        // Retain the first addressed record, even when it is unverified.
        if !addressed.insert(s(&person["id"])) {
            continue;
        }
        let records = array(&person["records"]);
        // Prefer the addressed row, then the first verified alias.
        if let Some(recipient) = records
            .iter()
            .find(|r| registry::address(&r["email"]) == address)
            .or_else(|| records.iter().find(|r| r["salutation"]["verified"] == true))
            .and_then(Recipient::from_record)
        {
            recipients.push(recipient);
        }
    }
    let line = casefold(&normalize(line))
        .replace([',', '&'], " , ")
        .replace([';', ':'], " ; ");
    let mut name = Vec::new();
    let mut explicit = None;
    let mut plural = None;
    let mut matches = Vec::new();
    for word in line
        .split(text::whitespace)
        .filter(|w| !w.is_empty())
        .chain([","])
    {
        let next_plural = plural_title(word);
        let next_title = next_plural.or_else(|| title(word));
        if !matches!(word, "dear" | "and" | "," | ";") && next_title.is_none() {
            name.push(word);
            continue;
        }
        if !name.is_empty() {
            let parts = without_suffix(&name);
            let titled = explicit.is_some() || plural.is_some();
            let candidates: Vec<_> = recipients
                .iter()
                .enumerate()
                .filter_map(|(i, r)| r.matches(&parts, titled).then_some(i))
                .collect();
            // An independent full name ends a plural list. A compound surname
            // in the titled group keeps its title.
            if plural.is_some()
                && explicit.is_none()
                && parts.len() > 1
                && candidates.iter().all(|&i| {
                    recipients[i].parts[0] == parts[0] && recipients[i].expected != plural
                })
            {
                plural = None;
            }
            if !candidates.is_empty() {
                matches.push((candidates, explicit.or(plural)));
            }
            name.clear();
            explicit = None;
        }
        if next_title.is_some() || matches!(word, "dear" | ";") {
            explicit = next_title;
            plural = next_plural;
        }
    }
    // Reserve unambiguous names first, then prefer a matching title.
    matches.sort_by_key(|(candidates, _)| candidates.len());
    let mut seen = vec![false; recipients.len()];
    let mut wrong = vec![false; recipients.len()];
    for (candidates, actual) in matches {
        let i = candidates
            .iter()
            .copied()
            .find(|&i| !seen[i] && recipients[i].expected == actual)
            .or_else(|| candidates.iter().copied().find(|&i| !seen[i]))
            .unwrap_or(candidates[0]);
        seen[i] = true;
        wrong[i] |= actual != recipients[i].expected;
    }
    for (i, person) in recipients.iter().enumerate() {
        if wrong[i] || (person.expected.is_some() && !seen[i]) {
            if recipients
                .iter()
                .enumerate()
                .any(|(j, other)| i != j && other.parts.last() == person.parts.last())
            {
                return Err(Error::new(format!(
                    "First-contact greeting is missing {} {}",
                    person.expected.unwrap_or("an untitled"),
                    person.surname
                )));
            }
            return Err(Error::new(format!(
                "First-contact greeting title differs from the registry for {}",
                person.surname
            )));
        }
    }
    Ok(())
}
