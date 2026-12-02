//! Contents API's transform from Publications.register_note and
//! short_notes.service.{validate_catalog,register,catalog_note}. Only enrollment
//! changes; all existing publication/collaboration fields survive byte-for-byte
//! as values. Dates are checked against the host's explicit UTC day.
use super::{error, *};
use outreach_core::{array, s, validation::iso_day};
use std::collections::BTreeSet;

fn check(ok: bool, message: &str) -> StageResult<()> {
    if ok {
        Ok(())
    } else {
        Err(error("ValueError", message))
    }
}
fn exact(value: &Value, required: &[&str], optional: &[&str]) -> StageResult<()> {
    check(
        value.as_object().is_some_and(|o| {
            required.iter().all(|k| o.contains_key(*k))
                && o.keys()
                    .all(|k| required.contains(&k.as_str()) || optional.contains(&k.as_str()))
        }),
        "Unexpected or missing catalog fields",
    )
}
fn text(value: &Value) -> StageResult<()> {
    check(
        outreach_core::publication::nonempty_text(value),
        "Expected nonempty text",
    )
}
fn slug(value: &Value) -> StageResult<()> {
    check(
        value.as_str().is_some_and(|v| {
            !v.is_empty()
                && v.split('-').all(|p| {
                    !p.is_empty()
                        && p.bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                })
        }),
        "Expected a stable lowercase problem/note ID",
    )
}
fn problems(value: &Value) -> StageResult<()> {
    let values = value
        .as_array()
        .ok_or_else(|| error("ValueError", "Expected distinct explicit problem IDs"))?;
    let mut seen = BTreeSet::new();
    for value in values {
        slug(value)?;
        check(
            seen.insert(s(value)),
            "Expected distinct explicit problem IDs",
        )?;
    }
    Ok(())
}
fn https(value: &Value) -> StageResult<(&str, &str)> {
    outreach_core::publication::validate_https_url(value)
        .map_err(|e| error("ValueError", &e.to_string()))?;
    let raw = s(value);
    let rest = raw
        .split_once("://")
        .ok_or_else(|| error("ValueError", "Invalid public HTTPS URL"))?
        .1;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    Ok((&rest[..end], &rest[end..]))
}
fn date(value: &Value, today: i64) -> StageResult<()> {
    check(
        iso_day(s(value)).is_some_and(|d| d <= today),
        "A public paper cannot have a future publication date",
    )
}
fn metadata(value: &Value) -> StageResult<()> {
    outreach_core::publication::validate_metadata(value)
        .map_err(|e| error("ValueError", &e.to_string()))?;
    Ok(())
}
fn identity(value: &Value) -> StageResult<String> {
    let (host, tail) = https(value)?;
    let hostname = if let Some(bracketed) = host.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or("")
    } else {
        host.split(':').next().unwrap_or("")
    };
    let path = tail.split(['?', '#']).next().unwrap_or("");
    if ["doi.org", "dx.doi.org"]
        .iter()
        .any(|h| hostname.eq_ignore_ascii_case(h))
    {
        let path = percent_decode(path)?;
        let doi = outreach_core::publication::python_lower(path.trim_start_matches('/'));
        let re = regex::Regex::new(r#"^10\.\d{4,9}/[^\s<>"?#]+$"#).expect("constant regex");
        check(re.is_match(&doi), "Invalid DOI identifier")?;
        let arxiv = regex::Regex::new(r"^10\.48550/arxiv\.(\d{4}\.\d{4,5})(?:v\d+)?$")
            .expect("constant regex");
        return Ok(arxiv
            .captures(&doi)
            .map_or_else(|| format!("doi:{doi}"), |c| format!("arxiv:{}", &c[1])));
    }
    if ["arxiv.org", "www.arxiv.org"]
        .iter()
        .any(|h| hostname.eq_ignore_ascii_case(h))
    {
        let re = regex::Regex::new(r"^/(?:abs|html|pdf)/(\d{4}\.\d{4,5}|[a-z-]+(?:\.[A-Z]{2})?/\d{7})(?:v\d+)?(?:\.pdf)?/?$").expect("constant regex");
        if let Some(c) = re.captures(path) {
            return Ok(format!("arxiv:{}", &c[1]));
        }
    }
    Ok(format!(
        "url:https://{}{}",
        outreach_core::publication::python_lower(host),
        tail.split('#').next().unwrap_or("")
    ))
}
fn percent_decode(value: &str) -> StageResult<String> {
    let mut bytes = Vec::new();
    let mut rest = value.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        if b == b'%' {
            let hex = tail
                .get(..2)
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|b| u8::from_str_radix(b, 16).ok())
                .ok_or_else(|| error("ValueError", "Invalid URL escape"))?;
            bytes.push(hex);
            rest = &tail[2..];
        } else {
            bytes.push(b);
            rest = tail;
        }
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}
fn validate(catalog: &Value, today: i64) -> StageResult<()> {
    exact(
        catalog,
        &["schema_version", "publications", "collaborations", "notes"],
        &[],
    )?;
    check(
        catalog["schema_version"] == "research-publication.v1",
        "Unsupported publication catalog",
    )?;
    let mut ids = BTreeSet::new();
    let mut identities = BTreeSet::new();
    for kind in ["publications", "collaborations"] {
        let items = catalog[kind]
            .as_array()
            .ok_or_else(|| error("ValueError", "Feed entries must be arrays"))?;
        for item in items {
            slug(&item["id"])?;
            problems(&item["problem_ids"])?;
            if kind == "publications" {
                exact(
                    item,
                    &[
                        "id",
                        "problem_ids",
                        "topic",
                        "title",
                        "authors",
                        "date",
                        "url",
                        "venue",
                        "status",
                        "summary",
                        "evidence_url",
                    ],
                    &[],
                )?;
                for key in ["topic", "title", "authors", "venue", "summary"] {
                    text(&item[key])?;
                }
                date(&item["date"], today)?;
                check(
                    ["preprint", "accepted", "published"].contains(&s(&item["status"])),
                    "Invalid publication status",
                )?;
                check(
                    identities.insert(identity(&item["url"])?),
                    "Duplicate publication URL",
                )?;
            } else {
                exact(
                    item,
                    &[
                        "id",
                        "problem_ids",
                        "topic",
                        "status",
                        "people",
                        "evidence_url",
                    ],
                    &["summary", "date"],
                )?;
                text(&item["topic"])?;
                check(
                    ["confirmed_active", "research_exchange"].contains(&s(&item["status"]))
                        && !array(&item["people"]).is_empty()
                        && !array(&item["problem_ids"]).is_empty(),
                    "Invalid selected public research relationship",
                )?;
                for person in array(&item["people"]) {
                    exact(person, &["name", "institution"], &[])?;
                    text(&person["name"])?;
                    text(&person["institution"])?;
                }
                if let Some(summary) = item.get("summary") {
                    text(summary)?;
                    check(
                        s(summary).chars().count() <= 280,
                        "Keep the public research update brief",
                    )?;
                }
                if let Some(day) = item.get("date") {
                    date(day, today)?;
                }
            }
            https(&item["evidence_url"])?;
            check(ids.insert(s(&item["id"])), "Duplicate public identity")?;
        }
    }
    let notes = catalog["notes"]
        .as_array()
        .ok_or_else(|| error("ValueError", "Managed notes must be a list"))?;
    for note in notes {
        exact(
            note,
            &["id", "problem_ids", "paused"],
            &["project_id", "next_problem_ids"],
        )?;
        slug(&note["id"])?;
        problems(&note["problem_ids"])?;
        check(
            !array(&note["problem_ids"]).is_empty()
                && note["paused"].is_boolean()
                && ids.insert(s(&note["id"])),
            "Managed note IDs must be distinct, with explicit problems and pause state",
        )?;
        if let Some(next) = note.get("next_problem_ids") {
            problems(next)?;
            check(
                !array(next).is_empty() && !outreach_canon::python_eq(next, &note["problem_ids"]),
                "Pending note problem links must be nonempty and differ from current links",
            )?;
        }
        if let Some(project) = note.get("project_id") {
            slug(project)?;
        }
    }
    Ok(())
}
pub(super) fn register(catalog: &Value, note: &Value, today: i64) -> StageResult<Value> {
    metadata(note)?;
    validate(catalog, today)?;
    let mut updated = catalog.clone();
    let notes = updated["notes"]
        .as_array_mut()
        .ok_or_else(|| error("ValueError", "Managed notes must be a list"))?;
    if let Some(previous) = notes.iter().find(|n| n["id"] == note["id"]) {
        check(
            previous["problem_ids"] == note["problem_ids"]
                || previous["next_problem_ids"] == note["problem_ids"],
            "Existing note problem links differ; review the catalog change explicitly",
        )?;
        check(
            previous["paused"] != true,
            "This note is paused in the publication catalog",
        )?;
    } else {
        notes.push(object([
            ("id", note["id"].clone()),
            ("problem_ids", note["problem_ids"].clone()),
            ("paused", false.into()),
        ]));
        notes.sort_by(|a, b| s(&a["id"]).cmp(s(&b["id"])));
        validate(&updated, today)?;
    }
    Ok(updated)
}
