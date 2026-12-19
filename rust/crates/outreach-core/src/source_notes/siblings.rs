//! Read-only prompt context. Neither a reservation nor a reconciliation decision.
use crate::{array, gates::field_ids, object, s, string};
use outreach_canon::{Error, Result, Value};
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

pub const SCHEMA: &str = "outreach.sibling-inventory.v1";
const LIMIT: usize = 24;

// Match whole identifiers in posing-source fields only. Declaration namespaces,
// slug prefixes, contact records and references in prose are not paper keys.
fn coordinate(raw: &str) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    static ARXIV: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:arxiv:\s*|https?://(?:www\.)?arxiv\.org/(?:abs|pdf)/)?([0-9]{4}\.[0-9]{4,5}|[a-z][a-z.-]*/[0-9]{7})(?:v[1-9][0-9]*)?(?:\.pdf)?$").unwrap()
    });
    static DOI: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:doi:\s*|https?://(?:dx\.)?doi\.org/)?(10\.[0-9]{4,9}/\S+)$").unwrap()
    });
    let raw = raw.trim().to_ascii_lowercase();
    let raw = if raw.starts_with("https://") || raw.starts_with("http://") {
        raw.split(['?', '#']).next()?
    } else {
        &raw
    };
    if let Some(m) = ARXIV.captures(raw) {
        return Some(format!("arxiv:{}", &m[1]));
    }
    let doi = DOI.captures(raw)?;
    if let Some(id) = doi[1].strip_prefix("10.48550/arxiv.")
        && let Some(m) = ARXIV.captures(id)
    {
        return Some(format!("arxiv:{}", &m[1]));
    }
    Some(format!("doi:{}", &doi[1]))
}

fn keys(row: &Value, sources: &Value) -> BTreeSet<String> {
    let i = &row["inputs"];
    let mut keys = BTreeSet::new();
    fn collect(keys: &mut BTreeSet<String>, record: &Value) {
        for source in [record, &record["source"], &record["posing_source"]] {
            if source.is_null() {
                continue;
            }
            if let Some(key) = coordinate(s(source)) {
                keys.insert(key);
            }
            for field in [
                "arxiv",
                "arxiv_id",
                "source_arxiv",
                "doi",
                "source_doi",
                "posing_source_url",
                "source_url",
                "url",
            ] {
                if let Some(key) = coordinate(s(&source[field])) {
                    keys.insert(key);
                }
            }
            for field in ["paper_id", "posing_source_id"] {
                if let Some(id) = source[field].as_str().filter(|id| !id.trim().is_empty()) {
                    keys.insert(format!("{field}:{id}"));
                }
            }
        }
    }
    for item in [
        i,
        &i["result"],
        &i["pipeline"],
        &i["problem"],
        &i["result_problem"],
        &i["upstream"],
    ] {
        collect(&mut keys, item);
    }
    if keys.is_empty() {
        for item in array(&sources[result_id(row)]) {
            collect(&mut keys, item);
        }
    }
    keys
}

fn result_id(row: &Value) -> &str {
    let i = &row["inputs"];
    [
        &i["pipeline"]["result_id"],
        &i["result_id"],
        &i["result"]["id"],
        &i["sent_revision_result_id"],
        &i["problem_id"],
        &i["problem"]["id"],
        &i["id"],
    ]
    .into_iter()
    .filter_map(Value::as_str)
    .find(|v| !v.is_empty())
    .or_else(|| s(&row["owner"]).strip_prefix("result-"))
    .or_else(|| match array(&i["problem_ids"]) {
        [only] => only.as_str(),
        _ => None,
    })
    .unwrap_or_default()
}

fn lineage<'a>(rows: &'a [Value], current: &'a Value) -> BTreeSet<&'a str> {
    let mut edges: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut pending = vec![s(&current["id"])];
    let rid = result_id(current);
    let notes: BTreeSet<_> = rows
        .iter()
        .filter(|r| r["kind"] == "shortnote")
        .map(|r| s(&r["id"]))
        .collect();
    for row in rows {
        let id = s(&row["id"]);
        if !rid.is_empty() && result_id(row) == rid {
            pending.push(id);
        }
        for link in array(&row["parents"])
            .iter()
            .chain([&row["continuation_id"]])
        {
            if let Some(other) = link.as_str().filter(|v| notes.contains(v)) {
                // A publication can refer to multiple notes. It is a child,
                // never an ancestor through which two note lines are joined.
                if row["kind"] == "shortnote" {
                    edges.entry(id).or_default().push(other);
                }
                edges.entry(other).or_default().push(id);
            }
        }
    }
    let mut seen = BTreeSet::new();
    while let Some(id) = pending.pop() {
        if seen.insert(id)
            && let Some(next) = edges.remove(id)
        {
            pending.extend(next);
        }
    }
    seen
}

pub fn resolve(input: &Value) -> Result<Value> {
    let rows = array(&input["tasks"]);
    let current = rows
        .iter()
        .find(|r| r["id"] == input["task_id"] && r["kind"] == "shortnote")
        .ok_or_else(|| Error::new("Missing inventory task"))?;
    let own = lineage(rows, current);
    let source = keys(current, &input["sources"]);
    let i = &current["inputs"];
    let mut ids = field_ids(&[
        i,
        &i["pipeline"],
        &i["result"],
        &i["problem"],
        &i["result_problem"],
    ]);
    if !result_id(current).is_empty() {
        ids.insert(result_id(current).to_owned());
    }
    let mut siblings = BTreeSet::new();
    for row in rows {
        if row["kind"] == "shortnote"
            && row["state"] != "superseded"
            && !own.contains(s(&row["id"]))
            && !source.is_empty()
            && !source.is_disjoint(&keys(row, &input["sources"]))
        {
            siblings.insert(s(&row["id"]));
            if !result_id(row).is_empty() {
                ids.insert(result_id(row).to_owned());
            }
            ids.extend(
                array(&row["reviewed"])
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned),
            );
        }
    }
    let mut entries = Vec::new();
    for row in rows {
        let id = s(&row["id"]);
        if own.contains(id) || row["state"] == "superseded" {
            continue;
        }
        let rid = result_id(row);
        let sibling = siblings.contains(id) || (row["kind"] == "shortnote" && ids.contains(rid));
        let publication = &row["publication"];
        let delivery = &row["delivery"];
        let mut published = BTreeSet::new();
        if delivery["phase"] == "delivered" {
            published = field_ids(&[&delivery["origin"], &delivery["record"]]);
            if published.is_empty() {
                published = field_ids(&[publication]);
            }
        }
        if matches!(s(&publication["phase"]), "published" | "delivered") {
            published.extend(field_ids(&[publication]));
        }
        let mut covered = published.clone();
        covered.extend(
            array(&row["reviewed"])
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned),
        );
        if !siblings.contains(id) {
            covered.retain(|p| ids.contains(p));
        }
        if !sibling && covered.is_empty() {
            continue;
        }
        let mut entry = object([
            (
                "task_id_prefix",
                string(id.chars().take(20).collect::<String>()),
            ),
            ("result_id", string(rid)),
            ("state", row["state"].clone()),
        ]);
        if !covered.is_empty() {
            entry["problem_ids"] = Value::Array(covered.iter().map(string).collect());
            if !covered.is_disjoint(&published) {
                entry["published"] = true.into();
                entry["note_id"] =
                    crate::fallback(&[&delivery["work_id"], &publication["note_id"]]).clone();
            }
        }
        let priority = if !covered.is_empty() {
            0
        } else if matches!(
            s(&row["state"]),
            "awaiting-review"
                | "revising"
                | "round-complete"
                | "approved"
                | "handoff-ready"
                | "verified"
                | "bounced"
        ) {
            1
        } else if row["state"] == "queued" {
            3
        } else {
            2
        };
        entries.push(((priority, rid, id), entry));
    }
    entries.sort_by_key(|(key, _)| *key);
    let omitted = entries.len().saturating_sub(LIMIT);
    Ok(object([
        (
            "scope",
            string(if source.is_empty() {
                "input IDs only"
            } else {
                "same source and input IDs"
            }),
        ),
        (
            "entries",
            Value::Array(entries.into_iter().take(LIMIT).map(|(_, e)| e).collect()),
        ),
        ("omitted", omitted.into()),
    ]))
}
