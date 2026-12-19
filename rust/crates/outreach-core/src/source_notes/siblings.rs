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
        Regex::new(concat!(
            r"^(?:arxiv:\s*|(?:https?://)?(?:(?:www|export)\.)?arxiv\.org/(?:abs|pdf)/)?",
            r"([0-9]{4}\.[0-9]{4,5}|[a-z][a-z.-]*/[0-9]{7})(?:v[1-9][0-9]*)?",
            r"(?:\.pdf)?/?(?:\s+\[[a-z][a-z.-]*\])?$",
        ))
        .unwrap()
    });
    static DOI: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:doi:\s*|https?://(?:dx\.)?doi\.org/)?(10\.[0-9]{4,9}/\S+)$").unwrap()
    });
    let raw = raw.trim().to_ascii_lowercase();
    let raw = if [
        "https://",
        "http://",
        "arxiv.org/",
        "www.arxiv.org/",
        "export.arxiv.org/",
    ]
    .iter()
    .any(|prefix| raw.starts_with(prefix))
    {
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
                    if field == "paper_id" {
                        keys.insert(format!("paper_id:{}", id.trim().to_lowercase()));
                    } else {
                        keys.insert(format!("{field}:{id}"));
                    }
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
    let mut parents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut own = BTreeSet::new();
    let rid = result_id(current);
    let notes: BTreeSet<_> = rows
        .iter()
        .filter(|r| r["kind"] == "shortnote")
        .map(|r| s(&r["id"]))
        .collect();
    for row in rows {
        let id = s(&row["id"]);
        if !rid.is_empty() && result_id(row) == rid {
            own.insert(id);
        }
        for link in array(&row["parents"]) {
            if let Some(parent) = link.as_str().filter(|v| notes.contains(v)) {
                parents.entry(id).or_default().push(parent);
                children.entry(parent).or_default().push(id);
            }
        }
        if row["kind"] == "shortnote"
            && let Some(child) = row["continuation_id"]
                .as_str()
                .filter(|v| notes.contains(v))
        {
            parents.entry(child).or_default().push(id);
            children.entry(id).or_default().push(child);
        }
    }
    // As in covering_note, walk each direction independently. Sharing an
    // ancestor or a multi-source descendant does not join two note lines.
    for mut edges in [parents, children] {
        let mut pending = vec![s(&current["id"])];
        while let Some(id) = pending.pop() {
            own.insert(id);
            if let Some(next) = edges.remove(id) {
                pending.extend(next);
            }
        }
    }
    own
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
    let mut own_ids = field_ids(&[
        i,
        &i["pipeline"],
        &i["result"],
        &i["problem"],
        &i["result_problem"],
    ]);
    for id in [result_id(current), s(&i["sent_revision_result_id"])] {
        if !id.is_empty() {
            own_ids.insert(id.to_owned());
        }
    }
    let mut ids = own_ids.clone();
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
        covered.retain(|p| !own_ids.contains(p) && (siblings.contains(id) || ids.contains(p)));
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
            ("replaceable", (row["replaceable"] == true).into()),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn note(id: &str, parents: &[&str]) -> Value {
        object([
            ("id", string(id)),
            ("kind", "shortnote".into()),
            ("state", "queued".into()),
            (
                "parents",
                Value::Array(parents.iter().copied().map(string).collect()),
            ),
            (
                "inputs",
                object([("result_id", string(id)), ("paper_id", "fixture".into())]),
            ),
        ])
    }

    fn inventory(current: &str, rows: Vec<Value>) -> Result<Value> {
        resolve(&object([
            ("task_id", string(current)),
            ("tasks", Value::Array(rows)),
        ]))
    }

    #[test]
    fn lineage_does_not_turn_at_a_parent_or_child() -> Result<()> {
        let mut x = note("X", &[]);
        x["continuation_id"] = "uplift".into();
        let mut y = note("Y", &[]);
        y["state"] = "awaiting-review".into();
        let rows = vec![
            x,
            y,
            note("R", &["X", "Y"]),
            note("uplift", &["X"]),
            note("next", &["uplift"]),
            note("last", &["next"]),
        ];
        let uplift = inventory("uplift", rows.clone())?;
        let ids = |v: &Value| {
            array(&v["entries"])
                .iter()
                .map(|e| e["result_id"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&uplift), ["Y", "R"]);
        assert_eq!(ids(&inventory("X", rows)?), ["Y"]);
        Ok(())
    }

    #[test]
    fn merge_keeps_its_own_problems_even_when_covered() -> Result<()> {
        let mut merge = note("merge", &["H"]);
        merge["inputs"] = object([
            ("sent_revision_result_id", "P".into()),
            ("problem_ids", Value::Array(vec!["P".into(), "P2".into()])),
            ("paper_id", "fixture".into()),
        ]);
        let mut other = note("C", &[]);
        other["inputs"]["result_id"] = "Q".into();
        other["state"] = "handoff-ready".into();
        other["reviewed"] = Value::Array(vec!["P".into(), "P2".into(), "Q".into()]);
        let mut public = note("published", &[]);
        public["kind"] = "mathesis".into();
        public["publication"] = object([
            ("phase", "published".into()),
            ("problem_ids", other["reviewed"].clone()),
        ]);
        let inv = inventory("merge", vec![merge, note("H", &[]), other, public])?;
        assert_eq!(array(&inv["entries"]).len(), 2);
        for entry in array(&inv["entries"]) {
            assert_eq!(entry["problem_ids"], Value::Array(vec!["Q".into()]));
        }
        Ok(())
    }

    #[test]
    fn normalize_whole_paper_keys() {
        for raw in [
            "arXiv:2601.00001 [math.CO]",
            "https://arxiv.org/abs/2601.00001/",
            "arxiv.org/abs/2601.00001v2",
            "https://export.arxiv.org/pdf/2601.00001.pdf#page=2",
            "export.arxiv.org/abs/2601.00001?fixture=1",
            "doi:10.48550/arXiv.2601.00001",
        ] {
            assert_eq!(
                coordinate(raw).as_deref(),
                Some("arxiv:2601.00001"),
                "{raw}"
            );
        }
        assert_eq!(coordinate("see arXiv:2601.00001 [math.CO]"), None);
        assert_eq!(
            coordinate("https://example.invalid/arxiv.org/abs/2601.00001"),
            None
        );
        let mut other = note("other", &[]);
        other["inputs"]["paper_id"] = " FiXtUrE ".into();
        assert_eq!(
            keys(&note("mine", &[]), &Value::Null),
            keys(&other, &Value::Null)
        );
    }

    #[test]
    fn cap_counts_only_eligible_entries_and_keeps_coverage_first() -> Result<()> {
        let mut rows: Vec<_> = (0..27)
            .rev()
            .map(|n| note(&format!("n{n:02}"), &[]))
            .collect();
        rows.push(note("mine", &[]));
        rows.push(note("child", &["mine"]));
        let mut covered = note("z", &[]);
        covered["state"] = "verified".into();
        covered["reviewed"] = Value::Array(vec!["z".into()]);
        rows.push(covered);
        let inv = inventory("mine", rows)?;
        let entries = array(&inv["entries"]);
        assert_eq!(entries.len(), 24);
        assert_eq!(inv["omitted"], 4);
        assert_eq!(entries[0]["result_id"], "z");
        assert_eq!(entries[23]["result_id"], "n22");
        Ok(())
    }
}
