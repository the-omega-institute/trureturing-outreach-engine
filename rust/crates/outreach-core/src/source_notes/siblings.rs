//! Read-only prompt context. Neither a reservation nor a reconciliation decision.
use crate::{array, gates::field_ids, object, s, string};
use outreach_canon::{Error, Result, Value};
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

mod evidence;
mod lines;

pub const SCHEMA: &str = "outreach.sibling-inventory.v1";
pub const REQUEST_SCHEMA: &str = "outreach.shortnote-siblings.v1";
pub const PROMPT_SCHEMA: &str = "outreach.sibling-inventory-prompt.v1";
pub const CITATION_INSTRUCTION: &str = "A published entry is our own earlier public note on the same source; when this note uses, extends or re-proves any of its results, cite it in the bibliography at the point of use by its exact title, version and date, using the entry's doi or else its public url, and do not present those results as new.";

/// Dispatch context applies even to immutable requests carrying older wording.
pub fn prompt(inventory: &Value, original_scope: &Value) -> Result<String> {
    let scope = original_scope
        .as_str()
        .unwrap_or_else(|| s(&inventory["scope"]));
    let rule = if matches!(
        scope,
        "same source and input IDs" | "derived source and input IDs"
    ) {
        CITATION_INSTRUCTION
    } else if inventory["offloaded"] == true && scope.is_empty() {
        "Read the offloaded inventory's scope. For 'same source and input IDs' or 'derived source and input IDs', apply the published-entry citation rule below."
    } else {
        "This inventory does not establish a shared source. Use public published links for entries you cite; the general attribution requirements still apply."
    };
    let deferred = if inventory["offloaded"] == true && scope.is_empty() {
        format!("\n{CITATION_INSTRUCTION}")
    } else {
        String::new()
    };
    Ok(format!(
        "\nCOORDINATOR-RESOLVED SIBLING INVENTORY (read-only ledger snapshot; request remains immutable):\n{}\nCURRENT SIBLING CITATION RULE (replaces only older sibling-citation wording; general attribution requirements still apply):\n{rule}{deferred}\nIf scope is not 'same source and input IDs' or omitted > 0, treat unlisted same-source problems as owned by another note. This includes 'derived source and input IDs', 'input IDs only' and 'unavailable'.\n",
        outreach_canon::canonical(inventory)?
    ))
}
const LIMIT: usize = 24;
const REQUEST_LIMIT: usize = 30;
const REQUEST_PROBLEM_LIMIT: usize = 20;

pub(crate) fn started_owners<'a>(current: &Value, rows: &'a [Value]) -> BTreeMap<&'a str, &'a str> {
    let own = own_problem_ids(current);
    rows.iter()
        .filter(|row| {
            row["kind"] == "shortnote"
                && row["id"] != current["id"]
                && match s(&row["state"]) {
                    "awaiting-review" | "approved" | "bounced" | "revising" | "round-complete"
                    | "handoff-ready" | "verified" | "awaiting-user" | "decision-recorded" => true,
                    "held" => row["data"]["result"]["outcome"] == "completed",
                    _ => false,
                }
        })
        .filter_map(|row| {
            let id = s(&row["request"]["inputs"]["pipeline"]["result_id"]);
            (!id.is_empty() && !own.contains(id))
                .then_some((id, s(&row["data"]["result"]["headline"])))
        })
        .collect()
}

fn request_problems(row: &Value) -> BTreeSet<&str> {
    let inputs = &row["request"]["inputs"];
    [
        &inputs["problem_ids"],
        &inputs["pipeline"]["problem_ids"],
        &inputs["result"]["problem_ids"],
        &row["data"]["shortnote_problem_ids"],
        &row["reviewed"],
    ]
    .into_iter()
    .flat_map(array)
    .filter_map(Value::as_str)
    .filter(|id| !id.is_empty())
    .collect()
}

pub fn request_notes(input: &Value) -> Value {
    let rows = array(&input["tasks"]);
    let current = &input["task"];
    let own = lineage(rows, current);
    let mut ids = request_problems(current);
    ids.insert(result_id(current));
    // Continuations carry previous artifacts, so use the parent's preserved
    // problem IDs even when the original upstream request named only one ID.
    for row in rows {
        if array(&current["parents"]).contains(&row["id"]) {
            ids.extend(request_problems(row));
        }
    }
    let mut candidates = Vec::new();
    for (arrival, row) in rows.iter().enumerate() {
        let rid = result_id(row);
        if row["kind"] != "shortnote"
            || row["state"] == "superseded"
            || own.contains(s(&row["id"]))
            || rid.is_empty()
        {
            continue;
        }
        let problems = request_problems(row);
        if ids.contains(rid) || !ids.is_disjoint(&problems) {
            candidates.push((
                row["updated"].as_f64().unwrap_or_default(),
                arrival,
                row,
                rid,
                problems,
            ));
        }
    }
    candidates.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let mut seen = BTreeSet::new();
    Value::Array(
        candidates
            .into_iter()
            .filter(|(_, _, _, rid, _)| seen.insert(*rid))
            .take(REQUEST_LIMIT)
            .map(|(_, _, row, rid, problems)| {
                object([
                    ("result_id", string(rid)),
                    ("state", row["state"].clone()),
                    (
                        "problem_ids",
                        Value::Array(
                            problems
                                .into_iter()
                                .take(REQUEST_PROBLEM_LIMIT)
                                .map(string)
                                .collect(),
                        ),
                    ),
                    (
                        "headline",
                        string(
                            s(&row["data"]["result"]["headline"])
                                .chars()
                                .take(200)
                                .collect::<String>(),
                        ),
                    ),
                ])
            })
            .collect(),
    )
}

// Explicit posing-source fields accept whole identifiers only. Prose fallback
// has a separate, restricted ledger-evidence contract in evidence.rs.
fn coordinate(raw: &str) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    static ARXIV: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"^(?:arxiv:\s*|(?:https?://)?(?:(?:www|export)\.)?arxiv\.org/(?:abs|pdf|html)/)?",
            r"([0-9]{4}\.[0-9]{4,5}|[a-z][a-z.-]*/[0-9]{7})(?:v[1-9][0-9]*)?",
            r"(?:\.pdf)?/?(?:\s+\[[a-z][a-z.-]*\])?$",
        ))
        .unwrap()
    });
    static DOI: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:doi:\s*|(?:https?://)?(?:dx\.)?doi\.org/)?(10\.[0-9]{4,9}/\S+)$").unwrap()
    });
    static OEIS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:(?:https?://)?(?:www\.)?oeis\.org/)?(a[0-9]{6})/?$").unwrap()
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
    if let Some(m) = OEIS.captures(raw) {
        return Some(format!("oeis:{}", m[1].to_ascii_uppercase()));
    }
    let doi = DOI.captures(raw)?;
    if let Some(id) = doi[1].strip_prefix("10.48550/arxiv.")
        && let Some(m) = ARXIV.captures(id)
    {
        return Some(format!("arxiv:{}", &m[1]));
    }
    Some(format!("doi:{}", &doi[1]))
}

fn source_coordinate(raw: &str) -> Option<String> {
    coordinate(raw).filter(|key| !key.starts_with("doi:10.5281/zenodo."))
}

fn request_keys(row: &Value, sources: &Value) -> BTreeSet<String> {
    let i = &row["request"]["inputs"];
    let mut keys = BTreeSet::new();
    fn collect(keys: &mut BTreeSet<String>, record: &Value) {
        for source in [record, &record["source"], &record["posing_source"]] {
            if source.is_null() {
                continue;
            }
            if let Some(key) = source_coordinate(s(source)) {
                keys.insert(key);
            }
            for field in [
                "arxiv",
                "arxiv_id",
                "source_arxiv",
                "oeis",
                "oeis_id",
                "doi",
                "source_doi",
                "posing_source_url",
                "source_url",
                "url",
            ] {
                if let Some(key) = source_coordinate(s(&source[field])) {
                    keys.insert(key);
                }
            }
            for field in ["paper_id", "posing_source_id"] {
                if let Some(id) = source[field].as_str().filter(|id| !id.trim().is_empty()) {
                    keys.insert(format!("{field}:{}", id.trim().to_lowercase()));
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
    let i = &row["request"]["inputs"];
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

pub(crate) fn own_problem_ids(row: &Value) -> BTreeSet<String> {
    let i = &row["request"]["inputs"];
    let mut ids = field_ids(&[
        i,
        &i["pipeline"],
        &i["result"],
        &i["problem"],
        &i["result_problem"],
        &i["result"]["problem"],
    ]);
    for id in [result_id(row), s(&i["sent_revision_result_id"])] {
        if !id.is_empty() {
            ids.insert(id.to_owned());
        }
    }
    ids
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
    for row in rows.iter().chain(std::iter::once(current)) {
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
            && let Some(child) = row["data"]["continuation_id"]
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

// A submission receipt alone can be private. Only the public readback and
// publication fields can supply a citable identifier, never the envelope.
fn public_id(record: &Value) -> Option<String> {
    if let Some(id) = record["id"]
        .as_str()
        .filter(|id| !id.trim().is_empty() && !id.contains("://"))
    {
        return Some(id.to_owned());
    }
    for key in ["version_doi", "doi", "concept_doi", "conceptdoi"] {
        let doi = s(&record[key]);
        if doi.starts_with("10.") && coordinate(doi).is_some() {
            return Some(format!("https://doi.org/{doi}"));
        }
    }
    let url = crate::prior_work_evidence::public_url(&record["url"], "");
    let authority = url.split_once("://")?.1.split('/').next()?;
    let host = authority
        .split(':')
        .next()?
        .trim_end_matches('.')
        .to_ascii_lowercase();
    (!url.contains(['?', '#', '\\'])
        && !authority.contains('%')
        && host != "github.com"
        && !host.ends_with(".github.com"))
    .then_some(url)
}

fn receipt_id(delivery: &Value) -> Option<String> {
    let publication = &delivery["publication"];
    if publication["public"] != true
        || delivery["version"].as_u64().unwrap_or(0) == 0
        || publication["version"] != delivery["version"]
        || publication
            .get("state")
            .is_some_and(|state| state != "published")
    {
        return None;
    }
    public_id(publication)
}

pub fn resolve(input: &Value) -> Result<Value> {
    let rows = array(&input["tasks"]);
    let current = rows
        .iter()
        .find(|r| r["id"] == input["task_id"] && r["kind"] == "shortnote")
        .ok_or_else(|| Error::new("Missing inventory task"))?;
    let drafts = super::Drafts::new(input);
    // Even a disposable duplicate cannot release a result owned by a live chain.
    // Check the entire ledger before filtering by source, lineage or display cap.
    let mut protected = BTreeSet::new();
    let mut requested = BTreeMap::new();
    for row in rows {
        if row["kind"] != "shortnote"
            || !drafts.active(row)
            || (row["minimal"] != true && drafts.disposable(row))
        {
            continue;
        }
        let inputs = &row["request"]["inputs"];
        let mut problems = field_ids(&[inputs, &inputs["pipeline"], &inputs["result"]]);
        let rid = result_id(row);
        if !rid.is_empty() {
            protected.insert(rid.to_owned());
            problems.remove(rid); // Already displayed as result_id.
        }
        if !problems.is_empty() {
            protected.extend(problems.iter().cloned());
            requested.insert(s(&row["id"]), problems);
        }
    }
    let own = lineage(rows, current);
    let sources = evidence::Sources::new(rows, &input["posing"]);
    let source = sources.keys(current);
    let own_ids = own_problem_ids(current);
    let lines = lines::Lines::new(rows, array(&input["skipped_tasks"]));
    let published_retired = lines.published_retired();
    let mut ids = own_ids.clone();
    let mut siblings = BTreeSet::new();
    for row in rows {
        if row["kind"] == "shortnote"
            && (row["state"] != "superseded" || published_retired.contains(s(&row["id"])))
            && !own.contains(s(&row["id"]))
            && !source.is_empty()
            && !source.is_disjoint(&sources.keys(row))
        {
            siblings.insert(s(&row["id"]));
            if !result_id(row).is_empty() {
                ids.insert(result_id(row).to_owned());
            }
            if let Some(problems) = requested.get(s(&row["id"])) {
                ids.extend(problems.iter().cloned());
            }
            ids.extend(
                array(&row["reviewed"])
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned),
            );
        }
    }
    let replaceable: BTreeMap<_, _> = rows
        .iter()
        .map(|row| {
            (
                s(&row["id"]),
                row["replaceable"] == true
                    && drafts.disposable(row)
                    && !protected.contains(result_id(row)),
            )
        })
        .collect();
    let mut entries = Vec::new();
    // Legacy inputs can supply a count of unknown lines; current projections
    // retain recoverable task IDs so omissions and the cap share line units.
    let unknown_lines = input["skipped"].as_u64().unwrap_or_default();
    let mut skipped: BTreeSet<_> = array(&input["skipped_tasks"])
        .iter()
        .map(|r| s(&r["id"]))
        .collect();
    for row in rows {
        let id = s(&row["id"]);
        if own.contains(id) || row["state"] == "superseded" {
            continue;
        }
        let rid = result_id(row);
        let sibling = siblings.contains(id) || (row["kind"] == "shortnote" && ids.contains(rid));
        let publication = &row["publication"];
        let delivery = &row["delivery"];
        let mut covered = BTreeSet::new();
        let mut public = None;
        if delivery["phase"] == "delivered" {
            covered = field_ids(&[&delivery["origin"], &delivery["record"]]);
            if covered.is_empty() {
                covered = field_ids(&[publication]);
            }
            public = public_id(&delivery["collected_paper"]).or_else(|| receipt_id(delivery));
        }
        if publication["phase"] == "published" {
            covered.extend(field_ids(&[publication]));
            public = public.or_else(|| public_id(publication));
        }
        let mut published = covered.clone();
        if public.is_none() {
            published.clear();
        }
        covered.extend(
            array(&row["reviewed"])
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned),
        );
        if let Some(problems) = requested.get(id) {
            covered.extend(problems.iter().cloned());
        }
        covered.retain(|p| !own_ids.contains(p) && (siblings.contains(id) || ids.contains(p)));
        if !sibling && covered.is_empty() {
            if row["minimal"] == true {
                skipped.insert(id);
            }
            continue;
        }
        let mut entry = object([
            ("state", row["state"].clone()),
            (
                "replaceable",
                (row["replaceable"] == true && drafts.disposable(row) && !protected.contains(rid))
                    .into(),
            ),
        ]);
        if sibling {
            entry["task_id_prefix"] = string(id.chars().take(20).collect::<String>());
            entry["result_id"] = string(rid);
        }
        if own_ids.contains(rid) {
            entry["own_problem"] = true.into();
        }
        if !covered.is_empty() {
            entry["problem_ids"] = Value::Array(covered.iter().map(string).collect());
            if let Some(public) = public.filter(|_| !covered.is_disjoint(&published)) {
                entry["published"] = true.into();
                entry["note_id"] = string(public);
                for (key, value) in
                    evidence::citation(publication, delivery, s(&input["mathesis_base_url"]))
                {
                    entry[key] = value;
                }
            }
        }
        entries.push((row, entry));
    }
    let (entries, omitted, skipped_lines) = lines.collapse(
        entries,
        &own,
        &own_ids,
        &replaceable,
        (&siblings, &ids),
        &skipped,
    );
    let omitted = unknown_lines.saturating_add(omitted);
    let skipped = unknown_lines.saturating_add(skipped_lines);
    let mut inventory = object([
        (
            "scope",
            string(if source.is_empty() {
                "input IDs only"
            } else if request_keys(current, &Value::Null).is_empty() {
                "derived source and input IDs"
            } else {
                "same source and input IDs"
            }),
        ),
        (
            "entries",
            Value::Array(entries.into_iter().take(LIMIT).collect()),
        ),
        ("omitted", omitted.into()),
    ]);
    if skipped > 0 {
        inventory["skipped"] = skipped.into();
    }
    Ok(inventory)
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
                "request",
                object([(
                    "inputs",
                    object([("result_id", string(id)), ("paper_id", "fixture".into())]),
                )]),
            ),
            ("data", object([])),
        ])
    }

    fn inventory(current: &str, rows: Vec<Value>) -> Result<Value> {
        resolve(&object([
            ("task_id", string(current)),
            ("tasks", Value::Array(rows)),
        ]))
    }

    #[test]
    // Forward-looking DOI evidence; the production ledger currently has none.
    fn pipeline_round_discovers_same_source_and_public_citation() -> Result<()> {
        let pipeline_note = |id: &str, parents: &[&str]| {
            let mut row = note(id, parents);
            row["request"]["inputs"] = object([("result", object([("id", string(id))]))]);
            row
        };
        let current = pipeline_note("current", &["draft"]);
        let mut draft = pipeline_note("draft", &[]);
        draft["data"]["result"] = object([("report", "Source arXiv:2601.00001v2.".into())]);
        let mut sibling = pipeline_note("sibling", &[]);
        sibling["data"]["result"] = object([("headline", "Source arXiv:2601.00001v1".into())]);
        sibling["publication"] = object([
            ("phase", "published".into()),
            ("problem_ids", Value::Array(vec!["sibling".into()])),
            ("title", "Synthetic earlier note".into()),
            ("revision", 2.into()),
            ("version_date", "2026-12-01".into()),
            ("doi", "10.9999/synthetic-v2".into()),
            ("concept_doi", "10.9999/synthetic".into()),
            ("correspondence", "private sentinel".into()),
            ("review", "private sentinel".into()),
        ]);
        let inv = inventory("current", vec![current, draft, sibling])?;
        assert_eq!(inv["scope"], "derived source and input IDs");
        assert_eq!(
            array(&inv["entries"]),
            [object([
                ("task_id_prefix", "sibling".into()),
                ("result_id", "sibling".into()),
                ("state", "queued".into()),
                ("replaceable", false.into()),
                ("problem_ids", Value::Array(vec!["sibling".into()])),
                ("published", true.into()),
                ("note_id", "https://doi.org/10.9999/synthetic-v2".into()),
                ("title", "Synthetic earlier note".into()),
                ("version", 2.into()),
                ("version_date", "2026-12-01".into()),
                ("doi", "10.9999/synthetic-v2".into()),
            ])]
        );
        Ok(())
    }

    #[test]
    fn result_ids_never_supply_missing_source() -> Result<()> {
        let mut current = note("arxiv-2601.00001", &[]);
        current["request"]["inputs"] = object([("result_id", "arxiv-2601.00001".into())]);
        let inv = inventory("arxiv-2601.00001", vec![current, note("other", &[])])?;
        assert_eq!(inv["scope"], "input IDs only");
        assert!(array(&inv["entries"]).is_empty());
        Ok(())
    }

    #[test]
    fn lineage_does_not_turn_at_a_parent_or_child() -> Result<()> {
        let mut x = note("X", &[]);
        x["data"]["continuation_id"] = "uplift".into();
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
    fn incomplete_evidence_and_display_limit_both_count_as_omissions() -> Result<()> {
        let mut rows = vec![note("mine", &[])];
        for n in 0..=LIMIT {
            rows.push(note(&format!("draft-{n}"), &[]));
        }
        let mut partial = note("unknown", &[]);
        partial["kind"] = "mathesis".into();
        partial["minimal"] = true.into();
        rows.push(partial);
        let inv = resolve(&object([
            ("task_id", "mine".into()),
            ("tasks", Value::Array(rows)),
            ("skipped", 2.into()),
        ]))?;
        assert_eq!(array(&inv["entries"]).len(), LIMIT);
        assert_eq!(inv["skipped"], 3);
        assert_eq!(inv["omitted"], 4);
        Ok(())
    }

    #[test]
    fn active_requests_protect_every_problem_before_filtering() -> Result<()> {
        let mut runner = note("runner", &[]);
        runner["state"] = "running".into();
        let inputs = &mut runner["request"]["inputs"];
        inputs["problem_ids"] = Value::Array(vec!["q".into(), "runner".into()]);
        inputs["pipeline"] = object([("problem_id", "r".into())]);
        inputs["result"] = object([("result_ids", Value::Array(vec!["s".into()]))]);
        let mut gone = note("gone", &[]);
        gone["state"] = "superseded".into();
        gone["request"]["inputs"]["problem_id"] = "free".into();
        let mut rows = vec![note("mine", &[]), runner, gone];
        for id in ["q", "r", "s", "free"] {
            let mut draft = note(id, &[]);
            draft["replaceable"] = true.into();
            rows.push(draft);
        }
        let inv = inventory("mine", rows)?;
        let entries = array(&inv["entries"]);
        assert_eq!(entries.len(), 5);
        assert_eq!(entries[0]["result_id"], "runner");
        assert_eq!(array(&entries[0]["problem_ids"]), ["q", "r", "s"]);
        for entry in entries {
            assert_eq!(entry["replaceable"], entry["result_id"] == "free");
            assert!(entry.get("published").is_none());
        }
        Ok(())
    }

    #[test]
    fn private_release_urls_are_never_public_identifiers() {
        for host in [
            "github.com",
            "GitHub.COM.:443",
            "api.github.com",
            "%67ithub.com",
        ] {
            let url = string(format!(
                "https://{host}/owner/private/releases/download/v1/note.pdf"
            ));
            assert_eq!(public_id(&object([("url", url.clone())])), None);
            assert_eq!(public_id(&object([("id", url)])), None);
        }
    }

    #[test]
    fn merge_keeps_its_own_problems_even_when_covered() -> Result<()> {
        let mut merge = note("merge", &["H"]);
        merge["request"]["inputs"] = object([
            ("sent_revision_result_id", "P".into()),
            ("problem_ids", Value::Array(vec!["P".into(), "P2".into()])),
            ("paper_id", "fixture".into()),
        ]);
        let mut other = note("C", &[]);
        other["request"]["inputs"]["result_id"] = "Q".into();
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
            "https://arxiv.org/html/2601.00001v3#S2",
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
        other["request"]["inputs"]["paper_id"] = " FiXtUrE ".into();
        assert_eq!(
            request_keys(&note("mine", &[]), &Value::Null),
            request_keys(&other, &Value::Null)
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
