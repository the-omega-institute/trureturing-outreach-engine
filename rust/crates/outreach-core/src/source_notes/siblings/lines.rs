//! Collapse ledger rounds and their public delivery into one result-line entry.
use super::*;

type LineKey<'a> = (&'a str, &'a str);

pub(super) struct Lines<'a> {
    groups: BTreeMap<LineKey<'a>, Vec<&'a Value>>,
    membership: BTreeMap<&'a str, LineKey<'a>>,
    heads: BTreeMap<LineKey<'a>, &'a Value>,
}

impl<'a> Lines<'a> {
    pub(super) fn new(rows: &'a [Value], skipped: &'a [Value]) -> Self {
        let known: BTreeSet<_> = rows.iter().map(|r| s(&r["id"])).collect();
        let mut groups: BTreeMap<_, Vec<_>> = BTreeMap::new();
        let mut membership = BTreeMap::new();
        let mut results = BTreeMap::new();
        for row in rows
            .iter()
            .chain(skipped)
            .filter(|r| r["kind"] == "shortnote")
        {
            let id = s(&row["id"]);
            let rid = result_id(row);
            let key = if rid.is_empty() {
                ("task", id)
            } else {
                ("result", rid)
            };
            groups.entry(key).or_default().push(row);
            membership.insert(id, key);
            if !rid.is_empty() {
                results.insert(rid, key);
            }
        }
        for row in rows
            .iter()
            .chain(skipped)
            .filter(|r| r["kind"] != "shortnote")
        {
            let parents: BTreeSet<_> = array(&row["parents"])
                .iter()
                .filter_map(|id| membership.get(s(id)).copied())
                .collect();
            let key = if parents.len() == 1 {
                parents.first().copied()
            } else if parents.is_empty() {
                results.get(result_id(row)).copied().or_else(|| {
                    let ids = field_ids(&[
                        &row["delivery"]["origin"],
                        &row["delivery"]["record"],
                        &row["publication"],
                    ]);
                    let matches: BTreeSet<_> = ids
                        .iter()
                        .filter_map(|id| results.get(id.as_str()).copied())
                        .collect();
                    (matches.len() == 1)
                        .then(|| matches.first().copied())
                        .flatten()
                })
            } else {
                None
            };
            // Ambiguous multi-source delivery stays separate; overlapping
            // problem coverage alone must not merge two distinct result lines.
            let key = key.unwrap_or(("publication", s(&row["id"])));
            membership.insert(s(&row["id"]), key);
            groups.entry(key).or_default().push(row);
        }
        let mut heads = BTreeMap::new();
        for (&key, members) in &groups {
            let live: BTreeSet<_> = members
                .iter()
                .filter(|r| {
                    known.contains(s(&r["id"]))
                        && r["kind"] == "shortnote"
                        && r["state"] != "superseded"
                })
                .map(|r| s(&r["id"]))
                .collect();
            let mut earlier = BTreeSet::new();
            for row in members.iter().filter(|r| live.contains(s(&r["id"]))) {
                if live.contains(s(&row["data"]["continuation_id"])) {
                    earlier.insert(s(&row["id"]));
                }
                for parent in array(&row["parents"]) {
                    if live.contains(s(parent)) {
                        earlier.insert(s(parent));
                    }
                }
            }
            // Projection order is ledger physical order. Last arrival breaks
            // ties; revision is a task-update counter, never a round number.
            let head = if live.is_empty() {
                members
                    .iter()
                    .rev()
                    .find(|r| known.contains(s(&r["id"])) && public_evidence(r))
                    .or_else(|| members.iter().rev().find(|r| known.contains(s(&r["id"]))))
            } else {
                members
                    .iter()
                    .rev()
                    .find(|r| live.contains(s(&r["id"])) && !earlier.contains(s(&r["id"])))
            };
            if let Some(&head) = head {
                heads.insert(key, head);
            }
        }
        Self {
            groups,
            membership,
            heads,
        }
    }

    pub(super) fn collapse(
        &self,
        entries: Vec<(&'a Value, Value)>,
        own: &BTreeSet<&str>,
        own_ids: &BTreeSet<String>,
        replaceable: &BTreeMap<&str, bool>,
        selection: (&BTreeSet<&str>, &BTreeSet<String>),
        skipped: &BTreeSet<&str>,
    ) -> (Vec<Value>, u64, u64) {
        let mut grouped: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (row, entry) in entries {
            let id = s(&row["id"]);
            let key = self
                .membership
                .get(id)
                .copied()
                .unwrap_or(("publication", id));
            grouped.entry(key).or_default().push((row, entry));
        }
        let mut output = Vec::new();
        let mut missing: BTreeSet<_> = skipped
            .iter()
            .filter_map(|id| self.membership.get(id).copied())
            .collect();
        for (key, parts) in grouped {
            let members = &self.groups[&key];
            if members.iter().any(|r| own.contains(s(&r["id"]))) {
                continue;
            }
            let head = if let Some(&head) = self.heads.get(&key) {
                head
            } else {
                missing.insert(key);
                continue;
            };
            if head["state"] == "superseded" {
                continue;
            }
            let mut entry = object([
                ("state", head["state"].clone()),
                (
                    "replaceable",
                    members
                        .iter()
                        .filter(|r| r["state"] != "superseded")
                        .all(|r| replaceable.get(s(&r["id"])).copied().unwrap_or(false))
                        .into(),
                ),
            ]);
            let named = parts.iter().any(|(_, e)| e.get("result_id").is_some());
            if head["kind"] == "shortnote" && named {
                entry["task_id_prefix"] =
                    string(s(&head["id"]).chars().take(20).collect::<String>());
                entry["result_id"] = string(result_id(head));
                if own_ids.contains(result_id(head)) {
                    entry["own_problem"] = true.into();
                }
            }
            let mut problems: BTreeSet<_> = parts
                .iter()
                .flat_map(|(_, e)| array(&e["problem_ids"]))
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            for row in members.iter().filter(|r| r["kind"] == "shortnote") {
                problems.extend(
                    request_problems(row)
                        .into_iter()
                        .filter(|p| *p != result_id(row))
                        .map(str::to_owned),
                );
            }
            if head["kind"] == "shortnote" {
                for row in members.iter().filter(|r| r["kind"] != "shortnote") {
                    if row["delivery"]["phase"] == "delivered" {
                        problems.extend(field_ids(&[
                            &row["delivery"]["origin"],
                            &row["delivery"]["record"],
                        ]));
                    }
                    if row["publication"]["phase"] == "published" {
                        problems.extend(field_ids(&[&row["publication"]]));
                    }
                }
            }
            let same_source = members.iter().any(|r| selection.0.contains(s(&r["id"])));
            problems.retain(|p| !own_ids.contains(p) && (same_source || selection.1.contains(p)));
            if !problems.is_empty() {
                entry["problem_ids"] = Value::Array(problems.into_iter().map(string).collect());
            }
            // All bibliographic fields come from one public version, even if
            // a line has several durable delivery rows. Prefer the latest one.
            if let Some((_, public)) = parts
                .iter()
                .enumerate()
                .filter(|(_, (_, e))| e["published"] == true)
                .max_by_key(|(arrival, (_, e))| (e["version"].as_u64().unwrap_or(0), *arrival))
                .map(|(_, part)| part)
            {
                for field in [
                    "published",
                    "note_id",
                    "title",
                    "version",
                    "version_date",
                    "doi",
                    "url",
                ] {
                    if let Some(value) = public.get(field) {
                        entry[field] = value.clone();
                    }
                }
            }
            let priority = if !array(&entry["problem_ids"]).is_empty() || entry["published"] == true
            {
                0
            } else if matches!(
                s(&entry["state"]),
                "awaiting-review"
                    | "revising"
                    | "round-complete"
                    | "approved"
                    | "handoff-ready"
                    | "verified"
                    | "bounced"
            ) {
                1
            } else if entry["state"] == "queued" {
                3
            } else {
                2
            };
            output.push(((priority, result_id(head), s(&head["id"])), entry, key));
        }
        output.sort_by_key(|(order, _, _)| *order);
        let skipped_lines = missing.len() as u64;
        missing.extend(output.iter().skip(LIMIT).map(|(_, _, key)| *key));
        let omitted = missing.len() as u64;
        (
            output.into_iter().take(LIMIT).map(|(_, e, _)| e).collect(),
            omitted,
            skipped_lines,
        )
    }

    // A public delivery outlives retirement of its draft tasks. Their recorded
    // source remains usable to find that publication without reviving a task.
    pub(super) fn published_retired(&self) -> BTreeSet<&'a str> {
        self.groups
            .values()
            .filter(|members| members.iter().any(|r| public_evidence(r)))
            .filter(|members| {
                !members
                    .iter()
                    .any(|r| r["kind"] == "shortnote" && r["state"] != "superseded")
            })
            .flat_map(|members| {
                members
                    .iter()
                    .filter(|r| r["kind"] == "shortnote")
                    .map(|r| s(&r["id"]))
            })
            .collect()
    }
}

// Public readback, never a queued delivery intent, can preserve a retired line.
fn public_evidence(row: &Value) -> bool {
    (row["delivery"]["phase"] == "delivered"
        && (public_id(&row["delivery"]["collected_paper"]).is_some()
            || receipt_id(&row["delivery"]).is_some()))
        || (row["publication"]["phase"] == "published" && public_id(&row["publication"]).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn note(id: &str, state: &str, rid: &str) -> Value {
        object([
            ("id", string(id)),
            ("kind", "shortnote".into()),
            ("state", string(state)),
            ("replaceable", true.into()),
            ("data", object([])),
            (
                "request",
                object([(
                    "inputs",
                    object([
                        ("result_id", string(rid)),
                        ("source_arxiv", "2601.00001".into()),
                    ]),
                )]),
            ),
        ])
    }
    fn inventory(rows: Vec<Value>) -> Result<Value> {
        let mut tasks = vec![note("current", "queued", "current")];
        tasks.extend(rows);
        resolve(&object([
            ("task_id", "current".into()),
            ("tasks", Value::Array(tasks)),
        ]))
    }

    #[test]
    fn parent_edges_override_update_counter_and_physical_order_breaks_ties() -> Result<()> {
        let mut draft = note("draft", "round-complete", "line");
        draft["revision"] = 99.into();
        let mut uplift = note("uplift", "queued", "line");
        uplift["revision"] = 1.into();
        uplift["parents"] = Value::Array(vec!["draft".into()]);
        let inv = inventory(vec![uplift.clone(), draft.clone()])?;
        assert_eq!(inv["entries"][0]["task_id_prefix"], "uplift");
        assert_eq!(inv["entries"][0]["state"], "queued");
        uplift["parents"] = Value::Array(vec![]);
        let inv = inventory(vec![draft, uplift])?;
        assert_eq!(inv["entries"][0]["task_id_prefix"], "uplift");
        Ok(())
    }

    #[test]
    fn superseded_successor_never_hides_live_round_or_blocks_replaceability() -> Result<()> {
        let mut live = note("live", "revising", "line");
        live["data"]["continuation_id"] = "retired".into();
        let retired = note("retired", "superseded", "line");
        let inv = inventory(vec![live, retired.clone()])?;
        assert_eq!(inv["entries"].as_array().unwrap().len(), 1);
        assert_eq!(inv["entries"][0]["task_id_prefix"], "live");
        let inv = inventory(vec![retired, note("queued", "queued", "line")])?;
        assert_eq!(inv["entries"][0]["replaceable"], true);
        Ok(())
    }

    #[test]
    fn public_delivery_survives_all_superseded_note_rounds() -> Result<()> {
        let mut covering = note("covering", "awaiting-review", "covering");
        covering["request"]["inputs"]["problem_ids"] = Value::Array(vec!["line".into()]);
        let delivery = outreach_canon::parse(
            r#"{"id":"delivery","kind":"mathesis","state":"verified","parents":["retired"],"delivery":{"phase":"delivered","origin":{"problem_ids":["line"]},"collected_paper":{"id":"synthetic-note","revision":"2","title":"Synthetic note"}}}"#,
        )?;
        let inv = inventory(vec![
            covering,
            note("retired", "superseded", "line"),
            delivery,
        ])?;
        let public = array(&inv["entries"])
            .iter()
            .find(|e| e["published"] == true)
            .unwrap();
        assert_eq!(public["state"], "verified");
        assert_eq!(public["title"], "Synthetic note");
        Ok(())
    }

    #[test]
    fn overlap_only_entries_keep_main_shape_and_problem_filter() -> Result<()> {
        let mut other = note("other", "awaiting-review", "other");
        other["request"]["inputs"] = object([
            ("result_id", "other".into()),
            (
                "problem_ids",
                Value::Array(vec!["sibling".into(), "unrelated".into()]),
            ),
        ]);
        let inv = inventory(vec![note("sibling", "awaiting-review", "sibling"), other])?;
        let entry = array(&inv["entries"])
            .iter()
            .find(|e| e.get("result_id").is_none())
            .unwrap();
        assert_eq!(
            *entry,
            object([
                ("state", "awaiting-review".into()),
                ("replaceable", false.into()),
                ("problem_ids", Value::Array(vec!["sibling".into()]))
            ])
        );
        Ok(())
    }

    #[test]
    fn skipped_rounds_and_display_cap_share_line_units() -> Result<()> {
        let mut tasks = vec![note("current", "queued", "current")];
        for n in 0..25 {
            tasks.push(note(&format!("line-{n}"), "queued", &format!("line-{n}")));
        }
        let missing = vec![
            note("lost-a", "running", "line-9"),
            note("lost-b", "running", "line-9"),
        ];
        let inv = resolve(&object([
            ("task_id", "current".into()),
            ("tasks", Value::Array(tasks)),
            ("skipped_tasks", Value::Array(missing)),
        ]))?;
        assert_eq!(inv["omitted"], 1);
        assert_eq!(inv["skipped"], 1);
        Ok(())
    }

    #[test]
    fn rounds_and_public_delivery_are_one_line_with_head_state() -> Result<()> {
        let rows = outreach_canon::parse(
            r#"[
            {"id":"current","kind":"shortnote","state":"queued","request":{"inputs":{"result_id":"current","source_arxiv":"2601.00001"}}},
            {"id":"draft","kind":"shortnote","state":"round-complete","request":{"inputs":{"result_id":"line","source_arxiv":"2601.00001","problem_ids":["first"]}},"data":{"continuation_id":"head"}},
            {"id":"head","kind":"shortnote","state":"handoff-ready","request":{"inputs":{"result_id":"line","problem_ids":["second"]}}},
            {"id":"delivery","kind":"mathesis","state":"verified","parents":["head"],"delivery":{"phase":"delivered","origin":{"problem_ids":["line","covered"]},"collected_paper":{"id":"synthetic-note","revision":"2","title":"Synthetic note","published_on":"2026-12-01T00:00:00Z"}}}
        ]"#,
        )?;
        let inv = resolve(&object([("tasks", rows), ("task_id", "current".into())]))?;
        let entries = array(&inv["entries"]);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["task_id_prefix"], "head");
        assert_eq!(entries[0]["state"], "handoff-ready");
        assert_eq!(entries[0]["replaceable"], false);
        assert_eq!(entries[0]["published"], true);
        assert_eq!(entries[0]["version"], 2);
        assert_eq!(
            entries[0]["problem_ids"],
            outreach_canon::parse(r#"["covered","first","line","second"]"#)?
        );
        assert_eq!(inv["omitted"], 0);
        Ok(())
    }
}
