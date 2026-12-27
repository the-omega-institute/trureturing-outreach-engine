use crate::*;
use std::collections::{BTreeMap, BTreeSet};
use unicode_normalization::UnicodeNormalization;

pub fn name_key(value: &str) -> String {
    text::compact(&casefold(&value.nfkc().collect::<String>()), usize::MAX)
}
pub fn address(v: &Value) -> String {
    casefold(s(v).trim_matches(text::whitespace))
}
/// registry.email: strings, bare addresses and Unicode casefolding.
pub fn email(v: &Value) -> Result<String> {
    let raw = v
        .as_str()
        .ok_or_else(|| Error::new("Use a bare email address"))?;
    let value = casefold(raw.trim_matches(text::whitespace));
    let valid = value.split_once('@').is_some_and(|(local, domain)| {
        !local.is_empty()
            && domain.len() >= 3
            && domain.as_bytes()[1..domain.len() - 1].contains(&b'.')
    }) && value.chars().filter(|c| *c == '@').count() == 1
        && !value
            .chars()
            .any(|c| text::whitespace(c) || "<>".contains(c));
    if !valid {
        return Err(Error::new("Use a bare email address"));
    }
    Ok(value)
}
/// mailbox.address: Graph objects only, strip + lower (not casefold).
pub fn packet_address(v: &Value) -> Result<String> {
    if v.is_string() {
        return email(v);
    }
    if truth(v) && !v.is_object() {
        return Err(Error::new("Mailbox recipient must be an object"));
    }
    let header = &v["emailAddress"];
    if truth(header) && !header.is_object() {
        return Err(Error::new("emailAddress must be an object"));
    }
    let address = &header["address"];
    if !truth(address) {
        return Ok(String::new());
    }
    let address = address
        .as_str()
        .ok_or_else(|| Error::new("Mailbox address must be a string"))?;
    Ok(text::lower(address.trim_matches(text::whitespace)))
}
pub fn digest_people(tables: &Value) -> Result<Vec<Value>> {
    if let Ok(persons) = people(tables) {
        return Ok(persons);
    }
    let mut persons = Vec::new();
    for row in array(&tables["contacts"]["contacts"]) {
        if !row.is_object() || !truth(&row["email"]) {
            continue;
        }
        outreach_model::required_str(row, "id")?;
        outreach_model::required_str(row, "name")?;
        let address = outreach_model::required_str(row, "email")?;
        let mut emails = BTreeSet::from([address.to_owned()]);
        for alias in array(&row["relationship"]["aliases"]) {
            emails.insert(
                alias
                    .as_str()
                    .ok_or_else(|| Error::new("Alias must be a string"))?
                    .into(),
            );
        }
        let mut person = row.clone();
        person["emails"] = Value::Array(emails.into_iter().map(string).collect());
        persons.push(person);
    }
    Ok(persons)
}
fn root(parents: &mut BTreeMap<String, String>, key: &str) -> String {
    let mut current = key.to_owned();
    let mut path = Vec::new();
    while let Some(next) = parents.get(&current) {
        if next == &current {
            break;
        }
        path.push(current.clone());
        current = next.clone();
    }
    parents
        .entry(current.clone())
        .or_insert_with(|| current.clone());
    for old in path {
        parents.insert(old, current.clone());
    }
    current
}
pub fn people(tables: &Value) -> Result<Vec<Value>> {
    let rows = tables["contacts"]["contacts"]
        .as_array()
        .ok_or_else(|| Error::new("Missing contacts list"))?;
    let refusals = tables["refusals"]["refusals"]
        .as_array()
        .ok_or_else(|| Error::new("Missing refusals list"))?;
    for row in rows {
        for key in ["id", "name", "email"] {
            outreach_model::required_str(row, key)?;
        }
        email(&row["email"])?;
        for key in ["relationship", "salutation", "hub"] {
            if truth(&row[key]) && !row[key].is_object() {
                return Err(Error::new(format!("Contact {key} must be an object")));
            }
        }
    }
    for row in refusals {
        if !row["emails"].is_array() {
            return Err(Error::new("Missing refusal emails list"));
        }
    }
    let mut parents = BTreeMap::new();
    for row in rows {
        let email = email(&row["email"])?;
        root(&mut parents, &email);
        let rel = &row["relationship"];
        let mut aliases = array(&rel["aliases"]).to_vec();
        aliases.extend([rel["alias_of"].clone(), rel["canonical_email"].clone()]);
        if truth(&row["salutation"]["verified"]) {
            aliases.extend_from_slice(array(&row["salutation"]["emails"]));
        }
        for alias in aliases {
            if s(&alias).contains('@') {
                let a = root(&mut parents, &email);
                let b = root(&mut parents, &self::email(&alias)?);
                parents.insert(b, a);
            }
        }
    }
    for refusal in refusals {
        let emails = array(&refusal["emails"]);
        for alias in emails.iter().skip(1) {
            let a = root(&mut parents, s(&emails[0]));
            let b = root(&mut parents, s(alias));
            parents.insert(b, a);
        }
    }
    let mut grouped: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for row in rows {
        grouped
            .entry(root(&mut parents, &address(&row["email"])))
            .or_default()
            .push(row.clone());
    }
    let mut result = Vec::new();
    for (key, mut records) in grouped {
        records.sort_by(|a, b| s(&a["email"]).cmp(s(&b["email"])));
        let preferred = records.iter().find_map(|r| {
            truth(&r["relationship"]["canonical_email"])
                .then_some(&r["relationship"]["canonical_email"])
        });
        let primary = records
            .iter()
            .find(|r| Some(&r["email"]) == preferred)
            .unwrap_or(&records[0]);
        let mut display = s(&primary["name"]);
        if display.contains('@') || display.trim_matches(text::whitespace).is_empty() {
            display = records
                .iter()
                .map(|r| s(&r["name"]))
                .find(|n| !n.contains('@') && !n.trim_matches(text::whitespace).is_empty())
                .unwrap_or(display);
        }
        let keys: Vec<_> = parents.keys().cloned().collect();
        let aliases: Vec<_> = keys
            .into_iter()
            .filter(|a| root(&mut parents, a) == key)
            .map(string)
            .collect();
        let id = records.iter().map(|r| s(&r["id"])).min().unwrap_or("");
        result.push(object([
            ("id", string(id)),
            ("name", string(display)),
            ("email", primary["email"].clone()),
            ("emails", Value::Array(aliases)),
            ("records", Value::Array(records)),
        ]));
    }
    result.sort_by_key(|p| (name_key(s(&p["name"])), s(&p["email"]).to_owned()));
    Ok(result)
}
pub(crate) fn contacted(person: &Value) -> bool {
    contacted_except(person, &[])
}

// record_event appends to the person's first row regardless of the address
// involved. Only explicit, direction-specific evidence can identify an alias.
fn predecessor_evidence(evidence: &Value, field: &str, prior: &[Value]) -> bool {
    if prior.is_empty() {
        return false;
    }
    let parsed = evidence
        .as_str()
        .and_then(|raw| outreach_canon::parse(raw).ok());
    email(&parsed.as_ref().unwrap_or(evidence)[field]).is_ok_and(|a| prior.contains(&string(a)))
}

pub(crate) fn owns_hub_thread(aliases: &[Value], record: &Value, thread: &Value) -> bool {
    let correspondent = thread
        .get("correspondent_email")
        .unwrap_or(&record["email"]);
    aliases.contains(correspondent)
}

fn contacted_except(person: &Value, prior: &[Value]) -> bool {
    let aliases = array(&person["emails"]);
    let included = |a: &Value| aliases.contains(a) && !prior.contains(a);
    for row in array(&person["records"]) {
        let rel = &row["relationship"];
        // Ordinary preflight needs a dated ID or receipt. For a replacement,
        // a date alone is ambiguous and every receipt must name a predecessor.
        let history = |date: &str, ids: &[&str], receipts: &[&str], field: &str| {
            if !truth(&rel[date]) {
                return false;
            }
            let mut found = false;
            for &key in receipts {
                if truth(&rel[key]) {
                    found = true;
                    if !predecessor_evidence(&rel[key], field, prior) {
                        return true;
                    }
                }
            }
            !found && (!prior.is_empty() || ids.iter().any(|key| truth(&rel[*key])))
        };
        if history(
            "last_sent",
            &[
                "last_sent_message_id",
                "last_sent_mail_id",
                "verified_sent_message_id",
            ],
            &["last_sent_receipt", "verified_sent_record"],
            "recipient",
        ) || history(
            "last_reply",
            &["last_reply_message_id", "last_reply_mail_id"],
            &["last_reply_receipt"],
            "sender",
        ) {
            return true;
        }
        for t in array(&row["hub"]["threads"]) {
            // A hub thread may be stored on any alias row. Only an explicit
            // correspondent can attribute it to a participating predecessor.
            if !prior.is_empty() {
                if !predecessor_evidence(t, "correspondent_email", prior) {
                    return true;
                }
                continue;
            }
            if !owns_hub_thread(aliases, row, t) {
                continue;
            }
            if ["last_in", "last_out"].iter().any(|k| {
                truth(&t[*k]["date"]) && (truth(&t[*k]["ROWID"]) || truth(&t[*k]["message_id"]))
            }) {
                return true;
            }
        }
        if array(&row["hub"]["historical_inbound"]).iter().any(|r| {
            included(&r["correspondent_email"])
                && truth(&r["date"])
                && truth(&r["rowid"])
                && truth(&r["message_id"])
        }) {
            return true;
        }
        // Keep ordinary checks scoped to dated events. A replacement must
        // account for every event before discounting a predecessor's history.
        for event in array(&row["hub"]["events"])
            .iter()
            .filter(|e| !prior.is_empty() || truth(&e["at"]))
        {
            let field = match s(&event["kind"]) {
                "sent" => "recipient",
                "reply" => "sender",
                _ => continue,
            };
            if !predecessor_evidence(&event["evidence"], field, prior) {
                return true;
            }
        }
    }
    false
}

/// Same active-thread exclusion as the posing-author filter, including aliases.
pub(crate) fn active_thread(person: &Value, tables: &Value) -> Result<bool> {
    active_thread_except(person, tables, &[])
}

pub(crate) fn active_thread_except(
    person: &Value,
    tables: &Value,
    prior: &[Value],
) -> Result<bool> {
    let aliases = array(&person["emails"]);
    let mut hub = BTreeMap::new();
    for record in array(&person["records"]) {
        for thread in array(&record["hub"]["threads"]) {
            if owns_hub_thread(aliases, record, thread) {
                hub.insert(s(&thread["id"]), thread);
            }
        }
    }
    for thread in array(&tables["threads"]["lines"])
        .iter()
        .chain(hub.into_values())
    {
        if [
            "closed",
            "declined",
            "stopped",
            "cancelled",
            "done",
            "superseded",
        ]
        .contains(&lower(s(&thread["stage"])).as_str())
        {
            continue;
        }
        let mut participants = array(&thread["mail_match"]["emails"]).to_vec();
        participants.extend([
            thread["correspondent"]["email"].clone(),
            thread["correspondent_email"].clone(),
        ]);
        participants.extend(
            array(&thread["co_correspondents"])
                .iter()
                .map(|p| p["email"].clone()),
        );
        for participant in participants.iter().filter(|p| truth(p)) {
            let address = string(email(participant)?);
            if aliases.contains(&address) && !prior.contains(&address) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn blocks_replies(row: &Value) -> bool {
    truth(&row["active"]) && row["allows_replies"] != Value::Bool(true)
}

/// Project address-only reply boundaries for fresh Graph reads, including
/// aliases of registered people and refusals without a contact in table 1.
pub(crate) fn reply_refusal_addresses(tables: &Value, persons: &[Value]) -> Value {
    let mut blocked: BTreeSet<_> = array(&tables["refusals"]["refusals"])
        .iter()
        .filter(|r| blocks_replies(r))
        .flat_map(|r| array(&r["emails"]))
        .map(address)
        .collect();
    for person in persons {
        let emails = array(&person["emails"]);
        if emails.iter().any(|a| blocked.contains(s(a))) {
            blocked.extend(emails.iter().map(address));
        }
    }
    Value::Array(blocked.into_iter().map(string).collect())
}

/// A refusal blocks replies in an existing conversation unless the operator
/// recorded `allows_replies: true` after reviewing that the person only declined
/// a collaboration (owner decision 2026-11-28). Mirrors Python `reply_refusal_ids`.
pub fn reply_refusal(email: &str, name: &str, tables: &Value, persons: &[Value]) -> Result<bool> {
    let email = self::email(&string(email))?;
    let person = persons
        .iter()
        .find(|p| array(&p["emails"]).iter().any(|a| s(a) == email));
    let aliases: BTreeSet<_> = person
        .map(|p| array(&p["emails"]).iter().map(s).collect())
        .unwrap_or_else(|| BTreeSet::from([email.as_str()]));
    Ok(array(&tables["refusals"]["refusals"]).iter().any(|r| {
        blocks_replies(r)
            && (array(&r["emails"]).iter().any(|e| aliases.contains(s(e)))
                || (!name.is_empty() && name_key(s(&r["name"])) == name_key(name)))
    }))
}

pub fn check_supersessions(links: &Value) -> Result<Value> {
    let mut edges = BTreeMap::<String, BTreeSet<String>>::new();
    for link in array(links) {
        let targets = edges.entry(email(&link["email"])?).or_default();
        if !targets.insert(email(&link["current"])?) {
            return Ok(string("Duplicate supersession pair"));
        }
    }
    // Remove terminal addresses until either the graph is empty or a cycle remains.
    while !edges.is_empty() {
        let old: BTreeSet<_> = edges.keys().cloned().collect();
        edges.retain(|_, targets| targets.iter().any(|a| old.contains(a)));
        if old.len() == edges.len() {
            return Ok(string("Supersession records contain a cycle"));
        }
    }
    Ok(true.into())
}

/// Exhaust reviewed addresses before current replacements, primary and sorted aliases.
pub fn firstcontact_alternates(request: &Value) -> Result<Value> {
    let proposed = email(&request["proposed"])?;
    let primary = email(&request["primary"])?;
    let mut addresses = array(&request["emails"])
        .iter()
        .map(email)
        .collect::<Result<BTreeSet<_>>>()?;
    addresses.remove(&proposed);
    let mut ordered = Vec::new();
    for value in array(&request["reviewed"]) {
        let value = email(value)?;
        if addresses.remove(&value) {
            ordered.push(value);
        }
    }
    let mut old = BTreeSet::new();
    let mut current = BTreeSet::new();
    let mut direct = BTreeSet::new();
    for entry in array(&request["superseded"]) {
        let source = email(&entry["email"])?;
        let target = email(&entry["current"])?;
        if source == proposed {
            direct.insert(target.clone());
        }
        old.insert(source);
        current.insert(target);
    }
    let mut remaining: Vec<_> = addresses.into_iter().collect();
    remaining.sort_by_key(|a| {
        (
            !current.contains(a) || old.contains(a),
            !direct.contains(a),
            a != &primary,
        )
    });
    ordered.extend(remaining);
    Ok(Value::Array(ordered.into_iter().map(string).collect()))
}

pub fn preflight(
    email: &str,
    name: &str,
    tables: &Value,
    persons: &[Value],
) -> Result<Vec<String>> {
    preflight_except_history(email, name, tables, persons, &[])
}

/// A converted reply can carry forward a participating predecessor's history.
/// Refusals, exclusions and address status always use the full registry person.
pub(crate) fn preflight_except_history(
    email: &str,
    name: &str,
    tables: &Value,
    persons: &[Value],
    prior: &[Value],
) -> Result<Vec<String>> {
    let email = self::email(&string(email))?;
    let person = persons
        .iter()
        .find(|p| array(&p["emails"]).iter().any(|a| s(a) == email));
    let aliases: BTreeSet<_> = person
        .map(|p| array(&p["emails"]).iter().map(s).collect())
        .unwrap_or_else(|| BTreeSet::from([email.as_str()]));
    let mut reasons = Vec::new();
    if array(&tables["refusals"]["refusals"]).iter().any(|r| {
        truth(&r["active"])
            && (array(&r["emails"]).iter().any(|e| aliases.contains(s(e)))
                || (!name.is_empty() && name_key(s(&r["name"])) == name_key(name)))
    }) {
        reasons.push("table-3-refusal-or-stop-boundary".into());
    }
    if let Some(p) = person {
        for (field, reason) in [
            ("undeliverable_addresses", "undeliverable-address"),
            ("superseded_addresses", "superseded-address"),
        ] {
            if array(&p["records"])
                .iter()
                .flat_map(|r| array(&r["hub"][field]))
                .any(|r| address(&r["email"]) == email)
            {
                reasons.push(reason.into());
            }
        }
        if contacted_except(p, prior) {
            reasons.push("already-contacted-use-the-existing-thread".into());
        }
    }
    let rule = &tables["decisions"]["firstcontact_excluded_regions"];
    let mut excluded = array(&rule["domain_suffixes"])
        .iter()
        .any(|v| email.ends_with(s(v)));
    if let Some(p) = person
        && truth(&rule["affiliation_pattern"])
    {
        let pattern = regex(s(&rule["affiliation_pattern"]))?;
        let exempt = if truth(&rule["affiliation_exempt_pattern"]) {
            Some(regex(s(&rule["affiliation_exempt_pattern"]))?)
        } else {
            None
        };
        excluded |= array(&p["records"]).iter().any(|r| {
            r["affiliation"].as_str().is_some_and(|a| {
                pattern.is_match(a) && !exempt.as_ref().is_some_and(|e| e.is_match(a))
            })
        });
    }
    if excluded {
        reasons.push("excluded-region-mainland-china".into());
    }
    Ok(reasons)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relationship_history_requires_directional_predecessor_evidence() {
        let prior = [string("old@example.invalid")];
        for (date, id, receipt, field) in [
            (
                "last_sent",
                "last_sent_message_id",
                "last_sent_receipt",
                "recipient",
            ),
            (
                "last_sent",
                "verified_sent_message_id",
                "verified_sent_record",
                "recipient",
            ),
            (
                "last_reply",
                "last_reply_message_id",
                "last_reply_receipt",
                "sender",
            ),
        ] {
            for row in ["old@example.invalid", "new@example.invalid"] {
                let mut record = object([("email", string(row))]);
                record["relationship"][date] = string("2026-12-01");
                let mut person = object([("records", Value::Array(vec![record]))]);
                assert!(!contacted(&person), "Unverified date in ordinary preflight");
                assert!(contacted_except(&person, &prior), "No address for {date}");
                person["records"][0]["relationship"][id] = string("<letter@example.invalid>");
                let wrong = if field == "sender" {
                    "recipient"
                } else {
                    "sender"
                };
                for (evidence, blocks) in [
                    (Value::Null, true),
                    (string("legacy receipt"), true),
                    (object([(wrong, prior[0].clone())]), true),
                    (object([(field, string("new@example.invalid"))]), true),
                    (object([(field, prior[0].clone())]), false),
                    (
                        string(format!(r#"{{"{field}":"OLD@example.invalid"}}"#)),
                        false,
                    ),
                ] {
                    person["records"][0]["relationship"][receipt] = evidence;
                    assert_eq!(
                        contacted_except(&person, &prior),
                        blocks,
                        "{row} {date} {receipt}"
                    );
                    assert!(contacted(&person));
                }
                if receipt == "last_sent_receipt" {
                    person["records"][0]["relationship"]["verified_sent_record"] =
                        object([("recipient", string("new@example.invalid"))]);
                    assert!(
                        contacted_except(&person, &prior),
                        "Conflicting sent receipts"
                    );
                }
            }
        }
    }

    #[test]
    fn only_explicit_predecessor_hub_threads_are_exempt_for_replacements() {
        let prior = [string("old@example.invalid")];
        let mut person = outreach_canon::parse(
            r#"{
            "emails":["old@example.invalid","new@example.invalid"],
            "records":[{"email":"old@example.invalid","hub":{"threads":[
                {"id":"invented-history","last_in":{"date":"2026-12-02","ROWID":7}}
            ]}}]
        }"#,
        )
        .unwrap();
        assert!(contacted(&person));
        assert!(contacted_except(&person, &prior));
        for (email, blocks) in [
            (Value::Null, true),
            (string(""), true),
            (string("new@example.invalid"), true),
            (string("OLD@example.invalid"), false),
            (prior[0].clone(), false),
        ] {
            person["records"][0]["hub"]["threads"][0]["correspondent_email"] = email;
            assert_eq!(contacted_except(&person, &prior), blocks);
        }
        assert!(contacted(&person));
    }

    #[test]
    fn only_directional_evidence_exempts_predecessor_correspondence() {
        let prior = [string("old@example.invalid")];
        for row in ["old@example.invalid", "updated@example.invalid"] {
            for (kind, evidence, blocks) in [
                ("sent", r#"{"recipient":"OLD@example.invalid"}"#, false),
                ("reply", r#"{"sender":"old@example.invalid"}"#, false),
                ("sent", r#"{"sender":"old@example.invalid"}"#, true),
                ("reply", r#"{"recipient":"old@example.invalid"}"#, true),
                ("reply", r#"{"sender":"updated@example.invalid"}"#, true),
                ("sent", r#"{"recipient":"old@example.invalid""#, true),
                ("reply", "{}", true),
                ("sent", "null", true),
                ("status", "null", false),
            ] {
                let event = object([
                    ("kind", string(kind)),
                    (
                        "evidence",
                        outreach_canon::parse(evidence).unwrap_or_else(|_| string(evidence)),
                    ),
                ]);
                let mut record = object([("email", string(row))]);
                record["hub"]["events"] = vec![event].into();
                let person = object([("records", Value::Array(vec![record]))]);
                assert_eq!(
                    contacted_except(&person, &prior),
                    blocks,
                    "{row} {kind} {evidence}"
                );
                assert!(!contacted(&person), "Ordinary undated event");
            }
        }
    }

    #[test]
    fn supersession_is_address_specific_and_current_precedes_primary() {
        let tables = outreach_canon::parse(
            r#"{
            "contacts":{"contacts":[
                {"id":"1","name":"A","email":"old@example.invalid",
                 "relationship":{"aliases":["z@example.invalid","b@example.invalid","alias@example.invalid"]},
                 "hub":{"superseded_addresses":[{"email":"old@example.invalid",
                    "current":"z@example.invalid","evidence":"https://example.invalid/profile"}]}},
                {"id":"2","name":"A","email":"z@example.invalid"},
                {"id":"3","name":"A","email":"b@example.invalid",
                 "relationship":{"canonical_email":"b@example.invalid"}}
            ]},"refusals":{"refusals":[]}
        }"#,
        )
        .unwrap();
        let persons = people(&tables).unwrap();
        assert_eq!(persons.len(), 1);
        let old = "old@example.invalid";
        let new = "z@example.invalid";
        assert_eq!(
            preflight(old, "", &tables, &persons).unwrap(),
            ["superseded-address"]
        );
        assert!(preflight(new, "", &tables, &persons).unwrap().is_empty());
        let person = &persons[0];
        let mut request = object([
            ("proposed", string(old)),
            ("primary", person["email"].clone()),
            ("emails", person["emails"].clone()),
            (
                "superseded",
                tables["contacts"]["contacts"][0]["hub"]["superseded_addresses"].clone(),
            ),
        ]);
        assert_eq!(
            array(&firstcontact_alternates(&request).unwrap()),
            [new, "b@example.invalid", "alias@example.invalid"]
        );
        request["proposed"] = string("alias@example.invalid");
        assert_eq!(firstcontact_alternates(&request).unwrap()[0], new);
        request["reviewed"] =
            Value::Array(vec![string(old), string("b@example.invalid"), string(old)]);
        assert_eq!(
            array(&firstcontact_alternates(&request).unwrap()),
            [old, "b@example.invalid", new]
        );
    }

    fn tables(item_fields: &str) -> Value {
        outreach_canon::parse(&format!(
            r#"{{"refusals": {{"refusals": [{{"id": "r", "active": true, "name": "Professor Example",
                "emails": ["author@example.invalid"]{item_fields}}}]}}}}"#
        ))
        .unwrap()
    }
    #[test]
    fn only_reviewed_refusals_allow_replies() {
        let persons: Vec<Value> = vec![];
        for (fields, blocks) in [
            (
                r#", "allows_replies": true, "scope": "new-outreach-and-collaboration-invitations""#,
                false,
            ),
            (
                r#", "scope": "new-outreach-and-collaboration-invitations""#,
                true,
            ),
            (r#", "scope": "all-further-contact""#, true),
            (r#", "allows_replies": "yes""#, true),
            ("", true),
        ] {
            let tables = tables(fields);
            assert_eq!(
                reply_refusal("author@example.invalid", "", &tables, &persons).unwrap(),
                blocks
            );
            assert!(
                preflight("author@example.invalid", "", &tables, &persons)
                    .unwrap()
                    .contains(&"table-3-refusal-or-stop-boundary".to_string())
            );
        }
    }
}
