//! Primary-source selection and public citation allowlists for ledger context.
use super::*;
use std::collections::VecDeque;

// The Python boundary retains this many characters plus one lookahead, so a
// token cut at the boundary cannot become a valid identifier. No artifact reads.
const TEXT_LIMIT: usize = 2048;

// First identifier by position, without preferring one identifier type. Bare
// decimals are never arXiv evidence: require arXiv followed by ':' or whitespace,
// or an arxiv.org URL, including
// old-style IDs. Our own Zenodo note DOIs never identify the posing source.
fn first_identifier(text: &str) -> Option<String> {
    static TOKENS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?i)(?:doi:\s*|(?:https?://)?(?:dx\.)?doi\.org/)?10\.[0-9]{4,9}/[-._;()/:a-z0-9]+|",
            r"(?:arxiv(?::\s*|\s+)|(?:https?://)?(?:(?:www|export)\.)?arxiv\.org/(?:abs|pdf|html)/)",
            r"(?:[0-9]{4}\.[0-9]{4,5}|[a-z][a-z.-]*/[0-9]{7})(?:v[1-9][0-9]*)?(?:\.pdf)?|",
            r"(?:(?:https?://)?(?:www\.)?oeis\.org/)?a[0-9]{6}",
        ))
        .unwrap()
    });
    let end = text
        .char_indices()
        .nth(TEXT_LIMIT)
        .map_or(text.len(), |(i, _)| i);
    for token in TOKENS.find_iter(&text[..end]) {
        let before = text[..token.start()].chars().next_back();
        let after = text[token.end()..].chars().next();
        if before.is_some_and(|c| c.is_alphanumeric() || "_./-".contains(c))
            || after.is_some_and(|c| c.is_alphanumeric() || "_-".contains(c))
        {
            continue;
        }
        let mut raw = token.as_str().trim_end_matches(['.', ',', ';', ':']);
        while raw.ends_with(')')
            && raw.bytes().filter(|b| *b == b')').count()
                > raw.bytes().filter(|b| *b == b'(').count()
        {
            raw = raw[..raw.len() - 1].trim_end_matches(['.', ',', ';', ':']);
        }
        let normalized;
        if raw
            .get(..5)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("arxiv"))
            && raw[5..].starts_with(char::is_whitespace)
        {
            normalized = format!("arxiv:{}", raw[5..].trim_start());
            raw = &normalized;
        }
        if let Some(key) = source_coordinate(raw) {
            return Some(key);
        }
    }
    None
}

fn opening(text: &str) -> &str {
    let end = text
        .char_indices()
        .nth(TEXT_LIMIT)
        .map_or(text.len(), |(i, _)| i);
    for (offset, c) in text[..end].char_indices() {
        let next = offset + c.len_utf8();
        if matches!(c, '.' | '!' | '?')
            && text[next..].chars().next().is_none_or(char::is_whitespace)
        {
            let prefix = text[..next].to_ascii_lowercase();
            let abbreviation = c == '.'
                && [
                    "cf.", "e.g.", "i.e.", "et al.", "prof.", "dr.", "resp.", "thm.", "prop.",
                    "eq.", "p.", "pp.", "sec.", "fig.", "lemma.", "vs.",
                ]
                .iter()
                .any(|a| {
                    prefix.strip_suffix(a).is_some_and(|before| {
                        before
                            .chars()
                            .next_back()
                            .is_none_or(|c| !c.is_alphabetic())
                    })
                });
            let mut preceding = text[..offset].chars().rev();
            let initial = c == '.'
                && preceding.next().is_some_and(|c| c.is_ascii_uppercase())
                && preceding.next().is_none_or(|c| !c.is_alphabetic());
            if !abbreviation && !initial {
                return &text[..next];
            }
        }
    }
    &text[..text[end..]
        .chars()
        .next()
        .map_or(end, |c| end + c.len_utf8())]
}

// validate_result permits headline/report prose, not embedded metadata, source
// objects or artifact bodies. Only these actual ledger fields supply fallback.
fn primary_result(value: &Value) -> Option<String> {
    first_identifier(s(&value["headline"]))
        .or_else(|| first_identifier(opening(s(&value["report"]))))
}

type Nearest = Option<(usize, BTreeSet<String>)>;
fn inherited<'a>(parents: &BTreeSet<&'a str>, nearest: &BTreeMap<&'a str, Nearest>) -> Nearest {
    let mut best: Nearest = None;
    for parent in parents {
        let Some((distance, keys)) = nearest.get(parent).and_then(Option::as_ref) else {
            continue;
        };
        let distance = distance + 1;
        match &mut best {
            Some((d, _)) if *d < distance => {}
            Some((d, old)) if *d == distance => {
                if old != keys {
                    old.clear();
                }
            }
            _ => best = Some((distance, keys.clone())),
        }
    }
    best
}

// Resolve source keys once per task ID. Topological propagation memoizes the
// nearest ancestor's local evidence (including its distance and ambiguity), so
// a source-free continuation chain costs O((rows + edges) log rows), not rows².
// Invalid cyclic ancestry and its descendants retain only direct request or
// previous_result evidence; unknown ancestry must not assert a complete source.
pub(super) struct Sources<'a> {
    keys: BTreeMap<&'a str, BTreeSet<String>>,
}
impl<'a> Sources<'a> {
    pub(super) fn new(rows: &'a [Value], posing: &Value) -> Self {
        let notes: BTreeMap<_, _> = rows
            .iter()
            .filter(|r| r["kind"] == "shortnote")
            .map(|r| (s(&r["id"]), r))
            .collect();
        let mut parents: BTreeMap<_, BTreeSet<_>> =
            notes.keys().map(|&id| (id, BTreeSet::new())).collect();
        for (&id, row) in &notes {
            for parent in array(&row["parents"]) {
                if let Some((&parent, _)) = notes.get_key_value(s(parent)) {
                    parents.get_mut(id).unwrap().insert(parent);
                }
            }
            if let Some(child) = row["data"]["continuation_id"]
                .as_str()
                .filter(|id| notes.contains_key(id))
            {
                parents.get_mut(child).unwrap().insert(id);
            }
        }
        let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        let mut remaining: BTreeMap<_, _> = parents.iter().map(|(&id, p)| (id, p.len())).collect();
        for (&id, p) in &parents {
            for &parent in p {
                children.entry(parent).or_default().push(id);
            }
        }
        let mut ready: VecDeque<_> = remaining
            .iter()
            .filter(|(_, n)| **n == 0)
            .map(|(&id, _)| id)
            .collect();
        let mut direct = BTreeMap::new();
        let mut local = BTreeMap::new();
        for (&id, row) in &notes {
            let mut keys = request_keys(row, posing);
            if keys.is_empty()
                && let Some(key) = primary_result(&row["request"]["inputs"]["previous_result"])
            {
                keys.insert(key);
            }
            direct.insert(id, keys.clone());
            if keys.is_empty()
                && let Some(key) = primary_result(&row["data"]["result"])
                    .or_else(|| primary_result(&row["request"]["inputs"]["result"]))
            {
                keys.insert(key);
            }
            local.insert(id, keys);
        }
        let mut keys = direct.clone();
        let mut nearest: BTreeMap<&str, Nearest> = BTreeMap::new();
        while let Some(id) = ready.pop_front() {
            let ancestors = inherited(&parents[id], &nearest);
            if direct[id].is_empty() {
                keys.insert(
                    id,
                    ancestors
                        .as_ref()
                        .map(|(_, k)| k.clone())
                        .unwrap_or_else(|| local[id].clone()),
                );
            }
            nearest.insert(
                id,
                if local[id].is_empty() {
                    ancestors
                } else {
                    Some((0, local[id].clone()))
                },
            );
            for &child in children.get(id).into_iter().flatten() {
                let count = remaining.get_mut(child).unwrap();
                *count -= 1;
                if *count == 0 {
                    ready.push_back(child);
                }
            }
        }
        Self { keys }
    }
    // Explicit request fields, previous_result, nearest ancestor, current result.
    // Prose uses the first valid identifier in the headline, else first sentence
    // of the report. Evidence, bibliographies and later sentences are ignored.
    pub(super) fn keys(&self, row: &Value) -> BTreeSet<String> {
        self.keys.get(s(&row["id"])).cloned().unwrap_or_default()
    }
}

// Citation fields must all belong to the reported version. An unversioned
// record is used only when no version is reported; never borrow an older DOI.
pub(super) fn citation(
    publication: &Value,
    delivery: &Value,
    mathesis_base: &str,
) -> BTreeMap<&'static str, Value> {
    let mut records = Vec::new();
    let public_delivery = delivery["phase"] == "delivered"
        && (public_id(&delivery["collected_paper"]).is_some() || receipt_id(delivery).is_some());
    if public_delivery {
        records.push(delivery["collected_paper"].clone());
        if receipt_id(delivery).is_some() {
            records.push(delivery["publication"].clone());
        }
        // The signed envelope carries its version beside paper, not inside it.
        let metadata = &delivery["metadata"];
        if metadata["paper"].is_object() {
            let mut paper = metadata["paper"].clone();
            paper["version"] = metadata["version"].clone();
            records.push(paper);
        }
        records.push(metadata.clone());
    }
    if publication["phase"] == "published" {
        records.push(publication.clone());
    }
    let version = records.iter().find_map(record_version);
    if public_delivery && let Some(version) = version {
        let versions: Vec<_> = array(&delivery["collected_paper"]["versions"])
            .iter()
            .filter(|r| record_version(r) == Some(version))
            .cloned()
            .collect();
        records.splice(0..0, versions);
    }
    // The current production ledger records no DOI. These allowlisted fields
    // support future public readbacks. A concept DOI identifies the whole work
    // across versions and survives filtering of a mismatched version record.
    let concept_doi = ["concept_doi", "conceptdoi"]
        .iter()
        .find_map(|key| records.iter().find_map(|r| citation_doi(s(&r[key]))));
    records.retain(|r| record_version(r) == version);
    let mut citation = BTreeMap::new();
    if let Some(version) = version {
        citation.insert("version", version.into());
    }
    if let Some(title) = records
        .iter()
        .find_map(|r| r["title"].as_str().filter(|s| !s.trim().is_empty()))
    {
        citation.insert("title", string(title));
    }
    if let Some(date) = records.iter().find_map(|r| {
        ["version_date", "publication_date", "date", "published_on"]
            .iter()
            .find_map(|key| citation_date(&r[key]))
    }) {
        citation.insert("version_date", string(date));
    }
    if public_delivery
        && let Some(url) = version.and_then(|v| collection_url(mathesis_base, delivery, v))
    {
        citation.insert("url", string(url));
    }
    for key in ["version_doi", "doi", "url"] {
        if let Some(doi) = records.iter().find_map(|r| citation_doi(s(&r[key]))) {
            citation.insert("doi", string(doi));
            break;
        }
    }
    if !citation.contains_key("doi")
        && let Some(doi) = concept_doi
    {
        citation.insert("doi", string(doi));
    }
    citation
}

// Same verified reading-link contract as short_notes.service.collection_version
// and record_mathesis. Build the URL from trusted configuration and validated
// public receipt fields, never from a queued public_link request or a free URL.
// Its fixed version query is the sole exception to citation_url's query ban.
fn collection_url(base: &str, delivery: &Value, version: u64) -> Option<String> {
    let base = citation_url(&string(base.trim_end_matches('/')))?;
    let paper = &delivery["collected_paper"];
    let receipt = &delivery["receipt"];
    let id = paper["id"].as_str()?;
    static SLUG: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[a-z0-9]+(?:-[a-z0-9]+)*$").unwrap());
    let path = format!("/papers/{id}?version={version}");
    if !SLUG.is_match(id)
        || version == 0
        || version > u32::MAX.into()
        || record_version(paper) != Some(version)
        || receipt["schema"] != "mathesis.pre-reviewed-receipt.v1"
        || receipt["status"] != "collected"
        || receipt["work_id"] != id
        || receipt["version"].as_u64() != Some(version)
        || receipt["public_path"] != path
        || ["pdf_sha256", "source_sha256"].iter().any(|key| {
            !receipt[key].as_str().is_some_and(|hash| {
                hash.len() == 64
                    && hash
                        .bytes()
                        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            })
        })
    {
        return None;
    }
    Some(format!("{base}{path}"))
}

fn record_version(record: &Value) -> Option<u64> {
    ["version", "revision"].iter().find_map(|key| {
        record[key]
            .as_u64()
            .or_else(|| {
                record[key]
                    .as_str()
                    .filter(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))?
                    .parse()
                    .ok()
            })
            .filter(|v| *v > 0)
    })
}

fn citation_url(value: &Value) -> Option<String> {
    if !value.as_str()?.starts_with("https://") {
        return None;
    }
    let url = crate::prior_work_evidence::public_url(value, "");
    let authority = url
        .strip_prefix("https://")?
        .split(['/', '?', '#'])
        .next()?;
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

// Retain the recorded calendar day, without shifting it across timezone
// boundaries. Accept an ISO date or RFC 3339 timestamp; reject invalid dates.
fn citation_date(value: &Value) -> Option<String> {
    static DATE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?i)^([0-9]{4}-[0-9]{2}-[0-9]{2})",
            r"(?:t(?:[01][0-9]|2[0-3]):[0-5][0-9]:(?:[0-5][0-9]|60)",
            r"(?:\.[0-9]+)?(?:z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9]))?$",
        ))
        .unwrap()
    });
    let date = DATE.captures(value.as_str()?.trim())?;
    crate::validation::iso_day(&date[1])?;
    Some(date[1].to_owned())
}

fn citation_doi(raw: &str) -> Option<String> {
    // Source matching maps an arXiv DOI to an arXiv key; a bibliography must
    // retain the actual DOI, including for a note published on arXiv itself.
    coordinate(raw)?;
    let raw = raw.trim();
    let lower = raw.to_ascii_lowercase();
    let prefix_len = [
        "https://doi.org/",
        "http://doi.org/",
        "https://dx.doi.org/",
        "http://dx.doi.org/",
        "doi.org/",
        "dx.doi.org/",
        "doi:",
    ]
    .iter()
    .find(|prefix| lower.starts_with(**prefix))
    .map_or(0, |prefix| prefix.len());
    let doi = raw[prefix_len..].trim();
    doi.starts_with("10.")
        .then(|| doi.split(['?', '#']).next().unwrap_or(doi).to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn citation(publication: &Value, delivery: &Value) -> BTreeMap<&'static str, Value> {
        super::citation(publication, delivery, "https://mathesis.example.invalid")
    }

    fn value(raw: &str) -> Value {
        outreach_canon::parse(raw).unwrap()
    }

    #[test]
    fn prose_uses_position_explicit_arxiv_and_excludes_own_notes() {
        for (text, expected) in [
            (
                "OEIS A000045: proof, extending arXiv:2601.00001",
                Some("oeis:A000045"),
            ),
            (
                "Revision of 10.5281/zenodo.999999 for doi:10.9999/synthetic-source",
                Some("doi:10.9999/synthetic-source"),
            ),
            ("The constant 3141.59265 determines the bound", None),
            ("Source arXiv:math/0601001v2", Some("arxiv:math/0601001")),
            ("Source arXiv:1305.1234v1", Some("arxiv:1305.1234")),
            (
                "Source arxiv.org/abs/2601.00001v3",
                Some("arxiv:2601.00001"),
            ),
            (
                "Source doi.org/10.9999/synthetic-paper",
                Some("doi:10.9999/synthetic-paper"),
            ),
            ("Source OEIS A000001 and A000002", Some("oeis:A000001")),
            ("Source 2601.00001", None),
            ("Source arXiv 2601.00001v2", Some("arxiv:2601.00001")),
            ("Source 10.5281/zenodo.999999", None),
            ("Source arXiv:2601.000012", None),
            ("Source arXiv:2601.00001v0", None),
            ("Source XA000001", None),
        ] {
            assert_eq!(first_identifier(text).as_deref(), expected, "{text}");
        }
        let cut = format!("{}arXiv:2601.000012", " ".repeat(TEXT_LIMIT - 16));
        assert_eq!(first_identifier(&cut), None);
    }

    #[test]
    fn first_sentence_keeps_common_abbreviations_and_ignores_later_citations() {
        for abbreviation in [
            "cf.", "e.g.", "i.e.", "et al.", "Prof.", "Dr.", "resp.", "Thm.", "Prop.", "Eq.", "p.",
            "pp.", "R.", "Sec.", "Fig.", "Lemma.", "vs.",
        ] {
            let report = format!(
                "Synthetic source {abbreviation} arXiv:2601.00001v2. Later arXiv:2601.00002."
            );
            assert_eq!(
                first_identifier(opening(&report)).as_deref(),
                Some("arxiv:2601.00001"),
                "{abbreviation}"
            );
        }
        assert_eq!(
            primary_result(&value(
                r#"{"report":"Synthetic opening. Later arXiv:2601.00001."}"#
            )),
            None
        );
        assert_eq!(primary_result(&value(r#"{"headline":"OEIS A000045 with arXiv:2601.00001","report":"Source arXiv:2601.00002."}"#)).as_deref(),Some("oeis:A000045"));
    }

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn source_free_long_chain_is_resolved_once_per_task() {
        let mut rows = Vec::new();
        for n in 0..2400 {
            rows.push(object([
                ("id", string(format!("synthetic-{n}"))),
                ("kind", "shortnote".into()),
                (
                    "parents",
                    if n == 0 {
                        Value::Array(vec![])
                    } else {
                        Value::Array(vec![string(format!("synthetic-{}", n - 1))])
                    },
                ),
                (
                    "request",
                    object([(
                        "inputs",
                        object([("result_id", string(format!("question-{n}")))]),
                    )]),
                ),
            ]));
        }
        let started = std::time::Instant::now();
        let sources = Sources::new(&rows, &Value::Null);
        for row in rows.iter().rev() {
            assert!(sources.keys(row).is_empty());
        }
        assert!(
            started.elapsed().as_secs_f64() < 5.0,
            "source-free chain exceeded five seconds"
        );
        rows[0]["data"]["result"] = object([("report", "Source arXiv:2601.00001.".into())]);
        let sources = Sources::new(&rows, &Value::Null);
        for row in &rows {
            assert_eq!(
                sources.keys(row),
                BTreeSet::from(["arxiv:2601.00001".to_owned()])
            );
        }
    }

    #[test]
    fn nearest_ancestor_conflicts_and_cycles_are_conservative() {
        let rows = value(
            r#"[
            {"id":"a","kind":"shortnote","data":{"result":{"headline":"Source A000001"}}},
            {"id":"b","kind":"shortnote","data":{"result":{"headline":"Source A000002"}}},
            {"id":"c","kind":"shortnote","parents":["a","b"]},
            {"id":"d","kind":"shortnote","parents":["c"]},
            {"id":"e","kind":"shortnote","parents":["f"]},
            {"id":"f","kind":"shortnote","parents":["e"]}
        ]"#,
        );
        let sources = Sources::new(array(&rows), &Value::Null);
        for row in &array(&rows)[2..] {
            assert!(sources.keys(row).is_empty());
        }
    }

    #[test]
    // Forward-looking DOI readbacks; current production records no DOI.
    fn citation_fields_never_cross_versions() {
        let publication = value(
            r#"{"phase":"published","revision":1,"title":"Synthetic first edition","date":"2026-10-01","doi":"10.9999/first"}"#,
        );
        let mut delivery = value(
            r#"{"phase":"delivered","collected_paper":{"id":"synthetic-note","title":"Synthetic third edition","revision":"3","published_on":"2026-12-09T23:10:11+08:00","versions":[{"revision":"1","date":"2026-10-01"},{"revision":"3","date":"2026-12-08"}]}}"#,
        );
        assert_eq!(
            citation(&publication, &delivery),
            BTreeMap::from([
                ("title", "Synthetic third edition".into()),
                ("version", 3.into()),
                ("version_date", "2026-12-08".into())
            ])
        );
        delivery["collected_paper"]["versions"][1]["revision"] = "2".into();
        assert_eq!(
            citation(&publication, &delivery)["version_date"],
            "2026-12-09"
        );
        delivery["collected_paper"]["published_on"] = Value::Null;
        assert!(!citation(&publication, &delivery).contains_key("version_date"));
        let mut with_concept = publication.clone();
        with_concept["concept_doi"] = "10.9999/concept".into();
        assert_eq!(citation(&with_concept, &delivery)["doi"], "10.9999/concept");
        delivery["collected_paper"]["doi"] = "10.9999/third".into();
        assert_eq!(citation(&with_concept, &delivery)["doi"], "10.9999/third");
        assert_eq!(citation(&publication, &delivery)["doi"], "10.9999/third");
    }

    #[test]
    fn public_urls_reject_queries_fragments_and_private_locations() {
        assert!(
            citation_url(&string("https://mathesis.example.invalid/papers/synthetic")).is_some()
        );
        for url in [
            "https://mathesis.example.invalid/papers/synthetic?private=true",
            "https://mathesis.example.invalid/papers/synthetic#section",
            "http://mathesis.example.invalid/papers/synthetic",
            "https://github.com/example/private/releases/download/private-note/note.pdf",
        ] {
            assert!(citation_url(&string(url)).is_none(), "{url}");
        }
    }

    #[test]
    fn collected_reading_link_requires_the_exact_public_receipt() {
        let mut delivery = value(
            r#"{"phase":"delivered","collected_paper":{"id":"synthetic-note","revision":"3","title":"Synthetic third edition"},"receipt":{"schema":"mathesis.pre-reviewed-receipt.v1","status":"collected","work_id":"synthetic-note","version":3,"public_path":"/papers/synthetic-note?version=3"},"public_link":{"phase":"queued","request":"private-link-request","revision":3}}"#,
        );
        for key in ["pdf_sha256", "source_sha256"] {
            delivery["receipt"][key] = string("a".repeat(64));
        }
        assert_eq!(
            citation(&Value::Null, &delivery)["url"],
            "https://mathesis.example.invalid/papers/synthetic-note?version=3"
        );
        for path in [
            "/papers/synthetic-note?version=1",
            "/papers/synthetic-note?version=3#private",
            "/papers/synthetic-note?version=3&private=true",
            "/papers/other?version=3",
        ] {
            delivery["receipt"]["public_path"] = string(path);
            assert!(!citation(&Value::Null, &delivery).contains_key("url"));
        }
    }

    #[test]
    fn citation_dates_retain_recorded_calendar_day() {
        for date in [
            "2024-02-29",
            "2024-02-29T00:10:00+08:00",
            "2024-02-29T23:59:59.5Z",
        ] {
            assert_eq!(citation_date(&string(date)).as_deref(), Some("2024-02-29"));
        }
        for date in [
            "2026-02-29",
            "2026-12-01T24:00:00Z",
            "2026-12-01T00:00:00+08:99",
        ] {
            assert!(citation_date(&string(date)).is_none());
        }
    }
}
