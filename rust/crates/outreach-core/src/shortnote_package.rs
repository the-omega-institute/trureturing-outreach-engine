//! Legacy metadata projection and reviewed handoff member selection. Public
//! PDF/ZIP validation remains the ShortNoteService adapter contract.
use crate::{Result, Value, array, s, string, validation::require};
use std::collections::BTreeSet;

pub mod presentation;
mod pronouns;
mod provenance;
pub(crate) mod repair;
mod tex;

const METADATA_FIELDS: [&str; 10] = [
    "abstract",
    "creators",
    "evidence_url",
    "id",
    "license",
    "problem_ids",
    "revision",
    "summary",
    "title",
    "topic",
];
const EVIDENCE_FIELDS: [&str; 5] = [
    "finite_checks",
    "formal_declarations",
    "posing_locator",
    "posing_source_url",
    "written_proofs",
];

pub fn reviewed_metadata(metadata: &Value) -> Result<(Value, Value)> {
    require(metadata.is_object(), "metadata.json must contain an object")?;
    let fields: BTreeSet<_> = metadata
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, _)| k.as_str())
        .collect();
    let missing: Vec<_> = METADATA_FIELDS
        .iter()
        .filter(|k| !fields.contains(**k))
        .copied()
        .collect();
    let extra: Vec<_> = fields
        .iter()
        .filter(|k| !METADATA_FIELDS.contains(k))
        .copied()
        .collect();
    let unknown: Vec<_> = extra
        .iter()
        .filter(|k| !EVIDENCE_FIELDS.contains(k))
        .copied()
        .collect();
    let repr =
        |keys: &[&str]| crate::text::repr(&Value::Array(keys.iter().map(|k| string(*k)).collect()));
    require(
        missing.is_empty() && unknown.is_empty(),
        format!(
            "metadata.json: missing fields {}; unknown fields {}",
            repr(&missing),
            repr(&unknown)
        ),
    )?;
    let projected = Value::Object(
        metadata
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(k, _)| METADATA_FIELDS.contains(&k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    );
    validate_metadata(&projected)?;
    Ok((
        projected,
        Value::Array(extra.into_iter().map(string).collect()),
    ))
}

/// Reviewed manifests store the note's public fields one level below the root.
fn manifest_field(name: &str) -> Option<&'static str> {
    static MANIFEST: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"^note-v[1-9][0-9]*\.json$").unwrap());
    match name {
        "handoff.json" => Some("source_note"),
        _ if MANIFEST.is_match(name) => Some("metadata"),
        _ => None,
    }
}

pub fn uses_legacy_metadata(result: &Value) -> Result<bool> {
    Ok(!array(&result["artifacts"])
        .iter()
        .any(|a| manifest_field(s(&a["name"])).is_some()))
}

fn text(value: &Value) -> Result<()> {
    require(
        value
            .as_str()
            .is_some_and(|s| !s.trim_matches(crate::text::whitespace).is_empty()),
        "Expected nonempty text",
    )
}

fn slug(value: &Value) -> Result<()> {
    require(
        value.as_str().is_some_and(|s| {
            crate::regex(r"^[a-z0-9]+(?:-[a-z0-9]+)*$").is_ok_and(|r| r.is_match(s))
        }),
        "Expected a stable lowercase problem/note ID",
    )
}

pub(crate) fn https_url(value: &Value) -> Result<()> {
    text(value)?;
    let url = s(value);
    let whitespace = "Expected a public HTTPS URL without whitespace or controls";
    require(
        !url.chars().any(|c| {
            crate::text::whitespace(c) || c <= '\u{1f}' || c == '\u{7f}' || "<>\"\\".contains(c)
        }),
        whitespace,
    )?;
    for (i, byte) in url.bytes().enumerate() {
        if byte == b'%' {
            require(
                url.as_bytes()
                    .get(i + 1..i + 3)
                    .is_some_and(|b| b.iter().all(u8::is_ascii_hexdigit)),
                whitespace,
            )?;
        }
    }
    let credentials = "Expected a public HTTPS URL without credentials";
    crate::validation::public_https(url).map_err(|error| {
        if error.to_string() == "Use a public HTTPS source URL" {
            outreach_canon::Error::new(credentials)
        } else {
            error
        }
    })?;
    let rest = url.split_once("://").map_or("", |(_, r)| r);
    let netloc = rest.split(['/', '?', '#']).next().unwrap_or("");
    let authority = netloc.rsplit('@').next().unwrap_or("");
    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, tail) = bracketed.split_once(']').unwrap_or(("", ""));
        (host, tail.strip_prefix(':'))
    } else {
        let (host, port) = authority
            .split_once(':')
            .map_or((authority, None), |(h, p)| (h, Some(p)));
        (host, port)
    };
    if let Some(port) = port.filter(|p| !p.is_empty()) {
        require(
            port.bytes().all(|b| b.is_ascii_digit()),
            format!(
                "Port could not be cast to integer value as {}",
                crate::text::repr(&string(port))
            ),
        )?;
        require(
            port.parse::<u32>().is_ok_and(|n| n <= 65535),
            "Port out of range 0-65535",
        )?;
    }
    if !host.contains(':') {
        // Python's IDNA codec applies nameprep before encoding each DNS label.
        use unicode_normalization::UnicodeNormalization;
        let mapped: String = host
            .chars()
            .filter(|c| {
                !matches!(u32::from(*c),
            0x00ad | 0x034f | 0x1806 | 0x180b..=0x180d | 0x200b..=0x200d |
            0x2060 | 0xfe00..=0xfe0f | 0xfeff)
            })
            .collect();
        let normalized: String = crate::casefold(&mapped).nfkc().collect();
        let normalized = normalized.replace(['\u{3002}', '\u{ff0e}', '\u{ff61}'], ".");
        let labels: Vec<_> = normalized
            .strip_suffix('.')
            .unwrap_or(&normalized)
            .split('.')
            .collect();
        let mut length = labels.len().saturating_sub(1);
        for label in labels {
            let encoded = idna_label_length(label);
            require(
                !label.is_empty() && encoded.is_some_and(|n| n <= 63),
                "label empty or too long",
            )?;
            require(
                (!label.is_ascii() || (!label.starts_with('-') && !label.ends_with('-')))
                    && label
                        .chars()
                        .all(|c| !c.is_ascii() || c.is_ascii_alphanumeric() || c == '-'),
                "Invalid public HTTPS hostname",
            )?;
            length += encoded.unwrap_or(0);
        }
        require(length <= 253, "Invalid public HTTPS hostname")?;
    }
    Ok(())
}

// RFC 3492 length, sufficient to check DNS limits without rewriting the URL.
fn idna_label_length(label: &str) -> Option<usize> {
    if label.is_ascii() {
        return Some(label.len());
    }
    let points: Vec<_> = label.chars().map(u32::from).collect();
    let mut handled = points.iter().filter(|&&c| c < 128).count();
    let mut length = 4 + handled + usize::from(handled > 0);
    let (mut n, mut delta, mut bias) = (128_u64, 0_u64, 72_u64);
    let basic = handled;
    while handled < points.len() {
        let next = u64::from(*points.iter().filter(|&&c| u64::from(c) >= n).min()?);
        delta = delta.checked_add((next - n).checked_mul(handled as u64 + 1)?)?;
        n = next;
        for &point in &points {
            let point = u64::from(point);
            if point < n {
                delta = delta.checked_add(1)?;
            }
            if point == n {
                let (mut q, mut k) = (delta, 36_u64);
                loop {
                    let t = k.saturating_sub(bias).clamp(1, 26);
                    if q < t {
                        break;
                    }
                    length += 1;
                    q = (q - t) / (36 - t);
                    k += 36;
                }
                length += 1;
                let mut d = if handled == basic {
                    delta / 700
                } else {
                    delta / 2
                };
                d += d / (handled as u64 + 1);
                let mut k = 0;
                while d > 455 {
                    d /= 35;
                    k += 36;
                }
                bias = k + 36 * d / (d + 38);
                delta = 0;
                handled += 1;
            }
        }
        delta += 1;
        n += 1;
    }
    Some(length)
}

pub fn validate_metadata(metadata: &Value) -> Result<()> {
    require(
        crate::validation::keys(metadata, &METADATA_FIELDS, &[]),
        "Unexpected or missing fields: expected abstract, creators, evidence_url, id, license, problem_ids, revision, summary, title, topic",
    )?;
    slug(&metadata["id"])?;
    let revision = &metadata["revision"];
    require(
        revision
            .as_number()
            .is_some_and(|n| !n.as_str().contains(['.', 'e', 'E', '-']) && n.as_str() != "0"),
        "Revision must be a positive integer",
    )?;
    let problems = &metadata["problem_ids"];
    require(
        problems.is_array(),
        "Expected distinct explicit problem IDs",
    )?;
    let mut seen: Vec<&Value> = Vec::new();
    for problem in array(problems) {
        require(
            !problem.is_array() && !problem.is_object(),
            format!(
                "unhashable type: '{}'",
                if problem.is_array() { "list" } else { "dict" }
            ),
        )?;
        require(
            !seen
                .iter()
                .any(|old| outreach_canon::python_eq(old, problem)),
            "Expected distinct explicit problem IDs",
        )?;
        seen.push(problem);
    }
    for problem in array(problems) {
        slug(problem)?;
    }
    require(
        !array(problems).is_empty(),
        "A conjecture note needs an explicit problem ID",
    )?;
    for key in ["topic", "title", "abstract", "summary", "license"] {
        text(&metadata[key])?;
    }
    https_url(&metadata["evidence_url"])?;
    let creators = &metadata["creators"];
    require(
        creators.is_array() && !array(creators).is_empty(),
        "Provide the actual manuscript authors",
    )?;
    for creator in array(creators) {
        require(
            crate::validation::keys(creator, &["name"], &["affiliation", "orcid"]),
            "Unexpected or missing fields: expected name",
        )?;
        for (_, value) in creator.as_object().into_iter().flatten() {
            text(value)?;
        }
    }
    Ok(())
}

pub fn handoff_pair(artifacts: &Value, files: &Value) -> Result<(String, String)> {
    require(
        files.is_object(),
        "handoff.json files must contain a member/hash object",
    )?;
    let mut pair = vec![];
    for (role, suffix) in [("note-pdf", ".pdf"), ("source-archive", ".zip")] {
        let mut members: Vec<_> = array(artifacts)
            .iter()
            .filter(|a| a["role"] == role)
            .map(|a| s(&a["name"]))
            .collect();
        members.sort();
        require(
            members.len() == 1,
            format!(
                "handoff.json: expected exactly one {role} artifact; found {}",
                crate::text::repr(&Value::Array(members.iter().map(|n| string(*n)).collect()))
            ),
        )?;
        let member = members[0];
        require(
            member.ends_with(suffix),
            format!("handoff.json: {role} member {member} must be {suffix}"),
        )?;
        require(
            files.get(member).is_some(),
            format!("handoff.json: missing {role} member {member}"),
        )?;
        pair.push(member.to_owned());
    }
    Ok((pair.remove(0), pair.remove(0)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::parse;

    #[test]
    fn projection_preserves_values_and_rejects_unknown_or_missing_fields() -> Result<()> {
        let metadata = parse(
            r#"{"abstract":"  α é\n  ","creators":[{"name":"Example Author"}],"evidence_url":"https://example.invalid/proof","id":"alpha","license":"cc-by-4.0","problem_ids":["alpha"],"revision":1,"summary":"Checked","title":"Proof","topic":"Question"}"#,
        )?;
        let mut legacy = metadata.clone();
        for field in EVIDENCE_FIELDS {
            legacy[field] = true.into();
        }
        let (projected, dropped) = reviewed_metadata(&legacy)?;
        assert_eq!(projected, metadata);
        assert_eq!(array(&dropped).len(), 5);
        legacy["unknown"] = true.into();
        assert!(reviewed_metadata(&legacy).is_err());
        legacy
            .as_object_mut()
            .expect("object")
            .shift_remove("unknown");
        legacy
            .as_object_mut()
            .expect("object")
            .shift_remove("title");
        assert!(reviewed_metadata(&legacy).is_err());
        Ok(())
    }

    #[test]
    fn handoff_selects_roles_among_evidence_and_rejects_ambiguous_or_missing_members() -> Result<()>
    {
        let mut artifacts = parse(
            r#"[{"name":"note.pdf","role":"note-pdf"},{"name":"source-v1.zip","role":"source-archive"},{"name":"evidence.pdf","role":"evidence"}]"#,
        )?;
        let files = parse(r#"{"note.pdf":"hash","source-v1.zip":"hash","metadata.json":"hash"}"#)?;
        assert_eq!(
            handoff_pair(&artifacts, &files)?,
            ("note.pdf".into(), "source-v1.zip".into())
        );
        assert!(handoff_pair(&artifacts, &parse(r#"{"source-v1.zip":"hash"}"#)?).is_err());
        artifacts
            .as_array_mut()
            .expect("array")
            .push(parse(r#"{"name":"other.pdf","role":"note-pdf"}"#)?);
        assert!(handoff_pair(&artifacts, &files).is_err());
        Ok(())
    }
}
