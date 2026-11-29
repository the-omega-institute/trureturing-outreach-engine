//! Legacy metadata projection and reviewed handoff member selection. Public
//! metadata/PDF/ZIP validation remains the ShortNoteService adapter contract.
use crate::{Result, Value, array, s, string, validation::require};
use std::collections::BTreeSet;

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

pub(crate) fn reviewed_metadata(metadata: &Value) -> Result<(Value, Value)> {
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
    Ok((
        projected,
        Value::Array(extra.into_iter().map(string).collect()),
    ))
}

pub(crate) fn handoff_pair(artifacts: &Value, files: &Value) -> Result<(String, String)> {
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
