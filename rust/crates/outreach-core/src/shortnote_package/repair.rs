//! Final-note contract checks run together, before any immutable upload and
//! again on verified readback. They share the existing result repair budget.
use super::{manifest_field, pronouns, provenance};
use crate::{Result, Value, array, regex, s};
use outreach_canon::Error;

const PRONOUNS: &str = "Gendered third-person pronouns";
const BOTH: &str = " and gendered third-person pronouns";
const REBUILD: &str = "Rebuild the PDF and update the artifact references, sizes and SHA-256 hashes. \
    If any files were already uploaded, use new versioned file names for changed artifacts. \
    Existing task artifacts are immutable.";

/// Only a fixed label can cross the local failure marker boundary.
pub(crate) fn label(message: &str) -> Option<&str> {
    let label = message.split('.').next()?;
    if label == PRONOUNS {
        return Some(label);
    }
    provenance::repair_label(label.strip_suffix(BOTH).unwrap_or(label)).map(|_| label)
}

fn needs_excerpts(label: &str) -> bool {
    label == PRONOUNS || label.ends_with(BOTH)
}

fn note_tex(artifact: &Value) -> bool {
    artifact["role"] == "note-tex" || artifact["name"] == "note.tex"
}

pub(crate) fn selected(artifact: &Value) -> bool {
    let name = s(&artifact["name"]);
    note_tex(artifact) || name == "metadata.json" || manifest_field(name).is_some()
}

/// Retry markers and arbitrary exception strings are not manuscript evidence.
/// Recompute excerpts and declarations from checksum-matching repair members.
fn retry_evidence(
    result: &Value,
    read: impl Fn(&str) -> Option<Vec<u8>>,
    prose: bool,
) -> (provenance::Findings, Vec<String>) {
    let mut hits = Vec::new();
    let filename = regex(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$").unwrap();
    if result["outcome"] != "completed" || array(&result["artifacts"]).len() > 100 {
        return (provenance::Findings::default(), hits);
    }
    let mut findings = provenance::Findings::for_result(result);
    for artifact in array(&result["artifacts"]) {
        let name = s(&artifact["name"]);
        if !selected(artifact) || !filename.is_match(name) || (!prose && note_tex(artifact)) {
            continue;
        }
        let Some(bytes) = artifact["agent_path"].as_str().and_then(&read) else {
            continue;
        };
        if artifact["bytes"].as_u64() != Some(bytes.len() as u64)
            || artifact["sha256"] != outreach_canon::sha256(&bytes)
        {
            continue;
        }
        let raw = String::from_utf8_lossy(&bytes);
        if note_tex(artifact) {
            pronouns::tex(name, &raw, &mut hits);
        } else if let Ok(value) = metadata(name, &raw, prose, &mut hits) {
            findings.declarations(manifest_field(name).map_or(&value, |key| &value[key]));
        }
    }
    (findings, hits)
}

fn metadata(name: &str, raw: &str, prose: bool, hits: &mut Vec<String>) -> Result<Value> {
    if prose {
        pronouns::metadata(name, raw, hits)
    } else {
        outreach_canon::parse_unique(raw)
    }
}

#[derive(Default)]
pub(crate) struct Rules {
    pub(super) provenance: Option<provenance::Rule>,
    pub(super) pronouns: bool,
}

// A list contains at least two distinct forms. Stop at the first prose
// word so "him about her paper" cannot count as two examples.
fn pronoun_list(object: &str) -> bool {
    let mut first = None;
    for word in object.split(|c: char| !c.is_alphanumeric() && c != '_') {
        match word {
            "he" | "his" | "she" | "her" | "him" | "hers" => {
                if first.is_some_and(|previous| previous != word) {
                    return true;
                }
                first = Some(word);
            }
            "" | "and" | "or" => (),
            _ => break,
        }
    }
    false
}

fn prohibits_pronouns(note: &Value) -> Result<bool> {
    let abbreviations = regex(r"\b(?:e\.g|i\.e)\.")?;
    let gendered = r"gendered\s+(?:third[-\s]+person\s+)?pronouns?\b";
    let declaration = regex(&format!(
        r"\b(?:no\s+{gendered}|{gendered}\s+(?:are|is)\s+(?:not\s+allowed|forbidden)\b)"
    ))?;
    // Match the lead-in to the prohibited wording, including the person
    // in "call the author ..." or "refer to the author as ...".
    let person = r"\s+(?:(?:an?|the|any)\s+)?\w+";
    let reference = r"\b.*?\b(?:as|with|by|using)";
    let prohibition = regex(&format!(
        r"(?sx)\b(?:
            (?:never|(?:do|must)\s+not|don['’]t)\s+(?:use|write|refer{reference}|call{person})
          | avoid(?:\s+(?:using|writing|referring{reference}|calling{person}))?
          | use\s+surnames\s*,\s*not | rather\s+than
        )\b"
    ))?;
    let category = regex(&format!(r"^\W*(?:(?:a|any|the)\s+)?{gendered}"))?;
    let target = |text: &str| category.is_match(text) || pronoun_list(text);
    let examples = regex(r"\b(?:words?|forms?|pronouns?|such\s+as|like|for\s+example)\b")?;
    // Keep examples with their directive, without borrowing a list from
    // another instruction or a different sentence.
    Ok(array(&note["uplift_round"]["required_repairs"])
        .iter()
        .chain(array(&note["reader_acceptance"]["checklist"]))
        .any(|line| {
            let line = s(line).to_ascii_lowercase();
            let line = abbreviations.replace_all(&line, " for example ");
            line.split(['.', '!', '?', ';']).any(|clause| {
                declaration.is_match(clause)
                    || prohibition.find_iter(clause).any(|verb| {
                        let object = &clause[verb.end()..];
                        target(object)
                            || examples
                                .find_iter(object)
                                .any(|intro| target(&object[intro.end()..]))
                    })
            })
        }))
}

impl Rules {
    pub(crate) fn applies_to(&self, label: &str) -> bool {
        (label == PRONOUNS || self.provenance.is_some())
            && (!needs_excerpts(label) || self.pronouns)
    }

    pub(crate) fn read(workflow: &Value) -> Result<Option<Self>> {
        let provenance = provenance::Rule::read(workflow)?;
        let pronouns = prohibits_pronouns(&workflow["short_note"])?;
        Ok((provenance.is_some() || pronouns).then_some(Self {
            provenance,
            pronouns,
        }))
    }

    pub(crate) fn check(&self, result: &Value, files: &Value) -> Result<()> {
        let mut provenance = provenance::Findings::for_result(result);
        let mut hits = Vec::new();
        for a in array(&result["artifacts"]) {
            if !selected(a) {
                continue;
            }
            let name = s(&a["name"]);
            let raw = files[name]
                .as_str()
                .ok_or_else(|| Error::new("Missing short-note repair readback"))?;
            if note_tex(a) {
                if self.pronouns {
                    pronouns::tex(name, raw, &mut hits);
                }
                if let Some(rule) = &self.provenance {
                    rule.source(&mut provenance, raw, a["role"] == "note-tex")?;
                }
            } else {
                let value = metadata(name, raw, self.pronouns, &mut hits)?;
                if let Some(rule) = &self.provenance {
                    let fields = manifest_field(name).map_or(&value, |key| &value[key]);
                    rule.metadata(&mut provenance, fields);
                }
            }
        }
        let issue = self.provenance.as_ref().and_then(|_| provenance.issue());
        if issue.is_none() && hits.is_empty() {
            return Ok(());
        }
        Err(Error::new(self.prompt(
            issue,
            &provenance,
            !hits.is_empty(),
            &hits,
        )))
    }

    pub(crate) fn retry_prompt(
        &self,
        label: &str,
        previous: Option<&Value>,
        read: impl Fn(&str) -> Option<Vec<u8>>,
    ) -> String {
        let prose = needs_excerpts(label);
        let issue = label.split_once(" (").map(|(issue, _)| issue);
        let (findings, hits) = previous
            .map(|r| retry_evidence(r, read, prose))
            .unwrap_or_default();
        self.prompt(issue, &findings, prose, &hits)
    }

    fn prompt(
        &self,
        issue: Option<&str>,
        findings: &provenance::Findings,
        prose: bool,
        hits: &[String],
    ) -> String {
        let mut message = match (&self.provenance, issue) {
            (Some(rule), Some(issue)) => {
                rule.repair(issue, findings, if prose { BOTH } else { "" })
            }
            _ => format!("{PRONOUNS}."),
        };
        if prose {
            message.push_str("\nDo not use gendered pronouns for any person. Replace the pronoun with the person's surname or a citation such as \"[2, §3, p. 3]\".");
            if !hits.is_empty() {
                message.push_str("\nManuscript excerpts\n");
                message.push_str(&hits.join("\n"));
            }
            message.push('\n');
        } else {
            message.push(' ');
        }
        message + REBUILD
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{object, string};

    #[test]
    fn explicit_pronoun_rules_are_scoped_to_the_note_instructions() -> Result<()> {
        let mut workflow = object([("delivery", string("Never use gendered pronouns."))]);
        for (instruction, enabled) in [
            ("Check the source's pronouns.", false),
            ("Avoid first-person pronouns.", false),
            ("Do not replace pronouns in quotations.", false),
            ("Do not quote. The sample uses he or she.", false),
            ("Do not contact the author until he or she replies.", false),
            (
                "Do not reproduce the passage where he thanks his advisor.",
                false,
            ),
            ("Do not use the passage where he thanks his advisor.", false),
            ("Do not write to the author until he or she replies.", false),
            ("Do not call the author until he or she replies.", false),
            ("Never write to him about her paper.", false),
            ("Avoid writing to him about her paper.", false),
            ("Do not use the sentence “he thanks his advisor”.", false),
            ("Avoid repeating what he or she said.", false),
            ("Use names. The example mentions he and she.", false),
            ("Avoid repetition, e.g., when he thanks his advisor.", false),
            ("Never use citations. The words he and she appear.", false),
            ("Avoid he. She is an example.", false),
            ("Avoid he or HE, i.e. one pronoun.", false),
            ("Gendered pronouns are allowed.", false),
            (
                "Avoid repetition! Gendered pronouns appear in the source.",
                false,
            ),
            ("Avoid the word he here.", false),
            ("Avoid the form he or HE.", false),
            ("Avoid shell, there and historical.", false),
            ("Use names instead of pronouns.", false),
            (
                "Do not use gendered third-person pronouns for anyone.",
                true,
            ),
            ("Never refer to an author with a gendered pronoun.", true),
            ("Use the labels. Avoid he or she.", true),
            ("Use a citation; never write he, his, she or her.", true),
            ("Don't use ‘him’ or ‘hers’ in the example.", true),
            ("DON’T refer to the example with HIS or HER.", true),
            ("Never call the author 'he' or 'she'.", true),
            ("No gendered pronouns.", true),
            ("No gendered third-person pronouns in the abstract.", true),
            ("Gendered pronouns are not allowed.", true),
            ("Gendered pronouns are forbidden.", true),
            ("Use surnames, not he or she.", true),
            ("Use surnames rather than he or she.", true),
            ("You must not use he or she.", true),
            ("Avoid pronouns, e.g. he or she.", true),
            ("Do not use pronouns (i.e., ‘he’ or ‘she’).", true),
            ("Avoid e.g. he or she.", true),
            ("Do not use, e.g., he or she.", true),
            ("Avoid gender-specific terms, e.g., he or she.", true),
            ("Do not use these labels, i.e. he/him or she/her.", true),
            ("Avoid using pronouns such as he or she.", true),
            ("Avoid writing he or she.", true),
            ("Avoid referring to people as he or she.", true),
            ("Avoid calling the author he or she.", true),
            ("Avoid referring to a person with a gendered pronoun.", true),
            ("Do not use, e.g., gendered pronouns.", true),
            ("Do not use HE/HIM or she/her.", true),
            ("Do not refer to anyone as he or she.", true),
            ("Avoid the forms he, HE, she.", true),
        ] {
            workflow["short_note"]["reader_acceptance"]["checklist"] =
                Value::Array(vec![string(instruction)]);
            assert_eq!(Rules::read(&workflow)?.is_some(), enabled, "{instruction}");
        }
        workflow["short_note"]["reader_acceptance"]["checklist"] = Value::Array(vec![
            string("Never quote."),
            string("He and she are examples."),
        ]);
        assert!(Rules::read(&workflow)?.is_none());
        Ok(())
    }

    #[test]
    fn separate_rules_also_gate_retry_markers() -> Result<()> {
        let mut workflow = object([]);
        workflow["short_note"]["uplift_round"]["required_repairs"] =
            Value::Array(vec![string("Use one provenance sentence: 'Example.'")]);
        let rules = Rules::read(&workflow)?.unwrap();
        let provenance = "Missing provenance sentence (without Lean)";
        let both = format!("{provenance}{BOTH}");
        assert!(rules.applies_to(provenance));
        assert!(!rules.applies_to(PRONOUNS));
        assert!(!rules.applies_to(&both));
        workflow["short_note"]["reader_acceptance"]["checklist"] =
            Value::Array(vec![string("Avoid he or she.")]);
        let rules = Rules::read(&workflow)?.unwrap();
        assert!(rules.applies_to(&both));
        workflow["short_note"]["uplift_round"] = Value::Null;
        let rules = Rules::read(&workflow)?.unwrap();
        assert!(rules.applies_to(PRONOUNS));
        assert!(!rules.applies_to(provenance));
        assert!(!rules.applies_to(&both));
        Ok(())
    }

    #[test]
    fn pronoun_only_retries_reconstruct_verified_manifest_excerpts() -> Result<()> {
        let workflow = outreach_canon::parse(
            r#"{"short_note":{"uplift_round":{"required_repairs":["Avoid he or she."]}}}"#,
        )?;
        let mut artifacts = Vec::new();
        let mut files = object([]);
        for (name, text) in [
            ("metadata.json", r#"{"title":"He proved it."}"#),
            (
                "handoff.json",
                "{\n\"source_note\":{\"topic\":\"His method.\"}}",
            ),
            (
                "note-v7.json",
                "{\n\"metadata\":{\n\"summary\":\"We use her proof.\"}}",
            ),
            ("unrelated.json", r#"{"title":"His unrelated title."}"#),
        ] {
            files[name] = string(text);
            artifacts.push(object([
                ("name", string(name)),
                ("role", string("evidence")),
                ("agent_path", string(name)),
                ("bytes", text.len().into()),
                ("sha256", string(outreach_canon::sha256(text.as_bytes()))),
            ]));
        }
        let result = object([
            ("outcome", string("completed")),
            ("artifacts", Value::Array(artifacts)),
        ]);
        let rules = Rules::read(&workflow)?.unwrap();
        let error = rules.check(&result, &files).unwrap_err().to_string();
        let read = |name: &str| Some(s(&files[name]).as_bytes().to_vec());
        let (_, hits) = retry_evidence(&result, read, true);
        assert_eq!(
            hits,
            [
                "metadata.json:1: title: He proved it.",
                "handoff.json:2: topic: His method.",
                "note-v7.json:3: summary: We use her proof.",
            ]
        );
        assert_eq!(error, rules.retry_prompt(PRONOUNS, Some(&result), read));
        files["handoff.json"] = string("{\n\"source_note\":{\"topic\":\"Her method.\"}}");
        let (_, checked) = retry_evidence(
            &result,
            |name| Some(s(&files[name]).as_bytes().to_vec()),
            true,
        );
        assert_eq!(checked, [hits[0].clone(), hits[2].clone()]);
        Ok(())
    }
}
