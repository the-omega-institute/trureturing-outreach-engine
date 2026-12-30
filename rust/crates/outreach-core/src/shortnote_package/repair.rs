//! Final-note contract checks run together, before any immutable upload and
//! again on verified readback. They share the existing result repair budget.
use super::{pronouns, provenance};
use crate::{Result, Value, array, regex, s};
use outreach_canon::Error;

const PRONOUNS: &str = "Gendered third-person pronouns";
const BOTH: &str = " and gendered third-person pronouns";
const REBUILD: &str = "Rebuild the PDF and update the artifact sizes and SHA-256 hashes.";

/// Only a fixed label can cross the local failure marker boundary.
pub(crate) fn label(message: &str) -> Option<&str> {
    let label = message.split('.').next()?;
    if label == PRONOUNS {
        return Some(label);
    }
    provenance::repair_label(label.strip_suffix(BOTH).unwrap_or(label)).map(|_| label)
}

pub(crate) fn needs_excerpts(label: &str) -> bool {
    label == PRONOUNS || label.ends_with(BOTH)
}

fn note_tex(artifact: &Value) -> bool {
    artifact["role"] == "note-tex" || artifact["name"] == "note.tex"
}

/// Retry markers and arbitrary exception strings are not manuscript evidence.
/// Recompute excerpts from the selected, checksum-matching repair members.
pub(crate) fn excerpts(result: &Value, read: impl Fn(&str) -> Option<Vec<u8>>) -> Vec<String> {
    let mut hits = Vec::new();
    let filename = regex(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$").unwrap();
    if result["outcome"] != "completed" || array(&result["artifacts"]).len() > 100 {
        return hits;
    }
    for artifact in array(&result["artifacts"]) {
        let name = s(&artifact["name"]);
        let tex = note_tex(artifact);
        if (!tex && name != "metadata.json") || !filename.is_match(name) {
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
        if tex {
            pronouns::tex(name, &raw, &mut hits);
        } else {
            let _ = pronouns::metadata(&raw, &mut hits);
        }
    }
    hits
}

pub(crate) struct Rules {
    pub(super) provenance: Option<provenance::Rule>,
}

impl Rules {
    pub(crate) fn applies_to(&self, label: &str) -> bool {
        self.provenance.is_some() || label == PRONOUNS
    }

    pub(crate) fn read(workflow: &Value) -> Result<Option<Self>> {
        let provenance = provenance::Rule::read(workflow)?;
        // In pins without a separate pronoun rule, the quoted provenance
        // requirement enables both checks. A pronoun-only pin never imposes
        // a closing sentence. Look only in short-note instructions.
        if provenance.is_none() {
            let note = &workflow["short_note"];
            // Match directives, not a description of the pronouns in a source
            // or a rule about first-person writing.
            let prohibition = regex(concat!(
                r"(?i)\b(?:no|avoid|never|(?:do|must)\s+not|don['’]t|remove|replace|without|",
                r"instead\s+of|in\s+place\s+of|rather\s+than)\s+",
                r"(?:[^.!?;]*\b(?:gendered|gender[- ]specific|third[- ]person)\b[^.!?;]*",
                r"|(?:(?:use|using|the|of|all|any|a|an|personal)\s+)*)\bpronouns?\b",
                r"|\b(?:gendered|third[- ]person|gender[- ]specific)\b[^.!?;]*\bpronouns?\b",
                r"[^.!?;]*\b(?:forbidden|prohibited|not allowed|must not)\b",
            ))?;
            if !array(&note["uplift_round"]["required_repairs"])
                .iter()
                .chain(array(&note["reader_acceptance"]["checklist"]))
                .any(|line| prohibition.is_match(s(line)))
            {
                return Ok(None);
            }
        }
        Ok(Some(Self { provenance }))
    }

    pub(crate) fn selected(&self, a: &Value, files: &Value) -> bool {
        let name = s(&a["name"]);
        note_tex(a)
            || name == "metadata.json"
            || (self.provenance.is_some() && name.ends_with(".json") && files.get(name).is_some())
    }

    pub(crate) fn check(&self, result: &Value, files: &Value) -> Result<()> {
        let mut provenance = provenance::Findings::default();
        let mut hits = Vec::new();
        for a in array(&result["artifacts"]) {
            if !self.selected(a, files) {
                continue;
            }
            let name = s(&a["name"]);
            let raw = files[name]
                .as_str()
                .ok_or_else(|| Error::new("Missing short-note repair readback"))?;
            if note_tex(a) {
                pronouns::tex(name, raw, &mut hits);
                if let Some(rule) = &self.provenance {
                    rule.source(&mut provenance, raw, a["role"] == "note-tex")?;
                }
            } else {
                let value = if name == "metadata.json" {
                    pronouns::metadata(raw, &mut hits)?
                } else {
                    outreach_canon::parse_unique(raw)?
                };
                if let Some(rule) = &self.provenance {
                    let fields = match name {
                        "metadata.json" => &value,
                        "handoff.json" => &value["source_note"],
                        _ => &value["metadata"],
                    };
                    rule.metadata(&mut provenance, fields)?;
                }
            }
        }
        let issue = self
            .provenance
            .as_ref()
            .and_then(|rule| rule.issue(provenance));
        let label = match (issue, hits.is_empty()) {
            (None, true) => return Ok(()),
            (Some(label), true) => label,
            (Some(label), false) => label + BOTH,
            (None, false) => PRONOUNS.to_owned(),
        };
        Err(Error::new(self.prompt(&label, &hits)))
    }

    pub(crate) fn prompt(&self, label: &str, hits: &[String]) -> String {
        let mut message = match &self.provenance {
            Some(rule) if label != PRONOUNS => rule.repair(label),
            _ => format!("{label}."),
        };
        if needs_excerpts(label) {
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
        let mut workflow = object([("delivery", string("No gendered pronouns."))]);
        for (instruction, enabled) in [
            ("Check the source's pronouns.", false),
            ("Avoid first-person pronouns.", false),
            (
                "No unresolved references. The example discusses pronouns.",
                false,
            ),
            (
                "Do not use gendered third-person pronouns for anyone.",
                true,
            ),
            ("Never refer to an author with a gendered pronoun.", true),
            ("Use names instead of pronouns.", true),
            ("Gendered pronouns are forbidden.", true),
        ] {
            workflow["short_note"]["reader_acceptance"]["checklist"] =
                Value::Array(vec![string(instruction)]);
            assert_eq!(Rules::read(&workflow)?.is_some(), enabled, "{instruction}");
        }
        Ok(())
    }
}
