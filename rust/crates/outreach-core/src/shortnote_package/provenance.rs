//! Result contract for the closing sentence in a final short note. This runs
//! before presentation lint, whose BOUNCE would spend a review revision.
use crate::{Result, Value, array, regex, s, truth};

const MISSING: &str = "Missing provenance sentence";
const DUPLICATE: &str = "Duplicate provenance sentence";
const MISPLACED: &str = "Misplaced provenance sentence";
const WRONG: &str = "Wrong provenance sentence variant";
const METADATA: &str = "Remove the provenance sentence from metadata";

/// Local retry markers may carry only a fixed diagnostic and variant. Never
/// trust a quoted sentence from a marker, an exception or a prior result.
pub(crate) fn repair_label(message: &str) -> Option<&str> {
    let label = message.split('.').next()?;
    let (issue, variant) = label.split_once(" (")?;
    (matches!(issue, MISSING | DUPLICATE | MISPLACED | WRONG | METADATA)
        && matches!(variant, "with Lean)" | "without Lean)"))
    .then_some(label)
}

pub(crate) struct Rule {
    lean: String,
    written: String,
}

fn normalized(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[derive(Default)]
pub(super) struct Findings {
    lean: bool,
    metadata: bool,
    occurrences: usize,
    closes: bool,
    has_lean_sentence: bool,
}

impl Rule {
    /// The policy quotes a complete sentence, then specifies the omission.
    /// Match the quote after the period, not an apostrophe inside the prose.
    pub(crate) fn read(workflow: &Value) -> Result<Option<Self>> {
        let repairs = &workflow["short_note"]["uplift_round"]["required_repairs"];
        let quoted = regex(r#"(?i)\bprovenance sentence\b[^:]*:\s*['"“‘](.+?\.)['"”’]"#)?;
        for repair in array(repairs) {
            let instruction = normalized(s(repair));
            let Some(sentence) = quoted.captures(&instruction) else {
                continue;
            };
            let lean = sentence[1].to_owned();
            let written = if regex(r"(?i)\b(?:drop|omit) the Lean clause\b")?.is_match(&instruction)
            {
                // Remove the coordinated Lean clause up to the next punctuation
                // mark. The wording on both sides comes from this same pin.
                regex(r" and (?:the )?Lean\b[^,;.]*")?
                    .replace(&lean, "")
                    .into_owned()
            } else {
                lean.clone()
            };
            return Ok(Some(Self { lean, written }));
        }
        Ok(None)
    }

    pub(super) fn source(&self, findings: &mut Findings, raw: &str, note_tex: bool) -> Result<()> {
        let text = tex(raw)?;
        let count = text.matches(&self.lean).count();
        findings.has_lean_sentence |= count > 0;
        findings.occurrences += count;
        if self.lean != self.written {
            findings.occurrences += text.matches(&self.written).count();
        }
        if note_tex {
            // A provenance claim cannot be its own evidence of Lean coverage.
            let body = text.replace(&self.lean, " ").replace(&self.written, " ");
            findings.lean |= claims_lean(&body)?;
            findings.closes |= closes_verification(&text, [&self.lean, &self.written])?;
        }
        Ok(())
    }

    pub(super) fn metadata(&self, findings: &mut Findings, fields: &Value) -> Result<()> {
        findings.metadata |= contains_sentence(fields, [&self.lean, &self.written]);
        findings.lean |= truth(&fields["formal_declarations"])
            || regex(r"(?i)\.lean(?:$|[?#])")?.is_match(s(&fields["evidence_url"]));
        Ok(())
    }

    pub(super) fn issue(&self, findings: Findings) -> Option<String> {
        let issue = if findings.metadata {
            METADATA
        } else if findings.occurrences == 0 {
            MISSING
        } else if findings.occurrences > 1 {
            DUPLICATE
        } else if self.lean != self.written && findings.has_lean_sentence != findings.lean {
            WRONG
        } else if !findings.closes {
            MISPLACED
        } else {
            return None;
        };
        let variant = if findings.lean {
            "with Lean"
        } else {
            "without Lean"
        };
        Some(format!("{issue} ({variant})"))
    }

    pub(crate) fn repair(&self, label: &str) -> String {
        let sentence = if label.contains("(with Lean)") {
            &self.lean
        } else {
            &self.written
        };
        // Put the literal first after the label for the 300-character hold
        // summary. The agent always receives the full error.
        format!(
            "{label}.\n{sentence}\n\
             Use this sentence exactly once to close the Verification and scope section. Keep it out of the \
             title, abstract and metadata. The pinned workflow requires this exception to the \
             general rule on process wording."
        )
    }
}

fn contains_sentence(value: &Value, variants: [&str; 2]) -> bool {
    match value {
        Value::String(text) => {
            let text = normalized(text);
            variants.iter().any(|v| text.contains(*v))
        }
        Value::Array(items) => items.iter().any(|v| contains_sentence(v, variants)),
        Value::Object(fields) => fields.values().any(|v| contains_sentence(v, variants)),
        _ => false,
    }
}

fn tex(source: &str) -> Result<String> {
    // Consume escaped control symbols first (\% is text, \\% starts a comment).
    let comments = regex(r"\\[\\%~]|%[^\r\n]*(?:\r?\n[ \t]*)?|~")?;
    let visible = comments.replace_all(source, |m: &regex::Captures<'_>| match &m[0] {
        "~" => " ".to_owned(),
        comment if comment.starts_with('%') => String::new(),
        other => other.to_owned(),
    });
    let end = regex(r"\\(?:end\s*\{document\}|endinput\b)")?;
    let content = &visible[..end.find(&visible).map_or(visible.len(), |m| m.start())];
    Ok(normalized(content))
}

fn closes_verification(text: &str, variants: [&str; 2]) -> Result<bool> {
    // Count copies in the preamble and abstract, but neither can supply the
    // required closing sentence. TeX fragments may omit the document wrapper.
    let front = regex(r"\\(?:begin\s*\{document\}|end\s*\{abstract\})")?;
    let text = &text[front.find_iter(text).last().map_or(0, |m| m.end())..];
    let heading = regex(
        r"(?i)\\((?:sub){0,2}section)\*?\s*(?:\[[^\]]*\]\s*)?\{\s*Verification and scope\s*\}",
    )?;
    let boundary = regex(concat!(
        r"\\(?:((?:sub){0,2}section)|appendix|bibliography(?:style)?|printbibliography)\b",
        r"|\\begin\s*\{thebibliography\}",
    ))?;
    for section in heading.captures_iter(text) {
        let tail = &text[section.get(0).unwrap().end()..];
        // A subsection inside Verification and scope is part of that section.
        let next = boundary
            .captures_iter(tail)
            .find(|b| b.get(1).is_none_or(|kind| kind.len() <= section[1].len()));
        let body = tail[..next.map_or(tail.len(), |b| b.get(0).unwrap().start())].trim_end();
        if variants.iter().any(|sentence| {
            body.strip_suffix(*sentence)
                .is_some_and(|before| before.is_empty() || before.ends_with([' ', '}']))
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn claims_lean(body: &str) -> Result<bool> {
    // The workflow requires pinned file links and a statement of scope. A gap
    // list (even an empty one) is not a declaration of formalization.
    let body = body.split(r"\begin{thebibliography}").next().unwrap_or("");
    if regex(r"(?i)https?://[^\s}]+\.lean(?:[?#}\s]|$)")?.is_match(body) {
        return Ok(true);
    }
    let evidence = regex(concat!(
        r"(?i)\.lean\b|\bLean(?: 4)?[- ](?:to )?(?:formal\w*|proofs?|declarations?|",
        r"verified|verification|checked|proves?|verifies|verify|checks?|files?|theorems?)\b",
        r"|\b(?:formali[sz]\w*|verified|checked|proved|proven|proofs?|verification)\b",
        r"[^,;.]* (?:in|by|with|using) Lean\b",
    ))?;
    let negative = regex(r"(?i)\b(?:no|not|without|neither|lacks?|unavailable|absent)\b")?;
    let clauses = regex(r"(?i)[;,]|\.\s|\b(?:but|while|whereas)\b")?;
    Ok(clauses
        .split(body)
        .any(|claim| evidence.is_match(claim) && !negative.is_match(claim)))
}

#[cfg(test)]
mod tests {
    use super::super::repair::Rules;
    use super::*;
    use crate::{object, string};
    use outreach_canon::parse;

    const LEAN: &str =
        "Our examples' authors wrote the argument and the Lean implementation, then checked it.";
    const WRITTEN: &str = "Our examples' authors wrote the argument, then checked it.";
    const HEADING: &str = r"\section*{Verification and scope}";

    fn rule() -> Rule {
        let mut workflow = object([]);
        workflow["short_note"]["uplift_round"]["required_repairs"] = Value::Array(vec![
            string("Verify the references."),
            string(format!(
                "Link the checked files. Close with one plain provenance sentence, adapted only to the facts: '{LEAN}' (drop the Lean clause when there is none). State it once."
            )),
        ]);
        Rule::read(&workflow).unwrap().unwrap()
    }

    fn check(source: &str, extra: &[(&str, &str)]) -> Result<()> {
        let mut files = object([]);
        let mut artifacts = Vec::new();
        for (name, text) in [("draft.tex", source)].iter().chain(extra) {
            files[*name] = string(*text);
            artifacts.push(object([
                ("name", string(*name)),
                (
                    "role",
                    string(if name.ends_with(".tex") {
                        "note-tex"
                    } else {
                        "evidence"
                    }),
                ),
            ]));
        }
        Rules {
            provenance: Some(rule()),
        }
        .check(&object([("artifacts", Value::Array(artifacts))]), &files)
    }

    #[test]
    fn rule_is_optional_and_follows_the_quoted_pin() -> Result<()> {
        let mut workflow = parse(
            r#"{"short_note":{"uplift_round":{"required_repairs":["Use a precise verification section."]}}}"#,
        )?;
        assert!(Rule::read(&workflow)?.is_none());
        assert_eq!(rule().lean, LEAN);
        assert_eq!(rule().written, WRITTEN);
        workflow["short_note"]["uplift_round"]["required_repairs"][0] =
            string("Close with one provenance sentence: “The revised   wording stands.”");
        let rule = Rule::read(&workflow)?.unwrap();
        assert_eq!(rule.written, "The revised wording stands.");
        assert_eq!(rule.lean, rule.written);
        Ok(())
    }

    #[test]
    fn long_sentence_is_visible_in_the_hold_summary() {
        let sentence = format!("Our example covers {}.", "one case, ".repeat(21));
        let rule = Rule {
            lean: sentence.clone(),
            written: sentence.clone(),
        };
        for issue in [MISSING, DUPLICATE, MISPLACED, WRONG, METADATA] {
            let label = format!("{issue} (without Lean)");
            let error = rule.repair(&label);
            assert_eq!(repair_label(&error), Some(label.as_str()));
            assert!(
                error
                    .chars()
                    .take(300)
                    .collect::<String>()
                    .contains(&sentence)
            );
        }
    }

    #[test]
    fn only_the_last_sentence_in_the_verification_section_counts() -> Result<()> {
        let source =
            format!("\\section[Scope]{{Verification\nand scope}} 5\\% checked.\n{WRITTEN}");
        for boundary in [
            r"\end{document}",
            r"\section{Next}",
            r"\appendix",
            r"\bibliographystyle{plain}",
            r"\begin{thebibliography}{9}",
            r"\printbibliography",
        ] {
            check(&format!("{source} % {LEAN}\n{boundary}"), &[])?;
        }
        check(&source.replace("authors wrote", "authors~wrote"), &[])?;
        check(&source.replace("argument", "argu%\n  ment"), &[])?;
        check(&format!(r"{HEADING}\subsection{{Details}}{WRITTEN}"), &[])?;
        for invalid in [
            format!(r"\title{{{WRITTEN}}}{HEADING}"),
            format!(r"\begin{{abstract}}{HEADING}{WRITTEN}\section{{Proof}}\end{{abstract}}"),
            format!(r"{HEADING}\section{{Introduction}}{WRITTEN}"),
            format!(r"{source}\subsection{{Details}}Further claims."),
            format!("{source} Another claim."),
            format!(r"\end{{document}}{source}"),
            format!(r"{HEADING} % {WRITTEN}"),
        ] {
            let error = check(&invalid, &[]).unwrap_err().to_string();
            assert!(error.contains(WRITTEN), "{error}");
        }
        Ok(())
    }

    #[test]
    fn both_variants_and_all_selected_sources_count() {
        let source = format!("{HEADING}{WRITTEN}");
        for second in [LEAN, WRITTEN] {
            let error = check(&source, &[("other.tex", second)]).unwrap_err();
            assert!(error.to_string().starts_with(DUPLICATE));
        }
        assert!(check(&source, &[("note.log", LEAN), ("evidence.md", WRITTEN)]).is_ok());
    }

    #[test]
    fn an_unrelated_note_tex_cannot_supply_the_required_closing() -> Result<()> {
        let result = parse(
            r#"{"artifacts":[{"name":"current.tex","role":"note-tex"},
                                            {"name":"note.tex","role":"evidence"}]}"#,
        )?;
        let files = object([
            ("current.tex", string(HEADING)),
            ("note.tex", string(format!("{HEADING}{WRITTEN}"))),
        ]);
        assert!(
            Rules {
                provenance: Some(rule())
            }
            .check(&result, &files)
            .unwrap_err()
            .to_string()
            .starts_with(MISPLACED)
        );
        Ok(())
    }

    #[test]
    fn metadata_can_claim_formalization_but_must_never_contain_the_sentence() -> Result<()> {
        for (name, key) in [
            ("metadata.json", None),
            ("handoff.json", Some("source_note")),
            ("note-v2.json", Some("metadata")),
        ] {
            let wrap = |entry: Value| {
                let value = key.map_or_else(|| entry.clone(), |k| object([(k, entry.clone())]));
                outreach_canon::canonical(&value).unwrap()
            };
            let leak = wrap(object([("abstract", string(WRITTEN.replace(' ', "\n\t")))]));
            let error = check(&format!("{HEADING}{WRITTEN}"), &[(name, &leak)]).unwrap_err();
            assert!(error.to_string().starts_with(METADATA));
            let evidence = wrap(object([(
                "evidence_url",
                string("https://example.invalid/Sample.lean#L2"),
            )]));
            check(&format!("{HEADING}{LEAN}"), &[(name, &evidence)])?;
        }
        Ok(())
    }

    #[test]
    fn scope_evidence_is_independent_of_the_disclosure() -> Result<()> {
        for body in [
            "We formalized the lemma in Lean 4.",
            "The endpoint has a Lean-checked proof.",
            "There is no proof of the extension, but Lean proves the finite case.",
            r"\href{https://example.invalid/Sample.lean#L2}{Proof}",
            r"\url{https://example.invalid/Sample.lean} proves the lemma and not its converse.",
        ] {
            assert!(claims_lean(body)?, "{body}");
        }
        for body in [
            "There is no Lean formalization.",
            "Lean proofs are not claimed.",
            "The result has not been formalised in Lean.",
            "The finite checks use integer arithmetic.",
            r"\begin{thebibliography}{1} Example. A Lean formalization.",
        ] {
            assert!(!claims_lean(body)?, "{body}");
        }
        let error = check(&format!("{HEADING}{LEAN}"), &[])
            .unwrap_err()
            .to_string();
        assert!(error.starts_with(WRONG) && error.contains(WRITTEN));
        Ok(())
    }
}
