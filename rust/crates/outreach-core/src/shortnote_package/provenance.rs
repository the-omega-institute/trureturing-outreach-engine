//! Result contract for the closing sentence in a final short note. This runs
//! before presentation lint, whose BOUNCE would spend a review revision.
use super::tex::{after_comment, inactive};
use crate::{Result, Value, array, regex, s, truth};
use outreach_canon::Error;
use regex::Regex;
use std::sync::LazyLock;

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
        && matches!(
            variant,
            "with Lean)" | "without Lean)" | "either variant)" | "fixed wording)"
        ))
    .then_some(label)
}

pub(crate) struct Rule {
    lean: String,
    written: String,
}

fn normalized(text: &str) -> String {
    // Remove only braces belonging to font commands. Track groups in one
    // pass so nesting does not require repeated replacements or recursion.
    static GROUP: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\\(?:emph|textit|textbf|texttt|textsf|textrm|textsc)\s*\{|\\.|[{}]").unwrap()
    });
    let mut fonts = Vec::new();
    let mut plain = String::new();
    let mut start = 0;
    for token in GROUP.find_iter(text) {
        let strip = match token.as_str() {
            "}" => fonts.pop().unwrap_or(false),
            r"\{" | r"\}" => false,
            group if group.ends_with('{') => {
                let font = group != "{";
                fonts.push(font);
                font
            }
            _ => false,
        };
        if strip {
            plain.push_str(&text[start..token.start()]);
            start = token.end();
        }
    }
    let text = if start == 0 || fonts.contains(&true) {
        text
    } else {
        plain.push_str(&text[start..]);
        &plain
    };
    text.replace('’', "'")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Default)]
pub(super) struct Findings {
    requires_lean: bool,
    metadata: bool,
    occurrences: usize,
    closes: bool,
    has_lean_sentence: bool,
}

impl Findings {
    pub(super) fn for_result(result: &Value) -> Self {
        // Only a deliverable of this task or its declared formal results can
        // select the Lean wording. A citation or a URL can name someone else's work.
        Self {
            requires_lean: array(&result["artifacts"])
                .iter()
                .any(|a| s(&a["name"]).ends_with(".lean")),
            ..Self::default()
        }
    }

    pub(super) fn declarations(&mut self, fields: &Value) {
        self.requires_lean |= truth(&fields["formal_declarations"]);
    }

    pub(super) fn issue(&self) -> Option<&'static str> {
        if self.metadata {
            Some(METADATA)
        } else if self.occurrences == 0 {
            Some(MISSING)
        } else if self.occurrences > 1 {
            Some(DUPLICATE)
        } else if self.requires_lean && !self.has_lean_sentence {
            Some(WRONG)
        } else if !self.closes {
            Some(MISPLACED)
        } else {
            None
        }
    }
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
                let shortened = regex(r" and (?:the )?Lean\b[^,;.]*")?
                    .replace(&lean, "")
                    .into_owned();
                if shortened == lean {
                    return Err(Error::new(
                        "Invalid pinned short-note workflow: cannot drop the Lean clause",
                    ));
                }
                shortened
            } else {
                lean.clone()
            };
            return Ok(Some(Self { lean, written }));
        }
        Ok(None)
    }

    pub(super) fn source(&self, findings: &mut Findings, raw: &str, note_tex: bool) -> Result<()> {
        let text = tex(raw);
        let count = text.matches(&self.lean).count();
        findings.has_lean_sentence |= count > 0;
        findings.occurrences += count;
        if self.lean != self.written {
            findings.occurrences += text.matches(&self.written).count();
        }
        if note_tex {
            findings.closes |= closes_verification(&text, [&self.lean, &self.written])?;
        }
        Ok(())
    }

    pub(super) fn metadata(&self, findings: &mut Findings, fields: &Value) {
        findings.metadata |= contains_sentence(fields, [&self.lean, &self.written]);
        findings.declarations(fields);
    }

    pub(super) fn repair(&self, issue: &str, findings: &Findings, suffix: &str) -> String {
        // A retry may have a saved diagnosis from a gate that inferred the
        // variant from prose. Only current structured evidence selects it.
        let issue = if issue == WRONG && !findings.requires_lean {
            "Check the provenance sentence"
        } else {
            issue
        };
        let variant = if self.lean == self.written {
            "fixed wording"
        } else if findings.requires_lean {
            "with Lean"
        } else {
            "either variant"
        };
        // Put the literal first after the label for the 300-character hold
        // summary. The agent always receives the full error.
        let wording = if self.lean == self.written || findings.requires_lean {
            self.lean.clone()
        } else {
            format!(
                "{}\nOR\n{}\nChoose the wording that accurately describes this note.",
                self.written, self.lean
            )
        };
        format!(
            "{issue} ({variant}){suffix}.\n{wording}\n\
             Use exactly one provenance sentence to close the Verification and scope section. Keep it out of the \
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

fn tex(mut rest: &str) -> String {
    // A control symbol consumes its backslash before we consider percent or
    // tilde. Ignore invisible text before looking for section or document ends.
    static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\\begin\s*\{comment\}|\\end\s*\{document\}|\\[a-zA-Z@]+\*?|\\.|[%~]").unwrap()
    });
    static END_COMMENT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\\end\s*\{comment\}").unwrap());
    let mut visible = String::new();
    while let Some(token) = TOKEN.find(rest) {
        visible.push_str(&rest[..token.start()]);
        let command = token.as_str();
        rest = &rest[token.end()..];
        match command {
            "%" => rest = after_comment(rest),
            "~" => visible.push(' '),
            r"\endinput" => return normalized(&visible),
            _ if command.ends_with("{document}") => return normalized(&visible),
            _ if command.ends_with("{comment}") => {
                rest = END_COMMENT.find(rest).map_or("", |m| &rest[m.end()..]);
            }
            _ => match inactive(command.trim_end_matches('*'), rest, true) {
                Some(tail) => rest = tail,
                None => visible.push_str(command),
            },
        }
    }
    visible.push_str(rest);
    normalized(&visible)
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
    // Only labels, non-prose layout and environment closures may trail the sentence.
    // Anchor the complete suffix so intervening text cannot be skipped.
    static LAYOUT: LazyLock<Regex> = LazyLock::new(|| {
        let length = concat!(
            r"[+-]?(?:(?:[0-9]*\.)?[0-9]+\s*(?:pt|em|ex|cm|mm|in|bp|pc|dd|cc|sp|fil{1,3})",
            r"|(?:(?:[0-9]*\.)?[0-9]+\s*)?\\(?:(?:small|med|big)skipamount|baselineskip|parskip))"
        );
        Regex::new(&format!(
            concat!(
                r"(?:\\(?:(?:smallskip|medskip|bigskip|vfill|par|newpage|clearpage|cleardoublepage)\b",
                r"|(?:no)?break\b|(?:no)?pagebreak\b(?:\s*\[[0-4]\])?",
                r"|(?:vspace\*?|addvspace|label)\s*\{{[^{{}}]*\}}",
                r"|vskip\s*{0}(?:\s*plus\s*{0})?(?:\s*minus\s*{0})?",
                r"|end\s*\{{[a-zA-Z0-9@*:-]+\}})\s*)+\z"
            ),
            length
        ))
        .unwrap()
    });
    static REMARK: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\\begin\s*\{remark\*?\}\s*\[[^\]]*\]\z").unwrap());
    for section in heading.captures_iter(text) {
        let tail = &text[section.get(0).unwrap().end()..];
        // A subsection inside Verification and scope is part of that section.
        let next = boundary
            .captures_iter(tail)
            .find(|b| b.get(1).is_none_or(|kind| kind.len() <= section[1].len()));
        let body = tail[..next.map_or(tail.len(), |b| b.get(0).unwrap().start())].trim_end();
        let body = LAYOUT
            .find(body)
            .map_or(body, |m| body[..m.start()].trim_end());
        if variants.iter().any(|sentence| {
            body.strip_suffix(*sentence).is_some_and(|before| {
                before.is_empty() || before.ends_with([' ', '}']) || REMARK.is_match(before)
            })
        }) {
            return Ok(true);
        }
    }
    Ok(false)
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
            ..Rules::default()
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
        workflow["short_note"]["uplift_round"]["required_repairs"][0] = string(
            "Use one provenance sentence: 'The examples are checked.' (drop the Lean clause).",
        );
        assert!(
            matches!(Rules::read(&workflow), Err(error) if error.to_string().contains("Lean clause"))
        );
        Ok(())
    }

    #[test]
    fn long_sentence_is_visible_in_the_hold_summary() {
        let sentence = format!("Our example covers {}.", "one case, ".repeat(21));
        let rule = Rule {
            lean: sentence.clone(),
            written: WRITTEN.to_owned(),
        };
        let findings = Findings {
            requires_lean: true,
            ..Findings::default()
        };
        for issue in [MISSING, DUPLICATE, MISPLACED, WRONG, METADATA] {
            let label = format!("{issue} (with Lean)");
            let error = rule.repair(issue, &findings, "");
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
    fn typography_and_layout_do_not_change_the_closing_sentence() -> Result<()> {
        let nested = WRITTEN.replace("argument", r"\textbf{\emph{argument}}");
        check(&format!(r"{HEADING}\textrm{{{nested}}}"), &[])?;
        assert_eq!(
            normalized(r"\emph{one \textit{two} \{three\} \cite{x}}"),
            r"one two \{three\} \cite{x}"
        );
        assert!(check(&format!(r"{HEADING}\emph{{{WRITTEN}"), &[]).is_err());
        for font in [
            "emph", "textit", "textbf", "texttt", "textsf", "textrm", "textsc",
        ] {
            let styled = WRITTEN
                .replace('\'', "’")
                .replace("argument", &format!(r"\{font}{{argument}}"));
            check(
                &format!(r"{HEADING}\begin{{remark}}{styled}\end{{remark}}"),
                &[],
            )?;
            let metadata = object([("abstract", string(styled))]);
            let raw = outreach_canon::canonical(&metadata)?;
            let error =
                check(&format!("{HEADING}{WRITTEN}"), &[("metadata.json", &raw)]).unwrap_err();
            assert!(error.to_string().starts_with(METADATA), "{error}");
        }
        for tail in [
            r"\label{sec:verification}",
            r" \label {scope-final}\par\end{remark}\section{Next} More.",
            r"\smallskip \medskip \bigskip",
            r"\vspace{1em}\vspace*{2pt} \vfill",
            r"\addvspace{1ex}\vskip 3pt\vskip\medskipamount",
            r"\vskip 2pt plus 1pt minus 1pt\vskip .5\baselineskip\vskip\parskip",
            r"\nobreak\vfill\break",
            r"\par\newpage\bibliographystyle{plain}",
            r"\pagebreak[3]\clearpage",
            r"\end{remark}\par \section*{Acknowledgements} More.",
        ] {
            check(&format!("{HEADING}{WRITTEN}{tail}"), &[])?;
            let error =
                check(&format!(r"{HEADING}{WRITTEN}\par Later prose.{tail}"), &[]).unwrap_err();
            assert!(error.to_string().starts_with(MISPLACED), "{error}");
        }
        for invalid in [
            r"\label{scope} Later prose.",
            r"\label{missing-end",
            r"\labelled{scope}",
        ] {
            let error = check(&format!("{HEADING}{WRITTEN}{invalid}"), &[]).unwrap_err();
            assert!(error.to_string().starts_with(MISPLACED), "{error}");
        }
        check(
            &format!(r"{HEADING}\begin{{remark}}[Scope]{WRITTEN}\end{{remark}}"),
            &[],
        )?;
        check(&format!(r"{HEADING}\iffalse hidden\else {WRITTEN}\fi"), &[])?;
        Ok(())
    }

    #[test]
    fn invisible_copies_neither_satisfy_nor_duplicate_the_sentence() -> Result<()> {
        for hidden in [
            format!("% {WRITTEN}\n"),
            format!(r"\begin{{comment}}{WRITTEN}\end{{comment}}"),
            format!(r"\iffalse {WRITTEN} \fi"),
            format!(r"\iffalse \iffalse ignored\fi {WRITTEN} \end{{document}} \fi"),
            format!(r"\iffalse $A \iff B$ {WRITTEN}\fi"),
            format!(r"\newcommand{{\unused}}{{{WRITTEN}}}"),
        ] {
            let error = check(&format!("{HEADING}{hidden}"), &[]).unwrap_err();
            assert!(error.to_string().starts_with(MISSING), "{hidden}: {error}");
            check(&format!("{HEADING}{hidden} {WRITTEN}"), &[])?;
            check(&format!("{HEADING}{WRITTEN} {hidden}"), &[])?;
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
                provenance: Some(rule()),
                ..Rules::default()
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
            check(&format!("{HEADING}{WRITTEN}"), &[(name, &evidence)])?;
            let declared = wrap(object([(
                "formal_declarations",
                Value::Array(vec![string("Example.bound")]),
            )]));
            let error = check(&format!("{HEADING}{WRITTEN}"), &[(name, &declared)]).unwrap_err();
            assert!(error.to_string().starts_with(WRONG), "{error}");
            check(&format!("{HEADING}{LEAN}"), &[(name, &declared)])?;
        }
        Ok(())
    }

    #[test]
    fn only_the_tasks_own_structured_evidence_selects_a_variant() -> Result<()> {
        for body in [
            r"Example formalized the classical case in Lean~\cite{s}.",
            "We give a lean proof of the lemma.",
            r"\href{https://example.invalid/Sample.lean#L2}{An earlier proof}.",
            "There is no Lean formalization.",
            "We formalized the lemma in Lean 4.",
            "",
        ] {
            for variant in [WRITTEN, LEAN] {
                check(&format!("{body} {HEADING}{variant}"), &[])?;
            }
        }
        let missing = check(HEADING, &[]).unwrap_err().to_string();
        assert!(missing.contains(LEAN) && missing.contains(WRITTEN));
        let files = [("example.lean", "example : True := trivial")];
        let wrong = check(&format!("{HEADING}{WRITTEN}"), &files)
            .unwrap_err()
            .to_string();
        assert!(wrong.starts_with(WRONG) && wrong.contains(LEAN) && !wrong.contains(WRITTEN));
        check(&format!("{HEADING}{LEAN}"), &files)?;
        Ok(())
    }
}
