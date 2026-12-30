//! Pre-review checks on preserved short-note artifacts. Only the coordinator
//! applies the decision, after all readbacks and result validation succeed.
use crate::{Result, Value, array, object, regex, s, string};
use std::collections::BTreeSet;

pub const SCHEMA: &str = "outreach.shortnote-presentation.v1";

/// Reserve a slot for each required readback, even on a resumed collection.
pub(crate) fn inputs(kind: &str, result: &Value) -> Result<Value> {
    let mut files = object([]);
    if kind == "shortnote" && result["outcome"] == "completed" {
        for a in array(&result["artifacts"]) {
            let name = s(&a["name"]);
            if super::repair::selected(a) || name.ends_with(".log") {
                files[name] = Value::Null;
            }
        }
    }
    Ok(files)
}

#[derive(Default)]
struct Findings {
    blockers: Vec<String>,
    warnings: Vec<String>,
}

impl Findings {
    fn scan(&mut self, name: &str, text: &str) -> Result<()> {
        if name.ends_with(".log") {
            let undefined = regex(
                r"(?i)^(?:LaTeX|Package \S+) Warning: (?:.*\b(?:citation|reference)\b.*\bundefined\b|There were undefined (?:references|citations))",
            )?;
            for (i, line) in text.lines().enumerate() {
                if undefined.is_match(line) {
                    self.blockers.push(format!("{name}:{}: {line}", i + 1));
                }
            }
            return Ok(());
        }
        let handle = regex(r"(?-u)\b(?:claude|codex|gpt|gemini)-[a-z][a-z0-9]*(?:-[a-z0-9]*)*")?;
        let metadata = name.ends_with(".json");
        // A JSON string never contains physical newlines. Decode escapes
        // within each string while preserving the actual artifact line.
        let json_string = regex(r#""(?:[^"\\]|\\.)*""#)?;
        for (i, line) in text.lines().enumerate() {
            let mut scan = |value: &str| {
                for m in handle.find_iter(value) {
                    self.blockers
                        .push(format!("{name}:{}: agent handle {}", i + 1, m.as_str()));
                }
            };
            if metadata && line.contains('\\') {
                for m in json_string.find_iter(line) {
                    let value = outreach_canon::parse(m.as_str())?;
                    scan(s(&value));
                }
            } else {
                scan(line);
            }
        }
        if !metadata {
            self.tex(name, text)?;
        }
        Ok(())
    }

    fn tex(&mut self, name: &str, text: &str) -> Result<()> {
        // Consume control symbols first so that \% and \\% have distinct
        // meanings. Keep group depth across lines and nested macro arguments.
        let token = regex(concat!(
            r"\\begin\s*\{(?P<listing>[vV]erbatim\*?|[lL]stlisting\*?|minted|BVerbatim|VerbatimOut)\}",
            r"|\\(?:begin|end)\s*\{(?:math|displaymath|equation|align|alignat|gather|multline|flalign|eqnarray)\*?\}",
            r"|\\(?:verb|lstinline)\*?(?:\[[^\]]*\])?(?P<delim>[^a-zA-Z\s])",
            r"|\\[a-zA-Z@]+|\\.|[%{}]|\${1,2}|\?\?|\b[A-Z][A-Z0-9]*(?:\\?_[A-Z0-9]+)+\b",
        ))?;
        let options = regex(r"^(?:\s*\[[^\]]*\])+")?;
        let instruction = regex(concat!(
            r"(?i)^%+\s*(?:template\b|(?:todo|fixme)\s*[:\-]|",
            r"give checked bibliographic details\b|",
            r"(?:give|insert|replace|provide|fill in|write|state|explain|include|add|describe|summarize|remove|delete|put|list|cite)\b",
            r".*\b(?:here|placeholder|template|title|abstract|authors?|affiliations?|bibliograph\w*|references?|citations?|sources?|proof|theorem|result|question|contribution|statement|argument|evidence|acknowledg\w*|instructions?)\b)",
        ))?;
        let mut listing: Option<String> = None;
        let mut args = 0;
        let mut depth = 0;
        let mut period = false;
        let mut math = false;
        for (i, line) in text.lines().enumerate() {
            let mut pos = 0;
            let location = i + 1;
            let mut unresolved = false;
            let mut misplaced = false;
            while pos < line.len() {
                if let Some(end) = &listing {
                    let Some(index) = line[pos..].find(end) else {
                        break;
                    };
                    pos += index + end.len();
                    listing = None;
                    continue;
                }
                if args > 0
                    && depth == 0
                    && let Some(m) = options.find(&line[pos..])
                {
                    pos += m.end();
                }
                let next = token.captures_at(line, pos);
                let start = next
                    .as_ref()
                    .map_or(line.len(), |c| c.get(0).unwrap().start());
                let plain = line[pos..start].trim_end_matches([' ', '\t', '~']);
                if !plain.is_empty() {
                    period = plain.ends_with('.');
                    if depth == 0 {
                        args = 0;
                    }
                }
                let Some(captures) = next else { break };
                let t = &captures[0];
                pos = start + t.len();
                if t == "%" {
                    let comment = line[start..].trim_end();
                    if instruction.is_match(comment) {
                        self.blockers
                            .push(format!("{name}:{location}: template instruction {comment}"));
                    }
                    break;
                }
                if args > 0 && (depth > 0 || t == "{") {
                    match t {
                        "{" => depth += 1,
                        "}" => {
                            depth -= 1;
                            if depth == 0 {
                                args -= 1;
                            }
                        }
                        _ => (),
                    }
                    continue;
                }
                args = 0;
                match t {
                    "$" | "$$" => math = !math,
                    r"\(" | r"\[" => math = true,
                    r"\)" | r"\]" => math = false,
                    _ if t.starts_with(r"\end") && t.ends_with('}') => math = false,
                    _ if let Some(env) = captures.name("listing") => {
                        listing = Some(format!(r"\end{{{}}}", env.as_str()));
                    }
                    _ if t.starts_with(r"\begin") && t.ends_with('}') => math = true,
                    _ if let Some(delim) = captures.name("delim") => {
                        pos = line[pos..]
                            .find(delim.as_str())
                            .map_or(line.len(), |n| pos + n + delim.len());
                    }
                    r"\href" | r"\mintinline" => args = 2,
                    r"\texttt" | r"\url" | r"\path" | r"\label" | r"\ref" | r"\eqref"
                    | r"\pageref" | r"\autoref" | r"\cref" | r"\bibitem" | r"\input"
                    | r"\includegraphics" => args = 1,
                    r"\cite" | r"\citep" | r"\citet" | r"\nocite" => {
                        if t == r"\cite" && period && !misplaced {
                            self.warnings.push(format!(
                                "{name}:{location}: move citation before the period: {}",
                                line.trim()
                            ));
                            misplaced = true;
                        }
                        args = 1;
                    }
                    "??" if !unresolved => {
                        self.blockers.push(format!(
                            "{name}:{location}: unresolved reference: {}",
                            line.trim()
                        ));
                        unresolved = true;
                    }
                    _ if t.as_bytes()[0].is_ascii_uppercase() && (!math || t.contains(r"\_")) => {
                        self.blockers
                            .push(format!("{name}:{location}: code identifier {t}"));
                    }
                    _ => (),
                }
                period = false;
            }
        }
        Ok(())
    }
}

pub(crate) fn admit(
    data: &mut Value,
    files: &Value,
    row: &Value,
    tasks: &[Value],
) -> Result<&'static str> {
    if data["result"]["outcome"] == "hold" {
        return Ok("held");
    }
    let mut findings = Findings::default();
    // The adapter and native collector may observe files in different orders.
    for name in files
        .as_object()
        .into_iter()
        .flat_map(|o| o.keys())
        .collect::<BTreeSet<_>>()
    {
        let text = files[name]
            .as_str()
            .ok_or_else(|| outreach_canon::Error::new("Missing presentation readback"))?;
        findings.scan(name, text)?;
    }
    let mut ownership = Vec::new();
    if let Some(text) = files["metadata.json"].as_str()
        && let Ok(metadata) = outreach_canon::parse_unique(text)
        && let Some(ids) = metadata["problem_ids"].as_array()
    {
        let ids: BTreeSet<_> = ids.iter().filter_map(Value::as_str).collect();
        data["shortnote_problem_ids"] = Value::Array(ids.iter().copied().map(string).collect());
        let owners = crate::source_notes::siblings::started_owners(row, tasks);
        ownership.extend(
            ids.iter()
                .filter_map(|id| owners.get(*id).map(|headline| (id, headline)))
                .enumerate()
                .map(|(i, (id, headline))| {
                    let line = if headline.trim().is_empty() {
                        "an untitled sibling note line".to_owned()
                    } else {
                        let headline: String = headline.trim().chars().take(200).collect();
                        format!("the sibling note line “{headline}”")
                    };
                    format!(
                        "{}. Problem ID `{id}` is owned by {line}. \
                         Remove `{id}` from problem_ids and present that question only as a credited mention \
                         of the sibling note. Keep only results that the sibling note has yet to cover.",
                        i + 1
                    )
                }),
        );
    }
    if !findings.warnings.is_empty() {
        let report = s(&data["result"]["report"]);
        data["result"]["report"] = string(format!(
            "{report}\n\nPresentation warnings for review\n{}",
            findings.warnings.join("\n")
        ));
    }
    if findings.blockers.is_empty() && ownership.is_empty() {
        return Ok("awaiting-review");
    }
    let mut reason = String::new();
    let reviewer = if findings.blockers.is_empty() {
        "shortnote-sibling-ownership"
    } else {
        reason = format!(
            "Fix these presentation defects before independent review.\n\
             Keep the template's typography and structure and remove its instruction comments \
             (% lines telling you what to write) before delivering note.tex, or the presentation \
             check will return it for revision.\n{}",
            findings.blockers.join("\n")
        );
        "shortnote-presentation-lint"
    };
    if !ownership.is_empty() {
        if !reason.is_empty() {
            reason.push_str("\n\n");
        }
        reason.push_str(&ownership.join("\n"));
    }
    // This is revision feedback only. No independent signature, review
    // history entry or PASS authority is created.
    data["review"] = object([
        ("verdict", string("BOUNCE")),
        ("reviewer", string(reviewer)),
        ("reason", string(reason)),
    ]);
    Ok("bounced")
}

/// The legacy adapter transports selected text only, never PDFs or archives.
pub fn request(request: &Value) -> Result<Value> {
    let mut files = inputs("shortnote", &request["result"])?;
    if let Some(workflow) = request.get("workflow") {
        // Policy errors must reach the adapter outside the package repair
        // channel. These diagnostics contain no quoted workflow text.
        let rules = match super::repair::Rules::read(workflow) {
            Ok(rules) => rules,
            Err(error) => return Ok(object([("policy_error", string(error.to_string()))])),
        };
        let required = array(&request["result"]["artifacts"])
            .iter()
            .filter(|a| rules.is_some() && super::repair::selected(a))
            .map(|a| a["name"].clone())
            .collect::<Vec<_>>();
        if let Some(readbacks) = request.get("files") {
            for name in &required {
                files[s(name)] = readbacks[s(name)].clone();
            }
            let error = rules.and_then(|r| r.check(&request["result"], &files).err());
            return Ok(object([(
                "repair",
                error.map(|e| string(e.to_string())).unwrap_or(Value::Null),
            )]));
        }
        return Ok(object([
            ("files", files),
            ("provenance", Value::Array(required)),
        ]));
    }
    if let Some(readbacks) = request.get("files") {
        for (name, slot) in files.as_object_mut().into_iter().flatten() {
            *slot = readbacks[name].clone();
        }
        let mut data = object([("result", request["result"].clone())]);
        let state = admit(
            &mut data,
            &files,
            &request["task"],
            array(&request["tasks"]),
        )?;
        return Ok(object([
            ("state", string(state)),
            ("report", data["result"]["report"].clone()),
            ("review", data["review"].clone()),
            ("problem_ids", data["shortnote_problem_ids"].clone()),
        ]));
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lint(tex: &str) -> Result<Findings> {
        let mut findings = Findings::default();
        findings.scan("note.tex", tex)?;
        Ok(findings)
    }

    #[test]
    fn reports_exact_lines_and_text() -> Result<()> {
        let findings = lint(
            r"Title
  % Give checked bibliographic details for each reference
% Replace this abstract
Item & SAMPLE_ROWS & TEST\_COLUMN \\
See ??.
A result. \cite{example}",
        )?;
        assert_eq!(
            findings.blockers,
            [
                "note.tex:2: template instruction % Give checked bibliographic details for each reference",
                "note.tex:3: template instruction % Replace this abstract",
                "note.tex:4: code identifier SAMPLE_ROWS",
                r"note.tex:4: code identifier TEST\_COLUMN",
                "note.tex:5: unresolved reference: See ??.",
            ]
        );
        assert_eq!(
            findings.warnings,
            [r"note.tex:6: move citation before the period: A result. \cite{example}"]
        );
        Ok(())
    }

    #[test]
    fn code_comments_and_keys_are_not_typeset_prose() -> Result<()> {
        let findings = lint(
            r"5\% is small.%
% Code in the proof: TEST_CASE ?? . \cite{test}
\texttt{Example.LEAN_NAME \emph{A_B_C}
  NEXT_NAME} \href{https://example.invalid/A_B_C}{\textbf{TEST_CASE}}
\verb|THIS_EXAMPLE| \lstinline!TEST_CASE!
\begin{verbatim}
% Give checked bibliographic details
EXAMPLE_CODE ?? . \cite{example}
\end{verbatim}
\begin{lstlisting}SAMPLE_ROW\end{lstlisting}
\begin{minted}{lean}
EXAMPLE_CODE
\end{minted}
\label{TEST_CASE} \ref{OTHER_NAME} \cite[Sec. 1]{SOME_PAPER}.
$A_B + X_1 + GL_N$ \[A_123\] \begin{align*} Q_12 &= T_N \end{align*}",
        )?;
        assert!(findings.blockers.is_empty(), "{:?}", findings.blockers);
        assert!(findings.warnings.is_empty());
        Ok(())
    }

    #[test]
    fn model_names_and_math_constants_pass_presentation_checks() -> Result<()> {
        for tex in [
            "The values were computed with GPT-4 assistance.",
            "We compared gpt-5.2, GPT-4o, and Gemini 2.5.",
            r"\bibitem{example} Example Author. \emph{A Synthetic Study of GPT-4}.",
            r"Consider $\mathrm{SL}_2$ and the sequence $A_{n}$ with bound $A_N$.",
        ] {
            let findings = lint(tex)?;
            assert!(
                findings.blockers.is_empty(),
                "{tex}: {:?}",
                findings.blockers
            );
            assert!(
                findings.warnings.is_empty(),
                "{tex}: {:?}",
                findings.warnings
            );
        }
        Ok(())
    }

    #[test]
    fn capitalized_hyphenated_authors_pass_presentation_checks() -> Result<()> {
        let findings = lint(
            r"\bibitem{example} Claude-Alain Example and Claude-Michel Example. \emph{A Synthetic Study}.",
        )?;
        assert!(findings.blockers.is_empty(), "{:?}", findings.blockers);
        assert!(findings.warnings.is_empty());
        Ok(())
    }

    #[test]
    fn exemptions_end_and_never_hide_handles() -> Result<()> {
        let findings = lint(
            r"% claude-opus-desk-
\texttt{codex-test} VISIBLE_ROW
\href{https://example.invalid/gpt-oss}{LINK_TEXT} SECOND_ROW
\begin{lstlisting}gemini-test\end{lstlisting} THIRD_ROW",
        )?;
        assert_eq!(findings.blockers.len(), 7);
        for token in [
            "claude-opus-desk-",
            "codex-test",
            "gpt-oss",
            "gemini-test",
            "VISIBLE_ROW",
            "SECOND_ROW",
            "THIRD_ROW",
        ] {
            assert!(
                findings.blockers.iter().any(|b| b.ends_with(token)),
                "{token}"
            );
        }
        Ok(())
    }

    #[test]
    fn metadata_and_log_lines() -> Result<()> {
        let mut findings = Findings::default();
        findings.scan(
            "metadata.json",
            "{\n  \"creators\":[{\"name\":\"codex-fixture\"}]\n}",
        )?;
        findings.scan(
            "note-v2.json",
            r#"{"metadata":{"title":"gpt\u002dfixture"}}"#,
        )?;
        findings.scan(
            "handoff.json",
            r#"{"source_note":{"abstract":"gemini-test"}}"#,
        )?;
        findings.scan("note.log", "LaTeX Warning: Label(s) may have changed.\nLaTeX Warning: Citation 'demo' undefined on input line 9.\nLaTeX Warning: There were undefined references.")?;
        assert_eq!(
            findings.blockers,
            [
                "metadata.json:2: agent handle codex-fixture",
                "note-v2.json:1: agent handle gpt-fixture",
                "handoff.json:1: agent handle gemini-test",
                "note.log:2: LaTeX Warning: Citation 'demo' undefined on input line 9.",
                "note.log:3: LaTeX Warning: There were undefined references.",
            ]
        );
        Ok(())
    }

    #[test]
    fn selection_is_scoped_to_completed_notes_and_cannot_skip_missing_readbacks() -> Result<()> {
        let mut result = outreach_canon::parse(
            r#"{"outcome":"completed","artifacts":[
            {"role":"note-tex","name":"version.tex"}, {"name":"note.pdf"},
            {"name":"note.log"}, {"name":"metadata.json"}, {"name":"source.zip"},
            {"name":"handoff.json"}, {"name":"note-v2.json"}, {"name":"other.json"}]}"#,
        )?;
        assert_eq!(inputs("research", &result)?, object([]));
        let files = inputs("shortnote", &result)?;
        assert_eq!(
            files,
            outreach_canon::parse(
                r#"{"version.tex":null,"metadata.json":null,
            "note.log":null,"handoff.json":null,"note-v2.json":null}"#
            )?
        );
        assert!(
            admit(
                &mut object([("result", result.clone())]),
                &files,
                &Value::Null,
                &[]
            )
            .is_err()
        );
        result["outcome"] = string("hold");
        assert_eq!(inputs("shortnote", &result)?, object([]));
        assert_eq!(
            admit(
                &mut object([("result", result)]),
                &object([]),
                &Value::Null,
                &[]
            )?,
            "held"
        );
        Ok(())
    }

    #[test]
    fn ownership_checks_preserved_ids_against_started_sibling_lines() -> Result<()> {
        let current = outreach_canon::parse(
            r#"{"id":"current","request":{"inputs":{"pipeline":{"result_id":"alpha"}}}}"#,
        )?;
        let mut owner = outreach_canon::parse(
            r#"{"id":"other","kind":"shortnote","request":{"inputs":{"pipeline":{"result_id":"beta"}}}}"#,
        )?;
        let files = object([(
            "metadata.json",
            string(r#"{"problem_ids":["alpha","beta"]}"#),
        )]);
        for (state, expected) in [
            ("awaiting-review", "bounced"),
            ("approved", "bounced"),
            ("bounced", "bounced"),
            ("revising", "bounced"),
            ("round-complete", "bounced"),
            ("handoff-ready", "bounced"),
            ("verified", "bounced"),
            ("awaiting-user", "bounced"),
            ("decision-recorded", "bounced"),
            ("held", "awaiting-review"),
            ("queued", "awaiting-review"),
            ("superseded", "awaiting-review"),
        ] {
            owner["state"] = string(state);
            let mut data = object([("result", object([("outcome", string("completed"))]))]);
            assert_eq!(
                admit(&mut data, &files, &current, std::slice::from_ref(&owner))?,
                expected,
                "{state}"
            );
        }
        owner["state"] = string("held");
        owner["data"] = outreach_canon::parse(r#"{"result":{"outcome":"completed"}}"#)?;
        let mut data = object([("result", object([("outcome", string("completed"))]))]);
        assert_eq!(
            admit(&mut data, &files, &current, std::slice::from_ref(&owner))?,
            "bounced"
        );
        owner["state"] = string("round-complete");
        owner["request"]["inputs"]["pipeline"]["result_id"] = string("alpha");
        let mut data = object([("result", object([("outcome", string("completed"))]))]);
        assert_eq!(
            admit(&mut data, &files, &current, &[owner])?,
            "awaiting-review"
        );
        Ok(())
    }

    #[test]
    fn ownership_exempts_the_problems_named_in_a_merge_request() -> Result<()> {
        let current = outreach_canon::parse(
            r#"{"id":"merge","request":{"inputs":{"pipeline":{"result_id":"alpha"},
            "sent_revision_result_id":"beta","problem_ids":["alpha","beta","gamma"]}}}"#,
        )?;
        let owners = outreach_canon::parse(
            r#"[{"id":"sibling-b","kind":"shortnote","state":"handoff-ready",
            "request":{"inputs":{"pipeline":{"result_id":"beta"}}}},
            {"id":"sibling-c","kind":"shortnote","state":"handoff-ready",
            "request":{"inputs":{"pipeline":{"result_id":"gamma"}}}}]"#,
        )?;
        let files = object([(
            "metadata.json",
            string(r#"{"problem_ids":["alpha","beta","gamma"]}"#),
        )]);
        let mut data = object([("result", object([("outcome", string("completed"))]))]);
        assert_eq!(
            admit(&mut data, &files, &current, array(&owners))?,
            "awaiting-review"
        );
        Ok(())
    }
}
