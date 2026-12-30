//! Locate gendered third-person pronouns in public note prose. Diagnostics
//! refer to physical source lines, even in wrapped sentences and JSON strings.
use crate::{Result, Value};
use regex::Regex;
use std::{collections::VecDeque, sync::LazyLock};

static WORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?i-u:he|him|his|himself|she|her|hers|herself)\b").unwrap());
static END: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"[.!?]+[”’"')\]]*(?:\s+|$)|\n+"#).unwrap());
static SPACE_BEFORE_PUNCTUATION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s+([,.!?:;])").unwrap());

/// Soft source wraps collapse to spaces. A newline in the projection marks a
/// paragraph, heading or other independent piece of prose. A TeX comment can
/// even join two parts of one word across a physical line break.
struct Prose {
    text: String,
    // Projected byte offset and the corresponding physical source line.
    lines: Vec<(usize, usize)>,
}

impl Prose {
    fn report(&self, name: &str, field: Option<(&str, usize)>, found: &mut Vec<(usize, String)>) {
        let mut start = 0;
        for end in END
            .find_iter(&self.text)
            .map(|m| m.end())
            .chain([self.text.len()])
        {
            let sentence = &self.text[start..end];
            // Keep common mathematical locators and titles in the excerpt.
            if end < self.text.len()
                && !sentence.ends_with('\n')
                && matches!(
                    sentence.split_whitespace().next_back(),
                    Some(
                        "p." | "pp."
                            | "Sec."
                            | "Fig."
                            | "Eq."
                            | "Thm."
                            | "Prop."
                            | "Dr."
                            | "Prof."
                            | "e.g."
                            | "i.e."
                    )
                )
            {
                continue;
            }
            let mut lines = Vec::new();
            for hit in WORD.find_iter(sentence) {
                // Digits and underscores attached to a word already prevent
                // a boundary. An acronym may also have a separated index.
                if hit.as_str() == "HE"
                    && sentence[hit.end()..]
                        .trim_start()
                        .starts_with(|c: char| c.is_ascii_digit())
                {
                    continue;
                }
                let line = field.map_or_else(
                    || {
                        let index = self
                            .lines
                            .partition_point(|&(at, _)| at <= start + hit.start());
                        self.lines[..index].last().map_or(1, |&(_, line)| line)
                    },
                    |(_, line)| line,
                );
                if lines.last() != Some(&line) {
                    lines.push(line);
                }
            }
            if !lines.is_empty() {
                let location = lines
                    .iter()
                    .map(|line| format!("{name}:{line}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let field = field.map_or_else(String::new, |(key, _)| format!("{key}: "));
                let sentence = sentence.split_whitespace().collect::<Vec<_>>().join(" ");
                let sentence = SPACE_BEFORE_PUNCTUATION.replace_all(&sentence, "$1");
                found.push((lines[0], format!("{location}: {field}{sentence}")));
            }
            start = end;
        }
    }
}

pub(super) fn tex(name: &str, source: &str, found: &mut Vec<String>) {
    scan(name, source, None, found);
}

pub(super) fn metadata(raw: &str, found: &mut Vec<String>) -> Result<Value> {
    let mut fields = Vec::new();
    let value = outreach_canon::parse_unique_located(raw, |key, offset| {
        if matches!(key, "title" | "description" | "abstract") {
            fields.push((key.to_owned(), offset));
        }
    })?;
    for (key, offset) in fields {
        if let Some(text) = value[&key].as_str() {
            let line = 1 + raw[..offset].matches('\n').count();
            scan("metadata.json", text, Some((&key, line)), found);
        }
    }
    Ok(value)
}

// Read control symbols before considering %, $, braces or a second slash.
// Consume URL paths as a unit, including percent-encoded components.
static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"\\(?:begin|end)\s*\{[a-zA-Z@*]+\}|\\[a-zA-Z@]+\*?|\\.",
        r"|\b(?i:https?://|s?ftp://|mailto:|www\.)(?:[^\s{}<>\\$]|\\[%_&#~])+",
        r"|\${1,2}|[%{}~\n]",
    ))
    .unwrap()
});

fn after_comment(source: &str) -> &str {
    source
        .split_once('\n')
        .map_or("", |(_, next)| next.trim_start_matches([' ', '\t']))
}

/// Split a balanced argument from its suffix, respecting escaped delimiters
/// and braces in comments. Braced text can contain literal square brackets.
fn argument(source: &str, open: char, close: char, comments: bool) -> Option<(&str, &str)> {
    let rest = source.trim_start().strip_prefix(open)?;
    let mut depth = 1;
    let mut braces: usize = 0;
    let mut chars = rest.char_indices();
    while let Some((i, c)) = chars.next() {
        if c == '\\' {
            chars.next();
        } else if comments && c == '%' {
            chars.find(|&(_, c)| c == '\n');
        } else if open == '[' && c == '{' {
            braces += 1;
        } else if open == '[' && c == '}' {
            braces = braces.saturating_sub(1);
        } else if braces == 0 && c == open {
            depth += 1;
        } else if braces == 0 && c == close {
            depth -= 1;
            if depth == 0 {
                return Some((&rest[..i], &rest[i + 1..]));
            }
        }
    }
    None
}

fn skip_group(source: &str, comments: bool) -> &str {
    argument(source, '{', '}', comments).map_or(source, |(_, tail)| tail)
}

fn options<'a>(mut rest: &'a str, tex: bool, mut visit: impl FnMut(&'a str, &'a str)) -> &'a str {
    loop {
        if tex && rest.trim_start().starts_with('%') {
            rest = after_comment(rest);
            continue;
        }
        let Some((text, next)) = argument(rest, '[', ']', tex) else {
            return rest;
        };
        visit(text, next);
        rest = next;
    }
}

fn target(command: &str) -> bool {
    matches!(
        command,
        r"\cite"
            | r"\citep"
            | r"\citet"
            | r"\citealt"
            | r"\citealp"
            | r"\citeauthor"
            | r"\citeyear"
            | r"\parencite"
            | r"\textcite"
            | r"\autocite"
            | r"\footcite"
            | r"\nocite"
            | r"\ref"
            | r"\eqref"
            | r"\pageref"
            | r"\autoref"
            | r"\cref"
            | r"\Cref"
            | r"\nameref"
            | r"\label"
            | r"\href"
            | r"\hyperlink"
            | r"\hypertarget"
            | r"\url"
            | r"\nolinkurl"
            | r"\path"
            | r"\texttt"
            | r"\ensuremath"
            | r"\includegraphics"
            | r"\input"
            | r"\include"
            | r"\bibliography"
            | r"\bibliographystyle"
            | r"\addbibresource"
            | r"\hypersetup"
            | r"\documentclass"
            | r"\usepackage"
            | r"\author"
            | r"\date"
    )
}

/// A footnote or short caption has its own sentences. Scan such arguments
/// separately without splitting the surrounding sentence or recursing.
fn scan(name: &str, source: &str, field: Option<(&str, usize)>, found: &mut Vec<String>) {
    let mut parts = VecDeque::from([(source, 1)]);
    let mut hits = Vec::new();
    while let Some((text, line)) = parts.pop_front() {
        project(text, line, field.is_none(), &mut parts).report(name, field, &mut hits);
    }
    hits.sort_by_key(|(line, _)| *line);
    found.extend(hits.into_iter().map(|(_, text)| text));
}

fn project<'a>(
    mut rest: &'a str,
    mut line: usize,
    tex: bool,
    parts: &mut VecDeque<(&'a str, usize)>,
) -> Prose {
    let mut out = Prose {
        text: String::new(),
        lines: vec![(0, line)],
    };
    let mut hidden = None;
    let mut references = false;
    while let Some(token) = TOKEN.find(rest) {
        if hidden.is_none() && !references {
            out.text.push_str(&rest[..token.start()]);
        }
        let before = &rest[token.start()..];
        let t = token.as_str();
        rest = &rest[token.end()..];
        let command = t.trim_end_matches('*');
        if references && matches!(command, r"\section" | r"\chapter" | r"\appendix") {
            references = false;
        }
        if t == "%" && tex {
            rest = after_comment(rest);
        } else if references {
            // An unnumbered list of references ends at the next major heading.
            if command == r"\endinput" || t == r"\end{document}" {
                break;
            }
        } else if let Some(end) = &hidden {
            if t == end
                || t.strip_prefix(r"\end")
                    .is_some_and(|suffix| suffix.trim_start() == end)
            {
                hidden = None;
            }
        } else if t.ends_with('}')
            && let Some((kind, env)) = t.split_once('{')
        {
            let env = env.trim_end_matches('}');
            match env.trim_end_matches('*') {
                "document" if kind.trim_end() == r"\end" => {
                    rest = "";
                    break;
                }
                _ if kind.trim_end() == r"\end" => out.text.push('\n'),
                "verbatim" | "Verbatim" | "BVerbatim" | "VerbatimOut" | "lstlisting" | "minted"
                | "Lstlisting" | "comment" => {
                    let end = format!(r"\end{{{env}}}");
                    rest = rest.split_once(&end).map_or("", |(_, tail)| tail);
                    out.text.push('\n');
                }
                "math" | "displaymath" | "equation" | "align" | "alignat" | "gather"
                | "multline" | "flalign" | "eqnarray" | "xalignat" | "xxalignat" | "aligned"
                | "alignedat" | "gathered" | "split" | "thebibliography" | "bibliography" => {
                    hidden = Some(format!("{{{env}}}"));
                    out.text.push(' ');
                }
                _ => out.text.push('\n'),
            }
        } else {
            let mut visible = |text: &'a str, tail: &'a str| {
                // The closing delimiter immediately precedes the suffix.
                let start = before.len() - tail.len() - text.len() - 1;
                parts.push_back((text, line + before[..start].matches('\n').count()));
            };
            match command {
                r"\endinput" => {
                    rest = "";
                    break;
                }
                "$" | "$$" | r"\(" | r"\[" => {
                    hidden = Some(
                        match t {
                            r"\(" => r"\)",
                            r"\[" => r"\]",
                            _ => t,
                        }
                        .to_owned(),
                    );
                    out.text.push(' ');
                }
                r"\verb" | r"\lstinline" | r"\mintinline" => {
                    if command != r"\verb" {
                        rest = options(rest, tex, |_, _| {});
                    }
                    if command == r"\mintinline" {
                        rest = skip_group(rest, tex);
                    }
                    let mut chars = rest.chars();
                    if command != r"\verb" && rest.starts_with('{') {
                        rest = skip_group(rest, false);
                    } else if let Some(delim) = chars.next() {
                        rest = chars
                            .as_str()
                            .split_once(delim)
                            .map_or("", |(_, tail)| tail);
                    }
                    out.text.push(' ');
                }
                r"\newcommand"
                | r"\renewcommand"
                | r"\providecommand"
                | r"\DeclareMathOperator" => {
                    let name = match rest.trim_start().strip_prefix('\\') {
                        Some(name) => {
                            name.trim_start_matches(|c: char| c.is_ascii_alphabetic() || c == '@')
                        }
                        None => skip_group(rest, tex),
                    };
                    rest = skip_group(options(name, tex, |_, _| {}), tex);
                }
                r"\bibitem" => references = true,
                _ if target(command) => {
                    // Citation pre/postnotes are visible. For href, leave the
                    // second (visible) argument in the surrounding sentence.
                    rest = if command.contains("cite") && command != r"\nocite" {
                        options(rest, tex, visible)
                    } else {
                        options(rest, tex, |_, _| {})
                    };
                    // Literal percent escapes in URL targets are not comments.
                    let url = matches!(command, r"\href" | r"\url" | r"\nolinkurl" | r"\path");
                    rest = skip_group(rest, tex && !url);
                    out.text.push(' ');
                }
                r"\hyperref" => rest = options(rest, tex, |_, _| {}),
                r"\footnote" | r"\footnotetext" | r"\thanks" => {
                    rest = options(rest, tex, |_, _| {});
                    if let Some((text, tail)) = argument(rest, '{', '}', tex) {
                        visible(text, tail);
                        rest = tail;
                    }
                }
                r"\title" | r"\abstract" | r"\chapter" | r"\section" | r"\subsection"
                | r"\subsubsection" | r"\paragraph" | r"\caption" => {
                    out.text.push('\n');
                    rest = options(rest, tex, &mut visible);
                    if let Some((text, tail)) = argument(rest, '{', '}', tex) {
                        references = matches!(command, r"\chapter" | r"\section")
                            && (text.trim().eq_ignore_ascii_case("references")
                                || text.trim().eq_ignore_ascii_case("bibliography"));
                        if !references {
                            visible(text, tail);
                        }
                        rest = tail;
                    }
                }
                "\n" if rest.trim_start_matches([' ', '\t', '\r']).starts_with('\n') => {
                    out.text.push('\n')
                }
                r"\par" | r"\item" | r"\maketitle" | r"\appendix" => out.text.push('\n'),
                "\n" | "~" | r"\ " | r"\\" => out.text.push(' '),
                r"\_" | r"\%" | r"\$" | r"\&" => out.text.push_str(&t[1..]),
                "%" => out.text.push('%'),
                _ if !t.starts_with('\\') && t.len() > 1 => {
                    // Preserve sentence punctuation attached to a bare URL.
                    out.text.push(' ');
                    if t.ends_with(['.', '!', '?']) {
                        out.text.push_str(&t[t.len() - 1..]);
                    }
                }
                _ => (),
            }
        }
        let consumed = &before[..before.len() - rest.len()];
        let newlines = consumed.matches('\n').count();
        if newlines != 0 {
            line += newlines;
            out.lines.push((out.text.len(), line));
        }
    }
    if hidden.is_none() && !references {
        out.text.push_str(rest);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn findings(text: &str) -> Vec<String> {
        let mut found = Vec::new();
        tex("sample.tex", text, &mut found);
        found
    }

    #[test]
    fn each_word_requires_its_own_boundary() {
        for word in [
            "He", "HIM", "His", "HimSelf", "she", "HER", "hers", "herself",
        ] {
            let sentence = format!("Consider “{word}” here.");
            assert_eq!(findings(&sentence), [format!("sample.tex:1: {sentence}")]);
        }
        assert!(
            findings(
                r"Hermite hence the then theorem other shell there herschel αhe sheβ
                            he_1 abc_him foo\_her his\_n HE2 HE 3 \texttt{HE} \texttt{a{his}b}
                            \he \his \herself $h$"
            )
            .is_empty()
        );
        assert_eq!(findings("HE wrote it."), ["sample.tex:1: HE wrote it."]);
    }

    #[test]
    fn scan_visible_arguments_and_report_the_sentence_at_the_hit() {
        assert_eq!(
            findings(
                r"\documentclass{article}
\title{His entry A123456}
\begin{document}
\begin{abstract}First. We use
her graph of omitted pairs. Last.\end{abstract}
\section{Examples}
\caption{She proved it.} \footnote{We cite \emph{him}.}
See \href{https://example.invalid/her}{his result}. More. It was hers!
\end{document} She never appears."
            ),
            [
                "sample.tex:2: His entry A123456",
                "sample.tex:5: We use her graph of omitted pairs.",
                "sample.tex:7: She proved it.",
                "sample.tex:7: We cite him.",
                "sample.tex:8: See his result.",
                "sample.tex:8: It was hers!",
            ]
        );
    }

    #[test]
    fn excludes_non_prose_and_resumes_after_each_construct() {
        for hidden in [
            r"$he$ $$she$$ \(him\) \[her\] \ensuremath{his_{hers}}",
            "\\begin{align*} he &= \\text{hers} % \\end{align*}\n\\end{align*}",
            r"\begin{equation} he \end{equation} \begin{displaymath} his \end{displaymath}",
            r"\label{his} \cite{his} \citep[see][p. 4]{her,him} \ref{her} \eqref{his}",
            "\\cite*\n[Sec.~3]{she} \\autoref{hers} \\cref{he} \\pageref{him}",
            r"\href[page=3]{https://example.invalid/his}{a result}. \url{https://she.invalid/her}",
            r"\href{https://example.invalid/%20/his}{a result}. \hyperref[his]{the lemma}.",
            "\\cite{first,% } ignore this closing brace\n his} and \\ref{she}.",
            r"https://example.invalid/a/his?b=her#he www.example.invalid/him mailto:her@example.invalid",
            r"\verb|she % $| \verb*+his+ \lstinline!her! \texttt{\textbf{hers}}",
            "\\begin{verbatim}\n% \\end{document} she $her\n\\end{verbatim}",
            r"\begin{lstlisting}he\end{lstlisting} \begin{minted}{tex}her\end{minted}",
            r"\begin{thebibliography}{9}\bibitem{his} His paper. \end{thebibliography}",
            r"\begin{bibliography} Her paper. \end{bibliography}",
            r"\bibliography{her} \bibliographystyle{his} \includegraphics[width=2cm]{he}",
            "% his \\end{document}\n\\\\% her\n",
        ] {
            let line = hidden.matches('\n').count() + 2;
            assert_eq!(
                findings(&format!("{hidden}\nShe proved this.")),
                [format!("sample.tex:{line}: She proved this.")],
                "{hidden}"
            );
        }
    }

    #[test]
    fn footnotes_keep_their_own_sentences_and_do_not_split_the_body() {
        assert_eq!(
            findings(
                r"We use her\footnote[2]{First.
See his proof.} graph and
cite him. See \hyperref[her]{his theorem}."
            ),
            [
                "sample.tex:1, sample.tex:3: We use her graph and cite him.",
                "sample.tex:2: See his proof.",
                "sample.tex:3: See his theorem.",
            ]
        );
    }

    #[test]
    fn captions_and_citation_notes_are_visible_but_keys_and_link_options_are_not() {
        assert_eq!(
            findings(
                r"\caption[Her figure]{His graph.}
See \citep[see
his argument][p.~3]{hers} and \cite[her result]{him}.
\href[title=his]{https://example.invalid/she}{The article}."
            ),
            [
                "sample.tex:1: Her figure",
                "sample.tex:1: His graph.",
                "sample.tex:3: see his argument",
                "sample.tex:3: her result",
            ]
        );
    }

    #[test]
    fn manual_references_stop_at_the_next_section_or_appendix() {
        assert_eq!(
            findings(
                r"\newcommand\unused[1]{his #1}
\section*{References}
Example. Her book. % \section{Not a real section}
Example. His paper.
\appendix She verified it.
\section{Bibliography} An article by him.
\section{Details} We use her proof."
            ),
            [
                "sample.tex:5: She verified it.",
                "sample.tex:7: We use her proof.",
            ]
        );
    }

    #[test]
    fn one_excerpt_per_sentence_keeps_all_hit_lines() {
        assert_eq!(
            findings("First. At 5\\% she used\nhis graph herself. % her\nHe%\nrmite.\nNext."),
            ["sample.tex:1, sample.tex:2: At 5% she used his graph herself."]
        );
        assert_eq!(
            findings("An example. He himself agrees. She disagrees."),
            [
                "sample.tex:1: He himself agrees.",
                "sample.tex:1: She disagrees."
            ]
        );
        assert!(findings(r"\endinput She does not appear.").is_empty());
    }

    #[test]
    fn locators_and_bare_urls_do_not_swallow_sentence_boundaries() {
        assert_eq!(
            findings(
                r"See https://example.invalid/her. We use his result [2, §3, p. 3]. Next.
Her graph~\cite{she}. See \href{https://example.invalid/he}{Dr. Example and his coauthors}."
            ),
            [
                "sample.tex:1: We use his result [2, §3, p. 3].",
                "sample.tex:2: Her graph.",
                "sample.tex:2: See Dr. Example and his coauthors.",
            ]
        );
    }

    #[test]
    fn definitions_inline_code_and_comments_before_keys_are_hidden() {
        assert_eq!(
            findings(
                r"\newcommand{\code}[1]{her #1} \DeclareMathOperator{\HE}{HE}
\cite% his example
 [p.~3]{his} \href% his target
 {his}{Her theorem.}
\mintinline{tex}{he} \lstinline{her} \verb%his%
\begin {align}he\end {align}
She checked it. \bibitem{his} Her article."
            ),
            [
                "sample.tex:4: Her theorem.",
                "sample.tex:7: She checked it."
            ]
        );
    }

    #[test]
    fn metadata_uses_decoded_top_level_values_and_physical_lines() -> Result<()> {
        let mut found = Vec::new();
        metadata(
            r#"{
          "creators":[{"title":"His", "name":"Hers"}],
          "title": "H\u0069s entry A123456",
          "descrip\u0074ion":
            "First.\nShe proved it.",
          "abstract": "At 5% we use her proof. See https://example.invalid/him.",
          "summary": "Her paper.", "evidence_url": "https://he.invalid/his",
          "other": {"abstract":"He proved it."}
        }"#,
            &mut found,
        )?;
        assert_eq!(
            found,
            [
                "metadata.json:3: title: His entry A123456",
                "metadata.json:5: description: She proved it.",
                "metadata.json:6: abstract: At 5% we use her proof.",
            ]
        );
        Ok(())
    }
}
