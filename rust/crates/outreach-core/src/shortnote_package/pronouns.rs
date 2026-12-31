//! Locate gendered third-person pronouns in public note prose. Diagnostics
//! refer to physical source lines, even in wrapped sentences and JSON strings.
use super::tex::{after_comment, argument, inactive, options, skip_group};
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
    // End offsets of words directly followed by a citation. The citation
    // itself is omitted from excerpts, but can disambiguate a surname.
    citations: Vec<usize>,
}

fn is_pronoun(hit: regex::Match<'_>, sentence: &str, uppercase: bool, cited: bool) -> bool {
    let word = hit.as_str();
    let before = &sentence[..hit.start()];
    let after = &sentence[hit.end()..];
    if word.bytes().all(|c| c.is_ascii_uppercase()) {
        return uppercase
            && !(word == "HE" && after.trim_start().starts_with(|c: char| c.is_ascii_digit()));
    }
    if matches!(word, "He" | "She" | "Her" | "His" | "Hers") {
        // A capitalized word in running prose is usually a name. Opening
        // brackets belong to the sentence, even with whitespace inside them.
        let initial = before
            .chars()
            .all(|c| c.is_whitespace() || matches!(c, '(' | '[' | '{'));
        if !initial || cited {
            return false;
        }
        // Keep explicit author identifications and ambiguous name pairs
        // such as "He and Littlewood" out of automatic repair.
        static NAME_SUFFIX: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
                r"(?x)^(?:
                    ['’]s\b | \s*-- | \s*\[[^\]]+\]
                  | \s+et\s+al\b
                  | \s+and\s+\p{Lu}
                  | \s+\p{Lu}\S*\s+is\s+(?:an?|the)\s+(?:cited\s+)?author(?:\s|[.!?,]|$)
                )",
            )
            .unwrap()
        });
        if NAME_SUFFIX.is_match(after) {
            return false;
        }
        if matches!(word, "His" | "Her" | "Hers") {
            return true;
        }
        let after = after.strip_prefix(',').unwrap_or(after);
        return after.starts_with(char::is_whitespace)
            && after.trim_start().starts_with(char::is_lowercase);
    }
    if word == "her" {
        let mut previous = before.split_whitespace().rev();
        if previous.next() == Some("und")
            && previous.next().is_some_and(|w| {
                w.trim_start_matches(|c: char| !c.is_alphabetic())
                    .eq_ignore_ascii_case("hin")
            })
        {
            return false;
        }
    }
    true
}

// A nonbreaking space joins an initial to a surname, but may also follow
// a complete sentence. Keep ordinary locators and titles in the excerpt.
fn ends_in_abbreviation(sentence: &str) -> bool {
    let mut words = sentence.split_whitespace().rev();
    let last = words.next().unwrap_or_default();
    if matches!(last.as_bytes(), [b'A'..=b'Z', b'.']) {
        return sentence.trim_end_matches(' ').ends_with('\u{a0}')
            || words.next().is_none_or(|word| {
                matches!(
                    word,
                    "by" | "of" | "thank" | "cite" | "see" | "See" | "Prof." | "Dr."
                )
            });
    }
    matches!(
        last,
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
            if end < self.text.len()
                && !sentence.trim_end_matches(' ').ends_with('\n')
                && ends_in_abbreviation(sentence)
            {
                continue;
            }
            let mut lines = Vec::new();
            let uppercase = !sentence.chars().any(char::is_lowercase);
            for hit in WORD.find_iter(sentence) {
                let cited = self.citations.binary_search(&(start + hit.end())).is_ok();
                if !is_pronoun(hit, sentence, uppercase, cited) {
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

pub(super) fn metadata(name: &str, raw: &str, found: &mut Vec<String>) -> Result<Value> {
    let parent = super::manifest_field(name);
    let mut locations = Vec::new();
    let value = outreach_canon::parse_unique_located_in(raw, parent, |key, offset| {
        if matches!(
            key,
            "title" | "description" | "abstract" | "summary" | "topic"
        ) {
            locations.push((key.to_owned(), offset));
        }
    })?;
    let fields = parent.map_or(&value, |key| &value[key]);
    for (key, offset) in locations {
        if let Some(text) = fields[&key].as_str() {
            let line = 1 + raw[..offset].matches('\n').count();
            scan(name, text, Some((&key, line)), found);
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
        r"|\${1,2}|[%{}~\n]|``|“",
    ))
    .unwrap()
});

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
            | r"\textsc"
            | r"\email"
            | r"\address"
            | r"\urladdr"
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

fn sentence_boundary(text: &str) -> char {
    if text.trim_end().ends_with(['.', '!', '?']) {
        '\n'
    } else {
        ' '
    }
}

fn math_spacing(token: &str) -> bool {
    matches!(
        token,
        "\n" | "~"
            | r"\ "
            | r"\,"
            | r"\:"
            | r"\;"
            | r"\!"
            | r"\>"
            | r"\quad"
            | r"\qquad"
            | r"\enspace"
            | r"\enskip"
            | r"\space"
            | r"\thinspace"
            | r"\medspace"
            | r"\thickspace"
            | r"\negthinspace"
            | r"\negmedspace"
            | r"\negthickspace"
    )
}

// Emphasis normally contains the author's own prose. Require an explicit
// title cue as well as an adjacent citation before treating it as a title.
fn cited_title<'a>(before: &str, rest: &'a str, tex: bool) -> Option<&'a str> {
    let cue = before.split_whitespace().next_back()?;
    if !matches!(
        cue,
        "book" | "article" | "paper" | "work" | "monograph" | "titled" | "entitled"
    ) {
        return None;
    }
    let (_, tail) = argument(rest, '{', '}', tex)?;
    let next = tail.trim_start_matches(|c: char| c == '~' || c.is_whitespace());
    let command = next.split(['{', '[', '*', ' ', '\t', '\n']).next()?;
    (command.contains("cite") && command != r"\nocite" && target(command)).then_some(tail)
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
        citations: Vec::new(),
    };
    let mut hidden = None;
    let mut nested = 0;
    // Only math carries terminal punctuation out of a hidden environment.
    // Track the last significant token without copying the formula.
    let mut math_boundary = None;
    let mut references = false;
    while let Some(token) = TOKEN.find(rest) {
        let plain = &rest[..token.start()];
        if hidden.is_none() && !references {
            out.text.push_str(plain);
        } else if math_boundary.is_some() && !plain.trim_end().is_empty() {
            math_boundary = Some(sentence_boundary(plain));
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
            if t.strip_prefix(r"\begin")
                .is_some_and(|suffix| suffix.trim_start() == end)
            {
                nested += 1;
            } else if t == end
                || t.strip_prefix(r"\end")
                    .is_some_and(|suffix| suffix.trim_start() == end)
            {
                if nested == 0 {
                    hidden = None;
                    if let Some(boundary) = math_boundary.take() {
                        out.text.push(boundary);
                    }
                } else {
                    nested -= 1;
                }
            } else if let Some(boundary) = &mut math_boundary
                && !math_spacing(t)
            {
                match command {
                    // Equation numbering does not change the last punctuation.
                    r"\notag" | r"\nonumber" => (),
                    r"\hspace" | r"\label" | r"\tag" => rest = skip_group(rest, tex),
                    r"\text" | r"\mathrm" => {
                        let (mark, tail) = argument(rest, '{', '}', tex).unwrap_or(("", rest));
                        *boundary = if mark.trim() == "." { '\n' } else { ' ' };
                        rest = tail;
                    }
                    _ => *boundary = ' ',
                }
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
                "quote" | "quotation" | "tikzpicture" | "otherlanguage" | "tabular"
                | "tabularx" => {
                    hidden = Some(format!("{{{env}}}"));
                    out.text.push('\n');
                }
                "thebibliography" | "bibliography" => {
                    hidden = Some(format!("{{{env}}}"));
                    out.text.push(' ');
                }
                "math" | "displaymath" | "equation" | "align" | "alignat" | "gather"
                | "multline" | "flalign" | "eqnarray" | "xalignat" | "xxalignat" | "aligned"
                | "alignedat" | "gathered" | "split" => {
                    hidden = Some(format!("{{{env}}}"));
                    math_boundary = Some(' ');
                }
                _ => out.text.push('\n'),
            }
        } else if let Some(tail) = inactive(command, rest, tex) {
            rest = tail;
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
                    math_boundary = Some(' ');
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
                "``" | "“" => {
                    let close = if t == "“" { "”" } else { "''" };
                    if let Some((quoted, tail)) = rest.split_once(close) {
                        rest = tail;
                        out.text.push(sentence_boundary(quoted));
                    } else {
                        out.text.push_str(t);
                    }
                }
                r"\enquote" | r"\textquote" => {
                    rest = options(rest, tex, |_, _| {});
                    if let Some((quoted, tail)) = argument(rest, '{', '}', tex) {
                        rest = tail;
                        out.text.push(sentence_boundary(quoted));
                    }
                }
                r"\foreignlanguage" => {
                    rest = options(rest, tex, |_, _| {});
                    rest = skip_group(skip_group(rest, tex), tex);
                    out.text.push(' ');
                }
                r"\emph" | r"\textit" => {
                    if let Some(tail) = cited_title(&out.text, rest, tex) {
                        rest = tail;
                        out.text.push(' ');
                    }
                }
                r"\bibitem" => references = true,
                _ if target(command) => {
                    // Citation pre/postnotes are visible. For href, leave the
                    // second (visible) argument in the surrounding sentence.
                    rest = if command.contains("cite") && command != r"\nocite" {
                        out.citations.push(out.text.trim_end().len());
                        options(rest, tex, visible)
                    } else {
                        options(rest, tex, |_, _| {})
                    };
                    // Literal percent escapes in URL targets are not comments.
                    let url = matches!(
                        command,
                        r"\href" | r"\url" | r"\urladdr" | r"\nolinkurl" | r"\path" | r"\email"
                    );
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
                "~" | r"\ " => out.text.push('\u{a0}'),
                "\n" | r"\\" => out.text.push(' '),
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
            "he", "him", "his", "himself", "she", "her", "hers", "herself",
        ] {
            let sentence = format!("Consider {word} here.");
            assert_eq!(findings(&sentence), [format!("sample.tex:1: {sentence}")]);
            assert!(findings(&format!("Consider “{word}” here.")).is_empty());
        }
        assert!(
            findings(
                r"Hermite hence the then theorem other shell there herschel αhe sheβ
                            he_1 abc_him foo\_her his\_n HE2 HE 3 \texttt{HE} \texttt{a{his}b}
                            \he \his \herself $h$"
            )
            .is_empty()
        );
    }

    #[test]
    fn surnames_acronyms_and_foreign_phrases_must_not_bounce() {
        for text in [
            r"Following Li and He~\cite{x}, we bound the sum.",
            r"He and Li~\cite{x} proved the bound.",
            r"He et al.~\cite{h} proved the bound.",
            "She et al. [4] proved the bound.",
            r"Her et al.~\cite{h} proved the bound.",
            r"\item He et al.~\cite{h} proved the bound.",
            "He et al proved the bound.",
            "Li and He proved the bound.",
            "Yang-Hui He proved the bound.",
            "He and Littlewood proved the bound.",
            "She and Wang proved the bound.",
            "This answers a question of Alpha-Beta He.",
            r"We use He's variational iteration method.",
            r"He's variational iteration method converges.",
            "He’s construction works.",
            "He--Li conjecture",
            r"She and Wang~\cite{x} proved the bound.",
            r"We thank T.~Her for the data.",
            "We cite T. Her for the construction.",
            "T. Her studied the question.",
            "The estimates of He improve the bound.",
            "The bounds of She and Her suffice.",
            "The work of His and Hers applies.",
            r"He~\cite{x} proved this.",
            r"She\cite{x} proved this.",
            "He [3] proved the claim.",
            r"His~\cite{x} proved this.",
            r"Her\cite{x} proved this.",
            "Hers [3] proved the claim.",
            "Her [2] proved the claim.",
            "His's method converges.",
            "Her’s method converges.",
            "Hers--Li conjecture",
            r"His and Li~\cite{x} proved the bound.",
            "He, Li and Zhang proved the bound.",
            "He, Li and Example settled this.",
            "His Example is the cited author.",
            "The HER algorithm terminates.",
            "HE wrote it. We cite HIM and HIS method.",
            "Die Folge springt hin und her.",
            "The order alternates (hin und her).",
        ] {
            assert!(findings(text).is_empty(), "{text}");
        }
    }

    #[test]
    fn sentence_initial_asides_possessives_and_brackets_are_prose() {
        for sentence in [
            "He, however, proves it.",
            "She, in turn, verifies it.",
            "His Theorem 3 applies.",
            "His Theorem is the author's main result.",
            "His 1975 paper proves it.",
            "Her Conjecture 2 follows.",
            "Hers alone suffices.",
            "(He also proves it.)",
            "[She verified it.]",
            "( His Theorem 3 applies.)",
        ] {
            assert_eq!(
                findings(&format!("An observation.\n{sentence}")),
                [format!("sample.tex:2: {sentence}")],
            );
        }
        assert_eq!(
            findings(r"He, in \cite{x}, proves it."),
            ["sample.tex:1: He, in, proves it."]
        );
    }

    #[test]
    fn capitalized_metadata_title_starts_with_a_possessive() -> Result<()> {
        let mut found = Vec::new();
        metadata(
            "metadata.json",
            r#"{
              "title": "His Bound for Sums"
            }"#,
            &mut found,
        )?;
        assert_eq!(found, ["metadata.json:2: title: His Bound for Sums"]);
        Ok(())
    }

    #[test]
    fn sentence_initial_and_lowercase_pronouns_still_need_repair() {
        for text in [
            "He proved the bound.",
            "He then proved the bound.",
            "She verified it.",
            "Her proof applies.",
            "His argument works.",
            "Hers is shorter.",
            "He and the team agree.",
            "HE PROVED IT.",
            "SHE WROTE HER PROOF.",
            "We use her lemma.",
            "Following He, we use his construction.",
        ] {
            assert_eq!(findings(text), [format!("sample.tex:1: {text}")]);
        }
        assert_eq!(
            findings(r"He~\cite{x} used his construction."),
            ["sample.tex:1: He used his construction."]
        );
    }

    #[test]
    fn visible_sentences_resume_after_quotes_and_initials() {
        assert_eq!(
            findings("We cite Example.~He proved the bound."),
            ["sample.tex:1: He proved the bound."]
        );
        for prefix in [
            "Case A.",
            "Example wrote “His result.”",
            "Example wrote ``His result.''",
            r"Example wrote \enquote{His result.}",
            r"Example wrote \textquote[Source]{His result.}",
            r"An extract\begin{quote}His work.\begin{quote}Her work.\end{quote}Another of his.\end{quote}",
        ] {
            assert_eq!(
                findings(&format!("{prefix}\nHe proved the bound.")),
                ["sample.tex:2: He proved the bound."],
                "{prefix}"
            );
        }
    }

    #[test]
    fn terminal_math_punctuation_starts_a_new_sentence_on_the_correct_line() {
        for formula in [
            r"\[ S(n)=2^n. \]",
            r"\begin{equation} S(n)=2^n. \end{equation}",
            r"\[
                S(n)=2^n.
            \]",
            r"\[ S(n)=2^n.\, \; \quad \]",
            r"\[ S(n)=2^n.\hspace{.8em} \thinspace \]",
            r"\begin{equation} S(n)=2^n.\label{eq:sum} \end{equation}",
            r"\[ S(n)=2^n.\tag{1} \]",
            r"\[ S(n)=2^n.\tag*{\mathrm{A}} \]",
            r"\begin{align} S(n)&=2^n.\notag \end{align}",
            r"\begin{align} S(n)&=2^n.\nonumber \end{align}",
            r"\[ S(n)=2^n\text{.} \]",
            r"\[ S(n)=2^n\mathrm{.} \]",
            r"\begin{equation} S(n)=2^n\text{.}\quad\tag{1}\label
                {eq:sum} \end{equation}",
            r"\begin{equation*} S(n)=2^n!\qquad \end{equation*}",
            r"\[ S(n)=2^n? \: % \] ignored
            \]",
            r"$$ S(n)=2^n. $$",
            r"\( S(n)=2^n. \)",
            r"$S(n)=2^n$.",
        ] {
            let line = 1 + formula.matches('\n').count();
            assert_eq!(
                findings(&format!(r"We obtain {formula} He then shows the bound.")),
                [format!("sample.tex:{line}: He then shows the bound.")],
                "{formula}"
            );
        }
        assert_eq!(
            findings(
                r"We obtain \begin{align*}
S(n) &= 2^n. \quad
\end{align*}
His argument then uses induction."
            ),
            ["sample.tex:4: His argument then uses induction."]
        );
    }

    #[test]
    fn unfinished_math_sentences_keep_their_surrounding_prose() {
        for formula in [
            r"\[ S(n)=2^n \]",
            r"\begin{equation} x=0.5 \end{equation}",
            r"\begin{equation} x=1,\label{eq:value} \end{equation}",
            r"\[ x=1\text{,}\tag{A.} \]",
            r"\[ x=1.\mathrm{kg} \]",
            r"\[ x=1.\alpha \]",
            r"$x\!$",
            r"\[ x=1 % no punctuation here.
            \]",
        ] {
            assert!(
                findings(&format!("Using {formula} He obtained the bound.")).is_empty(),
                "{formula}"
            );
            let line = 1 + formula.matches('\n').count();
            assert_eq!(
                findings(&format!("We obtain {formula} by his method.")),
                [format!("sample.tex:{line}: We obtain by his method.")],
                "{formula}"
            );
        }
    }

    #[test]
    fn cited_titles_are_distinct_from_emphasized_prose() {
        for font in ["emph", "textit"] {
            assert!(
                findings(&format!(r"See the book \{font}{{On his Work}}~\cite{{x}}.")).is_empty()
            );
            assert_eq!(
                findings(&format!(r"We use \{font}{{his result}}~\cite{{x}}.")),
                ["sample.tex:1: We use his result."]
            );
            assert_eq!(
                findings(&format!(r"The paper \{font}{{uses his result}}.")),
                ["sample.tex:1: The paper uses his result."]
            );
        }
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
            r"\begin{quote}He proved this.\end{quote}",
            r"\begin{quotation}We cite her proof.\end{quotation}",
            r"\enquote{She wrote \emph{her} proof.} \textquote{He proved it.}",
            r"``his method failed.'' “her other method succeeded.”",
            "\\iffalse his % \\fi\n\\iffalse her\\fi him\\fi",
            r"\iffalse $A \iff B$ \ifthenelse{a}{her}{his} \fi",
            r"\begin{tikzpicture}\node {her};\end{tikzpicture}",
            r"\begin{tabular}{c}he\end{tabular}",
            r"\email{her@example.invalid}\address{her address}\urladdr{his site}",
            r"\def\foo#1{his {#1} method} \def\bar{her}",
            r"\newcommand{\foo}[2][his]{her #1} \renewcommand\foo[1]{hers #1}",
            r"\NewDocumentCommand{\foo}{m O{his}}{her {#1}}",
            "\\newcommand% brace in comment {\n{\\foo}[1]{his {#1}}",
            "\\NewDocumentCommand{\\foo}% comment\n{m}{her {#1}}",
            r"\foreignlanguage{german}{her} \begin{otherlanguage}{german}her\end{otherlanguage}",
            r"\textsc{He} \textsc{her title}",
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
            "metadata.json",
            r#"{
          "creators":[{"title":"His", "name":"Hers"}],
          "title": "H\u0069s entry A123456",
          "descrip\u0074ion":
            "First.\nShe proved it.",
          "abstract": "At 5% we use her proof. See https://example.invalid/him.",
          "summary": "Her paper.", "evidence_url": "https://he.invalid/his",
          "topic": "His finite construction.",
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
                "metadata.json:7: summary: Her paper.",
                "metadata.json:8: topic: His finite construction.",
            ]
        );
        Ok(())
    }

    #[test]
    fn manifest_excerpts_use_only_the_public_fields_with_original_locations() -> Result<()> {
        for (name, key) in [
            ("handoff.json", "source_note"),
            ("note-v12.json", "metadata"),
        ] {
            let mut found = Vec::new();
            let raw = format!(
                r#"{{
                "title": "His unrelated data.",
                "{key}": {{
                    "creators": [{{"name":"her", "title":"His name."}}],
                    "title": "He and Example",
                    "summary": "She proved it.",
                    "abstract": "See h\u0069s proof.",
                    "topic": "Her example.",
                    "description": "We cite him."
                }},
                "other": {{"title": "His unrelated title."}}
            }}"#
            );
            metadata(name, &raw, &mut found)?;
            assert_eq!(
                found,
                [
                    format!("{name}:6: summary: She proved it."),
                    format!("{name}:7: abstract: See his proof."),
                    format!("{name}:8: topic: Her example."),
                    format!("{name}:9: description: We cite him."),
                ]
            );
        }
        Ok(())
    }
}
