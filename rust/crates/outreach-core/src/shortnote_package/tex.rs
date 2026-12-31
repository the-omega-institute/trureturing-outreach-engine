//! TeX syntax shared by the two final-note checks. Helpers return slices of
//! the original source so callers can still report physical line numbers.
use regex::Regex;
use std::sync::LazyLock;

pub(super) fn after_comment(source: &str) -> &str {
    source
        .split_once('\n')
        .map_or("", |(_, next)| next.trim_start_matches([' ', '\t']))
}

fn before_argument(mut rest: &str, comments: bool) -> &str {
    while comments && rest.trim_start().starts_with('%') {
        rest = after_comment(rest);
    }
    rest.trim_start()
}

/// Split a balanced argument from its suffix, respecting escaped delimiters
/// and braces in comments. Braced text can contain literal square brackets.
pub(super) fn argument(
    source: &str,
    open: char,
    close: char,
    comments: bool,
) -> Option<(&str, &str)> {
    let rest = before_argument(source, comments).strip_prefix(open)?;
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

pub(super) fn skip_group(source: &str, comments: bool) -> &str {
    argument(source, '{', '}', comments).map_or(source, |(_, tail)| tail)
}

pub(super) fn options<'a>(
    mut rest: &'a str,
    tex: bool,
    mut visit: impl FnMut(&'a str, &'a str),
) -> &'a str {
    loop {
        // A following argument can be a literal URL, where percent is data.
        if tex && rest.trim_start().starts_with('%') {
            rest = before_argument(rest, true);
        }
        let Some((text, next)) = argument(rest, '[', ']', tex) else {
            return rest;
        };
        visit(text, next);
        rest = next;
    }
}

/// Skip an inactive conditional branch through its matching delimiter.
/// A commented or escaped control word cannot terminate the branch.
fn after_false(rest: &str) -> &str {
    static TOKEN: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\\[a-zA-Z@]+|\\.|%[^\r\n]*").unwrap());
    let mut depth = 1;
    for token in TOKEN.find_iter(rest) {
        match token.as_str() {
            r"\else" | r"\fi" if depth == 1 => return &rest[token.end()..],
            r"\fi" => depth -= 1,
            // These are unexpanded macros, not nested conditionals with a
            // matching \fi. In particular, \iff is common in a hidden proof.
            r"\iff" | r"\ifthenelse" => (),
            word if word.starts_with(r"\if") => depth += 1,
            _ => (),
        }
    }
    ""
}

/// Return the suffix for a nonprinting construct or None for normal text.
pub(super) fn inactive<'a>(command: &str, rest: &'a str, tex: bool) -> Option<&'a str> {
    match command {
        r"\iffalse" => Some(after_false(rest)),
        r"\fi" => Some(rest),
        r"\def" | r"\gdef" | r"\edef" | r"\xdef" => {
            // The name and parameter pattern precede the replacement group.
            static BODY: LazyLock<Regex> =
                LazyLock::new(|| Regex::new(r"\\.|%[^\r\n]*|\{").unwrap());
            let brace = BODY.find_iter(rest).find(|m| m.as_str() == "{")?;
            Some(skip_group(&rest[brace.start()..], tex))
        }
        r"\newcommand"
        | r"\renewcommand"
        | r"\providecommand"
        | r"\DeclareMathOperator"
        | r"\NewDocumentCommand"
        | r"\RenewDocumentCommand"
        | r"\ProvideDocumentCommand"
        | r"\DeclareDocumentCommand" => {
            let name = match before_argument(rest, tex).strip_prefix('\\') {
                Some(name) => {
                    name.trim_start_matches(|c: char| c.is_ascii_alphabetic() || c == '@')
                }
                None => skip_group(rest, tex),
            };
            let args = if command.ends_with("DocumentCommand") {
                skip_group(name, tex)
            } else {
                options(name, tex, |_, _| {})
            };
            Some(skip_group(args, tex))
        }
        _ => None,
    }
}
