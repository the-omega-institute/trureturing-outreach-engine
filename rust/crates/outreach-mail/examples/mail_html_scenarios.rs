//! Compare pure Rust mail presentation with the committed Python-first results.
use outreach_canon::{Value, parse};
use outreach_core::{array, object, s};
use outreach_mail::presentation::*;
use std::io::{self, Read};

fn execute(case: &Value) -> Value {
    let input = &case["input"];
    let result = (|| {
        let style = match input.get("style") {
            None => DEFAULT_HTML_STYLE,
            Some(value) if value.is_string() => s(value),
            Some(_) => return validate_style("").map(Value::from),
        };
        let zone = match input.get("display_timezone") {
            None => DEFAULT_DISPLAY_TIMEZONE,
            Some(value) if value.is_string() => s(value),
            Some(_) => return display_offset("").map(Value::from),
        };
        match s(&case["op"]) {
            "render" => render_body(s(&input["text"]), style).map(Value::from),
            "html-normalized" => Ok(normalize_html_text(s(&input["text"])).into()),
            "letter-match" => Ok(letter_matches(
                s(&input["text"]),
                s(&input["expected"]),
                input["html_letter"] == true,
                &array(&input["quote_suffixes"])
                    .iter()
                    .map(|v| s(v).to_owned())
                    .collect::<Vec<_>>(),
            )
            .into()),
            "mail-settings" => mail_settings(&input["config"]),
            "can-quote" => Ok(can_quote(&input["source"], array(&input["recipients"])).into()),
            "html-text" => Ok(html_text(s(&input["text"])).into()),
            "quote-suffixes" => quote_suffixes(
                &input["source"],
                s(&input["source_text"]),
                style,
                zone,
                input
                    .get("max_quoted_html_bytes")
                    .map(validate_quote_limit)
                    .transpose()?
                    .unwrap_or(DEFAULT_MAX_QUOTED_HTML_BYTES),
            )
            .map(|v| v.into_iter().map(Value::from).collect::<Vec<_>>().into()),
            "quote-binding" => quote_binding(
                &input["source"],
                s(&input["source_text"]),
                style,
                zone,
                input
                    .get("max_quoted_html_bytes")
                    .map(validate_quote_limit)
                    .transpose()?
                    .unwrap_or(DEFAULT_MAX_QUOTED_HTML_BYTES),
            ),
            "bound-quote-suffixes" => bound_quote_suffixes(&input["binding"])
                .map(|v| v.into_iter().map(Value::from).collect::<Vec<_>>().into()),
            "reviewed" => Ok(reviewed_text(s(&input["text"])).into()),
            "normalized" => Ok(normalized_reviewed_text(s(&input["text"])).into()),
            "reviewed-html" => Ok(reviewed_html(s(&input["text"])).into()),
            "fragment" => Ok(html_fragment(s(&input["text"])).into()),
            "style" => validate_style(style).map(Value::from),
            "timezone" => display_offset(zone).map(|_| zone.into()),
            "sent" => format_sent(s(&input["text"]), zone).map(Value::from),
            "draft" => draft_bodies_bounded(
                s(&input["body"]),
                &input["source"],
                s(&input["source_text"]),
                input["quote_source"] == true
                    && input
                        .get("recipients")
                        .is_none_or(|v| can_quote(&input["source"], array(v))),
                style,
                zone,
                input
                    .get("max_quoted_html_bytes")
                    .map(validate_quote_limit)
                    .transpose()?
                    .unwrap_or(DEFAULT_MAX_QUOTED_HTML_BYTES),
            )
            .map(|(plain, html)| Value::Array(vec![plain.into(), html.into()])),
            "reply" => reply_bodies_bounded(
                s(&input["body"]),
                &input["source"],
                s(&input["source_text"]),
                style,
                zone,
                input
                    .get("max_quoted_html_bytes")
                    .map(validate_quote_limit)
                    .transpose()?
                    .unwrap_or(DEFAULT_MAX_QUOTED_HTML_BYTES),
            )
            .map(|(plain, html)| Value::Array(vec![plain.into(), html.into()])),
            _ => panic!("unknown mail presentation operation"),
        }
    })();
    result.unwrap_or_else(|e| {
        object([
            ("error", e.summary["type"].clone()),
            ("message", e.summary["message"].clone()),
        ])
    })
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut input = String::new();
    io::stdin().read_to_string(&mut input)?;
    let cases = parse(&input)?;
    for case in array(&cases) {
        let actual = execute(case);
        assert_eq!(actual, case["expected"], "{}", s(&case["id"]));
    }
    println!(
        "{{\"equal\":{},\"different\":0,\"skipped\":0}}",
        array(&cases).len()
    );
    Ok(())
}
