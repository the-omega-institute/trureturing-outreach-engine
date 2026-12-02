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
            "reviewed" => Ok(reviewed_text(s(&input["text"])).into()),
            "normalized" => Ok(normalized_reviewed_text(s(&input["text"])).into()),
            "reviewed-html" => Ok(reviewed_html(s(&input["text"])).into()),
            "fragment" => Ok(html_fragment(s(&input["text"])).into()),
            "style" => validate_style(style).map(Value::from),
            "timezone" => display_offset(zone).map(|_| zone.into()),
            "sent" => format_sent(s(&input["text"]), zone).map(Value::from),
            "draft" => draft_bodies(
                s(&input["body"]),
                &input["source"],
                s(&input["source_text"]),
                input["quote_source"] == true,
                style,
                zone,
            )
            .map(|(plain, html)| Value::Array(vec![plain.into(), html.into()])),
            "reply" => reply_bodies(
                s(&input["body"]),
                &input["source"],
                s(&input["source_text"]),
                style,
                zone,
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
