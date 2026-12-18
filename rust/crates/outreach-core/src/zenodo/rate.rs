//! Account-wide Zenodo admission. The serialized writer supplies the UTC
//! clock and the last private checkpoint, never a clock from the provider.
use crate::{Error, Result, Value, gates::instant_micros, mailbox::utc_stamp_micros, object, s};

pub const SCHEMA: &str = "outreach.zenodo-rate.v1";
const SECOND: i64 = 1_000_000;
const MAX_EPOCH: i64 = 253_402_300_799; // Last whole second of year 9999.
const MAX_WAIT: i64 = 6 * 3600;

/// Rebuild timestamps before projecting them. The general ISO parser accepts
/// arbitrary separators, offsets, and fractional suffixes.
pub(crate) fn utc(value: &Value) -> Option<i64> {
    let micros = instant_micros(value)?;
    ((0..=(MAX_EPOCH * SECOND)).contains(&micros) && utc_stamp_micros(micros) == s(value))
        .then_some(micros)
}

fn number(raw: &Value) -> Option<i64> {
    let digits = raw.as_str()?.trim_matches([' ', '\t']);
    digits
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| digits.parse().ok())?
}

/// Parse an HTTP Retry-After date into Unix seconds.
pub fn http_date(raw: &str) -> Option<i64> {
    // IMF-fixdate, e.g. Fri, 18 Dec 2026 03:00:00 GMT.
    let fields: Vec<_> = raw.trim_matches([' ', '\t']).split(' ').collect();
    let [weekday, day, month, year, clock, "GMT"] = fields.as_slice() else {
        return None;
    };
    if !matches!(
        *weekday,
        "Mon," | "Tue," | "Wed," | "Thu," | "Fri," | "Sat," | "Sun,"
    ) || day.len() != 2
        || year.len() != 4
        || clock.len() != 8
    {
        return None;
    }
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|m| m == month)?
        + 1;
    let stamp = format!("{year}-{month:02}-{day}T{clock}Z");
    Some(utc(&stamp.into())? / SECOND)
}

fn endpoint(method: &str, path: &str) -> &'static str {
    let parts: Vec<_> = path.trim_matches('/').split('/').collect();
    match (method, parts.as_slice()) {
        ("GET", ["deposit", "depositions"]) => "depositions-list",
        ("POST", ["deposit", "depositions"]) => "deposition-create",
        ("GET", ["deposit", "depositions", _]) => "deposition-read",
        ("PUT", ["deposit", "depositions", _]) => "deposition-update",
        ("DELETE", ["deposit", "depositions", _, "files", _]) => "files-delete",
        ("PUT", ["files", _, _]) => "files-upload",
        ("POST", ["deposit", "depositions", _, "actions", "publish"]) => "publish",
        ("POST", ["deposit", "depositions", _, "actions", "newversion"]) => "new-version",
        _ => "other",
    }
}

/// The newest immutable generation wins even if the previous writer was
/// interrupted between the upload and cleanup. No ledger pointer edits.
fn inventory(assets: &Value) -> Result<Value> {
    let mut names = Vec::new();
    let mut generation = 0;
    for name in assets
        .as_array()
        .ok_or_else(|| Error::new("Invalid rate inventory"))?
    {
        let Some(digits) = s(name)
            .strip_prefix("zenodo-rate-")
            .and_then(|n| n.strip_suffix(".json"))
        else {
            continue;
        };
        if digits.len() != 20 || !digits.bytes().all(|c| c.is_ascii_digit()) {
            continue;
        }
        let number = digits
            .parse::<u64>()
            .map_err(|_| Error::new("Invalid rate asset"))?;
        names.push(name.clone());
        generation = generation.max(number);
    }
    let next = generation
        .checked_add(1)
        .ok_or_else(|| Error::new("Invalid rate generation"))?;
    let latest = names.iter().max_by_key(|n| s(n)).cloned();
    Ok(object([
        ("schema", SCHEMA.into()),
        ("latest", latest.into()),
        ("next", format!("zenodo-rate-{next:020}.json").into()),
        ("retire", names.into()),
    ]))
}

fn observation(event: &Value, now: i64) -> Result<(Value, Option<i64>)> {
    let method = match s(&event["method"]) {
        m @ ("GET" | "PUT" | "POST" | "DELETE") => m,
        _ => return Err(Error::new("Invalid Zenodo method")),
    };
    let headers = &event["headers"];
    let after = &headers["retry-after"];
    let seconds = number(after).filter(|&n| n <= (MAX_EPOCH * SECOND - now) / SECOND);
    let date = http_date(s(after));
    let reset = number(&headers["x-ratelimit-reset"]).filter(|&n| n <= MAX_EPOCH);
    let until = seconds
        .map(|n| now + n * SECOND)
        .max(date.map(|n| n * SECOND))
        .max(reset.map(|n| n * SECOND))
        .filter(|&t| t > now);
    let diagnostic = object([
        ("zenodo_class", event["status"].clone()),
        ("observed_at", utc_stamp_micros(now).into()),
        ("method", method.into()),
        ("endpoint", endpoint(method, s(&event["path"])).into()),
        (
            "retry_after",
            seconds
                .or_else(|| date.map(|t| (t - now / SECOND).max(0)))
                .into(),
        ),
        (
            "retry_after_date",
            date.map(|t| utc_stamp_micros(t * SECOND)).into(),
        ),
        ("limit", number(&headers["x-ratelimit-limit"]).into()),
        (
            "remaining",
            number(&headers["x-ratelimit-remaining"]).into(),
        ),
        ("reset", reset.into()),
    ]);
    Ok((diagnostic, until))
}

/// One decision per admission, first success after throttling, or 429/503.
/// Expiry permits requests but does not by itself clear a failure streak.
pub fn request(input: &Value) -> Result<Value> {
    if let Some(assets) = input.get("assets") {
        return inventory(assets);
    }
    let now = instant_micros(&input["observed_at"])
        .filter(|&n| (0..=(MAX_EPOCH - MAX_WAIT) * SECOND).contains(&n))
        .ok_or_else(|| Error::new("Invalid Zenodo observation time"))?;
    let previous = &input["state"];
    let (mut consecutive, mut until) = if previous.is_null() {
        (0, None)
    } else {
        let count = previous["consecutive_429"]
            .as_u64()
            .ok_or_else(|| Error::new("Invalid Zenodo rate count"))?;
        let deadline = utc(&previous["not_before"]);
        if previous["schema"] != SCHEMA
            || (count == 0 && previous.get("not_before") != Some(&Value::Null))
            || (count != 0 && deadline.is_none())
        {
            return Err(Error::new("Invalid Zenodo rate checkpoint"));
        }
        (count, deadline)
    };
    let mut result = object([("schema", SCHEMA.into())]);
    let event = &input["response"];
    let reset = input["success"] == true && consecutive > 0;
    result["checkpoint"] = (reset || !event.is_null()).into();
    let mut stop = false;
    if input["success"] == true {
        consecutive = 0;
        until = None;
    }
    if !event.is_null() {
        if !matches!(event["status"].as_u64(), Some(429 | 503)) {
            return Err(Error::new("Invalid Zenodo rate response"));
        }
        let (diagnostic, hint) = observation(event, now)?;
        result["diagnostic"] = diagnostic;
        if event["status"] == 429 {
            stop = true;
            let backoff = now + ((15 * 60_i64) << consecutive.min(5)) * SECOND;
            // Neither a short reset window nor an early probe can shorten the wait.
            until = until.max(hint).max(Some(backoff));
            consecutive = consecutive.saturating_add(1);
        }
    }
    // Bound both provider hints and previously saved deadlines. Persist the
    // correction so a legacy outlier cannot start another six hours on each load.
    let latest = now + MAX_WAIT * SECOND;
    if until.is_some_and(|t| t > latest) {
        until = Some(latest);
        result["checkpoint"] = true.into();
    }
    let deadline = until.map(utc_stamp_micros);
    result["state"] = object([
        ("schema", SCHEMA.into()),
        ("consecutive_429", consecutive.into()),
        ("not_before", deadline.clone().into()),
    ]);
    if until.is_some_and(|t| t > now) {
        result["zenodo_cooldown_until"] = deadline.into();
        stop = stop || input["probe"] != true;
    }
    result["stop"] = stop.into();
    // Only values constructed here can reach the public line. Raw headers
    // and request paths never cross this boundary.
    let mut public = Vec::new();
    if let Some(d) = result.get("diagnostic") {
        public.push(format!("zenodo_class={}", d["zenodo_class"]));
        public.push(format!("method={}", s(&d["method"])));
        public.push(format!("endpoint={}", s(&d["endpoint"])));
        for key in ["retry_after", "limit", "remaining", "reset"] {
            if let Some(n) = d[key].as_u64() {
                public.push(format!("{key}={n}"));
            }
        }
    }
    if let Some(deadline) = result.get("zenodo_cooldown_until") {
        public.push(format!("zenodo_cooldown_until={}", s(deadline)));
    }
    result["public"] = public.join(" ").into();
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limited(after: &str, reset: &str) -> Value {
        object([
            ("observed_at", "2026-12-18T00:00:00.250000Z".into()),
            (
                "response",
                object([
                    ("status", 429.into()),
                    ("method", "DELETE".into()),
                    ("path", "/deposit/depositions/123/files/secret".into()),
                    (
                        "headers",
                        object([
                            ("retry-after", after.into()),
                            ("x-ratelimit-reset", reset.into()),
                        ]),
                    ),
                ]),
            ),
        ])
    }

    #[test]
    fn deadlines_are_conservative_and_probes_cannot_shorten_them() {
        let first = request(&limited(" 30 ", "1797555600")).unwrap();
        assert_eq!(first["state"]["not_before"], "2026-12-18T01:00:00Z");
        let mut early = limited("2", "1797552000");
        early["state"] = first["state"].clone();
        early["probe"] = true.into();
        let next = request(&early).unwrap();
        assert_eq!(next["state"]["not_before"], first["state"]["not_before"]);
        assert_eq!(next["state"]["consecutive_429"], 2);
        assert_eq!(next["stop"], true);
        let late = request(&limited("36000", "1797555600")).unwrap();
        assert_eq!(late["state"]["not_before"], "2026-12-18T06:00:00.250000Z");
        assert_eq!(late["diagnostic"]["retry_after"], 36000);
        assert!(!s(&late["public"]).contains("secret"));
        assert_eq!(late["diagnostic"]["endpoint"], "files-delete");
    }

    #[test]
    fn a_repaired_deadline_is_saved_once_and_expires() {
        let mut input = limited("60", "1797552060");
        let first = request(&input).unwrap();
        assert_eq!(first["state"]["not_before"], "2026-12-18T00:15:00.250000Z");
        input["response"] = Value::Null;
        input["state"] = first["state"].clone();
        input["state"]["not_before"] = "9999-12-31T23:59:59Z".into();
        let repaired = request(&input).unwrap();
        assert_eq!(repaired["checkpoint"], true);
        assert_eq!(
            repaired["state"]["not_before"],
            "2026-12-18T06:00:00.250000Z"
        );
        input["state"] = repaired["state"].clone();
        input["observed_at"] = "2026-12-18T06:00:00.249999Z".into();
        let waiting = request(&input).unwrap();
        assert_eq!(waiting["stop"], true);
        assert_eq!(waiting["checkpoint"], false);
        input["observed_at"] = repaired["state"]["not_before"].clone();
        let ready = request(&input).unwrap();
        assert_eq!(ready["stop"], false);
        assert_eq!(ready["state"]["consecutive_429"], 1);
    }

    #[test]
    fn stale_or_invalid_hints_use_backoff_without_echoing_inputs() {
        for value in [
            "0",
            "-4",
            "Thu, 17 Dec 2026 23:59:59 GMT",
            "Fri, 32 Dec 2026 01:00:00 GMT",
            "999999999999999999999999",
            "60\n::warning::secret",
            "secret",
        ] {
            let plan = request(&limited(value, "1797552000")).unwrap();
            assert_eq!(plan["state"]["not_before"], "2026-12-18T00:15:00.250000Z");
            assert!(!format!("{plan:?}").contains("secret"));
        }
        let mut bad = limited("60", "");
        bad["response"]["method"] = "GET\nsecret".into();
        assert!(request(&bad).is_err());
    }

    #[test]
    fn paths_never_supply_public_labels() {
        for (method, path, class) in [
            ("GET", "/deposit/depositions", "depositions-list"),
            ("GET", "/deposit/depositions/123", "deposition-read"),
            ("PUT", "/deposit/depositions/123", "deposition-update"),
            ("PUT", "/files/private/note-v1.pdf", "files-upload"),
            ("POST", "/deposit/depositions", "deposition-create"),
            (
                "POST",
                "/deposit/depositions/123/actions/publish",
                "publish",
            ),
            (
                "POST",
                "/deposit/depositions/123/actions/newversion",
                "new-version",
            ),
            ("GET", "/private", "other"),
        ] {
            assert_eq!(endpoint(method, path), class);
        }
    }
}
