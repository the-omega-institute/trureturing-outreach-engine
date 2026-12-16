//! First-turn convenience copy. The task request and pinned trees remain authoritative.
use crate::{Value, object, s, string};
use outreach_canon::{canonical, digest, parse, sha256};
use std::collections::BTreeMap;

pub const CAP: usize = 8 * 1024 * 1024;
// Keep time for the native build, the intent checkpoint and the CMA write.
pub const BUILD_AND_POST_SECONDS: u64 = 12;
pub type Result<T> = std::result::Result<T, &'static str>;

pub fn component(name: &str) -> bool {
    !name.is_empty()
        && !matches!(name, "." | ".." | ".git")
        && !name.starts_with('-')
        && !name.contains(['/', '\\', '*', '?', '[', ']'])
        && !name.chars().any(char::is_control)
}

pub fn ustar_path(path: &str) -> Option<(&str, &str)> {
    if path.len() <= 100 {
        return Some(("", path));
    }
    path.rmatch_indices('/').find_map(|(i, _)| {
        (i <= 155 && path.len() - i <= 101).then(|| (&path[..i], &path[i + 1..]))
    })
}

fn asset(value: &Value, repo: &str) -> Option<Value> {
    let tag = s(&value["release_tag"]);
    let name = s(value.get("name").unwrap_or(&value["asset"]));
    let sha = s(&value["sha256"]);
    let size = value["bytes"].as_u64()?;
    if ["repository", "repo"]
        .iter()
        .any(|field| value.get(*field).is_some_and(|v| v != repo))
        || !component(tag)
        || !component(name)
        || size > CAP as u64
        || sha.len() != 64
        || !sha.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    let path = format!("assets/{tag}/{name}");
    Some(object([
        ("tag", string(tag)),
        ("name", string(name)),
        ("sha256", string(sha.to_ascii_lowercase())),
        ("bytes", size.into()),
        ("path", string(path)),
    ]))
}

pub fn assets(
    inputs: &Value,
    repo: &str,
    mut left: usize,
    mut manifest_len: usize,
    omissions: &mut Vec<&'static str>,
) -> Result<Vec<Value>> {
    fn collect(v: &Value, repo: &str, map: &mut BTreeMap<String, Option<Value>>) {
        match v {
            Value::Array(items) => {
                for item in items {
                    collect(item, repo, map);
                }
            }
            Value::Object(fields) => {
                if let Some(a) = asset(v, repo) {
                    // Omit ambiguous references even if a later duplicate agrees.
                    map.entry(s(&a["path"]).to_owned())
                        .and_modify(|old| {
                            if old.as_ref() != Some(&a) {
                                *old = None;
                            }
                        })
                        .or_insert(Some(a));
                }
                for item in fields.values() {
                    collect(item, repo, map);
                }
            }
            _ => {}
        }
    }
    let mut map = BTreeMap::new();
    collect(inputs, repo, &mut map);
    // Reserve the manifest header and account for JSON array growth and tar padding.
    left = left.checked_sub(512).ok_or("over-cap")?;
    if manifest_len.next_multiple_of(512) > left {
        return Err("over-cap");
    }
    let mut selected = Vec::new();
    for a in map.into_values().flatten() {
        if ustar_path(s(&a["path"])).is_none() {
            omissions.push("tar-path");
            continue;
        }
        let size = a["bytes"].as_u64().ok_or("asset-size")? as usize;
        let next = manifest_len
            + canonical(&a).map_err(|_| "manifest")?.len()
            + usize::from(!selected.is_empty());
        let cost = 512 + size.next_multiple_of(512);
        if cost + next.next_multiple_of(512) <= left {
            left -= cost;
            manifest_len = next;
            selected.push(a);
        }
    }
    Ok(selected)
}

fn asset_metadata(asset: &Value) -> Value {
    object(["path", "sha256", "bytes"].map(|field| (field, asset[field].clone())))
}

/// Reuse only references that were verified and included on the first attempt.
/// Resolve download parameters from the request, never from the checkpoint.
pub fn replay_assets(previous: &Value, mut candidates: Vec<Value>) -> Result<Vec<Value>> {
    if previous["status"] == "pending" {
        let saved = previous["assets"].as_array().ok_or("intent-changed")?;
        let mut expected = saved.iter().peekable();
        candidates.retain(|asset| expected.next_if_eq(&&asset_metadata(asset)).is_some());
        if expected.next().is_some() {
            return Err("intent-changed");
        }
    }
    Ok(candidates)
}

pub fn skip(previous: &Value, reason: &str) -> Value {
    let mut state = previous.clone();
    state.as_object_mut().unwrap().shift_remove("asset_cache");
    state["status"] = string("skipped");
    state["reason"] = string(reason);
    state
}

/// Checkpoint this intent before POST. Never send different bytes on replay.
pub fn intent(
    r: &Value,
    bytes: &[u8],
    files: usize,
    manifest: &[u8],
    included: &[Value],
) -> Result<Value> {
    if bytes.len() > CAP {
        return Err("over-cap");
    }
    let previous = &r["previous"];
    let assets = Value::Array(included.iter().map(asset_metadata).collect());
    let sha = sha256(bytes);
    let manifest_sha = sha256(manifest);
    let root = s(&r["root"]);
    let task = s(&r["task"]);
    if !component(task) || !root.split('/').all(component) {
        return Err("worktree");
    }
    let path = format!("{root}/.outreach-inputs/{task}.tar");
    // A pending conditional write cannot reuse its key for a create-only body.
    let identity = digest(&Value::Array(vec![
        string("create"),
        r["agent"].clone(),
        r["command"].clone(),
        string(&path),
        string(&sha),
    ]))
    .map_err(|_| "identity")?;
    let key = format!("outreach-inputs-{identity}");
    if previous["status"] != "new"
        && (previous["status"] != "pending"
            || previous["attempt"] != 1
            || previous["path"] != path
            || previous["key"] != key
            || previous["sha256"] != sha
            || previous["assets"] != assets
            || previous["manifest_sha256"] != manifest_sha
            || previous["bytes"] != bytes.len())
    {
        return Err("intent-changed");
    }
    Ok(object([
        ("status", string("pending")),
        ("key", string(key)),
        ("path", string(path)),
        ("sha256", string(sha)),
        ("manifest_sha256", string(manifest_sha)),
        ("bytes", bytes.len().into()),
        ("files", files.into()),
        ("assets", assets),
        (
            "attempt",
            if previous["status"] == "new" {
                1.into()
            } else {
                2.into()
            },
        ),
    ]))
}

// Only explicit CMA codes can authorize removal or cross the public log boundary.
fn problem(body: &Value, depth: usize) -> Option<&'static str> {
    if depth == 0 {
        return None;
    }
    if let Some(raw) = body.as_str() {
        return problem(&parse(raw).ok()?, depth - 1);
    }
    if let Some(code) = body.get("code") {
        return match s(code) {
            "file_name_taken" => Some("file_name_taken"),
            "file_conflict" => Some("file_conflict"),
            "file_capacity" => Some("file_capacity"),
            "file_runtime_not_ready" => Some("file_runtime_not_ready"),
            "agent_not_ready" => Some("agent_not_ready"),
            _ => None,
        };
    }
    ["body", "response", "error"]
        .iter()
        .find_map(|key| problem(body.get(*key)?, depth - 1))
}

/// Return the durable outcome if interrupted, plus at most one next effect.
pub fn mutation(previous: &Value, step: &str, status: u64, raw: &str, view: &Value) -> Value {
    let code = parse(raw).ok().and_then(|body| problem(&body, 4));
    let mut result = object([]);
    let taken = || skip(previous, "file-name-taken");
    let state = match step {
        "delete" => {
            if (200..300).contains(&status) || status == 404 {
                result["next"] = string("retry");
            }
            taken()
        }
        "create" if status == 409 && code == Some("file_name_taken") => {
            // Checkpoint the terminal fallback before DELETE so restart cannot repeat it.
            result["next"] = string("delete");
            taken()
        }
        "create" | "retry" if status == 409 && code == Some("file_conflict") => {
            skip(previous, "file-conflict")
        }
        "create" => receipt(previous, status, raw, view),
        "retry" => {
            let state = receipt(previous, status, raw, view);
            if state["status"] == "written" {
                state
            } else {
                taken()
            }
        }
        _ => skip(previous, "unknown-operation"),
    };
    if let Some(code) = code {
        result["problem"] = string(code);
    }
    result["state"] = state;
    result
}

fn receipt(previous: &Value, status: u64, code: &str, view: &Value) -> Value {
    let transient = matches!(status, 408 | 425 | 429)
        || parse(code).is_ok_and(|body| body["response"]["status"] == 429)
        || ["file_capacity", "file_runtime_not_ready", "agent_not_ready"]
            .iter()
            .any(|problem| code.contains(problem));
    if (400..500).contains(&status) && !transient {
        return skip(previous, &format!("http-{status}"));
    }
    let mut state = previous.clone();
    if (200..300).contains(&status)
        && view["path"].is_string()
        && view["sha256"].is_string()
        && view["size_bytes"].is_u64()
        && view["path"] == previous["path"]
        && view["sha256"] == previous["sha256"]
        && view["size_bytes"] == previous["bytes"]
    {
        state["status"] = string("written");
    } else if previous["attempt"] == 2 {
        return skip(previous, "write-uncertain");
    }
    state
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicit_name_collision_can_remove_once() {
        let pending = object([("status", string("pending")), ("attempt", 1.into())]);
        let decide = |step, status, raw| mutation(&pending, step, status, raw, &Value::Null);
        let taken = r#"{"body":"{\"code\":\"file_name_taken\"}"}"#;
        assert_eq!(decide("create", 409, taken)["next"], "delete");
        for raw in [
            "file_name_taken",
            r#"{"detail":"file_name_taken"}"#,
            r#"{"code":"private","request_id":"file_name_taken"}"#,
        ] {
            let result = decide("create", 409, raw);
            assert_eq!(result, object([("state", skip(&pending, "http-409"))]));
        }
        assert!(decide("create", 503, taken).get("next").is_none());
        assert_eq!(decide("delete", 404, "")["next"], "retry");
        for result in [
            decide("delete", 403, ""),
            decide("retry", 409, taken),
            decide("retry", 0, ""),
            decide("retry", 200, ""),
        ] {
            assert!(result.get("next").is_none());
            assert_eq!(result["state"]["reason"], "file-name-taken");
        }
    }

    #[test]
    fn original_execution_only() {
        let mut r = object([
            ("root", string("agent/work")),
            ("task", string("sample")),
            ("agent", string("synthetic")),
            ("command", string("first")),
            ("previous", object([("status", string("new"))])),
        ]);
        let first = intent(&r, b"archive", 1, b"manifest", &[]).unwrap();
        assert_eq!(receipt(&first, 413, "", &Value::Null)["reason"], "http-413");
        r["previous"] = receipt(&first, 0, "", &Value::Null);
        assert!(intent(&r, b"changed", 1, b"manifest", &[]).is_err());
        assert!(intent(&r, b"archive", 1, b"changed", &[]).is_err());
        let retry = intent(&r, b"archive", 1, b"manifest", &[]).unwrap();
        assert_eq!(retry["key"], first["key"]);
        assert_eq!(receipt(&retry, 502, "", &Value::Null)["status"], "skipped");
        r["command"] = string("second");
        assert!(intent(&r, b"archive", 1, b"manifest", &[]).is_err());
        r["command"] = string("first");
        r["root"] = string("agent/other");
        assert!(intent(&r, b"archive", 1, b"manifest", &[]).is_err());
        r["root"] = string("agent/work");
        let view = object([
            ("path", first["path"].clone()),
            ("sha256", first["sha256"].clone()),
            ("size_bytes", 7.into()),
        ]);
        assert_eq!(receipt(&first, 200, "", &Value::Null), first);
        r["previous"] = receipt(&first, 200, "", &view);
        assert_eq!(r["previous"]["status"], "written");
        assert!(intent(&r, b"archive", 1, b"manifest", &[]).is_err());
    }

    #[test]
    fn components_are_literal() {
        for name in [
            "", ".", "..", ".git", "-x", "/foo", "a\\b", "*", "?", "[abc]", "a\n", "\0",
        ] {
            assert!(!component(name));
        }
        for name in ["review.json", "synthetic-tag", "file name"] {
            assert!(component(name));
        }
    }

    #[test]
    fn assets_use_remaining_space_once_per_unambiguous_local_path() {
        let sample = |name: &str, size: usize| {
            object([
                ("release_tag", string("tag")),
                ("name", string(name)),
                ("bytes", size.into()),
                ("sha256", string(sha256(b"x"))),
            ])
        };
        let mut foreign = sample("a", 1);
        foreign["repository"] = string("fixture/foreign");
        let incomplete = object([("release_tag", string("incomplete"))]);
        let good = sample("ok", 1);
        let inputs = Value::Array(vec![
            foreign,
            incomplete,
            sample("b", 1025),
            sample("bad", 1),
            sample("bad", 2),
            sample("../invalid", 1),
            good.clone(),
            good,
            sample("z", 0),
        ]);
        let plan = |space, len| assets(&inputs, "fixture/local", space, len, &mut vec![]);
        let result = plan(2048, 32).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0]["path"], "assets/tag/ok");
        assert_eq!(plan(2560, 32).unwrap().len(), 2);
        assert_eq!(plan(2048, 512).unwrap()[0]["name"], "z");
        assert_eq!(plan(1024, 513), Err("over-cap"));
    }
}
