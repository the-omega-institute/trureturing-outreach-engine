//! Local workflow reads shared by ingestion replay and the shadow collector.
use outreach_canon::{Error, Result, Value};
use outreach_core::{s, validation};
use std::{fs, path::Path, process::Command};

pub fn workflow_files(kind: &str, root: &Path, engine: &Path) -> Result<Value> {
    outreach_canon::workflow_inputs(kind, false, |path| {
        let overlay = root.join("policy/managed").join(path);
        let path = if !path.ends_with(".py") && overlay.is_file() {
            overlay
        } else {
            engine.join("managed").join(path)
        };
        match fs::read_to_string(path) {
            Ok(v) => Ok(Some(v)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::new(e.to_string())),
        }
    })
}

fn pinned_text(repo: &Path, revision: &Value, path: &str) -> Result<Option<String>> {
    validation::require(validation::hex(revision, 40), "Pin the workflow commit")?;
    let blob = format!("{}:{path}", s(revision));
    if repo.join(".git").exists()
        && let Ok(output) = Command::new("git")
            .args(["--no-lazy-fetch", "cat-file", "blob", &blob])
            .current_dir(repo)
            .output()
        && output.status.success()
    {
        return Ok(Some(outreach_canon::decode_utf8(&output.stdout)?.into()));
    }
    Ok(None)
}

/// Resolve the same immutable policy as managed.policy.policy_text. Only a
/// proven absent overlay permits the non-hosted default at the engine pin.
pub fn shortnote_workflow(root: &Path, engine: &Path, request: &Value) -> Result<Value> {
    let source = &request["source_revision"];
    let path = "managed/research/workflow.json";
    let pinned = if let Some(policy) = request.get("policy_revision") {
        let overlay = format!("policy/{path}");
        let text = pinned_text(root, policy, &overlay)?;
        if text.is_none()
            && root.join(".git").exists()
            && let Ok(entry) = Command::new("git")
                .args(["--no-lazy-fetch", "ls-tree", s(policy), "--", &overlay])
                .current_dir(root)
                .output()
            && entry.status.success()
            && entry.stdout.is_empty()
        {
            if std::env::var("GITHUB_ACTIONS").as_deref() == Ok("true")
                && std::env::var_os("OUTREACH_DATA_ROOT").is_some_and(|s| !s.is_empty())
            {
                return Err(Error::new(
                    "Operative policy missing: managed/research/workflow.json",
                ));
            }
            pinned_text(engine, source, path)?
        } else {
            text
        }
    } else {
        pinned_text(root, source, path)?
    };
    if let Some(text) = pinned {
        return outreach_canon::parse(&text);
    }
    // In a shallow checkout the complete scoped digest can establish identity.
    let files = workflow_files("shortnote", root, engine)?;
    validation::require(
        request["workflow_hash"] == outreach_canon::digest(&files)?,
        "Pinned short-note workflow unavailable",
    )?;
    outreach_canon::parse(s(&files["research/workflow.json"]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_core::{object, string};

    #[test]
    fn reads_only_the_revision_in_the_request() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let git = |args: &[&str]| {
            let out = Command::new("git")
                .current_dir(root)
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .args([
                    "-c",
                    "user.name=Synthetic",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "{args:?}");
            string(String::from_utf8(out.stdout).unwrap().trim())
        };
        git(&["init", "--quiet"]);
        let file = "managed/research/workflow.json";
        let overlay = format!("policy/{file}");
        let pin = |name: &str, value: &str| {
            fs::create_dir_all(root.join(name).parent().unwrap()).unwrap();
            fs::write(root.join(name), value).unwrap();
            git(&["add", name]);
            git(&["commit", "--quiet", "-m", "Synthetic policy"]);
            git(&["rev-parse", "HEAD"])
        };
        let source = pin(file, r#"{"fixture":"source"}"#);
        let policy = pin(&overlay, r#"{"fixture":"pinned"}"#);
        pin(&overlay, r#"{"fixture":"newer"}"#);
        let mut request = object([("source_revision", source.clone())]);
        let read = |r: &Value| shortnote_workflow(root, root, r).unwrap()["fixture"].clone();
        assert_eq!(read(&request), "source");
        request["policy_revision"] = policy;
        assert_eq!(read(&request), "pinned");
        request["policy_revision"] = source;
        assert_eq!(read(&request), "source");
        request["policy_revision"] = string("a".repeat(40));
        assert!(shortnote_workflow(root, root, &request).is_err());
    }
}
