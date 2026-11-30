//! Coverage consumes the actual tick receipt, independent of delivery failure.
use crate::Result;
use serde_json::Value;
use std::{fs, io::Write, process::Command};

const REPO: &str = "the-omega-institute/trureturing-outreach-engine";
pub fn source(
    event: &str,
    payload: &Value,
    repo: &str,
    reference: &str,
) -> Result<Option<(u64, u64)>> {
    if repo != REPO || reference != "refs/heads/main" {
        return Err("coverage must use the registered main source".into());
    }
    if event == "workflow_dispatch" {
        return Ok(None);
    }
    let run = &payload["workflow_run"];
    if event != "workflow_run"
        || run["head_repository"]["full_name"] != REPO
        || run["head_branch"] != "main"
        || run["path"] != ".github/workflows/outreach-control.yml"
        || run["status"] != "completed"
        || run["conclusion"] == "cancelled"
        || !matches!(
            run["event"].as_str(),
            Some("schedule" | "workflow_dispatch")
        )
    {
        return Err("coverage source identity or completion is not admitted".into());
    }
    let id = run["id"]
        .as_u64()
        .filter(|id| *id > 0)
        .ok_or("invalid source run")?;
    let attempt = run["run_attempt"]
        .as_u64()
        .filter(|id| *id > 0)
        .ok_or("invalid source attempt")?;
    Ok(Some((id, attempt)))
}
pub fn tick_succeeded(value: &Value) -> Result<bool> {
    let jobs = value["jobs"].as_array().ok_or("missing source jobs")?;
    if jobs.len() >= 100
        || value["total_count"]
            .as_u64()
            .is_none_or(|n| n as usize != jobs.len())
    {
        return Err("source job inventory is incomplete".into());
    }
    let jobs = jobs
        .iter()
        .filter(|job| job["name"] == "coordinator")
        .collect::<Vec<_>>();
    if jobs.len() != 1 {
        return Err("source coordinator job is missing or ambiguous".into());
    }
    let job = jobs[0];
    if job["conclusion"] != "success" {
        return Ok(false);
    }
    let steps = job["steps"].as_array().ok_or("source steps missing")?;
    Ok(steps
        .iter()
        .filter(|step| step["name"] == "Run coordinator tick")
        .count()
        == 1
        && steps
            .iter()
            .any(|step| step["name"] == "Run coordinator tick" && step["conclusion"] == "success"))
}
pub fn run() -> Result<()> {
    let env = |key| std::env::var(key).map_err(|_| format!("missing {key}"));
    let payload = fs::read(env("GITHUB_EVENT_PATH")?).map_err(|e| e.to_string())?;
    let payload: Value = serde_json::from_slice(&payload).map_err(|e| e.to_string())?;
    let source = source(
        &env("GITHUB_EVENT_NAME")?,
        &payload,
        &env("GITHUB_REPOSITORY")?,
        &env("GITHUB_REF")?,
    )?;
    let eligible = if let Some((id, attempt)) = source {
        let path = format!("repos/{REPO}/actions/runs/{id}/attempts/{attempt}/jobs?per_page=100");
        let output = Command::new("gh")
            .args(["api", &path])
            .output()
            .map_err(|e| e.to_string())?;
        if !output.status.success() || output.stdout.len() > 1024 * 1024 {
            return Err("source job readback unavailable".into());
        }
        tick_succeeded(&serde_json::from_slice(&output.stdout).map_err(|e| e.to_string())?)?
    } else {
        true
    };
    if let Ok(path) = env("GITHUB_OUTPUT") {
        writeln!(
            fs::OpenOptions::new()
                .append(true)
                .open(path)
                .map_err(|e| e.to_string())?,
            "eligible={eligible}"
        )
        .map_err(|e| e.to_string())?;
    }
    println!(
        "{}",
        serde_json::json!({"schema":"outreach.coverage-admission.v1","eligible":eligible,"source_attempt":source})
    );
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn event() -> Value {
        json!({"workflow_run":{"id":123,"run_attempt":2,"head_repository":{"full_name":REPO},"head_branch":"main","path":".github/workflows/outreach-control.yml","event":"workflow_dispatch","status":"completed","conclusion":"failure"}})
    }
    fn jobs() -> Value {
        json!({"total_count":2,"jobs":[{"name":"coordinator","conclusion":"success","steps":[{"name":"Run coordinator tick","conclusion":"success"}]},{"name":"delivery","conclusion":"failure"}]})
    }
    #[test]
    fn delivery_failure_does_not_block_a_completed_tick() {
        assert_eq!(
            source("workflow_run", &event(), REPO, "refs/heads/main").unwrap(),
            Some((123, 2))
        );
        assert!(tick_succeeded(&jobs()).unwrap());
    }
    #[test]
    fn failed_ticks_diagnostics_and_unknown_inventory_cannot_admit_coverage() {
        let mut failed = jobs();
        failed["jobs"][0]["conclusion"] = "failure".into();
        assert!(!tick_succeeded(&failed).unwrap());
        let mut diagnostic = jobs();
        diagnostic["jobs"][0]["steps"][0]["name"] = "Run coordinator diagnostic".into();
        assert!(!tick_succeeded(&diagnostic).unwrap());
        let mut partial = jobs();
        partial["total_count"] = 3.into();
        assert!(tick_succeeded(&partial).is_err());
    }
    #[test]
    fn manual_coverage_is_explicit_and_foreign_or_cancelled_sources_are_refused() {
        assert_eq!(
            source("workflow_dispatch", &Value::Null, REPO, "refs/heads/main").unwrap(),
            None
        );
        for field in ["head_branch", "path", "conclusion"] {
            let mut payload = event();
            payload["workflow_run"][field] = if field == "conclusion" {
                "cancelled"
            } else {
                "foreign"
            }
            .into();
            assert!(source("workflow_run", &payload, REPO, "refs/heads/main").is_err());
        }
    }
}
