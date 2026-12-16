//! Validate platform queues, registered writer locks and native prerequisites.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};
use yaml_rust2::{Yaml, YamlLoader};
pub mod coverage;
pub mod rust_writers;

pub type Result<T> = std::result::Result<T, String>;
const WRITER: &str = "outreach-control-single-writer";
const REGISTERED: [(&str, &str); 5] = [
    ("outreach-control.yml", "coordinator"),
    ("outreach-control.yml", "delivery"),
    ("short-notes.yml", ""),
    ("result-coverage.yml", "coverage"),
    ("methodology-publish.yml", ""),
];
pub fn parse(source: &str) -> Result<Yaml> {
    let mut documents = YamlLoader::load_from_str(source).map_err(|e| e.to_string())?;
    if documents.len() != 1 {
        return Err("one YAML document required".into());
    }
    Ok(documents.remove(0))
}
pub fn load(root: &Path) -> Result<BTreeMap<String, Yaml>> {
    let mut documents = BTreeMap::new();
    for entry in fs::read_dir(root).map_err(|e| e.to_string())? {
        let path = entry.map_err(|e| e.to_string())?.path();
        if !matches!(
            path.extension().and_then(|s| s.to_str()),
            Some("yml" | "yaml")
        ) {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or("invalid workflow name")?;
        let raw = fs::read_to_string(&path).map_err(|e| format!("{name}: {e}"))?;
        documents.insert(
            name.into(),
            parse(&raw).map_err(|e| format!("{name}: {e}"))?,
        );
    }
    Ok(documents)
}
fn concurrency(
    file: &str,
    job: &str,
    value: &Yaml,
    seen: &mut BTreeSet<(String, String)>,
) -> Result<()> {
    let group = value["group"]
        .as_str()
        .or_else(|| value.as_str())
        .unwrap_or("");
    let queue = &value["queue"];
    if !queue.is_badvalue() {
        match queue.as_str() {
            Some("max") => {
                if !value["cancel-in-progress"].is_badvalue()
                    && value["cancel-in-progress"].as_bool() != Some(false)
                {
                    return Err(format!(
                        "{file}/{job}: queue max requires cancellation disabled"
                    ));
                }
            }
            Some("single") => (),
            _ => {
                return Err(format!(
                    "{file}/{job}: queue must be the literal max or single"
                ));
            }
        }
    }
    let registered = REGISTERED.contains(&(file, job));
    if registered {
        let correct_group = group == WRITER;
        if !correct_group
            || queue.as_str() != Some("max")
            || value["cancel-in-progress"].as_bool() != Some(false)
        {
            return Err(format!(
                "{file}/{job}: registered writer must retain the shared queued lock"
            ));
        }
        seen.insert((file.into(), job.into()));
    } else if group.contains(WRITER) {
        return Err(format!(
            "{file}/{job}: shared writer reference is not registered"
        ));
    }
    Ok(())
}
fn coverage_build(file: &str, name: &str, job: &Yaml) -> Result<()> {
    // Each job gets a fresh runner. A cache hit can skip compilation, but a
    // cache miss must build the release helper used by maintenance.check().
    let mut built = false;
    for step in job["steps"].as_vec().into_iter().flatten() {
        let Some(run) = step["run"].as_str() else {
            continue;
        };
        let run = run.replace("\\\n", " ");
        for command in run.split(['\n', ';', '|', '&']) {
            let words: Vec<_> = command
                .split_whitespace()
                .take_while(|s| !s.starts_with('#'))
                .map(|s| s.trim_matches(['\'', '"']))
                .collect();
            if !built
                && words
                    .windows(3)
                    .any(|w| w == ["-m", "managed.hosted", "coverage"])
            {
                return Err(format!(
                    "{file}/{name}: build outreach-creation-recovery in rust before managed.hosted coverage"
                ));
            }
            if step["working-directory"].as_str() == Some("rust")
                && words.starts_with(&["cargo", "build", "--locked", "--release"])
                && words
                    .windows(2)
                    .any(|w| w == ["--bin", "outreach-creation-recovery"])
                && (step["if"].is_badvalue()
                    || step["if"].as_str()
                        == Some("steps.recovery-cache.outputs.cache-hit != 'true'"))
                && (step["continue-on-error"].is_badvalue()
                    || step["continue-on-error"].as_bool() == Some(false))
            {
                built = true;
            }
        }
    }
    Ok(())
}
pub fn validate(documents: &BTreeMap<String, Yaml>) -> Result<()> {
    let mut seen = BTreeSet::new();
    for (file, document) in documents {
        concurrency(file, "", &document["concurrency"], &mut seen)?;
        let jobs = document["jobs"]
            .as_hash()
            .ok_or_else(|| format!("{file}: missing jobs"))?;
        for (name, job) in jobs {
            let name = name.as_str().ok_or("invalid job name")?;
            concurrency(file, name, &job["concurrency"], &mut seen)?;
            coverage_build(file, name, job)?;
        }
    }
    for (file, job) in REGISTERED {
        if !seen.contains(&(file.into(), job.into())) {
            return Err(format!("missing registered writer {file}/{job}"));
        }
    }
    let control = &documents["outreach-control.yml"]["concurrency"];
    let group = control["group"].as_str().ok_or("missing wake-up group")?;
    if !group.contains("outreach-coordinator-wakeups")
        || !group.contains("outreach-operator-")
        || control["cancel-in-progress"].as_bool() != Some(false)
        || !(control["queue"].is_badvalue() || control["queue"].as_str() == Some("single"))
    {
        return Err("routine coalescing and explicit operator workflow identities must remain separate from the writer".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bundle() -> BTreeMap<String, Yaml> {
        load(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows")).unwrap()
    }
    fn changed(file: &str, from: &str, to: &str) -> BTreeMap<String, Yaml> {
        let mut docs = bundle();
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows");
        let raw = fs::read_to_string(root.join(file)).unwrap();
        assert!(raw.contains(from));
        docs.insert(file.into(), parse(&raw.replacen(from, to, 1)).unwrap());
        docs
    }
    #[test]
    fn actual_registered_workflows_have_one_retained_writer_lock() {
        validate(&bundle()).unwrap();
    }
    #[test]
    fn coverage_needs_a_release_build_in_the_same_job_before_refresh() {
        let build = "cargo build --locked --release --bin outreach-creation-recovery";
        for replacement in [
            "true",
            "cargo build --locked --bin outreach-creation-recovery",
            "cargo build --locked --release --bin outreach-note-chain",
        ] {
            let docs = changed("result-coverage.yml", build, replacement);
            assert!(
                validate(&docs)
                    .unwrap_err()
                    .contains("outreach-creation-recovery")
            );
        }
        let mut docs = bundle();
        let other = format!(
            "
jobs:
  setup:
    steps:
      - run: {build}
        working-directory: rust
  refresh:
    steps:
      - run: python3 -m managed.hosted coverage
      - run: {build}
        working-directory: rust
"
        );
        docs.insert("other.yml".into(), parse(&other).unwrap());
        assert!(validate(&docs).unwrap_err().contains("other.yml/refresh"));
    }
    #[test]
    fn pending_manual_requests_cannot_revert_to_a_replaceable_slot() {
        assert!(validate(&changed("short-notes.yml", "queue: max", "queue: single")).is_err());
        assert!(validate(&changed("short-notes.yml", "  queue: max\n", "")).is_err());
    }
    #[test]
    fn a_writer_cannot_move_to_a_parallel_lock() {
        assert!(
            validate(&changed(
                "short-notes.yml",
                "group: outreach-control-single-writer",
                "group: parallel-writer"
            ))
            .is_err()
        );
    }
    #[test]
    fn cancelled_writers_and_invalid_platform_values_are_rejected() {
        assert!(
            validate(&changed(
                "short-notes.yml",
                "cancel-in-progress: false",
                "cancel-in-progress: true"
            ))
            .is_err()
        );
        for invalid in ["many", "true", "${{ inputs.queue }}"] {
            assert!(
                validate(&changed(
                    "short-notes.yml",
                    "queue: max",
                    &format!("queue: {invalid}")
                ))
                .is_err()
            );
        }
    }
    #[test]
    fn a_missing_or_undeclared_writer_is_an_error() {
        let mut docs = bundle();
        docs.remove("methodology-publish.yml");
        assert!(validate(&docs).is_err());
        let mut docs = bundle();
        docs.insert("undeclared.yml".into(),parse("concurrency: {group: outreach-control-single-writer, queue: max, cancel-in-progress: false}\njobs: {}\n").unwrap());
        assert!(validate(&docs).is_err());
    }
    #[test]
    fn platform_queue_validation_also_covers_other_concurrency_groups() {
        for invalid in ["queue: many", "queue: max, cancel-in-progress: true"] {
            let mut docs = bundle();
            docs.insert(
                "other.yml".into(),
                parse(&format!(
                    "concurrency: {{group: other, {invalid}}}\njobs: {{}}\n"
                ))
                .unwrap(),
            );
            assert!(validate(&docs).is_err());
        }
    }
    #[test]
    fn the_replaceable_wake_up_slot_cannot_absorb_an_operator_request() {
        assert!(
            validate(&changed(
                "outreach-control.yml",
                "outreach-operator-",
                "merged-operator-"
            ))
            .is_err()
        );
    }
}
