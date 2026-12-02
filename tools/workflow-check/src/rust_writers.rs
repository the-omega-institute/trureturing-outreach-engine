//! Pre-cutover guard for native writer jobs. Direct native writer/coordinator
//! commands are recognized below. Indirect script/action entry points must set
//! OUTREACH_RUST_WRITER: true in the job or step env when they are introduced.
use crate::{Result, WRITER};
use std::collections::BTreeMap;
use yaml_rust2::Yaml;

fn marked(value: &Yaml) -> bool {
    value.as_bool() == Some(true) || value.as_str() == Some("true")
}
fn runs_writer(source: &str) -> bool {
    source.split(['\n', ';', '|', '&']).any(|command| {
        let tokens: Vec<_> = command
            .split(|c: char| c.is_whitespace() || ['\'', '"', '\\', '(', ')'].contains(&c))
            .filter(|s| !s.is_empty())
            .collect();
        // Building a writer does not enter the live write path.
        if tokens
            .windows(2)
            .any(|t| t[0] == "cargo" && ["build", "test", "check", "clippy"].contains(&t[1]))
        {
            return false;
        }
        tokens.iter().any(|t| {
            matches!(
                t.rsplit('/').next(),
                Some("outreach-ledger-writer" | "outreach-coordinator")
            )
        }) || tokens.windows(2).any(|t| {
            t[0].rsplit('/').next() == Some("outreach")
                && ["writer", "coordinator", "tick"].contains(&t[1])
        }) || tokens.windows(3).any(|t| {
            t[0].rsplit('/').next() == Some("outreach")
                && t[1] == "control"
                && ["writer", "tick", "save", "restore"].contains(&t[2])
        }) || (tokens.windows(2).any(|t| t == ["cargo", "run"])
            && tokens.contains(&"outreach-ledger"))
    })
}
pub fn validate(documents: &BTreeMap<String, Yaml>) -> Result<usize> {
    let mut count = 0;
    for (file, document) in documents {
        let jobs = document["jobs"]
            .as_hash()
            .ok_or_else(|| format!("{file}: missing jobs"))?;
        for (name, job) in jobs {
            let writer = marked(&job["env"]["OUTREACH_RUST_WRITER"])
                || job["steps"].as_vec().into_iter().flatten().any(|step| {
                    marked(&step["env"]["OUTREACH_RUST_WRITER"])
                        || step["run"].as_str().is_some_and(runs_writer)
                });
            if writer {
                let lock = &job["concurrency"];
                if lock["group"].as_str() != Some(WRITER)
                    || lock["cancel-in-progress"].as_bool() != Some(false)
                {
                    return Err(format!(
                        "{file}/{}: Rust writer requires job concurrency group {WRITER} with cancel-in-progress false",
                        name.as_str().unwrap_or("?")
                    ));
                }
                count += 1;
            }
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse;
    fn check(source: &str) -> Result<usize> {
        validate(&BTreeMap::from([(
            "synthetic.yml".into(),
            parse(source).unwrap(),
        )]))
    }
    #[test]
    fn each_native_entry_point_requires_a_job_fence() {
        for command in [
            "rust/target/release/outreach-ledger-writer --run synthetic",
            "./outreach-coordinator tick",
            "cargo run --locked -p outreach-cli --bin outreach-coordinator -- tick",
            "cargo run -p outreach-ledger --example writer",
            "./outreach control tick",
            "outreach writer",
        ] {
            let job = format!("jobs:\n  writer:\n    steps:\n      - run: {command}\n");
            assert!(check(&job).is_err(), "{command}");
            let job = job.replace("    steps:", "    concurrency: {group: outreach-control-single-writer, cancel-in-progress: false}\n    steps:");
            assert_eq!(check(&job).unwrap(), 1, "{command}");
        }
    }
    #[test]
    fn wrong_cancelled_missing_and_workflow_only_fences_are_rejected() {
        for lock in [
            "{}",
            "{group: other, cancel-in-progress: false}",
            "{group: outreach-control-single-writer}",
            "{group: outreach-control-single-writer, cancel-in-progress: true}",
            "{group: outreach-control-single-writer, cancel-in-progress: 'false'}",
        ] {
            assert!(check(&format!("concurrency: {{group: outreach-control-single-writer, cancel-in-progress: false}}\njobs:\n  writer:\n    concurrency: {lock}\n    steps: [{{run: outreach-coordinator}}]\n")).is_err());
        }
    }
    #[test]
    fn a_sibling_lock_does_not_cover_an_unfenced_writer() {
        assert!(check("jobs:\n  other:\n    concurrency: {group: outreach-control-single-writer, cancel-in-progress: false}\n    steps: []\n  writer:\n    steps: [{run: outreach-ledger-writer}]\n").is_err());
    }
    #[test]
    fn indirect_entry_points_declare_writer_authority_in_env() {
        for env in [
            "    env: {OUTREACH_RUST_WRITER: 'true'}\n    steps: [{run: ./script}]",
            "    steps: [{uses: ./action, env: {OUTREACH_RUST_WRITER: true}}]",
        ] {
            assert!(check(&format!("jobs:\n  writer:\n{env}\n")).is_err());
        }
    }
    #[test]
    fn builds_tests_and_read_only_commands_do_not_claim_write_authority() {
        assert_eq!(check("jobs:\n  check:\n    steps:\n      - run: cargo test --workspace\n      - run: cargo build --bin outreach-coordinator\n      - run: outreach control status --compact\n").unwrap(), 0);
    }
}
