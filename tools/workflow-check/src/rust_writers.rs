//! Pre-cutover guard for native writer jobs. Direct native writer/coordinator
//! commands are recognized below. Indirect script/action entry points must set
//! OUTREACH_RUST_WRITER: true in the job or step env when they are introduced.
use crate::{REGISTERED, Result, WRITER};
use std::collections::BTreeMap;
use yaml_rust2::Yaml;

fn marked(value: &Yaml) -> bool {
    value.as_bool() == Some(true) || value.as_str() == Some("true")
}
fn outreach_writes(arguments: &[&str]) -> bool {
    let mut arguments = arguments.iter().copied();
    let mut commands = Vec::new();
    while let Some(argument) = arguments.next() {
        match argument {
            "--" => (),
            // Values may themselves look like subcommands. Skip the value,
            // rather than accidentally granting read-only authority from it.
            "--snapshot" | "--root" | "--engine-root" | "--now" | "--work" | "--format"
            | "--output" | "--kind" | "--key-file" | "--generation" | "--passes" => {
                arguments.next();
            }
            option if option.starts_with('-') => (),
            command => commands.push(command),
        }
    }
    !matches!(
        commands.as_slice(),
        [
            "control",
            "status" | "reviews" | "review-digest" | "exceptions"
        ]
    )
}
fn runs_writer(source: &str) -> bool {
    source
        .replace("\\\n", " ")
        .split(['\n', ';', '|', '&'])
        .any(|command| {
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
            let cargo_run = tokens.windows(2).any(|t| t == ["cargo", "run"]);
            // Cargo's separator ends build options and begins binary arguments.
            let cargo_arguments = tokens
                .iter()
                .position(|t| *t == "--")
                .map_or(&[][..], |index| &tokens[index + 1..]);
            tokens.iter().enumerate().any(|(index, token)| {
                matches!(
                    token.rsplit('/').next(),
                    Some("outreach-ledger-writer" | "outreach-coordinator")
                ) || (token.rsplit('/').next() == Some("outreach")
                    && outreach_writes(if cargo_run && index > 0 && tokens[index - 1] == "--bin" {
                        cargo_arguments
                    } else {
                        &tokens[index + 1..]
                    }))
            }) || (cargo_run
                && (tokens.contains(&"outreach-ledger")
                    || (tokens.contains(&"--bin=outreach") && outreach_writes(cargo_arguments))))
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
                let name = name.as_str().ok_or("invalid job name")?;
                if !REGISTERED.contains(&(file.as_str(), name)) {
                    return Err(format!("{file}/{name}: Rust writer job is not registered"));
                }
                let lock = &job["concurrency"];
                if lock["group"].as_str() != Some(WRITER)
                    || lock["cancel-in-progress"].as_bool() != Some(false)
                {
                    return Err(format!(
                        "{file}/{name}: Rust writer requires job concurrency group {WRITER} with cancel-in-progress false"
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
        check_file("outreach-control.yml", source)
    }
    fn check_file(file: &str, source: &str) -> Result<usize> {
        validate(&BTreeMap::from([(file.into(), parse(source).unwrap())]))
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
            "cargo run --locked -p outreach-cli --bin outreach -- control tick",
            "cargo run --release --bin outreach -- tick",
            "rust/target/release/outreach --compact control tick",
            "outreach --root synthetic control --snapshot synthetic.sqlite3 tick",
            "outreach --root status control tick",
            "outreach --root=synthetic -- control save",
            "cargo run --bin=outreach -- control tick",
            "cargo run --bin outreach --release -- control tick",
            "outreach control future-write-command",
            "outreach",
        ] {
            assert!(runs_writer(command), "{command}");
            let job = format!("jobs:\n  coordinator:\n    steps:\n      - run: {command}\n");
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
            let error = check(&format!("concurrency: {{group: outreach-control-single-writer, cancel-in-progress: false}}\njobs:\n  coordinator:\n    concurrency: {lock}\n    steps: [{{run: outreach-coordinator}}]\n")).unwrap_err();
            assert!(error.contains("requires job concurrency"), "{error}");
        }
    }
    #[test]
    fn a_sibling_lock_does_not_cover_an_unfenced_writer() {
        let error = check("jobs:\n  other:\n    concurrency: {group: outreach-control-single-writer, cancel-in-progress: false}\n    steps: []\n  coordinator:\n    steps: [{run: outreach-ledger-writer}]\n").unwrap_err();
        assert!(error.contains("requires job concurrency"), "{error}");
    }
    #[test]
    fn indirect_entry_points_declare_writer_authority_in_env() {
        for env in [
            "    env: {OUTREACH_RUST_WRITER: 'true'}\n    steps: [{run: ./script}]",
            "    steps: [{uses: ./action, env: {OUTREACH_RUST_WRITER: true}}]",
        ] {
            let job = format!("jobs:\n  coordinator:\n{env}\n");
            assert!(check(&job).is_err());
            let job = job.replace("  coordinator:", "  coordinator:\n    concurrency: {group: outreach-control-single-writer, cancel-in-progress: false}");
            assert_eq!(check(&job).unwrap(), 1);
        }
    }
    #[test]
    fn builds_tests_and_read_only_commands_do_not_claim_write_authority() {
        for command in [
            "cargo test --workspace",
            "cargo build --bin outreach-coordinator",
            "cargo check --bin outreach",
            "cargo clippy --bin outreach-ledger-writer",
            "outreach control status --compact",
            "outreach --compact control status",
            "outreach control reviews",
            "outreach control review-digest --work synthetic.json",
            "outreach control exceptions --format json",
            "outreach --snapshot synthetic.sqlite3 control --work synthetic.json review-digest",
            "outreach --root tick --now 1 control --engine-root synthetic exceptions",
            "outreach --root=synthetic -- control status --compact",
            "cargo run --locked -p outreach-cli --bin outreach -- control status --compact",
            "cargo run --release --bin outreach -- control reviews",
            "cargo run --bin outreach --release -- control review-digest --work synthetic.json",
            "cargo run --bin=outreach -- control exceptions",
        ] {
            assert!(!runs_writer(command), "{command}");
            let job = format!("jobs:\n  check:\n    steps:\n      - run: {command}\n");
            assert_eq!(check(&job).unwrap(), 0, "{command}");
        }
    }
    #[test]
    fn a_continued_command_keeps_its_options_and_subcommands() {
        assert!(runs_writer(
            "cargo run --locked \\\n            -p outreach-cli --bin outreach -- \\\n            --compact control tick"
        ));
        assert!(!runs_writer(
            "outreach --root synthetic \\\n            control reviews"
        ));
    }
    #[test]
    fn only_registered_job_entries_can_host_a_writer() {
        for (file, name) in [
            ("outreach-control.yml", "coordinator"),
            ("outreach-control.yml", "delivery"),
            ("result-coverage.yml", "coverage"),
        ] {
            let job = format!(
                "jobs:\n  {name}:\n    concurrency: {{group: outreach-control-single-writer, cancel-in-progress: false}}\n    steps: [{{run: outreach control tick}}]\n"
            );
            assert_eq!(check_file(file, &job).unwrap(), 1, "{file}/{name}");
        }
        for (file, name) in [
            ("unregistered.yml", "coordinator"),
            ("outreach-control.yml", "unregistered"),
            ("short-notes.yml", "deliver"),
            ("methodology-publish.yml", "publish"),
        ] {
            for invocation in [
                "steps: [{run: outreach control tick}]",
                "env: {OUTREACH_RUST_WRITER: true}\n    steps: [{run: ./script}]",
                "steps: [{uses: ./action, env: {OUTREACH_RUST_WRITER: true}}]",
            ] {
                let job = format!(
                    "jobs:\n  {name}:\n    concurrency: {{group: outreach-control-single-writer, cancel-in-progress: false}}\n    {invocation}\n"
                );
                let error = check_file(file, &job).unwrap_err();
                assert!(error.contains("not registered"), "{error}");
            }
        }
    }
}
