use outreach_canon::{CanonValue, SerializeOptions, Value, dumps};
use outreach_core::object;
use std::io::Read;
mod submission_sync;

// The command host supplies OS time to adapters; reducers receive explicit time.
#[allow(clippy::disallowed_methods)]
fn monotonic() -> std::time::Instant {
    std::time::Instant::now()
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut raw = String::new();
    std::io::stdin()
        .take(224 * 1024 * 1024 + 1)
        .read_to_string(&mut raw)?;
    if raw.len() > 224 * 1024 * 1024 {
        return Err("recovery input exceeds bound".into());
    }
    let request = CanonValue::parse(&raw)?.into_value();
    if request["schema"] == "outreach.send-journal-io.v1" {
        let mut store = outreach_live::github::Gh {
            repository: request["repository"]
                .as_str()
                .ok_or("Missing repository")?
                .into(),
            credentials: outreach_live::credentials::Environment,
            temporary_root: std::env::temp_dir(),
            monotonic,
        };
        let response = if request["operation"] == "inventory" {
            store.send_journal_assets(&request["release_id"])
        } else {
            store.send_checkpoint(&request["release_id"], &request["receipt"])
        }
        .map_err(|e| format!("send journal checkpoint failed: {:?}", e.summary))?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.send-journal.v1" {
        let response = outreach_core::send_journal::reduce(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if raw.len() > 32 * 1024 * 1024 {
        return Err("recovery input exceeds bound".into());
    }
    if request["schema"] == "outreach.submission-sync.v1" {
        let response = submission_sync::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.note-chain-status.v1" {
        let response = outreach_core::note_chain::refusal_counts(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.sandbox-memory.v1" {
        let response = outreach_core::sandbox_memory::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.sandbox-lifecycle.v1" {
        let response = outreach_core::sandbox_lifecycle::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.deposition-page.v1" {
        let response = outreach_core::deposition_inventory::page(
            &request["rows"],
            &request["seen"],
            &request["identity_matches"],
        )?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if raw.len() > 128 * 1024 {
        return Err("recovery input exceeds bound".into());
    }
    if request["schema"] != "outreach.creation-recovery.v1" {
        return Err("invalid schema".into());
    }
    let eligible = outreach_core::creation_recovery::due(
        &request["entry"],
        request["recovery_seconds"].as_u64(),
        &request["observed_at"],
    );
    println!(
        "{}",
        dumps(
            &object([
                ("schema", Value::from("outreach.creation-recovery.v1")),
                ("eligible", Value::Bool(eligible))
            ]),
            SerializeOptions::default()
        )?
    );
    Ok(())
}
fn main() {
    if run().is_err() {
        eprintln!("Creation-recovery scheduling input invalid; no admission established");
        std::process::exit(1);
    }
}
