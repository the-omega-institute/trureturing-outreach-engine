use outreach_canon::{CanonValue, SerializeOptions, Value, dumps};
use outreach_core::object;
use std::io::Read;

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut raw = String::new();
    std::io::stdin()
        .take(128 * 1024 + 1)
        .read_to_string(&mut raw)?;
    if raw.len() > 128 * 1024 {
        return Err("recovery input exceeds bound".into());
    }
    let request = CanonValue::parse(&raw)?.into_value();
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
