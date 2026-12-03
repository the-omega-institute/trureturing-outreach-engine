//! Bounded stdin bridge. No credentials or private inputs are logged on failure.
use base64::{Engine, engine::general_purpose::STANDARD};
use outreach_canon::{CanonValue, SerializeOptions, Value, digest, dumps};
use std::{collections::BTreeMap, io::Read};
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut raw = String::new();
    const MAX: u64 = 224 * 1024 * 1024;
    std::io::stdin().take(MAX + 1).read_to_string(&mut raw)?;
    if raw.len() as u64 > MAX {
        return Err("note-chain input exceeds bound".into());
    }
    let mut input = CanonValue::parse(&raw)?.into_value();
    let option = std::env::args().nth(1);
    if matches!(
        option.as_deref(),
        Some("--policy" | "--report" | "--status")
    ) {
        let value = match option.as_deref() {
            Some("--policy") => outreach_core::note_chain::policy(),
            Some("--status") => outreach_core::note_chain::refusal_counts(&input)?,
            _ => outreach_core::note_chain::report(&input)?,
        };
        println!("{}", dumps(&value, SerializeOptions::default())?);
        return Ok(());
    }
    if matches!(option.as_deref(), Some("--plan" | "--rescope")) {
        let secret = input["secret"].as_str().ok_or("Missing key")?.as_bytes();
        let response = if option.as_deref() == Some("--rescope") {
            outreach_core::note_chain::rescope(&input["snapshot"], secret, &input["scope"])?
        } else {
            outreach_core::note_chain::plan(&input["snapshot"], secret)?
        };
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    let mut resources = BTreeMap::new();
    if let Some(values) = input["resources"].as_object() {
        for (key, value) in values {
            let bytes = STANDARD.decode(value.as_str().ok_or("Invalid resource")?)?;
            if bytes.len() > 30 * 1024 * 1024 {
                return Err("Resource exceeds bound".into());
            }
            resources.insert(key.clone(), bytes);
        }
    }
    if let Some(map) = input.as_object_mut() {
        map.shift_remove("resources");
    }
    let secret = input["secret"].as_str().ok_or("Missing key")?.as_bytes();
    let resource = |descriptor: &Value| {
        let key = descriptor["observation"]
            .as_str()
            .map(str::to_owned)
            .map_or_else(|| digest(descriptor), Ok)?;
        resources
            .get(&key)
            .cloned()
            .ok_or_else(|| outreach_canon::Error::new("Missing observed bytes"))
    };
    let response = outreach_core::note_chain::reduce(&input, &resource, secret)?;
    println!("{}", dumps(&response, SerializeOptions::default())?);
    Ok(())
}
fn main() {
    if run().is_err() {
        eprintln!("Invalid note-chain input; no delivery effect authorized");
        std::process::exit(1);
    }
}
