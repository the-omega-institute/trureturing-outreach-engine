use outreach_canon::{CanonValue, SerializeOptions, dumps};
fn run() -> Result<bool, Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 2 || args[0] != "--result" {
        return Err("usage: outreach-delivery-outcome --result PRIVATE_JSON".into());
    }
    if let Ok(path) = std::env::var("GITHUB_EVENT_PATH") {
        let event = CanonValue::parse(&std::fs::read_to_string(path)?)?.into_value();
        if !outreach_core::delivery_outcome::assesses_event(&event) {
            println!("read-only action: no delivery outcome asserted");
            return Ok(true);
        }
    }
    let raw = std::fs::read_to_string(&args[1])?;
    let receipt = CanonValue::parse(&raw)?.into_value();
    let result = outreach_core::delivery_outcome::assess(&receipt)?;
    println!("{}", dumps(&result, SerializeOptions::default())?);
    Ok(result["state"] == "healthy")
}
fn main() {
    match run() {
        Ok(true) => {}
        Ok(false) => {
            eprintln!(
                "::error::Delivery has unresolved business work; inspect the private receipt."
            );
            std::process::exit(1)
        }
        Err(_) => {
            eprintln!(
                "::error::Delivery receipt missing or invalid; no successful outcome established."
            );
            std::process::exit(1)
        }
    }
}
