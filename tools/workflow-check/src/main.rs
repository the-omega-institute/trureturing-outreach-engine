fn main() {
    if std::env::args().nth(1).as_deref() == Some("rust-writers") {
        let root = std::env::args()
            .nth(2)
            .unwrap_or_else(|| ".github/workflows".into());
        match outreach_workflow_check::load(std::path::Path::new(&root))
            .and_then(|docs| outreach_workflow_check::rust_writers::validate(&docs))
        {
            Ok(count) => println!("Rust writer job fences: passed ({count} jobs)"),
            Err(error) => {
                eprintln!("Rust writer job fences: {error}");
                std::process::exit(1);
            }
        }
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("coverage-source") {
        if let Err(error) = outreach_workflow_check::coverage::run() {
            eprintln!("coverage admission: {error}");
            std::process::exit(1);
        }
        return;
    }
    let root = std::env::args()
        .nth(1)
        .unwrap_or_else(|| ".github/workflows".into());
    if let Err(error) = outreach_workflow_check::load(std::path::Path::new(&root))
        .and_then(|docs| outreach_workflow_check::validate(&docs))
    {
        eprintln!("workflow writer validation: {error}");
        std::process::exit(1);
    }
    println!(
        "Native queue syntax, five registered writer locks and independent wake-up coalescing passed."
    );
}
