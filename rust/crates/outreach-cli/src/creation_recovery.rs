use outreach_canon::{CanonValue, SerializeOptions, Value, dumps};
use outreach_core::object;
use std::io::Read;
mod inputs_bundle;
mod submission_sync;

// The command host supplies OS time to adapters; reducers receive explicit time.
#[allow(clippy::disallowed_methods)]
fn monotonic() -> std::time::Instant {
    std::time::Instant::now()
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let started = monotonic();
    let mut raw = String::new();
    std::io::stdin()
        .take(224 * 1024 * 1024 + 1)
        .read_to_string(&mut raw)?;
    if raw.len() > 224 * 1024 * 1024 {
        return Err("recovery input exceeds bound".into());
    }
    let request = CanonValue::parse(&raw)?.into_value();
    if request["schema"] == outreach_core::admission::legacy_pins::SCHEMA {
        if request["predicate_version"] != outreach_core::admission::legacy_pins::PREDICATE_VERSION
            || !request["successors"].is_object()
        {
            return Err("invalid legacy source pin predicate input".into());
        }
        let status = outreach_core::admission::legacy_pins::classify(
            &request["task"],
            request["events"].as_array().ok_or("missing events")?,
            request["delivery_evidence"]
                .as_bool()
                .ok_or("missing delivery status")?,
            &request["successors"],
        );
        println!(
            "{}",
            dumps(&outreach_core::string(status), SerializeOptions::default())?
        );
        return Ok(());
    }
    if request["schema"] == outreach_core::admission::UPLIFT_SCHEMA {
        let pin = &request["binding"];
        let binding = outreach_core::admission::Binding {
            source: pin["source_revision"]
                .as_str()
                .ok_or("missing source")?
                .into(),
            policy: pin["policy_revision"].as_str().map(str::to_owned),
            workflow: pin["workflow_hash"]
                .as_str()
                .ok_or("missing workflow")?
                .into(),
        };
        let env = outreach_core::Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| {
                Err(outreach_canon::Error::new(
                    "No workflow lookup in parent gate",
                ))
            },
        };
        let response = outreach_core::admission::uplift_recovery(
            &request["task"],
            &outreach_core::admission::UpliftLedger {
                parents: request["parents"].as_array().ok_or("missing parents")?,
                events: request["events"].as_array().ok_or("missing events")?,
                attempted: request["attempted"]
                    .as_bool()
                    .ok_or("missing attempt status")?,
            },
            &env,
            request["current"]
                .as_str()
                .ok_or("missing current workflow")?,
            request["pinned"].as_str(),
            &binding,
        );
        let response =
            response.unwrap_or_else(|reason| object([("refused", outreach_core::string(reason))]));
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::shortnote_package::presentation::SCHEMA {
        let response = outreach_core::shortnote_package::presentation::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.turn-admission.v1" {
        let response = outreach_core::turn_recovery::admission(&request, &request["recovery"]);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.turn-recovery.v1" {
        let response = outreach_core::turn_recovery::plan(
            &request["data"],
            &request["response"],
            &request["recovery"],
            request["now"]
                .as_f64()
                .ok_or("Missing turn recovery clock")?,
        )?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.inputs-bundle.v1" {
        let response = inputs_bundle::request(&request);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.owner-drafts.v1" {
        use outreach_core::delivery::owner_drafts;
        let response = if request["operation"] == "restage-counts" {
            let path = std::env::args_os()
                .nth(1)
                .ok_or("Missing ledger snapshot")?;
            let ledger = outreach_ledger::Ledger::open(std::path::Path::new(&path))?;
            owner_drafts::restage_counts(&ledger.reply_selections()?)
        } else {
            owner_drafts::request(&request)?
        };
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::cma_journal::SCHEMA {
        let response = if request["operation"] == "restore" {
            let directory = std::path::PathBuf::from(
                std::env::args_os().nth(1).ok_or("Missing restore folder")?,
            );
            outreach_ledger::cma_journal::restore(
                &directory.join("state.sqlite3"),
                &request["pointer"],
                |name| {
                    outreach_ledger::cma_journal::read_bounded(std::fs::File::open(
                        directory.join(name),
                    )?)
                },
            )?;
            Value::Bool(true)
        } else {
            outreach_core::cma_journal::request(&request)?
        };
        if matches!(
            request["operation"].as_str(),
            Some("prepare" | "prepare-generic")
        ) && response.is_object()
            && let Ok(Some(line)) = outreach_core::cma_journal::large_diagnostic(&response)
        {
            eprintln!("{line}");
        }
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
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
        let response = if request["operation"] == "cma-download" {
            let directory = std::env::args_os().nth(1).ok_or("Missing restore folder")?;
            store.download_chain(
                &request["pointer"],
                request["tag"].as_str().ok_or("Missing release tag")?,
                std::path::Path::new(&directory),
            )
        } else if request["operation"] == "inventory" {
            store.send_journal_assets(&request["release_id"])
        } else if request["operation"] == "cma-checkpoint" {
            // Leave time for the child to kill and reap gh before the
            // coordinator's outer process-group timeout.
            let deadline = if let Some(seconds) = request.get("health_seconds") {
                use std::time::Duration;
                let seconds = seconds
                    .as_f64()
                    .filter(|s| s.is_finite() && *s > 0.)
                    .ok_or("Invalid pool health allowance")?;
                let cap = outreach_core::send_journal::journal_receipt_io_seconds(
                    outreach_canon::canonical(&request["receipt"])?.len(),
                ) as f64;
                Some(
                    started
                        + Duration::from_secs_f64(seconds.min(cap))
                            .saturating_sub(Duration::from_millis(100)),
                )
            } else {
                None
            };
            store
                .cma_checkpoint_until(&request["release_id"], &request["receipt"], deadline)
                .or_else(|e| {
                    if deadline.is_some() && e.is_a("TimeoutError") {
                        Ok(object([("error", "deadline".into())]))
                    } else if e.summary["code"] == "file_count limited" {
                        Ok(object([("error", e.summary["code"].clone())]))
                    } else {
                        Err(e)
                    }
                })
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
    if request["schema"] == outreach_core::shortnote_reopen::SCHEMA {
        let response = outreach_core::shortnote_reopen::request(&request).unwrap_or_else(|e| {
            let error = e.to_string();
            object([
                (
                    "retryable",
                    outreach_core::shortnote_reopen::retryable(&error).into(),
                ),
                ("error", error.into()),
            ])
        });
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.staging-requeue.v1" {
        let response = outreach_core::ingest::staging_requeue(
            &request["row"],
            request["rows"].as_array().ok_or("Missing line inventory")?,
            &request["envelope"],
            outreach_core::s(&request["key"]).as_bytes(),
            request["seen"] == true,
            request["delivery_attempted"]
                .as_bool()
                .ok_or("Missing delivery attempt flag")?,
        )
        .unwrap_or_else(|e| object([("error", e.to_string().into())]));
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    // The ledger-only sibling projection includes previous-round source text.
    // Match the adapter's existing 224 MiB transport bound for this schema only;
    // other recovery schemas retain their smaller admission bounds.
    if request["schema"] == outreach_core::source_notes::siblings::SCHEMA {
        let response = outreach_core::source_notes::siblings::resolve(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if raw.len() > 32 * 1024 * 1024 {
        return Err("recovery input exceeds bound".into());
    }
    if request["schema"] == outreach_core::source_notes::siblings::PROMPT_SCHEMA {
        let response = outreach_core::source_notes::siblings::prompt(
            &request["inventory"],
            &request["original_scope"],
        )?;
        println!(
            "{}",
            dumps(
                &outreach_core::string(response),
                SerializeOptions::default()
            )?
        );
        return Ok(());
    }
    if request["schema"] == "outreach.firstcontact-rederive.v1" {
        let response = outreach_core::ingest::firstcontact_rederive(
            &request["row"],
            &request["envelope"],
            outreach_core::s(&request["key"]).as_bytes(),
            request["seen"] == true,
            request["delivery_attempted"]
                .as_bool()
                .ok_or("Missing delivery attempt flag")?,
        )
        .unwrap_or_else(|e| outreach_core::object([("error", e.to_string().into())]));
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.supersessions.v1" {
        let response = outreach_core::check_supersessions(&request["links"])?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::paper_held::SCHEMA {
        let response = match request["phase"].as_str() {
            Some("supersede") => outreach_core::paper_held::supersessions(&request)?,
            Some("stage") | None => outreach_core::paper_held::plan(&request)?,
            _ => outreach_core::paper_held::recipient_check(&request),
        };
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.firstcontact-alternates.v1" {
        let response = outreach_core::firstcontact_alternates(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.automation-order.v1" {
        let response = outreach_core::automation::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::engagements::SCHEMA {
        let response = outreach_core::engagements::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.operator-snapshot.v1" {
        let response = outreach_core::operator_snapshot::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.submission-sync.v1" {
        let response = submission_sync::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::source_notes::bindings::SCHEMA {
        let response = outreach_core::source_notes::bindings::resolve(&request)?;
        println!("{}", outreach_canon::canonical(&response)?);
        return Ok(());
    }
    if request["schema"] == outreach_core::source_notes::siblings::REQUEST_SCHEMA {
        let response = outreach_core::source_notes::siblings::request_notes(&request);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::source_notes::SCHEMA {
        let response = outreach_core::source_notes::plan(&request)?;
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
    if request["schema"] == "outreach.intake-order.v1" {
        use outreach_core::mailbox::ReadPriority;
        let rows = request["candidates"]
            .as_array()
            .ok_or("missing candidates")?;
        let previous = request["previous"].as_array().ok_or("missing deferrals")?;
        let candidates = rows
            .iter()
            .map(|row| {
                Ok((
                    row["key"].as_str().ok_or("missing message key")?,
                    row["registered"].as_bool().ok_or("missing registration")?,
                    row["retained"].as_bool().ok_or("missing retention")?,
                    if row["owner_recheck"] == true {
                        ReadPriority::Routine
                    } else if row["isolated"] == true {
                        ReadPriority::Isolated
                    } else if row["backoff"] == true {
                        ReadPriority::Backoff
                    } else if row["repeat_denial"] == true {
                        ReadPriority::Repeat
                    } else if row["auth_retry"] == true {
                        ReadPriority::AuthRetry
                    } else if row["auth_deferred"] == true {
                        ReadPriority::Resume
                    } else {
                        ReadPriority::Normal
                    },
                    row["last_attempt"].as_f64(),
                ))
            })
            .collect::<Result<Vec<_>, &str>>()?;
        let order =
            outreach_core::mailbox::intake_order(candidates, previous.iter().map(outreach_core::s));
        println!(
            "{}",
            dumps(&Value::from(order.to_vec()), SerializeOptions::default())?
        );
        return Ok(());
    }
    if request["schema"] == "outreach.coordinator-budget.v2" {
        let seconds = |field: &str| request[field].as_f64().ok_or("missing coordinator timing");
        let window = outreach_core::tick_budget::coordinator_window(
            seconds("budget_seconds")?,
            seconds("preparation_seconds")?,
            seconds("timeout_seconds")?,
            seconds("save_reserve_seconds")?,
            seconds("longest_snapshot_seconds")?,
        )?;
        let response = object([
            ("shared", window.shared.into()),
            ("work", window.work.into()),
            ("reserve", window.reserve.into()),
            ("remaining", window.remaining.into()),
        ]);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.coordinator-budget.v1" {
        let seconds = outreach_core::tick_budget::coordinator_seconds(
            request["budget_seconds"]
                .as_f64()
                .ok_or("missing tick budget")?,
            request["preparation_seconds"]
                .as_f64()
                .ok_or("missing preparation time")?,
        )?;
        println!("{}", dumps(&seconds.into(), SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.admission-order.v1" {
        let keys = outreach_core::array(&request["groups"]);
        let order = outreach_core::admission::group_turns(
            keys.iter()
                .map(|key| (outreach_core::s(&key[0]), key[1].as_u64())),
        );
        println!("{}", dumps(&order.into(), SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.sandbox-lifecycle.v1" {
        let response = outreach_core::sandbox_lifecycle::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.deposition-page.v1" {
        let mut response = outreach_core::deposition_inventory::page(
            &request["rows"],
            &request["seen"],
            &request["identity_matches"],
        )?;
        response["diagnostics"] = outreach_core::creation_diagnostics::merge(
            &request["diagnostics"],
            &outreach_core::creation_diagnostics::inventory(
                &request["rows"],
                &request["identity_matches"],
                request["note_id"].as_str().ok_or("Missing note identity")?,
                request["revision"].as_str().ok_or("Missing revision")?,
            ),
        );
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.creation-diagnostics.v1" {
        let mut addition = request["addition"].clone();
        if let Some(record) = request.get("response") {
            addition = outreach_core::object([(
                "responses",
                Value::Array(vec![outreach_core::creation_diagnostics::response(
                    request["source"]
                        .as_str()
                        .ok_or("Missing response source")?,
                    record,
                )]),
            )]);
        }
        let response = outreach_core::creation_diagnostics::merge(&request["discovery"], &addition);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.receipt-state.v1" {
        // A versioned envelope lets adapters reject stale scheduling-only
        // binaries before writing their output as a durable receipt.
        let body = String::from_utf8(outreach_core::creation_diagnostics::receipt_bytes(
            &request["state"],
        )?)?;
        println!(
            "{}",
            dumps(
                &object([
                    ("schema", "outreach.receipt-state.v1".into()),
                    ("body", body.into()),
                ]),
                SerializeOptions::default()
            )?
        );
        return Ok(());
    }
    if request["schema"] == "outreach.newversion-inventory.v1" {
        let ids = outreach_core::creation_recovery::inventory_drafts(
            &request["parent"],
            &request["rows"],
            &request["original_record_id"],
            &request["versions"],
            request["revision"].as_str().ok_or("Missing revision")?,
            request["note_id"].as_str().ok_or("Missing note identity")?,
        );
        println!(
            "{}",
            dumps(
                &Value::Array(ids.into_iter().map(Value::from).collect()),
                SerializeOptions::default()
            )?
        );
        return Ok(());
    }
    if raw.len() > 128 * 1024 {
        return Err("recovery input exceeds bound".into());
    }
    if request["schema"] == outreach_core::zenodo::rate::SCHEMA {
        let response = outreach_core::zenodo::rate::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::zenodo::WINDOWS_SCHEMA {
        let response = outreach_core::zenodo::windows();
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::zenodo::REQUEST_SCHEMA {
        let response = outreach_core::zenodo::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::creation_recovery::discovery::SCHEMA {
        let response = outreach_core::creation_recovery::discovery::request(&request)?;
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == outreach_core::creation_recovery::discovery::CANDIDATE_SCHEMA {
        let status = outreach_core::creation_recovery::discovery::candidate(&request);
        let response = object([
            ("schema", request["schema"].clone()),
            ("status", status.into()),
        ]);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.zenodo-readback.v1" {
        let action = outreach_core::creation_recovery::readback(&request);
        let response = object([
            ("schema", request["schema"].clone()),
            ("action", action.into()),
        ]);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.newversion-draft.v1" {
        use outreach_core::creation_recovery::{
            NewversionDraft, newversion_candidate, newversion_draft, newversion_response,
        };
        let revision = request["revision"].as_str().ok_or("Missing revision")?;
        let note_id = request["note_id"].as_str().ok_or("Missing note identity")?;
        let decision = if let Some(candidate) = request.get("candidate") {
            newversion_candidate(
                &request["prior"],
                candidate,
                &request["original_record_id"],
                &request["versions"],
                revision,
                note_id,
            )
        } else if let Some(original_id) = request.get("original_record_id") {
            newversion_response(
                &request["prior"],
                request.get("parent"),
                original_id,
                &request["versions"],
                revision,
                note_id,
            )
        } else {
            newversion_draft(
                &request["prior"],
                request.get("draft"),
                &request["versions"],
                revision,
                note_id,
            )
        };
        let (action, path, record_id) = match decision {
            NewversionDraft::Read { path, record_id } => {
                ("read", Value::from(path), Value::from(record_id))
            }
            NewversionDraft::ReadParent { path, record_id } => {
                ("read_parent", Value::from(path), Value::from(record_id))
            }
            NewversionDraft::Adopt => ("adopt", Value::Null, Value::Null),
            NewversionDraft::NoDraft => ("newversion_no_draft", Value::Null, Value::Null),
            NewversionDraft::Rejected => ("newversion_draft_rejected", Value::Null, Value::Null),
            NewversionDraft::Malformed => ("malformed", Value::Null, Value::Null),
        };
        let response = object([
            ("schema", Value::from("outreach.newversion-draft.v1")),
            ("action", Value::from(action)),
            ("path", path),
            ("record_id", record_id),
        ]);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] == "outreach.empty-creation.v1" {
        use outreach_core::creation_recovery::{CreationInventory, EmptyCreation, empty_creation};
        let inventory = &request["inventory"];
        let decision = empty_creation(
            &request["entry"],
            request.get("prior"),
            &CreationInventory {
                complete: inventory["complete"]
                    .as_bool()
                    .ok_or("Missing completeness")?,
                full: inventory["full"].as_bool().ok_or("Missing full coverage")?,
                draft_candidates: inventory["draft_candidates"]
                    .as_u64()
                    .ok_or("Missing draft count")?,
                published_candidates: inventory["published_candidates"]
                    .as_u64()
                    .ok_or("Missing publication count")?,
                note_id: request["note_id"]
                    .as_str()
                    .ok_or("Missing note identity")?
                    .into(),
                unsubmitted_keywords: inventory["unsubmitted_keywords"]
                    .as_array()
                    .ok_or("Missing unsubmitted inventory evidence")?
                    .iter()
                    .map(|keyword| {
                        keyword
                            .as_str()
                            .map(str::to_owned)
                            .ok_or("Invalid unsubmitted keyword")
                    })
                    .collect::<Result<_, _>>()?,
            },
            request["recovery_seconds"].as_u64(),
            &request["observed_at"],
        );
        let action = match decision {
            EmptyCreation::ObserveEmpty => "empty",
            EmptyCreation::TooYoung => "too_young",
            EmptyCreation::NeedFullInventory => "full_inventory",
            EmptyCreation::Retry => "retry",
            EmptyCreation::RetryConsumed => "retry_consumed",
            EmptyCreation::Fenced => "incomplete",
            EmptyCreation::NewversionDraftRejected => "newversion_draft_rejected",
            EmptyCreation::Malformed => "malformed",
        };
        let response = object([
            ("schema", Value::from("outreach.empty-creation.v1")),
            ("action", Value::from(action)),
        ]);
        println!("{}", dumps(&response, SerializeOptions::default())?);
        return Ok(());
    }
    if request["schema"] != "outreach.creation-recovery.v1" {
        return Err("invalid schema".into());
    }
    let admission = outreach_core::creation_recovery::admission(&request);
    let fields = outreach_core::creation_recovery::delivery_failure(
        &request["entry"],
        &request["delivery"],
        &request["failure"],
        &request["zenodo_request"],
    );
    println!(
        "{}",
        dumps(
            &object([
                ("schema", Value::from("outreach.creation-recovery.v1")),
                ("eligible", Value::Bool(admission.unwrap_or(false))),
                ("admission", admission.into()),
                ("failure_fields", fields),
                (
                    "pending",
                    Value::Bool(outreach_core::creation_recovery::pending(&request["entry"]))
                )
            ]),
            SerializeOptions::default()
        )?
    );
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        // Only this fixed, content-free error is safe to surface from private
        // receipt input. Keep other parse/policy failures generic.
        let oversized = outreach_core::creation_diagnostics::RECEIPT_REQUIRED_FIELDS_TOO_LARGE;
        if error.to_string() == oversized {
            eprintln!("{oversized}");
        } else {
            eprintln!("Creation-recovery scheduling input invalid; no admission established");
        }
        std::process::exit(1);
    }
}
