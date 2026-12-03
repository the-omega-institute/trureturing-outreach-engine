# One automated note chain

Design, 2026-12-03. One exact final-note PASS starts Mathesis delivery and conditional first contact. Both branches progress independently; follow-up notes retain their separate line. All new orchestration, validation and recovery belong in Rust (`AGENTS.md:3`).

**Current flow and latency.** The note uses the pinned template (`managed/research/workflow.json:26`). Draft→uplift, bounded value uplift, review-bounce and guard continuations currently create further tasks (`managed/automation.py:468`, `managed/automation.py:509`, `managed/automation.py:541`). Only a completed, eligible final PASS reaches downstream derivation (`managed/pipeline.py:357`).

The owner-supplied requirement gives a seven-day Mathesis baseline of approximately 10 hours total; these are not measurements after #75. Other figures are planning estimates. One scheduled tick is 15 minutes; budget exhaustion, unavailable capacity and external holds can extend waits indefinitely (`managed/OPERATIONS.md:35`).

| Hop after final note PASS | Task, Agent, review or queue | Latency |
|---|---|---|
| Derivation | Pipeline reconciliation creates scenario 4 Mathesis and scenario 2 grouped firstcontact rows, binding the note hash; shared creation budget (`managed/pipeline.py:269`, `managed/pipeline.py:375`). | Mathesis: measured 2.4 h; firstcontact: estimated 0–15 min when contacts exist. |
| Contact registration | Reviewed author proposals need registration before mail admission; optional hosted registration follows review, then another pipeline pass (`managed/author_contacts.py:249`, `managed/control.py:3885`). | Estimated another 0–30 min; otherwise operator-dependent. |
| Admission | Each child waits for capacity, credit, owners, lane share and workflow checks (`managed/control.py:3130`). #75 puts downstream children ahead of new notes within chain positions; followup positions stay fixed (`managed/control.py:2519`). | Mathesis: measured 6 h baseline; firstcontact: estimated 0–15 min with capacity, unbounded otherwise. |
| Mathesis preparation | Separate Codex packaging Agent, artifact preservation, awaiting-review, independent Claude review, approved→handoff-ready (`managed/control.py:3554`, `managed/automation.py:196`). | Measured Agent 0.7 h, review 0.7 h. |
| Mathesis delivery | Publication prefers live Mathesis descendants over source notes; registers/stages/enqueues Zenodo, selects signed collection envelope; Mathesis passes bracket publication (`managed/publication.py:530`, `managed/publication.py:643`, `managed/control.py:3907`). POST, receipt, public-byte readback and reading-link queue follow (`managed/pre_reviewed.py:314`). | Measured 0.2 h; Zenodo worker runs in the following job (`.github/workflows/outreach-control.yml:96`). |
| Firstcontact preparation | Fresh coordinator mailbox snapshot, separate Codex research/drafting Agent, artifact collection, independent Claude queue (`managed/control.py:3199`, `managed/firstcontact/workflow.json:108`, `managed/independent_review.py:255`). | Estimated snapshot 1–60 s; Agent 20–60 min; collection 20–200 s (`managed/control.py:2951`); review queue 0–15 min plus 15–45 min review. |
| Mail dispatch | PASS→approved routing→awaiting-mailbox; fresh preflight, delivery queue, durable attempt, send, actual Sent readback (`managed/control.py:3306`, `managed/delivery.py:1080`, `managed/queue.py:393`). | Estimated 0–30 min routing/phase wait plus 1–120 s I/O; uncertain effects take later ticks. |

Every bounce repeats preparation and exact review as a new continuation. Hosted review has bounded concurrency; local review availability is external (`managed/independent_review.py:235`, `managed/firstcontact/review.md:87`).

**Target sequence and ownership.** Add a Rust `note_chain` reducer and native CLI entry, reusing existing core gates and typed ports. Persist a chain keyed by note task/result/workflow hashes, with independently resumable Mathesis and mail phases. The live Python coordinator already calls native recovery; the delivery job checks native outcomes (`.github/workflows/outreach-control.yml:77`, `.github/workflows/outreach-control.yml:131`).

1. The final note Agent completes template, PDF, source ZIP, ten-field metadata, closure and evidence. Independent Claude PASS binds those exact artifacts. Rust validates the signed binding and current source, then claims this version once.
2. Rust applies common gates, reconciles reviewed author proposals, freezes the Mathesis intent and screens possible recipients. Python mechanically executes Release/table/mailbox I/O. Missing contact evidence waits visibly; it never becomes permission.
3. Rust starts direct Mathesis delivery immediately and admits option B's firstcontact continuation at the next compatible slot, before new notes. Completed review ingestion also drains eligible continuations within the current tick budget; it does not wait for ordinary source reconciliation. Preserve reply priorities, capacity gates and the separate followup lane (`rust/crates/outreach-core/src/admission.rs:55`).
4. The firstcontact Agent refreshes author-follow-up, literature, recipient/title/activity and value evidence **before composing**. Rust consumes its structured evidence/recommendation and decides `draft`, `no-contact`, `existing-thread` or `hold`; mathematical judgments remain evidence-based Agent judgments checked by independent review. Already-known results require a non-direct addition; elementary literal answers require value on the intended question (`managed/firstcontact/workflow.json:108`).
5. On `draft`, that admitted Agent continues without another admission. Its immutable outgoing version receives its own independent Claude review, including the warrant evidence. Rust then rechecks current policy and mailbox evidence and authorizes automatic send only for the reviewed automatic route. Owner routes remain drafts; existing relationships use the reply workflow with complete conversation context (`managed/firstcontact/workflow.json:62`, `managed/firstcontact/workflow.json:109`).
6. Rust owns retries, original handles and completion. Mail and Mathesis failures do not block each other. Target: Mathesis within 1–3 healthy ticks; mail removes queue delay but retains research/review time.

**Drafting choice.** Both options require fresh checks and an independently reviewed mail version; the note PASS never approves a letter.

| Dimension | A: same note Agent/Workspace | B: immediate separate firstcontact task |
|---|---|---|
| Correctness/pins | Reuses context; must introduce a separate mail binding and fresh private inputs without mutating note authority. | Existing firstcontact binding, recipient verification and mailbox staging fit directly. |
| CMA cost | Saves one Agent admission and restaging; retains a slot/context throughout note review. | One extra Agent/context load; reuse durable note/evidence references and pooled Workspace capacity. |
| Recovery | Needs context lease, cleanup suppression, phase-specific handles and fallback when Agent disappears. | Independent durable child, existing admission/review recovery and immutable parent hash. |
| Complexity | Changes Agent lifetime and cross-workflow reuse. | Adds chain priority and an assessment phase to established task boundaries. |

Recommend **B**. Current cleanup can retire the writer while it awaits review (`managed/control.py:3560`, `managed/control.py:3570`); A therefore requires substantial lifecycle changes. B must retain chain priority through repins, bounces and retries.

**Direct Mathesis delivery.** Replace the packaging Agent/task and second review with deterministic Rust selection attached to the shortnote row. Existing selectors accept only `mathesis` rows (`managed/mathesis_delivery.py:29`, `rust/crates/outreach-core/src/envelopes.rs:331`); extend collection ingest, gates and ready-state handling to exact eligible shortnotes. Remove chain-owned versions from legacy child derivation/descendant preference and extend publication's selection branch (`rust/crates/outreach-core/src/publication.rs:952`). Preserve the note's reviewed workflow pin through later policy edits (`managed/mathesis_delivery.py:185`).

Download reviewed artifacts by immutable descriptor; verify size and lowercase SHA-256. Project only the ten scientific metadata fields (`rust/crates/outreach-core/src/shortnote_package.rs:6`), then construct the existing collection envelope with CC-BY-4.0, authentic signed PASS, result/workflow hashes, authorization and pinned Lean reference (`managed/pre_reviewed.py:188`). Missing ZIP or privacy failure holds; never regenerate PASSed bytes.

Retain operator/producer/work identity and POST multipart PDF/ZIP to `/api/v1/pre-reviewed-deliveries` (`rust/crates/outreach-live/src/mathesis.rs:171`). Reserve producer/work/version plus immutable request digest before POST; replay identical requests, reject conflicts, persist receipts and verify downloaded public bytes (`rust/crates/outreach-core/src/mathesis_delivery.rs:711`). Revisions use the actual collected predecessor; pending versions finish first (`managed/pre_reviewed.py:380`). Zenodo proceeds independently; later DOI enrichment uses the existing interface.

At cutover, atomically assign one executor per version: supersede only provably unstarted legacy packaging rows; active or uncertain rows retain their original handles and finish. Existing selections/receipts take precedence over direct claims. Never redeliver historical works.

The direct-collection bridge plans once per tick in Rust and sends each continuation only its dependency rows, coverage records, reservation and policy projection. Before metadata is known, it retains possible predecessor handles and sent revisions conservatively. A restored process obtains its own forced-save acknowledgement before replaying the frozen POST, and every attempt rechecks sent-revision gates. Receipt and public-byte readback precede the existing immutable Mathesis reading-link queue operation. Completed rows and versions owned by a legacy executor do not produce repeated connector errors. Changed claim hashes release the current version to normal derivation while retaining the original intent and one durable explanation.

Each projection records the family identifiers it covers. After reading the reviewed metadata, Rust requires coverage of the note ID and every problem ID, using the same row identities as the publication HOLD and joint-work gates. Missing identities trigger a fresh Rust projection from the full ledger before any claim or POST; an unsuccessful rescope authorizes neither. This also covers newly PASSed notes whose coverage record will only be reconciled later in the tick. Failure to start the native planning helper records a connector error and emits one public `note-chain-unavailable` line for that tick.

Public paper metadata uses the same scientific projection as legacy packaging. The legacy collection contract also includes the complete signed PASS, including its reason; the direct path preserves that authenticated record identically. Scenario counts distinguish declared contract comparisons with independently rebuilt legacy-Python envelopes from complete stage parity and from stateful recovery sequences.

**Part 2: refusal caching and shadow.** The Rust reducer persists a blocked-input
digest outside tasks, under `note-chain-blocked:<task-id>`. Its dependency
projection binds exact result/review/workflow inputs, engine source revision, gate configuration,
deciding tables, related rows, coverage and reservations. It retains metadata
identities to reconstruct that scope without another download or rescope.
Unchanged refusals return no edits, effects or fresh errors; changed inputs
re-evaluate against the current snapshot, including earlier progress in the same
tick. Shadow successes use the same digest cache. Cache writes wait for the normal
end-of-tick save; forced saves remain delivery gates. Stable per-reason counts
remain visible in status after transient connector diagnostics clear. Transport
and public-byte observations remain retryable. The chain has a separate 10-second
cooperative allowance; reconciliation starts its own dedicated slice afterwards.
The adapter and Rust helper share the allowance in the core policy resource;
the policy call consumes that slice too. Exhausting this optional slice preserves
the shared tick's exhaustion and resume flags, so later stages retain starvation
rotation.

`note_chain.mathesis` accepts booleans and `"shadow"`, validated on load in both
languages. Shadow evaluates the same candidate and builds the same envelope,
then returns it before ownership, reservations or effects. It never changes task
rows, supersedes legacy children, posts or queues a reading link. The legacy path
continues. Public output contains aggregate counts only: would-deliver, claimed,
deferred, completed and refusals by reason class. Candidate IDs, work IDs, versions,
predecessors and full envelopes without file bytes use the private run artifact,
capped at 2 MiB of valid JSON with an omitted-candidate count and retained for the
last three workflow runs. IDs outside the summary's ASCII rule use stable SHA-256
tokens, including failure summaries and deferred candidates. Claimed/in-flight
rows remain `claimed` after true to shadow, with no observation or delivery
effects. Delivered rows whose reading link is queued contribute only to the
aggregate `completed` count; they produce no candidate or envelope per tick.
Refusals may persist their digest and fixed reason without claiming tasks. Switching to true
re-evaluates and acquires ownership normally.

**Gates retained.** Rust enforces these at claim and again before effects:

- Scientific-family review HOLD blocks both branches unless explicitly SUPERSEDED; joint-work/table holds remain (`managed/publication.py:285`). Mail-only eligibility holds stop mail only.
- Archive-only/trivial and incomplete closure stop downstream work; existing bounded uplift remains (`managed/automation.py:468`).
- Prior-work evidence must support first-known/prior-exists; unclear/missing holds new chains. Current delivery permits `not-run` (`managed/pre_reviewed.py:92`, `rust/crates/outreach-core/src/builders.rs:446`): this is an explicit correction required by owner direction.
- Standing publication decision, authorship/consent, deliver mode and owner-controlled lines remain (`managed/publication.py:141`, `managed/automation.py:285`). Refusals block mail, not independently authorized scientific collection (`managed/tests/test_pipeline.py:355`).
- Every To/Cc/alias passes registration/refusal/history checks; incomplete mailbox evidence holds (`managed/firstcontact_history.py:55`). Exact outgoing-version/workflow review, automatic-mail activation, fresh preflight's 60-second validity, duplicate guard and actual Sent verification remain (`managed/delivery.py:1021`, `managed/delivery.py:1123`, `managed/mailbox.py:895`).

**Mergeable migration.** Every step keeps proposed `note_chain.enabled=false`; independent `mathesis` and `firstcontact` effect switches also default off.

1. Port current derivation/continuation decisions into core; add synthetic parity cases for scenarios 2/3/4/5, registration, source changes and #75/followup ordering. Shadow only: pipeline and automation are currently uncovered (`rust/crates/outreach-cli/src/tick/mod.rs:753`, `rust/README.md:1527`).
2. Add native bridge and durable chain claims. Python invokes bounded JSON stdin/stdout like `scripts/short_notes/service.py:375`; it atomically applies Rust-returned edits conditional on snapshot generation/task revisions, executes requested I/O and returns observations. Rust owns every next-step decision; no Python policy fallback. Add Rust/adapter parity scenarios for stale revisions, replay, malformed responses and crashes around forced saves. Verify saved snapshot acknowledgement before effects; preserve sealed `Persisted` guarantees (`rust/crates/outreach-core/src/persistence.rs:47`).
3. Enable direct collection for a selected canary cohort. Test exact bytes, gates, predecessor conflicts, lost POST/receipt, legacy ownership and DOI independence; compare Rust scenarios against legacy behavior plus explicit target differences.
4. Enable B assessment/draft/review/send continuation. Test changed follow-up evidence, aliases/refusals, owner drafts, policy repins, review changes, uncertain sends and continuation precedence in shadow/integration scenarios. Disabling stops new claims; existing intents reconcile without recreating legacy children.

Each implementation PR runs managed unittests and short-note delivery tests (`AGENTS.md:6`), Rust fmt/clippy/workspace tests, parity/scenario runners and shadow tests (`rust/README.md:36`, `rust/scenarios.py:1`). The existing shadow command is read-only and incomplete, not a production cutover (`rust/crates/outreach-cli/src/tick_command.rs:86`).

**Owner decisions.** Endorse B or fund A's retained-context lifecycle. Set the maximum age of author-follow-up research after prolonged review/recovery; mailbox freshness remains independently mandatory.

**Owner decision (2026-12-03).** Hybrid of A and B: the note Agent records, as a required part of its template output, a structured first-contact assessment (warranted or not, candidate recipients with evidence, the value to them, known prior contact or follow-up). At the exact note PASS, Rust decides from that reviewed assessment; when warranted it admits the separate firstcontact continuation immediately (B), whose Agent refreshes author follow-up, recipient and mailbox evidence and drafts; the drafted version gets its own independent review and is sent automatically on the automatic route. Because the drafting Agent always refreshes follow-up evidence, no separate maximum research age is needed.
