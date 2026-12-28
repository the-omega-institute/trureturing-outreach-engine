# Offline stage scenarios

Delivery throughput scenarios cover all seven deterministic blockers in both
delivery states, six-hour rechecks, workflow and mailbox changes, owner holds
lifted through decisions or contact flags, and deferred owner-draft priority.
Timing cases record queue clocks and verify clean aborts after draft creation.
A second send near the end of a shared observation window refreshes its own
preflight and sends in the same tick. A slow deterministically blocked row is
excluded from preflight, allowing a cheap reviewed row to send. Its original
attempt can still gain verified evidence from the final read-only Sent scan.
Saved owner drafts likewise retain owner-sent observations while their workflow
is blocked. Table-3 refusal holds remain terminal even after the refusal clears.
Nine submission-budget cases cover recovery from three historical clean aborts,
a fourth send and its later verification, counted drafts after cleanup, permanent
send-call barriers, rolling clean-abort backoff, positive Sent evidence while
backed off, and completing pending cleanup before budget refusal. Refresh only
these with `python3.12 scenarios/extract_pool_delivery.py --test submission_budget`.
An expired
preflight gets at most one refresh within the remaining tick budget; an exhausted
tick or still-expired refresh creates no attempt. A newly saved owner draft vetoes automatic
first contact even after a shared snapshot. Native mailbox tests check the
immediate, uncached full Drafts read again at creation. Shared Inbox/Sent reads
retain their own observation times; Drafts does not age an unrelated preflight.
The Rust core replays the ordered calls and complete ledgers. Nine direct
backlog scenarios check that stuck or disabled rows release the optional reserve,
and the Rust tick budget is compared with Python across reserve values.

Refresh these cases with `python3.12 scenarios/extract_pool_delivery.py --test
deterministic_delivery_backoff --test backed_off_owner --test due_blocked_owner
--test two_sends_share --test workflow_change_bypasses --test lifting_decisions
--test expiry_after_draft --test second_send_near --test new_owner_draft_after
--test stuck_rows --test slow_blocked_row --test expired_mid_tick
--test preflight_refresh_is_bounded`, followed by
`python3.12 scenarios/test_delivery_throughput.py --extract`.

Read-only recovery and permanent refusal fixtures can be refreshed with
`python3.12 scenarios/extract_pool_delivery.py --test blocked_original_send
--test blocked_saved_owner --test cleared_refusal --test saved_owner_inventory_rebind
--test terminal_delivery_blockers`.

Owner-draft cross-conversation cases cover unsaved/old/mismatched drafts,
later saved Drafts metadata and ledger receipts, automatic-send exclusion,
unchanged holds on unavailable evidence, exact-PASS recovery, and unchanged
same-thread/refusal/reply-all gates. Refresh this family with
`python3.12 scenarios/extract_pool_delivery.py --test owner_cross_conversation
--test terminal_delivery_blockers --test test_owner_draft_round2`. Recovery runs
after ordinary delivery and blocked observations, inspects at most four due
held rows and backs off unchanged holds from 30 minutes, doubling up to 24 hours.
Schedules are removed after a row leaves held. It reads preflight
before releasing the durable hold; a later ordinary pass checks preflight again
before saving. Round-two cases cover no reads before due (including ledger
restore), the row cap and isolated read faults, continuation conflicts, manual
draft exclusion, deleted receipt drafts and receipt-backed Mathesis checks.
Native-only tests retain local subprocess/writer injection and the synthetic
10,000-row serialization bound. Graph parity tests check the message-id readback,
creation times and eight-receipt read limit in both adapters. The extractor
preserves fixtures for other phases that share a source test.

Automatic reply cases exercise the native `handled-inbound-batch` operation in
Python replay and compare preflight requests, effects and ledger changes with
the full Rust walk. They cover recovery after a reviewed `no-reply`, queued,
held and failed `stage-inbound` selections, historical selections with stale
IDs or only a ROWID, replacement of a failed selection by owner and registry
thread, and task IDs in new and rechecked holds. A two-message case follows
the earlier automatic reply through its same-conversation hold and the other
letter through recovery and submission after a newer review. Another case
routes the newer review first, then opens an owner question on the earlier
message. Both adapters keep the automatic letter held and name that claimant.
Tied receipts still block snapshot coverage, and owner-draft coverage stays unchanged.
Refresh these cases with

```sh
python3.12 scenarios/extract_pool_delivery.py \
  --test stage_inbound_restage_blocks --test test_stage_thread_stale_selection \
  --test test_stage_thread_rowid_only --test test_older_open_reply_blocks \
  --test test_failed_stage_thread_blocks_until_same_owner_and_record_are_replaced \
  --test test_auto_reply_recovers_after_newer_no_reply_covers_held_inbound \
  --test test_late_owner_question_blocks_newer_no_reply_snapshot \
  --test test_auto_replies_recover_in_order_after_separate_no_reply_pass \
  --test test_no_reply_does_not_change_owner_draft_coverage
```

Round-three cases use the production triage-parent structure, including terminal
continuations and recorded restage decisions. They cover live confirmation of
header-only drafts, the shared eight-message read bound, retryable unsent
Mathesis introductions (edit/delete/send transitions), growing held rechecks,
schedule cleanup, explicit pause/disabled/quarantine inventory, and propagation
of save failures out of recovery in both implementations.

The committed cases contain synthetic data and language-independent observations.
`schema.json` describes fixtures (version 1) and bounded recording frames (version
2). `test-map.json` maps original test IDs to every extracted invocation; an empty
list identifies a test retained in its native Python suite.

From the engine root, using CPython 3.12:

```sh
python3.12 scenarios/runner.py
python3.12 rust/scenarios.py
python3.12 -m unittest discover -s scenarios -p 'test_*.py'
```

`test_admission.py` covers 36 Python-first admission cases. Refresh them
with `python3.12 scenarios/test_admission.py --extract`. The adapter runs the live
Python `control.advance` and stops at its real `Tasks.claim` boundary, before
creation intents or external effects. Rust runs its pure admission policy against
the same workflow and slot observations, comparing claimed requests and complete
logical tables. The cases cover 300-note queues (12 immediate admissions in
original order), successors behind later physical rows, repeated repins and data
replacement, untouched capacity/credit refusals, and unavailable or dirty pins.
Three short-note cases check admission after a workflow repin, preserved
holds and supersessions, and recovery with current and stale pins. A different
registration or an intervening hold or supersession prevents recovery even
after repeated repins. The workflow-holds case checks a later Mathesis task,
an unstarted short note and a protected execution history in the same pass.
Three cases check a registered uplift on a workflow hold, preserved delivery
evidence and interleaved workflow and uplift recoveries with eight slots each.
The local 300-note variant re-pins eight requests, preserves queue positions
and claims none. Local checks alternate letters with other rows for at most
32 visits. Cases cover the tick reserve and independent cursor wraparound,
including the newest first contact on the fourth tick through 50 letters.
Other local cases cover a restart that stays local with only a cached prompt,
supersession by a later answer and two first-contact holds before mailbox reads.
Nine synthetic chain cases include a PASSed note's firstcontact and Mathesis
children competing with fresh short notes and registered revisions. They check
global and free-group admission, saved deferrals, equal-quota interleaving,
reply/correspondence priority, both followup kinds and refused downstream work.
First contacts stop after the real queued/slot/credit gates and claim before
mailbox hydration. Mailbox behavior has separate parity cases. Nine matching
collection cases check the dynamic advance and free-group retry order without
starting execution. The shadow tick also checks queue order against these
Python-first claims and preserves the source snapshot. The `local-kinds-saved`
pair checks that saved deferrals and correspondence priority cannot admit local
shortnote, Mathesis or firstcontact tasks. Only reply and research triage run.
The `local-kinds-two-groups` pair interleaves reply and triage with two
research tasks. A linked local note retains its position in the mixed queue
without taking a reply turn.

`test_sandbox_memory.py` adds 36 Python-first pool scripts. Refresh them with
`python3.12 scenarios/test_sandbox_memory.py --extract`. They run the production
Python pool through health, slot checks and provisioning reservations, then
compare the same Rust pool's complete runtime and ledger. The only child process
allowed in these scripts is the existing native memory policy binary. Cases
assert the healthy fixed-count floor (three live Agents, fixed ten, limit ten),
growth above fixed capacity by two, projection reaching the red line, no admission
below it, cooldown above/below fixed and no-reading fallback. They also check
per-Agent estimates, both ceilings including 16 Agents, review reservations,
same-tick completion, cache freshness, nullable and missing fields,
404/422/timeout fallback and persistent OOM cooldowns, with explicit telemetry.

There are **3,375 scenarios**, including 36 admission cases, 220 collection
cases and 284 pure mail presentation cases in `mail-html.json`. The Python
runner also checks 95 native note-chain contracts and 23 bridge sequences,
for **3,493 checks** in total. Refresh the mail presentation cases with
`python3.12 scenarios/mail_html.py --extract`. Its outputs come from the Python
production helpers, then both runners check them; Rust invokes the mail crate's
`mail_html_scenarios` example without changing the core dependency graph. The
cases cover paragraph/line-break rendering, escaping, literal URLs, Unicode,
strict style/zone rejection, fixed-offset time conversion, noon/midnight and
date boundaries, source HTML preservation, owner drafts without quotes, exact
engine-send Outlook headers, legacy reviewed-text extraction and whitespace
normalization. The `quote-match` cases rebuild each quoted original in both
adapters and check Exchange's attached targets against the rendered anchors,
including multiple links, conflicting plain text and the size-cap fallback.
The adapter's native fake-Graph tests additionally parse both MIME parts and
verify readback/receipt behavior.

Python runs every case before the Rust comparison,
including queued admission, mailbox intake, staged inbound hydration,
formalization requests and prior-work issues. The original source suites are:

| Source tests | Converted tests | Scenarios |
| --- | ---: | ---: |
| `test_mathesis_delivery.DeliveryTests` | 17 | 34 |
| `test_pre_reviewed.PreReviewedTests` | 13 | 21 |
| `test_publication.PublicationTests` | 73 | 217 |
| `test_sent_events.SentEventsTests` | 28 | 39 |
| `test_mailbox_triage.TriageTests` | 46 | 64 |
| `test_bounces` | 7 | 10 |
| `test_mailbox_attachments` | 12 | 21 |
| `test_formalization_requests` | 11 | 37 |
| `test_prior_work_issues` | 16 | 55 |
| `test_sandbox_pool` | 97 | 888 |
| `test_sandbox_groups` | 45 | 313 |
| `test_pool_adopt` | 2 | 5 |
| `test_cleanup_recovery` | 15 | 160 |
| `test_automation` | 73 | 173 |
| `test_owner_sent` | 37 | 54 |
| `test_draft_revision` | 22 | 53 |
| `test_stale_owner_draft` | 31 | 99 |
| `test_thread_staging` | 34 | 61 |
| `test_thread_recipients` | 27 | 68 |
| `test_reviewer_edit` | 1 | 5 |
| `test_engine_split.MathesisOnceTest` | 2 | 5 |
| Independent-review regressions | 3 | 49 |

The publication cases include legacy metadata projection, role-selected handoff members,
canonical publication names, terminal package diagnostics, revised-result recovery and
transient download retries, alongside the equal-priority arrival-order regression.
Legacy short notes with one PDF and one non-ZIP source archive wait with backoff
until a live Mathesis descendant owns publication of its reviewed ZIP handoff.
Version-2 terminal records are rechecked; ambiguous or missing PDF/ZIP selections
remain terminal.
Nonfinite JSON numbers, lone surrogates, excessive nesting and deterministic ZIP
member failures remain terminal without scheduling another download attempt.
Original tests remain, including assertions about restart recovery and operator
views. Eight publication tests retain native coverage: the six coordinator or
Mathesis multi-pass scheduling tests,
`test_package_rule_relaxation_retries_terminal_row_without_ledger_edits`, which
temporarily adjusts the package rules, and
`test_registration_uses_current_table_sha_and_preserves_existing_pause`, which
exercises the Contents API adapter. The three `CommitTablesTests` in
`test_sent_events` retain their real temporary-Git tests for scoped commits,
rebase-on-push-failure and local persistence detection. Seven
`SentEventsRecoveryTests` retain native snapshot-upload and crash/restart checks.
Those 18 native tests have empty entries in the map.

Each fixture supplies initial SQLite tables, configuration, a clock, data/policy
files, ordered adapter responses or exceptions, the expected external-write
sequence and final logical tables/files. JSON-valued columns contain JSON values.
Initial rows and boundary deltas retain SQLite arrival order; final comparisons sort by primary key.
`sqlite_sequence` uses the table name as its logical key. Canonical byte comparison
preserves distinctions between booleans, integers and floats, including an
integer-valued injected clock in retry records.

Adapters use tagged bytes, files, directories, datetimes and callbacks. The
runners reject unused calls and mismatched arguments, even if a stage catches
the mismatch as a transport failure. Rust compares the calls it actually made
with the expected write sequence. Writes consume snapshot-bound permits, and
the fake checks their committed generation and snapshot digest. A failed or
unchanged save preserves the actual last committed receipt.

The short-note service supplies a validated scientific package: metadata,
canonical prepared file bytes, the source filename and its Lean-file observation.
Extraction executes the real Python package validators and exact artifact reads;
the independent Python runner and Rust fake then consume that service response.
GitHub registration, release reads, uploads and immutable-request readback remain
separate scripted calls. Rust builds and signs Mathesis selections independently.
Package/ZIP validation and filesystem materialization remain adapter contracts;
no production Rust adapter is enabled. Sent-event scenarios execute the real
contact selection and deduplication logic, then script the Python rendering
service with the calculated contact rows as checked input.

`boundary` observations inject failures at pure operations or immediately after
an enqueue. They contain no resulting ledger rows. Both implementations execute
their own transitions; expected final rows never drive a fake. This models tests
that deliberately stop before the final record or lose a response after a write.
`Stopped` is a terminal interruption, so it bypasses ordinary exception backoff.

Refresh intentionally with `python3.12 scenarios/extract.py`, then run Python
before Rust. Extraction keeps the original assertions and uses fixed clocks and
ZIP bytes. Do not refresh expectations to conceal a Rust difference.

The extraction made these Python contracts explicit:

- Publication `record()` passes `force=False` explicitly; other stages can call
  `save()` without that argument. An unchanged forced save can return `False`;
  only an exception denotes failure, and its original generation is retained.
- The initial short-note Release description is a prose marker, not JSON.
  An enqueue can save its immutable request and then lose its response.
- A revision queued by a non-Mathesis task still permits one Mathesis selection.
  That path performs no registration, staging, enqueue or request readback.
  A signed delivery envelope binding the revision and result recovers a lost
  final publication record. A different selection remains untouched.
- Retry clocks preserve JSON number types. New work precedes due retries;
  failures do not consume success slots. Earlier signed delivery handles and
  backoff remain intact across restoration.
- A repeated evidence read in one publication attempt reuses the exact local
  file, including when the prior-work check found no labeled section.
- Sent-event commit failures retain the original sweep/page handle. A saved
  `sent-events-pending` intent precedes a table commit when a page adds events,
  the scoped paths have Git changes, or local commits await pushing. Clean pages
  render and use a debounced cursor save without a forced snapshot or commit.
  The contact-table digest binds Rust's typed permit for parity; Python recovery
  reads only the cursor, retaining its frozen `until` even for the first page.
  A changed `live_since` deletes the stale intent before admission or page reads.
- Legacy/manual sent events use an inclusive ten-minute tolerance; exact events
  from this stage distinguish separate messages. Aliases share a person, but
  explicit recipient evidence remains address-specific.

Mathesis cases continue to cover ordinary and collection delivery, receipt
recovery, version conflicts, revision pins, exact public-file readback, reading
links, collection-before-withdrawal, checkpoint failure and legacy migration.
Intake and inbound staging now run in both languages.


Pool cases preserve the initial runtime as well as the ledger. A case executes
one constructor, health, idle, placement, ownership or capacity operation. Entry
arguments are rebound to the corresponding pool entry, preserving Python object
identity. Group order and idle configuration are explicit inputs; the expected
runtime is used only for comparison. Placement telemetry never governs admission
or retirement. A configured group retains its first observed healthy Sandbox;
surplus retirement waits for the whole group to be idle, independently of
admission switches. Capacity blocks, pending reviews, stalled runtimes, removed
groups, retained foreign work and operator acknowledgements are covered.

`CmaPool::retire_sandbox` is the existing CMA adapter boundary: its checkpointed
request includes previous cleanup state, known Agents, task ownership and the
bounded cleanup allowance. The adapter's stop-before-delete and original-handle
reconciliation remain covered by the native `test_sandbox_pool` and
`test_cleanup_recovery` assertions. No Rust live CMA adapter is enabled. The
five remaining adoption tests retain native signed-input/operator coverage;
phase-2 signing/ingestion parity also checks `pool-adopt`.

Mail cases execute the real task and transactional queue transitions. Mailbox
preflight supplies fresh Graph evidence; core checks owner gates, review binding,
routing, recipient reservations, draft conflicts, forced send-intent/send-call
checkpoints, exact receipts and bounded retries. Direct Mathesis policy cases
also check quoted text, incoming mail, earliest introduction and an earlier
introduction in a different conversation. Owner-sent matching and draft revision
or stale-draft recovery run independently in Rust. Contact registration/rendering
stays at the registry service boundary, with its evidence input checked and its
resulting files compared.

Stale owner-draft reconciliation runs every tick before workflow gates; full
delivery retains its normal backoff while a conflict remains. Repeated ticks
with an edited draft keep task revisions, event counts and ledger saves constant.
The by-ID read can independently keep a Drafts hold even when the conversation
inventory lacks that draft. Contradictory reads are tested in both directions:
Drafts by ID versus outside-Drafts/sent in the listing, and vice versa.

Hard deletion requires a by-ID 403/404 and a complete, fully paginated all-folder
conversation inventory lacking that immutable ID. A later-page ID in any folder,
failed pagination, incomplete inventory or uncertain read keeps the conflict
with a stable operator blocking marker and ordinary backoff. Python/Rust parity
also covers Deleted Items versus other folders, sent Internet-Message-ID evidence,
pause, bounded resolution history and the existing unchanged-draft retirement
rule. Clearing the hold removes its stale error and permits normal workflow
re-review; it does not authorize a mail write.

A due retry cannot save another draft while the recorded conflict remains, even
when the owner's edit changes its conversation ID. Transient read failures retain
an existing `blocked_reason`, so alternating successful and failing observations
within backoff produce no task, event or ledger writes. Timeout and URL errors
keep the hold even with a complete empty conversation inventory. A by-ID 403
also requires one complete Drafts-folder read without the immutable ID. Resolution
history drops the obsolete blocking marker, and a failed resolution save preserves
its original error without recreating a conflict whose ID is missing.

The native test
`test_owner_draft_receipts_intents_and_stale_conflicts_are_not_terminal` deliberately
replaces revision recovery; it retains native coverage instead of encoding that
replacement as a Rust transition. Pure validation, transport, CLI and
coordinator tests without a ported operation also keep native coverage. Runs with
more than 40 tasks keep their native backlog assertions; smaller operations from
the same test may still have mapped cases. Nonfinite constructor inputs remain
native because the canonical scenario format rejects them.

A restored revision can create from a previously committed intent without a new
save in that invocation. `saved_input` records the generation, immutable snapshot
SHA and independently verified input digest. The sealed ledger restores that
observation and refuses a permit if the mutable input has changed. This makes
Python's existing recovery contract explicit; no Python transition was changed.
Queue clock observations and task-update clocks are separate. All mailbox writes
and CMA lifecycle requests appear in the ordered write comparison, including
writes whose responses were lost. Fatal interruptions propagate without being
reclassified as ordinary retries.

Refresh all phases with `python3.12 scenarios/extract.py`, or only these stages
with `python3.12 scenarios/extract_pool_delivery.py`. Both retain the source test
assertions. The Rust runner accepts streaming `--jsonl` input so the combined
fixture set and consecutive bounded recording frames do not encounter canon's
per-document size limit. Normal runner and local replay output remains counts
only; `OUTREACH_SCENARIO_DEBUG=1` is an explicit local diagnostic mode.


Phase 3d adds **262 scenarios from 137 source tests** (including eight replaced
phase-3a intake fixtures and seven new issue-boundary regressions). The net increase
is 254 fixtures and 127 converted tests. `extract_intake_issues.py` refreshes only
these stages, retaining every original assertion. It captures request building,
coverage gates, hydration, scientific projections and previews as well as stage
invocations. Test IDs and operation IDs remain in `test-map.json`; the remaining
prior-work result-contract/policy test stays native. The alias fixtures replace
their invented `.co.uk` institutions with reserved `.invalid` domains before
execution, preserving distinct registrable domains and the source assertions.

The new stage counts are 111 intake; 59 inbound (38 hydration, 10 request
builders, 11 coverage gates); 37 formalization (12 advances and 25 helper calls);
and 55 prior-work (22 advances, 13 previews and 20 evidence projections/parses).
The six new native formalization tests cover failed checkpoints, incomplete or
malformed inventory, uncertain POSTs, invalid receipts, pause, the candidate
bound and same-tick deduplication. A seventh regression verifies that public
evidence excludes the installation's actual data repository, supplied explicitly
to the Rust projection rather than inferred from a repository name.

The scenarios fix these previously implicit Python contracts without changing
them:

- Equal received/sent timestamps select the first observation in adapter order.
  Registered messages and their attachment upload pass precede unregistered
  work. Deferred units retain their priority within each bounded candidate set.
- Active and finished reply coverage use different identity sets; research does
  not cover a reply. Parked tasks allow explicit restaging, and ingestion checks
  coverage again. Newer intake tasks reuse the existing supersession and carried
  answer transitions.
- Native Graph matching refreshes its Sent-subject cache through typed reads.
  The cache reuses its original `built_at` for less than a day, advances coverage
  incrementally, and rebuilds malformed entries. Fakes supply read responses,
  never resulting cache rows.
- Immutable attachment staging uses content-addressed assets and exact readback.
  Python performs no forced ledger save at that boundary; Rust preserves this
  existing staging contract. Issue creation separately consumes a snapshot-bound
  `Persisted<IssueIntent>` after a successful forced save.
- A complete all-state issue inventory is required before creation. Failed or
  uncertain effects keep the pending key and backoff; another creation during
  the same tick cannot use the stale inventory. Prior-work holds apply across
  every related note for the same result, including holds pinned to a sibling ID.
- Earlier public evidence must end strictly before the resolution date range.
  Overlap, missing context, private-source wording and unsigned legacy evidence
  remain visible pending work. Historical `private: 0` has the same public
  projection as Python's `False`; other truthy private markers stay private. A private `Kind:` introduced after public citation
  fields is an ambiguous evidence entry and raises `UnparseableEvidence`.
- Signed prior-work backfills store JSON string payloads. The offline loader now
  preserves those strings while retaining the queue's historical raw empty
  readback column. The production ledger loader is unchanged.

`replay_mathesis.py` also accepts the four new stages, with counts-only output and
no signing key requirement. New intake/hydration recording frames containing mail
bodies are deliberately unavailable; they emit only the existing bounded digest
and count record. Body-free frames replay normally, including native Graph
subject-cache observations. This does not broaden phases 3a–3c's existing mail
content recording. Recording remains inert without `OUTREACH_RECORD_DIR` and
adds no save, network call, or production tick work beyond the disabled hook
checks. `test_intake_issues.py` checks this boundary and snapshot immutability.

Round-two independent review adds **34 Python-first regression scenarios** in
`test_review_regressions.py`, with 13 intake, one inbound, 10 formalization and
10 prior-work cases. These are additional synthetic boundary cases derived from
the converted source tests; the 539 original converted-test count is unchanged.
Refresh only these cases with
`python3.12 scenarios/test_review_regressions.py --extract`.

The cases cover all four terminal interruptions at Sent matching, bounce
hydration and prior-context reads; eight refused budget units in each issue
stage; GET and uncertain POST failures from `URLError`, `JSONDecodeError`,
`ConnectionResetError` and a custom `ValueError` subclass; issue POST
interruptions; attachment ID changes that reuse the current immutable Release;
and equal Sent timestamps in both current and historical conversations.
Exception observations carry Python base classes so adapters can preserve
subclass handling, including custom classes. Rust compares both exception type
and exact message in intake, inbound and both issue stages. A separate negative
test alters only each stage's expected message and requires both runners to
reject it. Recording tests verify Graph body, unique-body, preview and attachment
content omission, standalone attachment responses, disabled hooks and replay of
issue exception ancestry.

Round-three review adds **11 Python-first regression scenarios** in
`test_review_round3.py`: four prior-work evidence cases and seven intake cases.
Each expected result was captured and replayed in Python, then independently
confirmed to differ on the round-two Rust before the fixes. The evidence cases
cover `NotImplementedError` with and without an HTTP status, a `GateError`
subclass, and an `UnparseableEvidence` subclass. Intake covers a custom exception
derived only from `BaseException` at Sent matching, bounce enrichment, prior
context, and attachment preservation, plus subclasses of both attachment holds
and Sent-subject deferral. Refresh only these cases with
`python3.12 scenarios/test_review_round3.py --extract`.

Rust uses recorded ancestry for these exception catches and propagates errors
outside Python's `Exception` hierarchy. Recording replay also verifies all four
new evidence cases.

Round-four review adds **four Python-first regression scenarios** in
`test_review_round4.py`: ancestry-free `RemoteDisconnected` and `IncompleteRead`
at intake Sent matching, an unknown ordinary exception during delivery folder
lookup, and an unknown ordinary exception during pool health observation. All
four were captured and replayed in Python, then confirmed to differ on Rust
`34ad151` before the fix. Refresh only these cases with
`python3.12 scenarios/test_review_round4.py --extract`.

When `bases` is present, Rust classifies an interruption by the absence of
`Exception` in its ancestry, including an empty recorded ancestry. Without
`bases`, only `Stopped`, `ProcessDeath`, `KeyboardInterrupt`, and `SystemExit`
are interruptions; every other name is an ordinary exception. This preserves
older adapter observations without requiring an exhaustive hierarchy table.
New error observations in every stage record their Python bases. Recording tests
check all nine stages with hooks enabled and unset, and replay the four legacy
cases with newly recorded ancestry plus the round-three BaseException-only case.


`test_collection.py` adds 119 Python-first cases for completed CMA results,
artifact preservation/readback, packet expansion, metadata admission, repair
requests, retirement, signed acknowledgements and historical cleanup. Refresh
only this slice with `python3.12 scenarios/test_collection.py --extract`.
The runner invokes the unchanged Python functions; unit admission isolates the
selected coordinator branches. Timed cases preserve separate task and monotonic
clocks, including unit expiry without slow-call backoff. A failed batch retains
its successful siblings before its first error is surfaced.

Four `read` cases also run through the merged Rust CMA adapter using a synthetic
transport and recorded sleeps, checking zero, one and two `file_capacity`
refusals, plus a retry deferred by its remaining budget. They share the same scripts and byte results with Python's
`read_agent_artifact`; `rust/scenarios.py` combines those counts with the pure
core runner. The other 115 cases compare full logical tables, ordered service
calls, writes, exact errors and update clocks. All 119 fixtures are synthetic.
Historical cases include a verified `saved_input` receipt, binding their original
handles to the supplied starting snapshot without inventing a forced Python save.

The collection review adds 22 cases for retirement skips, artifact I/O deadlines,
slow-call backoff, pool observation, global work tiers, saved deferrals, collection
window restart and expiry, stage exhaustion and historical quota retention when
a parent becomes active. Collection and retirement cases now run through
`control.advance` and Rust `collection::advance` with matching unit admission.
Runtime observations compare actual deferrals, per-artifact I/O deadlines and
consumed history slots, alongside pending/resume/exhaustion state. The
`slot-uncertain-stop` input includes `agent_id`, empty errors and
`stop_outcome: "uncertain"`, exercising the live-reference branch directly.
Health/idle and recovery use their independent scenario slices; collection
fixtures retain the supplied pool entries so retirement's `observe_live` is
checked at its own boundary.

Twelve admission/deferral regressions retain 300 saved bookkeeping rows and
queued work. Verified free capacity admits before pending cleanup; full groups
and an absent `advance` section preserve the saved order, with and without
correspondence priority. Confirmed deletion removes all 300 settled rows before
unit accounting. Saved observations, collection and original-Agent repairs keep
their earlier turn; owned-Sandbox and historical cleanup remain eligible. Slow
synthetic retirements cross the tick deadline after two calls, keeping the
large-queue cases bounded while checking the entire remaining deferral order.
Native pool tests separately assert actual Agent admission in the same tick.
