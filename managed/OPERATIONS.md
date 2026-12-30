# Operations

The hosted coordinator and data writers share a concurrency group. Staged
requests and reviews are immutable Release assets. A review binds the workflow
hash and exact result. Durably checkpoint the original intent before an external effect
and reconcile uncertain outcomes through the original handle.

The hosted jobs use `OUTREACH_DATA_TOKEN` for private checkout and Release access.
Set `OUTREACH_DATA_REPO` and `OUTREACH_DATA_BRANCH` to select its writable
branch. Place the operational `config.json` and operative `policy/` in that checkout. Use
`managed/config.example.json` to see the configuration structure. Public job
output contains timings and statuses. Detailed logs are retained in the private
control Release. Pull request checks use fixtures and the example configuration.

Hosted data checkout shares one monotonic deadline across the private repository
check (up to 30 seconds), Git commands and retry delays. The coordinator sets
`OUTREACH_CHECKOUT_BUDGET_SECONDS` to 150. Other jobs default to 450 seconds,
half of the delivery window. After success, the private log upload uses at most
60 seconds of the remaining budget. A 30-second check, 300-second fetch,
60-second detached checkout and 60-second upload would use all 450 seconds.

After a failed checkout, the private log upload gets its own 60 seconds,
including the privacy check and pruning. This lets the job retain Git stderr
even when stopping Git used the last of the checkout budget. An upload error
reports only `log-upload timeout` or `log-upload failed` and an opaque incident
ID. The checkout exit code stays unchanged, so a successful checkout can
proceed to the tick and delivery even if diagnostics are unavailable.

Checkout tries the branch fetch up to three times, with delays of 1 and 2
seconds. Each attempt gets at most 300 seconds. Git also aborts HTTP transfers
below 1 byte/second for 30 seconds. A retry needs at least 30 seconds of Git
time after the delay and two-second shutdown grace are accounted for. Checkout
checks this before and after the delay. Each public `checkout-fetch`
line contains only the attempt number, outcome and elapsed time. On timeout
the process group gets SIGTERM to release locks, then SIGKILL after two seconds
if needed. Checkout reserves those two seconds inside its deadline. Coverage
clone and checkout commands and data-branch fetches and pushes during
publication each have a 60-second limit. A push timeout leaves the outcome
uncertain and stops coverage without a publication retry.

### Held first contacts

Set `firstcontact.paper_held.mode` to `thread-reply` in the private
`config.json` and enable both `kinds.reply` and `kinds.firstcontact` to convert
paper-level and already-contacted index holds. An absent mode defaults to
`hold`. Switching back to `hold` blocks unsent converted replies at admission
or delivery with reason `paper-held-mode-hold`. The coordinator still
reconciles existing send handles. Returning to `thread-reply` with replies
enabled automatically resumes these mode holds. Queued work returns to
admission. Reviewed letters return to their reviewed route and pass through
the usual delivery checks with their original review and effect handles.

Conversions use the reply slots remaining under
`automation.max_new_tasks_per_tick` after mailbox intake and reply holding.
The coordinator stages one successor and supersedes the held first contacts
for that scientific source in a single ledger transaction. Failed conversions
and unsent superseded conversions stop covering the source. A superseded
conversion qualifies as unsent if it has neither a sent receipt nor an owner
draft close. If it has a saved draft receipt, it also needs
`stale_draft_replacement.verified_absent: true`. A qualifying supersession
records `paper_held_reply_outcome: superseded` on each predecessor. The next
eligible planning pass can stage a fresh conversion after open replies in
the same mailbox conversation or registry thread finish. The task events
retain the earlier outcome.

Use `python3 -m managed.registry` to record a bounce with `mark-undeliverable`,
register the replacement with `register`, and link the two with
`mark-superseded --email OLD --current NEW` and the required evidence.
In `thread-reply` mode the coordinator first checks held conversions for a
superseded or undeliverable To or Cc. It retires an eligible reply even when
no reply slot is available. The next eligible staging pass uses the new
address. Without a replacement, an unusable To blocks staging and an
unusable Cc is omitted. The first contacts keep their links to the retired
reply until the replacement is staged. In the same transaction that creates
the new request and updates those links, the writer combines
`inputs.user_answers` and `data.carried_user_answers` in the new
`inputs.user_answers`, deduplicates them and preserves `user_decision_ever`.
The replacement requires its own review.

The same retirement checks apply when fresh delivery preflight finds earlier
mail for a **Cc** coauthor. The reply must be `held` with
`data.hold_kind` set to `delivery-terminal`. The entire `data.hold_reason`
must match `Paper-held recipient ADDRESS: already-contacted-in-sent` or
`Paper-held recipient ADDRESS: already-contacted-in-inbox`. The address must
appear in the frozen Cc list and be absent from To. A history block on To
stays held. Refusals, owner control and other blocks do not trigger this
recovery. A new review cannot release the held packet.

In the full private `python3 -m managed.control status` output, look in
`tasks` for the retired reply. Its state becomes `superseded` and
`data.reason` becomes `planned-recipient-history`. The blocked address is in
`data.affected_addresses`. The original hold, request, result and review
stay on this row. Until a reply slot opens, the first contact still points
to this reply through `data.successor` and shows
`data.paper_held_reply_outcome` as `superseded`. After staging, follow
`data.successor` to the new queued reply. Its plan omits the blocked Cc
even if the registry has no record of that exchange. If another Cc later
fails, earlier mailbox exclusions for this source still apply. Keep these
addresses and the full status output private.

**Manual handling is required** for a To or Cc correction after a draft was
saved or delivery was attempted, including a rejected attempt. A recipient error
can persist on subsequent ticks. Preserve the draft ID, revision intent,
attempt key and send journal. Reconcile Drafts and Sent against the original
handles before considering a new letter. If delivery remains uncertain,
keep the task blocked. Once non-delivery and the disposition of any draft
are confirmed, use a fresh recipient plan and independent review. Never
edit the bound packet or clear a reservation to retry.

Automatic retirement also skips replies with draft or draft revision
intent, a stale draft conflict, a packet override, a sent receipt, an
owner draft close or a send journal barrier. A held continuation without a
direct first-contact predecessor stays in place for manual review because
its parent still owns the continuation and its decisions.

If our Sent letter to OLD bounced, NEW can qualify for To even if NEW
never appeared in the conversation. Hydration and mailbox preflight follow
explicit links in `hub.superseded_addresses`, including OLD → MID → NEW.
Every address in the chain must be registered to the same person, and the
chain must lead to a single current, deliverable address. A supersession
record on an unrelated person's row has no effect. An alias alone cannot
establish participation. Delivery rechecks the links before sending.

For converted replies, hydration, preflight and draft creation exclude an
inbound delivery failure only when all three checks pass.

1. The sender address has local part `postmaster` or `mailer-daemon` and
   appears in neither table 1 (including aliases) nor table 3. A display
   name or subject cannot establish this.
2. Delivery diagnostics identify one recipient recorded as undeliverable or
   superseded on that person's own registry rows.
3. The recipient is absent from both the reviewed To and Cc lists. If the
   body or a diagnostic header contains any complete address on either list,
   keep the notice, even when the provider names only one failed recipient
   in its structured fields. For this check only, ignore plus tags on both
   the planned and reported addresses, including an empty tag such as
   `briar+@example.invalid`.

The notice check skips echoed original headers such as `To`, `Cc` and
`Received` and their folded lines. In the body, a field name must start in
column zero. For quoted lines the check ignores whitespace before the
first `>` and removes **one** `>` and at most one following ASCII space.
Any remaining indentation, including Unicode whitespace, or a second `>`
prevents a field from opening. A fold must start with an ASCII space or
tab after accounting for the quote marker. A folded `To`, `Cc`, `Bcc` or
`Reply-To` line containing a 4xx or 5xx SMTP failure code or an enhanced
failure status such as `5.2.2` is checked for planned recipients. This
exception does not apply to `Received`. These rules err toward keeping
the notice and holding for review, never toward sending.

An excluded notice and any attached original supply no participants, reply
anchor, research material or quote. Refusal checks cover senders and recipients
of the full conversation before exclusion, including anyone copied on the
notice. Preflight and draft creation require the writer's `reply_refusals`
list even when it is empty. A missing or malformed list blocks the write.
Completeness and server draft checks also cover the full conversation.
Ambiguous notices, unknown recipients and bounces for planned addresses stay
in the conversation. A newer incoming message requires a fresh reply and review.

A qualifying research thread has a dated `last_out` carrying an Internet
Message-ID. The thread must appear in the first-contact gate evidence or
explicitly link to the source, problem or result. The engine follows the
thread table's `stage_aliases`. When `research_exchange` is absent, it accepts
`exchange`, `joint-paper` (including `joint_paper` and `joint_writing`),
`collaboration` and `OEIS`. The stages `first-contact-waiting`, `waiting-reply`,
`closed`, `declined`, `independent-submission` and `stopped` exclude the
thread even with `research_exchange: true`. An explicit
`research_exchange: false` also excludes the thread. A truthy or nonempty
`disengagement`, `no_follow_up_by_email`, `reply_only_if_new_inbound_from`,
`collaboration_decline` or `no_follow_up` makes the thread ineligible. When the recorded
thread is disengaged, the first contact stays held with `thread-disengaged`
if no other recorded thread qualifies. Hydration and delivery check these
markers again on the current thread record and hold the conversion with
`thread-disengaged` when a marker is present. Administrative
metadata and subject phrases such as “decision on” and “referee report”
also exclude a thread. Multiple qualifying candidates without a unique preferred
thread leave the task held with `thread-ambiguous`. Hydration verifies the
recorded letter in Sent. Original delivery handles stay with their tasks for
reconciliation.

The immutable reply request records the source result and exact To and Cc.
For a converted paper-held reply, use `inputs.converted_firstcontact.to` and
`inputs.converted_firstcontact.cc` for drafting and review. These lists take
precedence over P24's ordinary reply-all rule. The coordinator returns a result
with different To or Cc recipients for revision before independent review.
To contains the paper's authors who participate in the thread. Cc contains the
remaining eligible paper coauthors with verified addresses and no recorded
correspondence, including correspondence about a different paper. For Cc
the planner checks all registered aliases. A `relationship.last_sent` or
`relationship.last_reply` date alone is enough. A `hub.threads` entry counts
even on a closed thread if its `correspondent_email` belongs to the contact.
When that field is absent, the planner uses the contact row's email. It also
checks registry gates and thread records with `last_out` or `last_in`.

In the first contact's saved mailbox history, any matched address on a Sent
message counts. An Inbox message counts only for the address in its `sender`
field. An author who appears only in To or Cc on that message remains
eligible. If both folders match the same address, Sent takes precedence.
Drafts and older Inbox snapshots without a sender do not establish
correspondence. To selection and fresh delivery preflight are unchanged.

When the planner drops a coauthor for history, the new reply's
`request.inputs.converted_firstcontact.excluded_cc` lists their `email`,
`name` and `reason`. The field is absent when there are no such exclusions.
The planner records `registry-active-thread` when an active thread is the
only reason for exclusion. An ordinary registry preflight block retains
`already-contacted-use-the-existing-thread` unless the planner has a more
specific history reason.

The drafter may credit these authors in the text. Keep them out of the
salutation and recipient lists. They remain in `author_emails` so hydration
can hold the conversion if a paper author in the conversation is missing
from To.

When our Sent letter is latest, its Message-ID anchors the follow-up.
Quoting an inbound message requires every recipient to have participated
in that message at the actual address used. A follow-up to a replacement
absent from the message keeps the threading headers and omits the quote.

Every planned recipient must clear owner control and active refusals of any scope.
Coauthors added to the anchor and To addresses admitted by supersession
must also clear the first-contact checks and any unverified earlier send.
The duplicate contact check sets aside history only at the participating
predecessor addresses. A registry event is exempt only if its evidence
explicitly identifies a predecessor as the `recipient` of a sent letter or
the `sender` of a reply. Reconciliation records the normalized sender with
the original `evidence_ref` and `message_id`. The same address rule applies
to relationship receipts. A hub thread counts as contact unless its
`correspondent_email` explicitly names a participating predecessor. A date
and message ID alone cannot identify an alias. NEW's own Inbox and Sent
history still counts.

Older reply events can contain only a reference and message ID. With
`record=True`, `add_praise` and `add_refusal` can also record free-text
reply evidence without a sender. These events and relationship dates without
address evidence count even on OLD's row and can leave a replacement held with
`already-contacted-use-the-existing-thread`. Replaying reconciliation leaves
existing events unchanged. Keep the hold while you look up each message in
Inbox or Sent using its original handles. Check the actual sender or
recipient against the supersession chain.

If the evidence establishes OLD, manually add the verified `sender` or
`recipient` to the corresponding event evidence or relationship receipt
in the private registry. Preserve the original references and message ID.
Recheck the recipient plan and obtain a fresh review before delivery. If
NEW was already contacted, continue in the existing thread. If the address
remains uncertain, leave the hold in place. Never infer the address from
the row, delete history to clear the gate or edit the reviewed packet.

Automatic delivery reserves each added address/problem pair. An added Cc
also reserves the scholar. A replacement To admitted through
`superseded_to` continues the same person's correspondence and leaves the
original permanent scholar reservation with the first contact. Pending
sends to any alias still block delivery.

A known recipient block during preflight or its refresh can put a converted
reply on a `delivery-terminal` hold with its reviewed recipients intact.
For ordinary replies and first contacts, a failure during the final preflight
refresh preserves the current state and records `last_error`.

In `thread-reply` mode, `firstcontact.paper_held.history_freshness_seconds`
sets the maximum age of a complete mailbox snapshot reused at CMA admission.
It defaults to 60 seconds. The coordinator records clean checks for local
first contacts separately from the task revision. A check that discovers a
paper-level hold still updates the task, and the local runner hydrates its
own execution context when it prepares a queued request.

On 2026-12-16, GitHub redirects for codeload and Release assets timed out in
CMA Sandboxes. Staging via 80-114 sequential NyxID JSON requests also hit
timeouts and 502s. Before the first turn the coordinator posts one deterministic
ustar archive (8 MiB maximum) to `.outreach-inputs/<task-id>.tar` at the Agent
worktree root. Resolve the worktree through CMA and use its path relative to
`/home` for file operations. Reserve space for pinned source and policy first.
Include only verified, local Release assets that fit. End downloads 12 seconds
before the 30-second bundle or earlier tick deadline to allow time for the
build, checkpoint and POST. Record only each included asset's path, SHA-256
and byte count in the ledger. Re-download only those assets on replay. Skip
with `intent-changed` if any is missing or differs. Check the mutation path,
size and SHA-256 against the saved intent. Retry uncertain writes once on the
next tick with the same path, digest and key, including capacity, readiness and
rate-limit errors. Definitive refusals or preparation failures skip the copy.
Keep private inputs through interrupted turns and exclude them from checkpoints
and deliverables. Delete them when returning the final result for any outcome.
Before timing retirement, allow up to three seconds within the remaining tick
budget for a bodyless DELETE with the saved path in the query. Skip failed
Sandboxes and mark both success and HTTP 404 as deleted.

Verify the tar size and SHA-256 and the SHA-256 of its `manifest.json` against
the coordinator prompt. Discard an unverified archive and use NyxID. Check
the exact path set, Git blob SHA-1, mode and size, and Release tag, name, size
and SHA-256 before use. Hash the raw Git commit under objects/<pin>/commit
against the task pin. Follow the root tree and required subtrees by object ID
under objects/<pin>/, verifying every Git hash. Apply the task selector to
those trees and require exactly the manifest paths, modes and blob IDs.
Reserve the full manifest and proof for all pins before selecting blob content.
Blobs exceeding the remaining space and paths or symlink targets outside ustar
limits stay in the manifest for individual repair. With a verified manifest,
try each commit and recursive
tree once through NyxID within 120 seconds total across all pins. Any disagreement
requires a `Source staging incomplete:` hold. If those reads remain unavailable,
report `bundle-manifest` and the NyxID outage per verified repository. Otherwise
report `bundle` or `nyxid-blobs`. Repair individual missing or invalid members
via Git blobs or Releases. Always recompute the staged workflow hash and keep
the `Policy identity mismatch:` hold for a different digest.

Run requests sequentially with a 60-second timeout per attempt. Use the full
retry schedule for metadata without a verified bundle and necessary repairs.
For transient
transport errors, HTTP 408, 429, 5xx or rate-limited 403, retry after 5, 15, 45
and 90 seconds. Respect longer Retry-After or quota reset delays. If a delay
exceeds 300 seconds or five attempts fail and required inputs still cannot
be verified, report `Source staging unavailable:`.
After 30 minutes the coordinator automatically restarts an output-free hold
with this prefix and no review or delivery activity, up to three times per task.
Missing paths, truncated trees, verification errors and other permanent failures
use `Source staging incomplete:` and require operator attention. There is no
automatic restart for this prefix.

Build scientific PDFs with the verified staged `managed/runtime.py` on Linux
`x86_64`/`aarch64` or macOS (Darwin) `arm64`/`x86_64`, including local lanes and
the Mac Studio pool. From the task workspace run
`python3 "$engine/managed/runtime.py" --runtime .runtime/tex --source deliverables/note.tex --output deliverables`
with the actual main source. A supported macOS host satisfies the required PDF
build; continue the task there. The installer verifies the pinned official
Tectonic 0.17.0 archive and keeps the binary and cache inside the task. Its receipt
records the target triple, and a receipt for a different triple requires a fresh
installation. Keep the runtime and cache out of delivered artifacts. Rebuild and
visually inspect the final PDF.

Hosted feed synchronization and delivery share the disposable
`pages-feed-cache.json` asset in the private `outreach-control` Release. Each
job downloads it to a temporary directory outside the private data checkout
and replaces only that asset when its bytes change. Its input digest
covers the catalog, submission board, note receipts, manifest asset identities,
projection code and Mathesis configuration. Cached manifests are reused by
immutable asset identity, so changing one note downloads only that note's
manifest. Receipt bookkeeping and timestamps do not create content changes.
Every synchronization still verifies the projected content against the live
Pages index and checks for a pending feed swap before skipping deployment.
Verification requires the exact publication set after excluding independent
papers from Pages' authored catalog; extra feed papers, including removals
left by a failed build, keep dispatch retrying on later jobs. Release asset
contents and prior cache hits never establish deployment. A missing/corrupt
cache or missing asset identity falls back to checked downloads; a stale or
unavailable site follows the recoverable feed delivery and dispatch path. The
cache can be deleted without losing delivery state. Missing/failed cache
downloads take the cold path; failed cache uploads leave delivery results
intact. Cache files are never written or committed to the private data branch.

The coordinator runs every 15 minutes. Its first job step records
`OUTREACH_COORDINATOR_JOB_STARTED_AT` as an estimate of job start. Time the
runner spends before this step is invisible to the tick budget. Preparation
includes checkout, credentials, the required creation-recovery build on a
cache miss (capped at five minutes) and the optional helper (one minute).
Each second of preparation beyond 90 seconds reduces the shared 540-second
tick allowance by one second, down to zero. Faster preparation gives no extra
time. For example, 296 seconds of preparation leave 334 seconds. The tick uses
a monotonic clock from then on, so restoring the ledger also consumes time.

The 18-minute coordinator job reserves 360 seconds for the final save by
default. Set the Actions variable `OUTREACH_SAVE_RESERVE_SECONDS` to change
that minimum. The reserve grows to at least twice the longest individual
`snapshot-full` attempt in this tick. A 240-second checkpoint therefore
moves the cutoff for new work from job second 720 to second 600. Dedicated
slices and floor grace also stop at this cutoff. If preparation or restore
already used the work window, the coordinator goes straight to the final save.
`tick-save-reserve` reports remaining job time, the reserve, the longest
full snapshot and time left before the cutoff. In-flight operations and
required checkpoints still finish, so a slow upload can exceed the timeout.
Ticks without the job-start variable retain their ordinary stage budgets.

At the save cutoff, a named stage that has yet to start becomes the next
tick's first stage. Inside a rotating stage, an unnamed `check_work()` uses
the same rotation as the first denied unit. For example, a stop just after
pool health in `advance` resumes at `automation` in the usual order. If the
current stage was last in the rotation, it goes first next tick.

The retirement budget share also protects queued work in empty groups when a
slot may create a Sandbox, including a due replacement; the check creates nothing.
A slow (at least 20 seconds) or timed-out Agent retire on a failed, cleanup-listed
or lifecycle-stalled Sandbox defers further retires on that Sandbox for the tick.
Each attempted task retains its original handles and backs off for 15 minutes,
30 minutes, 1 hour, 2 hours, 4 hours, then at most 6 hours; skipped tasks consume
no attempt. `retire-deferred` logs give retry times and the first ten hex
digits of the task and Sandbox SHA-256 hashes. Tick status includes
`retire_deferred`. Result preservation and observed-retirement reconciliation
continue through their existing paths; healthy-Sandbox retries keep their delay.

Each forced ledger save before an external effect is a durability barrier.
The writer uploads an immutable `cma-journal-` asset, verifies its bytes by
asset ID and commits its handle in the private Release pointer before the
call. The ordered chain binds the snapshot generation and hash, prior handles
and changed SQLite rows. Generic entries carry no CMA intent. Their rows
preserve the original keys and reservations for GitHub issues, mailbox
drafts, Mathesis submissions and Release publication. The dedicated send
journal still protects automatic mailbox submissions.

CMA creation, admission, retirement and pool lifecycle barriers also bind
the original intent. The writer checks the task revision and request hash
even when the barrier can reuse unchanged durable state. A stale intent stops
the call. History retirement remains due for a later tick on failure.

Replayable progress uses generic entries with a 45-second debounce. Unchanged
saves skip publication. Version 2 entries capture inserts, updates and deletes
on `tasks`, `task_events`, `pipeline_state`, `control_events`, `pipeline_sources`
and `input_asset_receipts`. Delivery and send-journal recovery share the ledger
connection, so the same triggers cover `items`, `versions`, `research`, `reviews`,
`policies`, `attempts`, `reservations` and `events`. Replay uses the original keys,
task arrival order, revisions, request hashes and event sequences.

Every full save attempt logs `snapshot-full-reason <reason> <detail>` before
the snapshot starts. Expect `final tick-end` for normal compaction. Other
reasons include `missing-base`, `journal-unavailable`, `schema-change` (including
initial Queue table creation), `migration` (including `task_migrations` writes),
`untracked-table:<name>`, `untracked-write` (including rolled-back changes),
`unserializable <table>` (a captured value such as a BLOB or infinity),
`external-write` (another connection committed), `oversized` (over 8 MiB),
`chain-full` (192 entries) and `publication-failure` with the failed stage.
If the fallback save fails too, the effect stays blocked. The next delta
starts a fresh chain after a successful snapshot.

When a known table's columns or their order differ from the replay schema,
the writer logs `journal-untracked-table <name> incompatible-columns` once
per journal. Writes to that table trigger `untracked-table:<name> write`.
Other tables can still use the journal. A write during a full save stops
the checkpoint before it can clear pending changes or authorize an effect.

A prepared receipt over 6 MiB (strictly greater than three quarters of the
8 MiB bound) logs
`journal-receipt-large bytes=<n> bound=<n> largest_table=<name>`.
The line reports the canonical receipt byte count, bound and largest table by
total encoded changes; it contains no row keys or payloads. This warning does
not change the receipt or prevent publication.

Journal receipt I/O shares one window across the privacy check, upload and
independent read-back: 5 seconds plus 1 second per started MiB of canonical
receipt bytes, up to 13 seconds at 8 MiB. A pool-health deadline can shorten
this window. Send receipts retain their fixed 5-second window.

On restart the writer downloads the chain in one batch and checks each
receipt hash. Missing or corrupt files get two retries after 2 and 5 seconds.
`tick-phase journal-restore <seconds>s units=<entries>` includes download,
backoff and transactional replay before ingest. Missing bytes after retries,
invalid bindings or a changed task
base stop restore. Unreferenced uploads grant no permission. Normal recovery
uses the saved handles and keys, including after a lost CMA response.
The final tick save absorbs any chain and its asset receipts into a full
snapshot, even when the last barrier already covered every change. An
interrupted run's changes enter the next full snapshot without a separate
run history entry. After the pointer commits, the writer makes a bounded
best-effort pass over the exact assets it absorbed. The tick reports
`journal-assets created=<n> deleted=<m> remaining=<k>`.
General cleanup, including capacity recovery, waits at least 30 minutes
before removing a `cma-journal-<64 lowercase hex digits>.json` upload
once neither the live pointer nor retained `run_history` references its name,
even if upload returned no digest or the pointer acknowledgement was lost.
A Release file-count rejection triggers retention cleanup and one retry.
Send journals still require receipt coverage in the oldest retained run.

At tick exit, `tick-phase snapshot-full <seconds>s units=<count>` reports
full save attempts, including fallbacks and final compaction.
`tick-phase snapshot-journal <seconds>s units=<count>` reports journal
publication attempts from upload through pointer commit and local receipt.
These totals include failed attempts and overlap the enclosing phase times.
With a restored base and only tracked changes, expect one full save and
one journal publication per changed barrier or due progress save.

The writer can restore version 1 entries from f017c49 and append version 2
entries in the same chain. Older writers reject version 2 receipts. Rollback
to an older writer is safe only after a final full save. Keep the
current writer in service until it restores the chain and completes that
save. Verify the live Release pointer
has `schema_version: 1` and no `cma_journal` before starting an older engine.
Pointers with a chain always use `schema_version: 2` so older engines stop
before acting on the base snapshot alone. Version 2 requires a nonempty
chain and version 1 forbids the field. Never downgrade the version by hand.

Delivery keeps its existing reserve (90 seconds, capped at 15% of the tick) by
default. Set `OUTREACH_DELIVERY_BACKLOG_RESERVE_SECONDS`, for example `240`, to
reserve a larger slice while automatic mail and the kind are enabled and retryable
`awaiting-mailbox` rows are due (excluding uncertain sends and backed-off rows). It is
a finite nonnegative number of seconds, capped at the tick budget, and never
reduces the ordinary delivery reserve. Other phases retain their own reserves;
the cooperative deadline admits complete operations and never cancels a send.
Ingest of reviews, decisions and local results runs first with its own floor
(`OUTREACH_INGEST_RESERVE_SECONDS`, default 60, capped at 10% of the tick), so
it still runs when the other reserves together exceed the tick budget.
This setting changes scheduling only: every letter still runs fresh preflight,
and policy authority expires within 60 seconds of its oldest mailbox read.
Dispatch requires at least 30 seconds remaining for the intent checkpoint and
draft creation; the final freshness gate requires 10 seconds before recording
the durable send-call checkpoint. An expired or short window aborts before that
boundary, records `send-aborted`, and cleans up only the unchanged coordinator
draft using durable not-sent evidence. The row remains retryable.

Mail delivery restores the immutable send journal before doing mailbox work.
A receipt inventory, download, timeout, network, rate-limit, server or local I/O
failure stops delivery for that tick. It does not create a quarantine or infer
`not-sent`; the next tick retries the read. A malformed receipt, missing task,
changed review/packet or conflicting reservation creates a quarantine and retains
the original Release asset. While any quarantine is active, reconciliation can
verify a matching Sent message but cannot infer `not-sent`. An identified
quarantine blocks only that task's mailbox writes; an unidentified quarantine
blocks every send and owner-draft write. Other identified tasks can still send.
Quarantines record `validated`: only bytes that passed immutable-name and exact
byte validation may supply a task identity. A parseable task ID in rejected
bytes, or an older marker without validation evidence, remains unidentified.

Every tick retries quarantined receipts. Once the bytes verify and replay against
the original task and reservation, the coordinator removes that quarantine,
restores the task's prior state when its last quarantine clears, and retains a
`send-journal-resolved:` record with the asset identity and replay reason. A
send-call receipt remains a permanent barrier against another submission even
when Sent Items has no visible copy.

For a quarantined asset that was deleted or is permanently unreadable, stage a
signed operator retirement without downloading that asset:

```sh
python3 -m managed.control send-journal-resolve \
  --quarantine 'send-journal-quarantine:<identity-hash>' \
  --task 'synthetic-task-id' \
  --reason 'Synthetic investigation: original asset deleted; retire the affected letter'
```

Use the exact active quarantine key from `pipeline_state`. Investigate the
original Release asset identity, task/attempt handles and reservations first;
include the evidence references and the reason the bytes cannot be recovered in
`--reason`. An identified receipt must retain its original task, even if that
task has been deleted from the current ledger. This operation never retries mail.

For an **unidentified** receipt, use the explicit conservative scope:

```sh
python3 -m managed.control send-journal-resolve \
  --quarantine 'send-journal-quarantine:<identity-hash>' \
  --all-mail-tasks \
  --reason 'Synthetic investigation: permanently unreadable receipt; retire every possible mail task in this snapshot'
```

This retires every first-contact/reply task in the current snapshot, plus orphaned
queue, attempt and reservation identities. Review this consequence before staging.
The command signs a schema-2 record containing the exact quarantine hash and the
sorted affected task IDs, then uploads an immutable `journal-resolution-` request.
The serialized coordinator verifies the HMAC signature, asset identity, quarantine
binding and complete current scope. If the unidentified scope changes before
ingestion, the request is refused; inspect the new snapshot and stage a new record.
A forged record, omitted task, stale quarantine or changed task identity is refused.
Previously staged schema-1 identified retirements remain supported.

Retirement moves the full quarantine entry to `send-journal-resolved:`, retaining
its original asset metadata, task identity (including null), operator signature,
reason, affected identities and resolution time. It retains any surviving Release
asset and never marks it as replayed, ingested or eligible for pruning. The
coordinator does not need the missing bytes. Every affected task is held with
`hold_kind: send-journal-retired`; the permanent identity barrier also protects
missing tasks if reintroduced, or existing tasks if re-routed. Other quarantines
keep their independent barriers. Replaying the same signed record is idempotent.
Unrelated tasks may resume after retirement; no affected task gains permission
to send or infer an original attempt was not sent.

The five-second receipt I/O budget is reserved before recording the send-call
boundary. After readback verifies, delivery checks actual authority expiry and
can proceed with the reserved send window. It does not reapply an elapsed I/O
deadline. Bounded deletion of receipts covered by all retained snapshots runs
after delivery, outside the preflight validity window.

The submission limit remains three charged attempts per row. The monotone
`attempts.calls` field identifies every intent, including pre-send aborts; it is
not the usage counter. Rust derives usage from the recorded attempt history.
An attempt is free only when its own ordered evidence includes `send-aborted`
with no draft ID, `not-sent`, and `draft-cleaned` for that call number, with no
draft ID or send-call evidence in that attempt. Missing or uncertain evidence
remains charged. A created draft remains charged after cleanup, and any durable
send-call receipt permanently prevents another submission. Existing rows
refused solely because of clean aborts recover from their history automatically.

Three clean aborts within a rolling 24-hour window defer new attempts until
the oldest of those three leaves the window. The queue records
`clean-abort-backoff` with its reason and `retry_at`, once per deadline. Backoff
and charged-budget refusals precede preflight and mailbox writes for an
already-cleaned unsent row and exclude it from the optional delivery backlog
reserve. The final read-only original-attempt Sent observation remains eligible
to establish a matching prior send. These refusals retain the original
attempt, reservations and review; uncertain sends continue through read-only
reconciliation. Receipt call numbers may exceed three because they identify
intents, while the separate charged budget still bounds actual submissions.

Delivery evaluates mailbox-free owner, workflow, exact review, route and policy
refusal gates before preflight and mailbox writes. Deterministically blocked
rows keep their state and record `delivery_blocker`
with task revision, packet hash, workflow, review, latest saved mailbox
observation, decisions/refusals tables and contact ownership. Existing automatic
attempts and saved drafts keep their original handles while gated. The recheck ledger
backs off eligibility checks for six hours, or until that binding changes.
After all sendable work, blocked original attempts enter a read-only Sent batch,
and saved owner drafts retain their independent owner-sent recheck. A match
records verified send evidence; these observations never send, save, revise or
delete mail. Unattempted blocked rows need no mailbox reads. A current-conversation
table-3 refusal retains its existing permanent `held` / `delivery-terminal`
outcome for automatic letters and unattempted owner drafts. Clearing the refusal
does not release that letter without review. Other changed eligibility bindings
can recheck immediately. Existing
stale-draft conflict observations retain their separate read-only recovery path:
those observations are required before a reviewer can rebind the workflow. They
never authorize mail; the current gates still precede any subsequent write.

For automatic replies, the most recently added reply task for each normalized
Internet Message-ID owns the decision, even before its conversation is known.
Delivery checks the effective `latest_inbound_message_id`. A `no-reply`
decision can clear the block only in the matching conversation, after routing
to `no-reply` with that outcome and a current PASS bound to the exact result
and workflow. An `approved` task still has to pass routing.

Both staging commands can reopen work before Graph hydration.

- `stage-inbound` immediately claims the selected Internet Message-ID in
  `thread_ref.internetMessageIds`, including while queued or held.
- `stage-thread` also claims its recorded IDs, but `last_in` and `last_out`
  can predate the new message or contain only local ROWIDs. While a reply task
  with a `thread_record` is unfinished and lacks an effective Graph `thread_id`,
  delivery ignores `no-reply` coverage for the frozen correspondent,
  co-correspondents and `mail_match.emails`. This includes `credit-wait`.
  The registry ID in `thread_ref.thread_id` does not establish a Graph
  conversation. If the record has no usable addresses, this safeguard applies
  to automatic replies with the same task owner.

Unfinished tasks retain their original `thread_ref.internetMessageIds`.
If either selection fails before hydration, its explicit IDs still take
precedence over older decisions until newer work claims them. A failed
`stage-thread` selection also protects its participants while it is the newest
reply for that owner and registry thread, even with only a ROWID. A later
reply for the same owner and registry thread replaces that failed selection.
Delivery matches the frozen `thread_ref.thread_id`, falling back to
`thread_record.id`. A different record for the same owner or a different
owner on that record cannot lift the hold. Hydration ends the participant
safeguard for that task. A later actual Sent message still provides
independent coverage.

The same decision covers earlier incoming messages in that conversation
when the reviewed thread snapshot contains both them and the selected inbound.
Their receipt times must be no later than the selected inbound's receipt time.
The live Inbox must confirm the receipt time and any sender recorded in the
snapshot. Every unfinished task claiming that ID must predate the reviewed
task and satisfy `newer_reply(reviewed, claimant)`. This requires a strictly
later source message in the same conversation. A claimant in `awaiting-user`,
`decision-recorded` or `owner-draft` still excludes its message, even if it
entered that state after the newer task routed to `no-reply`. The owner’s
question, recorded answer or draft needs its own resolution.

For example, a second inbound can put the first automatic reply on a terminal
hold. A reviewed `no-reply` for the second inbound can then cover both messages
without changing the first task. The same applies while the earlier task is
queued or running. A later restage, a claimant in another conversation, or
tied or missing source times still block that extension. Messages absent from
the snapshot or without a usable Internet Message-ID still need separate coverage.

When a historical selection or a restage prevents that release, the
cross-conversation hold names the claiming task ID. Inspect that task's
selection and resolution state. The diagnostic omits addresses, message IDs
and message content.

If the owner answers a question about the first message after the second
has routed to `no-reply`, the new `user-answer` task claims the first message.
Delivery holds its reply as stale (`delivery-terminal`) because the second
message has already arrived. The continuation keeps its claim even while
held, so the automatic letter in the other conversation can stay held too.

Restage only if the cross-conversation hold names the unsent `user-answer`
continuation and delivery has placed the continuation itself in `held` with
`hold_kind: delivery-terminal`. Do not restage while the continuation is
`awaiting-review` or otherwise eligible to proceed. Restaging would supersede
that work.

Once you confirm both holds, restage the **latest incoming
message in the continuation’s conversation**. Use its Internet Message-ID,
the registered owner ID and instructions specific to the held task to avoid
replaying a previous request.

```sh
python3.12 -m managed.control stage-inbound --message-id "$LATEST_MESSAGE_ID" \
  --owner "$OWNER" --instructions "Consider the recorded owner answer from $HELD_TASK."
```

For this manual `stage-inbound` recovery, when the coordinator confirms a
strictly later incoming message, it transfers only the answers in
`inputs.user_answers`.
Answers stored only in `data.carried_user_answers` do not transfer. Before
relying on the transfer, confirm that all answers are in the held
continuation’s `inputs.user_answers`. Re-submit any missing answers through
the `decide` step when the new task is `awaiting-user`.

After hydration, verify that the original continuation is
`superseded`, its `superseded_by` names the new task and the new request
contains the recorded `inputs.user_answers`. If any check fails, leave the
hold in place and inspect the conversation and dates. Review the new result
with those answers. Staging alone does not release the other letter. A fresh
`no-reply` decision covering both messages or later Sent evidence can clear
the block at the next due delivery recheck.

When saving an unsaved owner reply, a newer message in another conversation is
covered by our saved reply draft in that conversation, created strictly after
the message and addressed to that recipient. Drafts metadata qualifies only
when the draft matches a ledger draft-receipt id or carries our
`X-Outreach-Attempt` header. A draft written by hand does not qualify. Ledger
receipt evidence must match the saved packet hash and conversation. For both
receipt and header evidence, delivery reads that message id from Graph and confirms `isDraft: true` and the
actual Drafts folder id. Deleted, sent or moved drafts do not cover anything.
Creation time comes from Graph, or the receipt's own creation/sent time when
Graph omits it. Receipt observation time (`at`) and intent time never establish
coverage. An unsaved intent, a different conversation or an older/equal creation
time does not count. A later Sent message still covers either route.
Same-conversation freshness and refusal checks apply to every
letter. Delivery checks reply-all for ordinary replies and the planned To and Cc
for converted paper-held replies.

On an enabled, unpaused delivery pass, an automatic or owner reply held with
`hold_kind: delivery-terminal` solely for a newer inbound in another
conversation can re-enter delivery without another review when its PASS still
binds the exact result and current workflow. This includes the original
`from …` holds and the `claimed by task …` holds.
This recovery requires no saved draft, draft intent, revision, stale-draft
conflict, send receipt or automatic attempt. A held row is excluded if another
non-terminal reply targets the same conversation, any later-created reply targets
it in any state, or any task names it as its `automation_parent`. Production
restaged replies name the triage task as their parent, and the recorded restage
decision names the new continuation. The later reply excludes the older letter;
a held continuation with no later reply remains eligible under the other
recovery gates.
Read-only preflight must succeed
before releasing the hold. Uncertain evidence leaves it unchanged. A confirmed
change of claimant updates the hold reason and restarts the recheck interval.
The full current delivery gates and fresh preflight still precede sending or saving.
This applies to historical held rows as well as newly held letters. Recovery
runs after ordinary send/save work and blocked-row observations. At most four
due rows are inspected per tick, with a durable recheck interval keyed
by task id, revision and hold reason. New holds install a 30-minute delay immediately;
unchanged holds double that interval on each check up to 24 hours. A changed
binding starts again at 30 minutes. The schedule is removed when the row leaves `held`;
unchanged rows that are not due cause no recovery Graph reads. A successful
check restores the reviewed route, `awaiting-mailbox` for automatic replies or
`owner-draft` for owner replies. A later ordinary delivery pass repeats all
gates before submitting the letter or saving it to Drafts for the owner.
Other terminal holds retain their existing recovery rules.

Each due recovery row costs at most one ordinary read-only preflight: owner
verification (cached), the current conversation, and per-recipient Inbox/Sent/
Drafts history. These listings retain their existing pagination and fallback
costs, so four rows is a preflight bound, not a bound of four HTTP requests.
Receipt and header coverage add one message-id read per candidate, shared with the
Mathesis check within that preflight, with a maximum of eight distinct message
reads per preflight (32 across the four recovery rows), plus a cached Drafts
folder-id lookup. Reaching that receipt bound leaves the hold in place.
The Mathesis introduction check also reads receipt-backed saved owner drafts
to the recipient, including first-contact drafts, so two saved drafts cannot
both introduce Mathesis. An unsent draft containing the paragraph blocks saving
with `Another saved owner draft contains the Mathesis paragraph …` and the ordinary
owner-draft backoff; editing or deleting that paragraph permits a later retry.
Sent introduction evidence keeps the existing terminal hold and takes priority
over unsent draft evidence. First-contact receipts are carried as introduction
evidence only; cross-conversation reply coverage still requires a reply. Receipt
context is selected in SQLite and projected to identities, recipients, hashes
and creation times before native serialization; unrelated ledger data is absent.

Before deployment, count persistent `stage-thread` holds on a checkpointed,
standalone copy of the private ledger. From the engine root, set `SNAPSHOT`
to the copy’s path and run

```sh
(cd rust && cargo build --locked --release --bin outreach-creation-recovery)
python3.12 -m managed.control no-reply-restages --ledger "$SNAPSHOT"
```

The Rust reader opens SQLite read-only and immutable. It rejects copies with
`-wal` or `-journal` sidecars. Use a consistent backup and leave live files
in place. The command needs no private configuration, performs no network
calls and writes only to stdout. Keep the output private.

Each entry in `rows` identifies an `owner` and `registry_thread` with at least
one unresolved selection. All three counts require a frozen `thread_record` and
no effective Graph `thread_id`.

- `newest_failed` counts a failed selection only if it is the last reply
  inserted for that pair. A later resolved or terminal reply for the pair
  replaces it. Update time and inherited queue priority do not affect the order.
- `held` counts every unresolved held selection, including older ones.
- `other_open` counts every other unfinished selection, including older ones
  in states such as `credit-wait`, `queued`, `running` or `awaiting-review`.

These counts measure the participant safeguard. They exclude ordinary mailbox
intake and `stage-inbound` claims on specific message IDs. The command reports
`coverage_checked: false` because live Inbox and Sent evidence still determines
which letters would be held.

List historical rows that pass the recovery policy with the read-only
inspection command

```sh
python3.12 -m managed.control owner-draft-recovery
```

The output reports `paused` and `reply_enabled`, and contains task ids, revisions,
policy eligibility, quarantine flags, due flags and next-check times, including
candidates while paused or disabled. `recoverable_now` requires enabled, unpaused,
eligible, due, non-quarantined evidence; live mailbox coverage is still unchecked. It
does not alter tasks, recheck schedules or the remote ledger, and performs no
Graph reads or mailbox writes. `coverage_checked: false` explicitly identifies
the remaining fresh mailbox gate. Show this candidate inventory to the user
before deployment; listing a row does not release its hold or approve a send.

Eligible owner drafts still save first. Within each delivery group, new first
contacts precede replies and original-attempt readbacks; saved thread/history
size orders otherwise comparable rows, followed by deferred-first rotation.
The shared original-attempt Sent readback runs after cheap new sends and before
the rows that need it, using only attempts present at tick entry. Each original
lookup logs `delivery-row <task-id> readback <seconds>s`, including failures,
without recipient names or addresses. Batch rows include the shared scan duration;
those row durations overlap and must not be summed as total tick time.

Each send retains its own preflight. Once the durable base and capacity have
been admitted, a row with less than 30 seconds of validity gets one fresh
preflight if the tick still admits work. An expired first preflight uses that
same single retry. Shared Inbox/Sent observations older than the dispatch margin
are discarded and read again; their timestamps are never extended. A failed or
still-short refresh aborts the row. No refresh occurs after send intent or a
send-call boundary. Capacity remains required before intent, unread receipt
barriers still prohibit not-sent inference, and a verified send-call receipt
leaves only actual authority expiry before submission.

Private log timing lines `delivery-policy-snapshot`, `delivery-preflight-mailbox`,
`delivery-draft-create`, `delivery-send-call` and `delivery-sent-readback` contain
only elapsed seconds and unit counts, including failed stages. Complete
Inbox/Sent history folder fallback scans are shared across recipients within
the tick. Drafts conflict checks and each first-contact creation read the complete
Drafts folder immediately without using the shared history cache. Drafts history
does not set the validity window of a preflight that uses Inbox/Sent evidence.
Uncapped searches remain fresh on every call. Shared observations expire after
60 seconds; a second preflight reuses them only with the dispatch margin and
otherwise reads them again. Confirmed local
draft/send writes update these snapshots, and each send retains its own
preflight, policy and original attempt. Sent readback always uses its original
handle and reads Graph again.

Advance-stage readers reuse a snapshot until a task-table write or a write
through another SQLite connection invalidates it. Process-local SQLite TEMP
triggers track direct task writes; a Python connection epoch invalidates
snapshots on rollbacks and failed statements, including savepoint reuse,
without changing the persisted ledger format. Empty Mathesis passes inspect
delivery fields before loading the full ledger; unfinished legacy migration and uncertain delivery handles
still follow their original recovery paths.

For failed CMA responses, `insufficient_credits` waits for the billing probe.
`upstream_rate_limited`, `upstream_unavailable` and `upstream_timeout` retry
the saved prompt on the same live Agent with rate-limit backoff. Oversized
requests (including HTTP 413) and full conversation histories
(`agent_log_capacity_exceeded`) require local takeover with the context intact.
Older `agent_turn_failed` messages still receive the specific billing,
backoff, size and transport checks.

For `runtime_lost`, `provider_turn_failed`, `agent_turn_no_progress` and otherwise unclassified
`agent_turn_failed` responses, the coordinator checkpoints a continuation on
the original Agent and conversation. For `runtime_lost`, it reads the original
Agent once when admission is due, allowing at most 30 seconds within the
remaining tick. A paused or ready Agent can continue. A stopped, deleted or
failed Agent requires local takeover. Other states defer admission. A continuation
POST returning HTTP 409 with `agent_command_not_admissible` also requires
immediate local takeover, without the pool conflict wait.

The coordinator waits 2 minutes before the first continuation and 10 minutes
before subsequent ones, then admits each on an eligible tick with its saved
idempotency key. Set `recovery.turn_continue_max_attempts` to change the default
of two per execution (zero disables continuations). Logs show
`turn-continue <task> n=<k>` and, at the limit, `turn-continue-exhausted <task>`
with the task failed for `rewrite-task`. Previously failed rows with the new
CMA codes remain failed until an operator requeues them. After checking for earlier effects, use
`python3 -m managed.control requeue-failed --task job-a --task job-b --reason "Reconciled prior work"`
to request fresh executions. A batch stages a separately signed request for
each failed task in one snapshot. Only a single target can fall back from the
committed snapshot to the newest ledger. The batch reports `staged` receipts,
`skipped` tasks with snapshot reasons and `failed` uploads with exception
class names. It continues after upload errors and exits nonzero after printing
the JSON if any upload failed or no request was staged. Check the receipts
and reconcile uncertain uploads before retrying.

After fixing access to the pinned sources, retry a local or remote staging hold with

```sh
python3 -m managed.control requeue-held-staging --task shortnote-invented-id \
  --reason "Restored access to the pinned source files."
```

The command stages a signed request for one `held` task. Its result must have
outcome `hold` and a report or headline beginning exactly `Source staging incomplete`.
The writer rechecks the request hash, ledger revision, result and current line
head. It refuses other holds, including family holds and reviewer HOLDs.
The old execution moves to `execution_history`. The same task returns to
`queued` with its original pins, `note_round` and `review_revisions`, even at
`automation.max_revisions`. Only the ledger row version advances. Replaying
the same signed request has no effect. A later staging hold needs a fresh request.

Use `shortnote-reopen` to return a PASSed short note for revision or to grant
one more revision after a BOUNCE exhausts the automatic review budget.

```sh
python3 -m managed.control shortnote-reopen --task shortnote-invented-id \
  --reason "Credit the cited lemma at its first use and fix the abstract."
```

Supply a nonblank reason of at most 300 characters. The command signs the task
ID, request hash, current task revision, result hash and verbatim reason. Its
JSON receipt includes `writer_reason`, the exact text the writer will receive
in `inputs.review_feedback.reason`. The coordinator rejects an invalid signature,
a missing result or a change to the bound task, revision, request or result.
Replaying an accepted request has no effect.

**Exhausted BOUNCE.** Target the `bounced` short note with a BOUNCE review at
the head of its result line. The budget is exhausted when
`inputs.review_revisions + 1 > automation.max_revisions`. If present,
`data.thread_inputs.review_revisions` overrides the request's count.
With a configured limit of 3, a note whose `review_revisions` is 3 qualifies
and a note whose `review_revisions` is 2 continues automatically.

Staging reads the local `automation.max_revisions`. Ingestion uses the
coordinator's setting and rejects the request if a mismatch leaves automatic
revisions available. Both checks require an explicit integer limit from 1 to 10.

The coordinator also rejects a bounced note if any of the following apply.

- It was already reopened, has a continuation or successor, or a later short
  note shares a problem or result ID.
- It has a note chain, Mathesis delivery evidence or a linked Mathesis task,
  even one that is still queued.
- It has a publication checkpoint, request, receipt, public record or DOI,
  or a publication selection matches any of its artifact SHA-256 hashes,
  even without a DOI.
- It has a draft intent, draft receipt, draft revision intent or sent receipt,
  or its task ID appears in a mail attempt, queue item or send journal.
- A reply or first-contact letter links to the note through a reference,
  selected input or matching attachment, even if the letter is unsent.

The coordinator keeps the BOUNCE, reviewer and original reason in
`data.review`. It removes the review signature from that amended copy and
sets `signed_review_hash` to the ID of the original signed review in
`control_events`. It records the signed reopen event digest in
`operator_reopen` and the verbatim instruction in `operator_reason`.

Start each numbered operator item on its own line. Indentation is allowed.
On both reopen paths, staging and ingestion reject an inline number followed by a period
and whitespace or the end of the reason. This includes a request ending in
“Check Lemma 4.” Write “Check Lemma 4 again” or “See item 1 above” to keep
mathematical references intact. A label such as “Lemma 2.1” can stay inline.

For an exhausted BOUNCE, the writer sees `Operator request` first, then
`Review` and the original review text verbatim. Operator items are numbered
consecutively after the highest number the review counts, including inline
references such as “Lemma 12.” followed by whitespace. If the review ends
in “see Section 2.” with no trailing whitespace, the digest ignores that 2.
The digest counts adjacent labels, including one that follows 'N.' and a line break.
Numbering starts at 1 if the review counts no items. An unnumbered request
becomes one item. Each item needs its own `feedback N` self-audit entry.

The next eligible automation tick queues one continuation with purpose
`revision` and increments the counter without resetting it. The limit applies
only to bounces. If the revision passes review with questions, recording the
answers queues a `user-answer` continuation on the next eligible tick and
leaves the counter unchanged. A further BOUNCE stops again. To grant another
round, sign a new request for the newly bounced task.

**PASS before handoff.** The coordinator checks that the note is still the
PASSed, handoff-ready head and that no Mathesis submission, publication
request, DOI, or sent letter locks that version. Reconcile an outstanding
mail attempt or saved owner draft before reopening. If a linked Mathesis task
has a live or unretired execution, the coordinator retries the request each
tick without counting it as a rejection.

A successful reopen records an operator BOUNCE, queues one revision through
the regular continuation path, and supersedes only linked Mathesis tasks
that are queued and unstarted or have fully retired execution. The replacement
PASS can derive a fresh handoff and grouped first contact. A letter pinned
to the old version remains blocked until it is restaged with the new PASS.
Mail delivery, owner draft creation and draft replacement also check the
SHA-256 of each attachment against reopened versions. A matching attachment
requires an approved, handoff-ready or verified short note containing those
same bytes with a PASS bound to its current result. This permits unchanged
artifacts in a revised PASSed note or shared artifacts in another PASSed note.

To keep slow finished-Agent cleanup from consuming admission capacity, configure
`"advance": {"retire_budget_fraction": 0.5}` in the private data config. An empty
`advance` object uses the same 0.5 default; omitting the section retains the legacy
advance order and cleanup budget. The fraction must be a finite number greater
than zero and at most one. No private configuration is changed by the engine.

With this option, saved live observations, result collection and slot-holding
work that still needs its Agent keep first priority. Enabled queued tasks in
groups with verified free pool slots get an admission pass before saved
bookkeeping and cleanup deferrals. Fresh cleanup-only rows in free groups follow
the existing result collection/retry pass. Live slot references and the reserved
review slot count toward capacity. Full groups retain their saved order and
slot-releasing retirements before their own admission pass;
unobserved capacity does not establish a free slot. All ordinary admission gates
still apply, including the global active limit, owner exclusions and saved retry
delays. Historical executions remain last unless they have a saved deferral.
Confirmed Agent deletion removes settled rows from advance before they consume a
unit, while retaining unfinished owned-Sandbox cleanup, historical Agent cleanup
and local hold/repin checks. A saved retirement that releases a slot retries queued
work in that group before the next retirement checks its budget allowance.

The retirement allowance is the configured fraction of the advance window
remaining at stage entry, after other phases' reserves. Current-task and historical
retirements share accumulated elapsed time, including unsuccessful calls. While
enabled queued work has free admission capacity, reaching that allowance defers
further retirements through the existing advance pending list. A budget deferral
does not consume cleanup attempts, history slots or transport retries, and does
not set recheck backoff or tick exhaustion. The check is cooperative: an admitted
CMA request completes even if it crosses the allowance. When no queued work can
use a verified free slot, cleanup may use the remaining tick budget.

Build the current native recovery policy first with
`cargo build --locked --release --manifest-path rust/Cargo.toml --bin outreach-creation-recovery`.
The note-queue adapter requires this binary and has no Python policy fallback.
Successful empty inventory observations wait for their original creation and
inventory grace periods independently of the six failed-read attempt budget.
Mature empty observations admit another reconciliation pass; the existing final
inventories, exact metadata/files and single replacement-creation marker still
control any deposit. Read errors and ambiguous/identity/verification failures
retain their original backoff and stopping rules. No checkpoint reset is needed.

For authorized local inspection, run `python3 -m managed.control status`,
`python3 -m managed.control work`, or `python3 -m managed.control reviews`
with the configured private data checkout and an authenticated GitHub CLI.

## Upstream short-note reconciliation

The timed `pipeline-notes` lane derives first contacts and Mathesis handoffs
from source-linked scenario 3 notes in `approved`, `handoff-ready` or `verified`
state with a PASS, a completed result and an eligible final round. With
`firstcontact` enabled, the first turn goes to a note with a reachable
recipient and either no prior letter or only held or superseded per-person
letters. The lane alternates these notes with the remaining notes, including
those without recipients, so Mathesis and legacy letter reconciliation keep
moving. Each group visits deferred notes in saved order. The next tick resumes
with the first deferred group, even when only one note fit in the last tick.
Source and recipient checks still apply before creation.

From the engine root, inspect a standalone SQLite snapshot of the private ledger.
As with the Rust snapshot reader, a `-wal` or `-journal` file makes the
snapshot ineligible. Use a consistent backup and leave live files in place.
The command requires the release helper built from this checkout.

```sh
cargo build --manifest-path rust/Cargo.toml --locked --release --bin outreach-creation-recovery
python3.12 -m managed.control source-reconciliation --dry-run --ledger "$SNAPSHOT"
```

The command opens SQLite read-only, skips migrations and uses the identities
last observed in `pipeline_sources` and the ledger's cached coverage. It prints
one JSON object of counts. It makes no network requests and needs no private
configuration. The counts describe candidates across the snapshot. The live
tick also checks current resolution, pause and kind flags, coverage readiness,
workflow availability and tick budgets.

| Count | Meaning |
| --- | --- |
| `supersede_queued`, `supersede_held` | Unstarted predecessor rows, including duplicate drafts at the current identity |
| `protected_notes` | Other non-superseded rows left in place because of state, evidence or lineage |
| `stage_current`, `relink_current` | Affected results needing a new draft or a pointer to existing work |
| `workflow_changed_eligible` | Exact workflow holds eligible for a fresh request |
| `workflow_changed_superseded` | Exact holds retiring in source reconciliation or covered by later work |
| `workflow_changed_superseded_by_newer` | Subset of those supersessions handled by the bounded workflow pass |
| `workflow_changed_retained` | Exact holds left in place |
| `workflow_changed_retained_reasons` | Counts by the first reason that prevents repair, omitting zeroes |

Eligible, superseded and retained sum to the number of exact workflow holds.
The reason counts sum to retained. Only the source reconciliation edits
contribute to `supersede_held`. No task IDs, owners, result IDs, free text or
exception messages appear in the counts.

| Retained reason | Evidence |
| --- | --- |
| `delivery-evidence` | Delivery item, attempt, receipt or publication state |
| `result-or-review` | A result or review field, even if empty |
| `started` | Prompt, creation or execution handle, or uncertain intent |
| `execution-evidence` | Execution history or other data beyond the permitted preflight fields |
| `task-history` | Earlier events show work beyond a queue or preflight hold |
| `parent-state` | Missing, unregistered, changed or ineligible parent or a pending continuation |
| `lineage` | Other linked or revision work requiring a separate decision |
| `source-missing`, `source-changed` | Absent or different upstream identity |
| `kind-not-eligible` | Unsupported kind or incompatible pipeline scenario |

The hourly sync deduplicates resolution markers by declaration GID. The digest
sorts the GIDs and omits the snapshot commit. A first-parent comparison of
public Blueprint markers from 1 to 16 December 2026 found one result growing
from 1 to 31 GIDs through 29 additions and one replacement. These changes
affect the declared proofs. Keep the complete GIDs, repository, resolution
kind and result ID in the digest. Stripping path components could hide a
change of declaration.

Previously each change cleared the source pointer and left older drafts
pending. The writer now reconciles linked sources too. It reuses the current
task or stages a draft within the existing creation budget. In one transaction
it sets the pointer and records `superseded`, a fixed reason and `successor`
on the obsolete queued and held drafts. If the identity returns, a previously
superseded request stays closed. Execution evidence, registered continuations,
reviewed work and delivery records stay with the original tasks.

Each tick can repair up to eight source links or predecessor rows. A changed
pointer and each retired draft count separately. The next tick replans any
remaining rows against the committed successor. New requests still use the
creation budget. The `source-reconciliation` log reports remaining edits as
`deferred` and records whose identity or pointer moved as `skipped-stale`.
The writer checks the pointer before changing any task in that transaction.
When a result leaves the resolved set, an independent queued draft can still
retire under a reviewed covering note. No replacement draft is staged for it.

Historically only replies and research resumed an exact `WORKFLOW_CHANGED`
hold unless the hash disagreed with the task's own pinned bytes. A valid
older pin can still be stale today. The standalone snapshot needs no current
workflow checkout to classify a hold. The writer obtains the fresh binding
when repinning. The ordinary admission and review gates still apply.

For replies and research, a matching `items.id` or `attempts.item` keeps the
workflow hold in place as `delivery-evidence`, even if the task has no receipt.
Reconcile delivery using the original item and attempt handles before deciding
whether further work is needed. A failed native hold check leaves affected
holds unchanged and increments `workflow-plan-unavailable` in `admission-skips`.

An unstarted Mathesis or short-note hold can close when a later live task of
the same kind and owner covers the same unambiguous result. The comparison
uses ledger insertion order, including a repin that inherited an older queue
position. A shared contact alone, conflicting IDs, a stale pipeline identity,
or a held, failed or superseded sibling cannot establish continuation.
The writer rechecks the evidence inside the transaction, records
`Superseded by newer work for the same owner and result` and `successor`,
and moves any remaining source pointer. The bounded pass makes no new
request for that hold. Other eligible holds get a fresh immutable request.
Registered uplift children require their exact completed parent. Explicit
note sources require an exact reviewed result.

## Local runs and remote Codex

Use a private workspace for `local-runs/<task-id>/`. Keep the operator's
existing data checkout, Release access and review key on the local machine.
Build the native helpers from the engine repository root.

```sh
cargo build --manifest-path rust/Cargo.toml --locked --release \
  --bin outreach-creation-recovery --bin outreach-local-run
python3 -m managed.local_run list --kinds shortnote,mathesis,firstcontact
python3 -m managed.local_run run --task "$TASK" --workspace "$WORKSPACE"
```

With no remote service or principal configured, Codex runs locally. To move
only the main Codex invocation to an authorized remote machine, supply both.
The operator still restores a read-only snapshot, prepares the context,
checks outputs, performs any letter polish, preserves Release artifacts and
signs and stages the same `local-result` request. Only the coordinator can
admit it. The usual `--task` batching, `--parallel`, revision checks and
explicit `--takeover` for eligible failed rows still apply.
Reply and firstcontact polishing still runs Codex on the local machine,
even with remote execution. Install Codex locally for these tasks.

```sh
python3 -m managed.local_run run --task "$TASK" --workspace "$WORKSPACE" \
  --remote-service "$SERVICE" --remote-principal "$PRINCIPAL" \
  --remote-reasoning-effort high --timeout-seconds 10800

python3 -m managed.local_run pool --kinds shortnote,mathesis,firstcontact \
  --workspace "$WORKSPACE" --remote-service "$SERVICE" \
  --remote-principal "$PRINCIPAL" --min-parallel 5 --max-parallel 16 \
  --min-free-percent 35
```

Flags override environment defaults. Quote a literal `'~/...'` root for
expansion on the remote machine.

| Option | Environment | Default |
| --- | --- | --- |
| `--remote-service` | `OUTREACH_REMOTE_SERVICE` | Unset |
| `--remote-principal` | `OUTREACH_REMOTE_PRINCIPAL` | Unset |
| `--remote-root` | `OUTREACH_REMOTE_ROOT` | `~/outreach-runs` |
| `--remote-reasoning-effort` | `OUTREACH_REMOTE_REASONING_EFFORT` | `high` |
| `--remote-github-connection` | `OUTREACH_REMOTE_GITHUB_CONNECTION` | Configured GitHub service or CMA default |
| `--remote-poll-seconds` | `OUTREACH_REMOTE_POLL_SECONDS` | 30 for status and scheduling |
| `--remote-min-interval-ms` | `OUTREACH_REMOTE_MIN_INTERVAL_MS` | 500 between pool NyxID exec calls |
| `--remote-cleanup-seconds` | `OUTREACH_REMOTE_CLEANUP_SECONDS` | 600 per pending reservation in a pool session |
| `--timeout-seconds` | `OUTREACH_CODEX_TIMEOUT_SECONDS` | 10,800 seconds remotely, unlimited locally, independent of letter polish |

The operator needs a logged-in NyxID CLI. The remote account needs Codex,
Node and `nyxid` on its login PATH, NyxID access to the selected GitHub connection,
`/bin/zsh`, `nohup`, Perl with POSIX, `ps`, `tar`, `shasum`, `base64`,
`head` and `tail`. Before creating a reservation the executor checks for
`nyxid` and its state directory in the remote login shell and tests Perl's
`pack("H*", ...)` in the shell that decodes uploads. A missing prerequisite
fails the run locally. The check makes no GitHub request and shares the
reservation call.

Remote Codex keeps the `workspace-write` sandbox with network access.
Its only added writable root is the remote account's `$HOME/.nyxid`, or
`$HOME/.nyxid/profiles/$NYXID_PROFILE` when a profile is selected. NyxID
needs this directory to open `.refresh.lock` and refresh its credentials.
Same-machine tasks with a pinned `policy_revision` also use NyxID for
GitHub reads and get the corresponding local directory. Tasks using the
local `gh` preamble and the separate letter polish get no additional root.

Before either same-machine or remote Codex starts, `outreach-local-run`
uses the operator's authenticated `gh` session to fetch selected private
Release files. It checks `request.inputs`, `thread_inputs`, `mailbox_history`,
`sibling_inventory` and `prompt_offload`, including references inside verified
JSON offloads. It verifies the exact byte count and SHA-256 before installing
each file at `assets/<tag>/<name>` in the Codex run directory. Same-machine
runs write directly under `local-runs/<task-id>/` and can reuse a file after
rechecking it. Remote runs transfer the bytes over the exec channel and
verify them again on the worker. A configured `--timeout-seconds` includes
staging time. With no timeout configured, same-machine staging has a
10,800-second limit and local Codex has no time limit.

Same-machine runs pre-stage all selected Release files up to a safety ceiling
of 1 GiB per task. Remote runs keep an 8 MiB budget per task for transfers
over the exec channel. The separate CMA inputs bundle still has an 8 MiB
archive limit.

Both run modes count raw file sizes, including JSON offloads and the files
they reference. The helper considers the initial paths in sorted order, then
each newly verified offload's paths in sorted order. Duplicate references
count once. Files that do not fit are left for the agent, and smaller files
can use the remaining space. The worker reports only the number omitted as
`Release inputs over-cap=N`.

A missing selected asset, an unexpected response size or a SHA-256 mismatch
stops launch with `ReleaseInputError` at stage `inputs`. Both modes list
verified files under `PRE-STAGED RELEASE INPUTS` in `prompt.txt`. Codex must
recheck and use those files before trying any Release reads. If a listed
file is missing or invalid at that point, return a
`Source staging incomplete:` hold.

Remote runs and same-machine runs with a pinned `policy_revision` use
sequential NyxID GitHub API reads for pinned commits, trees, Contents, blobs
and unlisted Release inputs, including files that exceeded the remaining
budget. Same-machine runs without that pin use the existing `gh` session
for those reads. For a NyxID asset read, resolve the exact Release asset ID
and use the selected connection and its configured user service ID when present.

```sh
nyxid proxy request "$CONNECTION" "repos/$repo/releases/assets/$asset_id" \
  --via-service "$user_service_id" -H "Accept: application/octet-stream" \
  --stream > "$scratch"
```

Omit `--via-service` and its value if the connection has no selected ID.
An HTTP 302 with no bytes is a failed read. An asset read
without `--stream` is invalid, including for JSON and text. It can alter
binary bytes or append a newline. Verify size and SHA-256 before using the
asset. Never follow a browser download link or forward a credential.

The remote executor uses `nyxid ssh exec <service> --principal <principal> -- <command>`
without forwarded stdin. On 18 December 2026, NyxID accepted a final command
of 8,192 characters and rejected 8,193 with HTTP 400 and code 1008.
The executor counts UTF-8 bytes conservatively, including the `sh -c` wrapper,
shell quoting, ownership checks and `OUTREACH_OK` marker. It checks launch
and cleanup before reserving and checks every command before sending it.
Keep the remote root short if it contains many quotes.

NyxID also rejects case-insensitive substrings anywhere in that command,
including in words, comments, quoted paths and arguments. Spaces match
literally. The patterns observed on 18 December 2026 were `dd if=`, `mkfs`,
`shutdown`, `reboot`, `halt`, `init 0`, `rm -rf /` and `:(){ :|:& };:`.
For example, a task ID containing `xHaLtx` matches `halt`. The executor rejects
blocked IDs, remote roots and launch arguments locally before reservation.
Both modes check every selected Release tag and filename before fetching
any member of a batch, including each batch discovered in a verified JSON
offload. Remote runs check the initial batch before reservation. A match
stops staging with `Release input path contains a blocked pattern`.
The pool reports and skips affected task IDs before probing memory, leaving
other workers running. The server list can grow. Keep `BLOCKED_PATTERNS`
in `local_run/transport.rs` in sync with
confirmed new rules.

Direct remote `run` commands also use the configured minimum interval.
All pool workers, the scheduler's memory probe and recovery workers share
one timing file beside the pool's private cancellation file. The interval
is in milliseconds (1 to 60,000). At the default the pool starts at most
two calls per second, even with ten workers. Each invocation has its own
limit. Increase the interval if other clients also consume the service quota.

Each remote operation, including reservation, launch, status, transfers
and cleanup, allows up to five retries for HTTP 408, 429, 5xx, NyxID rate
limit code 1005, DNS and connection failures, and timeouts. The initial
delay doubles from 0.5 to 8 seconds plus up to 50% jitter. A longer
`Retry-After` (seconds or HTTP date) takes precedence up to one hour.
When it exceeds
the remaining budget the operation returns without another attempt.
The job deadline covers pacing, backoff and calls. An individual NyxID
call has a 60-second limit. Other 4xx responses, blocked commands and
oversize commands fail immediately. Local diagnostics and a final safety
stop remain bounded even when the main job times out.

Before reserving a new run the executor moves any previous
local `deliverables/` to `deliverables.superseded-<token>`. If it cannot
preserve that directory it stops before making a reservation. The executor
reserves `<root>/<task-id>-r<revision>` and a per-task lock under that
root. Before the first reservation call, it atomically saves an owner-only
`remote-reservation.json` under the task's private local directory. It holds
the original random owner, destination and binding digests, revision,
deadline and recovery state. The helper records the PID once known. Keep
this file private. Never recreate it from a remote lock.

The remote executor uploads each selected Release file separately. While a surviving
worker holds the local task lock, a restarted pool leaves the reservation
alone and counts the occupied slot without charging a failure. An eligible
pre-launch restart can reuse a verified file or resume a partial upload
after checking the exact hex prefix by SHA-256. Every append checks its
offset. The worker decodes a temporary file and verifies it before rename.
The executor then sends `binding.json`, `context.json` and `prompt.txt`
in one compressed archive, along with any package repair seed.
Both uploads use two lowercase hex digits per byte and reserve at least
128 bytes of the command limit. An 8 MiB file takes about 2,413 data calls
with a short root and task ID, or about 20 minutes of dispatch slots at
500 ms each. Multiple files add setup, partial chunks and verification calls.
Actual time also depends on latency, shared use and retries.

Each archive part is installed atomically at a fixed-width hex offset. A transient
failure such as HTTP 429, HTTP 503 or a timeout retries only that part,
up to five times with backoff within the run deadline. If the write landed
but the reply was lost, the retry checks the bytes already at that offset.
The remote verifies consecutive offsets, joins the parts in order, decodes
the complete stream and verifies the archive's SHA-256 before extraction.
A detached login shell records the PID and exit status. A lost launch
reply reuses the original launch claim and PID. It cannot start a second
Codex worker.

The operator downloads `result.json`, `deliverables/` when present,
`codex.jsonl` and `codex.stderr.log` in 512 KiB slices using `tail` and `head`,
checks the exact length of each slice (including a short final slice),
verifies SHA-256 locally and rejects links and unexpected paths.
The limits are 256 MiB compressed, 1 GiB
extracted and 20,000 entries. The executor checks the entire archive before
installing any files and installs `result.json` last. A failed Codex exit
returns only logs. Before preserving remote results the operator saves the
normalized result in private `parsed.json`. The `parsed.sha256` digest binds
it to the downloaded result, task binding, session ID and execution context.
If preservation or staging fails, retry in the same run directory. The
executor verifies the digest and reuses the saved result, including the
original decision to apply or skip letter polish and any registry changes.
It rechecks artifacts and stages the signed result under its content hash.
A changed identity stops the retry. A `staged.json` receipt prevents a second
submission for that revision. For older downloads without `parsed.json`, the
first retry normalizes the download and checks any existing digest before
saving the cache. Keep these files, `codex.jsonl`, `context.json` and
`deliverables/` together.

When the coordinator queues an execution restart for a local kind, the executor
can reuse the same task directory after it reconciles any remote reservation.
Under the task lock it checks that the older binding has the same task ID and
request hash and that the ledger archived the previous local session in
`execution_history`. If there is a staging receipt, the executor checks its
digest against the signed result. It moves the receipt, inputs and outputs into
`obsolete-*/`, leaves the attempt records in place and builds the prompt from
the current task and its pinned inputs. The coordinator keeps the history and
`execution_restart` when it admits the new signed result.

To deliberately rerun an unstaged task, stop the pool and remove
`result.json` only after confirming that a new execution is needed. Before
the next remote run, the executor holds the task lock and moves the previous
`parsed.json` and `parsed.sha256` to `parsed.json.superseded-<n>` and
`parsed.sha256.superseded-<n>` with the same unused number. It also moves
any previous `polish/` to `polish.superseded-<n>/` so an earlier letter
cannot replace a new draft. This does not reset attempts or override a
staging receipt.

The coordinator retains `Source staging incomplete:` holds for operator
attention, including verification failures such as a mismatched blob SHA.
Once the original inputs can be verified, use `requeue-held-staging` above.
The [legacy short-note pin repair](#legacy-short-note-source-pins) below
covers one missing-path case. In a split checkout the local pool waits for
the coordinator to replace a queued legacy short-note request before launch.

The pool refreshes its selection when slots open. On the restored snapshot,
`pool` and `list` read task payloads for `queued` and `credit-wait` rows of the
requested kinds. Unstarted tasks and eligible queued restarts of local kinds
can run after the usual legacy pin checks. Without a routing configuration,
`list` shows only tasks that already qualify as unstarted.
`list --failed-local` reads failed rows and checks the suggested exit.
`run` looks up each requested ID and follows registered revision continuations
unless `--takeover` targets the failed task itself. For reservation recovery,
the pool also reads the ID, revision and request hash of every task, including
tasks outside its selection.

Both `pool` and `list`
(including `list --failed-local`) put `reply`, `research` and `firstcontact`
first. Next come `mathesis` and `submission`, followed by every `shortnote`
whose `note_round` is missing or differs from `draft`. Short-note drafts and
all other kinds come last. Each tier sorts by creation time, oldest first,
using `updated` if creation time is missing. Task ID breaks ties.

Use the same workspace and remote root for cooperating executors. Local locks
cover execution through staging. A busy remote reservation cannot be taken over.
Before starting work,
the pool samples `memory_pressure`. Below the free-memory floor it starts
nothing. An unknown reading or a reading exactly at the floor allows refills
up to the minimum. Above the floor it can refill to the minimum, then add
at most one worker per subsequent sample up to the maximum. Falling memory
never stops active work. Each JSON status line reports counts, snapshot
health (`null` when skipped) and the free percentage when sampled.

Failed preparation or execution normally starts a five-minute cooldown for
that task revision. Three ordinary failures stop retries across pool restarts.
The pool records failures in numbered markers under `local-runs/<task-id>/attempts/`.

Before preserving a completed legacy short note, the executor validates its
`metadata.json` from local outputs or a referenced Release with the same
validator used during artifact preservation. This check precedes uploads, so
a metadata error cannot leave other selected files occupying immutable Release
names.

For completed non-draft short notes, the pinned workflow controls the closing
provenance sentence and the pronoun check independently. When the pin allows
two versions, a task artifact ending in `.lean` or nonempty
`formal_declarations` in the note metadata requires the Lean version.
Otherwise either version passes and the reviewer checks the claim. A citation,
link or mention of Lean in prose cannot choose the wording.

The pronoun check reads each item in
`short_note.uplift_round.required_repairs` and
`short_note.reader_acceptance.checklist` separately. It recognizes the
following instructions regardless of capitalization.

- “No gendered pronouns”, “Gendered pronouns are not allowed” and
  “Gendered pronouns are forbidden”. The modifier “third-person” is optional.
- “Avoid gendered pronouns”, “Avoid he or she” and “Avoid writing he or she”.
- “Never”, “do not”, “don't” or “must not” followed by “use”, “write”,
  “call” or “refer”. Examples include “You must not use he or she” and
  “Never refer to an author with a gendered pronoun”.
- “Use surnames, not he or she” and “Use surnames rather than he or she”.

An explicit list must name at least two distinct forms from `he`, `him`,
`his`, `she`, `her` and `hers`. The check keeps examples after `e.g.` and
`i.e.` in the same sentence. “Do not contact the author until he or she
replies” and “Do not reproduce the passage where he thanks his advisor”
leave the check off.

`repair.rs` also leaves the check off for a prohibition naming only one
pronoun (“Never call a cited author he.”), a list interrupted by other words
(“Avoid he for one author and she for another.”), or a bare list without a
prohibition verb (“He, she, his, her.”).

The scanner flags sentence openings such as “His Theorem 3” and “He,
however, …” even after a formula ending in `.`, `!` or `?`. It treats “He
and Littlewood” like “She and Wang” because either can name two authors.
A reviewer must catch a pronoun in that position. The scanner also treats
“He et al.”, “She et al.” and “Her et al.” as author names with or without
the period.

The scanner reports the opening word in “Her proved …” and “He proved the
bound in [3].” as a pronoun. Neither example places a citation next to the
name. Reviewers must check whether the word is the Hmong surname Her or
the surname He.

The scanner skips pronouns in `tabular` cells and in small caps such as
`\textsc{his}`. A stray opening TeX double quote (``` `` ```) can hide
prose through the next closing `''`. Provenance matching reads small caps
and accepts a trailing `\label{...}` after the closing sentence.

When either check applies, the coordinator checks selected TeX and metadata
before uploading any new files, then checks the verified Release bytes. A
resumed collection reuses existing immutable files by checksum. If an earlier
run already uploaded a file that needs a correction, rebuild it under a new
versioned name and update the references, manifest and hashes together.

The coordinator combines these findings in one request to the original
Agent. They share the existing two result repairs with other validation
errors. A third failure leaves the task held for the operator without
spending a review revision. If a shallow checkout lacks the pinned workflow,
the full set of scoped workflow inputs must match the request digest. A
mismatch, invalid clause instruction or incompatible helper needs operator
attention. Collection keeps the completed response and spends no repair turn.

A preserve-stage `InvalidPackage` failure includes a package repair paragraph
in the next attempt's prompt for the same revision. For manuscript findings
the runner reconstructs the instructions from the pin and takes excerpts
only from selected files whose sizes and checksums match the prior result.
For structural errors the paragraph directs Codex to reuse
the completed deliverables, repair the package, use exactly the fields in
`scripts/short_notes/metadata.example.json`, and put additional information in
`evidence.md`. The remote runner cleans up its session after transferring
outputs. On retry it supplies `previous-result.json` and the deliverables
selected by that result, up to 3 MiB total, from a private
`package-repair-r<revision>-<attempt>-<timestamp>/` directory. Uploading a full
3 MiB seed that compresses poorly takes about 584 NyxID exec calls, occupying
at least about five minutes of the shared channel at the default 500 ms
spacing. A larger package or a missing or invalid selected file starts a
fresh execution with the repair paragraph. The direct local runner
can give the original Codex session one repair turn within the remaining
attempt timeout, followed by normal validation. It rebuilds the prompt and
stages the Release inputs using the draft's saved `context.json` before
resuming that session.
The ordinary three-failure limit still applies to pool attempts.

Local Graph access retries transient cache, network and silent sign-in
failures after 2 and 5 seconds. If Graph still returns Keychain status
`-67701` (`errSecInvalidRecord`), pool preparation tries once in a fresh
isolated Python process with a 60-second timeout. The child returns the
verified access token over a private pipe. The child inherits the standard
HTTP and HTTPS proxy settings and bypass lists. On timeout, the pool sends
SIGTERM and allows up to five seconds for cleanup. If it must kill the child,
it removes the MSAL lock only if the lock identifies that child's PID.

If preparation still fails with a Graph Keychain error, a connection or
timeout error, a silent miss with a cached account, or an MSAL
`temporarily_unavailable` or `server_error` response, the pool writes
`"transient": true`. Transient failures never park a revision. Each marker
blocks retries for 15 minutes from its modification time, even across
restarts. The pool then reuses the slot. Earlier ordinary failures still
count. When the subprocess recovers Graph access, the task proceeds without
a failure marker. Older Graph Keychain markers and the previous sign-in gate at
`credentials.py:215 graph_access` also expire.

If the subprocess fallback fails for two distinct tasks within ten minutes,
the pool can stop admission, signal workers to clean up, and exit with status
75 for the supervisor to restart it. Rust records the restart time in the
workspace's `keychain-restart.json` before requesting that exit. For the next
60 minutes the pool suppresses further Keychain restarts, emits the suppression
warning at most once per hour, and continues serving other work. Cleanup and
failure-recording diagnostics appear before the restart notice.

A missing account, revoked consent, other permanent sign-in errors and a
different authenticated mailbox count as ordinary failures. To renew
Microsoft sign-in, run `python -m managed.credentials login-graph`.

To reset ordinary failures after correcting the cause, stop
the pool and remove only the markers for the affected revision. For example,
for revision 7 remove `r7-1`, `r7-2` and `r7-3` from that task's `attempts/`
directory. Leave the binding, digest, logs, outputs, staging receipt and
`package-repair-*/previous-result.json` intact.
Other revisions have their own counts. An older empty marker still counts.
Operator interruption of remote or local Codex logs the event without
spending an attempt. A lock-less orphan directory also costs no attempt.
An execution with unconfirmed cleanup counts once. The reservation stores
`failure_counted` separately from the time of the current interruption.
An active reply resets that timer. Later sweeps, including a final remote
failure after repeated interruptions, consume no further attempts for the
same execution.
If the helper cannot lock the task or read its reservation, it records
the cleanup failure and a fixed reason in the private
`attempts/r<revision>-unaccounted-<session>` file. Check this file alongside
the reservation and the session's NyxID diagnostic. The helper cannot
verify the attempt count in this case and leaves numbered markers alone.

Each failed task also emits one local JSON line with `task_id`, `revision`,
`stage` and `exception_class`. For preserve-stage `InvalidPackage`, the line
carries one extra fixed `message` field. When available, the log line and private
marker include the innermost location in `managed/` as `origin`, for example
`local_run.py:555 execute`. Graph Keychain failure lines include the signed
macOS OSStatus as `keychain_status` when available. A failed subprocess fallback
adds `fallback` with a value of `timeout`, `exit`, or `invalid_output`. A successful
fallback emits `{"fallback":"ok"}` on stderr. The child sends its diagnostics to
the null device. Microsoft sign-in failures
include the validated `msal_error` code when available. The stage identifies
preparation (`prepare`), Release input staging (`inputs`), Codex execution
or remote transfer (`remote`), session and result parsing (`parse`),
validation and artifact upload or readback (`preserve`), signing and submission
(`stage`), or unconfirmed remote cleanup (`cleanup`). The private marker
contains the stage, exception class and a bounded one-line `message`. It keeps
known reasons, HTTP status or a JSON error location and substitutes a fixed
summary for unrecognized text. For `InvalidPackage`, the private attempt
marker and repair prompt keep complete allowlisted messages of at most 128
characters, including metadata field lists and fixed structural messages.
Messages with control characters, arbitrary values, addresses, URLs or
unrecognized forms use the fixed summary. The pool log writes only
`Short-note package validation failed` in the `message` field.
No exception text appears in the pool log.

For a NyxID rejection, check the private attempt file for `http_status` and
`error_code`. A missing number is `null`. HTTP 400 with code 1008 indicates
a validation error. HTTP 403 with code 1002 can indicate a blocked pattern.
For 400 and 403 only, a standalone run may also include a single-line top-level
`message` of up to 512 bytes beginning with `Validation error:` or
`Forbidden: Command contains a blocked pattern:`. The executor discards
other response fields and keeps provider messages out of public errors.

The executor recognizes a rejection only on a failed CLI call with empty
stdout and a stderr line such as `Error: /ssh/<service>/exec failed (HTTP
400 Bad Request): {...}`. It clears the current session's
`attempts/r<revision>-nyxid-<session>` before execution and writes it only
when a rejection causes the run to fail. Recovered retries leave no record.
If the run already failed, a later error collecting logs or cleaning up
preserves the original failure.
Standalone `run` exits with status 2 for unconfirmed cleanup and prints
the recognized run-specific diagnostic to stderr without a traceback.
For a failed pool job, the scheduler adds the numeric diagnosis and any
recognized `nyxid_message` to the numbered marker. Standalone runs and
recovered retries do not spend pool attempts.
The latest rejected memory probe is recorded in `<workspace>/nyxid-pool.json`.

The main thread preserves inherited signal ignores, including SIGHUP under
`nohup`. The first handled SIGINT, SIGTERM or SIGHUP stops admission and
asks each worker to clean up. A second signal restores its previous handler
and raises `KeyboardInterrupt` to interrupt a blocked snapshot read.
Local Codex and polish workers check for cancellation every 200 ms. On
timeout or interruption they send TERM to the recorded group, allow one
second for shutdown, then send KILL and reap the leader. After normal exit
they also sweep that group for lingering children before releasing the lock.

The shell stays alive after publishing status. Cleanup verifies the
reservation owner and the run directory's device and inode. Before each
group signal it checks that the PID leads its own group and the command
line ends with the expected run path, lock path and owner. It writes
`stopping` before TERM and confirms the group is empty before removing
the run and lock.

After failure or timeout, diagnostic recovery takes up to 2 MiB from the
end of each log. Each slice contains up to 256 KiB per log, newest first.
The executor verifies each slice with SHA-256 and saves the recovered tails
in chronological order. A later timeout leaves those tails intact. Recovery
allows 20 seconds for the snapshot and first slice plus five seconds per
additional slice, up to 55 seconds total. A new interruption stops further
slices. If already interrupted, the executor tries to recover just one
slice within five seconds before cleanup.

### Recover a remote run

If a download or cleanup exhausts its transport retries, leave the workspace
intact and let the pool continue. Check `cleanup_pending` in the status
lines and the private attempt marker for the affected task. The pool
withholds that task, continues collecting and admitting other jobs, and
checks the reservation again on later steps. Recovery respects a saved
`Retry-After` even across a restart. A saved execution occupies a parallel
slot until the helper confirms cleanup or absence. This includes cleanup,
quarantine and retry waits, even when the memory probe fails. After the
execution deadline the pool keeps sweeping the original handle, including
quarantined runs, and attempts a verified stop at the first permitted probe.

Each pending reservation gets its own cleanup grace period (default 600
seconds per pool session). It starts on the first failed recovery probe.
A saved retry time defers that clock until a probe after the wait fails.
Expiry quarantines the affected revision.
A foreign owner, missing directory identity, dead worker without exit
status, empty group without a stopping record or unsafe group requires
immediate inspection. The pool reports fixed reasons under `unresolved`
and admits other tasks within the remaining capacity. It writes a private
`local-runs/<task-id>/quarantine-r<revision>.json` diagnostic with the
run basename. All revisions share the remote `.<task-id>.lock`. While a
predecessor is unresolved, its `remote-reservation.json`, binding and
outputs stay in place. The pool withholds successors without spending
their attempts. The numbered attempt retains the original provider diagnosis.

Restart with the same workspace and destination to recheck the predecessor.
When the snapshot shows a newer revision, the helper cleans the verified
old reservation first, then moves the unstaged inputs and outputs into
`obsolete-*/` and permits the successor. Do not delete the owner record
or reset attempts to clear quarantine.

If automatic reconciliation cannot finish, pause all executors for this
task. Match the owner, binding, directory identity and process group using
the checks below. Leave uncertain or foreign state to the original operator.
Only after verifying the entire group is empty, preserving needed results
and logs, and confirming the old run and lock are gone (including symlinks)
may you manually quarantine the predecessor. Prefer restarting with the
owner record intact so the helper can confirm absence. If no usable handle
remains, move the verified old binding, unstaged files, owner record if
present and matching quarantine diagnostic together into a new private
`obsolete-*/` under the task. Leave `attempts/`, `.lock` and any staging
receipt in place. Restart the pool and check the unresolved listing.

Run `python3 -m managed.local_run list-unresolved --workspace "$WORKSPACE"`
with the pool's remote service, principal and root settings to inspect
the workspace without a ledger read or a NyxID call. The listing also
identifies unreadable reservations and records for another destination.
The pool leaves those records alone. On cancellation it reports outstanding
work on stderr and exits with status 2 if any remains.

For **Remote run directory without a lock**, stop executors for that task
and inspect the named directory under the configured remote root.

1. Verify the task and revision, confirm that no worker still uses the
   directory and check that neither `.<task-id>.lock` nor
   `<task-id>-r<revision>/result.json` exists, including symbolic links.
   If either exists or ownership is unclear, leave the directory intact
   and reconcile with the original operator.
2. Preserve any needed private logs. Recheck both paths, then remove only
   that verified orphan run directory. Never remove a foreign lock.
3. Restart the pool with the same workspace and destination. A fresh
   preflight can reserve the directory again. The executor never deletes
   a lock-less run on its own.

After restoring connectivity, rerun the same pool command with the same
workspace, service, principal and remote root. A standalone remote `run`
also checks for an existing reservation before refreshing inputs. No manual
file transfer or remote signal is needed for a matching reservation.

1. Under the task lock the helper checks the locally recorded owner,
   directory identity, PID and binding. A running worker is polled by its
   original handle. A missing local owner, foreign owner or changed
   destination never authorizes adoption.
2. For the current task and revision with exit status zero, a result and
   byte-identical `binding.json` (verified by SHA-256), the helper uses
   the normal checked transfer, installing `result.json` last. An existing
   download skips that transfer. After verified cleanup the adapter reuses
   the original context and session and performs the ordinary validation,
   signing and staging steps. A staged receipt still suppresses submission.
3. The helper discards no local evidence when the snapshot supersedes the
   revision. It cleans the verified old remote reservation and moves
   unstaged inputs and outputs aside under `obsolete-*/`. A mismatched
   remote binding also takes the cleanup path and supplies no result.

Reservations from helpers predating the local owner record require manual
verification. If ownership cannot be established, leave the directories
intact and contact the original operator. Never remove another run's lock
or stop processes by name.

An empty process group without a `stopping` record can follow a reboot,
a failed shell launch or an externally killed leader. The executor cannot
confirm who stopped the worker. It reports the run directory and retains
the reservation even if an exit status exists. Before restarting the pool,
perform these checks under the configured remote root.

1. Pause other executors using this task. Match `<task-id>-r<revision>`
   and its `binding.json` to the local task, revision and request hash.
   Check that `.<task-id>.lock/identity` matches the directory's device
   and inode, and that both `pid` files agree. Inspect the lock's `owner`
   token and look for any remaining worker with that token or recorded
   process group ID. Check the whole group even if the leader is gone.
2. If any process remains, ownership is uncertain or a record disagrees,
   leave both directories intact and reconcile with the operator who
   launched the run. Never synthesize a `stopping` record.
3. Once the reservation is verified and the group is empty, preserve any
   needed private logs and check for an existing result or staging receipt.
   Move only the verified run directory and its lock aside under private
   storage, lock last. Correct the startup failure before retrying.

## Daily judgment over held replies

The hosted coordinator derives the private reply holding pool once per tick,
without additional mailbox calls. A single SQL projection indexes conversation
coverage and in-flight replies and Message-ID coverage across **all task kinds**.
SQL selects held, failed and no-reply reply tasks; the latest reply task in each
conversation is judged from its own resolved thread inputs and mailbox history.
A deliberate no-reply for the same inbound stays closed, as does a pending
recovery or a conversation with in-flight reply work.
In-flight states are queued, provisioning, admitting, running, admission-unknown,
provision-unknown, credit-wait, bounced, awaiting-review, approved,
awaiting-mailbox, owner-draft, awaiting-user and decision-recorded. A revising
row counts only while it has no continuation_id. Once a continuation exists,
that parent is historical; judge the newest task in its continuation chain.

The safety net reads intake's persisted `mailbox.unmapped` and `mailbox.no_task`
metadata. It uses the intake classification gates, including editorial/service
mail and Auto-Submitted auto-replies. Unregistered, unsupported-attachment and
unresolved-identity rows remain with intake; no_task and any task's Message-ID
coverage suppress a safety-net entry. A registered sender still needs the Sent
relationship that intake requires. Safety-net age is bounded by both
`holding_pool.lookback_days` (default 21) and intake's 14-day boundary, after
`holding_pool.uncovered_hours` (default 12). Existing terminal replies remain
eligible after `holding_pool.stall_hours` (default 48), even beyond the lookback.
Missing `mailbox.account` grants no human-sender classification.

The only retained mailbox evidence in holding state is a monotone mapping from
conversation to latest Sent time, with no lookback expiry. Pool state contains
task/Message-ID references, never copied threads or bodies. Registry, owner,
placeholder and refusal boundaries are loaded once for the phase and checked
before applying actions. Refusal and paused holds may enter as judgment context;
owner-controlled conversations and owner placeholder drafts are excluded.

`triage.enabled` defaults to **false** in both engine defaults and the public
example config. Enable it explicitly with `"triage": {"enabled": true}` in the
private data branch's `config.json`. At or after `triage.hour_utc` (default 01:00
UTC), a nonempty pool stages one research request tagged `kind_tag=triage` using
reply-lane capacity. The tasks table's `triage_day` field
is the authority for whether that date was scheduled; clearing holding state
cannot recreate a daily request with different inputs. `triage.max_items`
(default 15) selects oldest entries from at most `holding_pool.max_entries`
(default 500). An outstanding triage prevents overlapping daily tasks.
Disabled triage skips the holding-pool scan and Sent-watermark writes entirely.
Global pause and disabled automation do the same. Existing escalations remain
visible and cannot clear while disabled. Sent observations made while disabled
are dropped. After re-enabling, an escalation clears only when a strictly newer
Sent appears again in intake, Sent recording or existing reply evidence, or its
restaged child reaches a closed state with no later inbound to handle.

The immutable triage request references complete source conversations, prior
results, mailbox histories and source inputs in one private Release asset per
entry, by name, byte count and SHA-256. The triage Agent and reviewer must verify
and read every entry’s asset completely. Each restaged child references only its
own entry’s asset. Held triages and continuations retain those references without
a second embedded copy. Exact artifact references remain in each entry.
The Agent returns exactly one `restage`, `keep` or `escalate`
action per entry, with no mail or submission authority. Both local and hosted
independent reviewers receive the judgment-specific rubric. Only a PASS bound
to that parent's exact task ID and result hash authorizes its actions; a later
research workflow change does not invalidate this parent authorization. Every
restaged reply still passes its own current workflow, review, mailbox and
delivery gates. Revoking or changing the parent's verdict/result stops it.

The application pass reuses the same inventory. Source-result changes and newer
inbound messages invalidate old actions. A restage blocked by a refusal, paused
historical line or missing historical record records a keep decision, preventing
daily re-triage of the same message. Temporarily disabling the reply kind or
pausing the coordinator defers application without recording a decision;
re-enabling it applies the still-current approved action.
Successful restaging and its per-message decision share one transaction and a
stable immutable handle. The reply retains the reviewed prior result, selected
artifacts, its own existing reply context and the source task’s carried user answers. Triage never asks user questions.
Only the restaged reply uses the existing needs-decision, awaiting-user, decide
and answer-continuation workflow. An open question in any reply task, including
a decision-recorded task, protects that whole conversation from daily triage.
A restaged reply that is held or fails after recovery creates one escalation in
the owner's todo, even when thread hydration never completed. Reconciliation follows its original
continuation handle using the inbound identity, timestamp and observation saved
with the restage decision; it never restages that message again. Two consecutive
failed triage judgments or applications escalate the entry, including terminal
agent holds, failures and exhausted review revisions. Recovery statuses
`retry-scheduled`, `retrying` and `lookup-pending` defer failure counting and
child escalation. Each triage failure counts once under `triage_failure_counted`;
retries within its bounded application budget share one failure count. Only the
application phase sets `triage_application_finished`, so a revived triage can
receive its PASS, apply its actions and release the daily slot.
Terminal failures also release the daily slot and let entries beyond `max_items`
progress. An explicit `escalate` action creates the same todo with
its reason, sender, incoming date, conversation and message identity in the
owner todo section `搁置来信需要你处理`, with age computed from the inbound
time whenever the view is rendered. Escalations persist across new inbound and
source changes, updating the todo's Message-ID and incoming date to the latest
inbound. A strictly newer Sent in that conversation clears them. An escalation
from a restaged child also clears when that child closes, provided no later
inbound remains on the todo.
There is no local owner-resolution API. `escalations_staged` counts escalation
decisions, including restaged children that subsequently need owner attention;
it does not count successful restages.

This optional phase has a dedicated 10-second cooperative slice. It preserves
prior inventory counters on incomplete work and reports `phase_incomplete=1`;
unknown inventory counters are null until a complete observation exists. When
disabled, all holding counters except `phase_incomplete` are null, including
`triage_tasks_staged` and `escalations_staged`; existing `holding_escalations`
remain available. It
does not set the rotation's exhausted flag or replace its resume handle.
Public status contains counters only. Holding exceptions, including the Inbox
listing, thread readback and Sent observer callbacks, record a connector error
with only the exception type and allow the enclosing operation to continue.
Conversations and triage items are isolated individually. Healthy items apply
immediately. Each child, decision and per-item parent authorization commits in
one transaction. Failed observations defer only that item for at most three
attempts; transient application errors (including SQLite `OperationalError`)
retry up to three times. An exhausted slice rolls back only the current item,
with at most three rollbacks before holding it. Every held item and held triage
has a reason; application diagnostics retain only the exception type. An
unchanged restage that exhausts these bounds on two daily judgments escalates
to the owner and stops further daily attempts. Entry IDs bind conversation and
Message-ID; duplicate IDs in a triage are rejected. Healthy siblings keep their
committed actions. An approved triage with held items releases the daily slot
once its other items settle. Other conversations and triages continue; any
isolated exception sets phase_incomplete=1. Intake's already-loaded Sent
snapshot supplies the same classification context without extra mailbox calls.
A sender who also appears among their own recipients remains a human inbound.
Scheduling and application remain Python-only; Rust mirrors the changed
read/validation contracts, including review rubrics and parent authorization.

## Short-note continuation recovery

A completed draft, missing-closure round or trivial round normally stays
`round-complete` while its uplift waits. A workflow repin replaces the
immutable request. For uplift, closure and value-uplift children, it updates
the registration only if the parent still names the old child and is
`round-complete` or `revising`. A separate hold or supersession survives the
repin. In `revising` only the child named by `data.continuation_id` may use the
completed result. Admission
checks every link, including through runtime guard continuations. The task
kinds, purpose, uplift round, value-uplift count, previous result and result
hash must still match.

With short notes enabled and the coordinator unpaused, the serialized writer
automatically revisits unstarted short notes held for exactly
`Shortnote uplift needs the completed previous round`. It rechecks the
registered uplift and the queued policy gates before changing any pointer.
The parent must have entered its current run of `revising` events directly
from `round-complete`. Missing or interrupted history, changed results, other
registrations and evidence of execution or delivery leave the hold in place.
Each run can recover up to eight uplifts, including any required repins.
Held pin mismatches, non-correspondence workflow repins and newer-task
closures share a separate limit of eight per run.
The writer records `Recovered registered shortnote uplift` on the queued
event and, for stale pins, supersedes that request through the usual repin
in the same transaction. Queue order and source links follow the successor.
Reruns skip the recovered hold. No operator signature is needed. Normal
execution, independent review and publication gates still apply.

The `admission-skips` summary counts `uplift-refused:<category>`. The private
ledger caches only a digest and category per native refusal. Unchanged inputs
skip the helper after the queued gates pass. Recovery clears the entry.

To inspect a standalone SQLite snapshot, build the release helper and run
the following from the engine checkout with the intended policy checkout
configured as for the coordinator.

```sh
cargo build --manifest-path rust/Cargo.toml --locked --release --bin outreach-creation-recovery
python3 -m managed.control recover-uplifts --dry-run --ledger /path/to/state.sqlite3
```

Use a complete, inactive copy with all transactions checkpointed. The command
opens it read-only and immutable, skips migrations and cached decisions, and
uses only locally available workflow revisions. It prints JSON counts for
all exact uplift holds, independent of tick capacity, pause and per-run limits.
`would-recover` counts requests that can return to the queue unchanged.
`would-repin` counts those requiring a replacement. Each `refused:<category>`
counts holds that would remain, including `refused:parent-history` for missing
or ineligible transitions. No IDs, task content or exception text are printed.

## Legacy short-note source pins

Before the engine and policy repositories split, a request's
`source_revision` named the policy repository and `policy_revision` was
absent. Even a matching workflow digest can leave an old request pointing
to a tree without `managed/config.example.json`. With a split checkout,
short notes enabled and the coordinator unpaused, each tick can replace
up to eight such requests. Queued repairs and staging recoveries share
these eight places. The uplift recovery and workflow repin limits remain
independent. No free Agent slot is required.

* A queued or credit-wait short note must be unstarted. A queued request
  can have an earlier provisioning claim with an empty event summary.
  The writer checks task data, event history, delivery queue items and attempts.
* A held short note needs a hold result with the exact report
  `Source staging incomplete: missing required path managed/config.example.json`.
  Only `local-codex` may append a period and explanatory text after
  whitespace. A path ending in `.json.bak` does not qualify.
  The local hold must come directly from `queued`. Earlier uplift requeues
  and abandoned CMA attempts that returned to the queue are allowed.
  Event summaries omit result bodies. Each intermediate hold must follow
  `queued` and have the uplift, workflow-change or workflow-pin-mismatch
  gate reason. Only the final hold may follow active execution.
  A historical supersession must be immediately followed by a requeue.
  Its named successor must be absent, superseded or failed without
  evidence, with no source link, delivery item or attempt.
  The result must have a null packet and empty artifacts. Any review,
  PASS, other result or delivery evidence rules out recovery.
  An executor's session and retry bookkeeping, a string headline and a
  list of self-audit entries are compatible with this staging failure.
  The writer records `legacy_source_pin_recovered: true` on the superseded
  task along with the old result and Agent cleanup handles. The successor
  starts with a split binding and no recovery marker.

The replacement uses the current engine and policy commits only when
their committed workflow digest matches the active workflow. The writer
rechecks eligibility in the transaction that records
`Rebound legacy shortnote source pin`, supersedes the immutable request
and moves its source links and eligible continuation registration.
The new request keeps its owner, all inputs and original queue position.
Normal admission, review and publication gates still apply. A tick logs
`legacy-source-pins queued=N held=M` with counts of successful replacements.
Only eligible rows wait for another tick on `legacy-pin-limit` or
`legacy-pin-workflow-binding`. They cannot reserve the credit probe.
Rows retained for `task-history` or `successor-live` cannot launch on
the legacy pin. Existing retry, review and delivery records remain intact.
The local pool uses the same eligibility decision. The coordinator caches
decisions by predicate version, task, event history, historical successors,
source links and delivery evidence. The writer always
rechecks the live evidence before replacement.

To count queued, credit-wait and held short notes on a checkpointed,
standalone ledger copy, run from the engine checkout after building the
release helper above.

```sh
python3 -m managed.control recover-legacy-pins --dry-run --ledger /path/to/state.sqlite3
```

The command rejects copies with `-wal` or `-journal` sidecars and opens
SQLite read-only and immutable with `query_only` enabled.
It skips migrations, config loading, provider calls and uploads. The JSON
contains `eligible-queued`, `eligible-held` and a `retained` object keyed by
fixed reasons such as `split-binding`, `task-history`, `other-hold` and
`delivery-evidence`. Reviewed staging holds count under `review-staging`
and other reviewed rows under `review`. Eligible credit waits count toward `eligible-queued`.
The separate `other-hold-reasons` breakdown partitions `retained.other-hold`
into `uplift-gate`, `workflow-changed`, `workflow-pin-mismatch`, `agent-hold`,
`other-reason` and `no-reason`. The `agent-hold` bucket includes local hold
results without a recognized reason. Only nonzero buckets appear. An uplift gate
hold still needs to pass the separate uplift recovery checks. Any recovered
uplift that retains its legacy pin gets checked again before admission.
The counts are independent of the tick limit, capacity and current checkout.
The coordinator verifies the destination binding before writing.

## Recover one short-note Zenodo publication

The maintained `tables/decisions.json` `holds` list excludes publication for
matching `HOLD` and `JOINT-WORK` entries; to park a superseded review-HOLD revision,
add `{"decision": "SUPERSEDED", "task_id": "note-old", "successor": "note-new"}`
(decision labels are case-insensitive, and both IDs must be distinct non-empty strings).
`successor` is informational for the operator: the rule keys on `task_id` and
skips only that row's review HOLD when checking related notes or lineage.
Joint-work checks and other holds still apply, and the held revision still
requires its own exact PASS to publish.

Use **Coordinator → Run workflow → action=notes** on a revision containing the
recovery implementation. Select `note_action=status` and set `note_id` to inspect
one note; leave the revision and recovery fields empty for status. The coordinator
runs a status read before delivery, within the existing single-writer concurrency
group. Detailed note status is captured in the private control Release run log;
when the mounted Zenodo credential is available, an uncertain creation status
also lists account-owned records matching the exact note keyword and revision.
This bounded inspection uses GET requests only and never retries a creation.
Public note-delivery output contains counts, warning annotations and allowlisted
Zenodo error classes. Dispatch selections are read from `GITHUB_EVENT_PATH`
inside the captured process, keeping note IDs, revisions and draft IDs out of
the step environment printed by Actions. Manual `action=notes` inputs
replace the entire `OUTREACH_NOTE_REQUEST` selection, including optional fields.
An invalid or incomplete selection fails rather than falling back to the secret.
Scheduled drains also recover failed or interrupted publication requests whose
revision is still `creating` without a `record_id`, once the later of
`requested_at` and `creation_retry_attempted_at` is at least one hour old. Set
`SHORT_NOTE_CREATION_RECOVERY_SECONDS` to change that threshold (integer seconds,
minimum `1800`; default `3600`). The service also accepts the same environment
variable or `drain --creation-recovery-seconds`. Invalid settings are rejected,
reported as a count-only `needs_attention` warning, and the drain returns
without external writes. Direct engine/drain calls reject invalid thresholds
before any effect. Paused notes stay paused; batch and time limits still apply. Temporary
empty-inventory waits have `phase=needs_attention` and `discovery_pending=true`;
scheduled drains recheck them after the grace period. Ambiguous or inconsistent
inventories stay parked for explicit inspection.

Scheduled drains also resume a failed publication in `uploading` after a
transient Zenodo failure. Only the latest failed publish request for the
revision can resume automatically. A new failure records `zenodo_class`,
`zenodo_request`, `zenodo_record_id` and `zenodo_transient_failures` in its delivery receipt.
The request label distinguishes `deposition-metadata` from `bucket-file` without
storing the request URL. After a PUT returns HTTP 502 or 504 or times out, the
worker makes one GET if the drain budget permits. The same unsubmitted draft
must confirm every field sent by the metadata PUT, including its publication
date, description, keywords and related identifiers. For a file PUT, the draft
must confirm the filename and checksum. If the check fails or the budget
prevents it, the original PUT failure counts toward the retry streak. The full
inventory check still precedes publication.
The ID must match the retained version. The worker reopens the immutable request and package, reads the
same deposition and checks its ID and submission state before upload. A
submitted record goes through publication verification. The grace period
starts at the last failure and doubles on consecutive transient failures
of this upload, up to one day. The creation and replacement grace clocks
still apply. For older failed uploads, only the exact Zenodo client HTTP
error format with status 429 or 5xx qualifies. Permanent refusals, invalid
metadata, missing handles and failures in other phases require inspection.

**Deploying this change.** Older entries that spent all six discovery attempts
on transient `read_error` failures lack an error class. Dispatch one manual
`action=notes`, `note_action=publish` for each affected note and revision,
leaving `recover_record` empty. The scheduled drain automatically re-admits
eligible `uploading` failures whose saved message matches the original
Zenodo HTTP 429 or 5xx format after the grace period.

### Zenodo rate limits

The first HTTP 429 stops all Zenodo traffic for the run. The notes step
saves an account-wide UTC `not_before` in the newest `zenodo-rate-*.json`
asset on the private `outreach-control` Release. Consecutive 429s wait at
least 15, 30, 60, 120, 240 and then 360 minutes. A later `Retry-After`
(seconds or HTTP date) or `X-RateLimit-Reset` (Unix seconds) can extend
the wait up to six hours. A failed early probe cannot shorten an existing
wait. If a saved deadline exceeds six hours from the current observation,
the coordinator saves the corrected deadline once so it can expire.
The first successful response clears the streak. The per-note recovery
clocks still apply.

During the wait, a drain that defers publication reports
`zenodo_cooldown_until` and remains unresolved. Skipped notes keep their
receipts and attempt budgets. The wait alone leaves an idle drain healthy.
Promotions, Mathesis links and Pages synchronization continue.

For one read-only account check, dispatch
Coordinator with `action=notes`, `note_action=publish`, an existing `note_id`
and `note_revision`, and `zenodo_probe=true`. This issues one GET without
retries, enqueueing or publication. Even a successful probe leaves delivery
unresolved. Use a normal dispatch or the next scheduled run to resume.

If the receipt and public log show `zenodo_checkpoint=unreadable`, the
drain defers publication and records `needs_attention`. Other work continues.
Retry after a GitHub or native helper outage. If the inventory is readable
but the newest rate asset is corrupt, a successful explicit probe can write
a fresh generation. Alternatively, delete only the confirmed corrupt
`zenodo-rate-*.json` asset from the private Release while the writer is
idle. The next run reads the newest remaining generation, if any.

The private checkpoint and run receipt record each 429 and 503 with
method, endpoint class and rate headers. The public line shows the last
such response, the count, and available numeric values. `retry_after` is
in seconds, `reset` is a Unix timestamp, and `limit` and `remaining` are
request counts. A 503 alone does not start the account cooldown.

### Request budgets and recovery

Zenodo GETs have a 90-second total budget, including at most three attempts
of up to 30 seconds each. All 5xx responses, timeouts and connection
failures qualify for retry. Delays start at one second and double. A numeric
`Retry-After` can extend the wait to at most 20 seconds. POST, PUT and DELETE
are issued once per operation. A lost creation response always goes through
the retained intent and discovery gates below.

Routine tick workflows coalesce replaceable wake-up hints. Explicit operator
workflows keep their own run identities. The coordinator and delivery jobs use
the same `outreach-control-single-writer` lock with `queue: max`, as do standalone
delivery, coverage and methodology publication. This retains up to 100 waiting
writer operations without allowing parallel writers or a new tick replacing a
manual recovery. Ordering follows when each run/job starts waiting, not dispatch
time. Check the original run and private receipt; a full queue can still reject
an additional request. A cancelled run with no executed job has no publication
effect and may be redispatched with the same selection. An uncertain started
operation must first be reconciled through its original handle.

Inspect the `short-note-<id>` Release in the configured **private data repository**.
Its JSON body is the retained state: check `versions["<revision>"]` for `phase`,
`record_id`, `package_id`, and the corresponding `deliveries` entry. Download the
immutable `note-v<revision>.json`, PDF, source ZIP and original `request-*.json`
asset into a private directory. For example, these are read-only GitHub operations
(the local files belong outside the public engine checkout):

```sh
gh release view short-note-alpha --repo "$OUTREACH_DATA_REPO" --json body --jq .body
gh release download short-note-alpha --repo "$OUTREACH_DATA_REPO" \
  --pattern 'note-v2.*' --pattern 'source-v2.zip' --pattern 'request-*.json' \
  --dir /private/operator/alpha-v2
```

The hosted workflow holds the Zenodo credential and performs recovery itself;
the operator needs no Zenodo access or account inspection. A `creating` receipt
without `record_id` triggers an account-owned deposition inventory using
`GET /deposit/depositions`, `all_versions=true`, `sort=mostrecent`, and at most
100 records per page. Each discovery run first seeks a canary in the same
retained private release store: a published version with a known `record_id` at
the same Zenodo API destination, trying at most three retained published versions.
A fresh GET must confirm that ID, its submitted state and its note keyword in
the metadata. The worker then tries these `q`
forms, in order, for the canary's keyword: `keywords:"<kw>"`,
`metadata.keywords:"<kw>"`, `metadata.subjects.subject:"<kw>"`, and `"<kw>"`.
Each probe uses `status=published`, has a separate three-page cap, and must end
on an empty page. A capped probe never validates narrowing. The first complete
probe returning that published ID and keyword validates the form for this run.
The inventory uses that form with this note's exact `trureturing-note:<id>`
keyword separately with `status=draft` and `status=published`. If the canary is
this note's earlier version and its query is identical, reuse the complete probe
as the published listing. Query validation is never cached between runs.
Rows returned outside the full note
identity are counted as `skipped_identity` and ignored unless already counted
as `skipped_submitted`; each row contributes to at most one skip counter. Full
inventories count only `skipped_submitted`. Identity matches seen
even in unsuccessful canary probes remain candidates and fence creation.

If no canary exists or no form passes, discovery falls back to full traversal:
`status=draft` first, then `status=published`. Each listing has its own budget,
defaulting to 40 pages of 100. Set `SHORT_NOTE_DISCOVERY_MAX_PAGES` to a positive
integer to change the per-listing budget for full and narrowed inventories. The
service parses this setting and passes it to the worker. Published records with
pending edits can legitimately appear in a filtered draft listing. Only the
verified canary itself appearing in a complete draft traversal establishes
coverage of both states and permits omitting the published listing. Otherwise
the published listing keeps its own budget. An empty unvalidated query never
supplies an empty observation; only the complete fallback can do so.

The 15-minute delivery budget starts at the first step of the 18-minute job.
Checkout, data preparation and the native build count against it. The worker
requires 90 seconds of remaining time for each independent Zenodo request, including
each file deletion and upload. Before saving a creation intent or retry
marker, it reserves one 90-second window for a first version or five for a
new version (the POST and up to four parent and draft reads). Publishing
reserves two windows for the POST and verification. Once the creation marker
is saved, the worker sends the reserved POST. Reconciliation and verification
reads after a successful POST keep their individual timeouts even if the
checkpoint took longer than expected. A deferral keeps the existing request
and any saved deposition ID for the next drain. If a failed request acquires
a draft ID or reaches `publishing` before deferral, the drain marks it
`queued` so the next run can check the same record.

Rust limits the entire discovery to eight minutes or the delivery time left
after reserving the creation windows, whichever is shorter. With less than
one minute available for discovery, the worker skips it without writing a
checkpoint or reporting a Zenodo failure. Including the reservation, discovery
requires 150 seconds for a first version or 510 seconds for a new version.
Deferring a replacement creation
for lack of time consumes neither an ordinary attempt nor the retry marker.
Canary reads, probes, both inventories, retries and direct verification
share this limit. Expiry saves `discovery.reason=deadline` with partial counts
and the interrupted listing status and page when known. A retained
`discovery.candidate_id` is a read handle only. Recovery reads it again and
restarts pagination at page one because offsets can move between runs.
An incomplete traversal cannot establish absence or authorize a write.

The deposit listing is backed by Zenodo's search index. Pagination ends only on
an empty page, including when the server caps page size or returns a short page;
reaching the budget is incomplete. Within each traversal, the Rust page reducer
counts repeated IDs once when their metadata, submitted flag and record state
agree, including numeric/string representations of the same ID. Such overlapping
rows increment `duplicate_rows` and do not increment skip or candidate counts
again. Changed metadata or state for an ID records `duplicate_conflict` only if
either row passes the adapter's full note-identity check. Changes unrelated to
this identity increment `changed_unrelated_rows` and traversal continues; they
do not count the same ID again as a skip or candidate. Malformed rows and read
errors also keep discovery incomplete and retryable. Candidates must carry the
exact `trureturing-note:<id>` keyword and match the exact metadata
revision, normalized title and ordered creator names. Exactly one matching draft
is saved as `record_id` with `phase=uploading`, then follows the existing upload, metadata,
file inventory, checksum and publication checks. Existing published revisions
also constrain recovery to their Zenodo concept/latest draft.

More than one matching draft records `phase=needs_attention` with candidate and
page counts only; no Zenodo write occurs. An incomplete or unstable inventory also
stops without creating or publishing. With zero drafts, recovery inventories
`status=published`: one matching record must pass all package metadata and file
checksum checks before its publication receipt is recorded, without a create or
publish call. Ambiguous or mismatched published records need attention.

For either creation path, an empty observation from two complete narrowed
status listings using a form validated against a published canary, or from a
complete full traversal, saves `discovery_empty_at` and records `needs_attention`.
A second empty observation in a later run, at least one threshold after both the
creation intent and that observation, can allow one replacement create. The
creation-authorizing observation requires a complete full traversal. Before its
POST the receipt durably records `creation_retry_attempted_at`, consuming that
single retry even if the process crashes before the POST or identity save.
Manual dispatch and `retry_failed` enforce the same clocks and marker.

New-version discovery reads the retained published parent and reconciles both
inventory statuses before considering that single guarded retry. A draft can
retain the older title/version or have no version at all. The shared Rust gate
requires a fresh parent GET with the retained ID, `submitted=true` and the note
keyword; an unsubmitted draft with a different ID and the same note keyword;
a matching nonempty `conceptrecid` or `conceptdoi`, with no conflicting explicit
identifier; and no ownership by another revision. The parent's `latest_draft`
must be absent, name that draft, or name the parent itself (Zenodo-RDM).
A link naming a third ID rejects adoption. Multiple qualifying inventory drafts
record `ambiguous` and adopt none. The selected draft and parent are read again
before the ID is saved. Explicit `recover_record` and draft reuse apply the
same gate; reuse verifies ownership as the selected source revision before its
atomic supersession and ID transfer.

A distinct new-version POST response uses a fresh read of the retained parent
as its concept anchor. Diagnostic projection and release writes do not precede
the save that persists the validated draft ID. Read or policy-process failures
record `read_error`; diagnostic projection itself is best effort. A successful
POST with no adoptable draft records `newversion_no_draft`, or `retry_consumed`
when a retry marker exists. Later discovery can adopt an existing draft even
after the retry is consumed. If no draft exists, the same two observations,
grace clocks, complete full inventory and durable marker permit at most one
retry of the original new-version POST. The retry response passes through the
same shared parent/draft gate, including when RDM returns an existing draft.
Unresolved inventory rows carrying the note keyword still fence creation even
when their mutable identity or concept cannot be verified.

Private evidence is limited to four skipped-row summaries and three response
summaries. Link key lists and values are omitted. Omitted counters are conservative
high-water lower bounds, so observing the same evidence twice does not add it
twice. The Rust release serializer clears this evidence when a record ID or
publication is retained, and drops evidence first if the encoded state would
exceed 50,000 bytes. Identity, recovery clocks, reasons and delivery receipts
(including Mathesis receipts) are never removed to meet that budget. A state
whose required fields alone exceed the budget fails explicitly with
`Short-note state required fields alone exceed the 50,000-byte release description limit`,
without a release edit. The Python adapter validates the native receipt response
protocol before using its exact serialized bytes. A missing, stale or failed
`outreach-creation-recovery` helper stops the save with its rebuild command.
The coordinator and both delivery jobs build or restore that exact executable;
their binary cache keys include the Rust source, lockfile and toolchain identity.

Rows whose `submitted` state differs from the listed status contribute skip
counts unless they carry this note's full identity. All valid inventory rows
remain available to the new-version parent/draft gate. Identity-matching rows are
classified by their actual state and deduplicated across both listings; a
matching published record is fully verified before adoption, and a matching
published record together with a matching draft stops as `ambiguous`. Adoption
of a concept's direct `latest_draft` waits until both listings are reconciled.
The private receipt keeps the chosen `discovery.query_form_index` (zero based)
when narrowing is validated, and `discovery.reason` (`running` with `previous_reason`
while an attempt is in progress). Discovery charges `discovery_attempts` on
completion. A legacy `running` receipt has its prepaid attempt discounted once.
An unfinished `running` receipt with `count_on_finish=true` counts as a
timeout for scheduling from its start. The next start records that timeout
and preserves `previous_reason`. Interruptions, deadlines, HTTP 429 and 5xx,
timeouts and resets share the `discovery_transient_failures` counter.
Starting from zero, the default waits are 1, 2, 4, 8, 16 and then 24 hours.
An interruption after a first timeout therefore waits two hours. For a
completed discovery that fails, the delay starts at completion. A completed
nontransient observation resets the shared counter. Transient failures leave
the six ordinary attempts intact, except that every six consecutive
interruptions cost one ordinary attempt.
Any completed discovery resets the consecutive interruption count. Page caps,
duplicates, malformed rows, reducer failures and ordinary read errors retain
the six-attempt budget and exponential backoff. Identity mismatches and
ambiguity consume an attempt and remain terminal. Existing exceptions follow.
`newversion_waiting_inventory` (a previous published
version exists, its direct `latest_draft` passed the checks, no matching
publication was seen and the listing stayed incomplete) has no attempt limit:
it is retried at most once a day with no end until the listings reconcile or an
operator dispatches `recover_record`. Identity, verification and ambiguity
conflicts stay terminal.
Legacy `duplicate` and `duplicate_conflict` receipts with `discovery_pending=true`,
zero candidates, at least two pages, no record ID and no replacement-create marker can resume
even after six attempts. They wait one threshold after the last discovery as
well as the creation and any retained empty-observation clocks. Re-admission
only permits reading: without an earlier empty observation, the corrected
traversal must first save one and wait another threshold. Identity-matching
conflicts remain incomplete and cannot supply an empty observation. Successful
empty/too-young observations also remain eligible beyond old read budgets once
their clocks mature.
Legacy `prior_lookup` receipts with zero draft and publication candidates, at
least two pages, a submitted-row skip and no retry marker can also resume reads
after the existing grace clocks, even when their old read budget is exhausted.
This covers the old no-draft recovery signature; the legacy receipt supplies no
empty observation or POST authority. Fresh direct reads and complete inventories
can establish an existing draft for adoption or the first empty observation.
Only a later observation satisfying the retry guards can authorize a POST.
Interrupted inventories retain this read admission through their `running` marker. A saved
legacy `newversion_no_draft` receipt with an empty-observation timestamp retains
the scheduling clock exception of `empty` and `too_young`; all retry guards
still apply at the final creation decision.
Discovery page and skip counts describe the selected inventory; validation probe
reads are not added to those counters unless a probe is reused as the target's
published listing. A read failure or transient ending adds the HTTP
status number, `timeout` (including deadline), `reset` or `reducer` as
`zenodo_class` to the public counts. Rate-limit diagnostics follow the rules
above. The native delivery outcome deduplicates those classes.
No URL, exception text, keyword, note ID, title, credential
or query-form index is published.

Two spaced inventories reduce the chance of missing delayed indexing or a row
skipped by changing offset pagination. They cannot prove absence: a committed
draft may remain unindexed across both observations, or both traversals may skip
it. A first-version replacement create in that situation can still duplicate
the deposit. New-version calls are idempotent while a draft exists: the legacy
API documents repeated calls as having no effect, and RDM returns that draft.
When that risk is suspected, inspect the original handle and use explicit
recovery rather than authorizing replacement from the index. Never clear the
receipt, empty-inventory timestamp or retry marker, restage changed bytes as the
same revision, or change its producer or Mathesis collection receipt.

To request recovery now, dispatch `action=notes`, `note_action=publish`, `note_id`
and `note_revision`, leaving `recover_record` empty. Adoption and verification
can run immediately; an empty listing records attention and retains the creation
grace period for the selected immutable request. Both creation paths use the
second-inventory grace period before their single guarded retry. For example:

```sh
gh workflow run outreach-control.yml \
  --repo the-omega-institute/trureturing-outreach-engine --ref main \
  -f action=notes -f note_action=publish -f note_id=alpha \
  -f note_revision=2
```

Leave `reuse_draft_from` empty when resuming the same revision. Set it only when
an intentionally prepared **new artifact revision** must reuse a specific earlier
unpublished revision's draft; it must be positive and less than `note_revision`.
`recover_record` remains available when an exact ID is already known. For
`uploading`, the retained `record_id` is reused. The selected package and creation
fence remain authoritative. A supplied ID
cannot replace a retained ID or trigger creation without a retained intent.
`action=publish` executes only the selected immutable request, with `retry_failed`
limited to that request. This applies to ordinary publication as well as recovery;
other queued requests wait for their own dispatch or scheduled drain, and other
failed requests follow the scheduled creation-recovery rule above or require
explicit retry for other phases.
Earlier request assets and delivery receipts are retained. Recovery uses the
existing Zenodo concept/draft checks and never submits a manuscript to Mathesis.
Existing collection links and producer identity stay in their original records.

Creation and metadata updates send the original title and creator-name punctuation,
preserving en dashes and consistency with earlier versions and the Mathesis title.
Creator names retain the existing family-name formatting. Only remote metadata
comparisons use Unicode NFC followed by ASCII mapping
of U+2018–U+201B apostrophes/single quotes, U+201C–U+201F double quotes and
U+2010–U+2015 hyphens/dashes. Thus Zenodo's U+2019 apostrophe rewrite is accepted
without changing what is sent. Accents, case, spacing, other metadata, immutable
manifests and artifact bytes retain their existing checks. A substantive mismatch
still needs inspection.

After dispatch, inspect the new private log and retained state: the exact version
must have `phase=published`, the original `record_id` and `package_id`, and its
published DOI. Check that the selected request is `dispatched`. A new delivery
failure fails that run and records `failed`. Subsequent scheduled drains apply
the creation or upload recovery rules above, report
`status=needs_attention` and list its request in private
JSON/status output. Public logs emit `processed`, `failed`, `remaining` and
`needs_attention` counts, with a count-only GitHub `::warning::` annotation when
`needs_attention > 0`. Previously recorded failures alone allow the Python
drain to exit successfully. The native delivery outcome still fails the job
while any work remains unresolved. A successful retry of the same request
records `dispatched`. If a different request recovered that revision, the
queue displays the old request as `recovered` and preserves its historical
receipt. Both paths remove the failure from the attention count. Other notes continue
through the scheduled queue independently.

## Sandbox pool admission and retirement

Keep the desired task kinds enabled in the root `kinds` map. In the private
configuration, assign each enabled kind to one entry in `sandbox_pool.groups`
or to the optional `sandbox_pool.local_kinds` list. Use known kind names once
each. Remove local kinds from every group, including hosted groups. You can
remove a group when all its kinds move to local execution. For example, this
`sandbox_pool` fragment leaves correspondence work on CMA.

```json
{
  "local_kinds": ["shortnote", "mathesis", "firstcontact"],
  "groups": [
    {"name": "mail", "kinds": ["reply", "research", "submission", "daily"], "max_sandboxes": 1}
  ]
}
```

Omitting `local_kinds` preserves existing routing. With local kinds configured,
a group may keep `"kinds": []` to retain its last healthy Sandbox. Removing the
group lets its Sandboxes retire once their live references are gone. If all
enabled kinds are local, you can use `"groups": []` or omit `groups`. Turn off
`prioritize_correspondence_notes` when removing the reply group. If `reply` is
local and `research` is enabled, include `research` in `local_kinds` too.
Research triage uses the reply group on CMA, so validation rejects a grouped
research route when replies are local.

For a kind in `local_kinds`, queued work stays local when it is unstarted or
when `execution_restart` is set and the only remaining execution handle is
`prompt`. A local hold can leave that field null. Handles archived in
`execution_history` do not count as current handles. The original kind takes
precedence over `prioritize_correspondence_notes` and research triage routing.
Local tasks use no CMA slots, quota shares, admission turns or credit probes. The
coordinator still supersedes covered answer continuations, checks paper and
lineage restrictions and records blocked work as `held` with a reason. It
repairs stale, mismatched or unavailable workflow pins on unstarted rows
against the current verified binding without waiting for a slot. Local routing
does not widen eligibility for re-pinning. Up to eight local requests can
be re-pinned per tick. Their successors inherit queue order and remain local.

Each unpaused tick checks up to 32 distinct locally routed rows across all
enabled local kinds. It alternates letters (`reply`, `research` and
`firstcontact`) with other rows, starting with a letter. When both groups
have work, letters get up to 16 checks and other rows get the remaining
checks. The letter cap still applies if fewer than 16 other rows are queued,
so some slots can go unused. Either group alone can use all 32 checks.

For a stable queue of L letters and R other rows, a full pass takes at most
`ceil(L / 16)` and `ceil(R / 16)` full ticks respectively. For example, 50
letters take four ticks even if they all stay queued. With that load, 900
other rows take 57 ticks, compared with 29 when no letters are queued.

The coordinator stops before the next row if the remaining tick budget falls
below `sandbox_pool.admission_reserve_seconds` (150 seconds by default).
Shortened ticks can extend those bounds. If two checks fit, both groups
make progress. After a partial pass through either group, the coordinator
saves its last visited `queue_order` in `pipeline_state`, under
`local_letter_cursor` for letters and `local_admission_cursor` for other rows.
Each group resumes after its own position and wraps to the start. A group
with no visits keeps its cursor. Checking every row in a group in one tick
clears its cursor. With no local candidates, including after removal of
`local_kinds`, the coordinator clears both cursors.

The tick reports the whole locally routed backlog, including rows
outside the 32-row window. `waiting-repin` counts every row whose workflow hash
differs from the current hash for its kind, plus any checked rows still waiting
for a verified binding. `queued` counts the remaining rows. The log omits zero
counts. For example, after eight repairs in a queue of 40 stale shortnotes,
the log shows

```text
local-kinds queued=8 kinds=shortnote
local-kinds waiting-repin=32 kinds=shortnote
```

Use `python3.12 -m managed.local_run list --kinds shortnote,mathesis,firstcontact`
and `python3.12 -m managed.local_run run --task TASK_ID` on a local machine.

A queued restart with a truthy `execution_restart` runs on the local executor
when its kind is in `sandbox_pool.local_kinds` and it has no live execution
handles except an optional cached prompt. Earlier handles are archived in
`execution_history`. Restart labels include `rate-limit-N`, `network-N`,
`source-staging-N` and `operator-staging-<digest16>`. A current result or
review still prevents local execution.

Existing CMA executions continue through provisioning, collection and cleanup.
A retry that retains a CMA handle, including an uncertain creation or
admission intent, stays on CMA. A retained creation intent keeps its
idempotency key and payload. CMA retries use the saved
`pool_group` when available, then the ordinary reply route if applicable,
then the first owning group. With no groups the pool is ungrouped. Normal
capacity limits still apply. Returning a kind to a group and removing it from
`local_kinds` makes both fresh tasks and queued restarts eligible for CMA again.

CMA auto-pauses a Sandbox after about 15 minutes without an Agent turn. When
health observes `paused` with a retained revive intent, it clears that intent so
the next revive uses a fresh numbered key, even if the earlier revival completed
and CMA paused it again. After a successful revive POST, the pool polls GET
immediately and every five seconds for up to 60 seconds, bounded by the remaining
tick budget; only a GET reporting `active` clears the intent and opens admission
in that tick. Optional `sandbox_pool.revive_wait_seconds` is a non-negative
integer (default 60, capped at 60); zero disables polling.

Groups may share Sandboxes: set `host` to another, non-hosted group's name and
omit `max_sandboxes` on the hosted group. It uses the host's creation quota,
replacement back-off and sleeping Sandboxes. Optional group `agents_per_sandbox`
caps that group's live execution and independent-review Agents in each Sandbox;
the existing total admission limit and reserved review slots still apply.
For example, a host and hosted group can each cap Agents at 8 inside a total
limit of 16. Status reports `live_agents_by_group` for every pool Sandbox.
Adoption names an owning group. Removing `host` restores separate placement
without changing existing Sandbox ownership or running tasks' recorded group
and Sandbox references.

Queued work takes turns by task group, including groups sharing a host.
The first queued group starts, and deferred groups resume in the order they
ran out of time. Each group keeps its existing priorities, including reply
and correspondence priority, automation parents, owners, queue position,
deferrals and downstream chain order. A full group or refused slot does
not block another group's turn. With zero or one group the order is unchanged.

`sandbox_pool.admission_reserve_seconds` is a positive integer (default 150).
The coordinator checks the remaining stage budget before queued admission
and again before claim. Below the reserve it records `budget-reserve` in
`admission-skips` and leaves the row queued. This allows time for both
provision and admit. Slow operations can still overrun. Existing provisioning,
`admitting` and `admission-unknown` work continues under the usual tick limit.

A healthy pool Sandbox admits its group's work up to `agents_per_sandbox`,
less the reserved review slot, however many Agents it has hosted.
The optional `sandbox_pool.memory_admission` block extends that count using
measured memory admission; omitting the block preserves fixed-count behavior.
Add this optional block inside the private configuration's `sandbox_pool`:

```json
"memory_admission": {
  "red_line_free_fraction": 0.2,
  "max_agents_per_sandbox": 16,
  "step_per_tick": 2,
  "reading_max_age_seconds": 900,
  "min_agent_bytes": 536870912,
  "oom_cooldown_seconds": 1800
}
```

Its defaults are a 0.20 free-memory red line, a 16-Agent ceiling (also bounded by
CMA's Workspace limit), a growth step of two Agents per tick, a 900-second
reading age, 536870912 bytes minimum per Agent and a 1800-second OOM cooldown.
`max_agents_per_sandbox` must be at least `agents_per_sandbox`.
For a fresh valid reading with free memory at or above the red line and no
cooldown, the limit is `min(ceiling, max(agents_per_sandbox, live_agents +
allowed_new_agents))`. The growth allowance is bounded by the step and estimates
each Agent at `estimate = max(min_agent_bytes, used / live_agents)` (the minimum
when no Agents are live). Growth above the fixed count must satisfy
`max(used, peak) + n * estimate <= (1 - red_line_free_fraction) * memory_bytes_limit`;
a null peak uses current usage. The fixed count
remains the healthy baseline even when the memory estimate permits fewer slots.
Thus three live Agents with a fixed count of ten and a growth allowance of two
get a limit of ten; ten live Agents can grow to twelve, then fourteen and sixteen
on subsequent ticks if memory permits. Same-tick reservations consume the frozen
growth allowance; completions cannot refill growth above the fixed count.
Review reservations and all other admission gates still apply; group counts
are unchanged.

Below the free-memory red line, the limit is the current live count, so no new
Agents are admitted even below the fixed count. When all live Agents leave,
discard that red-line admission restriction and use the fixed count because
their memory has been released. During OOM cooldown the limit
is `min(live_agents, agents_per_sandbox)`, also admitting none. These limits
control admission and do not terminate existing Agents.

One live ledger Agent supplies `GET /api/v1/agents/{id}/resources` per pooled
Sandbox per tick, with a two-second I/O budget and no inventory request. Rust
validates the reading, computes the budget and detects increases in kills or
allocation failures. Those increases block new Agents for the cooldown, even
if later reads fail. A reading must include `sandbox_id` matching the pool entry.
On failed or invalid reads, a fresh saved reading retains
`min(agents_per_sandbox, saved_decision.admission_limit)`; without a fresh saved
reading use `agents_per_sandbox`. Active OOM cooldown still admits none, including
in an empty Sandbox. A missing, slow or malformed native policy response also
uses the fixed count; configuration validation runs in the existing config check.
The existing `outreach-creation-recovery` binary also hosts this policy: rebuild
it with the command above when installing this engine revision. The latest
reading, timestamp, cooldown and decision live in `pipeline_state` under
`sandbox_pool_memory`, pruned to current pool entries and the failed/cleanup list.
Compact `sandbox-memory` tick log lines show source,
reading age, bytes used/limit/peak, free fraction, CPU limit, live Agents,
decision reason, fixed count, ceiling, effective `admission_limit`, the frozen
`allowed_new_agents` growth allowance, `remaining_admissions`, placements and
cooldown beside `admission-skips` / `tick-budget`,
once per Sandbox at the end of the tick.

For rollout, enable with `step_per_tick: 1` first. Watch `kills` and
`allocation_failures` per Sandbox, then raise `step_per_tick` to `2`.

`agents_placed` is usage telemetry only. The pipeline is continuous: each
configured group keeps its last healthy Sandbox whatever the queue holds,
including an empty queue, a paused coordinator or only disabled kinds. A
CMA-paused last Sandbox is revived for work. That Sandbox leaves the pool only
through the corrupt, stalled, failed and removed-group paths, and the group's
next task creates its replacement. A surplus healthy Sandbox beyond the group's
last one retires after its group has had no queued, provisioning or running
work, no pending review and no creation in flight for the idle period
(`OUTREACH_POOL_IDLE_PAUSE_SECONDS`, default 600). Every row of the group
counts, whatever the coordinator pause, kind enablement or hosted-review switch
says; those switches govern admission only. A pool without configured groups
retires idle Sandboxes the same way. Running Agents are never stopped or moved.
The former `rotate_after_agents` and `quota_blocked_max_agents_placed` keys are
unused; they remain optional and are still validated as positive integers.

Pool health uses a single window of up to 60 seconds per Sandbox, including
inventory pages, resource probes, checkpoints and cleanup. The remaining
stage allowance and the final save reserve can shorten it. Each call uses
the shortest of the remaining window, the provider limit and
`sandbox_pool.health_call_seconds` (a positive integer, default 15).
Confirm the default against measured CMA call latencies. DNS resolution
can delay a Python timeout beyond the requested limit. Late replies
cannot authorize admission or prove cleanup.
Local evidence of a running task still restarts that Sandbox's idle grace.

For units lasting at least five seconds, `pool-health-slow` reports a short
Sandbox hash, elapsed time, CMA time and checkpoint time. For example,
`pool-health-deferred 3 max_streak=6` means three Sandboxes were deferred and
the longest run was six consecutive health passes. The ledger stores counts
by full SHA-256 digest in `sandbox_pool_health_streaks`. The first ten hex
digits identify the Sandbox in diagnostics and the `cma-sandbox-health`
operator check raised at six passes. Priority retries continue. The next
pass that does not defer that Sandbox clears its count and health check.
Cleanup and replacement checks remain independent.

`sandbox_pool.revive_stall_seconds` is a positive integer (default 7200).
A Sandbox reporting `reviving`, or `lifecycle.operation.purpose: revive`,
with `lifecycle.result.state: recoverable_pending` and `continuing: true`
is broken once `lifecycle.operation.started_at` reaches this age, including
after a phase change such as `runtime_provisioning` to `checkpoint_verification`.
Only when `lifecycle.operation` is absent is a supplied top-level `operation`
used for compatibility. Numeric Unix seconds and ISO timestamps are accepted.
A nested `lifecycle.interruption` persisting for the same bound also marks an
incomplete revive as broken, using the operation start time or, if absent,
`lifecycle.interruption.detected_at`. No other interruption timestamp fields
are inferred. Absent a provider timestamp, the first observation starts the
clock. Interruption metadata alone never marks a Sandbox as broken: active,
paused and pausing Sandboxes without a revive operation remain healthy even
with old interruption records. Recovery before the bound clears the observation.
Missing or future timestamps never establish an already-expired deadline.

Health drains broken entries into the existing failed-Sandbox cleanup path,
preserving group identity. Such an entry does not count as a group's healthy
Sandbox. Retirement requires `retire` in CMA's current
`lifecycle.result.actions` (falling back to `lifecycle.actions` only when the
result action list is absent). Live task references, foreign Agents and
additional workspaces retain their
existing reconciliation protections. Tasks on the drained Sandbox use ordinary
Sandbox-failure recovery. The next eligible task creates replacement capacity
through the normal create path in its own group.

A replacement create refused with HTTP 429 records a
`cma-sandbox-replacement` pool operator check with the reason and retry time.
It keeps the task, original create key and group reservation, retrying after
60 seconds with exponential backoff capped at one hour. This quota wait
survives restart and the first-Workspace timeout. Existing healthy capacity
remains usable while replacement creation backs off. Successful replacement
creation clears its group's replacement checks; cleanup checks remain independent.

## CMA cleanup observations

A timed-out Agent write leaves its original handle and key in the cleanup
intent for the next tick, even if a later health unit fails. During pool
health a Sandbox reporting `retiring` after a lost DELETE reply is observed
for up to 24 hours before an operator check. A recorded DELETE refusal still
allows the next numbered retry after the Agent and Workspace checks pass.

Idle `ready` and working Agents must first be observed stopped. A
`409 agent_not_ready` stop refusal for a terminal Agent
does not consume a cleanup attempt. An accepted Agent DELETE is persisted and
followed by GET observations of its original ID, even if inventory omits it or
CMA continues to report its old status. Observations do not consume the three
refusal attempts. After 24 hours without completion, or a terminal observation
refusal, cleanup raises an operator check. Transient read failures retain the
acceptance and the observation deadline.

On stop or DELETE, `409 agent_not_ready` gets up to 12 retries on the original
Agent after 5, 10, then 20 minutes per retry, separate from the three refusal
attempts. Cleanup waits through revival. A failed or retired Sandbox cannot
revive and does not delay ordinary retirement.

A legacy task check caused solely by these refusals re-arms once when the
Agent is ready, or when a stopped or terminal Agent has an active Sandbox.
An earlier operator acknowledgement remains part of the key and permits the
same single re-arm. Failed or inconclusive probes leave the check in place
and schedule the next probe six hours later. A bare 404 can indicate a
routing fault. During a retry wait, an unclassified Sandbox 404 raises a
routing check on the same six-hour cadence. If the Sandbox is confirmed
gone while the Agent remains readable, verify its Agents manually.
Only an Agent reporting deleted, an HTTP 410 on its GET, or a classified
resource-gone response clears the Agent check. The coordinator logs
`cleanup-probe-gone <task>` after saving that change. Owned Sandbox cleanup
remains separate.

The Python coordinator logs `cleanup-rearm <task> agent_not_ready` for a legacy
re-arm and `cleanup-rearm <task> unclassified-404` when a positive probe clears
a routing check. It reports occupied slots as `pool-agents live=<n> retiring=<m> stuck=<k>`
each pool tick. Python owns the live tick and has the final ledger and pool
inventory together. Rust policy calls and stage replays see partial snapshots,
so only the coordinator emits this aggregate. `live` counts active work and
reservations, including active rows with stale checks. `retiring` counts
finished tasks awaiting stop. `stuck` counts occupied inactive rows with a
cleanup `operator_check`. An accepted stop frees the slot even while CMA lists
the Agent.

Checked pool Agents remain observable on the retained-entry recheck cadence
(six hours). A resource-gone GET clears their checks from the Agent outcome,
Sandbox cleanup entry and status projection. A legacy task-owned Sandbox with
other Agents is retained, and raises a check after 24 hours. Signed check clears
retain an acknowledgement digest in subsequent lifecycle keys so retries cannot
reuse keys from an earlier refusal cycle.

## Publication discovery from mail

Receipt reconciliation reads arXiv notices and explicit public arXiv links in
incoming correspondence. After checking the public record, a paper naming every
configured `identity.team_authors` member can enter the existing publication
catalog without a private submission-board row. The catalog receives public
title, complete author order, abstract summary, date, identity and revision only.
Private message identifiers and correspondence remain outside that projection.
Known submission rows retain their separate reconciliation, and table writes
use `managed.data_writes` on the configured private data branch. The existing
Pages feed projection and delivery publish the result.

Discovery uses the bounded incoming-mail listing and its `uniqueBody`, without
reopening whole conversations or inspecting drafts. Every public arXiv link in
a message is considered. Duplicate identities within a message share a public lookup using the highest
requested version; already verified board versions are skipped during replay. An unavailable or unverified public record
is reported as deferred while other verified papers continue to the catalog.
Later scheduled passes retry deferred identities through the explicit retry queue
and periodic full-sweep policy described below.

### Incremental submission receipt state

The Rust writer stores its cursor separately in **`tables/submission-sync.json`**,
as pretty-printed JSON. The operator-edited `tables/submissions.json` and its
reading view change only when board content changes. A typical completed cursor is:

```json
{
  "last_full_sweep": "2026-11-12T00:00:00Z",
  "watermark": "2026-11-12T00:00:00Z"
}
```

Rust validates RFC 3339 timestamps, scan boundaries and completed IDs. View and
maintenance paths perform a pure read-only shape check of historical embedded
state, without requiring a native binary. This includes Coverage, foundation,
local registry validation and rendering. The writer migrates a historical offset
scan by starting a fresh full sweep; it never resumes its saved offset.
Maintenance accepts the optional cursor file in the table inventory.

Every run advances the incremental `scan` first. Normal incremental scans start
at `max(live_since, watermark - 48 hours)`. A separate `sweep` starts from
`live_since` when 24 hours have passed since the last full sweep's cutoff, and
advances only with the remaining message/time allowance. An unfinished daily
sweep keeps its own fixed cutoff across runs and never postpones incremental
mail. Bootstrap from `live_since` also establishes the first full-sweep cutoff.

Both cursors query Inbox with `receivedDateTime ge <cursor>` and
`receivedDateTime le <fixed until>`, ordered by `receivedDateTime asc`. Each
unfinished cursor contains `since`, `until`, `completed` (the message IDs
completed at exactly `since`), and `full`. No Graph nextLink is persisted.
Removing an earlier message cannot shift the next run past an unseen receipt.
For timestamp ties, the transport uses ephemeral Graph links within a run to
pass completed IDs, checking the Rust budget between reads. The completed-ID
set can exceed 100 when many messages share a timestamp.

Each run handles at most **100 messages/retry entries**, shared between the
incremental scan, deferred lookups and daily sweep, with a **25-second**
cooperative listing/verification allowance. Provider reads have at most
**10 seconds** and no in-call Graph retry; Rust admits a lookup only when its
full allowance fits. When the budget expires within a message, its verified
updates and catalog additions are retained. The cursor's `partial` object
stores that message's ID, receipt timestamp and completed arXiv identifier/version
keys. The next run resumes the remaining identifiers. Budget exhaustion creates
no provider failure. Ordinary mail also advances the cursor. A crash loses only
the unpublished batch. An exceptionally large timestamp tie still requires
rereading the completed prefix; health counters expose a prefix that consumes
the entire run allowance.

Failed lookups are held in a separate `pending` queue. Runs advance the
incremental scan, then the due daily sweep, then at most **four retry lookups**
using the remaining count/time allowance. Retry failures cannot consume the
daily sweep's allowance before it progresses. A queued identifier is left to
this retry lane when an incremental scan or full sweep sees it again; a newer
version can still receive its first lookup. Within the queue, the earliest due
identifiers go first. Each identifier waits **15 minutes** after its first
failure, then **30 minutes, 1 hour, 2 hours**, doubling up to **one day** after
successive failed runs. The schedule is derived from recorded failure count and
latest failure time, so waiting runs do not rewrite retry records. Expired
unrelated entries are excluded before lookup and removed at the end of the run.
Retries never hold back the incremental watermark. The
queue records the identifier/version, receipt timestamp, ownership evidence,
reason, first/latest failed-lookup times, number of distinct failed runs and
last run identity. Multiple observations in one run count once. Only identifiers
on the submission board or uniquely matched to our submission receipts can
enter **arXiv receipts needing attention**, and only after actual failed lookups
in distinct runs span at least **14 days**. Receipt age alone and elapsed time
without another failure do not qualify. The board states the recorded failure
count and first/latest times. Unrelated public references never enter attention;
their retry records expire 14 days after the first recorded failure. A verified
record clears its retry and attention entry. Old receipt-age fences are not
accepted as failure history.
Pure watermark advances are saved no more than hourly; cursor/partial progress,
retry-history changes, full-sweep completion and board/catalog changes are saved
immediately.

Before staging, the Rust Git adapter fetches the configured data branch and
builds an immutable commit on that remote tip through an isolated index. It
preserves independent catalog registrations using a three-way JSON merge and
refuses conflicting edits. Board or cursor changes made by another writer
require a fresh reconciliation. A non-fast-forward push gets one fetch/rebuild/
push retry; other rejections do not retry. Only a successful push activates the
published tree. Activation preserves unrelated working changes. No force push
is used. The Python subprocess starts its own process group and kills the group
on timeout or interruption, including Git and credential helpers. The remote
commit remains the recovery handle if publication succeeds before interruption.

Receipt run logs have a `-submissions.log` suffix within the existing private
workflow/run retention scheme. Rust lists Release assets through the paginated
assets API, reads the latest receipt summary and emits
`receipts-health` with `consecutive_failed`, `consecutive_no_progress` and
`history_available`. Failures and unfinished scans with no completed messages
or identifiers are visible even when no cursor can be pushed. Idle completed sweeps reset the
counts; unavailable history is explicitly reported. Public lines contain only
aggregate timings and health counts; mailbox IDs and cursor details stay private.

The receipt step remains capped at **60 seconds**: batch 25 + publication 15 +
previous-log read 5 + retained-log I/O 5 + startup allowance 3 + margin 2 =
**55 seconds**, leaving another **5 seconds** inside the cap.
Retained-log I/O uses the existing artifact deadline. The subprocess publication
limit includes fetch, staging, both possible push attempts and activation.
With the default budget, shared work ends by job second 630. Longer
preparation leaves zero shared time at tick start. The final save takes
priority over receipts, feed synchronization and the final quota check.
For example, if work stops at the default cutoff of 720 seconds and the
save takes 150 seconds, at most 210 seconds remain in the 18-minute job.
The optional steps may run out of time. Check `tick-save-reserve` and
`tick-phase final-save` when diagnosing a timeout.

## Mail HTML and quoted replies

The reviewed packet's plain-text body remains the review and receipt identity.
Delivery renders it to escaped HTML paragraphs in the owner's Outlook style.
`mail.html_style` defaults to Aptos at 12pt in black, with the fallback fonts in
`managed/config.example.json`. The only permitted CSS properties are the ordered
`font-family`, integer `font-size` (6–36pt), and `color:rgb(r,g,b)` (0–255).
URLs remain visible text. Changing this presentation setting does not rewrite
reviewed packets or existing packet hashes. Tabs expand at eight-column stops;
leading spaces and repeated space runs render as `&nbsp;` sequences. Each internal
blank line (including whitespace-only lines) retains an empty paragraph. Line-end
spaces and trailing empty paragraphs are deliberately dropped.

New letters use Graph's HTML body. Replies use MIME with plain-text and HTML
alternatives and preserve `In-Reply-To`, `References`, `Thread-Index`,
`Thread-Topic` and the attempt header. Owner drafts (including replacements)
contain only the reviewed letter: the plain alternative is the reviewed body,
and the HTML alternative is its rendering. Outlook's reply composer appends the
original at send time; a quote embedded in a Graph-created owner draft would
appear as editable letter text. `create_draft` therefore requires an explicit
`quote_source` keyword: owner saves/replacements pass `False`; engine sends and
the engine-send acceptance command pass `True`.

Only engine-sent replies whose To/Cc recipients all participated in the source's
From/To/Cc include the answered message's quote. Adding any new recipient omits
the source in both MIME alternatives. The thread read supplies the source text; one identity-checked source GET requests HTML using
`Prefer: outlook.body-content-type="html"`. Owner drafts read that source with
the ordinary text preference for threading headers. All reads retain immutable
IDs. The HTML quote matches the owner's Outlook block: `appendonsend`, the 98%
rule, the Calibri 11pt From/Sent/To/optional Cc/Subject header, its spacer, and a
`div` containing the original HTML body fragment. Document wrappers and the
head are removed while retaining safe raw fragment tokens. A body or content element
terminates an unclosed head. The tokenizer drops all HTML5 comments (including
abrupt, bogus and unterminated comments) and escapes malformed tag openers.
It removes script, style, textarea, title, xmp, iframe, noembed, noframes,
noscript and plaintext elements with their whole contents, as well as
link/meta/base elements, event attributes, javascript URLs and CID images.
`mail.max_quoted_html_bytes` defaults to 262144 UTF-8 bytes and accepts
integers from 0 through 262144; an oversized source or filtered fragment falls
back to the source's plain-text quote rendered as escaped HTML. The encoded MIME
request must fit Graph's 4 MiB upload bound or creation stops before upload.
Subject has no following line break. Empty Cc is omitted in both alternatives.
The plain quote uses the same fields after 32 underscores. The letter has no trailing empty paragraph.

`mail.display_timezone` defaults to `Asia/Singapore`. Both implementations use
the same explicit fixed-offset table: `Asia/Singapore` (UTC+08:00), `Etc/UTC`,
`Etc/GMT`, `Etc/GMT+1` through `Etc/GMT+12` (UTC minus that many hours), and
`Etc/GMT-1` through `Etc/GMT-14` (UTC plus that many hours). These are exact,
case-sensitive IANA names; all other values are rejected, including DST zones.
The table applies modern fixed offsets at every date and does not model
Singapore's historical offset changes. Neither implementation consults the host
zone, locale or tzdata. Sent uses the source's `sentDateTime`, falling back to
`receivedDateTime`, formatted in English as, for example,
`Tuesday, December 1, 2026 8:58 AM`, with no leading day/hour zero or seconds.
An absent timestamp renders empty; a malformed nonempty timestamp is rejected.

New HTML letters carry `x-outreach-body-format: html-letter-v1`; engine replies
with a source quote carry `html-quoted-v1`. This survives Graph's text preference
and selects the same documented comparison on both packet text and readback:
CRLF becomes LF, NBSP becomes space, horizontal space/tab runs become one space,
each line is stripped of edge spaces, every run of one or more blank lines
becomes exactly one blank line (`\n\n`), and edge newlines are removed. Single
newlines stay single, so paragraph merges and splits remain owner edits.
Leading indentation is ignored because Exchange's text projection may add
spaces at paragraph edges. This does not rewrite packet bytes or hashes.
Unmarked legacy plain-text letters
retain exact comparison after the existing CRLF/trailing-newline handling.

Owner drafts and unquoted letters compare the full letter, including any pasted
From/Sent/To blocks. Only `html-quoted-v1` permits a quote. After checking the
source identity, the adapter recomputes both the plain quote and the visible
text of the filtered HTML quote. The complete reviewed letter and the exact
source header must match under the HTML normalization above. The header starts
with 32 underscores and includes From, Sent, To, optional Cc and Subject in
order. A generic header pattern never ends the reviewed letter.

Exchange can project third-party HTML differently from the local converter.
Below the matched Subject line, the comparison ignores blank lines and lines
consisting entirely of underscores (rendered `<hr>` rules). This permits
extra spacing around rules and sender banners. The order, boundaries and
content of all other lines must match a complete recomputed projection.

The adapter checks both the visible HTML text and Exchange's `label<href>`
form. It builds the latter from the filtered HTML actually included in the
reply, appending each target at the end of its own anchor label, including
multiple anchors on one line. A label must differ from the URL and end in a
non-whitespace character other than `<` or `>`. The anchor must have one
`href`. The fragment's URL normalization decodes HTML entities once and
removes characters U+0000 through U+0020. Only `http:`, `https:` and `mailto:`
qualify, with a nonempty remainder free of whitespace and angle brackets.
Scheme recognition ignores ASCII case. The projected target must then match
exactly, including case, path and query.

An angle-bracketed URI in the quoted body requires an HTML-derived match,
even if the plain alternative contains the same URI. No targets are stripped
from readback. Added, moved, reordered or changed targets reject the draft.
A rewrite such as Microsoft Safe Links also rejects it. When the size cap
selects escaped plain text, any literal `<href>` in that text must stay
unchanged. The discarded HTML cannot authorize a target.

Known limitations include `label <href>` with a space and targets on a line of
their own. Neither form is accepted as an anchor projection. The offline
fixtures model the directly attached form only.

Failed creation/readback removes the newly created draft after checking that
its immutable ID still denotes a draft, regardless of attachment size. A failed
cleanup retains an explicit error and operation handle.

Follow-up: the quote suffix is recomputed at readback from the current
configuration and code. Changing `mail.display_timezone`, `mail.html_style` or
the sanitizer between send and a crash-recovery lookup can change that suffix;
a resulting readback mismatch leaves the entry for operator check rather than
resending. Retain this behavior when changing presentation settings or code.

Offline tests exercise synthetic Graph requests, parsed MIME and Python-first
presentation scenarios. The owner's real Outlook observations on 2026-12-03
establish the target markup and draft behavior; these offline tests verify the
implementation against those observations without accessing a live mailbox.

## Close a superseded owner draft

For an unsent `owner-draft` marked `draft-missing-not-sent` or `sent-ambiguous`,
stage a signed request with the later letter's exact Internet Message-ID.

```sh
python3 -m managed.control owner-draft-close --task TASK_ID \
  --superseded-by '<later@example.invalid>' --reason 'Answered in a later letter'
```

The writer checks the pinned revision, confirms the draft is absent from Drafts
and verifies a later message from the owner in Sent Items with a shared
conversation or recipient. It records `superseded` in the ledger only.
Mailbox read failures leave the request pending for retry.

## Re-derive a held first contact

When a grouped first-contact task is held because its address is outdated, use
`python3 -m managed.control firstcontact-rederive TASK_ID --reason 'Registry address superseded'`.
The coordinator accepts only a held grouped first-contact task, records the
reason on its superseded history, and lets the next pipeline reconciliation
derive a replacement from the current registry.

## Close an owner question

To close reviewed reply or research questions without requesting another CMA
round, take the task ID and result hash from the `user_questions` section of
`work`. Create a decision envelope with these fields.

```json
{
  "schema_version": 1,
  "task_id": "reply-fixture",
  "result_hash": "<result_hash reported by work>",
  "action": "close",
  "reason": "The correspondent withdrew the request.",
  "evidence_ref": "fixture:withdrawal",
  "reviewer": "local-claude-loop"
}
```

Compute the hex HMAC-SHA256 of the envelope serialized with
`managed.queue.canonical`, using the same key as signed answers and reviews.
Add the hex digest as `signature` and stage the signed file with
`python3 -m managed.control decision /path/to/decision.json`. The coordinator
checks the signature and result hash and accepts closure while the task is
`awaiting-user`. It records `question-closed` with the reason and evidence
reference and discards any unsent letter in that result. The closure appears
in `work.user_questions_closed`.

## Methodology paper versions (Zenodo, then Mathesis)

`.github/workflows/methodology-publish.yml` publishes one immutable version of a
`mathesis-papers/<name>` methodology repository with that repository's own
`scripts/publish_version.py`. It is a separate `workflow_dispatch` entry in the
`outreach-control-single-writer` group with `environment: outreach-runtime`, so it
never rotates the NyxID refresh token concurrently with the Coordinator, and it
never writes the outreach ledger, `tables/publications.json` or the mail queue.

Inputs: `repository`, the full `commit`, integer `version`, `version_label`
(`v1.0`), optional `previous_version` and `previous_zenodo_record_id` for later
versions, optional `existing_zenodo_doi` for recovery, and `mode` (`dry-run`
default, or `live`). `dry-run` packages `paper.pdf` and `source-v<N>.zip` and
prints their sizes and SHA-256 without credentials. `live` refreshes the hosted
NyxID session (`managed.hosted credentials`), passes its operator access token
as `MATHESIS_TOKEN` and the repository `ZENODO_TOKEN`, publishes to Zenodo first,
waits for the public record, delivers the same two files to Mathesis with
`paper.archive_doi`, and reads both back. The receipt is kept as a workflow
artifact.

The shared writer queue retains this explicit publication request while routine
ticks coalesce separately. If Zenodo published but Mathesis
delivery failed, re-dispatch with `existing_zenodo_doi` set to the exact-version
DOI from the receipt; never re-run `live` without it, or a second deposit is
created. Example for a later version:

```sh
gh workflow run methodology-publish.yml -f commit=<sha> -f version=2 \
  -f version_label=v1.1 -f previous_version=1 -f previous_zenodo_record_id=<id> -f mode=dry-run
```

## Refusal records and replies

A table-3 refusal stops new first contacts and collaboration invitations to that
person. It stops replies in an existing conversation unless the operator has read
the person's own words and recorded `"allows_replies": true` on the record (they
only declined a collaboration and did not ask to stop correspondence). Scope labels
are not evidence: many records carry the import default
`new-outreach-and-collaboration-invitations`. With `allows_replies: true`, intake
classification, the conversation gate, mail-thread registration and the reply
recipient checks let a reply through, both to another participant (the refuser stays
on reply-all) and to the refuser's own later message; such a reply must not carry the
Mathesis invitation (`A recipient declined collaboration; remove the Mathesis
invitation`, held for review). First contacts honour every active refusal.
`registry.preflight` reports `refusal_ids` (all active matches) and
`reply_refusal_ids` (matches that block replies); the Rust mirror uses
`registry::reply_refusal`.

Direct short-note collection is opt-in. `note_chain` is an object whose
`enabled` and `firstcontact` members must be JSON booleans; `mathesis` accepts
`true`, `false`, or `"shadow"`. Configuration loading rejects other values.
Omitted members and an absent section mean false. The example keeps all three
false. `enabled: true` with either `mathesis: true` or `mathesis: "shadow"`
invokes the native `outreach-note-chain` bridge. `firstcontact` is reserved for a subsequent PR and
has no effects here. The standing publication decision, Mathesis deliver mode,
owner/authorship rules, exact signed final PASS, complete non-trivial closure,
and explicit Oracle Pro first-known/prior-exists evidence still apply. A Lean
source URL must pin a public GitHub commit; an unpinned `.lean` reference holds
the new chain.

The coordinator builds the native helper with creation recovery. It downloads
immutable reviewed Release artifacts, runs the existing PDF/ZIP validator,
applies Rust edits atomically against the task revisions and complete input
snapshot, and force-saves before acknowledging a POST. The claim, collection
coordinate and immutable request hash precede any POST. Receipt readback verifies
both public files. Unknown effects, invalid native output and failed saves stop
execution without a Python policy fallback. Errors appear under `note-chain` in
the existing private connector diagnostics.

Gate refusals persist once under `note-chain-blocked:<task-id>` in private
`pipeline_state`, separately from task claims. The digest binds the result,
signed review/workflow, engine source revision, gate configuration, deciding policy tables, related rows,
coverage and reservations. Reviewed metadata identities survive in the cache so
an unchanged refusal needs neither artifact downloads nor metadata rescoping.
Shadow `would-deliver` evaluations use the same cache and digest. Changes to
unrelated Mathesis tasks, sent replies or operational configuration do not
invalidate that note's cache. Metadata-only identities and the stable work ID
trigger a fresh full-ledger projection before selection; the projection retains
related gates, sent revision evidence and that work's predecessor handles.
Each continuation checks the current snapshot, including predecessor progress
from earlier in the same tick. Any deciding-input change re-evaluates the gates.
Transport failures and bad downloaded/public bytes remain retryable observations.
Cache writes use the ordinary end-of-tick save; only delivery intent and effects
need forced persistence. Losing an unsaved cache causes recomputation. The
compact and tick status field `note_chain_refusals` retains per-reason counts
from matching cached results/reviews/claims after transient connector errors clear.

The native policy assigns the note chain its own 10-second cooperative allowance,
including planning and continuations. Native calls and artifact I/O use the
remaining allowance as their timeout. It runs before the pipeline stage starts
its separate dedicated reconciliation slice. An already running operation may
finish beyond the allowance; no further note operation starts after it expires.
Every unfinished or unstarted shadow candidate is reported as `deferred` in the
private artifact and aggregate counts. Deferred work resumes on a later tick.
Aggregate reduction and the private artifact upload have a separate bounded
10-second reporting window, so evaluation expiry still leaves time to report
deferrals. Neither window consumes the reconciliation slice.

With `mathesis: "shadow"`, Rust uses the same gates, immutable downloads, hash
checks, PDF/ZIP validation and envelope construction as enabled delivery. It
returns the intended envelope before any claim, reservation, child supersession,
POST or reading-link write; no task row changes. The legacy path continues to
own and process its versions. The public tick log contains one
`note-chain-shadow` JSON aggregate: counts for `would-deliver`, `claimed`,
`deferred`, and refusals by fixed reason class. All candidate IDs, work IDs,
versions, predecessors, individual refusal records and intended envelopes go
only to the private run artifact. Unknown fields remain null when a gate refuses
before metadata or predecessor selection.

Full intended envelopes contain file descriptors, never file bytes. Each shadow
pass uploads a JSON artifact with schema `outreach.note-chain-shadow.v1` through
the existing private run-log channel. Download the `run-log-*.log` asset for the
coordinator run from the private control Release; its `candidates` entries hold
the envelopes. The artifact is valid JSON capped at 2 MiB. Candidates that do not
fit are counted in `omitted_candidates`; aggregate counts still cover every
planned candidate. Retention is the last **3 runs per workflow**, shared with
the existing run logs. Download it promptly before subsequent ticks rotate it out.
An upload failure appears as `note-chain-shadow-artifact` in private connector
diagnostics. Switching shadow to `true` makes the next eligible pass claim and
reserve normally; shadow creates no ownership to recover or undo.
Switching `true` to `"shadow"` reports already claimed, in-flight, conflicted or
completed deliveries as `claimed`, with their frozen handles, rather than
`would-deliver`. It performs no downloads or delivery effects for those rows;
restoring `true` resumes the original intent.

A claimed exact version owns its Mathesis delivery across ticks and toggle
changes. It cannot create another legacy packaging child. Only provably unstarted
queued children are superseded; selections and started/uncertain children retain
their original handles. Earlier pending collections finish first; revisions use
the greatest verified collected predecessor. Historical selections are never
redelivered. Disabling either switch stops native progress; frozen claims and
receipts remain for resumption when both switches are restored. Zenodo continues
through the existing publication service independently, including later DOI
updates. This PR does not add first-contact assessment, drafting or mail sending.
