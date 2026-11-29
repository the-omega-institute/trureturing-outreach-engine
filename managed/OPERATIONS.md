# Operations

The hosted coordinator and data writers share a concurrency group. Staged
requests and reviews are immutable Release assets. A review binds the workflow
hash and exact result. Force-save the original intent before an external effect
and reconcile uncertain outcomes through the original handle.

The hosted jobs use `OUTREACH_DATA_TOKEN` for private checkout and Release access.
Set `OUTREACH_DATA_REPO` and `OUTREACH_DATA_BRANCH` to select its writable
branch. Place the operational `config.json` and operative `policy/` in that checkout. Use
`managed/config.example.json` to see the configuration structure. Public job
output contains timings and statuses. Detailed logs are retained in the private
control Release. Pull request checks use fixtures and the example configuration.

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

The coordinator keeps its 540-second tick budget and 15-minute schedule.
Advance-stage readers reuse a snapshot until a task-table write or a write
through another SQLite connection invalidates it. Process-local SQLite TEMP
triggers track direct task writes; a Python connection epoch invalidates
snapshots on rollbacks and failed statements, including savepoint reuse,
without changing the persisted ledger format. Empty Mathesis passes inspect
delivery fields before loading the full ledger; unfinished legacy migration and uncertain delivery handles
still follow their original recovery paths.

For authorized local inspection, run `python3 -m managed.control status`,
`python3 -m managed.control work`, or `python3 -m managed.control reviews`
with the configured private data checkout and an authenticated GitHub CLI.

## Daily judgment over held replies

The hosted coordinator rebuilds a private reply holding pool on each tick. It
reuses the existing Inbox listing and conversation readbacks, Sent recording,
and reply-task mailbox history; this pass makes no additional mailbox calls.
An unanswered latest correspondent message enters after
`holding_pool.stall_hours` (default 48) when the latest reply task is held,
has failed after recovery, or returned no-reply for an earlier incoming message.
Any task still in flight in that conversation suppresses pooling. Automated,
postmaster, no-reply and our own senders are ignored. A deliberate no-reply
judgment for the same message stays closed. Refusal and paused-line holds enter
as judgment context, with the gate attached; they cannot be restaged through an
active gate. Owner-controlled people or participants and owner placeholder
drafts never enter the pool.

The uncovered-message safety net reuses that same observed Inbox listing. It
considers unreferenced incoming messages within `holding_pool.lookback_days`
(default 21), after `holding_pool.uncovered_hours` (default 12). It applies the
same participant, owner, refusal and placeholder boundaries, counts gated
messages, and puts an eligible conversation's latest incoming message into the
pool. It does not bypass intake or stage mail automatically.

At or after `triage.hour_utc` (default 01:00 UTC), once per UTC date, a nonempty
pool stages one research request tagged `kind_tag=triage`, using reply-lane
capacity and the ordinary CMA lifecycle. `triage.max_items` (default 15) selects
the oldest entries first. An outstanding judgment task prevents overlapping
daily passes. Each private entry contains the source task, conversation, age,
gate/hold reason, previous result, checkpoint references and available mailbox
evidence. Large entry lists use the existing verified private input offload.
The Agent writes no mail. It returns one `restage`, `ask_owner` or `keep` action
for every entry, under the contract in its immutable request. The ordinary
independent reviewer receives a judgment-specific rubric and reviews the exact
actions, conversation evidence and preserved artifacts.

Only an exact current PASS permits applying actions. The coordinator rechecks
the latest incoming message, source result, in-flight work and current gates.
`restage` uses inbound staging/hydration and retains the prior result, selected
checkpoint references and owner answers. Its fixed engine instruction asks for
completed work with available inputs, a request for a genuinely required item,
and no promises of unfinished work. The continuation still requires its own
review and all existing delivery/routing gates; owner-routed letters go to
the owner's Drafts. `ask_owner` uses the existing reviewed question surface,
including its source task, correspondent wait, hold reason and brief. Actual
owner answers use the existing decision/continuation path and receive another
review before any restage. `keep` records its reason until a new incoming
message arrives. A restaged continuation that holds or fails again creates one
entry in the existing owner operator-check section and is never restaged again
for that message. Per-message action records and immutable requests are written
atomically; a lost snapshot save replays the original handle. Continuations retain
the exact triage PASS as their parent authorization, rechecked at admission,
result acceptance and delivery; revoking or changing that judgment stops them.

`holding_pool.max_tasks_per_tick` (default 200) bounds task-data inspection with
a persisted rotating cursor. Retained task evidence may predate the Inbox
lookback, so old held replies remain eligible. `max_messages` (default 2000)
bounds cached observations, preserving the latest message of each conversation
before older context; `max_entries` (default 500) bounds the pool. These bounds
limit the inventory to retained evidence; increase them if the installation's
active conversation volume requires it. The pass also observes a dedicated
10-second cooperative tick slice. `paused`, disabled automation,
`triage.enabled=false`, or disabled reply/research kinds prevent scheduling;
pause and disabled triage also prevent action application.

`status` and the public tick summary expose only integer `reply_holding`
counters: stalled conversations, pool entries, uncovered messages, gated
uncovered messages, triage tasks staged, restaged continuations and owner-visible
escalations. The first four are current inventory counts; staging counters are
cumulative, and owner-visible escalations count recorded questions and repeat
holds. Conversation content and action details remain in the private ledger
and `work`/owner todo views. The scheduling/application stage is Python-only;
Rust mirrors the read-only status, reply-lane projection and judgment validator.
Existing Python/Rust scenario fixtures remain unchanged.

## Recover one short-note Zenodo publication

Use **Coordinator → Run workflow → action=notes** on a revision containing the
recovery implementation. Select `note_action=status` and set `note_id` to inspect
one note; leave the revision and recovery fields empty for status. The coordinator
runs a status read before delivery, within the existing single-writer concurrency
group. Detailed note status is captured in the private control Release run log;
when the mounted Zenodo credential is available, an uncertain creation status
also lists account-owned records matching the exact note keyword and revision.
This bounded inspection uses GET requests only and never retries a creation.
Public note-delivery output contains only counts, including warning annotations
when notes need attention. Dispatch selections are read from `GITHUB_EVENT_PATH`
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
The single concurrency group permits only one pending run. Even with
`cancel-in-progress: false`, the next scheduled run can cancel a pending manual
dispatch. Confirm that the manual run was not cancelled and that delivery ran;
if it was cancelled, redispatch the same selection.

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

The deposit listing is backed by Zenodo's search index. Pagination ends only on
an empty page, including when the server caps page size or returns a short page;
reaching the budget is incomplete. Duplicate IDs within a traversal, malformed
rows and read errors keep discovery incomplete and retryable. Candidates
must carry the exact `trureturing-note:<id>` keyword and match the exact metadata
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

An empty observation from two complete narrowed status listings using a form
validated against a published canary, or from a complete full traversal, saves
`discovery_empty_at` and records `needs_attention` without a Zenodo write. Only
a second empty observation in a later run, at least one threshold after that
saved observation, can allow one replacement create. This creation-authorising
observation must include a complete full traversal: the published canary does
not prove that the same query matches drafts. When narrowed listings are empty,
the extra full traversal runs once both clocks permit creation. Any candidates
it finds still fence creation. The later creation attempt must also be at least
one threshold old. Manual per-note dispatch and
`retry_failed` enforce both clocks immediately before creation; they can adopt
and verify an existing candidate immediately. Incomplete, inconsistent or
ambiguous inventories discard the earlier empty observation. Before the POST,
the private receipt durably records `creation_retry_attempted_at`, consuming that
single retry. A crash after creation but before the ID is saved can discover the
result on the next attempt. If inventory still shows nothing, the marker prevents
another create and records `needs_attention`. A crash after the marker but before
the POST also leaves the fence in place. Read failures keep the creation fenced.
For a lost `newversion` response, recovery reads the previous record's concept
`latest_draft` directly, without relying on indexing. An unsubmitted draft with
the note keyword, a different ID from the previous published record and the same
concept handle is adopted under the explicit-recovery checks, even if its
metadata still names the older revision. It then follows the usual upload and
verification path. An invalid direct draft stops for attention. If no draft or
verified publication can be recovered for that concept, recovery never issues
another `newversion`.

Rows whose `submitted` state differs from the listed status are skipped and
counted unless they carry this note's identity. Identity-matching rows are
classified by their actual state and deduplicated across both listings; a
matching published record is fully verified before adoption, and a matching
published record together with a matching draft stops as `ambiguous`. Adoption
of a concept's direct `latest_draft` waits until both listings are reconciled.
The private receipt keeps the chosen `discovery.query_form_index` (zero based)
when narrowing is validated, and `discovery.reason` (`running` with `previous_reason`
while an attempt is in progress). Incomplete, unreadable, malformed, empty and
too-young observations stay retryable: scheduled drains revisit them with
exponential backoff from the threshold, capped at one day, for at most six
attempts per creation intent, and an attempt interrupted mid-inventory resumes
under its previous reason. `newversion_waiting_inventory` (a previous published
version exists, its direct `latest_draft` passed the checks, no matching
publication was seen and the listing stayed incomplete) has no attempt limit:
it is retried at most once a day with no end until the listings reconcile or an
operator dispatches `recover_record`. Identity, verification and ambiguity
conflicts stay terminal.
Discovery page and skip counts describe the selected inventory; validation probe
reads are not added to those counters unless a probe is reused as the target's
published listing. Public drain output stays count-only; it
includes no keyword, note ID or query-form index.

Two spaced inventories reduce the chance of missing delayed indexing or a row
skipped by changing offset pagination. They cannot prove absence: a committed
draft may remain unindexed across both observations, or both traversals may skip
it. A replacement create in that situation can still duplicate the deposit.
When that risk is suspected, inspect the original handle and use explicit
recovery rather than authorizing replacement from the index. Never clear the
receipt, empty-inventory timestamp or retry marker, restage changed bytes as the
same revision, or change its producer or Mathesis collection receipt.

To request recovery now, dispatch `action=notes`, `note_action=publish`, `note_id`
and `note_revision`, leaving `recover_record` empty. Adoption and verification
can run immediately; an empty listing records attention and retains the creation
and second-inventory grace periods for the selected immutable request. For example:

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
failure fails that run and records `failed`; subsequent scheduled drains apply
the creation-recovery threshold or skip that receipt, report
`status=needs_attention` and list its request in private
JSON/status output. Public logs emit `processed`, `failed`, `remaining` and
`needs_attention` counts, with a count-only GitHub `::warning::` annotation when
`needs_attention > 0`. Previously recorded failures alone return success;
new failures and feed/verification failures still fail. Successful recovery marks
the old failed request `recovered` in the queue view while preserving its stored
historical receipt and removing it from the attention count. Other notes continue
through the scheduled queue independently.

## Sandbox pool retirement

A healthy pool Sandbox admits its group's work up to `agents_per_sandbox`,
less the reserved review slot, however many Agents it has hosted.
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

## CMA cleanup observations

Idle `ready` Agents can be deleted directly. Working Agents must first be
observed stopped; a `409 agent_not_ready` stop refusal for a terminal Agent
does not consume a cleanup attempt. An accepted Agent DELETE is persisted and
followed by GET observations of its original ID, even if inventory omits it or
CMA continues to report its old status. Observations do not consume the three
refusal attempts. After 24 hours without completion, or a terminal observation
refusal, cleanup raises an operator check. Transient read failures retain the
acceptance and the observation deadline.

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
a message is considered. Duplicate identities share one public lookup per pass,
using the highest requested version. An unavailable or unverified public record
is reported as deferred while other verified papers continue to the catalog.
The next scheduled pass retries deferred identities from the same incoming-mail
window; no discovery cursor advances past an unverified paper.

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

Dispatch shortly after a Coordinator run has started: a pending run in this
group is replaced when another run queues. If Zenodo published but Mathesis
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
