# Method

## Coordination and review

The coordinator runs on a schedule as the serialized writer of the task ledger. Producers stage immutable requests. The coordinator records an intended external action before executing it. If the outcome is uncertain, it checks the original operation or message identifier before retrying. Requests identify the engine source and operative policy by revision so their workflow can be reconstructed.

Routine tick workflows share a replaceable wake-up slot; explicit operator
actions keep independent workflow identities. Each coordinator and delivery job
then enters the same `outreach-control-single-writer` concurrency group with
GitHub's `queue: max`, as do standalone delivery, coverage and methodology
publication. At most one writer runs. Up to 100 requests can wait without a new
tick replacing an operator recovery. The platform orders requests by when they
start waiting; dispatch order is not a guarantee. A full queue rejects additional
runs, so the original immutable request and run identity remain the recovery
authority. No caller treats a workflow wake-up as the durable business request.
The two coordinator jobs can be interleaved with another serialized operation;
each reloads current durable inputs at its existing entry point.

Coverage admission consumes the successful `Run coordinator tick` step in the
exact source run/attempt. A failed delivery cannot invalidate that completed
tick. Scheduled and manually awakened ticks share this contract; diagnostic
steps do not admit coverage. The native admission job has only a read token and
no private data credential. Only an admitted coverage job enters the writer
queue and receives its existing private credential. Whole-workflow success is
not used as a substitute for the producing step's receipt.

Foundation validates the original workflow files with the independently built
Rust `tools/workflow-check` command. It owns the new platform queue field and
the five registered writer locations: malformed queue values, cancellation of a
queued writer, a missing writer or a changed lock fail validation. The existing
actionlint check still validates everything else; its only filtered diagnostic
is the exact unsupported-queue-field message covered by this Rust check.
Remove that bridge when the pinned actionlint supports the platform field.

Research agents prepare the mathematical argument, draft text and supporting files. They return the exact artifacts with hashes and identify the sources and checks that support their claims. A separate reviewer examines those artifacts and signs one exact version. Edits require review of the revised version. A signature establishes quality for the version it covers. Sending and publication each require separate authority and the applicable checks at the time of action. The human owner decides authorship, meetings and personal matters.

## Task kinds

| Task | Work and output |
| --- | --- |
| Research | Develop an argument or check a claim. Return the evidence and state which questions remain open. |
| Short note | Assemble a self-contained account of a result, its relation to prior work and the scope of any formal verification. |
| First contact | Connect a checked result to a specific question or contribution of the recipient. Prepare the exact letter and its supporting material. |
| Reply | Address the latest incoming message and verify the conversation, recipients and any promised deliverable. |
| Submission | Prepare a manuscript and its supporting files against the venue requirements and recorded author decisions. |
| Publication handoff | Transfer an authorized, reviewed package to a destination and reconcile the destination's receipts. |

## Correspondence and short-note closure

Before any contact, consult recorded refusals and ownership decisions for the intended recipients, including their known aliases. Record every actual response and keep its provenance. Praise never clears a refusal. Read the latest conversation before replying and check whether the owner has already answered or edited a saved draft.

Before writing a short note, look for an existing note or reusable argument. Check prior work against the exact claim and record the closest relevant results. If a Lean declaration is linked, state precisely which claim it verifies and identify the corresponding source. File any remaining formalization gaps so they can be tracked separately. [Formal sources](https://github.com/the-omega-institute/trureturing)

## Receipts and records

| State | Evidence |
| --- | --- |
| Prepared | The exact package and its recorded hashes. |
| Saved draft | A mailbox draft identifier and readback of the saved content. |
| Sent | A matched message in Sent Items or an equivalent confirmed transport receipt. |
| Published | A destination record that confirms public availability of the exact version. |
| Accepted | A recorded acceptance from the receiving venue. |

Review, dispatch, public availability and venue acceptance are recorded as separate events. An uncertain outcome remains pending until it can be reconciled against evidence from the relevant service.

For an uncertain Zenodo creation, note status first searches all versions for the quoted note marker and checks every returned record's exact marker and revision locally. A positive candidate remains pending until its original record and immutable package are verified; it does not claim a complete account inventory. An empty or unrelated search result falls through to authenticated inventory enumeration with all versions and an explicit chronological sort. Drafts precede published records, and the search and both partitions share one twenty-page budget. Both inventory partitions must finish for the account scan to be complete. Repeated pagination or the inspection limit leaves verification pending; status retains exact candidates, partition page sizes and distinct account records examined. An empty search result or inventory does not authorize another creation; the original intent remains pending until a verified original record or an authoritative rejection is available.

Zenodo GET requests retry transient server failures at most three times with a short backoff. A final account-read failure retains partial candidates and remains pending. Writes keep their original receipt and are submitted once per operation attempt.

Scheduled short-note drains reconcile lost creation responses through the retained concept handle or owned deposit inventories. On every discovery run, the worker seeks a published record ID in the same retained private release store, trying at most three retained published versions, and confirms its submitted state and note keyword by direct metadata readback at the same Zenodo API destination. It tries `keywords:"<kw>"`, `metadata.keywords:"<kw>"`, `metadata.subjects.subject:"<kw>"`, then `"<kw>"` against that canary with `status=published`. Each probe has a separate three-page cap and must end on an empty page; a capped probe never validates narrowing. The first complete probe returning its published ID and keyword validates the query form for this run. Discovery then uses that form with the target note's identity keyword separately for `status=draft` and `status=published`, paging each until empty. When the canary is this note's earlier version and the query is identical, its complete published probe supplies that listing without a second read. Rows outside the full keyword/revision/title/creator identity are ignored; narrowed inventories count them as `skipped_identity` unless already counted as `skipped_submitted`. Matches seen during unsuccessful probes still fence creation. No query support is cached and no unvalidated empty query authorizes an empty observation.

Without a usable canary or a passing query form, discovery traverses the full draft and published listings with independent budgets, each defaulting to 40 pages of 100 (`SHORT_NOTE_DISCOVERY_MAX_PAGES` configures the per-listing limit, an integer from 1 to 200, for full and narrowed inventories, parsed by the service and passed to the worker). A published record with pending edits may legitimately appear in a filtered draft listing. Only the verified canary itself appearing in a complete draft traversal establishes coverage of both states and permits omitting the published listing. Otherwise the published listing is read with its own budget. Opposite-status rows without this note's identity are counted and skipped; identity-matching rows are classified by their actual state and deduplicated across inventories. A matching publication is fully verified before adoption, and a matching publication together with a matching draft is ambiguous. Malformed rows, read failures, duplicate IDs and page caps never establish absence.

Private discovery state retains a reason, candidate/page/skip counts for the selected inventories, a durable attempt clock and, for validated queries, only the zero-based chosen query-form index. Canary probe reads are excluded from those counters unless reused as the target's published listing. Scheduled discovery permits six attempts per creation intent, with exponential backoff from the configured recovery threshold capped at one day; an exhausted read budget stays pending for operator attention. A lost newversion whose direct latest draft passed its checks waits for a complete inventory without an attempt limit, at most once a day. An attempt interrupted mid-inventory resumes under its previous reason. Reasonless discovery states from earlier deployments resume under the same age gate. Ambiguous identities, wrong prior records and failed publication verification require operator resolution. Creation requires two complete empty observations separated by the recovery threshold and an old enough creation intent. The first may use the two canary-validated narrowed listings or a full traversal. Because the published canary proves nothing about draft query matching, the second, creation-authorising observation must include a complete full traversal. This extra full traversal runs only when both clocks permit creation; its candidates still fence creation. A durable marker consumes the single recovery POST, which starts a fresh bounded discovery budget for reconciling its response while retaining the marker that prohibits another creation. Public drain output contains counts only, with no keyword, note ID or query-form index.

## Engine and data

The engine contains executable code, synthetic fixtures and reference policy. It contains no correspondence, no contact data and no installation-specific operating policy. The private data repository holds the operative policy, contact registry, decisions, task records and detailed logs. The operative policy is placed over the reference files at their original paths. The engine source and policy have independent revisions, and agents verify files against the respective Git trees before recomputing the workflow digest.

Public logs give operational phase, status, duration and aggregate work counts. Message text, recipient identities, document details, service identifiers and diagnostic output stay in private records.

Delivery Actions use `outreach-delivery-outcome` to judge the private result. An unresolved `needs_attention`, failed item, invalid receipt or unknown status fails the job, even if adapter execution returned zero. Only aggregate counts are public. Provider execution and live ledger orchestration still use the existing Python implementation; this outcome cutover does not claim their Rust migration is complete.
