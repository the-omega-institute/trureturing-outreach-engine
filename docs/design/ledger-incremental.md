# Incremental control ledger

Design proposal, 2026-12-08. No production implementation or publication changes.

| Decision | Proposal and measured basis |
| --- | --- |
| Storage | Partitioned cold base plus immutable row deltas; digest-bound JSON generation index |
| Ordinary save | Changed rows and index; hourly task/event proxy **3.51 MB**, versus **576.82 MB** today |
| Full restore | Approximately **560.29 MB** of encoded rows at compaction, plus headers/index; warm restore fetches missing segments |
| One-task view | One task bucket plus relevant deltas; median base **7.24 MB**, maximum **31.41 MB** in the measured layout |
| Capacity | **98** estimated base chunks; conservative bound **651 total Release assets**, including staging and 39 existing assets |
| Commit | Existing single writer; segments → verified index → fenced pointer edit/readback |
| Cutover | New format, strict Rust readers, one offline conversion; retain a verified rollback checkpoint |

## 1. Measurements and choice

All sizes below use decimal MB; chunk limits use MiB. [MEASUREMENTS.md](MEASUREMENTS.md) records exact queries, aggregation code and outputs. The supplied baseline had 9,467 tasks. The source file changed between read-only passes; the final sizing pass uses one SQLite read transaction, anchored at `max(tasks.updated)`, with 9,468 tasks. It contains 160.40 MB in `request` and 256.43 MB in `data`. The file remains 576.82 MB; reclaiming its roughly 2.6 MB of free pages would barely change transport cost.

The dominant compact JSON values are `request.inputs.thread` (89.03 MB), `request.inputs.previous_result` (31.71 MB), `data.result` (115.22 MB), and `data.prompt` (90.53 MB). These are value sizes, excluding their enclosing field names and punctuation; nested and enclosing totals must not be added together.

The final pass finds 41/109/1,601 tasks updated in the last hour/day/week. Their current request/data bytes are 3.48/15.91/62.52 MB. With typed row framing and new task events, the proxies become 3.51/16.27/68.03 MB. They count each current task once: repeated updates, deleted rows, previous row sizes and other-table changes are unknown. They are sizing proxies, not measured historical replication traffic. Timestamps also miss metadata-only updates, such as workflow rebinding without an `updated` change.

| Candidate | Save/restore implications | Release capacity and assessment |
| --- | --- | --- |
| **(a) Cold base + deltas** | Hourly task/event proxy 3.51 MB; cold full approximately 560.29 MB; warm only missing deltas, or changed base chunks after compaction | Approximately 98 base chunks; bounded delta tail and reachability GC keep assets below 1,000. **Choose this.** |
| **(b) Fixed task buckets rewritten at each save** | For the same hourly changed-task set, 64/128/256 buckets rewrite 210.46/133.30/79.81 MB of tasks and their events, before other tables | 256 task buckets alone can require 768 revisions across three retained roots; staging and other tables consume the remaining margin. Excess unchanged-row transfer. |
| **(c) Large payloads as content-addressed blobs** | Potentially avoids resending large fields on metadata changes. Cold still needs all live payloads; warm cost depends on actual field changes and deduplication | One blob per task already exceeds 1,000 assets. Packs need directories, reclamation and measured field-change traces. Defer this extra format complexity. |

For a descriptive terminal-state cohort, 7,398 tasks contain 289.06 MB of request/data. Their requests plus selected large data fields occupy approximately 266.06 MB. This is a candidate reuse pool, **not proven immutable bytes**: compacted events lack historical payloads, and 511 of these tasks were updated after their first terminal event. No terminal-state immutability assumption enters correctness.

For scale, assume one changed checkpoint per scheduled 15-minute tick: 672 saves/week. Whole snapshots upload 387.62 GB. Applying the observed hourly proxy evenly gives about **0.88 MB task/event bytes/save**, plus other-table changes and an index of at most 64 KiB. This is a scenario, not a forecast. Compaction every 32 small deltas adds at most 21 full measured bases, or 11.77 GB/week (17.51 MB/save amortized); unchanged base buckets reduce this bound. A byte threshold can cause earlier compaction. Measure actual forced-save frequency before predicting cost.

## 2. Format and bounded layout

The pointer uses `schema_version: 2`, `format: outreach-ledger-segments-v1`, `generation`, `index {name, sha256, bytes}`, `run_id`, and `run_history`. Historical entries reference indices with their generation and run identity. Replace the single `SnapshotRef`; do not reinterpret a `.sqlite3` reference as an index.

Canonical UTF-8 JSON indices use `format: outreach-ledger-index-v1`, `ledger_schema`, `codec`, `generation`, `run_id`, `parent_pointer_sha256`, `logical_root`, `base_generation`, `base`, `deltas`, and aggregate `counts`. Each segment descriptor binds `name`, `sha256`, `bytes`, partition membership and ordering. Delta groups also bind generation, before/after logical roots and coverage bitmaps. The parent hash identifies an original candidate without retaining its parent's material. The index lists its complete material closure directly; reconstruction never follows an unbounded chain of prior indices. Limit encoded indices to 64 KiB.

Keep three identities separate: the stable row/task key; its typed row content digest; and the segment artifact reference, bound to codec/schema and exact encoded bytes. Generation/run identity binds publication, not task identity. Asset names contain only format prefixes and digests: `ledger-segment-<sha256>.bin` and `ledger-index-<sha256>.json`. All indices and material stay in the private Release.

Use an uncompressed, length-prefixed typed SQL row codec initially. Preserve NULL, signed integers, exact binary64 values, text bytes, BLOB bytes, rowids and sequence high-water marks. JSON-bearing TEXT remains exact TEXT: parsing/reformatting it would alter review evidence. Tables and columns follow the registered schema; include explicit table/operation tags. The measurement codec accounts for value framing but excludes these small headers. Compression requires a measured, explicitly versioned encoding decision.

Partition `tasks` and `task_events` together by task id into 64 stable buckets. Routing is `u64_be(SHA256(UTF8(id))[0..8]) mod 64`. Route remaining tables into 16 global buckets by the same hash operation modulo 16 over compact UTF-8 JSON `[table, primary_key_values]`. Use schema-ordered primary keys; `sqlite_sequence` uses `name`. Preserve rowid separately. Sort base rows by table ordinal then rowid. Split each partition stream into chunks of at most 8 MiB, including across large rows; the largest measured task row is 24.83 MB. All chunks must verify before their concatenated stream is accepted.

Each save records final row images and tombstones since its acknowledged base, across **all** persistent business tables. Include rowid, logical key and expected prior row digest; deletions and key changes cannot disappear. Multiple writes to one row coalesce only within the frozen checkpoint. Transaction boundaries prevent consumers observing half a checkpoint.

Start with at most 128 base chunks, 32 delta chunks and 32 MiB of cumulative delta bytes per index. Compact before any bound would be exceeded. The measured partition layout needs 98 base chunks. Compaction folds the tail into a new base at the same logical state, reuses identical bucket/chunk digests and clears the tail. A base exceeding 128 chunks requires a reviewed capacity/layout revision before publication; never silently discard data.

Compaction is a potentially large publication. Reserve its measured time in an existing serialized maintenance invocation before the next forced barrier would exceed a limit. It cannot be deferred indefinitely, and an exhausted budget must postpone effects rather than weaken durability. It neither requires another writer nor changes shared CI infrastructure.

## 3. Publication, crashes and collection

Retain `outreach-control-single-writer`, the local writer lock and the current sealed persistence permits. GitHub Release edits provide no native compare-and-swap: generation fencing is valid only while that hosted concurrency lease covers read/check/edit/readback. Operator tools never acquire a write role.

1. Reconcile any original pending candidate, then read the committed pointer. Freeze one consistent SQLite view after committing local intents. Capture its dirty watermark, logical root and exact parent pointer, including generation and index digest.
2. Build immutable segments into private temporary files, flush, hash and atomically rename. Upload only missing content addresses; verify server checksum/readback, independently hashing downloaded bytes when the provider lacks a usable checksum. Never overwrite a differing asset at the same address.
3. Assemble the bounded index only after all referenced material is confirmed. Upload it, download it and verify its SHA-256. Persist the exact candidate handle before attempting pointer replacement.
4. Under the writer lease, require the pointer still equals the captured parent and the candidate generation is parent plus one. Edit the Release body once, then verify the exact candidate pointer and index digest. **This edit is the only commit point.**
5. Acknowledge only the captured dirty watermark. Later writes remain dirty. A forced checkpoint returns a receipt bound to its generation, index digest and logical state; mint a side-effect permit only if the intended state matches. Preserve the existing durable journal barrier where applicable. A failed/uncertain forced save prevents the external call.

Capture changes transactionally through Rust-installed persistent triggers on every business table, including queue writes. Capture old/new keys and rowids; require `recursive_triggers=ON` on writer connections so replacement deletes are tracked, and cover cascades. Local replication metadata is explicitly excluded from exported business state. Read `sqlite_sequence` at every freeze because system-table changes need separate handling. Restore builds a fresh tracking baseline. Unknown persistent tables fail validation; task timestamps or `total_changes` alone are insufficient. Clear tracking only after acknowledgement, never after upload. Same-run no-op saves reuse their receipt; force rechecks the pointer. A new run can publish an index-only checkpoint.

| Failure boundary | Recovery |
| --- | --- |
| Before/during segment creation or upload | Pointer remains authoritative. Discard incomplete local files; inspect the original asset name after a lost upload response and verify or retry those bytes. |
| Segments complete, index absent/partial | Unreferenced material is staging only. Complete the same candidate or collect it after fencing its previous owner. |
| Index complete, pointer unchanged | No committed generation. Reuse the verified candidate after checking its exact parent. |
| Pointer request times out or process dies after edit | Re-read pointer before any effect or retry. Exact candidate means committed; exact parent permits retry of the same candidate; anything else is a fence conflict. Never invent another generation to resolve uncertainty. |
| Commit acknowledged, local cleanup/GC fails | The receipt remains valid. Retry maintenance; reconcile uncertain external effects through their original operation handles. |

Preserve current history semantics: current root plus the last committed roots of **two prior runs**, including interrupted runs. Repeated forced saves in one run do not evict that recovery window. GC marks the full segment closure of these three roots and any one unresolved candidate. No age-only deletion and no deletion of a base still referenced by any retained index.

Before staging, enumerate all Release assets and resolve abandoned candidates under the writer lease. Mark first, revalidate the pointer, then sweep unreferenced ledger assets. Input requests and send journals retain their existing receipt-coverage rule: coverage must exist in both current state and the oldest retained run root, with the original first-receipt generation. Read receipts through the new format; retaining an index alone is insufficient if its segments were deleted.

With maximal disjoint roots, `3 × (128 base + 32 delta + 1 index) + (128 candidate base + 1 index) + 39 other assets = 651`. This includes old roots during full compaction staging. A week without GC would already produce 1,344 delta/index assets at one small save per tick; reachability collection is mandatory. Reserve 200 additional asset slots for non-ledger traffic and failures. Recount before each batch; if actual inventory plus planned staging and reserve exceeds 1,000, collect eligible assets or stop before effects. Other asset growth invalidates the 39-asset assumption, not the provider limit.

## 4. Reads and operator views

Use a private, digest-keyed local cache, namespaced by repository, Release identity and format. Fetch pointer, then index; verify length and SHA-256 before decoding. Reject other formats, schemas, duplicate/unsafe references and inconsistent generation bindings. Fetch only absent segments. Download into unique temporary paths, stream hashes, flush, then atomically rename; never expose partial bytes or mutable hardlinks. Reverify cached bytes when opening them. Bounded retry restarts only the failed chunk, which addresses the observed stream resets without depending on HTTP Range support.

A cold full restore downloads roughly 560.29 MB plus headers/index; its bounded delta tail adds at most 32 MiB. A warm restore downloads the new index and missing material: approximately 3.51 MB for the hourly task/event proxy, or up to changed base chunks after compaction. An unchanged generation requires only pointer refresh. An ephemeral hosted runner is cold unless verified material actually persists; this proposal does not assume cross-run private storage or put private data in public workflow caches.

For full restore, build `state.next.sqlite3`, replay all verified material, check integrity/equality, flush and atomically replace the visible database. For operators, provide a separate Rust `TaskView` rather than opening the mutable `Writer`. Hash the requested id, fetch its base bucket and only delta groups whose bound coverage includes that bucket, apply tombstones/upserts, then expose the requested row and its event history. This downloads collateral bucket bytes; it does not promise a single-row network response. Median/max base transfer is 7.24/31.41 MB, plus relevant tail bytes bounded by 32 MiB and a 64 KiB index. All-hit warm task reads transfer no material.

`local_run` loads the target plus explicitly referenced parent/source tasks and necessary global keys from the **same pinned index**. Dependency closure may require more buckets. Preserve workflow, request, parent, source and thread gates, including fresh external evidence. Review signing loads target/result/review bindings and target events; run existing verdict validation on a disposable in-memory overlay. Stage the existing signed envelope with its exact request hash, revision, workflow and result binding; the coordinator still checks current state at ingestion. Neither path mutates the live ledger.

A partial view must reject enumeration and global assertions it cannot satisfy. Extend typed reads for required predicates or explicitly request a complete view; missing partitions never mean missing rows. Aggregate health checks can read index counts computed from the writer's frozen view. If GC removes material during acquisition, restart against a newly fetched pointer without mixing generations; an unavailable pinned generation fails explicitly.

Cap the operator cache initially at 1 GiB. Pin active reads, evict unpinned content by usage and preflight temporary space plus the working database. Stream reconstruction and compaction; avoid three full SQLite copies. If pinned files prevent meeting the disk bound, stop cleanly. Private caches and temporary material stay outside the public engine checkout.

## 5. Equality, cutover and rollback

Define logical equality independently of SQLite page layout. Hash each length-framed `(rowid, typed column values)`; hash schema identity and the row digests in rowid order into table roots, then combine table roots in schema order into `logical_root`. Maintain row digests from transactional changes so ordinary saves do not reread every payload. Preserve raw TEXT, queue arrival order, SQL storage types, BLOBs and sequence values. Exclude only declared local replication metadata. Require the writer's frozen root to equal the reconstructed root and index root, plus `integrity_check` and foreign-key checks. Keep the existing core intent digest distinct and preserve its permit check; its parsed replay model alone cannot establish raw-byte equality.

Synthetic acceptance must also independently compare every typed row, rowid, table membership and sequence value, and replay identical core operations on writer/restored databases. Exercise deletes, renamed keys, absent/empty tables, arbitrary integers, UTF-8, JSON formatting differences and oversized rows. Corrupt or incomplete material never becomes a usable full database; a partial view verifies only its fetched scope and must say so.

Cut over once under the existing writer lease, with dispatch/effects paused. Record and verify the v1 pointer and all three retained snapshots privately as the rollback checkpoint. A one-shot Rust converter exports the current database and both retained historical roots into v2, preserving generations, run identities and receipt coverage. Verify each reconstruction independently, inventory staging capacity, then publish the first v2 pointer at the next generation. All coordinator and operator readers must be ready before that edit. Live readers thereafter accept only v2; the isolated conversion tool is not a fallback reader.

Before any v2-dependent input/effect is admitted, rollback may restore the recorded v1 checkpoint and old runtime together. After that boundary, never rewind to the old pointer: use a corrected v2 runtime, or an explicitly fenced offline reverse export of the **latest** committed state with all receipts/journals preserved. Keep rollback material until cutover acceptance, then remove it through the same verified retention procedure.

## 6. Rust implementation and acceptance

Implementation follows existing typed ports and keeps pipeline ownership in Rust:

1. In `outreach-ledger`, add `format`, `segments`, `change_tracking`, `logical_digest`, `restore`, `task_view` and `gc` modules. Extend `writer.rs` for transactional capture/freeze and `checkpoint.rs` for index references, pending-candidate recovery and receipt continuity. Replace full-file publication without changing core permit semantics.
2. Extend `outreach-cli/src/github_snapshots.rs` with a typed immutable-material store, streaming transport, index commit checks, transitive retention and exhaustive asset inventory. Reuse `outreach-github` transport/release primitives where applicable. Add the offline conversion and compaction commands in the Rust CLI composition root.
3. Add typed scoped ledger reads for the `outreach-core` gates and compose them in `outreach-live`/`outreach-cli` for local execution, signing and health. Python entry points may delegate; encoding, tracking, transport, retries, recovery, validation and publication must not be implemented in Python. Use existing location/data-write boundaries for private paths.

Before behavior changes, run `python3 -m unittest discover -s managed/tests` and `python3 -m unittest discover -s scripts/short_notes`. Require the relevant Rust tests and then `cargo test --locked --workspace` from `rust/`, using available dependencies without bypassing existing gates.

Use synthetic fixtures only: round-trip/property checks; second-connection and rollback tracking; no-op/forced saves; every crash boundary; stale-generation and lost-response cases; retained prior-run receipts; shared-segment GC; cache corruption and interrupted downloads; disk exhaustion; 1,000-asset admission; and differential task-view versus full-view signing/local-run decisions. Test a seven-day 672-save model plus dense forced-save bursts and heavy-row changes. No real payload belongs in public fixtures or logs.

After rollout, measure save count by reason, changed rows/fields by table, repeated row rewrites, segment/index bytes, request count, cache hit rate, cold/warm/task-view latency, digest/reconstruction time, compaction amplification, reachable/staged/orphan assets, retries and peak disk/memory. Compare p50/p95 tick time to 540 seconds. Removing only the measured 10-second restore and 28-second final save from a 592-second tick still leaves 554 seconds; storage alone cannot establish budget compliance. Publish aggregate metrics only.

The reference is the read-only `trureturing` design spec, sections 9, 12, 13, 15, 16 and 22, its `.github/actions/lean-cache-shards/{action.yml,run.mjs}`, and `.github/workflows/cache-release-publish.yml`: immutable material, bound indices, verified reuse, atomic installation, separate identities and measured capacity. Its implementation language, cache backend and legacy compatibility branches are not imported into this engine.
