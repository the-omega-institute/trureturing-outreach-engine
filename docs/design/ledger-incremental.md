# Incremental control ledger

Second local slice, 2026-12-09. The partitioned implementation remains unwired; production still uses v1. No production transfer, workflow, Python call site or publication changes are part of this slice.

## Production ownership and reader migration

The production path is `.github/workflows/outreach-control.yml` → `python3 -m managed.hosted control` → `managed/control.py`. Python `Ledger.__init__` downloads and verifies one whole SQLite snapshot; `Ledger.save` calls `Tasks.snapshot`, hashes a whole-database backup, uploads it through `Releases.upload_retained`, then edits the pointer. `Releases.prune_snapshots`, `snapshot_receipts`, `prune_ingested` and `prune_journal` own retention and receipt reads. Changing only Rust `checkpoint.rs` or `github_snapshots.rs` does not reduce production transfer. The workflow already builds selected Rust binaries; the later integration slice must build and invoke **one Rust command, `outreach ledger {restore,save,prune,receipts}`**, with structured requests/responses for restore, save, prune and receipt reads. Python retains its workflow role and delegates these four operations; encoding, scanning, state, transport, reconciliation, validation and GC belong in Rust.

The cutover inventory is explicit:

| Consumer | Current dependency and required migration |
| --- | --- |
| `managed/control.py` | All ten `Ledger(...)` sites at the reviewed revision: `review_dry_run` (835), `requeue-large` (4213), `requeue-failed` (4220), shared `pool-clear-check`/`task-clear-check`/`independent-review-reset` (4239), `send-journal-resolve` (4260), live `exceptions` (4283), `stage-mathesis` (4311), `request-submission-review` (4324), `stage-draft-revision` (4335), and the shared tick/reviews/work/inspect path (4409). Migrate the shared `Ledger` boundary so none can keep downloading v1. Also migrate all `Releases` pointer/receipt/pruning paths. |
| `managed/local_run.py` | Constructs `control.Ledger`. `list` and `pool` select candidate rows by state and kind. `run` looks up targets by ID. For reservation recovery, the pool builds a map from the scalar columns `id`, `revision` and `request_hash` for all tasks. Use verified incremental **full** restore. |
| `managed/thread_staging.py` | Constructs `Ledger` to inspect task/thread bindings. Use the same full restore. |
| `managed/recording.py` | Reads pointer/snapshot receipts and captures saved generation/digest. Bind recording to the v2 index and logical root, retaining the separate core intent digest. |
| `outreach-core/src/send_journal.rs::prune_coverage` | Explicit schema-version-1 predicate and snapshot history. Migrate coverage to retained v2 roots and their verified receipt rows. |
| `outreach-github/src/releases.rs` | Pointer parsing and protected-snapshot deletion guards. Use strict v2 references/closure. |
| `outreach-cli/src/github_snapshots.rs` and `outreach-ledger/src/checkpoint.rs` | Existing v1 publication/retention adapters; replace live composition with the segmented store and original pending-handle reconciliation. |
| `outreach-cli/src/offline.rs` | Reads a supplied SQLite snapshot rather than a Release pointer. Keep local SQLite input, compose live acquisition through v2 full restore. |
| `outreach-cli/src/tick_command.rs` | Shadow/compare commands read supplied SQLite files and an explicit generation, rather than fetching a pointer. Keep these offline inputs; update saved-input bindings when composed with v2. |

Before cutover, a synthetic integration matrix passes a v2 pointer through every acquisition/receipt/recording/deletion entry point and rejects v1 at every live reader. A source inventory test enumerates all `Ledger(...)` sites and all pointer schema predicates; any unclassified site or active v1 path fails. Offline SQLite readers are explicitly classified, not incorrectly called pointer decoders. In particular, both Python and Rust **legacy** `prune_snapshots` must raise on a non-v1 pointer instead of returning zero; the new command accepts v2 only. These legacy guards and call-site changes belong to the integration slice, not the local slices.

## Measurements and provisional layout

[MEASUREMENTS.md](MEASUREMENTS.md) contains the prior aggregate measurements. No production ledger was acquired for this revision. The measured file was 576.82 MB; typed rows totalled 560.29 MB. The hourly task/event proxy was 3.51 MB, excluding repeated changes, deletes and other-table writes. At 672 saves/week, whole-file uploads would be 387.62 GB; spreading that proxy gives 0.88 MB/save before other tables/index. These are scenarios, not measured replication traffic.

Choose immutable partitioned bases plus full-row cumulative deltas. Fixed bucket rewrites would send 210.46/133.30/79.81 MB for the measured hourly task cohort with 64/128/256 task buckets. Per-task assets exceed the 1,000-asset limit; payload packing adds a second reclamation format and is deferred.

The second slice measured a read-only clone, then deleted it. The snapshot was
578,211,840 file bytes, 147,970 rows and 566,137,352 row-frame bytes (before record
and segment headers). Only aggregate results are retained in `RESULT.txt`.
The timestamp proxy relative to each table's latest timestamp was 4,734,523 task
record bytes and 26,054 task-event record bytes/hour; this is not a measured change
log and omits repeated writes, deletes and all other tables. The largest task
row frame was 24,832,092 bytes and the largest version frame was 24,656,772 bytes.

Routing v1 uses table identity plus a SHA-256 bucket of a typed stable key:
16 `tasks` buckets (`id`), four `task_events` buckets (`id`), four `versions`
buckets (`item`), and four `control_events` buckets (`id`). The remaining twelve
registered tables each use one stream. In particular, the associated small queue
tables are not needlessly split into mostly empty buckets. `pipeline_sources`,
including null associations, is one stream in this measured layout. Rowid remains
the persistence identity independently of the routing key. A key change removes
the old partition's effective row and inserts it in its new partition. Unknown
tables fail closed; synthetic schema tests explicitly register supplemental
single-stream tables through `Options.extra_tables`, persisted in the index.

Uniformly splitting every keyed table into 4/8/16/32 buckets produced 49/93/181/350
nonempty partitions and optimistic byte-only chunk counts of 105/144/228/389.
The chosen table-specific layout has 40 partitions, at most 54,875,079 bytes in a
measured task partition, and an estimated 94 base chunks with row boundaries and
oversized-row fragments. These are local measurements, not hosted transfer
results. Hard admission remains 160 unique segment references and 64 KiB of
canonical index JSON. Oversized candidates fail before pending or upload.

Sort by table then rowid. Cut chunks **at row boundaries**. Split only a single row whose framed size (including the segment header) exceeds 8 MiB into fragments binding the complete row-frame SHA-256 (including table and rowid), fragment number, total length and exact offset; give the following row a fresh chunk. A changed ordinary row therefore does not shift every later byte boundary. Every segment header includes `outreach-ledger-segment-v1`, binding encoding to its content digest. Preserve NULL, signed integers, exact binary64 bits, raw TEXT and BLOB bytes. JSON TEXT is never reformatted.

## Full-scan capture and equality

At save time, open one SQLite read transaction and scan **every persistent table**, including lazily created queue tables and `sqlite_sequence`. Compute each row digest over length-framed `(table, rowid, typed values)` and the schema digest over ordered schema definitions, column metadata, signed `user_version`/`application_id` and text encoding (`UTF-8`, `UTF-16le` or `UTF-16be`). Run full `integrity_check` and `foreign_key_check` inside this same source read transaction before admitting a snapshot, for both bases and deltas. The 561.775 MB synthetic benchmark measured median `integrity_check` at 0.228110 s and `quick_check` at 0.211749 s across three alternating-order trials; the 16 ms difference and overlapping trial ranges do not justify weakening delta checks. Restore all three header fields; changing any one changes the root. Compare with the base manifest computed on restore from verified material. Emit complete upserts for changed/new rowids and tombstones for vanished rowids. A schema change emits a fresh base with the new schema and complete row images, discarding the old partition closure; later optimization may replace only affected partitions after equivalent validation. Empty/dropped tables must remain observable.

Do not install capture triggers or tracking tables. No current writer enables `recursive_triggers`; REPLACE on text primary keys can delete an old rowid without firing a delete trigger. Queue schema appears lazily, VACUUM can renumber rowids, and SQLite forbids triggers on `sqlite_sequence`. Tracking tables inside the database would enter `read_tables` and change the core digest. Full re-diff is independent of writer language, connection, REPLACE, cascades, VACUUM and schema changes. The SQLite session extension is unsuitable: it is per connection, unavailable to existing Python connections, primary-key based, and omits schema/sequence changes.

Table roots bind table identity and row digests in rowid order. The logical root binds schema digest and ordered table roots. Recompute the root independently from reconstructed SQLite; do not merely trust the diff manifest or index. Keep the existing parsed core intent digest distinct: segmented persistence cannot mint a permit from raw equality alone. Restore into `state.next.sqlite3`, verify every material length and digest, replay base and deltas, run `integrity_check` and `foreign_key_check`, compare reconstructed root, flush, then atomically rename. Create explicit indexes, then all views, then triggers, allowing forward view references and INSTEAD OF triggers on views. Under the restore lock, remove the disposable `state.next.sqlite3` and its `-journal`, `-wal` and `-shm` sidecars before building, including hot journals left by a crashed reconstruction. Refuse sidecars of the visible `state.sqlite3` both before opening the temporary file and immediately before rename; preserve the old target and its sidecars for recovery. This applies to both refresh and pending-candidate validation workspaces. No partially checked file is visible.

## Wire format and save-time compaction

A pointer has `schema_version: 2`, strict format
`outreach-ledger-partitions-v2`, generation, run identity, current index reference
and up to two prior-run index roots. A resumed run replaces its historical entry;
keep the latest roots of the two other most recent distinct runs. Both the legacy
snapshot pointer and the first experimental segmented pointer are rejected.
References retain exact content-addressed names, lengths and lowercase SHA-256.
The segment framing remains `outreach-ledger-segment-v1`; the layout revision is
explicitly identified by `outreach-ledger-index-v2` and
`outreach-ledger-routing-v1`. Duplicate JSON keys, unknown fields, missing or
out-of-order partitions, repeated references within a stream and unknown routing
versions fail closed. Shared immutable schema-only segments may appear in more
than one stream; the closure enumerates their content address once.

The index contains the complete schema/header, final logical root, exact parent
pointer digest and ordered table/bucket entries. Each entry has one base stream
and at most one cumulative delta stream. A stream can span multiple segments;
there is no save-count-dependent layer chain. Empty partitions have empty streams.
Every nonempty stream begins with its schema record, binding material to header
and schema changes as well as the row frames.

Save captures one fully checked source transaction into a disposable disk SQLite
spool. It stores row hashes and complete images one row at a time. For each
partition, verified cached base material is streamed into disk staging and SQL
compares the frozen current partition with that original base. Only current rows
whose digest differs are upserted; only rows present in the base can get a
tombstone. A reversion removes its delta entry, and insert-then-delete leaves no
entry. Every save rewrites the single cumulative delta, reusing unchanged content
addresses. Capturing all current images costs local disk I/O even when the change
is small; it avoids a second source snapshot and is not a claim of minimal save
latency. Candidate validation byte-verifies new spool material and uses verified
cached bytes for reused material after checking its index provenance and fresh
listing metadata.

A partition alone is rebased when cumulative encoded changes exceed
`max(1 MiB, base row-record bytes / 4)` or
`max(64 rows, base rows / 4)`. The byte floor is near the 1.19 MB/save hourly proxy
under four saves/hour; the fractional bound limits cumulative transfer growth.
The row floor avoids rewriting small tables on every update. These are named,
measured local tuning choices; hosted measurements may require a routing-format
revision. Other partitions retain their exact base references. A schema/header
change replaces every partition from the same frozen source capture. There is no
periodic global rebase. After all partitions are built, first compute the
deduplicated base-only closure and its canonical index size with deltas removed.
If that lower bound already exceeds 144 segments or 56 KiB, skip fallback
rebasing and expose a clear capacity warning: removing deltas cannot meet the
soft bound. The candidate must still fit the hard 160-segment/64-KiB limits or
fail with a capacity error before pending. Otherwise a closure above 144 segments
or index above 56 KiB triggers a soft fallback: rebase the partition with the
most delta segments, then recount. Repeat while either soft bound is exceeded
and a delta remains. This avoids rebasing every partition on every save when
the bases or fixed index fields already exceed a soft bound.
Discard superseded staged references from the
pending/upload set. Historical indices keep their closures until GC releases
the last retained root.

`Options.memory_ceiling` defaults to 256 MiB and is a **capture/encode admission
budget**, not a whole-save bound or an operating-system RSS cap. Source cells and
decoded rows use exactly the same charge: encoded row-image length plus
`size_of::<Cell>() * cell_count + 64`. Capture calculates the exact image length
from borrowed cells before copying. Both paths reject above `ceiling / 4` (64 MiB
default), giving about 2.7x the largest measured task row rather than 8% headroom.
Segment packing still targets `min(8 MiB, ceiling / 10)`; an individually admitted
row can exceed that target, but no segment exceeds `min(8 MiB, ceiling / 4)`.
The independent 256 MiB wire row limit is unchanged.

Manifest bookkeeping has its own `Options.manifest_limit`, default 256 MiB,
charged at `512 + 4 * table_name_bytes` per row. The measured 147,970-row mix
charges 82,144,928 bytes, so this allowance supplies 3.27x the measured charge and
186,290,528 bytes of margin (roughly 31 additional weeks at the observed 10,918
`task_events` rows/week proxy). These are admission estimates, not measured heap
usage or a growth forecast. `Checkpoints::utilisation()` reports actual charged
manifest bytes/limit and largest row charge/limit after each successful capture,
plus unique closure segments/144 and canonical index bytes/56 KiB after building
the candidate (or for the acknowledged index on a no-op). `early_warning` turns
on at 60% of any of these four limits or on an infeasible-base capacity warning.
The benchmark prints all four fractions. Metadata admission is independent of
row-buffer admission, including when a caller deliberately uses a small capture
budget.

Images are not accumulated: capture writes each row to a disposable disk spool,
and encoding retains one row and one segment buffer. Configured limits also
reach base decoding, pre-pending reconstruction, reconciliation (persisted in
strict pending-v2), final refresh, replay decoding, and the independent manifest
scan. The strict index records the writer's row and manifest admission limits;
public `restore()` uses those recorded limits, and `restore_with_options` permits
an explicit larger or smaller budget. Pending and index admission must match.
Drop the candidate validation manifest
before committing and release the acknowledged manifest before final refresh,
so at most two complete manifests are retained together. Two manifests can still
coexist. SQLite borrowed source-cell allocations, page caches, schemas, record
copies/allocator overhead, manifest and restore bookkeeping allocations are not
a whole-save memory bound. No statement here promises an RSS cap. A row or
metadata admission failure before pending leaves the committed pointer intact.

Restore first computes each partition's effective rows in disk temporary staging,
then inserts those final rows into SQLite. Tombstones therefore cannot delete a
row that has moved to another partition, even if one partition was rebased. It
rejects duplicate effective `(table,rowid)` identities, misrouted rows, base
tombstones and tombstones for absent base rows. Final native SQLite checks and an
independent full manifest/root check precede atomic installation.

## Commit, uncertainty and collection

Retain hosted `outreach-control-single-writer`, the local writer lock and existing sealed persistence permits. GitHub has no native Release-body CAS; its adapter must hold the hosted writer lease over check/edit/readback. The directory adapter uses an OS lock on a stable separate inode and atomic pointer replacement.

The directory adapter records verified digests when it creates assets and reuses
those digests for listings under the same lease. Preexisting assets are hashed
lazily on first listing after open. Deletion invalidates the cached digest and
replacement records the digest of the stored replacement bytes. Listing metadata
still supplies current length and GC age. `Storage::admit` and
`max_writer_lifetime` are required methods; every
adapter must explicitly state both contracts. Listing digests must be computed
by the provider from stored bytes, never from content-address names or a client's
intended hash, and must change on replacement.

Writer integrity is inductive over the byte-verified index chain. A reused
reference must match an exact reference in the verified parent index; the strict
index binds its digest and length to the committed logical root. Fresh complete
listings before CAS and after readback must show that exact name, recorded
digest, length and completion. Newly staged material is read in full from disk,
fully reconstructed before pending, and every new upload (or existing occupant
of its address) is read back in full. Cached material is length-checked on the
opened file **before reading**, and every use hashes its bytes. This removes
repeated full downloads of unchanged bases during writer validation, pointer
checks and no-op saves. Corrupt/missing listing metadata stops publication;
listing checksums are not claimed to detect latent same-length corruption.

A durable FIFO audit closes that detection window. Before capture, validation
and `set_pending`, each save (including a no-op) audits four full segments from
the parent's current and historical retained closures, then atomically rotates
their queue entries. Original-handle reconciliation verifies staged bytes and
reconstructs the candidate; it does not run the rotating retained audit after
pending. A failed retained audit therefore leaves no new pending obligation.
Newly retained names join the back, and names no longer retained are removed.
The current plus two historical closures contain at most 480 unique segments:
every continuously retained byte is reread within at most **120 successful writer
checks** (therefore at most 120 successful saves), or 40 for a single closure.
A healthy steady audit reads at most four segments (32 MiB) per check, apart
from index reads and mandatory new-upload readback. Repair adds its own upload
and verified readback; bootstrap may audit the whole retained union.
Failed audits never advance the queue. Restart preserves the queue; a missing
queue forces a full retained audit before recreating it. Bytes actually read
from the store and hash-verified during this writer process's open/reconciliation
count toward that bootstrap; a local cache hit never counts. Thus a fresh hosted
writer downloads the current closure once during open and only history-only
segments during bootstrap. Verification credit is consumed at the next parent
audit, and never skips the ordinary rotating audit. Validation and final restore
share `cache/`, hashing every local hit; `validation/cache` is only a legacy
pruning/recovery source. Newly committed names join the queue without an extra
audit because upload readback already verified them.

On an audit mismatch or a missing retained asset, first find a local copy with
the exact index length and SHA-256 in cache, spool or legacy validation cache.
Under the same writer lease, delete a bad occupant, create from the verified
copy, and hash-verify readback. A crash after deletion can retry from that copy.
If no verified copy exists, fail closed before pending, preserve the occupant
and audit queue, and leave the committed pointer unchanged. A malformed queue
also fails closed. This trades immediate full-store detection of silent
same-length corruption for the explicit audit interval; a cache-free reader still checks
all downloaded bytes before installing state. A reachable asset without any
verified local copy has no recovery source. Provider immutability, truthful
listing metadata and the serialized lease remain port requirements.

While an original pending handle exists, GC additionally pins its parent index
for reused-reference provenance. This pin survives a same-run CAS that replaces
the parent pointer entry; reconciliation releases it only when the pending handle
is cleared. Reused bytes remain pinned by the observed parent or candidate closure.

Local pruning is independent of remote GC: before/after saves, each pruning pass removes at most
256 obsolete material files (at most 512 per changed save, 256 per no-op) across spool, `cache/` and `validation/cache`, keyed
to the union of current/historical roots and pending staged names. Retained
material stays pinned. Segment replacement and index writes use fsynced temp
files and atomic rename; crash hooks run immediately before/after each segment
and index write rather than only after the complete spool is finished.

1. Reconcile the original durable pending handle, then freeze/scandiff against the acknowledged manifest. Capture the exact parent pointer and candidate generation. Later SQLite writes remain for the next scan.
2. Persist frozen bytes in the local spool and fully reconstruct the candidate using new material from that spool and reused byte-verified cached material, including SQLite checks and an independent root comparison. Only a validated candidate may become a durable pending retry obligation; rejection leaves the committed checkpoint readable and the repaired source can be saved next. Then persist the candidate and its **entire staged set before any upload**. Upload immutable segments and index with readback verification. Decide existence from a fresh **paginated** asset listing. An asset occupying a content address with missing checksum, incomplete upload or mismatched bytes can never be referenced: under the writer lease first read and verify the intended spool bytes, then delete that invalid asset and upload the verified bytes again. A missing or corrupt spool must preserve the existing occupant. A matching complete asset is reused.
3. Every capacity sweep, including one called inside `upload_retained`, marks retained closures, the durable pending closure, its parent index for provenance after CAS, and the entire in-flight staged set (as current `pending_candidates` does for snapshots). It cannot collect a segment merely because its index has not yet been uploaded.
4. Immediately before pointer edit, obtain a fresh paginated listing and verify **name, exact digest, byte length and upload completion for every segment and index in the candidate closure**, including reused bases. Verify index bytes independently. Require exact parent and parent+1 generation. The pointer edit is the sole commit point; read back the exact candidate pointer and recheck closure metadata before issuing a receipt.
5. On an uncertain response, reread the pointer. Exact candidate means committed; exact parent permits retrying the **same** candidate; anything else fences the writer. Persist the handle before edit and reconcile it after process restart. A failed/uncertain barrier prevents external effects. Post-commit GC failure cannot revoke a valid receipt.

Unlike the reference Lean cache, this ledger has **no independent rebuild path**. A lost reachable segment can be repaired only from an exact hash-verified local copy; without one, state is lost. GC is mark-and-sweep over the current root, the last roots of two previous runs, pending candidates and staged material. Repeated saves in a run do not evict prior-run roots. Read and verify all retained indices before sweeping; recheck the pointer under the lease. Sweep only ledger assets that are unmarked **and older than job timeout plus margin**, using provider creation time and the maximum writer lifetime. The storage port must also durably refresh or record reuse time, including create-if-absent reuse and reconciliation of staged material; age starts no earlier than the latest creation/reuse. The directory adapter refreshes and fsyncs mtime under its lease without moving it backwards. The mock reports creation/reuse on its explicit mock clock, including after lease renewal. Remote adapters must obtain creation time from the provider and supply GC a lower bound on actual provider time, accounting for skew conservatively. Future asset timestamps delay deletion. A lost lease holder may still upload; being absent from a current staged set alone never makes a young orphan deletable. Invalid content-address occupants may be repaired under the writer lease only after verifying a local copy; unrepairable reachable corruption stops publication before pending.

For comparison, with the previous provisional disjoint limits, `3 × (128 + 32 + 1) + (128 + 32 + 1) + 39 = 683` assets, before a 200-slot reserve. This includes a full candidate base and delta allowance; the old 651 bound assumed full compaction cleared every delta. This is a planning bound for candidate admission, not a measured revised layout. Recount actual inventory before batches and sweeps. GC with three roots sharing a base must retain the base until the last referencing root disappears. Input/journal pruning still requires receipt coverage in current and oldest retained run state with the original first-receipt generation.

## Restore, operators and hosted transfer

The second local slice implements an incremental **full restore** with a digest-verified cache in the caller-supplied private workspace. It has no operator/production caller yet. First fill downloads all material; later reads fetch only new segments, verify cached bytes on use and rebuild a full checked SQLite view.

On the restored snapshot, `local_run list` and `pool` read payloads and creation times for `queued` and `credit-wait` rows of the requested kinds. `list --failed-local` reads failed rows and checks the suggested exit. `run` looks up each requested ID and follows revision continuations unless `--takeover` targets the failed task itself. For reservation recovery, the pool maps every task ID to its revision and request hash, including tasks outside the selection.

Review and thread gates need coherent global state. Local material pruning pins retained roots; defer TaskView and coverage bitmaps. Do not infer absent rows from a partial download.

A fresh hosted runner still needs the complete closure: the current measured row frames total 566.14 MB before headers, with an estimated 94 base chunks. The aggregate-scaled synthetic layout used 90 base segments. Resolve the Release once, enumerate assets with one paginated listing and perform bounded parallel, paced downloads **by asset id**, following the reference `lean-cache-shards/run.mjs` transport pattern. Do not run one `gh release download --pattern` per segment: it repeatedly resolves the Release. Retry only failed downloads; stage, hash, flush and rename each verified cache entry. Revalidate a pinned closure or fail rather than mixing generations.

The Round 3 local release benchmark (`ledger_partition_benchmark`) matches all
147,970 rows, 566,137,352 framed bytes and per-table maximum row sizes with
synthetic values; the remaining sizes are uniform, so it does not reproduce the
measured p50/p95 skew or production foreign-key graph. Its base has 90 segments
and a 21,385-byte index, including recorded writer admission. After 27 task and
three event rows changed, the closure has 103 segments across 13 delta partitions,
with no base rewrite. The fresh-writer trial opens that changed state in an empty
workspace and makes one additional task-row change.

| Operation | Download bytes | Reads | Upload bytes | Seconds |
| --- | ---: | ---: | ---: | ---: |
| Writer initial save | 567,718,561 | 98 | 567,568,866 | 84.943292 |
| Writer warm small change | 34,874,070 | 29 | 1,179,249 | 79.337743 |
| Writer no-op | 24,921,079 | 7 | 0 | — |
| Fresh writer open | 568,726,730 | 104 | 0 | 25.532780 |
| Fresh writer first changed save | 1,440,910 | 25 | 109,421 | 80.286373 |
| Reader initial cold (three trials, median) | 567,568,866 | 91 | — | 25.627194 |
| Reader cached small change (three trials, median) | 1,179,249 | 14 | — | 21.309767 |
| Reader changed state, full download | 568,726,730 | 104 | — | 26.506502 |

Writer save counters exclude their preceding open; the fresh-writer open is
reported separately. Its open plus first changed save downloads 570,167,640
bytes, **1.00253 times** the starting closure including its index. The first save
adds only 0.25336% of that closure in downloads, with two new uploads; validation
shares the verified cache and bootstrap does not redownload bytes just verified
from the store. The initial save now downloads one copy of each new segment for
upload readback, plus index verification. Warm small-change downloads are 6.13%
of the complete changed closure; no-ops still perform their bounded audit.
Cached reader downloads are 99.79265% smaller than a full download of the same
changed state. Counts cover successful modeled material transfers, including
indices; inventory pages are recorded separately in `RESULT.txt`. Directory
metadata hashing and local cache verification also contribute filesystem I/O
and timing. Application-cache cold does not mean a flushed OS cache.

Initial utilisation is 82,144,928 / 268,435,456 manifest bytes (30.60%),
24,832,220 / 67,108,864 for the largest row charge (37.00%), 90 / 144 closure
segments (62.50%), and 21,385 / 57,344 index bytes (37.2925%). `early_warning=true`
because closure utilisation exceeds 60%; the base-only fallback warning is absent
for this layout. These local timings do not establish hosted latency or the
cold-restore gate; full SQLite reconstruction and validation remain necessary.
Benchmark-owned databases, stores and reader/writer caches were verified removed
on normal exit. No production caller or provider adapter is wired by this slice.

**Measured gate: cold restore no slower than today's 10 s**, including listing, transfer, hashing, reconstruction and validation on a fresh hosted runner, before fixing chunk size. Record p50/p95 and request/byte counts under comparable conditions. The local synthetic partition benchmark measures complete restore and transferred bytes through a directory-backed paginated asset-id mock, including index acquisition, verification, reconstruction and checks. It cannot establish this hosted network gate. Plaintext private ledger data must not enter the Actions cache of this public repository: pull-request workflows can read base-branch caches. An encrypted cache needs separate key/threat/operational design and saves at most the roughly 10-second restore component; defer it.

## Cutover and acceptance slices

Convert **only the current v1 database** under the existing writer lease, with effects paused. Save the verified v1 pointer and snapshot privately as the rollback point. V2 starts with empty `run_history`; do not convert the two historical roots. Input/journal pruning returns zero until two retained v2 prior-run roots exist. All live readers and strict legacy pruning guards must pass the integration matrix before the v2 pointer edit. Before the first v2 external effect, rollback can restore the saved v1 pointer/runtime. After the first v2 external effect, forward-fix; no reverse export and no state rewind.

1. Completed first local `outreach-ledger` slice: strict segment/index/pointer parsing; full-scan manifest/diff; verified atomic restore; typed local storage, locked CAS, fault injection, durable pending/reconcile and staged-aware GC. Synthetic real-schema tests cover second connections, REPLACE with recursive triggers off, deletes/key changes, VACUUM, AUTOINCREMENT/sequence, oversized rows, schema changes, corruption, every storage/restore boundary and lost pointer responses. Benchmark roughly 560 MB of synthetic data against SQLite backup plus SHA-256. No provider calls or Python changes. This slice supports ordinary rowid tables (the actual registered schema), rejects hidden/generated columns, shadowed rowids and other SQLite internal tables, and caps a fragmented row at 256 MiB; unsupported layouts fail closed. The second slice replaces the original changed-image accumulation and layered index while preserving these checks. Local acceptance still reconstructs full databases in a reserved workspace separate from the live source database.
2. Completed second local layout/transport slice: measured table-specific routing,
   one cumulative delta per partition, selective save-time rewriting, disk spooling,
   digest-verified local full-restore cache, and synthetic paginated asset-id
   transport/admission with lease-expiry tests. `MockTransport` counts foreign
   inventory and a reserved capacity allowance, pages inventory, resolves reads
   and deletion by numeric asset id, and fences every operation at the maximum
   writer lifetime. Admission runs after full candidate validation and before
   pending; GC rejects a grace period shorter than that lifetime. Original
   handles survive an expired/uncertain writer and reconcile under a new lease.
   The GitHub adapter remains out of scope. Next measure hosted cold restore
   against 10 s, including p50/p95, request pacing, retry behavior and peak disk/RSS;
   revise limits before building that adapter or enabling production.
3. Integration/cutover slice: one Rust command, build wiring and all inventoried delegates/readers, v1 rejection matrix, receipt/recording bindings, run-history pruning warmup and current-only conversion. Preserve force/debounce, original uncertain handles, journal barriers and core permit checks. No changes to shared CI or upstream contracts are implied.

Run existing managed and short-note tests before behavior changes; final gates are locked offline release build, full Rust tests, workspace/all-target clippy with warnings denied, formatting, architecture boundary check and Python 3.12 managed tests. Use one heavy build/test at a time. Publish only synthetic fixtures and aggregate metrics. Measure actual save reasons, changed bytes, request counts, cold/warm latency, root/reconstruction time, compaction amplification, inventory, retry counts and peak memory/disk. Removing the supplied 10 s restore and 28 s save from a 592 s tick still leaves 554 s, exceeding 540 s; this storage change alone does not establish the tick budget.

The read-only reference remains the `trureturing` design and `lean-cache-shards` action. No reference code or repository is modified by this work.
