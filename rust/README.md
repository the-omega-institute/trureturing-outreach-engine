# Rust engine: byte contracts, offline signing and ingestion replay

`outreach-canon` implements Python's byte contracts; `outreach-model` supplies
ordered, lossless read models; `outreach-ledger` opens closed SQLite snapshots
with `mode=ro&immutable=1`. `outreach-core` builds operator views from supplied
values, and `outreach-cli` exposes `outreach control status [--compact]`, `reviews`,
`review-digest`, and `exceptions`. The scheduled coordinator still gives Python production write authority. The
explicit Rust writer and snapshot composition are described under "Fenced ledger
writer" below. These commands perform local reads and never download Releases, initialize a database,
run migrations, stage inputs, or perform external effects.

Phase 2 adds local envelope builders and an in-memory replay of 13 supported ingestion
families, including exact operator-signed resets of parked hosted reviews.
The replay remains an in-memory operation. Python under `managed/` is
unchanged and remains the scheduled production ledger writer. No Rust command uploads
to a Release, edits GitHub, sends mail, or runs a coordinator tick.

The toolchain is pinned to the locally installed stable **Rust 1.95.0**. Dependencies
are centralized and pinned in `Cargo.toml`; `Cargo.lock` is checked in. Production
workspace dependencies follow `canon <- model <- core`; ledger depends only on
model and canon, and CLI composes them. The live CMA adapter depends only on
core and canon. `check_architecture.py` checks these edges and forbids serde JSON decoders outside canon. Canon remains a leaf and
the graph is acyclic. All
packages forbid unsafe code. Clippy requires time through explicit inputs/ports
and bans `HashMap`/`HashSet`; use ordered collections such as `BTreeMap`/`BTreeSet`
or `IndexMap`/`IndexSet` when those dependencies are introduced.

`outreach-mail` is an adapter leaf depending on core and canon. Its live Graph,
Release attachment-input and private contact-table implementations are described
below. No scheduled entry point instantiates them in this slice.

The short-note sibling inventory is a read-only ledger projection. Its scopes are
`same source and input IDs` for explicit request coordinates, `derived source and
input IDs` for headline/report or ancestor evidence, `input IDs only` when no
source is available, and `unavailable` on projection failure. Derived scope can
supply public citations, but preserves the conservative ownership rule: unlisted
questions belong to another note. Only explicit full scope with zero omissions
can establish that an unlisted question is unowned. Entries are capped after
collapsing result lines to their heads and merging their public delivery; omissions
count lines, including skipped or unreadable rounds grouped by recoverable line
identity. Heads are chosen among live members using continuation and parent
links, then ledger physical order; task update counters do not order rounds.
Superseded history does not block replaceability, and public deliveries survive
retirement of every note round. Entries outside the source match retain only
overlapping problems and the existing anonymous coverage shape. Offloaded
inventories use the original scope for citation instructions.

## Run

From `rust/`:

```sh
cargo fmt --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo install cargo-deny --version 0.20.2 --locked
cargo deny --locked check
python3 check_architecture.py
python3.12 vectors/generate.py --check
python3.12 -m unittest discover -s vectors
python3.12 check_live_workflows.py
python3.12 check_live_sql.py
python3.12 parity/compare.py
python3.12 parity/validators.py
python3.12 parity/signing_ingest.py
python3.12 parity/shortnote_acceptance.py
python3.12 parity/builders.py
python3.12 parity/automation_order.py
cargo run --locked -p outreach-cli -- --help
```

Use **CPython 3.12** for generators, parity and Python suites; CI pins the same
minor version. Its `unicodedata.unidata_version` is **15.0.0** (not 15.1).
`unicode_vectors.py` records every code point's category/`str.isprintable()` range
and every changed casefold, and generates the Rust tables. Phase 2 also generates
CPython's lowercase, cased and case-ignorable tables and alphanumeric ranges.
Mailbox and packet address lowercase uses those tables, including final sigma.
Rust tests check all
1,112,064 Unicode scalars plus Python `repr` at every category-range boundary.
Full casefold mappings include unchanged scalars implicitly, so newer Rust Unicode
assignments cannot change this contract. Newer Python releases can change these
vectors; the generator rejects a Unicode version mismatch instead of refreshing
silently. Updating this pin requires regenerating and reviewing both tables and
vectors. The separate NFKC registry helper still uses the pinned
`unicode-normalization` crate's Unicode tables. Thread stages
and decision labels that call Rust `to_lowercase`/`to_uppercase` still follow
the Rust standard library's Unicode tables, rather than CPython 3.12's tables.
These operations can differ from Python for characters assigned or changed
after Unicode 15.0, and are outside the exhaustive casefold/nonprintable parity
claim. Pinning them to CPython would require generating and reviewing
upper/NFKC tables from the selected interpreter.

Canon tests read committed JSON directly; ledger tests invoke Python to create
a temporary synthetic database through the existing Python writer. No private
inputs or current source snapshots enter committed vectors.
The `outreach-cli` unit test
`tick::collection::tests::io_deadline_and_exhaustion_match_python_tick_ports`
also invokes `python3.12` and imports `managed.tick` from the engine checkout to
compare the production Python deadlines and deferred-budget state with Rust.
Running the workspace tests requires that interpreter and the `managed/` sources.

Automation candidate selection and priority/fairness ordering live in
`outreach-core::automation`, exposed by the existing `outreach-creation-recovery`
helper under `outreach.automation-order.v1`. `managed.automation_order` supplies
only scheduling fields and persists the returned rotation and fairness turn;
the existing Python reconciliation branches still own continuation effects.
The configured review limit applies to bounced rows using effective thread
inputs. An operator reopen permits one more revision. A recorded user answer
can continue at any count without consuming another revision. Malformed
counters remain candidates for the original branch to validate. Unknown
submission rounds also remain candidates so their original
error occurs only when the row is reached. The adapter fails closed on helper
errors and preserves stderr for diagnosis.
Mail revisions precede guard continuations and other candidates. After an urgent
attempt, a persisted fairness turn reserves the oldest deferred candidate's first
slot; the remaining slots keep that priority order. Creation-budget exits retain
the entire unvisited candidate tail in its original deferred rotation. The
synthetic parity check compares every state/kind and raw/projected fields with
the legacy branch predicates. Aggregate setup/loop timing is reproducible with
`python3.12 managed/tests/benchmark_automation.py --repeats 5` from the engine root.

The dependency audit allows MIT, Apache-2.0, BSD-3-Clause and Zlib licenses and denies
advisories, yanked dependencies, duplicate dependency versions, wildcard versions,
and unknown registries/Git sources. Its only license exclusion is the local
unpublished workspace packages: this repository has no declared license, and this
slice does not assign one. All third-party dependencies are audited. There are no
advisory exceptions.

## Byte parity

`outreach-canon` provides:

- `parse` and `canonical`: Python's
  `json.dumps(sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False)`
  followed by UTF-8 encoding, within the domain and bounds below. Integers retain
  exact precision through CPython's default limit of **4,300 decimal digits**;
  the minus sign does not count. Both parsing and serialization reject larger
  integers, including an oversized value overwritten by a duplicate key.
  Floating-point
  literals round to IEEE binary64; Ryū supplies shortest round-trip digits, then
  the formatter applies Python's notation thresholds, exponent signs/padding,
  `.0` and negative zero. `1e16` becomes `1e+16`; `1e-5` becomes `1e-05`.
- `dumps` with `SerializeOptions`: explicit separators, string indentation,
  `ensure_ascii`, `sort_keys` and `allow_nan`. Default separators are `(', ', ': ')`
  without indentation and `(',', ': ')` with indentation. `Some("  ")` represents
  Python's `indent=2`. Parity covers finite JSON values, Unicode scalar strings
  and original insertion order. Duplicate keys keep their first position and
  last value. Nonfinite values remain outside the representable domain. Within
  that finite domain, `allow_nan=True` and `False` give the same bytes. The CLI
  uses Python's `indent=2` / `ensure_ascii=False` options and trailing newline;
  exceptions preserves Python's separate compact JSON/text renderer.
- `event_identity`: registry and Sent Items event IDs use sorted keys, raw Unicode,
  Python's default spaced separators and default `allow_nan`, rather than the
  compact canonical format. Vectors come from `registry.record_event` and
  `sent_events.record_page` with synthetic contacts/messages and stubbed I/O.
- `sha256` for raw bytes and `digest` for canonical JSON, which also supplies
  request/result/packet hashes and control event IDs. Helpers reproduce queue
  workflow digests, attempt keys, delivery tokens, registry identities, pipeline
  request IDs/source identities, staged asset names and artifact keys.
- Plain HMAC-SHA256 envelope signing, exact lowercase hex comparison using
  `subtle::ConstantTimeEq`, the Mathesis delivery purpose wrapper, and the exact
  pre-signature field gates for review, decision, pool adoption, failed requeue,
  draft revision, submission review and Mathesis delivery. Decisions include both
  answer maps and explicit `close` actions. `sign_review` also
  reproduces edit/rebind validation and automatic workflow rebind, given an
  explicitly resolved current workflow hash. These are cryptographic gates;
  task state, result bindings and permissions still require coordinator checks.
- `input_identity`: the canonical receipt tuple of Python-stringified asset ID,
  name and digest. Missing ID, missing digest, null and all scalar ID types are
  covered; GitHub asset IDs are integers or strings. Non-scalar IDs are rejected.
- `workflow`/`workflow_inputs`: the current scoped `control.workflow(kind)` formula,
  including raw file text, mail voice guide, runtime inclusion, submission policy,
  and selected automation sections. A reader callback supplies already-resolved
  UTF-8 text. Missing voice is allowed only when the caller explicitly identifies
  a historical source-only pin. Data overlay selection, hosted policy requirements,
  commit verification and `git show` remain the future adapter's responsibility.

Use `outreach_canon::parse` for incoming JSON. It avoids serde_json's reserved
arbitrary-precision number marker being interpreted as an ordinary object's value;
such object keys must remain literal data. Duplicate keys follow Python's last
value rule, and object sorting uses Unicode code-point order. Unicode normalization
is never applied. Unpaired surrogates cannot produce Python UTF-8 digest/signature
bytes and are rejected by the Rust parser; Python itself can temporarily hold them
in a `str` returned by `canonical`. NaN, infinities and overflowing floating-point
literals likewise produce no canonical bytes. Finite underflow preserves signed zero.

Both parsing and serialization use explicit stacks and accept at most **512
nested arrays/objects** (the root container counts as one). Deeper input returns
`Err`, including a deep value overwritten by a duplicate key. The walk visits
each token/value once without rescanning subtrees; object insertion/sorting has
the usual ordered-map/sort cost. This fixed bound deliberately diverges from
Python's interpreter-dependent `RecursionError` threshold; it prevents stack
overflow and quadratic subtree scanning.

Use `float(f64) -> Result<Value>` for every Rust-created floating-point value;
NaN and both infinities return `Err`. Incoming float literals also go through this
constructor after binary64 rounding. `serde_json::Value::from(f64::NAN)` loses
the NaN by converting it to `null`. Calling `canonical` on values not produced by
`parse` or the checked constructor is unsupported; engine helpers compose these
values with ordinary strings, booleans and integers. The future `CanonValue`
boundary will enforce this provenance at the type level.

## Golden vectors

`vectors/generate.py` imports the current Python engine. Its random seed and test
key are fixed and public. All vector inputs are synthetic; no current workflow
text or source-file SHA-256 receipts are embedded or pinned. It intercepts real Python
verification paths at `hmac.compare_digest`, before any ledger access or effect,
to record both the field gate and the comparison. Expected signatures, hashes,
review edits/rebinds and workflow hashes come from Python. The non-Mathesis
signature oracle calls the production `control.sign_review` byte signer with
review-specific validators stubbed for deliberately invalid mutation cases; each
family's unmodified verifier independently checks its HMAC and real field gate.
The attempt-key formula exists only inline in `Queue.dispatch`; the generator
calls that entry point on a fake queue and captures the actual intent INSERT,
stopping at its checkpoint before a transport can run. No credential, ledger,
private checkout or external service is used.

| Family | Vectors | Coverage |
| --- | ---: | --- |
| Canonical JSON + SHA-256 | 4,133 | 4,096 seeded random values; 4,300-digit signed integers, depth 512, raw UTF-8 including astral keys, controls, duplicate/reserved keys and rounding cases |
| Binary64 formatting | 15,848 | 10,000 seeded random bit patterns; decimal thresholds and neighbors across the finite exponent range, halfway cases, subnormals and signed zero |
| Signed envelopes + event digests | 168 | 24 synthetic examples in each of seven signature families |
| Signature verification | 2,952 | Real Python field gates; changed fields/keys, extra/missing fields, signature type/case/length and schema edge cases |
| `sign_review` | 216 | Every kind, current/changed workflow, optional body edits, automatic/explicit rebind and refusals |
| Identity helpers | 516 | Receipts, request/registry/source IDs, attempts, assets, artifacts, queue workflow digests and delivery tokens |
| Rejections | 16 | Nonfinite/overflowed floats, unpaired surrogate strings/keys (including raw UTF-8 mixed with escapes), 4,301-digit signed integers and overwritten oversized integers |
| Registry / Sent Items event identity | 48 | Real event builders and default spaced JSON identity bytes |
| Serializer options | 384 | Separators, indentation, ASCII escaping, sorting and allow_nan with original insertion order |
| Ordered parse | 3 | First-occurrence key position, last value wins, nested duplicates and reserved marker keys |
| Python equality | 1,550 | Bool/int/float equivalence, exact huge-int vs float comparisons, nested containers and key order |
| Explicit depth bound | 1 | Python accepts depth 513; Rust deliberately rejects it |
| Unicode text | Exhaustive | All Unicode categories, printable ranges, repr boundaries and all changed casefold mappings from CPython 3.12 |
| Workflow formula | 298 | All seven kinds plus Python's fallback; synthetic text, each input changed/missing, automation scoping/reformatting and historical voice omission |

The Python test regenerates every vector in memory and compares the complete file
bytes. Separately, on every CI run, `check_live_workflows.py` calls the real
`control.workflow` against the current public `managed/` tree, captures the actual
file inputs and expected digest, and streams them to the Rust `check_workflows`
example. It checks all seven kinds and the fallback without reading a private
policy overlay or saving source snapshots. Changes to workflow text never require
regenerating committed vectors; changes to the hashing formula require a Rust
adaptation and may require new synthetic cases. CI runs on changes to `rust/`,
`managed/`, `scripts/short_notes/` (imported by publication), or its own workflow. To refresh after an intentional byte-contract change:

```sh
python3.12 vectors/generate.py
python3.12 vectors/generate.py --check
cargo test --locked --workspace
```

Review the changed vectors together with the Python change and adapt Rust until
every vector matches. Do not normalize a mismatch away or change Python to fit
Rust. The current slice adds immutable ledger reads and four read-only commands.
Network adapters, live recordings and cutover remain later work.

The isolated Rust workflow pins third-party actions to full commit SHAs, installs
the toolchain named by `rust-toolchain.toml`, and has a timeout and concurrency
group. It uses `cargo test`; the unused nextest configuration has been removed.
It adds no production workflow calls, publication steps, default-runner changes
or repository-wide CI policy changes.

## Snapshot commands and parity

From the repository root (or use `rust/target/debug/outreach` after building):

```sh
rust/target/debug/outreach control status --compact --snapshot /path/snapshot.sqlite3 --root /path/data
rust/target/debug/outreach control reviews --snapshot /path/snapshot.sqlite3 --root /path/data
rust/target/debug/outreach control exceptions --snapshot /path/snapshot.sqlite3 --root /path/data
rust/target/debug/outreach control review-digest --work /path/work.json --root /path/data --format json
```

`--root` defaults to `OUTREACH_DATA_ROOT`, then the engine root. Config comes
from `root/config.json`, with `private-data/config.json` used only for a local
engine checkout lacking the root file, matching `location.load_config`. Owner
labels use that same config. Workflow inputs come from the current public
`managed/` tree and the data root's `policy/managed/` overlay; Python source files
always come from the engine. Hashes are read when the matching view needs them:
owner-draft reply/firstcontact rows in exceptions, and each eligible review in the
digest. Unlisted/missing digest kinds use Python's research-source fallback.
Missing digest workflow files suppress that item's change flag; missing required
owner-draft workflow files fail the command, matching Python.

`--engine-root` or `OUTREACH_ENGINE_ROOT` selects the public source tree. The
default is discovered from the current directory's ancestors at runtime; an
installed binary outside a checkout requires an explicit tree. No build-machine
path is compiled into the default. `--now UNIX_SECONDS` injects the status clock.
Use a closed snapshot: `Ledger::open` refuses existing `-wal` or `-journal` files,
since immutable SQLite ignores pending changes in them. This is a deliberate
stricter gate than the offline Python adapter. An existing `-shm` file is left
untouched. The reader has no public connection/SQL escape hatch or write API.

`review-digest` requires `--work` and defaults to **text**, matching Python. It
does not synthesize the much broader `automation.work` inventory. `exceptions`
accepts the same optional work file and defaults to compact **JSON**; without
`--work`, it uses the snapshot's tasks. `reviews` preserves request/result field
order, original row arrival order, review eligibility and event revision binding.
Unknown current task kinds/states fail closed; historical event states remain
opaque strings, as in Python. The model includes all 7 live kinds and
26 live states, including owner-discarded and question-closed. Unknown task-data
fields and pipeline payloads stay as canon values; known pipeline keys/prefixes
are classified without imposing future payload schemas. TaskData round-trips the
exact canonical bytes, including arbitrary integers and unknown nested fields.

The former phase-2 canon gaps are implemented here: order-preserving parsing,
Python output separators, `CanonValue` deserialization through `RawValue` plus
the bounded canon parser, and public recursive `python_eq` (`1 == 1.0 == True`,
with exact integer/float comparisons). `CanonValue` exposes no mutable inner
value or conversion from an unchecked serde value. Programmatic output assembly
continues to use `Value`; incoming adapter/model JSON uses canon exclusively.

`python3.12 parity/compare.py` builds temporary SQLite fixtures with the live
`Tasks` writer and test request helper. It reuses every synthetic work/table
snapshot exercised by `managed/tests/test_exceptions.py`. The original suite
checks **8 command variants × 61 fixtures = 488 successful byte comparisons**.
`parity/review_findings.json` adds named, committed synthetic reproducers from the
independent review (**62 fixtures, 139 comparisons, including 87 expected
failures**), including all five inputs from the earlier supplied generator,
the round-3 `threademail`, `nodecisions` and 200,000-event probes, missing
workflow inputs, registry fallbacks, mailbox lower/casefold distinctions, invalid
configurations, malformed affair addresses, raw review marker values and
historical event states. The harness compares successful
stdout bytes and separately requires both implementations to fail for negative
fixtures; Rust must return a nonzero exit other than 101, with no panic or signal.
It hashes the snapshot and all preexisting side-file contents before and after.
All generated databases and command outputs remain in a TemporaryDirectory or
captured subprocess output and are removed. No file under `managed/` is changed.

`check_live_sql.py` captures SQL emitted by live `Tasks.lane_rows`,
`Tasks.owner_questions`, `Tasks.counts` (both columns), and `pipeline.status`
(both pipeline counts and source selection), then
compares it with the exact frozen read queries used by Rust, ignoring formatting
whitespace. CI runs this alongside the live workflow check. The lane query now
returns the same columns as Python; request/data cross the adapter individually,
without a surrounding SQLite JSON re-serialization.

For an operator's private snapshot, run locally:

```sh
python3.12 rust/compare_private_snapshot.py /path/snapshot.sqlite3 --root /path/private-data
# Add --work /path/work.json for the digest and work-file exceptions variants.
```

This script uses the same comparison code. It prints only counts, exit codes,
stdout lengths and mismatch offsets, never private output or diffs; it saves no
results and checks the snapshot bytes/sidecars. Without a work file it compares
four variants (status, reviews, JSON exceptions and text exceptions). It does not
look for, download, or copy private snapshots. Private parity is operator-run and
is not a claimed validation of this public slice.

rusqlite is pinned to 0.41.1 with **bundled SQLite 3.54.1** and default
features disabled; Python links to its interpreter/platform SQLite, whose version
can differ (this machine's CPython 3.12 also reports 3.54.1). Parity tests use both
engines but do not claim support for every older system SQLite version. The
benchmark prints Python's SQLite version so its measurements can be interpreted.
The unused cache/WebAssembly feature tree is excluded. Ordered serde JSON needs
the permissive Zlib license (foldhash); license/advisory/source/duplicate checks
remain enabled without exceptions. Clippy bans `serde_json::Map::remove` because
it swaps entries with `preserve_order`; use `shift_remove`. Architecture checks
also forbid `str::parse::<Value>()`, including re-exported/renamed `Value`.
The 512-container / 4,300-integer-digit bounds remain unchanged. Reader tests
verify SQLite rejects write SQL and refuses missing snapshots and pending side
files, with all bytes preserved.

## Local performance benchmark

Run `python3.12 benchmark.py` from `rust/`. It builds release, measures the
baseline synthetic ledger (2,000 tasks by default) and an event-heavy ledger
(5,000 tasks, 40 events per task, 200,000 events total, with 100 reviewable
tasks), and measures three independent subprocess runs per command and
implementation, alternating execution order. Time is the median wall time; RSS
is the largest child peak from `wait4`, excluding the parent and fixture builder.
Stdout hashes must agree; time and peak RSS must both be at most 2× Python. Use
`--no-event-case` only when a quick baseline run is needed. This benchmark is
intentionally outside CI, and removes its database and output files on
completion.

On Darwin arm64 / CPython 3.12.13 / SQLite 3.54.1:

| Case / command | Python seconds / peak MiB | Rust release seconds / peak MiB | Rust/Python time / RSS |
| --- | ---: | ---: | ---: |
| baseline / exceptions | 1.108 / 307.1 | 0.433 / 420.3 | 0.39× / 1.37× |
| baseline / reviews | 2.685 / 647.9 | 0.818 / 526.2 | 0.30× / 0.81× |
| 200,000 events / reviews | 1.057 / 53.0 | 0.080 / 32.4 | 0.08× / 0.61× |

The task adapter parses each request/data column once through canon and moves it
into the view. Exceptions coalesces work sections by ownership, then builds its
children map once. Reviews filters by reviewability first, then scans events once
in SQLite sequence order and compares borrowed event text without parsing or
retaining historical packet payloads. Only event summaries for reviewable tasks
cross into core.

## Offline signing, stage files and ingestion replay

`outreach-core::envelopes` supplies lossless typed review, decision (answers or
close), draft-revision and request envelopes. Admission validators keep Python's
field/signature/semantic gate order. `transitions` implements review binding,
verdict, decision and draft revision without I/O. Binding comparison checks all
four fields and refuses extra/missing fields, with Python numeric equality for
the revision. HMAC comparison remains in canon through `subtle::ConstantTimeEq`.
An edited review returns the exact replacement packet bytes as a required
preservation effect; the offline adapter keeps the effect local.

`ingest::Replay` owns its model, applies each admission transaction atomically,
and models the forced-save generation without creating a snapshot. Transactions
journal appended lengths and replaced rows, then undo in reverse order on failure;
they do not clone the tasks, history, control or pipeline tables per asset. It reproduces
prefix/name ordering, per-asset receipt identity, receipt pruning, digest checks,
missing-key skips, duplicate control events, one failure per digest per pass,
three-strike give-up and generation-bound receipts. The handlers cover requests,
local results, submission reviews, reviews, decisions, draft revisions, Mathesis,
prompt requeues, failed requeues, pool adoption and the two backfill families.
Source, ownership, packet, continuation and sent-note revision checks use supplied
rows/configuration and local recorded artifact bytes. Unknown model JSON stays
lossless. The immutable adapter exports every persistent table, including the
eight queue tables. Replay restores task migrations in memory and emits rows
sorted by primary key, with canonical JSON columns. Known numeric time fields
are replaced with their global order ranks, preserving ties and cross-table order.

The key comes from `OUTREACH_REVIEW_KEY`, `--key-file`,
`OUTREACH_REVIEW_KEY_FILE`, or Python's default local key path. File keys use
Python whitespace stripping, including `\x1c`–`\x1f`. Keys never enter output.

```sh
# Python sign-review output format: indent=2, original key order, UTF-8, newline.
rust/target/debug/outreach control sign-review unsigned.json --kind reply --output signed.json

# Stage bytes: canonical JSON without a newline; no Release upload.
mkdir -p /tmp/outreach-inputs
rust/target/debug/outreach control review signed.json --snapshot /path/snapshot.sqlite3 --output /tmp/outreach-inputs
rust/target/debug/outreach control decision decision.json --output /tmp/outreach-inputs
rust/target/debug/outreach control stage-draft-revision --snapshot /path/snapshot.sqlite3 \
  --task TASK --packet replacement.json --reason 'Checked correction' --output /tmp/outreach-inputs
rust/target/debug/outreach control enqueue request.json --root /path/data --output /tmp/outreach-inputs

rust/target/debug/outreach control replay-ingest --snapshot /path/snapshot.sqlite3 \
  --inputs /path/input-window --root /path/data --generation 100 --now 2000000000
```

`review` requires `--snapshot` and runs the coordinator verdict preflight on an
owned copy before staging the supplied signed envelope. Unsigned, stale or
otherwise rejected reviews produce no output file. `decision` stages exactly the
supplied value, including an unsigned envelope, without requiring a key or running
an admission preflight. A supplied snapshot remains protected from output writes.
`draft-revision` also stages the supplied envelope; its optional snapshot preflights
admission. Only `sign-review` signs a supplied envelope; it preserves Python's
narrower signing checks and automatic workflow rebind. The `stage-*` selection
builders construct their signed envelopes from the selected task and inputs.
`enqueue` also checks pinned local Git workflow inputs. `stage-thread`, `stage-inbound`, `stage-submission`,
`stage-mathesis` and `request-submission-review` use Python's selection arguments,
plus `--root`, `--output` and a snapshot for selections that need existing tasks.
Thread/submission builders resolve local Git pins; optional `--revision` and
`--policy-revision` select explicit already-present commits. Submission staging
copies the explicitly selected input bytes to the output directory's
`resources/<release-tag>/<name>` tree for later operator handling. It performs no
upload or readback against a service. Mathesis selection checks the local handoff
and produces its ordinary or collection envelope without delivering it.

The replay input directory contains control input JSON files. An optional
`assets.json` list supplies original Release metadata (`id`, `name`, `digest`),
including intentionally wrong digests; otherwise metadata uses the filename as
ID and the actual file hash. Local-result artifact readbacks require recorded
bytes at `resources/<release-tag>/<name>`. Absent resources are reported as
rejections; offline replay cannot establish a remote readback without its bytes.
Paths are confined to the supplied directory. `--passes` repeats the window on
the same owned model, including idempotence, give-up and generation behavior;
`--no-key` tests the production skip/refusal paths. Replay stdout can contain
private task data. All offline outputs use `create_new` by default, including
stage resources and signing output. `--overwrite` explicitly permits replacing an
existing output file. Outputs equal to the supplied snapshot, including symlink,
hard-link and parent-directory aliases, are always refused, even with that flag.

Input assets use a separate decoder matching `Path.read_text` and `json.loads`:
UTF-8 errors include the byte/range and reason, universal newlines are normalized,
and JSON syntax errors report Python's message and Unicode line/column/character
positions. Nonfinite numeric tokens reach the ordinary field/signature gates;
canonical encoding still refuses them. Persisted non-object `ingest_rejected`
values and task data return errors rather than panicking.

For an operator's real window, the local comparison script prints **counts only**:

```sh
python3.12 rust/replay_private_inputs.py /path/snapshot.sqlite3 /path/input-window \
  --root /path/private-data --generation 100 --now 2000000000 --key-file /path/review.key
```

It opens the original read-only, runs the live Python `Ledger.ingest` on a separate
temporary backup, runs Rust on its owned model, and compares canonical logical
dumps, errors and generations. Only file/policy/clock/Release ports are replaced;
Python's validators and transition methods run unchanged. It checks snapshot and
sidecar hashes before/after, saves no dump, downloads nothing and cleans its
temporary copy. The caller supplies the starting generation, clock, assets and
required resource bytes; no private window is discovered automatically.

The synthetic differential suites exercise 4,572 request/packet/source-gap/time
cases (4,048 identical rejections), 242 byte-equal signing outputs, 13 supported ingestion
families across 378 replay cases / 1,509 passes (654 matching rejections), and
17 byte-equal stage selections/resources subsequently accepted by Python.
Replay covers PASS/BOUNCE/HOLD, answer and close decisions, wrong states, stale
bindings, duplicate events, reply/firstcontact edits and edit refusals, agent-held
and parked results, owner/mail workflow rebinds, invalid signature types, all
eight queue tables, no-key ingestion and repeated rejection/give-up. Coverage
also includes basic/week ISO dates, offsets and fractional truncation. Reply
supersession compares integer UTC microseconds, so a one-microsecond difference
does not disappear when converting a timestamp to a float. Generators
use the live Python code with fixed random seeds. `validators.py` compares error
strings as well as acceptance. Comparison uses canonical bytes, so Python's
`True == 1 == 1.0` cannot hide a changed JSON type in a stored envelope.
Round-two regressions in `parity/ingestion_regressions.py` additionally check
32 committed malformed-asset fixtures across four passes, nonfinite and oversized
number gates, partial-batch rollback, command contracts, output aliases and
explicit overwrite, corrupted ledger values, and a fresh private-script process
with root-bound defaults and an explicit key file. These run inside the existing
signing/ingestion CI step. Rust must never panic for a negative case.
CI runs all three new suites alongside
the existing architecture, SQL, workflow, vector, fmt, clippy, test and deny gates.

The local synthetic transaction benchmark is reproducible with
`python3.12 rust/benchmark_ingest.py`. It uses 2,000 tasks with about 64 MB of
payloads, 100,000 historical events and 100 signed recovery assets. Each mode runs
three times in a fresh process and must produce the same final table digest.
On Darwin arm64, median process wall time / peak RSS was **1.465 s / 307.0 MiB**
with row journaling and **7.600 s / 524.5 MiB** when emulating the removed
five-table copy around those same transitions. These measurements include
synthetic model construction and final hashing; the baseline mode also retains
the new journal and adds back the old copy cost. This is a local measurement,
not a CI timing gate.

## Remaining boundaries and phase 3

- Production ingestion, durable forced-save intent boundaries, reconciliation,
  Release upload/download and all live ledger writes remain Python-owned.
  Live Rust network adapters, the other coordinator/delivery/publication stages
  and cutover belong to later phases. Phase 3a adds opt-in Python recording and
  offline Rust Mathesis delivery; it does not enable production replay. The local replay does not confer
  production write authority.
- Other phase-1 operator inventories (`work`, full `status`, `todo`) and network
  Release restore are not exposed by this CLI. The current work/status builders
  were read for their command contracts; the full automation inventory remains
  Python-owned.
- Strict canon parsing rejects nonfinite values before duplicate replacement;
  ingestion decoding follows Python's last-value replacement, so
  `{"a":NaN,"a":1}` decodes to `{"a":1}`. Nonfinite values cannot be canonically
  encoded or signed. Lone surrogates remain outside canon's representable domain.
- Python accepts 513 nested arrays; Rust deliberately rejects beyond 512.
  Registry affiliation regexes use Rust's regex syntax; unsupported Python regex
  constructs produce an explicit error rather than silently skipping a gate.
- `Ledger::tasks()` is the single full-task read path; `task_values()` has been
  removed. It returns typed `Task`/`Request`/`TaskData`, which the current view
  boundary consumes into ordered values without cloning payloads. Partial work
  views retain their permissive projection boundary; full request validation would
  reject some partial inputs that Python intentionally accepts here.
- Ledger and CLI now use error enums (`Io`, SQL/ledger, canon data, and argument or
  snapshot errors), not `Box<dyn Error>`. Core uses canon's typed data error. Rust
  reports command failures with exit 2. Ingestion rejection text is compared with
  Python wherever it is retained in the logical dump or returned error list.
  Config capacities and revisions use signed 64-bit integers; Python can represent
  larger values, which Rust rejects explicitly. Typed ledger reads also reject
  malformed/missing request IDs and current discriminants earlier than Python.
- The two-day owner-question policy is in core. Pipeline scenario IDs remain in
  the frozen SQL projection because it must track the live Python query exactly;
  moving that unrelated status selector into typed core policy remains later work with a
  corresponding live-query parity check.


## Offline stages and recording (phases 3a–3b)

Python remains the only production ledger writer. Rust ports Mathesis delivery,
publication `advance`, and sent-event reconciliation/status recording behind typed
service traits. No Rust network adapter, production replay, uploader or cutover
is enabled. Phase 3c adds the CMA pool and reviewed mail delivery; Python retains all production write authority.

`../scenarios/README.md` describes the **1,904 Python-first scenarios** and their
source-test map. Rust matches **1,896**, with eight intake cases skipped. Run:

```sh
python3.12 ../scenarios/runner.py
python3.12 scenarios.py
python3.12 -m unittest discover -s ../scenarios -p 'test_*.py'
```

`persistence::Ledger` seals the persistence port. Only that wrapper can acknowledge
an immutable saved snapshot; permit constructors are crate-private. A permit
contains the committed generation and snapshot digest, and the wrapper separately
checks that its logical input still matches the saved input. Every external write
consumes its typed `Persisted<I>`, including an uncertain call. Neither cloning
nor deserialization can reconstruct a permit. Four compile-fail doctests cover
construction, a raw-intent write, an external persistence implementation and reuse
after consumption. A unit test checks changed-state and failed-save refusal.
Scenario fakes check the actual committed digest/generation on every write.

Publication uses typed GitHub Release and short-note service ports. It preserves
standing decisions, exact PASS bindings, exclusions, retry schedules, priority,
success caps, immutable publication requests, Mathesis history and signed
selection ingestion. A note revision queued by a non-Mathesis row takes the
delivery-only path; its signed delivery envelope can recover the final queued
record after a lost save or interruption. The package service owns filesystem,
metadata/PDF/ZIP validation and preparation; extraction runs the real Python
validators, while Rust signs and ingests the resulting selection independently.
Live Rust implementations of these adapter contracts remain later work.

Sent events use a typed metadata-only mailbox and a contact-rendering/persistence
port. Matching uses exact receipt IDs, never subjects or bodies. Paging, aliases,
manual-event tolerance and deduplication run in core. After rendering, a page with
new events, scoped table changes or unpushed local commits gets a forced-save
`sent-events-pending` intent before the table commit. Clean pages use only the
ordinary debounced cursor save. The intent's contact-table digest binds Rust's
typed permit for parity; Python recovery reads only the cursor and deduplicates
against the actual contact rows. Recovery reuses the frozen `until`, including a
retried first page without a pagination link. A changed `live_since` immediately
deletes the stale intent, even if page admission or fetching fails. The cursor
advances only after persistence succeeds or no push is needed. The coordinator
entry point retains a content-free status.

Recording is off unless `OUTREACH_RECORD_DIR` names a private directory outside
the engine checkout. Use a new directory per run. Python writes locked canonical
JSONL to mode-0600 `calls-PID.jsonl`; recording failures cannot change a completed
effect. Transport records preserve ordered requests, body digests, original keys,
statuses, read responses, write receipts, exceptions, admission decisions and
committed Release pointers. Write bodies are digests. Multipart identity ignores
the random MIME boundary. There is no automatic upload or retention job;
`managed.recording.pending_uploads()` is an integration hook only.

Version-2 stage frames never embed a ledger dump. They contain streaming canonical
logical table digests, timestamps/admissions, the ordered service observations,
bounded row deltas and only opened data/policy files. A row-hash index of the
closed start snapshot supplies unchanged rows; each boundary delta observes
changes by earlier unported stages. After a supported frame, the next delta
is relative to that frame's final rows. Hashes verify both the delta's base and
its complete resulting logical state. They do not traverse `tables/` or `managed/`.
Only the rendering service's three table output files are captured. Each complete
stage event, including its JSONL newline, is limited to **1 MiB**; an individual
opened file is limited to **512 KiB**. A larger or incomplete capture emits a small
`<stage>_stage_unavailable` digest record and replay counts it as skipped. A test
uses 300 synthetic payload rows plus an unrelated 2 MiB file and verifies a bounded
frame without ledger rows or the unopened file. Another tests the overflow path.
The existing private transport records are separate from this stage-frame ceiling.

Redaction shares `run_log.SECRETS` and its environment-key registry. It masks
plain, URL, JSON, base64 and hex token encodings; credential fields, credential
URLs and generic CLI credential-header strings; and credential echoes in read
stdout and encoded files. Signed receipt HMACs remain verification material.
Redacted frames are skipped. Recordings remain private correspondence/research
data after credential masking.

The local command supports all five ported stages and prints **counts only**:

```sh
cargo build --locked --offline -p outreach-core --example scenarios
python3.12 replay_mathesis.py /private/run-recording /private/start.sqlite3 --key-file /private/review-key
```

The historical command name remains compatible. The closed snapshot is opened
read-only/immutable and hashed before and after. Its start pointer and logical
digests must match; no key or input is discovered automatically. The key travels
to the local runner in memory. Sent replay needs no signing key. Consecutive
supported frames use the preceding replay's owned logical rows plus the recorded
boundary delta. Unported stages are observations at those boundaries; their own
logic and external calls are not executed by Rust. Full tick execution remains phase 3d/later work.
Subprocess output is captured, so only `equal`/`different`/`skipped` counts escape.
Missing keys, redaction and unavailable captures are skipped; malformed evidence,
snapshot mismatches and unequal outcomes fail with `different`. No dump, upload,
coordinator tick or live service call is performed.


## CMA pool and reviewed mail (phase 3c)

`outreach-core::sandbox_pool` owns pool policy, lifecycle intent keys and group
retention. Its typed CMA port requires snapshot-bound permits for lifecycle and
retirement writes. Placement counts only accumulate as telemetry. A group's last
healthy Sandbox remains available across empty or paused ticks; idle retirement
of surplus capacity considers queued, active and pending-review work without
reading admission switches. Cleanup retains quota evidence, ownership, the
per-tick Agent allowance and operator checks. The existing CMA adapter owns the
bounded stop-before-delete protocol; its native tests remain in the Python suite.

`outreach-core::delivery` owns reviewed routing, owner gates, recipient conflicts,
queue reservations, send boundaries, receipts, retries, owner-sent observation,
draft replacement and stale-draft recovery. Draft and send permits have distinct
intent types. The mailbox port supplies fresh Graph preflight and readback;
`delivery::mathesis` also ports the once-per-correspondent policy for reuse by a
future Graph adapter. Registry registration/rendering remains a separate service
with checked evidence and compared files.

The sealed ledger can restore a capability from an independently verified saved
snapshot observation. Its stored logical digest is distinct from the immutable
snapshot SHA; changed input cannot reuse that capability. An unsuccessful save
cannot replace the earlier receipt. Compile-fail tests cover constructing or
reusing permits and passing an owner-draft permit to automatic submission.

There are 1,366 pool operation cases and 294 mail cases, extracted from 298
additional native tests. See `../scenarios/test-map.json` for every invocation and
`../scenarios/README.md` for native coverage and adapter boundaries. No expected
ledger output drives an adapter. Python passes the cases before Rust comparison.

Opt-in recording covers both stages with the existing 1 MiB frame ceiling and
streaming logical fingerprints. Pool frames retain bounded runtime inputs and
explicit group order; delivery frames retain task and queue clock observations.
A restored receipt is bound to the independently fingerprinted saved input.
The local replay command accepts both stages without a signing key and preserves
consecutive frame state. Its public output is `equal`/`different`/`skipped`
counts. No Rust network client, production ledger writer or cutover is enabled.

Phase 3d still owns mailbox intake (including the eight deferred scenarios),
advance/admission, pipeline and continuations, issue filing and maintenance.
Production switch-over, live adapters and rollback acceptance remain later gates.


## Phase 3d: mailbox intake and scientific issues

`outreach-core::mailbox` supplies a typed read port, Inbox intake, explicit
inbound hydration, coverage checks, Sent-subject cache transitions, owner and
refusal gates, and immutable attachment input preservation. Staged request
building and coverage reuse phase 2; task insertion reuses its supersession and
carried-answer transitions. The scenario adapters never open Graph or write a
production ledger.

`formalization_requests` and `prior_work_issues` share the typed `GitHubIssues`
port. Every issue POST consumes a single-use permit bound to the acknowledged
snapshot. Complete inventory, closed-issue reconciliation, uncertain outcomes,
backoff, bounded/deferred work and exact reviewed evidence all run in core.
Scientific evidence projection and local previews are independent Rust logic;
Python remains the production writer and service adapter.

All **2,207 scenarios** pass through Python before Rust, with equal ordered
external writes and final logical tables/files. This includes 262 phase-3d cases
from 137 source tests, plus 49 independent-review regression scenarios. See `../scenarios/README.md` and `test-map.json` for exact
conversion counts and native coverage retained by design. The Rust CI job runs
all stages and the local recording replay tests.

The local `replay_mathesis.py` check now accepts intake, inbound, formalization
and prior-work frames without a signing key. Its normal output remains counts
only. To preserve the existing recording scope, new intake/inbound frames containing Graph `body`, `uniqueBody`, `bodyPreview`,
attachment `contentBytes`, encoded `content_b64`, or standalone body/attachment
content emit a content-free unavailable record. Content-free frames replay normally. No coordinator workflow or live replay was enabled.

Phase 3e still needs advance/admission orchestration, pipeline and continuations,
maintenance, and the cutover switch with the remaining production composition
and rollback gates. Python remains the sole production ledger writer throughout
this branch.

## Hosted delivery outcome

`outreach-delivery-outcome --result PRIVATE_JSON` is the native final business
outcome in Coordinator delivery and the standalone Delivery workflow. The
existing transport emits its result into the runner temporary directory before
this control reads it. Public output includes aggregate counts and the
allowlisted Zenodo classes and optional UTC `zenodo_cooldown_until`.
A cooldown alone makes the outcome unresolved. Failed items,
attention, unknown status, missing evidence and malformed evidence fail the job.
The control never retries or creates a deposit and never sends correspondence.

This migrates the outcome authority only. The scheduled tick, persistence and
provider adapters still run through Python and are not Rust-complete. The next
cutover must compose the fenced ledger writer below with the remaining live
adapters for the existing pure Rust ports, then switch the real scheduled entry
point under its existing single-writer concurrency group.
A Rust process launching the old Python tick is not an implementation of that
cutover. Preserve original operation handles and verify the actual provider
receipts before retiring an execution path.

## Zenodo recovery

`outreach-creation-recovery` exposes the pure `outreach-core::zenodo` request
policy and `creation_recovery` receipt transitions. Python supplies transport
observations, monotonic time and private Release persistence. The GET plan
limits three attempts and their backoff to 90 seconds, caps numeric
`Retry-After` at 20 seconds and never replays a write. HTTP 429 ends
the run's Zenodo requests immediately. `outreach.zenodo-rate.v1` selects
the latest private checkpoint, reduces rate headers, projects safe diagnostics
and controls admission across runs. A read-only operator probe makes at
most one GET. The publication
windows reserve time for each request and the reads after a POST.
Discovery requires at least one minute after reserving the creation POST
and up to four reconciliation reads for a new version. Discovery ends after
eight minutes or when that remaining time runs out, whichever comes first.
A budget deferral costs no attempt.
Scheduling and the next checkpoint count an unfinished read as one timeout.
Interruptions share the transient-failure counter with timeouts, connection
failures, HTTP 429, 5xx and deadline expiry. The default backoff doubles from
one hour to a maximum of one day. Six consecutive interruptions cost one
ordinary attempt. A partial inventory supplies no empty observation.
Recovery rereads a retained candidate and checks fresh listings from page one.
Scheduled upload recovery requires the failed request and the existing
deposition handle. The outcome judge projects only HTTP status numbers,
`timeout`, `reset` and `reducer` from structured failure classes.
See [operator recovery](../managed/OPERATIONS.md) for receipt fields and gates.

## Live CMA adapter (cutover slice, not scheduled yet)

`outreach-cma` implements `sandbox_pool::CmaPool`. Its only dependency edges into
this workspace are core and canon; core remains free of I/O. The pool port adds
`resources(agent)` returning typed Sandbox-wide memory used/limit/peak, kills,
allocation failures and CPU limit. Every numeric field is `Option<u64>` so null
measurements remain absent. All six fields must be present; omitted fields are
malformed evidence. The resource GET has a two-second I/O bound. HTTP 404/410/422 yields `Unavailable`;
server/transport failures and malformed bodies yield `Unknown`. The port returns
an observation directly: callers must never propagate telemetry with `?` or let
it fail a tick. Neither variant proves Agent deletion. The optional
`sandbox_pool.memory_admission` policy in `outreach-core::sandbox_memory` now
uses these observations through the existing pool admission gate. Its Rust
protocol also serves the Python coordinator through `outreach-creation-recovery`;
Python only adapts CMA/SQLite and shares reservations with independent review.
Omitting the block preserves fixed-count admission. Healthy valid readings use
`min(ceiling, max(fixed_limit, live_agents + allowed_new_agents))`: fixed capacity
is the baseline, and growth above it is bounded by the memory projection and
per-tick step toward the configured/Workspace ceiling (at most 16). Completions
cannot refill growth above fixed capacity during a tick. Below the free-memory
red line the limit is the live count; during persistent OOM cooldown it is
`min(live_agents, fixed_limit)`. Failed live reads use fixed capacity even with a
fresh cache; fresh cached readings can serve a Sandbox without a live Agent.
Telemetry distinguishes the frozen `allowed_new_agents` growth allowance from
the effective `admission_limit` and `remaining_admissions`, and records a reason.

There was no Agent transport trait in the pure core: result validation consumes
supplied bytes, while Python still owns creation/admission and execution recovery.
The small `core::cma::Agents` trait supplies creation, message admission, controls,
stop/delete/retire, original operation/Agent/response observations and result file
reads. Its write methods consume the existing sealed `Persisted<I>` capability;
no raw write method is public on the adapter. This adds transport contracts without
moving creation/admission policy or changing the existing pool ports' semantics.
A future Rust coordinator must checkpoint these intents through the existing
ledger boundary and retain returned cleanup state before its next invocation.

The default `Credentials` port reads `CMA_ACCESS_TOKEN`. With a token, direct
HTTPS uses `curl` as an HTTP transport; Rust constructs and validates the request,
provides the bearer header through private stdin, disables curl configuration and globbing,
redirects and retries, parses the response, and reaps its local observer. Without
a token it invokes exactly `nyxid proxy request cma ... --output json`, with the
configured optional `--via-service`, original idempotency header and a temporary
mode-0600 request body. Rust owns both transports and all lifecycle logic; no
Python process is involved. Runtime needs `curl` for direct mode and `nyxid` for
proxy mode. Installation settings (`token_base_url`, `proxy_base_url`) are passed
from the composing engine/data configuration; `CMA_BASE_URL` overrides the direct
origin as in Python. Only the selected direct origin is required and validated;
unused base URLs may be absent. The proxy CLI selects its configured service
origin and requires no public base URL setting. Both transports send
`Content-Length: 0` for a body-less POST.

Parity references refer to `managed/cma.py` at the base revision of this slice:

- Lines 41–97: HTTPS, credential custody, documented API paths, every write's
  original key, User-Agent/Accept/Content-Type, UTF-8 JSON, 30 s direct / 35 s proxy
  I/O budgets, empty bodies and problem statuses. JSON decoding stays in canon.
- Lines 70–143: preserve direct response/command headers, otherwise observe only
  the durable `response.created` SSE event. Observation is bounded at 25 s and
  1 MiB in both modes; closing the local observer never stops a server turn.
  No missing receipt authorizes admission with a new key.
- Lines 146–188: the same v1 lifecycle and v2 response/control paths, original
  Agent Sandbox identity, worktree-relative file API, 30 MiB maximum per file,
  strict base64, exact path, decoded length, provider size, computed SHA-256 and
  provider SHA-256. A result is returned only if every selected receipt matches.
- Lines 202–284: explicit gone markers (a bare routing 404 is insufficient),
  500-character private error observations, refusal versus observation handling,
  and the 24-hour observation/operator-check boundary.
- Lines 286–408: stop before delete, terminal `agent_not_ready` handling,
  accepted-delete observation by original Agent ID, task-owned Sandbox checks.
- Lines 419–599: ownership by saved IDs/exact task names, bounded Agent sweeps,
  first-seen outcome order, up to 21 inventory pages for a dead Sandbox, foreign
  Agent and additional workspace retention, three refusal attempts, original
  Sandbox keys after uncertain transport, and operator checks.

A result resolves its worktree once and reads files sequentially by default,
returning bytes in descriptor order. `Config::file_workers` defaults to **1**;
raising it requires measured evidence from CMA. Concurrent reads of one Agent's
files trigger `file_capacity` (409/429), as in the 2026-11-08 collection incident
documented at `managed/control.py:1531–1537`. Python's `ARTIFACT_WORKERS=4` is for
Release upload/readback only. Entire Agent read batches are serialized on the
adapter, so callers do not introduce parallel collection across Agents either.
The shared abort stops pending work after the first failed file, including
exhausted file-capacity retries. The retry schedule stays **3 s, 10 s**, with
remaining time and sleep supplied by a `TimePort`. `file_runtime_not_ready` is
preserved for the coordinator's existing repair-turn handling on the original
Agent. Total retained artifact bytes are capped at **30 MiB per batch**, checked
before any request; inflated receipts are rejected before base64 decoding. A
future filesystem sink can lift this aggregate limit by writing each verified
file before continuing, as Python does.

Retirement issues
a stop or delete and returns immediately, without a sleep loop or an immediate
confirmation GET. A later invocation observes the saved handle before advancing;
an accepted DELETE receipt alone cannot establish deletion. Accepted stops and
uncertain stop/delete keys are carried in cleanup state so stale inventories and
lost responses do not create new operations or consume the refusal budget.
Pre-send failures (including validation, credential lookup, exhausted deadlines,
and local transport setup) return `Err` so recovery retains the old cleanup
record. Pool slot accounting follows Python's `live_reference`: a cleanup
record containing `agent_id` without errors counts as retiring. This includes
an uncertain stop record; adapter uncertainty still retains its original key
for subsequent observation.
HTTP 502/504 on writes also retains uncertainty and the original key. A
deterministic 4xx refusal clears uncertainty and pinned keys for that operation.
Accepted Sandbox DELETEs require a later GET: Gone records `sandbox_gone` and
completes without an operator check, retiring waits, and a still-active Sandbox
replays the original key at most once per invocation. The existing 24-hour WAIT
bound limits observation/replay before an operator check; refusals retain their
separate three-attempt budget.

Additional bounded-input guards reject unsafe resource handles, malformed
inventories, response JSON above 45 MiB (enough for a 30 MiB file in base64), and
HTTP headers above 64 KiB. Python does not cap general JSON/header reads. These
fail closed and preserve the original operation for recovery. The 1 MiB SSE cap
also bounds proxy observations, whose Python byte accumulation was unbounded.
Known token echoes and credential fields are redacted from errors. Error
Display/Debug omit provider bodies and credentials; detailed returned
observations belong only in the private data ledger, never public stdout.

All adapter tests use synthetic data and a fake transport or in-memory wire
responses; they never invoke curl/NyxID or make a network call. Run the slice and
existing acceptance gates from `rust/`:

```sh
cargo fmt --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --offline --release --workspace
python3.12 check_architecture.py
python3.12 ../scenarios/runner.py
python3.12 scenarios.py
```

From the repository root, build the existing native short-note admission helper
before the Python tests in a fresh checkout:

```sh
cargo build --manifest-path rust/Cargo.toml --locked --offline --release --bin outreach-creation-recovery
python3.12 -m unittest discover -s managed/tests
python3.12 -m managed.hosted delivery-tests
```

The production tick and Python adapters remain unchanged. This slice does not
claim a measured improvement of the live 50 s result / 30 s retirement timings:
production calls are intentionally excluded. The remaining cutover requires
native advance/admission and recovery composition, the other live service
adapters, a fenced production ledger writer, scheduled-entry switch and rollback
acceptance with actual provider receipts and saved original operation handles.
Independent-review follow-ups **L2** and **L6** remain open for that cutover; this
slice does not claim to resolve either finding.


## Fenced ledger writer (2026-12-02)

`outreach-ledger::writer::Writer` now owns a writable SQLite connection behind
an exclusive, crash-released OS lock. `outreach-cli::persistence::SqliteServices`
connects it to the existing sealed `outreach-core::persistence::Ledger` through
`DeliveryServices`. No production command, scheduled entry point, Python behavior,
workflow, or concurrency group changes in this slice. Earlier phase descriptions
above describe their original read-only/replay boundaries; Python still owns the
actual scheduled writer until the later composition and cutover.

Task policy stays in core: `task_writes::Edit` exposes add, optimistic update,
repin and claim, reusing the existing request validation, supersession, carried
answers, audit summaries and row journal. Repin adds the missing pure transition
for credit state, workflow/policy identity holds, pipeline-source retargeting and
continuation-parent registration. The adapter applies the resulting table model
in `BEGIN IMMEDIATE`, checks the complete base digest (including queue writes),
and commits row deltas with deferred foreign-key validation. A stale base fails
with `Stale task writer`. The connection has a ten-second busy timeout and
`synchronous=FULL`. There is no public SQL/connection escape hatch. A rollback
cannot leak partial rows or revisions. Existing raw cells and rowids survive
ordinary updates; ordered key indexes avoid rescanning history for every row.

Queued admission now repairs workflow pins only after capacity, owner, lane,
credit and pool-slot checks permit admission. The Python production pass admits
the successor immediately, without spending the bounded held-task repin allowance.
`outreach-core::admission` mirrors the queued policy through claim using supplied
workflow and gate ports; active execution/recovery and production composition
remain separate. Every new execution requires the immutable request's exact hash
to match both its pinned source/policy and the current workflow.

Repins persist the predecessor's original SQLite arrival key in task data, and
updates retain it when replacing retry payloads. The ledger reader supplies real
row IDs as replay metadata so gaps do not change the key; that metadata is omitted
from logical dumps. Dispatch preserves existing priorities and interleaving, then
uses the inherited key within those priorities. Ten Python-first admission cases
cover 300-note queues, repeated repins, legacy aliases, unavailable/dirty pins and refused slots.
They stop the actual Python pass at its claim boundary; native Python tests also
verify the request used by CMA creation. The ledger suite compares exact cells
through repeated repins, recovery and reopen with noncontiguous SQLite row IDs.

The schema is the existing seven task tables, plus the existing eight queue
tables when the supplied model includes `items`. No fence columns/tables are
inserted into the ledger. Event compaction retains its absent / `vacuum` / `done`
phases and runs VACUUM only during that resumable migration. AUTOINCREMENT
sequence rows retain their high-water marks: an apply that lowers or omits an
existing sequence, including a mark advanced by event insertion, rolls back.
Opening an older snapshot preserves its recorded sequence. JSON enters through canon and
uses Python canonical bytes; opaque empty queue readbacks and historical raw
review markers retain their SQLite text. SQLite integer cells outside signed
64-bit range are refused, while arbitrary precision JSON integers stay lossless.

`checkpoint::Checkpoints` verifies restored closed snapshot bytes before running
migrations. Saves use SQLite's backup API, SHA-256 naming, a 45-second ordinary
save debounce, forced saves before effects, same-run identical-byte suppression,
and the last two prior run finals in `run_history`. Only a checked pointer and
asset readback advance the acknowledged generation/digest. A failed save leaves
the prior sealed receipt intact. An uncertain pointer edit retains its original
candidate and reconciles it before another generation is attempted. Postcommit
pruning is nonfatal and exposed as a sticky `prune_failed` observation for
coordinator diagnostics, so a later successful prune cannot erase a failure;
the immutable save port cannot mutate core's supplied tables to append Python's
`pipeline_state.connector_errors` row. The later coordinator composition must
consume that observation through its normal diagnostic-state update.

Operator acquisitions use `outreach_core::operator_snapshot` through the existing
`outreach-creation-recovery` binary. They select `pointer.run_history[0]` and
verify its recorded SHA-256 before opening SQLite. All operators started during
one coordinator run therefore select the same previous run checkpoint despite
ordinary and forced live saves. A first run with no committed history reads the
live pointer. A target admission probe reuses the operation's existing gates;
only an unavailable target/state/binding in the committed copy requests a live
read. Inventory commands (`status`, `work`, `reviews`, `exceptions`, local lists)
show committed state. Local runs, review preflight, inbound staging, recovery,
cleanup acknowledgements, journal resolution, submission-review requests, draft
revisions and Mathesis selection probe their selected target. `stage-thread`,
plain request/decision staging and `sign-review` do not acquire a ledger;
their eventual inputs still pass the coordinator's ordinary ingest gates.
The serialized coordinator restores the live pointer and retains its existing
save, journal replay, ingest and pruning behavior. Operator preflight grants no
ingest permission: every staged asset is checked against that current ledger.

Both sources retain the existing three-attempt missing-asset recovery: discard
partial bytes, refresh the pointer and reselect under the same read policy.
Hash mismatches, permission failures and other download errors fail closed.
Committed history supplies retention for ordinary operator downloads. The
1200-second read grace is an age ceiling for **at most six** additional recent
assets, not a 1200-second download lease. At the ordinary 45-second save cadence,
six extras cover roughly 270 seconds; forced saves can shorten that further.
Operators no longer depend on those extras for their normal acquisition.
Exceptional live reads retain the bounded missing-asset retry but do not acquire
a retention lease. No grace limits or coordinator retention rules are changed.
At the measured 578 MB snapshot size the extra allowance remains about 3.47 GB.

`SnapshotStore` is the small typed adapter boundary needed for immutable upload,
readback and expected-pointer commit; the sealed core port itself is unchanged.
`DirectoryStore` supplies a real local implementation with locked comparison,
fsynced immutable assets and atomic pointer replacement. Its locks are stable
sidecars. Locking the SQLite inode itself conflicts with SQLite's locks on macOS,
so the writer resolves symlink aliases and rejects hard-link aliases before
opening the connection. Caller-owned run/scratch directories isolate temporary
files, and interrupted local replacements retain the committed pointer.

`outreach-cli::github_snapshots` supplies the live `gh` transport and a fakeable
Release snapshot store. The caller supplies the private repository, data branch,
run ID, incoming run-log name, monotonic clock and optional artifact deadline;
there is no engine/private-data path inference. `EnvironmentCredential` reads
`GH_TOKEN` / `GITHUB_TOKEN`, as the existing workflow does, and supplies it only
to the process environment. No credential or raw provider stderr is logged.
The adapter verifies that the repository is private. `ensure_release` uses the
same private release creation arguments; restore, upload and pointer replacement
use the existing endpoints/CLI arguments. Release download/view commands and
API GETs without fields or input retry HTTP 5xx and transient connection failures
at 2 and 5 seconds, including the private-repository guard and tag lookup.
Explicit non-GET methods, fields/input, uploads and edits never gain an automatic
retry. An explicit `file_count limited` rejection runs the same ordered cleanup
chain and permits one upload retry. Before editing the pointer, the adapter
checks both the expected pointer and the candidate's server-side `sha256:` asset
digest in the same Release response. Unreconciled candidates remain protected
through later capacity cleanup. Retention preserves the current pointer and
two prior run finals, workflow-scoped log windows, and input receipts shared with
the oldest retained verified snapshot. There is no new snapshot size cap.

The hosted fence **requires** the existing Actions job concurrency group
`outreach-control-single-writer` (`.github/workflows/outreach-control.yml:52-55`,
`:100-103`, and the existing publication/coverage workflows). `CoordinatorFence`
is an explicit composition assertion after entering that group, not a GitHub
server lock. GitHub Releases has no compare-and-swap endpoint: the adapter checks
the expected generation/digest immediately before the single pointer edit under
that external serialization, then independently reads the pointer and snapshot.
It must never be instantiated by an independent writer outside that group.
The local store additionally performs compare+replace under its own OS lock.
Foundation checks run the native YAML checker's `rust-writers` rule online on
every pull request, including changes confined to workflow files. The rule
requires that group and literal `cancel-in-progress: false` on every Rust writer
job. Only job entries in the checker's existing `REGISTERED` list may host a
Rust writer: `outreach-control.yml` jobs `coordinator` and `delivery`, and
`result-coverage.yml` job `coverage`. The workflow-level registrations for
`short-notes.yml` and `methodology-publish.yml` do not authorize additional Rust
writer jobs. The guard treats direct writer/coordinator commands and all
`outreach` invocations as writers except `control status`, `control reviews`,
`control review-digest` and `control exceptions`. Future script or action wrappers
must declare `OUTREACH_RUST_WRITER: true` in their job or step environment.

Parity source map (Python is unchanged):

| Behavior | Python source |
| --- | --- |
| Audit summaries | `managed/tasks.py:28-50` |
| Schema, connection settings, migration and transactions | `managed/tasks.py:326-387` |
| Add, deduplication, supersession and carried answers | `managed/tasks.py:499-605` |
| Revisions, optimistic update, repin and claim | `managed/tasks.py:607-675` |
| SQLite backup | `managed/tasks.py:677-680` |
| Queue schema and reservations | `managed/queue.py:173-202` |
| GitHub command/error/retry and private Release setup | `managed/control.py:195-224` |
| Log retention, immutable upload and capacity recovery | `managed/control.py:226-304` |
| Snapshot retention, verified receipts, input pruning and download | `managed/control.py:305-375` |
| Pointer edit and retention/debounce constants | `managed/control.py:406-414` |
| Restore, generation/digest, debounce/force, history and nonfatal pruning | `managed/control.py:432-514` |
| Optional deadline and capped backoff | `managed/tick.py:20-33` |

`cargo test --locked --offline --release --workspace` includes exact SQLite-cell
comparisons for synthetic Rust/Python add/update/repin/claim sequences, fifteen repin
boundary cases, failed-transaction rollback, migration restart phases, alias
locks, generation/digest fencing, uncertain commit reconciliation, failed asset
readback and the actual sealed-port composition. It also creates Python ledgers
from **all 2,379 committed scenario fixtures**, applies their final table models
through Rust SQLite transactions, opens Rust backups through the immutable reader,
and checks the results with Python. These tests prove SQLite cell / JSON byte and
logical-table compatibility; SQLite page layout is not asserted identical across
SQLite library versions. The committed provider scenarios independently continue
to compare core policy against Python; the writer test never uses expected final
rows to drive a provider adapter. All network observations use synthetic fake
transports. No production service or current private ledger is consulted.

### Pre-cutover checklist

These remain acceptance and implementation work for the later cutover; this
slice does not enable a production writer. Building or importing these libraries
does not perform a tick.

- [ ] **Performance (review 3):** measure apply/save cost on
  `rust/benchmark_ingest.py`'s 64 MB synthetic ledger; use `PRAGMA table_info` for
  column metadata; cache the base digest by `(total_changes, data_version)`; and
  confirm uploads using the server-side asset digest instead of full downloads.
- [ ] **Cross-implementation acceptance (review 4):** run a pointer-chain round
  trip from Python `Ledger.save` through Rust restore/save back to Python
  restore; extend the existing uncertain-commit composition test across
  `Checkpoints` and `GitHubSnapshots` to cover normal saves, stale-pointer
  rejection and readback failures;
  verify raw-byte parity of core edits and reply-draft supersession cell by cell.
- [ ] **Historical foreign keys (review 7):** check only new foreign-key
  violations, or pass a pre-cutover check on a copy of a production snapshot.
- [ ] **Write ownership (review 9):** route all writes through `Checkpoints`.
- [ ] **Diagnostics (review 11):** introduce a dedicated fence error type and
  preserve Python `github_failure` diagnostic classifications; feed accumulated
  writer observations into coordinator state.
- [ ] **Input registry (review 12):** add an `INPUT_PREFIXES` parity test.
- [ ] **Restore recovery (review 14):** support retrying restore in the same
  directory after a failed attempt.
- [ ] **Provider acceptance (review 15):** check read-after-write consistency
  during the separately authorized acceptance run and verify actual receipts.
  Optionally add a CAS fence token using the data repository git ref.
- [ ] **Composition and rollout:** compose the remaining live ports, preserve
  the existing single-writer concurrency group, switch the scheduled entry
  point, and verify recovery/rollback before retiring Python execution.

## Live Microsoft Graph mailbox adapter (cutover slice)

`outreach-mail::presentation` mirrors `managed/mail_html.py` as pure functions:
strict configurable Outlook CSS, escaped HTML paragraphs, source HTML fragment
extraction, exact Outlook reply quotes, reviewed-part extraction and the
existing owner-Sent whitespace normalization. The adapter uses HTML for new
messages and multipart/alternative MIME for replies. Its required
`quote_source` choice is false for owner saves/replacements and true for engine
sends. Owner MIME contains only the reviewed letter; threading headers, attempts
and attachment handling retain their existing behavior. Engine replies include
the `appendonsend` marker, Outlook's 98% rule and Calibri 11pt header, optional
Cc, the spacer and the source's own body fragment inside a `div`.

The caller maps `mail.html_style` and `mail.display_timezone` to `html_style`
and `display_timezone` in the reconciled adapter settings. Omission selects the
same defaults as Python. Display time uses a pure fixed-offset lookup shared
with Python: `Asia/Singapore` (UTC+08:00, the default), `Etc/UTC`, `Etc/GMT`,
`Etc/GMT+1` through `Etc/GMT+12` (negative offsets), and `Etc/GMT-1` through
`Etc/GMT-14` (positive offsets). Other zones, DST rules and historical changes
(including Singapore's) are unsupported; Python rejects the same zone names.
Formatting is English with no leading day/hour zeros or seconds, independent of
the host zone, locale and tzdata. Only engine-send source GETs request HTML;
owner source GETs and ordinary readback use Graph's text projection.

The core's HTML duplicate-invitation guard excludes the exact marker and the
previous Outlook quote. `scenarios/mail-html.json` contains Python-first cases,
included by both scenario runners through the mail crate's `mail_html_scenarios`
example. They cover owner/engine bodies, exact markup, every supported zone,
invalid zones/timestamps, noon/midnight, date boundaries and legacy extraction.
The MIME oracle compares both alternatives and preserved threading headers.
See `managed/OPERATIONS.md` for configuration and the owner's verified Outlook
observations from 2026-12-03.

`outreach-mail::GraphMailbox` implements `mailbox::Mailbox`,
`delivery::Mailbox` and `sent_events::Mailbox`. `ReleaseInputs` implements
`mailbox::attachments::Inputs`; `ContactStore` implements
`delivery::MailRegistry` and `sent_events::ContactTables`. All existing write
methods consume the original snapshot-bound core permits. The existing core
`SendBoundary` remains the send checkpoint authority. The only core changes are
public exports of existing Unicode/registry and Sent-subject/UTC helpers, so the
adapter can reuse the same logic without copying it or changing port contracts.

Construction does not contact a provider. Compose `Graph::new` with
`LiveTransport`, `EnvironmentCredentials` and `LiveRuntime::new(clock)`, then
`GraphMailbox::new(graph, reconciled_settings)`. The clock belongs to the caller.
`EnvironmentCredentials` consumes `OUTREACH_GRAPH_ACCESS_TOKEN`, exactly the
scheduled Python adapter's runtime credential boundary; it never performs login,
refresh or token rotation. One token is retained for the Graph client's lifetime.
The existing hosted credential-custody step remains responsible for renewal.

The Rust transport drives `curl` directly (no shell, Python or old tick).
Redirects and curl retries are disabled; HTTPS, request headers, request bodies,
timeouts and retry decisions are set by Rust. The curl executable is resolved
to an absolute path once at construction; its environment is cleared and only
proxy and CA variables are passed. `OUTREACH_GRAPH_ACCESS_TOKEN` and other
inherited credentials never enter the curl environment. Binary bodies,
attachments and MIME stream through stdin. A mode-0600 curl config in a mode-0700
private temporary directory carries the URL and headers (including the bearer),
keeping them out of process arguments. The config is removed on every normal
success/error return, including spawn, timeout and response-parse failures.
Abrupt process termination or a filesystem cleanup failure can leave that
credential-bearing config behind; the hosted runtime must keep temporary
storage private and clear abandoned temporary directories. No message content
is written there. Curl uses connect and low-speed timeouts (30 seconds for MIME,
60 seconds for other requests), with a generous one-hour total cap so active
large transfers can continue beyond a single socket timeout interval.
Raw transport errors and response bodies never enter error summaries.
`gh` and scoped `git` command arguments for
private input Releases/contact tables mirror the existing Python boundaries.
`LiveCommands::new(deadline)` accepts a caller-owned monotonic deadline covering
all gh/git commands and retry waits; it drains both output pipes concurrently
and kills/reaps the task process group when that deadline expires.
`ContactStore` requires an explicit separate private checkout and data branch;
its push path requires the serialized hosted writer flag. No adapter writes the
production ledger.

Parity sources (unchanged Python):

| Behavior | Python source |
| --- | --- |
| Graph origin, headers, JSON, 60-second reads, three GET attempts, 2/4-second delays, no write retry, 200-page cap | `managed/mailbox.py:97-185` |
| Owner, projections, encoded filters/search/order, Sent cache, metadata-only Sent pages, recipient search and 1,000-result fallback | `managed/mailbox.py:426-644` |
| Conversation/thread/attachment inventory and hydration, reply-all and freshness preflight | `managed/mailbox.py:723-889`, `managed/mailbox.py:340-379` |
| Message/draft readback, exact To/Cc and body comparison, attachments and original attempt correlation | `managed/mailbox.py:891-953` |
| Upload sessions, resume offsets, 3,932,160-byte chunks, three upload attempts with 1/2-second waits, incomplete-draft cleanup | `managed/mailbox.py:955-1007` |
| Draft creation, reply MIME/Thread-Index, send checkpoint, owner-edit preservation, cleanup and verified Sent receipt | `managed/mailbox.py:1009-1163`, `managed/mailbox.py:405-423` |
| Runtime Graph token | `managed/mailbox.py:1166-1174` |
| Immutable attachment Release inputs and readback | `managed/mailbox.py:1205-1275`, `managed/control.py:194-213,373-396` |
| Contact registration and readable views | `managed/registry.py:52-108,323-379,939-1171` |
| Scoped table commit, uncertain push recovery and branch handling | `managed/sent_events.py:135-161`, `managed/data_writes.py:15-40` |

Ordinary Graph HTTP 429 is surfaced without an immediate retry; Python does not
honor Retry-After on this path. Numeric Retry-After is retained as safe scheduling
metadata. Upload HTTP 429 uses Python's fixed 1/2-second recovery waits and session
GET before resuming. No idempotency key is invented: the original
`x-outreach-attempt` value and provider Internet Message-ID/readback remain the
identities. The receipt returned after `/send` is acceptance only. The queue must
use `MailboxRead::Lookup` to obtain a verified Sent Items receipt before completion.

The live legacy coordinator delegates its automatic-mail barriers to the Rust
`send_journal` reducer and `outreach-live::github::Gh` provider through the
already-built `outreach-creation-recovery` helper. One forced snapshot per delivery
phase preserves the reviewed task base. Each later intent or send-call barrier
uploads a separate immutable `send-journal-<sha256>.json` asset to the private
control Release and downloads the returned asset ID before authorizing the
mailbox effect. Receipts contain opaque attempt/task identifiers, task revision,
review/packet/workflow hashes, packet version, submission count, timestamp, phase
and hashed reservations, with a 2 KiB ceiling. They contain no addresses, subjects
or packet bodies. The per-send provider path never lists the Release inventory.

Restore enumerates every journal asset page and folds unreceipted boundaries
before any delivery. The SQLite adapter applies Rust replay plans atomically;
the Rust model has the same replay entry point. Send-call evidence is monotone:
an uncertain attempt can only reconcile with its original key. Intent-only
recovery uses the existing not-sent proof and draft-cleanup gates. Journal assets
reuse ingestion receipt identity and the oldest retained snapshot's coverage
before pruning. Full saves retain their ordinary debounce and final tick flush;
additional forced saves inside delivery are capped at two, including the base
snapshot. Exhaustion defers the effect without weakening its barrier.

At the beginning of delivery, one fully paginated Sent Items scan correlates all
accepted/unverified attempts by attempt header or Internet Message-ID. Each
candidate still needs its full message, exact reviewed content and attachments
checked; duplicate identities remain unresolved while other attempts complete.
The full message identity is checked again after the scan. Tests cover crashes
at both journal phases, provider failures/mismatches, missing later queue rows,
idempotent SQLite/Rust replay, multiple sends and five readbacks in one batch.

Draft replacement creates and verifies the new draft before the core retires the
old one; existing or edited owner drafts are never patched or automatically sent.

All tests are offline. The mail crate's Python oracle patches the HTTP opener
before any production adapter call, compares requests/results, and parses MIME
semantically; MIME boundaries and transfer encoding are not byte identities.
Synthetic fixtures exercise the actual core SendBoundary refusal and Sent-page
checkpoint/recovery, encoded queries, paging origin restrictions, exact attachment
readback, upload uncertainty, owner edits, recipient exceptions, and contact view
byte parity. No production credentials, provider requests, ledger writes, mail
sends or private correspondence are used by validation.

This slice supplies reusable live adapter implementations, not a production
cutover. Remaining gates are the other live provider adapters, scheduled Rust
composition with the fenced ledger writer (merged separately), and authorized
provider receipt / rollback acceptance. Before cutover: pass the curl
configuration through a named pipe (or a runner-cleaned TMPDIR) so the bearer
token and upload session URLs never persist after a cancelled job; fold To/Cc so
the first line holds at least one address; take time in LiveCommands from an
injected monotonic clock port as outreach-cma does. The Python scheduled entry point and behavior stay unchanged.

Cutover follow-up **10**: add Graph `If-Match` conditions to draft delete/move
operations, using the observed draft's change key/ETag so an intervening owner
edit refuses the mutation. This remains pending; current readback/ownership
checks do not close the race between observation and delete/move.

## Live GitHub adapter slice (not scheduled cutover)

`outreach-github` implements `publication::GitHubReleases` (`Releases`) and
`formalization_requests::GitHubIssues` (`Issues`, also used by prior-work filing).
It is an opt-in library: no CLI, workflow, Python behavior, ledger ownership or
scheduled entry point changes. The crate depends on core/canon; core remains
free of I/O. A small public facade reuses core's existing metadata/URL gates and
CPython text operations without changing the ports or pure stage behavior.
No third-party dependency or existing dependency version is added/changed.

Compose `Releases::new(transport, credentials, runtime, data_repo, data_branch)`
with `EnvironmentCredentials::GitHub` (the hosted `GH_TOKEN` already populated
from `OUTREACH_DATA_TOKEN`). Compose `Issues::new` with
`EnvironmentCredentials::NyxId` (`CMA_ACCESS_TOKEN`) and `Proxy::new` populated
from the existing credentials/github settings, including service and
user_service_id. No token is discovered from a local gh authentication store.
The host resolves repositories/branch using the existing location contract.
`Runtime` supplies deadline observations, sleeps and today's UTC day;
`transport::Monotonic` supplies elapsed time for a shared download deadline
across redirects. Neither adapter reads a process clock.

`transport::Http::new(private_scratch_directory, clock)` is a real HTTP/TLS
backend using **curl >= 8.4**, checked locally at construction. Rust owns URL
construction, decoding, retries, pagination and validation; curl only exchanges
bytes and has retries/automatic redirects disabled. Its config, URL and headers
(including Authorization) enter via stdin. Request bodies and response headers
use exclusive mode-0600 scratch files, removed on return. The scratch directory
must be private; SIGKILL recovery/cleanup belongs to the host. Curl stderr,
request bodies and arbitrary provider error text never enter public diagnostics.
The curl executable is resolved to an absolute path once at construction. Both
the version probe and HTTP children use `env_clear()` and a transport-only
allowlist: PATH, locale variables, SYSTEMROOT, proxy settings and TLS certificate
paths. Provider secrets, loader hooks and curl config locations are excluded.
Every HTTP request has a 10-second connect timeout and a total limit (the host's
deadline, or 300 seconds when it supplies none), shared across redirects.
Download redirects
require HTTPS and strip authorization/cookies permanently on a change of origin.
The maximum response bytes comes from the selected asset/range; existing
package-specific 30 MiB/mail 25 MiB gates remain with their core/package callers.
JSON API responses have no new global size cap, matching the replaced helpers.
Direct requests use token authentication and GitHub v3 JSON Accept; the native
client identifies itself as `trureturing-outreach/github` rather than gh's
version-dependent User-Agent. NyxID retains the exact credentials User-Agent,
Bearer authorization and JSON content type. The direct User-Agent and curl's
wire-level defaults are deliberate client differences; no live wire capture
was used to assert byte identity with gh.

`CoordinatorReleases` checks the private-repository flag before storage access.
It supplies fully paginated asset inventories, immutable upload/preservation,
full/ranged downloads, guarded deletion by the original asset ID, tag lookup,
task release creation and pointer edit with readback. Inventories begin with
`per_page=100`, accept GitHub's numeric `/repositories/{id}/...` next links only
for the verified repository ID, and reject duplicate asset IDs or names. The
host must hold the exclusive writer lease while reading and consuming these
inventories: GitHub pagination does not provide an atomic snapshot. Single and
batch uploads reuse one inventory; `ensure` only looks up the tag. Publication
uploads also use only the tag lookup to resolve the release ID. Incomplete
uploads remain in inventories and duplicate checks, so an interrupted upload
cannot disable unrelated operations or cleanup. Only the selected upload replay
or download requires uploaded state and complete byte metadata.

Upload names use only ASCII letters, digits, dots, underscores and hyphens,
with no leading/trailing dot. Receipts must have `state == "uploaded"`; the
exact upload handle is read back and its name, size and SHA-256 verified there.
`download_asset(&Asset, Option<ByteRange>)` checks the original handle against a
fresh control inventory (name, size, digest) and verifies full bytes with the
caller's digest. It refuses a same-name replacement with a different ID.
`download_task_asset(tag, &Asset, Option<ByteRange>)` applies the same checks to
task deliverables. `download_batch` / `download_task_batch` resolve names in one
inventory; `download_assets` / `download_task_assets` bind a batch to original
handles in one inventory. All return bytes in request order. Single downloads
delegate to these batch paths.
Coordinator reads retry the private-repository guard, tag lookup, inventory
pages and binary reads after 5xx responses or network connection failures, with
delays of 2 and 5 seconds. Deletion checks a fresh control
inventory, accepts only the log/snapshot/input classes from `managed/control.py`,
and protects the pointer's current snapshot and every name in `run_history`.
Input-class names must end in `.json`; a null snapshot prevents every `state-`
deletion. `delete_disposable_batch` validates all targets against one inventory
and one parsed pointer before issuing any DELETE. `Asset::from_inventory` keeps
the ID/name needed to delete an incomplete disposable upload without requiring
its byte metadata. Partial failures return for reconciliation without retrying
deletes. Pointer publication checks the
PATCH receipt before reading back the exact release ID.

The only dispatch primitive is repository dispatch, used by the existing Pages
path. Dispatch acceptance is not a run/build receipt.
These are storage operations only; they cannot mint `Persisted` permits or
acknowledge durable SQLite state. The control-Release protocol (fence,
generation checks, uncertain-candidate protection, retention and the
`file_count limited` recovery chain) is owned by `Checkpoints` with
`outreach-cli::GitHubSnapshots`, merged in the fenced ledger writer slice.
`CoordinatorReleases` must not be composed alongside it for writes to the
control Release, and its pointer write is crate-private. Before cutover the two
converge on one source of truth: `GitHubSnapshots` keeps the protocol and calls
this crate's native operations (pagination, handle-bound downloads, upload
readback) instead of `gh` subprocesses; `INPUT_PREFIXES`, protection rules,
credential sources and the embedded-versus-paginated inventory model are each
settled once, the last by a live measurement.

Parity sources (line numbers refer to the unchanged Python tree):

- `managed/control.py:194-221,279-286,372-409`: tag lookup, private guard,
  immutable replay, private task release flags, pointer edit. Coordinator
  reads retry HTTP 5xx and connection failures after 2/5 seconds, including the
  private guard, tag lookup and inventories. Only GETs without request bodies
  qualify; writes never acquire this retry policy. Public publication reads
  retain their separate policy below.
  `managed/tick.py:28-33` supplies the artifact timeout contract.
- `managed/control.py:232-235,299-301,359-360`: asset lists follow GitHub Link
  pagination exactly, including short pages with a next link. No synthetic page
  size/empty-page stopping rule replaces the provider continuation. The new
  adapter deliberately fills the entire `assets` field rather than relying on
  the embedded first window; repeated/foreign Link targets fail closed.
- `scripts/short_notes/workflow.py:348-397` and `managed/publication.py:114-138`:
  publication operations, missing-404 handling and no retries. Immutable private
  uploads check existing content; publication uploads preserve a 422
  `already_exists` failure. A raced private upload also returns 422 and does not
  clobber, retry or infer success. A later call can reconcile its existing asset.
- `managed/data_writes.py:40-52`, `scripts/short_notes/service.py:122-144,194-217`:
  catalog GET with branch ref, base64 content, enrollment-only transformation,
  no-op preservation, pause and explicit next-problem links, PUT with current
  SHA/branch. Conflicts return to the core; there is no in-adapter conflict retry.
- `managed/credentials.py:39-73,95-100` and
  `managed/formalization_requests.py:102-115,135-170`: NyxID origin/query/headers,
  30-second requests, GET/PUT retries only for 502/503/504 or URLError after
  2/5 seconds; POST and socket timeouts never repeat. Issue paging keeps
  state=all, created/ascending, per_page=100 and the original marker/payload.
- `scripts/short_notes/workflow.py:1144-1146`: repository dispatch event body.

Successful upload POSTs require exact name/size and uploaded state, followed by
name/size/sha256 verification at the returned asset ID. The POST receipt may
omit its digest; readback must supply it. Full downloads require the caller's
digest and verify both size and SHA-256.
This is the slice's required strengthening of the old helper. Ranges are a new
transport capability: require HTTP 206, exact Content-Range and exact byte count;
a whole-file hash cannot authenticate an isolated range. Provider 403/429 primary
and secondary limits are returned without an extra adapter retry, preserving
Python's core-level backoff. Safe numeric Retry-After/reset/remaining fields are
retained, together with the core's `http_status` and fixed diagnostics.
No idempotency header is invented for GitHub: immutable names/IDs, Contents SHA,
the core's hidden issue markers and single-use persisted intents supply the
existing reconciliation identities.

Offline fake-transport tests cover pagination, original-handle readback,
422 races, no uncertain write replay, rate limits, ranges, digest mismatches,
branch/SHA conflicts, private guard, repository dispatch, redirect credentials,
curl path/environment/time limits, header/config parsing and private scratch
cleanup. A committed Python-first
issue fixture runs through the real core and sealed ledger: failed persistence
prevents POST, and a lost POST is reconciled by its original hidden marker.
Tests never open a provider connection. Run the workspace gates above plus
`cargo test --locked --offline --release --workspace` and both Python suites.

Remaining cutover work includes converging this crate with the merged
`GitHubSnapshots` control-Release protocol (above), the other live providers,
production composition, the real scheduled entry point, actual provider receipt
verification and rollback acceptance. An interrupted task-Release upload still
needs a cleanup entry so its name does not keep returning 422. This slice performs no production request and retires no path.

## Live Mathesis and scientific package adapters (opt-in library)

`outreach-live` now implements `mathesis_delivery::MathesisClient`,
`mathesis_delivery::DeliveryServices` and `publication::ShortNoteService`.
This library is not connected to a command, workflow or production ledger.
The pure core still owns selection, retries/backoff, reservation, version
predecessors, immutable Zenodo publication requests and receipt reconciliation.
No Python code or scheduled entry point changes in this slice.

Composition is explicit:

- `Mathesis<T, C>` accepts a byte `Transport`, a small credential port and the
  verified installation's Mathesis URL/owner. `Curl` is the live HTTPS byte
  transport; it refuses authenticated redirects, disables implicit retries and
  curl configuration, and receives sensitive headers on stdin. Tokens follow
  `MATHESIS_ACCESS_TOKEN` then `CMA_ACCESS_TOKEN`, cached for that client as in
  Python. It preserves manuscript/submission handles and exact collection
  envelopes, names, lowercase hashes and source bytes. File reads are bounded
  to 30 MiB; metadata transport has Python's existing unbounded JSON response
  behavior. Connection and transfer-progress timeouts are 60 seconds (30 seconds
  for the short-note service's public readback). Curl uses a 1 byte/second
  low-speed threshold over that interval for uploads, response processing and
  downloads; a longer stdout watchdog only backs up a stuck curl process.
- `Notes<G, V>` reads reviewed Release artifacts, verifies their task/tag/size/
  hash identity, selects the existing legacy/canonical/handoff package, and
  prepares byte-identical canonical filenames and manifests in Rust. Non-ZIP
  short notes retain the current wait for a Mathesis ZIP handoff. The narrowly
  scoped `PythonValidators` runs existing local metadata/PDF/ZIP validation and
  ZIP-member inspection only; it cannot run a tick or access a provider.
  Configure its engine root, temporary root and CPython 3.12 executable explicitly.
- `Services<P, A, G, C>` composes `DeliveryServices` from a fenced `Persistence`
  authority, the coordinator's `Admission`, a private catalog port and a
  Release store. `Gh` supplies live Release reads and the two link effects,
  consuming the original sealed permit to enqueue and a validated queued
  request to record a collection receipt. It preserves existing gh
  authentication and takes the private repository explicitly; paths and catalog
  values must be resolved by the composition root using `managed.location`'s
  existing configuration contract. It neither discovers nor initializes data.
  `FileCatalog` reads the current table at the queue boundary, preserving pause
  changes since this tick began.
- `queue_public_link` stages and reads back the existing hash-named
  `link-mathesis` request. `QueuedLink::load` independently reads and validates
  that immutable queued request, authorizing `record_mathesis` to verify the
  collection bibliography and both public files before updating the existing
  Release-body receipt, preserving Zenodo record IDs/DOIs and refusing older
  versions. Recording is a separate worker operation; the core retains the
  queue result with phase `queued`. The current core continues to
  stage `publish` requests for the existing short-note worker; this adapter does
  not create a Zenodo deposit or replace that worker's deposition/Pages loop.

The architecture checker explicitly permits `outreach-live -> core/model/canon`,
with no reverse dependency or ledger dependency. No port shape or core policy
changes: only the existing pure package helpers and collection receipt/readback
checks become public for reuse. No new third-party dependencies are introduced.

Parity source map (line numbers at `3573ba0`): Mathesis endpoints, headers,
owner verification and upload limits in `managed/mathesis.py:24–158`;
hosted token selection in `managed/mathesis_delivery.py:507–509,548–550`;
bounded HTTP error classification in `managed/mathesis_delivery.py:160–179`;
artifact identity/materialization and package selection in
`managed/publication.py:44–112,339–433`; local validators and canonical preparation
in `scripts/short_notes/workflow.py:91–99,301–345`; collection receipt/readback
and reading-link request in `managed/pre_reviewed.py:275–314`; immutable request
staging/readback in `scripts/short_notes/service.py:267–303,344–372`; public
Mathesis receipt recording in `scripts/short_notes/service.py:520–609,639–650`;
and gh read/write commands in `scripts/short_notes/workflow.py:348–397`.
MIME boundary generation is deterministic and collision-checked rather than
UUID-based; boundary bytes are explicitly excluded from the existing recorded
multipart identity. Metadata, names and file parts remain exact.

Synthetic adapter tests pass real sealed permits from core through the live
adapters and a fake transport. They compare multipart parts and immutable
reading-link request bytes with committed Python scenarios, exercise lost POST
responses, HTTP 409, failed saves, altered artifacts, readback failure/recovery,
withdrawal ordering, metadata projection, handoff selection and real local ZIP
validation. No test contacts a provider. Run them with the required workspace
gates; `python3.12 rust/scenarios.py` compares all 2,369 current scenarios.

Cutover still requires the shared fenced production ledger implementation,
production composition/configuration, the remaining provider ports (including
the publication core's `GitHubReleases` registration/staging authority), and the
real scheduled Rust entry point with shadow/rollback acceptance. Production
credentials, network/TLS/proxy behavior and actual provider receipts were not
exercised by this offline slice. No execution path has been retired.

## Shadow tick composition (manual, incomplete coverage)

`outreach tick --shadow` is a manual Rust entry point over an explicitly supplied,
closed production snapshot. No workflow invokes it. There is no non-shadow tick
command, and the Python scheduled coordinator remains authoritative. This is a
**partial shadow composition**, not full tick parity or a completed cutover gate:
`complete` and `production_switch_ready` are always false. Read the report's
`coverage_gaps` and `read_failures` before interpreting any comparison.

Build and run from the repository root:

```sh
cargo build --manifest-path rust/Cargo.toml --locked --offline --release --bin outreach
rust/target/release/outreach tick --shadow \
  --snapshot /private/snapshots/state-N.sqlite3 \
  --root /private/outreach-data --engine-root /path/outreach-engine \
  --generation 123 --now 1796212800 \
  --live-reads --output /private/shadow-N.json
rust/target/release/outreach tick compare \
  --report /private/shadow-N.json \
  --next-snapshot /private/snapshots/state-N-plus-1.sqlite3 \
  --output /private/comparison-N.json
```

Download N using the existing production pointer/asset protocol before invoking
this command; the command does not restore or create a ledger. Supply the pointer's
actual generation, the Python tick's wall-clock boundary, the matching private
checkout/overlay and (for signed ingestion/publication) `--key-file`. Source HEAD
is resolved locally; `--revision` and `--policy-revision` override the reported
binding. A comparison needs the same input window and observations as Python;
independent live GETs can observe later provider state and cannot prove tick parity.
Outputs contain private task identifiers, operation handles and provider endpoints.
`--output` creates a new mode-0600 file; it never overwrites an existing file,
including the snapshot or an alias. Without it JSON goes to stdout.

Live reads use the existing runtime credentials (`GH_TOKEN`,
`OUTREACH_GRAPH_ACCESS_TOKEN`, `CMA_ACCESS_TOKEN`, and Mathesis's existing token
selection). `--live-reads` leaves Agent workspace file-content reads disabled.
Use `--live-reads --live-file-content-reads` only when the production coordinator
tick is not running, and keep it stopped for the whole shadow pass. CMA rejects
concurrent content reads of the same Agent with `file_capacity`; a competing
shadow read can exhaust production collection's retries. The opt-in gates the
live CMA `/files/content` endpoint before HTTP. Offline recorded content reads
remain available with `--observations`.

Network access is optional. Replace `--live-reads` with
`--observations /private/gets.json` for a reproducible offline pass. Each GET
observation is keyed by exact provider (`github`, `graph`, `cma`, `mathesis`),
method and full endpoint, with a numeric HTTP status, optional response headers,
and either JSON or base64 response bytes:

```json
[
  {
    "provider": "github",
    "method": "GET",
    "endpoint": "https://api.github.com/repos/example/private-data/releases/tags/outreach-control",
    "status": 404,
    "headers": {},
    "json": {}
  }
]
```

No observations means no implicit live access. Missing or ambiguous GET evidence
fails closed and is reported; it never becomes an empty provider inventory.
Offline time is frozen at `--now`; this reproduces policy with supplied values,
not production elapsed times. Live time uses one injected monotonic clock. Tick
budget/reserve environment overrides follow `managed/tick.py` and
`control.stage_reserves`; `--seconds` overrides the overall budget. The scheduler
preserves fixed ingest/setup/intake/reply-holding/pipeline order, rotates the
remaining phases using `tick_deferred.resume`, supplies deferred unit priorities,
and retains dedicated slices and the Sent Items floor. Mathesis runs existing
pending deliveries, publication, then the second delivery pass with a shared
attempt set.

Pool health uses the same `sandbox_pool.health_call_seconds` setting and
consecutive deferral policy as the coordinator. The shadow emits
`pool-health-slow` and `pool-health-deferred` on stderr. Save time measures
virtual checkpoints only. The shadow rotates after a denied unit. It has
no job save reserve, so it does not model the additional rotation triggered
by an unnamed Python `check_work()` at the save cutoff.

The shadow checks the clock when a health unit returns, so even a success
at the deadline counts as a timeout. Python checks at I/O boundaries and
can finish local work after its last check. The shadow's `health_deferred`
contains only health-pass deferrals. Python's `tick.pending['pool-health']`
can also contain later pause and revive requests. These requests keep
retry priority without increasing the health deferral count.

The CLI links all merged adapter crates. Core runs against an owned memory model;
the original SQLite file is opened through the immutable reader and hashed before
and after the pass. Virtual forced checkpoints permit only this isolated
composition. Every outgoing HTTP method passes through one guard: only literal
GET reaches its read transport. Every other method records endpoint, method,
original operation key when available, exact body SHA-256/length, stage and task,
then returns an error without sending. Graph's original attempt key also survives
when it is carried inside MIME. No provider receipt is synthesized. Dependent
paths stop at effects; the report retains the preceding intent checkpoint and
excludes transitions caused by the suppression error. Read evidence failures
invalidate that phase's projected transitions. The runner never constructs a
`Writer`, `Checkpoints`, `GitHubSnapshots` writer fence, `ContactStore` or an
unrestricted gh/git effect transport.

`GitHubSnapshots`/`Checkpoints` retain sole ownership of the control-Release
protocol. Shadow uses native GitHub **reads** for its inventory and original-ID
bound input downloads. It never instantiates `CoordinatorReleases` for control
writes. The added native task-asset facades are restricted to attachment-input
and short-note reading-link requests; they cannot edit the control pointer.
Production convergence of the existing gh snapshot transport with native HTTP
operations is still part of cutover acceptance.

When memory admission is configured, pool health reads one live ledger Agent's
resources through the same GET-only fence and projects `sandbox_pool_memory`.
Missing resource evidence is reported with `optional: true`; it selects fixed
admission without rolling back healthy pool or collection projections. It does
not fill any of the admission/creation coverage gaps listed below.

Coverage currently includes core input ingestion, mailbox intake, reviewed mail
delivery, Sent Items reconciliation, pool health/idle, Mathesis delivery,
publication, completed-result collection/repair, task and historical Agent retirement,
formalization filing and prior-work filing. These remain concrete
coverage gaps, listed with task IDs in every report:

- Workflow/home-recipient compatibility migrations and oracle-capacity refresh.
- Reply-holding reconciliation, pipeline source/coverage derivation, automatic
  continuations, hosted independent review/author registration and owner-draft
  status refresh. These coordinator policies have no merged equivalent stage
  function to compose.
- Active execution/credit recovery, complete admission gate composition, prompt
  preparation and ordinary command admission. The merged `admission` module ends
  at claim. Failed execution/Sandbox/credit recovery, runtime controls and
  repair-admission rejection recovery remain separate coordinator policies.
- Contact registration, table commit/push, public receipt recording and optional
  control-Release pruning. Their effect boundaries are deliberately unavailable
  in this composition. No branch or data checkout is modified.

Snapshot comparison uses task cells, task events, pipeline state/sources, queue
rows and recorded original handles. It removes adapter-only `_replay_*` metadata
from hashes and compares the final projection per table/key, retaining stage
history. Python-only changes whose stage cannot be established from ledger
evidence are labelled `unattributed`, with task IDs and candidate uncovered
stages. Clock differences, changed inputs and provider observations remain
visible differences. Request matches are always `provider-receipt-unverified`:
a ledger transition alone cannot prove exact HTTP bytes or successful delivery.
Known native-adapter strengthenings are listed explicitly in
`expected_python_differences`; they never silently waive a mismatch.

Before any switch, implement the uncovered Rust coordinator policies, compose
complete capacity/credit/pin gates and all fenced persistence boundaries, run
paired production shadow windows until stage/task differences are explained,
complete the fenced-writer checklist above, and verify original provider receipts
and rollback under the existing single-writer group. No execution path has been
retired by this change.


## Completed CMA results, repairs and task retirement

`outreach-core::collection` composes the Python coordinator's result
and cleanup branches with the merged `cma::Agents` ports. It saves a completed
response before collection, reuses that exact text after restoration, validates
source/parent/paper/owner/thread gates, and stores only a verified portable result
in `awaiting-review` (or `held` for a hold). Inline packet references are accepted
only during collection; the existing final validator still requires the expanded
packet from checksum-verified Release bytes.

Artifact identities include repository, task tag, filename, byte count and hash.
Progress distinguishes preservation from verified readback and drops obsolete
identities. The first file creates its private task Release; subsequent admitted
batches retain successful siblings before surfacing an error. CMA file reads stay
serialized through the existing adapter, including its 3/10-second file-capacity
retries. A retry that cannot fit its remaining budget returns an explicit
deferral to collection without changing the standalone file API. Legacy metadata is checked before its immutable name can be occupied and
again after readback, even for cached progress; a reviewed handoff takes precedence.
The final tick pass reads the packet last, removes runtime paths only after full
verification, and resumes interrupted collections by their original identities.
The pure stage can execute an admitted batch serially; no live collection speedup
or equivalence of concurrent timing is claimed.

The stage and per-result deadlines enter through ports, as do deferrals and the
artifact save clock. The start gate is the minimum of the stage limit and unit deadline; an
already-started CMA or GitHub artifact I/O uses only the unit deadline. CMA's
file-capacity retry must also fit the start gate. `OUTREACH_RESULT_BUDGET_SECONDS` and
`OUTREACH_RESULT_UNIT_BUDGET_SECONDS` retain their 120/240-second defaults;
`--result-seconds` and `--result-unit-seconds` provide explicit shadow inputs.
A result deferred by its unit deadline avoids slow-call backoff and retains its
completed response, progress and cumulative collection time.

Malformed results queue at most two corrections on the same Agent, preserving
exact error text and the original repair command through uncertain admission.
Pause, enabled-kind, concurrency, owner and deleted-Agent checks precede a new
repair. Retirement preserves the original Agent, owned-versus-pooled Sandbox,
execution suffix, refusal retry suffix and signed acknowledgement suffix. Only
refusals consume the three-attempt budget; accepted deletion keeps observation
active through that bound and operator checks. Transport backoff is confined to
cleanup. A signed task acknowledgement binds both check digest and row revision,
clears its delay/counters and keeps the existing lifecycle keys.

Historical cleanup retains the six-attempt stage bound, skips current/active or
already deleted executions, and bounds ordinary exceptions independently.
Its permits are minted from the supplied acknowledged snapshot before current
rows change. It does not add a forced save to Python's historical branch. A host
must restore that snapshot receipt before running historical cleanup; shadow
supplies virtual receipts over its owned model. Current-task retirements and new
repair admissions retain their existing forced intent checkpoints.

One global advance queue preserves saved deferrals, running work, slot holders,
queued work, deferred collections, remaining tasks, unhealthy Sandbox rows and
history rows. The optional `advance` configuration enables admission before
cleanup for queued groups that have verified free capacity; its
`retire_budget_fraction` defaults to 0.5. An absent section preserves the legacy
order and budget. Saved live observations, completed-result collection and
slot-holding work that still needs its Agent keep first priority. When health's
pool runtime establishes free capacity, the queued admission pass precedes saved
bookkeeping and cleanup deferrals. Core rechecks capacity after observations,
using the pool's live-reference/review-reservation rules. Full groups retain their
saved order and slot-releasing cleanup before their own queued pass. Settled rows
with confirmed Agent deletion consume no advance units; unfinished owned-Sandbox
cleanup, historical Agents and local hold/repin checks remain eligible. Saved
slot-releasing cleanup retries queued work in its group before the next retirement
checks its allowance. Current and historical retirements share elapsed time up to the
configured fraction of the advance window at entry; while queued work has free
admission capacity, further cleanup is deferred without failures, backoff or
history-slot consumption. An in-flight request may cross this cooperative limit.
Missing pool observations never establish capacity.
Deferred collections restart the result window after the queued
pass. Shadow isolates each queue unit at its own read/effect boundary, restoring
its history allowance, pending units, resume/exhaustion state and artifact save
clock together with rolled-back tables. Missing evidence or a
suppressed write in one task cannot erase a different task's completed collection
or saved repair intent. Report categories distinguish `collections`, `repairs`
and `retirements`; every mutation still crosses the GET-only guard and has
`sent: false` and no provider receipt. Unported execution/admission work is listed
under `execution-admission`, without labelling collection/repair/retirement policy
as unported. Full-tick parity and production switch readiness remain false.
The merged CMA adapter's accepted/uncertain-stop observation protocol remains an
explicit adapter difference from Python's optional in-call polling; no provider
receipt is inferred from a projected ledger row.

Python source map:

| Rule | Python source |
| --- | --- |
| Packet references and result contract | `managed/control.py:1278-1287,1331-1522` |
| Serialized CMA reads and repair diagnostic | `managed/control.py:1530-1549` |
| Artifact identity, batching, progress, metadata and readback | `managed/control.py:1552-1657` |
| Task operator acknowledgement | `managed/control.py:1763-1787,1833-1863` |
| Transport classification/delay and cleanup-only recovery | `managed/control.py:2112-2160` |
| Observation recovery and bounded repair requests | `managed/control.py:2200-2206,2621-2654` |
| Work ordering, result windows and historical cleanup | `managed/control.py:2789-2910,2958-2980` |
| Completed response collection, review state and retirement | `managed/control.py:3392-3566` |
| Final message extraction | `managed/cma.py:602-608` |
| Pool live references and owned Sandbox selection | `managed/sandbox_pool.py:99-114,669-673` |
| Slow observation delays | `managed/recheck.py:16-69` |

`scenarios/test_collection.py --extract` captures **140 Python-first cases**.
`scenarios/runner.py` replays them against the live Python functions, and
`rust/scenarios.py` compares 136 core cases plus four file-capacity scripts run
through the actual merged CMA adapter with a synthetic byte transport. Both
runners cover all **2,522** committed scenarios. The explicit serial executor in
one batch-failure case chooses a deterministic legal completion schedule; native
Python/CMA tests retain real concurrency and serialization assertions. No expected
rows drive a service fake and no credential is needed. Legacy behavior without
the optional advance configuration, workflows, production writer ownership and
`.git` remain unchanged.

Collection review regressions include failed-response credit retention, scheduled
mailbox retries, slow incomplete responses and hold readbacks, retirement recheck
delays, reads crossing the stage boundary, active historical parents, pool live
observations, saved deferrals and global collection-window/history limits. Every
collection/retirement scenario invokes `advance` in both languages; runtime
records compare artifact I/O deadlines, deferrals and consumed history slots.
Synthetic shadow tests also cover runtime rollback, the real Python tick deadline
projection, and the default-off live file-content gate.


## Note-chain snapshot wire projection

`managed.note_chain.project_row` is the mechanical adapter for the existing
Rust planner and reducer. `snapshot()` applies it to both the full planning /
rescope input and every scoped continuation, including compare-and-swap and
pre-effect rechecks. Rows retain their ledger order and revision; only verified
replies enter the snapshot. Planning still sees every shortnote and mathesis row.
Execution prompts, provider responses, unrelated request context and reply
thread history are omitted. They are not replaced in the durable ledger: native
edits are applied as a data-key delta against the projected input, after the
snapshot and row revision checks. Only `note_chain`, `mathesis_delivery`,
`hold_kind`, `joint_work`, `authorship`, `continuation_id` and
`note_chain_successor` are editable, and each crosses the wire in full. Any
insertion, replacement or deletion of another data key is rejected atomically,
so trimmed or omitted values cannot overwrite full ledger values.

The field audit follows every snapshot access in `note_chain.rs`,
`note_chain/{scope,blocked,telemetry,projection}.rs`, `note_chain_persistence.rs`
and the CLI bridge, including the transitive calls below. The adapter hashes
original values before trimming them. Snapshot construction projects rows once,
indexes their originals, and computes additional digests only for referenced
source rows, coverage records and uplift parents. Queued unrelated reports and
unused previous-result payloads need no digest. Row `_note_chain_projection.result_hash`
keeps the original result digest for review bindings, coverage, ownership,
source-version gates, prior-work evidence and signed delivery construction.
Packet `_note_chain_sha256` keeps the original complete packet digest for sent
receipts, including its body and attachments. Packets without a sent receipt
retain a constant truthiness marker instead of a digest. Raw snapshots use the
original values; a projected result missing a required digest fails closed.
These transport annotations stay outside durable task data. Refusal status uses
the same row projection and always includes the original result digest, keeping
large cached result bodies out of the status bridge's 32 MiB input bound.

| Rust consumer | Row inputs retained by the adapter |
| --- | --- |
| `scope::{links,identities,select,after_metadata}` | Row ID/kind/state/owner; request owner and owner IDs; pipeline identity fields, automation parent, note sources and selected descriptors; problem/result identities; publication-loop identities; result artifacts and packet problem IDs; claims and delivery envelopes |
| `scope::select`, `gates::note_revisions` | Verified reply packet/override problem IDs and attachment names plus `content_sha256` of decoded bytes; the packet digest still checks the original receipt. The Python reference also uses `content_bytes` when reconstructing artifact descriptors |
| `note_chain::{owns,exact,advance,legacy_source,legacy_exact}` | Revision for edits; workflow hash; note round; hold kind; shortnote outcome, full closure/value assessment and exact artifact descriptors; original result digest; full signed shortnote review, claim and frozen delivery state; legacy parent links |
| `gates::{pipeline,parent,owner}`, `transitions::eligible` | Request ID/kind/owner/workflow; pipeline source identities, automation parent and owner IDs; note sources, note round/value-uplift count; continuation ID; result digest, outcome/closure and review verdict. Previous-result payloads become equality fingerprints, described below |
| `gates::{problem_ids,note_revisions,source_rows,note_files}` | Identity fields on inputs, input result and publication loop; owner; result digest, note-source links, artifact descriptors, packet digest/attachments and sent receipt fields; request/thread selected descriptors; pipeline/automation parent; sent-revision result ID; delivery metadata |
| `publication::{lineage,identities,exclusion}` | Parent links and source identities; joint-work/authorship flags on inputs, data and result; review verdict; publication-loop note/problem IDs |
| `ingest::unstarted` (mathesis children only) | Presence of agent/operation/response IDs, create body/key, command key, owned sandbox ID, response text and prompt; null placeholders preserve presence. Result and review also retain their original presence |
| `builders::{mathesis,prior_work}`, `envelopes::{mathesis_reviewed,validate_review,validate_mathesis}` | Result digest; complete reviewed shortnote descriptors and signed review; workflow and task IDs; pipeline note ID; complete frozen delivery envelope |
| `blocked::{inputs,record}`, `telemetry::refusal_counts`, persistence acknowledgement | Projected snapshot including original-value digest annotations; original result digest, full shortnote review/claim, engine revision and workflow; config, tables, coverage, reservations and blocked records |

The uplift parent gate compares the request's
`_note_chain_projection.previous_result_equality_hash` against the parent's
`_note_chain_projection.result_equality_hash`. The adapter fingerprints tagged
JSON nodes, sorting object keys and representing numbers as exact numerator /
denominator strings. This preserves Python's recursive equality of booleans,
integers and binary64 values, including signed zero and integers too large for
binary64, while omitting all previous-result payloads. Raw snapshots continue to
use `python_eq`; incomplete or invalid digest annotations fail closed. Rust owns
the gate and all policy decisions.

Valid base64 attachments become `{name, content_sha256, content_bytes}`.
Python and Rust enforce the same ASCII alphabet, exact quartet length, terminal
padding and absence of trailing data, independently of Python version. Nonzero
pad bits remain accepted in both implementations. Malformed encodings retain
`content_b64` on the wire and are refused by both implementations. Digest-only
attachments remain supported; when both digest and bytes are present, the digest
must match the decoded bytes. Projection preserves conflicting evidence for
refusal rather than replacing its digest. A nonempty packet override remains
nonempty after trimming, preserving its precedence over the result packet.

Reports, self-audits, author contacts, previous-result payloads, packet bodies,
execution context and unused descriptor fields are omitted. Full signed reviews,
frozen envelopes and shortnote artifact descriptors remain because signatures,
validation, resource keys and delivery payloads consume their complete values.
`pipeline` retains its scenario/source and identity fields; complete
`automation_parent` and `note_sources` links retain extra keys that strict Rust
validators may reject. General parent branches for research triage and submission
rounds cannot accept these snapshot row kinds and continue to fail closed.

The size regression uses 6,707 shortnotes, 543 mathesis rows and 1,494 verified
replies with long result/previous-result reports, audit/contact payloads and
multi-MiB reply/override attachments. It measures serialized raw rows above
300 MiB, asserts a full projected planning request below 10% of the 224 MiB input
bound, and requires snapshot construction plus the native planning call to finish
within a generous five seconds (excluding synthetic fixture construction and
SQLite loading). The planner indexes parent IDs, identities, coverage, work IDs
and policy-table lookups once, rejects ineligible notes before child lookup, and
walks each selected dependency closure without rescanning unrelated rows. The
sent-revision gate also indexes source rows and coverage once per reduction.
Additional parity cases cover raw and
projected plans, rescopes, reducer outcomes, sent-revision evidence, malformed
base64, numeric previous-result equality and preservation of durable data.

Unavailable planning reports fixed categories (`input-bound`, `response-bound`,
`timeout`, `missing-file`, `native-failure`, `invalid-response`, `policy-mismatch`,
`validation`, or `unavailable`) through stderr and the existing run-log output.
Exception messages, task IDs and input contents do not enter those public lines.
