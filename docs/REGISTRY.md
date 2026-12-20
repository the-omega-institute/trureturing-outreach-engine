# Registry

The private registry records contacts, positive feedback and refusal boundaries.
Check active refusals before starting new outreach. Record actual correspondence
and its evidence before regenerating views with `python3 -m managed.registry render`.
Use the data checkout for local reconciliation and the configured branch for
persistence.

Once both addresses have separate registered contact rows, use
`python3 -m managed.registry mark-superseded --email OLD --current NEW --evidence URL`
with an HTTP(S) source for rows with matching normalized names or an existing shared person group.
Both IDs are preserved, cycles are rejected, and repeating a pair keeps its first evidence URL.
First contacts try reviewed addresses in order before the recorded current address and remaining aliases.

Tables 4 and 5 track citation requests, published citations, and joint work:
`tables/citations.json` / `tables/CITATIONS.md` and
`tables/collaborations.json` / `tables/COLLABORATIONS.md`. Each JSON envelope has
`schema_version: 1` and a list named after its table. Either JSON file may be
absent during deployment; readers treat it as empty without creating it. Existing
data roots also pass view checking before these optional tables/views arrive.
Present JSON and existing views are always checked, including malformed files.
The core inventory continues to reject unknown JSON tables.

Every row has a unique `id` matching `^(cit|collab)-[a-z0-9-]{1,80}$`,
`contact_ids`, `status`, `ball` (`us`,
`them`, `none`), `waiting_since`, `deadline`, `deadline_evidence`, `evidence`,
`next_action`, and `updated_at`. Contact IDs identify records in `contacts.json`.
`waiting_since` and `deadline` are `YYYY-MM-DD` dates or null; our next step
requires a waiting date. A stated deadline requires a nonempty evidence reference.
`evidence` is a nonempty list of source references. `updated_at` accepts an ISO
date or a timestamp with seconds and an explicit UTC offset (`Z` is accepted).
An empty descriptive string records an unknown detail without inventing it.
Optional `thread_id` and `conversation_id` restrict matching to that exchange;
each supplied scope must match the reply owned by the row's contact.

Citation rows also require `kind` (`request` or `published`), `citing_party`,
`citing_work`, and `cited_item`. Status is one of `requested`, `link-provided`,
`cited-preprint`, `cited-published`, `candidate`, or `rejected`. Only published
citation rows may have no associated contact.

Collaboration rows also require `title`, `our_part`, `their_part`, `authorship`,
`shared_location`, `last_inbound_at`, and `last_outbound_at`. The two correspondence
times may be null or use the date/timestamp format above. Status is one of
`proposed`, `active`, `drafting`, `submitted`, `published`, `paused`, or `closed`.
Authorship records the stated agreement; it never grants owner authorization.

The Rust `engagements` module owns urgency, health and full-row upserts, and
provides the reference validator and renderer. A read-only Python compatibility
validator/renderer supports coverage and registry commands without the native
binary; synthetic parity tests check it against Rust. Python passes projected
scheduling fields through the existing `outreach-creation-recovery` helper.
Contact record ids resolve through the registry's explicit person/alias merge,
so recorded aliases and later merges retain their scheduling association.
Urgency uses UTC calendar days:
our deadline on or before today + 7 is tier 0, our other next steps are tier 1,
and other rows are tier 2. Tier 1 puts citation requests before collaborations;
deadlines and then waiting dates sort ascending, with null dates last. Stable
existing queue order breaks ties. Saved advance deferrals precede urgency within
each reply admission class. Automation keeps its existing priority classes
and reserved fairness turn. Queued replies exchange positions within their
existing continuation/owner admission classes, and
delivery retains its existing groups. Every ordinary review, owner route,
mailbox gate, creation cap and capacity check remains authoritative.

Tick status, work inventories, exception output, CI logs and coverage expose
aggregate register counts only. Citation requests waiting more than two UTC calendar days and
collaborations waiting more than three are overdue when the ball is with us.
Our deadlines within seven days, including past deadlines, also count as overdue.
Public health reports `counts.citations` and `counts.collaborations` (each affected
row counted once) and `deadline_within_7_days` (across both registers, restricted
to the ball being with us). Exception inventories include this same aggregate
under `overdue_engagements`; `counts.engagements` totals affected rows and register
errors. Text exceptions show one aggregate line, with no per-row entries.
Never expose row identifiers, hashes of identifiers, names or source evidence in
public register output: an unsalted hash of a descriptive identifier can be guessed.
Plain ids stay in private data-branch views and operator patch commands. Validation
errors use fixed messages, without row
values. A register error (including unavailable/timed-out native helpers) removes
all engagement ordering hints and reports `Engagement registers unavailable`
with `error_count: 1` in health; it cannot stop a tick. Explicit maintenance and
registry checks still reject invalid data. When both JSON files are absent,
status, exception and maintenance output retains its original keys, ordinary
renders create neither optional view and add no optional ACTIONS links. Each
view/link is introduced only for its corresponding JSON table.

Reading views have Chinese headings and retain source evidence and plain ids.
They put overdue rows first as of the latest `updated_at` UTC calendar day in
that table (1970-01-01 for an empty table). This snapshot date is derived solely
from table bytes, so checked views do not become stale at midnight. Current
overdue status is computed from the explicit current time in health output.

An operator can audit a complete-row patch with:

```sh
python3 -m managed.registry patch-engagements /tmp/synthetic-patch.json
python3 -m managed.registry patch-engagements /tmp/synthetic-patch.json --apply
python3 -m managed.registry render
```

A patch is an object with optional `citations` and `collaborations` lists of
complete rows. All proposed tables validate before either file is written.
Upserts replay without duplicate rows or changed bytes, reject older updates
using actual timestamp order, and retain all existing evidence references.
Reconciliation also accepts an optional `registry_patch.engagements` object in
its existing result proposal; every proposed row must cite that incoming
message's ID or evidence reference. This reconciliation runs even when its
incoming event was already recorded. Normal `registry reconcile --apply --push`
uses branch-aware data persistence for both JSON tables and their views. The
four optional register paths are each included only if that file exists; absent
registers never cause Git pathspec failures. Author-contact reconciliation stages
only existing views backed by a JSON register, while Sent Items persistence keeps
its existing contact-only file scope. The generic persistence helper retains the
caller's explicit scope and does not expand it to optional registers. The
standalone patch command writes the selected private checkout and regenerates
views; it grants no send, publication or automatic authorship action.
