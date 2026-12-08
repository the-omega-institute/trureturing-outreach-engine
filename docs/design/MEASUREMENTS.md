# Incremental ledger measurements

Measured 2026-12-08. Public record: aggregates and schema/JSON field names only.
No task identifiers, row contents, names, addresses, mail text or content digests
are recorded here. All snapshot connections used the literal URI
`file:<snapshot>.sqlite3?mode=ro`, `uri=True`, followed by
`PRAGMA query_only=ON`. No snapshot copies, schema changes or data writes were made.
Python below is disposable measurement code, not pipeline implementation.

## Interpretation and source consistency

Decimal MB means 1,000,000 bytes; MiB means 1,048,576 bytes. The supplied problem
statement is an earlier baseline, not a result of these queries. The local file
changed between inspections: the first pass had 9,467 tasks and latest update
`2026-12-08T06:57:00.041434+00:00`; the final transactional pass had 9,468 tasks
and latest update `2026-12-08T08:38:37.436362+00:00`. Free pages changed from 650
to 630 while page count stayed 140,825. Do not combine those passes into a
single historical snapshot. All final layout, field and window estimates below
come from one `BEGIN` read transaction. An earlier aggregation run before adding
physical-page/global-layout queries returned the same logical aggregates as the
final run; its SQL set is a subset of the final query inventory.

Windows are relative to `max(tasks.updated)` in the same view, not the operator's
wall clock. Current rows updated in a window do not reveal deleted rows,
intermediate images, repeated saves or changes in other tables. New event rows
are selected by `at` in that window. The hourly figures are therefore proxies.
No network timings or compression ratios were newly measured.

## Initial schema inspection: exact queries and outputs

Every block below prints the query followed by its returned row tuples encoded
as JSON. Repeated queries are shown once unless their results differ.

```text
SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name
[["attempts"], ["control_events"], ["events"], ["input_asset_receipts"], ["items"], ["pipeline_sources"], ["pipeline_state"], ["policies"], ["research"], ["reservations"], ["reviews"], ["sqlite_sequence"], ["task_events"], ["task_migrations"], ["tasks"], ["versions"]]
PRAGMA table_info(tasks)
[[0,"id","TEXT",0,null,1],[1,"request","TEXT",1,null,0],[2,"request_hash","TEXT",1,null,0],[3,"owner","TEXT",1,null,0],[4,"kind","TEXT",1,null,0],[5,"state","TEXT",1,null,0],[6,"revision","INTEGER",1,null,0],[7,"data","TEXT",1,null,0],[8,"updated","REAL",1,null,0]]
PRAGMA table_info(task_events)
[[0,"seq","INTEGER",0,null,1],[1,"id","TEXT",1,null,0],[2,"state","TEXT",1,null,0],[3,"revision","INTEGER",1,null,0],[4,"at","REAL",1,null,0],[5,"data","TEXT",1,null,0]]
PRAGMA table_info(versions)
[[0,"item","TEXT",1,null,1],[1,"version","INTEGER",1,null,2],[2,"hash","TEXT",1,null,0],[3,"workflow","TEXT",1,null,0],[4,"packet","TEXT",1,null,0]]
PRAGMA table_info(control_events)
[[0,"id","TEXT",0,null,1],[1,"payload","TEXT",1,null,0]]
PRAGMA table_info(pipeline_state)
[[0,"key","TEXT",0,null,1],[1,"payload","TEXT",1,null,0]]
```

## Initial aggregate inspection: exact queries and outputs

These initial statements ran in autocommit read mode. No persistent triggers
were present in this file; this query does not enumerate connection-local TEMP
triggers.

```text
PRAGMA page_size
[[4096]]
PRAGMA page_count
[[140825]]
PRAGMA freelist_count
[[650]]
SELECT name, count(*) AS pages, sum(pgsize) AS allocated_bytes, sum(payload) AS payload_bytes FROM dbstat GROUP BY name ORDER BY allocated_bytes DESC LIMIT 10
[["tasks",105554,432349184,418556995],["task_events",12569,51482624,47470731],["versions",11932,48873472,48663936],["control_events",6705,27463680,26752386],["pipeline_state",2138,8757248,7755833],["pipeline_sources",613,2510848,2180842],["events",171,700416,621963],["sqlite_autoindex_tasks_1",131,536576,439158],["sqlite_autoindex_pipeline_state_1",102,417792,349240],["sqlite_autoindex_control_events_1",52,212992,183062]]
SELECT count(*),sum(length(CAST(request AS BLOB))),sum(length(CAST(data AS BLOB))),min(updated),max(updated) FROM tasks
[[9467,160400848,256428634,1793471333.4718602,1796713020.0414336]]
SELECT state,count(*),sum(length(CAST(request AS BLOB))+length(CAST(data AS BLOB))) FROM tasks GROUP BY state ORDER BY 3 DESC
[["verified",684,168694209],["superseded",6064,74503740],["revising",705,68355317],["no-reply",170,27049548],["held",428,24925076],["handoff-ready",358,22527825],["round-complete",459,15665249],["queued",529,5114068],["owner-draft",13,4157661],["owner-discarded",13,1515529],["answered-by-mail",5,991638],["failed",17,835488],["awaiting-mailbox",1,661413],["question-closed",3,638016],["submission-ready",11,523718],["awaiting-review",3,254347],["awaiting-user",2,251801],["provision-unknown",2,164839]]
SELECT count(*),min(at),max(at),sum(length(CAST(data AS BLOB))) FROM task_events
[[124645,1793467365.0032544,1796713020.0416443,39017692]]
SELECT name,sql FROM sqlite_schema WHERE type='trigger'
[]
```

Initial window check used these exact statements:

```sql
SELECT max(updated) FROM tasks;
SELECT count(*),sum(length(CAST(request AS BLOB))+length(CAST(data AS BLOB))) FROM tasks WHERE updated>=?;
```

The first returned `1796713020.0414336`. For the second, parameters and returned
aggregate rows were:

| Hours | Parameter: anchor minus hours × 3600 | Count | Request + data bytes |
| --- | --- | --- | --- |
| 1 | 1796709420.0414336 | 41 | 3,236,143 |
| 24 | 1796626620.0414336 | 112 | 16,012,167 |
| 168 | 1796108220.0414336 | 1,604 | 62,778,142 |

## Final transactional aggregation: exact program

This is the final program as executed with Python 3; it is self-contained and
opens only the read-only snapshot. Its `queries` output below expands dynamic
SQL and records all bound parameters. Raw rows are consumed in memory and never
printed or persisted. SQL result rows containing private data are intentionally
represented only by aggregates.

Framed-byte estimates include each row's eight-byte length and eight-byte rowid,
one-byte type tags, eight-byte numeric values or lengths, and exact UTF-8/BLOB
bytes. They exclude table/operation tags, segment headers, index bytes and
SQLite indexes. They are estimates for a proposed codec, not an implemented
artifact size. Chunk counts assume splitting streams across row boundaries at
8 MiB; one large row must not force one unbounded chunk.

JSON field sizes serialize each value compactly with sorted keys and UTF-8;
they exclude enclosing field names/punctuation. `request.inputs` measurements
are nested in `request.inputs`'s parent total and must not be summed with it.
Only known object levels are inspected: top-level `request`, `request.inputs`
and `data`. No arbitrary nested object keys are enumerated.

The terminal cohort consists of `verified`, `superseded`, `no-reply`,
`round-complete`, `owner-discarded`, `answered-by-mail` and `question-closed`.
It deliberately excludes potentially actionable `held`, `failed` and
`handoff-ready`. Candidate reusable fields are the entire request and selected
large data values; the number does not prove historical immutability. The
terminal timing aggregate counts current-cohort rows, then those whose latest
update is over one second after their first terminal event. Event summaries
cannot establish which payload fields changed.

Task bucket simulations include all current task rows and all their event rows,
then select buckets using current task updates. They exclude event-only changes
and other-table writes. Global bucket estimates use the routing specified in
the design; `sqlite_sequence` uses its `name` field. Quantiles use nearest rank.

```python
import collections
import datetime
import hashlib
import json
import math
import sqlite3

URI = 'file:<snapshot>.sqlite3?mode=ro'
c = sqlite3.connect(URI, uri=True)
c.execute('PRAGMA query_only=ON')
c.execute('BEGIN')
queries = []

def rows(sql, parameters=()):
    queries.append({'sql': sql, 'parameters': list(parameters)})
    return c.execute(sql, parameters)

def encoded(value):
    if value is None:
        return 1
    if isinstance(value, (int, float)):
        return 9
    return 9 + len(value.encode('utf-8') if isinstance(value, str) else value)

def frame(row):
    # Eight-byte frame length, eight-byte rowid, typed SQL values.
    return 16 + sum(encoded(value) for value in row)

def compact(value):
    return len(json.dumps(value, ensure_ascii=False, sort_keys=True,
                          separators=(',', ':'), allow_nan=False).encode('utf-8'))

def quantiles(values):
    ordered = sorted(values)
    return {str(p): ordered[max(0, math.ceil(len(ordered)*p/100)-1)]
            for p in (50, 95, 99, 100)}

tables = [r[0] for r in rows("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
anchor = rows('SELECT max(updated) FROM tasks').fetchone()[0]
output = {'anchor_utc': datetime.datetime.fromtimestamp(anchor, datetime.timezone.utc).isoformat(),
          'codec': 'uncompressed typed rows; frame+rowid=16; null=1; numeric=9; text/blob=9+UTF8/raw length'}
output['page_metrics'] = {p: rows('PRAGMA '+p).fetchone()[0]
                          for p in ('page_size', 'page_count', 'freelist_count')}
output['largest_allocations'] = list(rows("SELECT name,count(*),sum(pgsize),sum(payload) FROM dbstat GROUP BY name ORDER BY sum(pgsize) DESC LIMIT 10"))
output['task_totals'] = list(rows('SELECT count(*),sum(length(CAST(request AS BLOB))),sum(length(CAST(data AS BLOB))) FROM tasks').fetchone())
table_sizes = {}
for table in tables:
    quoted = '"' + table.replace('"', '""') + '"'
    sizes = [frame(row[1:]) for row in rows('SELECT rowid,* FROM ' + quoted + ' ORDER BY rowid')]
    table_sizes[table] = {'rows': len(sizes), 'framed_bytes': sum(sizes)}
output['tables'] = table_sizes
output['all_framed_bytes'] = sum(v['framed_bytes'] for v in table_sizes.values())

task_rows = list(rows('SELECT rowid,* FROM tasks ORDER BY rowid'))
task_columns = [r[1] for r in rows('PRAGMA table_info(tasks)')]
tasks = [dict(zip(['rowid'] + task_columns, row)) for row in task_rows]
task_bytes = {t['id']: frame(tuple(t[k] for k in task_columns)) for t in tasks}
event_rows = list(rows('SELECT rowid,* FROM task_events ORDER BY rowid'))
event_bytes = collections.Counter()
for row in event_rows:
    event_bytes[row[2]] += frame(row[1:])
output['task_row_quantiles_bytes'] = quantiles(list(task_bytes.values()))
output['windows'] = {}
for hours in (1, 24, 168):
    cutoff = anchor-hours*3600
    changed = [t for t in tasks if t['updated'] >= cutoff]
    events = [r for r in event_rows if r[5] >= cutoff]
    output['windows'][str(hours)] = {
        'tasks': len(changed),
        'task_request_data_bytes': sum(len(t['request'].encode())+len(t['data'].encode()) for t in changed),
        'task_framed_bytes': sum(task_bytes[t['id']] for t in changed),
        'events': len(events),
        'event_framed_bytes': sum(frame(r[1:]) for r in events),
        'task_plus_event_framed_bytes': sum(task_bytes[t['id']] for t in changed)+sum(frame(r[1:]) for r in events)}

keys = collections.defaultdict(lambda: [0, 0])
terminal_states = {'verified', 'superseded', 'no-reply', 'round-complete',
                   'owner-discarded', 'answered-by-mail', 'question-closed'}
terminal = {'rows': 0, 'request_data_bytes': 0, 'selected_field_bytes': 0}
selected_fields = {'prompt', 'response_text', 'result', 'thread_inputs', 'mailbox_history', 'prior_work'}
for t in tasks:
    is_terminal = t['state'] in terminal_states
    if is_terminal:
        terminal['rows'] += 1
        terminal['request_data_bytes'] += len(t['request'].encode())+len(t['data'].encode())
    for column in ('request', 'data'):
        obj = json.loads(t[column])
        for key, value in obj.items():
            count, size = keys[(column, key)]
            keys[(column, key)] = [count+1, size+compact(value)]
            if is_terminal and (column == 'request' or key in selected_fields):
                terminal['selected_field_bytes'] += compact(value)
        if column == 'request' and isinstance(obj.get('inputs'), dict):
            for key, value in obj['inputs'].items():
                keys[('request.inputs', key)][0] += 1
                keys[('request.inputs', key)][1] += compact(value)
output['largest_json_fields'] = {
    col: [{'key': k, 'rows': v[0], 'compact_value_bytes': v[1]}
          for (scope, k), v in sorted(keys.items(), key=lambda kv: -kv[1][1]) if scope == col][:12]
    for col in ('request', 'request.inputs', 'data')}
output['terminal_candidate_fields'] = terminal
output['terminal_candidate_fields']['selected_data_fields'] = sorted(selected_fields)

output['task_bucket_simulations'] = {}
for bucket_count in (64, 128, 256):
    def bucket(task_id):
        return int.from_bytes(hashlib.sha256(task_id.encode('utf-8')).digest()[:8], 'big') % bucket_count
    sizes = [0]*bucket_count
    for t in tasks:
        sizes[bucket(t['id'])] += task_bytes[t['id']]+event_bytes[t['id']]
    simulation = {'base_framed_bytes': sum(sizes), 'bucket_quantiles_bytes': quantiles(sizes)}
    for hours in (1, 24, 168):
        changed_buckets = {bucket(t['id']) for t in tasks if t['updated'] >= anchor-hours*3600}
        simulation[str(hours)] = {'changed_buckets': len(changed_buckets),
                                  'rewrite_framed_bytes': sum(sizes[b] for b in changed_buckets)}
    output['task_bucket_simulations'][str(bucket_count)] = simulation

global_sizes = [0]*16
for table in tables:
    if table in ('tasks', 'task_events'):
        continue
    quoted = '"' + table.replace('"', '""') + '"'
    info = list(rows('PRAGMA table_info('+quoted+')'))
    pk = [r[0] for r in sorted(info, key=lambda r: r[5]) if r[5]]
    for row in rows('SELECT rowid,* FROM '+quoted+' ORDER BY rowid'):
        key = [row[i+1] for i in pk] if pk else [row[1] if table == 'sqlite_sequence' else row[0]]
        raw = json.dumps([table, key], ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        bucket_id = int.from_bytes(hashlib.sha256(raw).digest()[:8], 'big') % 16
        global_sizes[bucket_id] += frame(row[1:])
task_sizes = [0]*64
for t in tasks:
    bucket_id = int.from_bytes(hashlib.sha256(t['id'].encode()).digest()[:8], 'big') % 64
    task_sizes[bucket_id] += task_bytes[t['id']]+event_bytes[t['id']]
output['base_layout'] = {'task_buckets': 64, 'global_buckets': 16,
    'global_bucket_quantiles_bytes': quantiles(global_sizes),
    'eight_MiB_chunks': sum(math.ceil(s/(8*1024*1024)) for s in task_sizes+global_sizes)}

# Events retain summaries, so only state/timing evidence is available here.
placeholders = ','.join('?' for _ in terminal_states)
sql = ('WITH first_terminal AS (SELECT id,min(at) AS first_at FROM task_events '
       'WHERE state IN ('+placeholders+') GROUP BY id) '
       'SELECT count(*),sum(t.updated>f.first_at+1) FROM tasks t JOIN first_terminal f ON f.id=t.id '
       'WHERE t.state IN ('+placeholders+')')
parameters = tuple(sorted(terminal_states))*2
output['terminal_timing'] = list(rows(sql, parameters).fetchone())
output['queries'] = queries
print(json.dumps(output, indent=2))
c.rollback()
c.close()
```

## Final aggregate output and expanded query inventory

```json
{
  "anchor_utc": "2026-12-08T08:38:37.436362+00:00",
  "codec": "uncompressed typed rows; frame+rowid=16; null=1; numeric=9; text/blob=9+UTF8/raw length",
  "page_metrics": {
    "page_size": 4096,
    "page_count": 140825,
    "freelist_count": 630
  },
  "largest_allocations": [
    [
      "tasks",
      105555,
      432353280,
      418559768
    ],
    [
      "task_events",
      12577,
      51515392,
      47497849
    ],
    [
      "versions",
      11932,
      48873472,
      48663936
    ],
    [
      "control_events",
      6705,
      27463680,
      26752386
    ],
    [
      "pipeline_state",
      2149,
      8802304,
      7797183
    ],
    [
      "pipeline_sources",
      613,
      2510848,
      2181426
    ],
    [
      "events",
      171,
      700416,
      621963
    ],
    [
      "sqlite_autoindex_tasks_1",
      131,
      536576,
      439205
    ],
    [
      "sqlite_autoindex_pipeline_state_1",
      102,
      417792,
      349240
    ],
    [
      "sqlite_autoindex_control_events_1",
      52,
      212992,
      183062
    ]
  ],
  "task_totals": [
    9468,
    160403430,
    256428636
  ],
  "tables": {
    "attempts": {
      "rows": 177,
      "framed_bytes": 148987
    },
    "control_events": {
      "rows": 2617,
      "framed_bytes": 26828097
    },
    "events": {
      "rows": 1641,
      "framed_bytes": 697450
    },
    "input_asset_receipts": {
      "rows": 27,
      "framed_bytes": 5562
    },
    "items": {
      "rows": 177,
      "framed_bytes": 21346
    },
    "pipeline_sources": {
      "rows": 2682,
      "framed_bytes": 2310623
    },
    "pipeline_state": {
      "rows": 4897,
      "framed_bytes": 7942297
    },
    "policies": {
      "rows": 2,
      "framed_bytes": 396
    },
    "research": {
      "rows": 177,
      "framed_bytes": 26433
    },
    "reservations": {
      "rows": 578,
      "framed_bytes": 82157
    },
    "reviews": {
      "rows": 177,
      "framed_bytes": 179813
    },
    "sqlite_sequence": {
      "rows": 2,
      "framed_bytes": 85
    },
    "task_events": {
      "rows": 124706,
      "framed_bytes": 54109886
    },
    "task_migrations": {
      "rows": 2,
      "framed_bytes": 117
    },
    "tasks": {
      "rows": 9468,
      "framed_bytes": 419264085
    },
    "versions": {
      "rows": 177,
      "framed_bytes": 48673004
    }
  },
  "all_framed_bytes": 560290338,
  "task_row_quantiles_bytes": {
    "50": 3031,
    "95": 201724,
    "99": 431733,
    "100": 24832079
  },
  "windows": {
    "1": {
      "tasks": 41,
      "task_request_data_bytes": 3476550,
      "task_framed_bytes": 3487108,
      "events": 43,
      "event_framed_bytes": 22206,
      "task_plus_event_framed_bytes": 3509314
    },
    "24": {
      "tasks": 109,
      "task_request_data_bytes": 15907129,
      "task_framed_bytes": 15934905,
      "events": 682,
      "event_framed_bytes": 335277,
      "task_plus_event_framed_bytes": 16270182
    },
    "168": {
      "tasks": 1601,
      "task_request_data_bytes": 62515914,
      "task_framed_bytes": 62935622,
      "events": 11978,
      "event_framed_bytes": 5096775,
      "task_plus_event_framed_bytes": 68032397
    }
  },
  "largest_json_fields": {
    "request": [
      {
        "key": "inputs",
        "rows": 9468,
        "compact_value_bytes": 157474174
      },
      {
        "key": "workflow_hash",
        "rows": 9468,
        "compact_value_bytes": 624888
      },
      {
        "key": "id",
        "rows": 9468,
        "compact_value_bytes": 410929
      },
      {
        "key": "source_revision",
        "rows": 9468,
        "compact_value_bytes": 397656
      },
      {
        "key": "owner",
        "rows": 9468,
        "compact_value_bytes": 365076
      },
      {
        "key": "policy_revision",
        "rows": 3107,
        "compact_value_bytes": 130494
      },
      {
        "key": "kind",
        "rows": 9468,
        "compact_value_bytes": 98528
      },
      {
        "key": "schema_version",
        "rows": 9468,
        "compact_value_bytes": 9468
      }
    ],
    "request.inputs": [
      {
        "key": "thread",
        "rows": 1208,
        "compact_value_bytes": 89033519
      },
      {
        "key": "previous_result",
        "rows": 1917,
        "compact_value_bytes": 31706487
      },
      {
        "key": "instructions",
        "rows": 9468,
        "compact_value_bytes": 11403690
      },
      {
        "key": "note",
        "rows": 896,
        "compact_value_bytes": 10749548
      },
      {
        "key": "prior_context",
        "rows": 321,
        "compact_value_bytes": 4912934
      },
      {
        "key": "result",
        "rows": 7764,
        "compact_value_bytes": 3374320
      },
      {
        "key": "pipeline",
        "rows": 7752,
        "compact_value_bytes": 1280808
      },
      {
        "key": "review_feedback",
        "rows": 981,
        "compact_value_bytes": 961508
      },
      {
        "key": "thread_record",
        "rows": 45,
        "compact_value_bytes": 627281
      },
      {
        "key": "selected_inputs",
        "rows": 218,
        "compact_value_bytes": 358263
      },
      {
        "key": "automation_parent",
        "rows": 1925,
        "compact_value_bytes": 314373
      },
      {
        "key": "mailbox_observation",
        "rows": 1208,
        "compact_value_bytes": 292348
      }
    ],
    "data": [
      {
        "key": "result",
        "rows": 2666,
        "compact_value_bytes": 115223762
      },
      {
        "key": "prompt",
        "rows": 2546,
        "compact_value_bytes": 90529719
      },
      {
        "key": "mailbox_history",
        "rows": 962,
        "compact_value_bytes": 7758488
      },
      {
        "key": "thread_inputs",
        "rows": 104,
        "compact_value_bytes": 4472828
      },
      {
        "key": "packet_override",
        "rows": 27,
        "compact_value_bytes": 4156549
      },
      {
        "key": "credit_commands",
        "rows": 74,
        "compact_value_bytes": 4083923
      },
      {
        "key": "execution_history",
        "rows": 60,
        "compact_value_bytes": 3634131
      },
      {
        "key": "draft_revision_requests",
        "rows": 34,
        "compact_value_bytes": 3326254
      },
      {
        "key": "rate_limit_commands",
        "rows": 79,
        "compact_value_bytes": 3216996
      },
      {
        "key": "credit_recovery",
        "rows": 81,
        "compact_value_bytes": 3008684
      },
      {
        "key": "mathesis_delivery",
        "rows": 290,
        "compact_value_bytes": 2901777
      },
      {
        "key": "repairs",
        "rows": 161,
        "compact_value_bytes": 2175970
      }
    ]
  },
  "terminal_candidate_fields": {
    "rows": 7398,
    "request_data_bytes": 289057929,
    "selected_field_bytes": 266057235,
    "selected_data_fields": [
      "mailbox_history",
      "prior_work",
      "prompt",
      "response_text",
      "result",
      "thread_inputs"
    ]
  },
  "task_bucket_simulations": {
    "64": {
      "base_framed_bytes": 473373971,
      "bucket_quantiles_bytes": {
        "50": 7235962,
        "95": 9964500,
        "99": 31408775,
        "100": 31408775
      },
      "1": {
        "changed_buckets": 29,
        "rewrite_framed_bytes": 210459021
      },
      "24": {
        "changed_buckets": 54,
        "rewrite_framed_bytes": 409096678
      },
      "168": {
        "changed_buckets": 64,
        "rewrite_framed_bytes": 473373971
      }
    },
    "128": {
      "base_framed_bytes": 473373971,
      "bucket_quantiles_bytes": {
        "50": 3186346,
        "95": 6029932,
        "99": 8092423,
        "100": 29012456
      },
      "1": {
        "changed_buckets": 35,
        "rewrite_framed_bytes": 133303677
      },
      "24": {
        "changed_buckets": 73,
        "rewrite_framed_bytes": 297710414
      },
      "168": {
        "changed_buckets": 128,
        "rewrite_framed_bytes": 473373971
      }
    },
    "256": {
      "base_framed_bytes": 473373971,
      "bucket_quantiles_bytes": {
        "50": 1646832,
        "95": 3537410,
        "99": 4947771,
        "100": 27685620
      },
      "1": {
        "changed_buckets": 39,
        "rewrite_framed_bytes": 79814590
      },
      "24": {
        "changed_buckets": 86,
        "rewrite_framed_bytes": 192060685
      },
      "168": {
        "changed_buckets": 256,
        "rewrite_framed_bytes": 473373971
      }
    }
  },
  "base_layout": {
    "task_buckets": 64,
    "global_buckets": 16,
    "global_bucket_quantiles_bytes": {
      "50": 3588253,
      "95": 26755726,
      "99": 26755726,
      "100": 26755726
    },
    "eight_MiB_chunks": 98
  },
  "terminal_timing": [
    7398,
    511
  ],
  "queries": [
    {
      "sql": "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name",
      "parameters": []
    },
    {
      "sql": "SELECT max(updated) FROM tasks",
      "parameters": []
    },
    {
      "sql": "PRAGMA page_size",
      "parameters": []
    },
    {
      "sql": "PRAGMA page_count",
      "parameters": []
    },
    {
      "sql": "PRAGMA freelist_count",
      "parameters": []
    },
    {
      "sql": "SELECT name,count(*),sum(pgsize),sum(payload) FROM dbstat GROUP BY name ORDER BY sum(pgsize) DESC LIMIT 10",
      "parameters": []
    },
    {
      "sql": "SELECT count(*),sum(length(CAST(request AS BLOB))),sum(length(CAST(data AS BLOB))) FROM tasks",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"attempts\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"control_events\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"events\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"input_asset_receipts\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"items\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"pipeline_sources\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"pipeline_state\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"policies\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"research\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"reservations\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"reviews\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"sqlite_sequence\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"task_events\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"task_migrations\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"tasks\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"versions\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM tasks ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(tasks)",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM task_events ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"attempts\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"attempts\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"control_events\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"control_events\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"events\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"events\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"input_asset_receipts\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"input_asset_receipts\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"items\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"items\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"pipeline_sources\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"pipeline_sources\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"pipeline_state\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"pipeline_state\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"policies\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"policies\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"research\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"research\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"reservations\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"reservations\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"reviews\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"reviews\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"sqlite_sequence\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"sqlite_sequence\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"task_migrations\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"task_migrations\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "PRAGMA table_info(\"versions\")",
      "parameters": []
    },
    {
      "sql": "SELECT rowid,* FROM \"versions\" ORDER BY rowid",
      "parameters": []
    },
    {
      "sql": "WITH first_terminal AS (SELECT id,min(at) AS first_at FROM task_events WHERE state IN (?,?,?,?,?,?,?) GROUP BY id) SELECT count(*),sum(t.updated>f.first_at+1) FROM tasks t JOIN first_terminal f ON f.id=t.id WHERE t.state IN (?,?,?,?,?,?,?)",
      "parameters": [
        "answered-by-mail",
        "no-reply",
        "owner-discarded",
        "question-closed",
        "round-complete",
        "superseded",
        "verified",
        "answered-by-mail",
        "no-reply",
        "owner-discarded",
        "question-closed",
        "round-complete",
        "superseded",
        "verified"
      ]
    }
  ]
}
```

## Derived arithmetic used in the design

No additional database queries were used for these calculations.

- File bytes: `140825 × 4096 = 576819200` (576.8192 MB).
- Final free-page bytes: `630 × 4096 = 2580480` (2.58448 MB).
- Final framed task/event bytes: `419264085 + 54109886 = 473373971`.
- Remaining framed tables: `560290338 - 473373971 = 86916367`.
- Final hourly proxy: `3487108 + 22206 = 3509314` (3.509314 MB).
- Uniform four-checkpoints/hour scenario: `3509314 / 4 = 877328.5` bytes/save,
  excluding other tables, headers and index.
- Current-row/event weekly proxy: `62935622 + 5096775 = 68032397` bytes.
- Large `data` values: `115223762 + 90529719 = 205753481` bytes.
- Terminal candidate fraction: `266057235 / 289057929`, approximately 92.04%;
  none of that fraction is proven immutable by a single snapshot.
- One week at four ticks/hour: `7 × 24 × 4 = 672` checkpoints.
- Whole-file uploads in that scenario: `576819200 × 672 = 387622502400` bytes.
- Count-triggered compaction scenario: `672 / 32 = 21`;
  `560290338 × 21 = 11766097098` bytes, or 17.509073 MB/save amortized.
  The byte trigger, repeated writes, other tables and forced-save frequency can
  change this; it is not a measured weekly transfer total.
- Ordinary delta/index uploads without collection: `672 × 2 = 1344` assets,
  before bases or compaction.
- With mandatory collection and maximal disjoint retained roots/staging:
  `3 × (128 + 32 + 1) + (128 + 1) + 39 = 651` total assets.
  Actual non-ledger inventory must be recounted, with 200 slots reserved.
- Tick arithmetic: `592 - 10 - 28 = 554`, still 14 seconds over a 540-second
  budget even if those two measured phases vanished entirely.

The save latency, restore latency, total tick duration, provider asset limit,
existing asset count and free-disk constraint are supplied observations. This
read-only investigation did not independently benchmark them.
