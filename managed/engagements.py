"""Mechanical file/JSON adapter for Rust's citation and collaboration policy."""
from datetime import date, datetime, timezone
import json
from pathlib import Path
import subprocess
import time

from .location import DATA_ROOT
from .note_chain import call_native
from .queue import GateError, require

TABLES = ('citations', 'collaborations')
SCHEMA = 'outreach.engagements.v1'


def load(root=DATA_ROOT):
    tables = {}
    for name in ('contacts', *TABLES):
        path = Path(root) / 'tables' / (name + '.json')
        if path.exists():
            tables[name] = json.loads(path.read_text())
    return tables


def clock(now=None):
    if now is None:
        return time.time()
    if isinstance(now, datetime):
        return now.replace(tzinfo=timezone.utc).timestamp() if now.tzinfo is None else now.timestamp()
    if isinstance(now, date):
        return datetime.combine(now, datetime.min.time(), tzinfo=timezone.utc).timestamp()
    return now


def native(operation, *, tables=None, now=None, **fields):
    try:
        response = call_native({'schema': SCHEMA, 'operation': operation,
                                'tables': tables if tables is not None else {},
                                'now': clock(now), **fields},
                               program='outreach-creation-recovery', label='Engagements',
                               input_bound=32 * 1024 * 1024)
    except subprocess.CalledProcessError as error:
        raise GateError('Engagement validation failed: ' + (error.stderr or '').strip()) from error
    require(isinstance(response, dict) and response.get('schema') == SCHEMA and 'value' in response,
            'Invalid engagement response')
    return response['value']


def validate(root=DATA_ROOT):
    tables = load(root)
    return native('validate', tables=tables, now=0) if any(name in tables for name in TABLES) else dict.fromkeys(TABLES, 0)


def urgency(row, now):
    """Pure, deterministic sortable key computed by the Rust policy."""
    return tuple(native('urgency', row=row, now=now))


def keys(rows, root=DATA_ROOT, now=None):
    tables = load(root)
    # Old data roots and empty registers preserve every existing queue position.
    if not any(name in tables for name in TABLES):
        return {}
    tasks = [_scope(row) for row in rows]
    return {key: tuple(value) for key, value in native('keys', tables=tables, tasks=tasks, now=now).items()}


def _scope(row):
    """Only owning identity and exchange identifiers cross the scheduling port."""
    from .thread_staging import effective_inputs
    task = {key: row.get(key) for key in ('id', 'kind', 'owner')}
    if row['kind'] != 'reply':
        return task
    inputs = effective_inputs(row)
    projected = {key: inputs[key] for key in ('thread_id', 'conversation_id', 'conversationId') if key in inputs}
    projected['thread'] = {'conversationId': (inputs.get('thread') or {}).get('conversationId')}
    data = row.get('data') or {}
    resolved = ((data.get('resolved_thread') or {}).get('thread') or {})
    packet = (data.get('result') or {}).get('packet') or {}
    task.update(request={'inputs': projected}, data={
        'resolved_thread': {'thread': {key: resolved[key] for key in ('conversationId',) if key in resolved}},
        'result': {'packet': {key: packet[key] for key in ('conversationId', 'thread_id') if key in packet}}})
    return task


def annotate(rows, root=DATA_ROOT, now=None):
    priorities = keys(rows, root, now)
    return [{**row, 'engagement_urgency': priorities[row['id']]} if row['id'] in priorities else row
            for row in rows]


def ordered(rows, root=DATA_ROOT, now=None):
    rows = list(rows)
    priorities = keys(rows, root, now)
    return sorted(rows, key=lambda row: priorities.get(row['id'], (2, 0, 2**63-1, 2**63-1)))


def holding_order(entries, root=DATA_ROOT, now=None):
    """Translate holding metadata into the task-owner/scope scheduling projection."""
    entries = list(entries)
    tasks = [{'id': entry['entry_id'], 'kind': 'reply', 'owner': entry.get('owner'),
              'request': {'inputs': {'thread_id': entry['conversation']}}, 'data': {}}
             for entry in entries]
    by_id = {entry['entry_id']: entry for entry in entries}
    return [by_id[row['id']] for row in ordered(tasks, root, now)]


def reorder_queued(rows):
    if not any('engagement_urgency' in row for row in rows):
        return rows
    tasks = [{key: row[key] for key in ('id', 'kind', 'state', 'engagement_urgency') if key in row}
             for row in rows]
    for task, row in zip(tasks, rows):
        inputs = (row.get('request') or {}).get('inputs') or {}
        task['request'] = {'inputs': {key: bool(inputs.get(key)) for key in ('automation_parent', 'owner_ids')}}
    order = native('queued-order', tasks=tasks, now=0)
    by_id = {row['id']: row for row in rows}
    require(len(order) == len(rows) and set(order) == set(by_id), 'Invalid queued engagement ordering')
    return [by_id[key] for key in order]


def health(root=DATA_ROOT, now=None):
    tables = load(root)
    return native('health', tables=tables, now=now) if any(name in tables for name in TABLES) else {
        'counts': dict.fromkeys(TABLES, 0), 'items': []}


def views(root=DATA_ROOT, now=None):
    return native('views', tables=load(root), now=now)


def patch(changes, root=DATA_ROOT, apply=False, *, source_refs=None):
    """Validate the entire evidence-bearing upsert before branch-aware persistence."""
    from .registry import write
    original = load(root)
    source = {'source_refs': source_refs} if source_refs is not None else {}
    tables = native('patch', tables=original, patch=changes, **source)
    if apply:
        for name in TABLES:
            if name in changes and original.get(name) != tables[name]:
                write(root, name, tables[name])
    return {name: len(tables[name][name]) for name in TABLES if name in changes}
