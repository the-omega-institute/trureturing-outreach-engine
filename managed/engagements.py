"""Mechanical file/JSON adapter for Rust's citation and collaboration policy."""
from datetime import date, datetime, timezone
import json
import re
from pathlib import Path
import subprocess
import time

from .location import DATA_ROOT
from .note_chain import call_native
from .queue import GateError, require

TABLES = ('citations', 'collaborations')
SCHEMA = 'outreach.engagements.v1'
ERROR = 'Engagement registers unavailable'


def present(root=DATA_ROOT):
    return any((Path(root) / 'tables' / (name + '.json')).exists() for name in TABLES)


def load(root=DATA_ROOT):
    tables = {}
    for name in ('contacts', 'refusals', *TABLES):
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
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired,
            json.JSONDecodeError, OSError) as error:
        # Never relay helper stderr, paths or correspondence into public output.
        raise GateError(f'Engagement helper failed ({type(error).__name__})') from error
    require(isinstance(response, dict) and response.get('schema') == SCHEMA and 'value' in response,
            'Invalid engagement response')
    return response['value']


def validate(root=DATA_ROOT):
    from .engagement_views import validate as validate_tables
    tables = load(root)
    return validate_tables(tables)


def urgency(row, now):
    """Pure, deterministic sortable key computed by the Rust policy."""
    return tuple(native('urgency', row=row, now=now))


def keys(rows, root=DATA_ROOT, now=None):
    try:
        rows = list(rows)
        if not present(root):
            return {}
        tables = load(root)
        tasks = [_scope(row) for row in rows]
        values = native('keys', tables=tables, tasks=tasks, now=now)
        require(isinstance(values, dict) and set(values) == {row['id'] for row in rows},
                'Invalid engagement keys')
        require(all(isinstance(value, list) and len(value) == 4
                    and all(type(v) is int for v in value) for value in values.values()),
                'Invalid engagement key')
        return {key: tuple(value) for key, value in values.items()}
    except Exception:
        # Optional ordering hints cannot stop a coordinator phase. Strict
        # validation belongs to maintenance/check; health reports one safe fault.
        return {}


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
    rows = [{key: value for key, value in row.items() if key != 'engagement_urgency'} for row in rows]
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


def reorder_queued(rows, deferred=None):
    if not any('engagement_urgency' in row for row in rows):
        return rows
    tasks = [{key: row[key] for key in ('id', 'kind', 'state', 'engagement_urgency') if key in row}
             for row in rows]
    for task, row in zip(tasks, rows):
        inputs = (row.get('request') or {}).get('inputs') or {}
        task['request'] = {'inputs': {key: bool(inputs.get(key)) for key in ('automation_parent', 'owner_ids')}}
    by_id = {row['id']: row for row in rows}
    try:
        order = native('queued-order', tasks=tasks, deferred=deferred or {}, now=0)
        require(len(order) == len(rows) and set(order) == set(by_id), 'Invalid queued engagement ordering')
        return [by_id[key] for key in order]
    except Exception:
        return rows


def health(root=DATA_ROOT, now=None):
    empty = {'counts': dict.fromkeys(TABLES, 0), 'items': []}
    try:
        if not present(root):
            return empty
        result = native('health', tables=load(root), now=now)
        require(isinstance(result, dict) and set(result) == {'counts', 'items'}
                and isinstance(result.get('counts'), dict)
                and set(result['counts']) == set(TABLES)
                and all(type(v) is int and v >= 0 for v in result['counts'].values())
                and isinstance(result.get('items'), list)
                and all(isinstance(row, dict) and set(row) == {'table', 'id'} and row.get('table') in TABLES
                        and isinstance(row.get('id'), str) and re.fullmatch(r'row-[0-9a-f]{12}', row['id'])
                        for row in result['items']), 'Invalid engagement health')
        return result
    except Exception:
        return {**empty, 'error': ERROR, 'error_count': 1}


def health_fields(root=DATA_ROOT, now=None):
    """Preserve legacy fixed output shapes until a register is deployed."""
    result = health(root, now)
    if result.get('error'):
        return {'overdue_engagements': result}
    try:
        return {'overdue_engagements': result} if present(root) else {}
    except Exception:
        return {'overdue_engagements': {'counts': dict.fromkeys(TABLES, 0), 'items': [],
                                       'error': ERROR, 'error_count': 1}}


def views(root=DATA_ROOT, now=None):
    from .engagement_views import views as render_tables
    return render_tables(load(root))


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
