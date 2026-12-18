"""Project ledger evidence for the native source-note planner. No provider reads."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

from .note_chain import call_native
from .queue import canonical, require
from .tasks import CORRESPONDENCE_KINDS, WORKFLOW_CHANGED


def _data(data):
    # Preserve key presence even for null intents. No private bodies cross the port.
    fields = dict.fromkeys(data)
    for key in ('continuation_id', 'execution_restart'):
        if key in data:
            fields[key] = data[key]
    if data.get('reason') == WORKFLOW_CHANGED:
        fields['reason'] = WORKFLOW_CHANGED
    return fields


def _row(row):
    inputs = row['request']['inputs']
    fields = {k: inputs[k] for k in ('pipeline', 'note_round') if k in inputs}
    fields.update({k: None for k in ('automation_parent', 'note_sources',
                                    'sent_revision_result_id', 'previous_result') if k in inputs})
    return {**{k: row[k] for k in ('id', 'kind', 'state', 'revision')},
            'request': {'inputs': fields}, 'data': _data(row['data'])}


def plan(db, rows, sources, covered):
    rows = [_row(r) for r in rows if r['kind'] == 'shortnote'
            or r['data'].get('reason') == WORKFLOW_CHANGED or 'continuation_id' in r['data']]
    inspect = [r['id'] for r in rows if r['state'] in ('queued', 'held') and r['revision'] > 1]
    events = db.execute("""SELECT id,state,data FROM task_events
        WHERE id IN (SELECT value FROM json_each(?))""", (canonical(inspect),)) if inspect else ()
    items = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='items'").fetchone()
    return call_native({
        'schema': 'outreach.source-notes.v1',
        'tasks': rows,
        'events': [{'id': task, 'state': state, 'data': _data(json.loads(data))}
                   for task, state, data in events],
        'sources': [{k: r[k] for k in ('result_id', 'identity', 'task_id')} for r in sources],
        'items': [dict(r) for r in db.execute('SELECT id FROM items')] if items else [],
        'covered': {rid: [r['id'] for r in notes] for rid, notes in covered.items()},
    }, program='outreach-creation-recovery', label='Source notes')


def workflow_holds(db, rows):
    if not any(r['state'] == 'held' and r['data'].get('reason') == WORKFLOW_CHANGED for r in rows):
        return set()
    relevant = [r for r in rows if 'continuation_id' in r['data']
                or (r['state'] == 'held' and r['data'].get('reason') == WORKFLOW_CHANGED)]
    sources = db.execute('SELECT result_id,identity,task_id FROM pipeline_sources')
    return set(plan(db, relevant, sources, {})['workflow_holds'])


def resumable(db, row):
    """Recheck the single candidate inside the writer's transaction."""
    if row['kind'] not in CORRESPONDENCE_KINDS and db.execute(
            "SELECT 1 FROM tasks WHERE json_extract(data,'$.continuation_id')=? LIMIT 1",
            (row['id'],)).fetchone():
        return False
    return row['id'] in workflow_holds(db, [row])


def apply(ledger, record, repair, request=None):
    tasks = ledger.tasks
    with tasks.tx():
        if request is not None:
            tasks._add(request)
        successor = tasks.get(request['id'] if request is not None else repair['successor'])
        require(successor['kind'] == 'shortnote' and successor['state'] != 'superseded',
                'Invalid source successor')
        if not repair or not repair['covered']:
            link = successor['request']['inputs']['pipeline']
            require(link['scenario'] == 3 and link['result_id'] == record['result_id']
                    and link['source_identity'] == record['identity'], 'Wrong source successor')
        for edit in repair['retire'] if repair else ():
            old = tasks.get(edit['id'])
            require(old['id'] != successor['id'] and old['state'] in {'queued', 'held'}
                    and old['request']['inputs']['pipeline']['result_id'] == record['result_id'],
                    'Invalid source predecessor')
            data = {**old['data'], 'successor': successor['id'], 'reason': repair['reason']}
            if repair['covered']:
                data['covering_note_task_id'] = successor['id']
            tasks._update(old['id'], edit['revision'], 'superseded', data)
        updated = tasks.db.execute("""UPDATE pipeline_sources SET task_id=?
            WHERE result_id=? AND identity=? AND task_id IS ?""",
            (successor['id'], record['result_id'], record['identity'], record['task_id']))
        require(updated.rowcount == 1, 'Stale source writer')
    ledger.save()


def dry_run(path):
    from .pipeline import note_coverage
    # Match outreach-ledger's snapshot contract. Tasks.__init__ would create
    # schema and compact events, while immutable SQLite ignores journal files.
    path = path.resolve(strict=True)
    require(not any(path.with_name(path.name + suffix).exists() for suffix in ('-wal', '-journal')),
            'Expected a standalone ledger snapshot')
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        rows = [{**dict(r), 'request': json.loads(r['request']), 'data': json.loads(r['data'])}
                for r in db.execute("""SELECT id,kind,state,revision,request,data FROM tasks
                    WHERE kind='shortnote' OR json_extract(data,'$.reason')=?
                    OR json_type(data,'$.continuation_id') IS NOT NULL ORDER BY rowid""", (WORKFLOW_CHANGED,))]
        sources = db.execute('SELECT result_id,identity,task_id FROM pipeline_sources').fetchall()
        counts = plan(db, rows, sources, note_coverage(rows, SimpleNamespace(db=db)))['counts']
    require(set(counts) == {'supersede_queued', 'supersede_held', 'protected_notes', 'stage_current',
                            'relink_current', 'workflow_changed_eligible', 'workflow_changed_superseded',
                            'workflow_changed_retained'}
            and all(type(n) is int and n >= 0 for n in counts.values()), 'Invalid source counts')
    return counts


def command(argv):
    """Local inspection runs outside hosted logging, config and Release setup."""
    parser = argparse.ArgumentParser(prog='managed.control source-reconciliation',
                                     description='Count proposed source and workflow repairs offline.')
    parser.add_argument('--dry-run', action='store_true', required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        counts = dry_run(args.ledger)
    except (OSError, sqlite3.Error, subprocess.SubprocessError, KeyError, TypeError, ValueError):
        print('Source reconciliation unavailable. Check the snapshot and release helper.', file=sys.stderr)
        return 1
    print(canonical(counts))
