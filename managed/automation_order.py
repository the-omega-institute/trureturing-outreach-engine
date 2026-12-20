"""Mechanical field/ledger adapter for Rust's automation candidate policy.

Only projected scheduling fields cross the native boundary. The original rows
and the legacy branch bodies retain all requests, results and mutation authority.
"""
from contextlib import contextmanager
import json
import subprocess

from .note_chain import call_native
from .queue import GateError, canonical, require
from .tick import units

SCHEMA = 'outreach.automation-order.v1'
TURN_KEY = 'automation-fair-turn'
MAX_JSON = 32 * 1024 * 1024
INPUT_KEYS = ('note_round', 'submission_round', 'guard_continuations', 'review_revisions')


# This describes fields, not eligibility. Preserve nullable container shapes:
# branches often short-circuit before inspecting historical/absent payloads.
_FIELDS = {
    'id': None, 'kind': None, 'state': None, 'engagement_urgency': None,
    'request': {'inputs': dict.fromkeys(INPUT_KEYS)},
    'data': {
        **dict.fromkeys(('submission_review_requested', 'continuation_id', 'response_id', 'agent_id')),
        'thread_inputs': dict.fromkeys(INPUT_KEYS),
        'review': {'verdict': None, 'operator_reopen': 'truth'},
        'result': {
            'outcome': None, 'formalization_gaps': 'presence',
            'value_assessment': {'verdict': None},
            'routing': {'independent_submission': 'truth'},
        },
        'runtime_guard': {
            'response_id': None,
            'controls': [{'kind': None, 'status': None,
                          'receipt': {'control': {'receipt': {'agent_id': None}}}}],
        },
    },
}


def _fields(value, fields):
    if isinstance(fields, dict):
        if not isinstance(value, dict):
            return value
        return {key: _fields(value[key], shape) for key, shape in fields.items() if key in value}
    if isinstance(fields, list):
        return [_fields(item, fields[0]) for item in value] if isinstance(value, list) else value
    if fields == 'presence':
        return None
    if fields == 'truth':
        return bool(value)
    return value


def project(row):
    return _fields(row, _FIELDS)


def plan(ledger, rows, rounds, max_revisions):
    tick = getattr(ledger, 'tick', None)
    saved = ledger.tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',
                                    (TURN_KEY,)).fetchone()
    request = {
        'schema': SCHEMA, 'rows': [project(row) for row in rows], 'rounds': list(rounds),
        'max_revisions': max_revisions,
        'previous': tick.previous.get('automation', []) if tick else [],
        'fair_turn': json.loads(saved[0]) if saved else False,
    }
    try:
        response = call_native(request, program='outreach-creation-recovery',
                               label='Automation ordering', input_bound=MAX_JSON)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired,
            json.JSONDecodeError, FileNotFoundError) as error:
        stderr = getattr(error, 'stderr', None) or ''
        if isinstance(stderr, bytes):
            stderr = stderr.decode('utf-8', errors='replace')
        raise GateError(f'Automation ordering helper failed ({type(error).__name__}): '
                        f'{error}; stderr: {stderr.strip() or "(empty)"}') from error
    ids = {row['id'] for row in rows}
    require(isinstance(response, dict) and response.get('schema') == SCHEMA
            and response.get('turn_key') == TURN_KEY, 'Invalid automation ordering response')
    order, rotation, turns = (response.get(key) for key in ('order', 'rotation', 'fair_after'))
    require(isinstance(order, list) and isinstance(rotation, list) and isinstance(turns, dict)
            and all(isinstance(key, str) for key in [*order, *rotation])
            and len(order) == len(set(order)) and len(rotation) == len(set(rotation))
            and set(order) == set(rotation) == set(turns)
            and all(type(turn) is bool for turn in turns.values()),
            'Invalid automation candidate order')
    require(set(order) <= ids, 'Unknown automation candidate IDs')
    return response


@contextmanager
def ordered(ledger, rows, rounds, max_revisions):
    schedule = plan(ledger, rows, rounds, max_revisions)
    by_id = {row['id']: row for row in rows}
    completed = set()
    last = None
    admitted = units(ledger, 'automation', [by_id[key] for key in schedule['order']],
                     preserve_order=True)

    def iterate():
        nonlocal last
        for row in admitted:
            yield row
            # A budget break occurs before the branch and must retain this row.
            completed.add(row['id'])
            last = row['id']

    iterator = iterate()
    try:
        yield iterator
    finally:
        iterator.close()
        admitted.close()
        tick = getattr(ledger, 'tick', None)
        if tick:
            # Includes unvisited rows after the creation-budget break. Keeping
            # rotation separate also prevents new urgent arrivals jumping ahead
            # of old work on every subsequent fairness turn.
            tick.pending['automation'] = [key for key in schedule['rotation'] if key not in completed]
        if last is not None:
            ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                    (TURN_KEY, canonical(schedule['fair_after'][last])))
