#!/usr/bin/env python3
"""Synthetic candidate and projected-field parity against live legacy branches."""
from collections import Counter
from pathlib import Path
import sys

ENGINE = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ENGINE))
sys.path.insert(0, str(ENGINE / 'managed/tests'))

from managed import automation, automation_order
from managed.note_chain import call_native
from automation_fixtures import matrix_rows
from test_automation_order import old_branch


def run():
    rows = list(matrix_rows())
    rounds = list(automation.submission_rounds())
    comparisons = 0
    candidates = {}
    for limit in range(1, 11):
        expected = [row for row in rows if old_branch(row, limit)]
        branches = Counter(old_branch(row, limit) for row in expected)
        assert len(branches) == 5, 'Missing synthetic automation branch'
        candidates[limit] = len(expected)
        for previous in ([], [row['id'] for row in reversed(rows)],
                         ['obsolete-row', *[row['id'] for row in rows[::3]]]):
            positions = {key: i for i, key in enumerate(previous)}
            rotation = sorted(expected, key=lambda row: positions.get(row['id'], len(positions)))

            def priority(row):
                branch = old_branch(row, limit)
                return (0 if branch == 'revision' and row['kind'] in automation.MAIL
                        else 1 if branch == 'guard' else 2)

            for fair_turn in (False, True):
                reserved = rotation[0]['id'] if fair_turn and rotation else None
                order = sorted(rotation, key=lambda row: (row['id'] != reserved, priority(row)))
                reference = {
                    'schema': automation_order.SCHEMA, 'turn_key': automation_order.TURN_KEY,
                    'order': [row['id'] for row in order], 'rotation': [row['id'] for row in rotation],
                    'fair_after': {row['id']: row['id'] != reserved and priority(row) < 2 and len(rotation) > 1
                                   for row in rotation}}
                for fields in (rows, [automation_order.project(row) for row in rows]):
                    actual = call_native({
                        'schema': automation_order.SCHEMA, 'rows': fields, 'rounds': rounds,
                        'max_revisions': limit, 'previous': previous, 'fair_turn': fair_turn},
                        program='outreach-creation-recovery', label='Automation ordering',
                        input_bound=automation_order.MAX_JSON)
                    assert actual == reference, f'Synthetic automation ordering parity differs at limit {limit}'
                    comparisons += 1
    print(f'Automation ordering parity: {len(rows)} synthetic state/kind/boundary rows, '
          f'candidate counts by review limit {candidates}, five branches; '
          f'{comparisons} raw/projected/rotation/turn comparisons, all equal')
    from engagements import run as register_parity
    register_parity()


if __name__ == '__main__':
    run()
