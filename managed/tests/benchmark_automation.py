#!/usr/bin/env python3
"""Reproducible aggregate-only timings; uses temporary synthetic SQLite ledgers.

Run: python3.12 managed/tests/benchmark_automation.py --repeats 5
Use --seconds 0 to measure an already exhausted slice and its deferrals.
Native release helpers must have been built as for the managed test suite.
"""
import argparse
from collections import defaultdict
from contextlib import ExitStack, redirect_stderr
import io
import json
from pathlib import Path
import statistics
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from managed import automation, automation_order, note_revisions
from managed.tasks import Tasks
from managed.tick import Tick
from automation_fixtures import completed, row, seed
from test_automation_order import full_plan


def synthetic_rows():
    for i in range(10_000):
        name = f'synthetic-timing-{i}'
        kind, state, data = 'research', 'queued', {}
        if i < 6000:
            kind, state, data = 'reply', 'verified', completed(name)
        elif i < 8000:
            kind, state, data = 'shortnote', 'verified', completed(name)
        elif i < 9000:
            kind = 'mathesis'
        elif i >= 9968 and i < 9998:
            kind, state, data = 'reply', 'awaiting-user', completed(name)
        elif i >= 9998:
            kind, state, data = 'reply', 'bounced', completed(name)
        yield row(name, kind, state, data=data)


def measure(unfiltered, rows, root, index, seconds=60):
    tasks = Tasks(root / f'bench-{index}.sqlite3', clock=lambda: 100.)
    try:
        seed(tasks, rows)
        ledger = SimpleNamespace(tasks=tasks, save=Mock())
        tick = Tick(seconds); tick.bind(ledger)
        tick.previous['automation'] = [r['id'] for r in rows]
        elapsed = defaultdict(float)
        counts = defaultdict(int)

        def timed(name, function):
            def call(*args, **kwargs):
                started = time.perf_counter()
                try:
                    return function(*args, **kwargs)
                finally:
                    elapsed[name] += time.perf_counter() - started
                    counts[name] += 1
            return call

        native_units = automation_order.units

        def units(*args, **kwargs):
            elapsed['before_loop'] = time.perf_counter() - started
            for item in native_units(*args, **kwargs):
                category = 'actionable_branch_bodies' if item['state'] == 'bounced' else 'noop_branch_bodies'
                branch_started = time.perf_counter()
                yield item
                duration = time.perf_counter() - branch_started
                elapsed['branch_bodies'] += duration
                elapsed[category] += duration
                counts['branch_bodies'] += 1
                counts[category] += 1

        with ExitStack() as stack:
            if unfiltered:
                stack.enter_context(patch.object(automation_order, 'plan', side_effect=full_plan))
            stack.enter_context(patch.object(automation_order, 'units', side_effect=units))
            for target, attr, name in [
                    (note_revisions.Revisions, '__init__', 'revisions_setup'),
                    (note_revisions, 'stage', 'note_revisions.stage'),
                    (automation, 'close_user_questions', 'close_user_questions'),
                    (note_revisions, 'hold_stale', 'hold_stale'),
                    (automation_order, 'plan', 'selection_and_order')]:
                # Capture the selected implementation before installing timing.
                function = getattr(target, attr)
                stack.enter_context(patch.object(target, attr, new=timed(name, function)))
            stack.enter_context(patch.object(tasks, 'all', new=timed('tasks.all', tasks.all)))
            # Same immutable request shape in both runs, with no policy/git I/O.
            def request(kind, identity, owner, inputs, revision):
                from managed.queue import digest
                return {**row(kind + '-' + digest(identity)[:32], kind)['request'],
                        'owner': owner, 'inputs': inputs, 'source_revision': revision}
            stack.enter_context(patch('managed.pipeline.request', side_effect=request))
            started = time.perf_counter()
            with redirect_stderr(io.StringIO()):
                automation.reconcile(ledger, {'paused': False, 'automation': {
                    'enabled': True, 'max_new_tasks_per_tick': 4}}, root, revision='b' * 40)
            elapsed['total'] = time.perf_counter() - started
        return {'seconds': dict(elapsed), 'calls': dict(counts),
                'automation_units': counts.get('branch_bodies', 0),
                'automation_deferred': len(tick.pending.get('automation', [])),
                'all_tick_units': tick.count,
                'created': tasks.db.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] - len(rows)}
    finally:
        tasks.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repeats', type=int, default=5)
    parser.add_argument('--seconds', type=float, default=60)
    args = parser.parse_args()
    assert args.repeats > 0 and args.seconds >= 0
    rows = list(synthetic_rows())
    with tempfile.TemporaryDirectory(prefix='automation-timing-') as folder:
        root = Path(folder)
        (root / 'tables').mkdir()
        (root / 'tables/contacts.json').write_text('{"contacts": []}')
        (root / 'tables/refusals.json').write_text('{"refusals": []}')
        result = {'rows': len(rows), 'repeats': args.repeats, 'slice_seconds': args.seconds, 'modes': {}}
        for unfiltered, mode in [(True, 'old_all_rows'), (False, 'filtered_prioritized')]:
            samples = [measure(unfiltered, rows, root, f'{mode}-{i}', args.seconds)
                       for i in range(args.repeats)]
            result['modes'][mode] = {
                'median_seconds': {key: round(statistics.median(s['seconds'].get(key, 0) for s in samples), 6)
                                   for key in samples[0]['seconds']},
                'calls': samples[0]['calls'],
                'automation_units': samples[0]['automation_units'],
                'automation_deferred': samples[0]['automation_deferred'],
                'all_tick_units': samples[0]['all_tick_units'], 'created': samples[0]['created'],
                'total_seconds_range': [round(min(s['seconds']['total'] for s in samples), 6),
                                        round(max(s['seconds']['total'] for s in samples), 6)]}
        print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == '__main__':
    main()
