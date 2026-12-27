"""Compare local operator reads with the former full-ledger selection."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from managed import control, local_run
from managed.queue import GateError, canonical, digest
from managed.tasks import KINDS, Tasks
from test_tasks import Releases


class LocalSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.remote = Releases()
        self.ledger = control.Ledger(self.remote, self.root)
        self.tasks = self.ledger.tasks
        self.addCleanup(self.tasks.close)
        with self.tasks.tx():
            self.add('z-reply', 'reply', at=3, data={'queue_order': 1})
            self.add('a-first', 'firstcontact', at=None, updated=3)
            self.add('restart', 'research', 'credit-wait', at=2,
                     data={'prompt': 'cached', 'execution_restart': 'retry'})
            self.add('math', 'mathesis', at=6)
            self.add('submit', 'submission', at=5)
            self.add('uplift', 'shortnote', at=1, note_round='uplift')
            self.add('round', 'shortnote', at=4)
            self.add('draft', 'shortnote', at=1, note_round='draft')
            self.add('other', 'daily', at=2)
            self.add('legacy', 'shortnote', legacy=True)
            self.add('intent', 'reply', data={'create_key': None})
            self.add('started', 'shortnote', 'credit-wait',
                     data={'prompt': 'cached', 'execution_restart': 'retry'})
            self.add('parent', 'reply', 'revising', data={'continuation_id': 'middle'})
            self.add('middle', 'reply', 'revising', data={'continuation_id': 'z-reply'})
            self.add('missing', 'reply', 'revising', data={'continuation_id': 'absent'})
            self.add('cycle', 'reply', 'revising', data={'continuation_id': 'cycle'})
            self.add('G', 'reply', 'revising', data={'continuation_id': 'H'})
            self.add('H', 'reply', 'revising', data={'continuation_id': 'G'})
            recovery = {'suggested_exit': 'local-codex'}
            self.add('failed-note', 'shortnote', 'failed', at=1, data={'recovery': recovery})
            self.add('failed-reply', 'reply', 'failed', at=8, data={
                'recovery': recovery, 'agent_id': 'fixture', 'cleanup': {'stopped': True}})
            self.add('live', 'reply', 'failed', at=5, data={'recovery': recovery, 'agent_id': 'fixture'})
            self.add('rewrite', 'research', 'failed', data={'recovery': {'suggested_exit': 'rewrite-task'}})
            kinds = sorted(KINDS)
            states = ('held', 'superseded', 'running', 'awaiting-review', 'approved', 'verified')
            for i in range(1200):
                self.add(f'history-{i}', kinds[i % len(kinds)], states[i % len(states)],
                         data={'result': {'padding': 'x' * 1024}})

        self.ledger.run_id = 'committed'
        self.ledger.save(force=True)
        self.enterContext(patch.object(control, 'Releases', return_value=self.remote))
        self.enterContext(patch.object(control, 'load_config', return_value={}))
        self.enterContext(patch.object(control, 'current_policy_revision', return_value='b' * 40))
        # Only the reference path can use full task rows and all event times.
        self.rows = self.tasks.all()
        self.created = dict(self.tasks.db.execute('SELECT id, MIN(at) FROM task_events GROUP BY id'))
        self.enterContext(patch.object(Tasks, 'all', side_effect=AssertionError('full task read')))
        self.payloads = []
        self.fail_binding_read = False
        original = control.Ledger

        def observe(cursor, values):
            row = sqlite3.Row(cursor, values)
            columns = set(row.keys())
            if 'request' in columns or {'id', 'data'} <= columns:
                self.payloads.append(row['id'])
            elif self.fail_binding_read and 'request_hash' in columns:
                self.fail_binding_read = False
                raise sqlite3.OperationalError('Synthetic binding read failure')
            return row

        def restore(*args, **kwargs):
            ledger = original(*args, **kwargs)
            ledger.tasks.db.row_factory = observe
            return ledger

        self.enterContext(patch.object(control, 'Ledger', side_effect=restore))

    def add(self, key, kind, state='queued', *, at=10, updated=100, data=None, legacy=False, **inputs):
        request = dict(schema_version=1, id=key, kind=kind, owner='fixture', inputs=inputs,
                       source_revision='a' * 40, workflow_hash='c' * 64)
        if not legacy:
            request['policy_revision'] = 'b' * 40
        self.tasks.db.execute('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?,?)',
                              (key, canonical(request), digest(request), 'fixture', kind, state,
                               2, canonical(data or {}), updated))
        if at is not None:
            self.tasks.db.executemany('INSERT INTO task_events(id,state,revision,at,data) VALUES(?,?,?,?,?)',
                                      [(key, 'queued', 1, at, '{}'), (key, state, 2, updated, '{}')])

    def pool_steps(self, kinds, count=1):
        args = SimpleNamespace(workspace=self.root, min_parallel=1, max_parallel=2, min_free_percent=35)
        with patch.object(local_run, 'subprocess') as process, redirect_stdout(io.StringIO()):
            scheduler = process.Popen.return_value.__enter__.return_value
            scheduler.stdout = io.StringIO('"snapshot"\n{"status":{},"start":[]}\n' * count)
            scheduler.stdin = io.StringIO()
            scheduler.wait.return_value = 0
            process.run.return_value = SimpleNamespace(returncode=0, stdout='[]')
            local_run.pool_adapter(args, kinds, self.remote, {'remote': {'cancel': str(self.root / 'cancel')}})
        return [json.loads(line) for line in scheduler.stdin.getvalue().splitlines()[1:]]

    def test_pool_sends_ordered_candidates_and_every_recovery_binding(self):
        kinds = {'reply', 'research', 'shortnote', 'mathesis'}
        expected = local_run.selection(self.rows, kinds, self.created, tasks=self.tasks)
        snapshot, = self.pool_steps(kinds)
        self.assertTrue(snapshot['snapshot_ok'])
        self.assertEqual(snapshot['ordered'], [{'id': r['id'], 'revision': r['revision']} for r in expected])
        self.assertEqual(snapshot['current'], {r['id']: {'task_revision': r['revision'],
                                                        'request_hash': r['request_hash']} for r in self.rows})
        self.assertCountEqual(self.payloads, [r['id'] for r in self.rows
                              if r['state'] in ('queued', 'credit-wait') and r['kind'] in kinds])

    def test_failed_binding_read_exposes_no_partial_selection_and_next_poll_recovers(self):
        self.fail_binding_read = True
        failed, recovered = self.pool_steps({'research'}, count=2)
        self.assertIs(failed['snapshot_ok'], False)
        self.assertEqual(failed['ordered'], [])
        self.assertEqual(failed['current'], {})
        self.assertTrue(recovered['snapshot_ok'])
        self.assertEqual(recovered['ordered'], [{'id': 'restart', 'revision': 2}])
        self.assertEqual(len(recovered['current']), len(self.rows))

    def test_in_states_rejects_string_filters(self):
        for states, kinds in [('queued', None), (('queued',), 'reply')]:
            self.assertRaises(GateError, self.tasks.in_states, states, kinds=kinds)

    def test_list_and_failed_local_match_full_ledger_with_and_without_kinds(self):
        for failed in (False, True):
            for kinds in (None, {'reply', 'shortnote'}):
                with self.subTest(failed=failed, kinds=kinds):
                    self.payloads.clear()
                    args = ['list'] + (['--failed-local'] if failed else [])
                    if kinds:
                        args += ['--kinds', ','.join(sorted(kinds))]
                    with redirect_stdout(io.StringIO()) as output:
                        local_run.main(args)
                    actual = [line.split('\t')[0] for line in output.getvalue().splitlines()]
                    expected = (local_run.failed_local_selection(self.rows, kinds, self.created) if failed else
                                local_run.selection(self.rows, kinds, self.created, tasks=self.tasks))
                    self.assertEqual(actual, [r['id'] for r in expected])
                    states = ('failed',) if failed else ('queued', 'credit-wait')
                    self.assertCountEqual(self.payloads, [r['id'] for r in self.rows
                                          if r['state'] in states and (kinds is None or r['kind'] in kinds)])
                    if kinds is None:
                        self.assertEqual(actual, ['live', 'failed-reply', 'failed-note'] if failed else [
                            'restart', 'a-first', 'z-reply', 'submit', 'math', 'uplift', 'round', 'draft', 'other'])

    def run_ids(self, ids, takeover=False):
        args = ['run', '--workspace', str(self.root)] + (['--takeover'] if takeover else [])
        for key in ids:
            args += ['--task', key]
        with patch.object(local_run, 'prepare', side_effect=lambda row, *_: row) as prepare, \
             patch.object(local_run, 'execute', return_value={}), redirect_stdout(io.StringIO()):
            local_run.main(args)
        return [call.args[0]['id'] for call in prepare.call_args_list]

    def test_run_resolves_chains_and_deduplicates_but_takeover_keeps_request_order(self):
        for takeover, ids in [(False, ['draft', 'parent', 'restart', 'z-reply', 'math']),
                              (True, ['failed-note', 'failed-reply', 'failed-note'])]:
            with self.subTest(takeover=takeover):
                self.payloads.clear()
                targets = [local_run.target(self.rows, key, takeover, tasks=self.tasks) for key in ids]
                selected = list({r['id']: r for r in targets}.values())
                expected = (selected if takeover else
                            local_run.selection(selected, created=self.created, tasks=self.tasks))
                self.assertEqual(self.run_ids(ids, takeover), [r['id'] for r in expected])
                self.assertEqual(set(self.payloads), set(ids) | (set() if takeover else {'middle'}))

    def test_rejected_committed_probe_resolves_the_live_continuation_by_id(self):
        self.ledger.run_id = 'live'
        self.tasks.update('missing', 2, 'revising', {'continuation_id': 'restart'})
        self.ledger.save(force=True)
        self.assertEqual(self.run_ids(['missing']), ['restart'])
        self.assertEqual(self.payloads, ['missing', 'missing', 'restart'])

    def test_accepted_probe_uses_the_committed_chain_even_after_the_live_target_changes(self):
        self.ledger.run_id = 'live'
        self.tasks.update('parent', 2, 'revising', {'continuation_id': 'other'})
        self.ledger.save(force=True)
        self.assertEqual(self.run_ids(['parent']), ['z-reply'])
        self.assertEqual(set(self.payloads), {'parent', 'middle', 'z-reply'})

    def test_target_errors_remain_distinct(self):
        for key, takeover, reason in [
                ('absent', False, 'Unknown task'), ('missing', False, 'Revision has no queued continuation'),
                ('cycle', False, 'Continuation cycle'), ('intent', False, 'already have admitted'),
                ('legacy', False, 'wait for coordinator re-pin'), ('live', True, 'may still execute'),
                ('rewrite', True, 'not failed with suggested exit'), ('parent', True, 'not failed with suggested exit')]:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, reason):
                self.run_ids([key], takeover)

        with self.assertRaisesRegex(GateError, '^Continuation cycle$'):
            local_run.target(None, 'G', tasks=self.tasks)
        with self.assertRaisesRegex(GateError, '^Continuation cycle$'):
            local_run.target(self.rows, 'G')
