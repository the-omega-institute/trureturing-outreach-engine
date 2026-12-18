"""Acceptance tests for the shortnote draft -> uplift review rounds."""
import copy
from contextlib import redirect_stderr, redirect_stdout
import hashlib
import hmac
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from managed import automation, control, note_closure
from managed.control import Ledger, task_prompt, validate_result, workflow
from managed.queue import canonical, digest
from managed.tasks import Tasks, WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH
from test_tasks import CMA, Releases, use_fixture_workflow_revisions

UPLIFT_HOLD = 'Shortnote uplift needs the completed previous round'


class NoteUpliftTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        (self.root / 'ledger').mkdir()
        self.ledger = Ledger(Releases(), self.root / 'ledger')
        self.config = {'paused': False, 'automation': {
            'enabled': True, 'max_new_tasks_per_tick': 8, 'max_revisions': 3}}

    def tearDown(self):
        self.ledger.tasks.close()
        self.temp.cleanup()

    def request(self, task_id, note_round=None):
        inputs = {'source': 'fixture-result'}
        if note_round is not None:
            inputs['note_round'] = note_round
        return {'schema_version': 1, 'id': task_id, 'kind': 'shortnote',
                'owner': 'result-fixture', 'source_revision': 'a' * 40,
                'inputs': inputs, 'workflow_hash': workflow('shortnote')}

    def result(self, task_id, *, outcome='completed', routing=None):
        def artifact(name, role):
            return {'release_tag': 'outreach-task-' + task_id, 'name': name,
                    'sha256': hashlib.sha256(name.encode()).hexdigest(),
                    'bytes': len(name), 'role': role}
        value = {'schema_version': 1, 'task_id': task_id, 'outcome': outcome,
                 'report': 'Checked the exact claim and proof.',
                 'artifacts': [artifact('note.tex', 'note-tex'),
                               artifact('note.pdf', 'note-pdf')],
                 'packet': None}
        if outcome == 'completed':
            value.update(formalization_gaps=[], value_assessment={
                'verdict': 'incremental', 'reasons': 'The proof extends the known positive-index bound to zero.'})
        if routing is not None:
            value['routing'] = routing
        return value

    def awaiting(self, task_id, note_round=None, *, outcome='completed', routing=None):
        row = self.ledger.tasks.add(self.request(task_id, note_round))
        return self.ledger.tasks.update(
            task_id, row['revision'], 'awaiting-review',
            {'result': self.result(task_id, outcome=outcome, routing=routing)})

    def reconcile(self):
        automation.reconcile(self.ledger, self.config, self.root, revision='b' * 40)

    def continuation(self, name, *, trivial=False, closure=False):
        tasks = self.ledger.tasks
        parent = self.awaiting(name, 'uplift' if trivial or closure else 'draft')
        if trivial:
            self.set_trivial(parent)
        if closure:
            del parent['data']['result']['formalization_gaps']
            tasks.update(name, parent['revision'], parent['state'], parent['data'])
        self.reconcile()
        parent = tasks.get(name)
        self.assertEqual(parent['state'], 'round-complete')
        child = tasks.get(parent['data']['continuation_id'])
        self.assertEqual(child['state'], 'queued')
        automation.parent_gate(child['request'], tasks)
        return child

    def advance(self, *, slots=0, current='c' * 64, paused=False, enabled=True):
        config = dict(self.config, paused=paused, kinds={'shortnote': enabled},
                      max_active=slots, agent_template={})
        cma = CMA()
        with patch.object(control, 'workflow', return_value=current):
            control.advance(self.ledger, cma, config, self.root, revision='c' * 40)
        return cma

    def test_workflow_repin_admits_only_the_registered_uplift(self):
        tasks = self.ledger.tasks
        child = self.continuation('draft-parent')
        cma = self.advance(slots=1)
        old = tasks.get(child['id'])
        self.assertEqual(old['state'], 'superseded')
        self.assertEqual(old['data']['reason'], WORKFLOW_PIN_MISMATCH)
        successor = tasks.get(old['data']['successor'])
        parent = tasks.get('draft-parent')
        self.assertEqual(parent['state'], 'revising')
        self.assertEqual(parent['data']['continuation_id'], successor['id'])
        self.assertEqual(successor['request']['inputs'], child['request']['inputs'])
        self.assertEqual(successor['state'], 'running')
        self.assertEqual(len(cma.creates), 1)
        with self.assertRaisesRegex(ValueError, 'completed previous round'):
            automation.parent_gate(child['request'], tasks)

    def test_queued_repin_does_not_revive_superseded_or_held_rounds(self):
        tasks = self.ledger.tasks
        pairs = []
        for state in ('superseded', 'held'):
            for label, options in [('draft', {}), ('closure', {'closure': True}), ('value', {'trivial': True})]:
                name = f'{label}-{state}'
                child = self.continuation(name, **options)
                parent = tasks.get(name)
                parent = tasks.update(name, parent['revision'], state,
                                      {**parent['data'], 'reason': 'Separate operator decision'})
                pairs.append((parent, child))
        cma = self.advance(slots=len(pairs))
        for parent, child in pairs:
            with self.subTest(parent=parent['id']):
                old = tasks.get(child['id'])
                self.assertEqual(old['state'], 'superseded')
                successor = tasks.get(old['data']['successor'])
                self.assertEqual(successor['state'], 'held')
                self.assertEqual(successor['data']['reason'], UPLIFT_HOLD)
                self.assertEqual(tasks.get(parent['id']), parent)
        self.assertFalse(cma.creates)
        before = tasks.all()
        self.assertFalse(self.advance(slots=len(pairs)).creates)
        self.assertEqual(tasks.all(), before)

    def test_recovery_requires_a_completed_round_before_the_current_revision_chain(self):
        tasks = self.ledger.tasks
        for state in ('superseded', 'held'):
            child = self.held_successor('legacy-' + state, pin='d')
            parent = tasks.get('legacy-' + state)
            # Old writers restored a registration even after a separate decision.
            for transition in (state, 'revising', 'revising'):
                parent = tasks.update(parent['id'], parent['revision'], transition, parent['data'])
            automation.parent_gate(child['request'], tasks)
        self.held_successor('no-history')
        tasks.db.execute("DELETE FROM task_events WHERE id='no-history'")
        before = tasks.all()
        self.assertFalse(self.advance(slots=3).creates)
        self.assertEqual(tasks.all(), before)

    def test_recovery_after_repeated_repins_uses_the_last_distinct_parent_state(self):
        tasks = self.ledger.tasks
        child = self.continuation('repeated-parent')
        for pin in 'dc':
            child = tasks.repin(child['id'], child['revision'], pin * 64, pin * 40)
        tasks.update(child['id'], child['revision'], 'held', {'reason': UPLIFT_HOLD})
        self.advance()
        self.assertEqual(tasks.get(child['id'])['state'], 'queued')

    def test_native_refusal_is_counted_and_reused_only_for_identical_inputs(self):
        from managed import note_chain
        tasks = self.ledger.tasks
        child = self.held_successor('private-parent')
        parent = tasks.get('private-parent')
        # Simulate an old writer repinning a parent directly out of a hold.
        tasks.db.execute("UPDATE task_events SET state='held' WHERE id=? AND state='round-complete'",
                         (parent['id'],))
        with patch.object(note_chain, 'call_native', wraps=note_chain.call_native) as native:
            def calls():
                return sum(c.args[0]['schema'] == 'outreach.uplift-recovery.v2' for c in native.call_args_list)

            def refused():
                stream = io.StringIO()
                with redirect_stderr(stream):
                    self.assertFalse(self.advance().creates)
                lines = [s for s in stream.getvalue().splitlines() if s.startswith('admission-skips ')]
                self.assertEqual(lines, ['admission-skips {"uplift-refused:parent-history": 1}'])
                self.assertEqual(self.ledger.tasks.get(child['id']), child)

            refused()
            self.assertEqual(calls(), 1)
            self.ledger.save(force=True)
            tasks.close()
            folder = self.root / 'cache-restored'
            folder.mkdir()
            self.ledger = Ledger(self.ledger.releases, folder)
            tasks = self.ledger.tasks
            refused()
            self.assertEqual(calls(), 1)
            tasks.update(parent['id'], parent['revision'], 'revising', parent['data'])
            refused()
            self.assertEqual(calls(), 2)
            tasks.db.execute("UPDATE task_events SET state='round-complete' WHERE id=? AND state='held'",
                             (parent['id'],))
            self.advance()
            self.assertEqual(calls(), 3)
            self.assertEqual(tasks.get(child['id'])['state'], 'queued')
            self.assertIsNone(tasks.db.execute("SELECT 1 FROM pipeline_state WHERE key LIKE 'uplift-refusal:%'").fetchone())

    def test_repin_of_value_and_closure_rounds_preserves_exact_inputs(self):
        tasks = self.ledger.tasks
        for purpose, count, options in [('shortnote-value-uplift', 1, {'trivial': True}),
                                        ('shortnote-closure', 0, {'closure': True})]:
            with self.subTest(purpose=purpose):
                child = self.continuation(purpose + '-parent', **options)
                successor = tasks.repin(child['id'], child['revision'], 'c' * 64, 'c' * 40)
                inputs = successor['request']['inputs']
                self.assertEqual(inputs['automation_parent']['purpose'], purpose)
                self.assertEqual(inputs['note_value_uplifts'], count)
                automation.parent_gate(successor['request'], tasks)
                for key, value in [('note_value_uplifts', count + 1), ('note_round', 'draft'),
                                   ('previous_result', {}), ('automation_parent',
                                    {**inputs['automation_parent'], 'purpose': 'shortnote-uplift'})]:
                    bad = copy.deepcopy(successor['request'])
                    bad['inputs'][key] = value
                    with self.assertRaises(ValueError):
                        automation.parent_gate(bad, tasks)

    def test_guard_continuation_follows_repinned_uplift(self):
        tasks = self.ledger.tasks
        child = self.continuation('guard-parent')
        uplift = tasks.repin(child['id'], child['revision'], 'c' * 64, 'c' * 40)
        checkpoint = self.result(uplift['id'], outcome='hold')
        tasks.update(uplift['id'], uplift['revision'], 'held', {
            'response_id': 'fixture-response', 'result': checkpoint,
            'runtime_guard': {'response_id': 'fixture-response',
                              'controls': [{'kind': 'steer', 'status': 'admitted'}]}})
        self.reconcile()
        guard = tasks.get(tasks.get(uplift['id'])['data']['continuation_id'])
        inputs = guard['request']['inputs']
        self.assertEqual(inputs['automation_parent']['purpose'], 'guard-continuation')
        self.assertEqual(inputs['guard_continuations'], 1)
        self.assertEqual(inputs['checkpoint_artifacts'], checkpoint['artifacts'])
        automation.parent_gate(guard['request'], tasks)
        successor = tasks.repin(guard['id'], guard['revision'], 'd' * 64, 'd' * 40)
        automation.parent_gate(successor['request'], tasks)
        tasks.update(successor['id'], successor['revision'], 'held', {'reason': UPLIFT_HOLD})
        self.advance(current='d' * 64)
        self.assertEqual(tasks.get(successor['id'])['state'], 'queued')
        parent = tasks.get('guard-parent')
        # Recovery must check the underlying draft, not the guard's immediate parent.
        for state in ('superseded', 'revising'):
            parent = tasks.update(parent['id'], parent['revision'], state, parent['data'])
        held = tasks.update(successor['id'], tasks.get(successor['id'])['revision'], 'held', {'reason': UPLIFT_HOLD})
        self.advance(current='d' * 64)
        self.assertEqual(tasks.get(held['id']), held)
        tasks.update(parent['id'], parent['revision'], 'revising',
                     {**parent['data'], 'continuation_id': 'other-uplift'})
        with self.assertRaisesRegex(ValueError, 'completed previous round'):
            automation.parent_gate(successor['request'], tasks)

    def held_successor(self, parent, *, pin='c', **options):
        tasks = self.ledger.tasks
        child = self.continuation(parent, **options)
        successor = tasks.repin(child['id'], child['revision'], pin * 64, pin * 40)
        return tasks.update(successor['id'], successor['revision'], 'held', {'reason': UPLIFT_HOLD})

    def test_workflow_hold_requires_the_registered_completed_parent(self):
        from managed import source_notes
        tasks = self.ledger.tasks
        good, blocked = [], []
        for name, options in [('draft', {}), ('closure', {'closure': True}), ('value', {'trivial': True}),
                              ('held', {}), ('superseded', {}), ('interrupted', {}), ('wrong-result', {})]:
            child = self.continuation(name, **options)
            if name in ('closure', 'value', 'interrupted'):
                child = tasks.repin(child['id'], child['revision'], 'd' * 64, 'd' * 40)
            parent = tasks.get(name)
            if name in ('held', 'superseded'):
                tasks.update(name, parent['revision'], name, parent['data'])
            elif name == 'interrupted':
                tasks.update(name, parent['revision'], 'held', parent['data'])
                tasks.update(name, parent['revision'] + 1, 'revising', parent['data'])
            elif name == 'wrong-result':
                parent['data']['result']['report'] = 'Different draft'
                tasks.update(name, parent['revision'], parent['state'], parent['data'])
            row = tasks.update(child['id'], child['revision'], 'held', {'reason': WORKFLOW_CHANGED})
            (good if name in ('draft', 'closure', 'value') else blocked).append((tasks.get(name), row))
        path = self.root / 'holds.sqlite3'
        tasks.snapshot(path)
        counts = source_notes.dry_run(path)
        self.assertEqual(counts['workflow_changed_retained_reasons'], {'parent-state': len(blocked)})
        self.assertEqual(counts['workflow_changed_eligible'], len(good))
        self.advance()
        for parent, row in good:
            successor = tasks.get(tasks.get(row['id'])['data']['successor'])
            self.assertEqual(successor['state'], 'queued')
            self.assertEqual(tasks.get(parent['id'])['data']['continuation_id'], successor['id'])
            automation.parent_gate(successor['request'], tasks)
        for parent, row in blocked:
            self.assertEqual(tasks.get(parent['id']), parent)
            self.assertEqual(tasks.get(row['id']), row)
            for reason in (WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH):
                with self.assertRaisesRegex(ValueError, 'Only workflow-stale'):
                    tasks.repin(row['id'], row['revision'], 'c' * 64, 'c' * 40, reason)

    def test_restored_holds_recover_once_even_without_capacity(self):
        current = self.held_successor('current-parent')
        stale = self.held_successor('stale-parent', pin='d', trivial=True)
        self.ledger.tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',
                                     ('fixture-result', 'identity', '{}', 0, stale['id']))
        self.ledger.save(force=True)
        self.ledger.tasks.close()
        restored = self.root / 'restored'
        restored.mkdir()
        self.ledger = Ledger(self.ledger.releases, restored)
        tasks = self.ledger.tasks
        self.advance(paused=True)
        self.advance(enabled=False)
        self.assertEqual(tasks.get(current['id']), current)
        self.assertEqual(tasks.get(stale['id']), stale)
        self.assertFalse(self.advance().creates)
        self.assertEqual(tasks.get(current['id'])['state'], 'queued')
        old = tasks.get(stale['id'])
        self.assertEqual(old['state'], 'superseded')
        new = tasks.get(old['data']['successor'])
        self.assertEqual(new['state'], 'queued')
        self.assertEqual(new['queue_order'], stale['queue_order'])
        self.assertEqual(new['request']['inputs'], stale['request']['inputs'])
        self.assertEqual(new['request']['workflow_hash'], 'c' * 64)
        self.assertEqual(new['request']['source_revision'], 'c' * 40)
        self.assertEqual(tasks.get('stale-parent')['data']['continuation_id'], new['id'])
        self.assertEqual(tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0], new['id'])
        automation.parent_gate(new['request'], tasks)
        def events():
            return [(task_id, json.loads(data)) for task_id, data in tasks.db.execute(
                "SELECT id,data FROM task_events WHERE state='queued' ORDER BY rowid")]
        before = tasks.all(), events()
        self.advance()
        self.assertEqual((tasks.all(), events()), before)
        recovered = [task_id for task_id, event in events()
                     if event.get('reason') == 'Recovered registered shortnote uplift']
        self.assertCountEqual(recovered, [current['id'], stale['id']])

    def test_recovery_never_repairs_its_own_parent_or_resumes_effects(self):
        tasks = self.ledger.tasks
        for name, state in [('different-child', 'revising'), ('different-version', 'revising'),
                            ('other-state', 'handoff-ready'), ('original-state', 'round-complete')]:
            child = self.held_successor(name, pin='d')
            parent = tasks.get(name)
            if name == 'different-child':
                parent['data']['continuation_id'] = 'another-task'
            if name == 'different-version':
                parent['data']['result']['report'] = 'Changed after staging'
            tasks.update(name, parent['revision'], state, parent['data'])
            if state != 'round-complete':
                with self.assertRaises(ValueError):
                    automation.parent_gate(child['request'], tasks)
        for key, value in [('reason', UPLIFT_HOLD + '.'), ('create_key', 'uncertain'),
                           ('review', {}), ('result', {}), ('delivery_attempt', {}),
                           ('sent_receipt', {}), ('mathesis_delivery', {'intent': {}})]:
            child = self.held_successor('blocked-' + key)
            tasks.update(child['id'], child['revision'], 'held', {**child['data'], key: value})
        prior = self.held_successor('prior-execution')
        tasks.update(prior['id'], prior['revision'], 'running', {'response_id': 'fixture-response'})
        tasks.update(prior['id'], prior['revision'] + 1, 'held', {'reason': UPLIFT_HOLD})
        attempted = self.held_successor('prior-attempt')
        tasks.db.execute('CREATE TABLE IF NOT EXISTS attempts(item TEXT PRIMARY KEY)')
        tasks.db.execute('INSERT INTO attempts(item) VALUES(?)', (attempted['id'],))
        before = tasks.all()
        self.advance()
        self.assertEqual(tasks.all(), before)

    def test_stale_hold_recovery_and_repin_rollback_together(self):
        tasks = self.ledger.tasks
        child = self.held_successor('rollback-parent', pin='d', closure=True)
        tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',
                         ('fixture-result', 'identity', '{}', 0, child['id']))
        tasks.db.execute("""CREATE TRIGGER reject_relink BEFORE UPDATE ON pipeline_sources
                            BEGIN SELECT RAISE(ABORT,'relink failed'); END""")
        before = tasks.all()
        events = tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0]
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'relink failed'):
            self.advance()
        self.assertEqual(tasks.all(), before)
        self.assertEqual(tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0], events)

    def test_recovery_waits_for_committed_workflow_then_repins_valid_old_pin(self):
        tasks = self.ledger.tasks
        held = self.held_successor('old-workflow', pin='d')
        current = 'c' * 64
        def binding(kind, source, policy):
            return {'source_revision': source, 'workflow_hash': source[0] * 64}
        with patch.object(control, 'request_binding', side_effect=binding):
            self.advance(current='e' * 64)
            self.assertEqual(tasks.get(held['id']), held)
            self.advance(current=current)
        old = tasks.get(held['id'])
        self.assertEqual(old['data']['reason'], WORKFLOW_CHANGED)
        successor = tasks.get(old['data']['successor'])
        self.assertEqual(successor['state'], 'queued')
        self.assertEqual(successor['request']['workflow_hash'], current)

    def test_recovery_binds_current_policy_when_old_source_is_unavailable(self):
        tasks = self.ledger.tasks
        held = self.held_successor('unavailable-pin', pin='d')

        def binding(kind, source, policy):
            if source == 'd' * 40:
                raise FileNotFoundError('Synthetic shallow checkout')
            self.assertEqual((source, policy), ('c' * 40, 'e' * 40))
            return dict(source_revision=source, policy_revision=policy, workflow_hash='c' * 64)

        with patch.object(control, 'current_policy_revision', return_value='e' * 40), \
                patch.object(control, 'request_binding', side_effect=binding):
            self.advance()
        old = tasks.get(held['id'])
        self.assertEqual(old['data']['reason'], WORKFLOW_PIN_MISMATCH)
        successor = tasks.get(old['data']['successor'])
        self.assertEqual(successor['request']['policy_revision'], 'e' * 40)
        self.assertEqual(successor['state'], 'queued')

    def test_recovery_rechecks_sent_merge_sources(self):
        tasks = self.ledger.tasks
        base = self.awaiting('base-note', 'uplift')
        reply = tasks.add({**self.request('sent-revision'), 'kind': 'reply'})
        reply = tasks.update(reply['id'], reply['revision'], 'verified',
                             {'result': {'outcome': 'completed'}, 'sent_receipt': {'remote_id': 'fixture'}})
        sources = [{'task_id': row['id'], 'result_hash': digest(row['data']['result'])}
                   for row in (base, reply)]
        request = self.request('merged-note', 'draft')
        request['inputs'].update(automation_parent={**sources[1], 'purpose': 'merge-sent-revision'},
                                 note_sources=sources)
        parent = tasks.add(request)
        tasks.update(parent['id'], parent['revision'], 'awaiting-review', {'result': self.result(parent['id'])})
        self.reconcile()
        child = tasks.get(tasks.get(parent['id'])['data']['continuation_id'])
        held = tasks.repin(child['id'], child['revision'], 'c' * 64, 'c' * 40)
        held = tasks.update(held['id'], held['revision'], 'held', {'reason': UPLIFT_HOLD})
        self.advance()
        self.assertEqual(tasks.get(held['id'])['state'], 'queued')

    def test_recovery_limit_makes_progress(self):
        tasks = self.ledger.tasks
        children = [self.held_successor('batch-' + str(index))
                    for index in range(control.UPLIFT_RECOVERY_LIMIT + 1)]
        unrelated = []
        for index in range(control.WORKFLOW_REPIN_LIMIT + 1):
            row = tasks.add(self.request('unrelated-' + str(index)))
            unrelated.append(tasks.update(row['id'], row['revision'], 'held', {'reason': 'Independent hold'}))
        self.advance()
        self.assertEqual(sum(tasks.get(r['id'])['state'] == 'queued' for r in children),
                         control.UPLIFT_RECOVERY_LIMIT)
        self.assertEqual(sum(tasks.get(r['id'])['state'] == 'superseded' for r in unrelated),
                         control.WORKFLOW_REPIN_LIMIT)
        self.advance()
        self.assertTrue(all(tasks.get(r['id'])['state'] == 'queued' for r in children))
        for row in unrelated:
            successor = tasks.get(tasks.get(row['id'])['data']['successor'])
            self.assertEqual(successor['state'], 'held')
            self.assertEqual(successor['data']['reason'], 'Independent hold')

    def test_dry_run_counts_all_holds_without_writes_or_private_output(self):
        tasks = self.ledger.tasks
        for index in range(control.UPLIFT_RECOVERY_LIMIT + 1):
            self.held_successor(f'private-current-{index}')
        self.held_successor('private-stale', pin='d', closure=True)
        self.held_successor('private-missing-history')
        tasks.db.execute("DELETE FROM task_events WHERE id='private-missing-history'")
        self.held_successor('private-gate')
        gate = tasks.get('private-gate')
        tasks.update(gate['id'], gate['revision'], 'held', {**gate['data'], 'reason': 'Private decision'})
        prior = self.held_successor('private-attempt')
        tasks.db.execute('CREATE TABLE attempts(item TEXT PRIMARY KEY)')
        tasks.db.execute('INSERT INTO attempts VALUES(?)', (prior['id'],))
        ignored = tasks.add(self.request('private-unrelated'))
        tasks.update(ignored['id'], ignored['revision'], 'held', {'reason': 'Private hold'})
        path = self.root / 'private #copy?.sqlite3'
        tasks.snapshot(path)
        before = path.read_bytes(), path.stat().st_mtime_ns, set(self.root.iterdir())
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.object(control, 'source_head', return_value='c'*40), \
                patch.object(control, 'current_policy_revision', return_value=None), \
                patch.object(control, 'workflow', return_value='c'*64), \
                patch.object(control, 'Releases') as releases, \
                patch.dict(os.environ, OUTREACH_PUBLIC_LOG='1'), \
                redirect_stdout(stdout), redirect_stderr(stderr):
            self.assertIsNone(control.main(['recover-uplifts', '--dry-run', '--ledger', str(path)]))
        releases.assert_not_called()
        self.assertEqual(stderr.getvalue(), '')
        self.assertEqual(json.loads(stdout.getvalue()), {
            'would-recover': control.UPLIFT_RECOVERY_LIMIT + 1, 'would-repin': 1,
            'refused:parent-history': 1, 'refused:queued-gate': 1, 'refused:delivery-attempt': 1})
        reader = Tasks(path, read_only=True)
        try:
            with self.assertRaisesRegex(sqlite3.OperationalError, 'readonly'):
                reader.db.execute('DELETE FROM tasks')
        finally:
            reader.close()
        self.assertEqual((path.read_bytes(), path.stat().st_mtime_ns, set(self.root.iterdir())), before)

    def test_dry_run_cannot_create_a_missing_ledger_or_echo_its_path(self):
        path = self.root / 'private-missing.sqlite3'
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            self.assertEqual(control.main(['recover-uplifts', '--dry-run', '--ledger', str(path)]), 1)
        self.assertEqual(stdout.getvalue(), '')
        self.assertNotIn('private', stderr.getvalue())
        self.assertFalse(path.exists())

    def sign(self, row, verdict):
        return self.ledger.tasks.verdict(self.signed(self.ledger.tasks.review_binding(row), verdict), 'secret')

    def signed(self, binding, verdict):
        envelope = {'binding': binding,
                    'reviewer': 'local-claude-loop', 'verdict': verdict,
                    'reason': 'Checked the exact fixture result.',
                    'evidence_ref': 'private:note-uplift-test'}
        envelope['signature'] = hmac.new(
            b'secret', canonical(envelope).encode(), hashlib.sha256).hexdigest()
        return envelope

    def set_trivial(self, row):
        result = self.result(row['id'])
        result['value_assessment'] = {'verdict': 'trivial', 'reasons': 'Immediate from the cited lemma.'}
        return self.ledger.tasks.update(row['id'], row['revision'], 'awaiting-review', {'result': result})

    def test_trivial_pass_rejected_and_two_rounds_end_in_archive(self):
        tasks = self.ledger.tasks
        row = self.set_trivial(tasks.add(self.request('note-trivial', 'uplift')))
        binding = {'task_id': row['id'], 'task_revision': row['revision'],
                   'result_hash': digest(row['data']['result']), 'workflow_hash': workflow('shortnote')}
        with self.assertRaisesRegex(ValueError, 'trivial short note cannot PASS'):
            tasks.verdict(self.signed(binding, 'PASS'), 'secret')
        for count in (1, 2):
            self.reconcile()
            self.reconcile()
            previous = tasks.get(row['id'])
            row = tasks.get(previous['data']['continuation_id'])
            automation.parent_gate(row['request'], tasks)
            self.assertEqual(row['request']['inputs']['note_value_uplifts'], count)
            self.assertIn('Make the contribution non-trivial', row['request']['inputs']['instructions'])
            self.assertNotIn('one required Oracle GPT Pro prior-work check', task_prompt(row))
            row = self.set_trivial(row)
        self.reconcile()
        self.assertEqual(len(tasks.all()), 3)
        self.assertEqual(tasks.reviews(), [])
        work = automation.work(tasks, self.root)
        self.assertEqual(work['shortnote_archive_only'][0]['reason'], 'trivial after uplift')
        self.assertEqual(work['short_note_deliveries'], [])

    def test_old_unreviewed_note_gets_a_closure_round(self):
        row = self.awaiting('old-note', 'uplift')
        result = dict(row['data']['result'])
        del result['formalization_gaps'], result['value_assessment']
        tasks = self.ledger.tasks
        row = tasks.update(row['id'], row['revision'], row['state'], {'result': result})
        self.assertEqual(tasks.reviews(), [])
        self.reconcile()
        successor = tasks.get(tasks.get(row['id'])['data']['continuation_id'])
        automation.parent_gate(successor['request'], tasks)
        self.assertEqual(successor['request']['inputs']['automation_parent']['purpose'], 'shortnote-closure')
        self.assertEqual(successor['request']['inputs']['previous_result'], result)

    def test_value_uplift_can_earn_pass_and_limit_can_be_disabled(self):
        tasks = self.ledger.tasks
        row = self.set_trivial(tasks.add(self.request('note-to-improve', 'uplift')))
        self.reconcile()
        row = tasks.get(tasks.get(row['id'])['data']['continuation_id'])
        row = tasks.update(row['id'], row['revision'], 'awaiting-review', {'result': self.result(row['id'])})
        self.assertEqual(self.sign(row, 'PASS')['state'], 'approved')

        self.config['automation']['shortnote_extra_uplift_rounds'] = 0
        row = self.set_trivial(tasks.add(self.request('note-without-extra-rounds', 'uplift')))
        self.reconcile()
        self.assertEqual(tasks.get(row['id'])['data']['reason'], 'trivial after uplift')
        self.assertEqual(len(tasks.all()), 3)

    def test_current_result_contract_requires_both_closure_fields(self):
        row = self.awaiting('note-contract', 'uplift')
        result = {**row['data']['result'], 'author_contacts': [],
                  'author_contacts_reason': 'No posing author is credited at the source.'}
        validate_result(result, row)
        for field in ('formalization_gaps', 'value_assessment'):
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_result({k: v for k, v in result.items() if k != field}, row)

    def test_mail_and_mathesis_require_exact_eligible_source(self):
        tasks = self.ledger.tasks
        trivial = self.set_trivial(tasks.add(self.request('note-trivial', 'uplift')))
        approved = self.sign(self.awaiting('note-approved', 'uplift'), 'PASS')
        for kind in ('firstcontact', 'reply', 'mathesis'):
            with self.subTest(kind=kind):
                request = {'kind': kind, 'inputs': {}}
                ref = {'task_id': approved['id'], 'result_hash': digest(approved['data']['result'])}
                note_closure.source_gate(request, tasks, {'note_sources': [ref]})
                with self.assertRaisesRegex(ValueError, 'Source short note'):
                    note_closure.source_gate(request, tasks, {'note_sources': [{**ref, 'result_hash': '0' * 64}]})
                request['inputs']['note_sources'] = [{'task_id': trivial['id'],
                                                      'result_hash': digest(trivial['data']['result'])}]
                with self.assertRaisesRegex(ValueError, 'Source short note'):
                    note_closure.source_gate(request, tasks)

    def test_draft_completion_creates_one_uplift_and_leaves_draft_out_of_reviews(self):
        draft = self.awaiting('shortnote-draft', 'draft')
        exact = draft['data']['result']
        self.reconcile()
        self.reconcile()
        rows = self.ledger.tasks.all()
        children = [r for r in rows if r['request']['inputs'].get('automation_parent', {}).get('task_id') == draft['id']]
        self.assertEqual(len(children), 1)
        child = children[0]
        self.assertEqual(self.ledger.tasks.get(draft['id'])['state'], 'round-complete')
        self.assertEqual(child['request']['inputs']['note_round'], 'uplift')
        self.assertEqual(child['request']['inputs']['previous_result'], exact)
        self.assertNotIn(draft['id'], {item['binding']['task_id'] for item in self.ledger.tasks.reviews()})

    def test_uplift_result_is_reviewable(self):
        draft = self.awaiting('shortnote-draft', 'draft')
        self.reconcile()
        child = next(r for r in self.ledger.tasks.all() if r['id'] != draft['id'])
        result = self.result(child['id'])
        row = self.ledger.tasks.update(child['id'], child['revision'], 'awaiting-review', {'result': result})
        self.assertEqual([item['binding']['task_id'] for item in self.ledger.tasks.reviews()], [child['id']])
        self.assertEqual(row['request']['inputs']['note_round'], 'uplift')

    def test_uplift_bounce_revises_within_uplift(self):
        draft = self.awaiting('shortnote-draft', 'draft')
        self.reconcile()
        child = next(r for r in self.ledger.tasks.all() if r['id'] != draft['id'])
        child = self.ledger.tasks.update(child['id'], child['revision'], 'awaiting-review',
                                         {'result': self.result(child['id'])})
        self.sign(child, 'BOUNCE')
        self.reconcile()
        revision = next(r for r in self.ledger.tasks.all()
                        if r['request']['inputs'].get('automation_parent', {}).get('task_id') == child['id'])
        self.assertEqual(revision['request']['inputs']['note_round'], 'uplift')
        self.assertEqual(revision['request']['inputs']['previous_result'], child['data']['result'])

    def test_closed_roundless_note_is_reviewable_and_pass_can_derive(self):
        paper = {'id': 'fixture-paper', 'title': 'Fixture paper', 'authors': ['Blaire Mercer'],
                 'target_journal': 'Fixture Journal', 'source_quote': 'source quote',
                 'message_id': '<fixture@example.invalid>', 'artifact_names': ['note.tex']}
        routing = {'mail': 'none', 'questions': [], 'independent_submission': paper}
        legacy = self.awaiting('shortnote-legacy', None, routing=routing)
        self.assertEqual(self.ledger.tasks.reviews()[0]['binding']['task_id'], legacy['id'])
        self.sign(legacy, 'PASS')
        self.reconcile()
        self.assertTrue(any(r['kind'] == 'submission' for r in self.ledger.tasks.all()))

    def test_uplift_pass_can_derive_downstream_task(self):
        paper = {'id': 'fixture-paper', 'title': 'Fixture paper', 'authors': ['Blaire Mercer'],
                 'target_journal': 'Fixture Journal', 'source_quote': 'source quote',
                 'message_id': '<fixture@example.invalid>', 'artifact_names': ['note.tex']}
        routing = {'mail': 'none', 'questions': [], 'independent_submission': paper}
        draft = self.awaiting('shortnote-draft', 'draft')
        self.reconcile()
        uplift = next(r for r in self.ledger.tasks.all() if r['id'] != draft['id'])
        uplift = self.ledger.tasks.update(uplift['id'], uplift['revision'], 'awaiting-review',
                                          {'result': self.result(uplift['id'], routing=routing)})
        self.sign(uplift, 'PASS')
        self.reconcile()
        self.assertTrue(any(r['kind'] == 'submission' and
                            r['request']['inputs']['automation_parent']['task_id'] == uplift['id']
                            for r in self.ledger.tasks.all()))
        deliveries = automation.work(self.ledger.tasks, self.root)['short_note_deliveries']
        self.assertEqual([item['task_id'] for item in deliveries], [uplift['id']])

    def test_prompts_contain_uplift_and_reply_hard_checks(self):
        uplift = self.awaiting('shortnote-uplift', 'uplift')
        prompt = task_prompt(uplift)
        for phrase in ('one required Oracle GPT Pro prior-work check', 'sibling analysis', 'coverage table',
                       'exact posing locator', 'pinned .lean', 'self-audit checklist'):
            self.assertIn(phrase, prompt)
        self.assertNotIn('one-question prompt', prompt)
        reply = {'schema_version': 1, 'id': 'reply-fixture', 'kind': 'reply',
                 'owner': 'result-fixture', 'source_revision': 'a' * 40,
                 'inputs': {}, 'workflow_hash': workflow('reply')}
        reply_prompt = task_prompt({'kind': 'reply', 'request': reply, 'data': {}})
        for phrase in ('Use the newest latest_sent entry', 'for its salutation and closing',
                       'Hold if drafts_complete is false or missing', 'an absent historical ID',
                       'They need no separate short-note PASS', 'the reply attaches or cites'):
            self.assertIn(phrase, reply_prompt)


if __name__ == '__main__':
    unittest.main()
