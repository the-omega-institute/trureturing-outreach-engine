"""Synthetic source-pin repairs at the serialized coordinator boundary."""
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from managed import control, local_run, note_chain
from managed.queue import digest
from managed.tasks import Tasks
from managed.tests.fixture_legacy_pins import REPORT, apply_case, cases
from test_tasks import CMA, Releases


ENGINE, POLICY, WORKFLOW = 'b' * 40, 'c' * 40, 'd' * 64


class LegacySourcePinTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.ledger = control.Ledger(Releases(), self.root)
        self.tasks = self.ledger.tasks
        self.addCleanup(self.tasks.close)
        self.enterContext(patch.object(control, 'workflow', return_value=WORKFLOW))
        self.enterContext(patch.object(control, 'current_policy_revision', return_value=POLICY))

    def add(self, name, *, kind='shortnote', split=False, inputs=None):
        request = dict(schema_version=1, id=name, owner='synthetic-' + name, kind=kind,
                       workflow_hash=WORKFLOW, source_revision='a' * 40, inputs=inputs or {})
        if split:
            request['policy_revision'] = 'e' * 40
        return self.tasks.add(request)

    def hold(self, row, **data):
        result = dict(schema_version=1, task_id=row['id'], outcome='hold', report=REPORT,
                      packet=None, artifacts=[])
        return self.tasks.update(row['id'], row['revision'], 'held', {'result': result, **data})

    def advance(self, slots=0, *, enabled=True, paused=False):
        config = dict(paused=paused, kinds={'shortnote': enabled}, max_active=slots, agent_template={})
        cma = CMA()
        with redirect_stderr(io.StringIO()) as log:
            control.advance(self.ledger, cma, config, self.root, revision=ENGINE)
        return cma, log.getvalue()

    def successor(self, row):
        old = self.tasks.get(row['id'])
        self.assertEqual(old['state'], 'superseded')
        self.assertEqual(old['data']['reason'], control.LEGACY_SOURCE_PIN)
        new = self.tasks.get(old['data']['successor'])
        self.assertEqual(new['request'], dict(row['request'], id=new['id'], source_revision=ENGINE,
                                             policy_revision=POLICY, workflow_hash=WORKFLOW))
        self.assertEqual(new['queue_order'], row['queue_order'])
        return new

    def test_matching_hash_still_repins_before_claim(self):
        row = self.add('synthetic-queued')
        cma, log = self.advance(slots=1)
        new = self.successor(row)
        self.assertEqual(new['state'], 'running')
        self.assertEqual(len(cma.creates), 1)
        self.assertIn('legacy-source-pins queued=1 held=0', log)

    def test_local_launch_waits_for_coordinator_split_repin(self):
        row = self.add('synthetic-legacy')
        split = self.add('synthetic-split', split=True)
        other = self.add('synthetic-other', kind='research')
        self.assertEqual(local_run.selection(self.tasks.all()), [other, split])
        with self.assertRaisesRegex(ValueError, 'coordinator re-pin'):
            local_run.target(self.tasks.all(), row['id'])
        with patch.object(control, 'current_policy_revision', return_value=None):
            self.assertEqual(local_run.target(self.tasks.all(), row['id']), row)
            self.assertIn(row, local_run.selection(self.tasks.all()))
        self.advance()
        self.assertIn(self.successor(row), local_run.selection(self.tasks.all()))

    def test_requeues_keep_their_request_and_pass_both_admission_paths(self):
        op = dict(operation_id='synthetic-op', create_key='synthetic-key')
        cases = dict(capacity=control.requeue(op), runtime=control.runtime_requeue(op),
                     credit=dict(credit_recovered=True, credit_recovery=op, credit_waiting=True),
                     admission=dict(admission_rejections=1, admission_history=[op]),
                     review=dict(review_history=[]), delivery=dict(sent_receipt={}))
        rows = []
        for name, data in cases.items():
            row = self.add('synthetic-' + name)
            self.tasks.update(row['id'], 1, 'provisioning', {})
            rows.append(self.tasks.update(row['id'], 2, 'queued', data))
        self.assertEqual(local_run.selection(rows, tasks=self.tasks), rows)
        for row in rows:
            self.assertEqual(local_run.target(rows, row['id'], tasks=self.tasks), row)
        cma, log = self.advance(slots=len(rows))
        self.assertEqual(len(cma.creates), len(rows))
        for category in ('task-evidence', 'review', 'delivery-evidence'):
            self.assertIn('legacy-pin-' + category, log)
        for row in rows:
            current = self.tasks.get(row['id'])
            self.assertEqual(current['state'], 'running')
            self.assertEqual(current['request'], row['request'])

    def test_clean_claim_rebinds_but_ambiguous_history_cannot_launch(self):
        shapes = cases()
        rows = [apply_case(self.tasks, self.add(name), shapes[name])
                for name in ('prior-provisioning', 'prior-execution', 'unexplained-requeue')]
        self.assertEqual(local_run.selection(rows, tasks=self.tasks), [])
        for row in rows:
            with self.assertRaisesRegex(ValueError, 'coordinator re-pin'):
                local_run.target(rows, row['id'], tasks=self.tasks)
        cma, log = self.advance(slots=3)
        self.assertEqual(len(cma.creates), 1)
        self.assertIn('legacy-pin-task-history', log)
        self.assertEqual(self.successor(rows[0])['state'], 'running')
        for row in rows[1:]:
            self.assertEqual(self.tasks.get(row['id']), row)

    def test_compacted_prior_results_and_non_staging_prefixes_stay_held(self):
        shapes = cases()
        names = ('cma-hidden-result', 'local-hidden-result', 'active-gate-hold',
                 'local-path-suffix', 'cma-explanation', 'missing-executor')
        rows = [apply_case(self.tasks, self.add(name), shapes[name]) for name in names]
        for char in '\x1c\x1d\x1e\x1f':
            shape = dict(shapes['local-staging'], result={'report': REPORT + '.' + char + 'Synthetic detail'})
            rows.append(apply_case(self.tasks, self.add(f'separator-{ord(char)}'), shape))
        for row in rows[:2]:
            summary, = self.tasks.db.execute(
                "SELECT data FROM task_events WHERE id=? AND state='held' ORDER BY seq LIMIT 1",
                (row['id'],)).fetchone()
            self.assertEqual(json.loads(summary), {})
        _, log = self.advance(slots=6)
        self.assertEqual(self.tasks.all(), rows)
        self.assertNotIn('legacy-pin-other-hold', log)
        self.assertEqual({key for key, in self.tasks.db.execute(
            "SELECT key FROM pipeline_state WHERE key GLOB 'legacy-pin-status:*'")},
            {'legacy-pin-status:' + name for name in names[:3]})

    def test_undone_supersession_rechecks_target_links_and_evidence(self):
        row = apply_case(self.tasks, self.add('original'), cases()['local-after-cma'])
        status = self.tasks.legacy_source_pin_status
        self.assertEqual(status(row, remember=True), 'eligible-held')
        target = self.add('synthetic-former-successor', split=True)
        self.assertEqual(status(row, cached=True), 'successor-live')
        with self.assertRaisesRegex(ValueError, 'not eligible'):
            self.tasks.repin(row['id'], row['revision'], WORKFLOW, ENGINE,
                             reason=control.LEGACY_SOURCE_PIN, policy_revision=POLICY)
        self.advance()
        self.assertEqual(self.tasks.get(row['id']), row)
        for state, data, expected in [('failed', {}, 'eligible-held'),
                                      ('failed', {'result': {}}, 'successor-live'),
                                      ('superseded', {}, 'eligible-held')]:
            target = self.tasks.update(target['id'], target['revision'], state, data)
            self.assertEqual(status(row, remember=True), expected)
            self.tasks.db.execute("INSERT INTO pipeline_sources VALUES('synthetic','fixture','{}',0,?)",
                                  (target['id'],))
            self.assertEqual(status(row, cached=True), 'successor-live')
            self.tasks.db.execute('DELETE FROM pipeline_sources')
        self.advance()
        self.successor(row)

    def test_predicate_version_and_stale_cache_keys(self):
        row = self.add('legacy')
        self.add('split', split=True)
        with patch('managed.tasks.LEGACY_PIN_PREDICATE_VERSION', 0), \
                patch.object(note_chain, 'call_native', return_value='task-history'):
            self.tasks.legacy_source_pin_status(row, remember=True)
        self.assertEqual(self.tasks.legacy_source_pin_status(row, cached=True), 'eligible-queued')
        for name in ('split', 'deleted'):
            self.tasks.db.execute("INSERT INTO pipeline_state VALUES(?, '{}')", ('legacy-pin-status:' + name,))
        self.advance()
        self.successor(row)
        self.assertFalse(self.tasks.db.execute(
            "SELECT key FROM pipeline_state WHERE key GLOB 'legacy-pin-status:*'").fetchall())

    def test_local_policy_or_classifier_error_is_isolated(self):
        legacy = self.add('synthetic-legacy')
        split = self.add('synthetic-split', split=True)
        other = self.add('synthetic-other', kind='research')
        rows = [legacy, split, other]
        for error in (patch.object(control, 'current_policy_revision', side_effect=ValueError('missing git')),
                      patch.object(self.tasks, 'legacy_source_pin_status', side_effect=FileNotFoundError())):
            with error:
                self.assertEqual(local_run.selection(rows, tasks=self.tasks), [other, split])
                with self.assertRaisesRegex(ValueError, 'coordinator re-pin'):
                    local_run.target(rows, legacy['id'], tasks=self.tasks)

    def test_credit_wait_and_parked_probe(self):
        row = self.add('synthetic-wait')
        row = self.tasks.update(row['id'], 1, 'credit-wait', dict(credit_waiting=True, credit_wait_since=1))
        self.assertEqual(local_run.selection([row], tasks=self.tasks), [])
        with self.assertRaisesRegex(ValueError, 'coordinator re-pin'):
            local_run.target([row], row['id'], tasks=self.tasks)
        block = dict(since=1, last_probe_at=2, probe_task=row['id'])
        self.tasks.db.execute("INSERT INTO pipeline_state VALUES('credit_block',?)", (json.dumps(block),))
        with patch.object(control, 'request_binding', side_effect=ValueError()):
            _, log = self.advance()
        self.assertIn('legacy-pin-workflow-binding', log)
        self.assertEqual(self.tasks.get(row['id']), row)
        gate = control.CreditGate(self.ledger, dict(kinds={'shortnote': True}))
        self.assertEqual(gate.block, dict(block, probe_task=None))
        gate.park(row['id'])
        self.assertFalse(gate.allow(row))
        self.assertTrue(gate.allow(self.add('synthetic-next', split=True)))
        self.advance()
        self.assertTrue(self.successor(row)['data']['credit_waiting'])

    def test_cached_decisions_track_evidence_and_never_replace_writer_check(self):
        row = self.add('synthetic-parked')
        retry = self.add('synthetic-retry')
        self.tasks.update(retry['id'], 1, 'queued', dict(capacity_retries=1))
        self.tasks.db.execute('CREATE TABLE attempts(item TEXT PRIMARY KEY)')
        with patch.object(note_chain, 'call_native', wraps=note_chain.call_native) as native:
            def calls():
                return sum(c.kwargs.get('label') == 'Legacy source pin' for c in native.call_args_list)
            with patch.object(control, 'request_binding', side_effect=ValueError()):
                self.advance()
                self.assertEqual(calls(), 2)
                self.advance()
                self.assertEqual(local_run.selection(self.tasks.all(), tasks=self.tasks),
                                 [self.tasks.get(retry['id'])])
                self.assertEqual(calls(), 2)
                self.tasks.db.execute('INSERT INTO attempts VALUES(?)', (row['id'],))
                self.advance()
                self.assertEqual(calls(), 3)
                self.assertIn(row, local_run.selection(self.tasks.all(), tasks=self.tasks))
                self.tasks.db.execute('DELETE FROM attempts')
                self.advance()
                self.assertEqual(calls(), 4)
            self.advance()
            self.assertEqual(calls(), 5)
            self.successor(row)
            self.tasks.db.execute("UPDATE task_events SET data=? WHERE id=? AND revision=1",
                                  ('{"sent_receipt":{}}', retry['id']))
            self.advance()
            self.assertEqual(calls(), 6)

    def test_held_once_and_old_handles_retired_after_restore(self):
        row = self.hold(self.add('synthetic-hold'), agent_id='synthetic-agent',
                        response_id='synthetic-response', prompt='synthetic-prompt')
        _, log = self.advance()
        self.assertIn('legacy-source-pins queued=0 held=1', log)
        new = self.successor(row)
        self.assertEqual(new['state'], 'queued')
        self.assertEqual(new['data'], dict(queue_order=row['queue_order']))
        old = self.tasks.get(row['id'])
        self.assertTrue(old['data']['legacy_source_pin_recovered'])
        self.assertEqual(old['data']['result'], row['data']['result'])
        self.assertEqual(old['data']['agent_id'], 'synthetic-agent')
        self.hold(new, **new['data'])
        self.ledger.save(force=True)
        folder = self.root / 'restored'
        folder.mkdir()
        self.ledger = control.Ledger(self.ledger.releases, folder)
        self.tasks = self.ledger.tasks
        self.addCleanup(self.tasks.close)
        cma, _ = self.advance()
        self.assertEqual(cma.retired, ['synthetic-agent'])
        self.assertEqual(self.tasks.get(new['id'])['state'], 'held')
        self.assertEqual(len(self.tasks.all()), 2)

    def test_registered_uplift_keeps_inputs_parent_and_source_links(self):
        parent = self.add('synthetic-parent', inputs={'note_round': 'draft'})
        result = {'outcome': 'completed', 'artifacts': []}
        link = dict(task_id=parent['id'], result_hash=digest(result), purpose='shortnote-uplift')
        inputs = dict(automation_parent=link, previous_result=result, note_round='uplift',
                      owner_ids=['synthetic-owner'], result='synthetic-result',
                      previous_note='synthetic-previous', note_sources=[])
        row = self.add('synthetic-child', inputs=inputs)
        self.tasks.update(parent['id'], 1, 'round-complete', dict(result=result, continuation_id=row['id']))
        self.tasks.db.execute("INSERT INTO pipeline_sources VALUES('synthetic','fixture','{}',0,?)", (row['id'],))
        self.advance()
        new = self.successor(row)
        self.assertEqual(new['request']['inputs'], inputs)
        self.assertEqual(self.tasks.get(parent['id'])['data']['continuation_id'], new['id'])
        self.assertEqual(self.tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0], new['id'])

    def test_cap_no_capacity_pause_disable_and_no_legacy_claim(self):
        rows = [self.add('synthetic-' + str(i)) for i in range(control.LEGACY_SOURCE_PIN_LIMIT + 1)]
        self.advance(paused=True)
        self.advance(enabled=False)
        self.assertEqual(self.tasks.all(), rows)
        cma, _ = self.advance(slots=len(rows))
        self.assertEqual(len(cma.creates), control.LEGACY_SOURCE_PIN_LIMIT)
        self.assertEqual(self.tasks.get(rows[-1]['id']), rows[-1])
        self.advance()
        self.assertEqual(self.successor(rows[-1])['state'], 'queued')

    def test_synthetic_legacy_backlog_drains_without_changing_split_rows(self):
        originals = [self.add(f'synthetic-legacy-{i}') for i in range(45)]
        shapes = cases()
        for i in range(4):
            case = shapes['local-after-uplift' if i < 3 else 'local-after-cma']
            originals[i] = apply_case(self.tasks, originals[i], case)
        self.assertEqual([r['revision'] for r in originals[:4]], [4, 4, 4, 17])
        split = [self.add(f'synthetic-split-{i}', split=True) for i in range(441)]
        path = self.root / 'synthetic-backlog.sqlite3'
        self.tasks.snapshot(path)
        self.assertEqual(control.recover_legacy_pins_dry_run(path), {
            'eligible-queued': 41, 'eligible-held': 4, 'retained': {'split-binding': 441}, 'other-hold-reasons': {}})
        for remaining in (37, 29, 21, 13, 5, 0):
            self.advance()
            self.assertEqual(sum(r['state'] in {'queued', 'held'} and 'policy_revision' not in r['request']
                                 for r in self.tasks.all()), remaining)
        self.assertTrue(all(self.successor(row)['state'] == 'queued' for row in originals))
        for row in originals[:4]:
            self.assertNotIn('legacy_source_pin_recovered', self.successor(row)['data'])
            self.assertTrue(self.tasks.get(row['id'])['data']['legacy_source_pin_recovered'])
            self.assertEqual(self.tasks.get(row['id'])['data']['result'], row['data']['result'])
        self.assertEqual([self.tasks.get(row['id']) for row in split], split)
        before = self.tasks.all()
        self.advance()
        self.assertEqual(self.tasks.all(), before)

    def test_uplift_recovery_and_legacy_pin_have_independent_limits(self):
        from managed.automation import UPLIFT_HOLD
        uplifts = []
        for i in range(control.UPLIFT_RECOVERY_LIMIT):
            parent = self.add(f'synthetic-draft-{i}', inputs={'note_round': 'draft'})
            result = dict(outcome='completed', report='Synthetic draft')
            link = dict(task_id=parent['id'], result_hash=digest(result), purpose='shortnote-uplift')
            child = self.add(f'synthetic-uplift-{i}', inputs=dict(automation_parent=link,
                             previous_result=result, note_round='uplift'))
            data = dict(result=result, continuation_id=child['id'])
            self.tasks.update(parent['id'], 1, 'round-complete', data)
            self.tasks.update(parent['id'], 2, 'revising', data)
            uplifts.append(self.tasks.update(child['id'], 1, 'held', dict(reason=UPLIFT_HOLD)))
        legacy = [self.hold(self.add(f'synthetic-staging-{i}')) for i in range(control.LEGACY_SOURCE_PIN_LIMIT)]
        path = self.root / 'synthetic-uplifts.sqlite3'
        self.tasks.snapshot(path)
        counts = control.recover_legacy_pins_dry_run(path)
        self.assertEqual(counts['other-hold-reasons'], {'uplift-gate': len(uplifts)})
        self.assertEqual(counts['retained']['other-hold'], len(uplifts))
        self.advance()
        self.assertTrue(all(self.tasks.get(row['id'])['state'] == 'queued' for row in uplifts))
        self.assertTrue(all(self.successor(row)['state'] == 'queued' for row in legacy))
        self.advance()
        self.assertTrue(all(self.successor(row)['state'] == 'queued' for row in uplifts))

    def test_locked_recheck_and_rollback(self):
        row = apply_case(self.tasks, self.add('synthetic-race'), cases()['local-after-cma'])
        self.assertEqual(self.tasks.legacy_source_pin_status(row), 'eligible-held')
        self.tasks.db.execute('CREATE TABLE attempts(item TEXT PRIMARY KEY)')
        self.tasks.db.execute('INSERT INTO attempts VALUES(?)', (row['id'],))
        def repin():
            return self.tasks.repin(row['id'], row['revision'], WORKFLOW, ENGINE,
                                    reason=control.LEGACY_SOURCE_PIN, policy_revision=POLICY)
        with self.assertRaisesRegex(ValueError, 'not eligible'):
            repin()
        self.tasks.db.execute('DELETE FROM attempts')
        self.tasks.db.execute("""CREATE TEMP TRIGGER fail_pin BEFORE UPDATE ON tasks
                                 WHEN NEW.state='superseded' BEGIN SELECT RAISE(ABORT,'rollback'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'rollback'):
            repin()
        self.assertEqual(self.tasks.all(), [row])
        self.assertEqual(self.tasks.db.execute('SELECT count(*) FROM task_events').fetchone()[0], 17)
        self.tasks.db.execute('DROP TRIGGER fail_pin')
        pin = dict(workflow_hash=WORKFLOW, source_revision=ENGINE, policy_revision=POLICY)
        successor = 'shortnote-' + digest(dict(supersedes=row['id'], **pin))[:32]
        self.tasks.add(dict(row['request'], id=successor, **pin))
        before = self.tasks.all()
        with self.assertRaisesRegex(ValueError, 'successor already exists'):
            repin()
        self.assertEqual(self.tasks.all(), before)

    def test_dirty_or_missing_split_binding_defers_without_admission(self):
        row = self.add('synthetic-dirty')
        held = self.hold(self.add('synthetic-held'))
        for binding in (dict(source_revision=ENGINE, policy_revision=POLICY, workflow_hash='f'*64),
                        dict(source_revision=ENGINE, workflow_hash=WORKFLOW), FileNotFoundError()):
            with self.subTest(binding=binding), patch.object(control, 'request_binding') as read:
                if isinstance(binding, dict):
                    read.return_value = binding
                else:
                    read.side_effect = binding
                cma, _ = self.advance(slots=1)
                self.assertFalse(cma.creates)
                self.assertEqual(self.tasks.all(), [row, held])

    def test_parity_fixtures_and_read_only_counts(self):
        from collections import Counter
        from managed.automation import UPLIFT_HOLD
        expected = Counter()
        self.tasks.db.execute('CREATE TABLE attempts(item TEXT PRIMARY KEY)')
        self.tasks.db.execute('CREATE TABLE items(id TEXT PRIMARY KEY)')
        for case in cases().values():
            with self.subTest(name=case['name']):
                row = self.add(case['name'], kind=case.get('kind', 'shortnote'), split=case.get('split', False))
                row = apply_case(self.tasks, row, case)
                if case.get('live_successor'):
                    expected['split-binding'] += 1
                if case.get('attempted'):
                    self.tasks.db.execute('INSERT INTO attempts VALUES(?)', (row['id'],))
                if case.get('item'):
                    self.tasks.db.execute('INSERT INTO items VALUES(?)', (row['id'],))
                self.assertEqual(self.tasks.legacy_source_pin_status(row), case['expect'])
                if row['kind'] == 'shortnote':
                    expected[case['expect']] += 1
        reasons = {'uplift-gate': UPLIFT_HOLD, 'workflow-changed': control.WORKFLOW_CHANGED,
                   'workflow-pin-mismatch': control.WORKFLOW_PIN_MISMATCH,
                   'other-reason': 'Synthetic private reason', 'no-reason': None}
        breakdown = dict.fromkeys(reasons, 1)
        breakdown['agent-hold'] = expected['other-hold']
        for label, reason in reasons.items():
            row = self.add('synthetic-' + label)
            self.tasks.update(row['id'], 1, 'held', dict(reason=reason) if reason else {})
            expected['other-hold'] += 1
        path = self.root / 'synthetic #snapshot?.sqlite3'
        self.tasks.snapshot(path)
        before = path.read_bytes(), path.stat().st_mtime_ns, set(self.root.iterdir())
        reader = Tasks(path, read_only=True)
        try:
            self.assertEqual(reader.db.execute('PRAGMA query_only').fetchone()[0], 1)
            with self.assertRaises(sqlite3.OperationalError):
                reader.db.execute('DELETE FROM tasks')
        finally:
            reader.close()
        with patch.object(control, 'Releases') as releases, patch.dict(os.environ, OUTREACH_PUBLIC_LOG='1'), \
                redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
            self.assertIsNone(control.main(['recover-legacy-pins', '--dry-run', '--ledger', str(path)]))
        releases.assert_not_called()
        self.assertEqual(err.getvalue(), '')
        self.assertEqual(json.loads(out.getvalue()), {
            'eligible-queued': expected.pop('eligible-queued'), 'eligible-held': expected.pop('eligible-held'),
            'retained': dict(expected), 'other-hold-reasons': breakdown})
        self.assertEqual((path.read_bytes(), path.stat().st_mtime_ns, set(self.root.iterdir())), before)

    def test_dry_run_refuses_journal_sidecars_without_touching_them(self):
        path = self.root / 'synthetic-snapshot.sqlite3'
        self.tasks.snapshot(path)
        before = path.read_bytes()
        for suffix in ('-journal', '-wal'):
            with self.subTest(suffix=suffix):
                sidecar = Path(str(path) + suffix)
                sidecar.write_bytes(b'synthetic')
                with self.assertRaisesRegex(ValueError, 'standalone'):
                    control.recover_legacy_pins_dry_run(path)
                self.assertEqual(sidecar.read_bytes(), b'synthetic')
                self.assertEqual(path.read_bytes(), before)
                sidecar.unlink()

    def test_dry_run_sanitizes_errors_and_never_creates_missing_ledger(self):
        path = self.root / 'synthetic-missing.sqlite3'
        with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
            self.assertEqual(control.main(['recover-legacy-pins', '--dry-run', '--ledger', str(path)]), 1)
        self.assertFalse(path.exists())
        self.assertEqual(out.getvalue(), '')
        self.assertNotIn('synthetic-missing', err.getvalue())
