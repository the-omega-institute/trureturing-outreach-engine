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

from managed import control, local_run
from managed.queue import digest
from managed.tasks import Tasks
from test_tasks import CMA, Releases


REPORT = 'Source staging incomplete: missing required path managed/config.example.json'
ENGINE, POLICY, WORKFLOW = 'b' * 40, 'c' * 40, 'd' * 64
CASES = Path(__file__).resolve().parents[2] / 'rust/parity/legacy_source_pins.json'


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
        self.assertEqual(local_run.selection(self.tasks.all()), [split, other])
        with self.assertRaisesRegex(ValueError, 'coordinator re-pin'):
            local_run.target(self.tasks.all(), row['id'])
        with patch.object(control, 'current_policy_revision', return_value=None):
            self.assertEqual(local_run.target(self.tasks.all(), row['id']), row)
            self.assertIn(row, local_run.selection(self.tasks.all()))
        self.advance()
        self.assertIn(self.successor(row), local_run.selection(self.tasks.all()))

    def test_held_once_and_old_handles_retired_after_restore(self):
        row = self.hold(self.add('synthetic-hold'), agent_id='synthetic-agent',
                        response_id='synthetic-response', prompt='synthetic-prompt')
        _, log = self.advance()
        self.assertIn('legacy-source-pins queued=0 held=1', log)
        new = self.successor(row)
        self.assertEqual(new['state'], 'queued')
        self.assertEqual(new['data'], dict(queue_order=row['queue_order'], legacy_source_pin_recovered=True))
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
        for i in range(4):
            originals[i] = self.hold(originals[i])
        split = [self.add(f'synthetic-split-{i}', split=True) for i in range(441)]
        path = self.root / 'synthetic-backlog.sqlite3'
        self.tasks.snapshot(path)
        self.assertEqual(control.recover_legacy_pins_dry_run(path), {
            'eligible-queued': 41, 'eligible-held': 4, 'retained': {'split-binding': 441}})
        for remaining in (37, 29, 21, 13, 5, 0):
            self.advance()
            self.assertEqual(sum(r['state'] in {'queued', 'held'} and 'policy_revision' not in r['request']
                                 for r in self.tasks.all()), remaining)
        self.assertTrue(all(self.successor(row)['state'] == 'queued' for row in originals))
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
        self.advance()
        self.assertTrue(all(self.tasks.get(row['id'])['state'] == 'queued' for row in uplifts))
        self.assertTrue(all(self.successor(row)['state'] == 'queued' for row in legacy))
        self.advance()
        self.assertTrue(all(self.successor(row)['state'] == 'queued' for row in uplifts))

    def test_locked_recheck_and_rollback(self):
        row = self.hold(self.add('synthetic-race'))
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
        self.assertEqual(self.tasks.db.execute('SELECT count(*) FROM task_events').fetchone()[0], 2)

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
        expected = Counter()
        self.tasks.db.execute('CREATE TABLE attempts(item TEXT PRIMARY KEY)')
        self.tasks.db.execute('CREATE TABLE items(id TEXT PRIMARY KEY)')
        for case in json.loads(CASES.read_text()):
            with self.subTest(name=case['name']):
                row = self.add(case['name'], kind=case.get('kind', 'shortnote'), split=case.get('split', False))
                for state in case.get('history', []):
                    row = self.tasks.update(row['id'], row['revision'], state, {})
                if case['state'] == 'held':
                    row = self.hold(row, **case.get('data', {}))
                    if 'result' in case:
                        row['data']['result'].update(case['result'])
                        row = self.tasks.update(row['id'], row['revision'], 'held', row['data'])
                elif 'data' in case:
                    row = self.tasks.update(row['id'], row['revision'], 'queued', case['data'])
                if case.get('attempted'):
                    self.tasks.db.execute('INSERT INTO attempts VALUES(?)', (row['id'],))
                if case.get('item'):
                    self.tasks.db.execute('INSERT INTO items VALUES(?)', (row['id'],))
                self.assertEqual(self.tasks.legacy_source_pin_status(row), case['expect'])
                if row['kind'] == 'shortnote':
                    expected[case['expect']] += 1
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
            'retained': dict(expected)})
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
