"""Synthetic committed/live checkpoints exercise real staging and writer ingest."""
import copy
import hashlib
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fixture_config import test_config
from managed import control, local_run, operator_snapshot, thread_staging
from managed.queue import canonical, digest
from test_local_run import LocalReleases
from test_tasks import request, use_fixture_workflow_revisions


class OperatorSnapshotTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / 'tables').mkdir()
        for name, value in {
            'contacts': {'contacts': [{'id': 'scholar-a', 'name': 'Dr. Example',
                                       'email': 'scholar@example.invalid'}]},
            'refusals': {'refusals': []}, 'submissions': {'papers': []},
            'decisions': {'owner_controlled_threads': [], 'rules': []},
            'threads': {'lines': []},
        }.items():
            (self.root / 'tables' / (name + '.json')).write_text(canonical(value))
        self.remote = LocalReleases()
        folder = self.root / 'writer'
        folder.mkdir()
        self.ledger = control.Ledger(self.remote, folder)
        self.addCleanup(self.ledger.tasks.close)
        self.enterContext(patch.object(control, 'ROOT', self.root))
        self.enterContext(patch.object(control, 'load_config', return_value=test_config()))
        self.enterContext(patch.object(control, 'review_key', return_value='fixture-key'))
        self.enterContext(patch.object(control, 'Releases', return_value=self.remote))
        self.enterContext(patch('managed.thread_staging.source_head', return_value='b' * 40))
        self.download = self.enterContext(patch.object(self.remote, 'download', wraps=self.remote.download))

    def update(self, task_id, state, data):
        row = self.ledger.tasks.get(task_id)
        return self.ledger.tasks.update(task_id, row['revision'], state, data)

    def committed(self):
        self.ledger.run_id = 'finished-run'
        self.ledger.save(force=True)
        self.committed_name = self.remote.body['snapshot']['name']
        self.ledger.run_id = 'active-run'

    def publish(self):
        self.ledger.save(force=True)
        self.live_name = self.remote.body['snapshot']['name']
        self.assertEqual(self.remote.body['run_history'][0]['name'], self.committed_name)
        self.download.reset_mock()

    def snapshot_downloads(self):
        return [call.args[0] for call in self.download.call_args_list if call.args[0].startswith('state-')]

    def cli(self, *args):
        with redirect_stdout(io.StringIO()) as output:
            control.main(list(args))
        return json.loads(output.getvalue())

    def read(self, probe=None):
        folder = tempfile.TemporaryDirectory(dir=self.root)
        self.addCleanup(folder.cleanup)
        ledger = operator_snapshot.read(self.remote, folder.name, probe)
        self.addCleanup(ledger.tasks.close)
        return ledger

    def result(self, task_id='job-1'):
        return {'schema_version': 1, 'task_id': task_id, 'outcome': 'completed',
                'report': 'Synthetic checked result', 'artifacts': [], 'packet': None}

    def review(self, row):
        return control.sign_review({'binding': self.ledger.tasks.review_binding(row),
            'reviewer': 'local-claude-loop', 'verdict': 'PASS',
            'reason': 'Synthetic independent check', 'evidence_ref': 'fixture:review'}, 'fixture-key')

    def test_three_operators_share_committed_bytes_as_live_advances_and_writer_reads_live(self):
        self.ledger.tasks.add(request())
        self.committed()
        for index in range(3):
            self.update('job-1', 'running', {'agent_id': 'synthetic-agent', 'step': index})
            self.publish()
            snapshot = self.read()
            self.assertEqual(snapshot.current, self.committed_name)
            self.assertEqual(snapshot.snapshot, self.remote.body['run_history'][0])
            self.assertEqual(snapshot.tasks.get('job-1')['state'], 'queued')
            self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        with tempfile.TemporaryDirectory(dir=self.root) as folder:
            writer = control.Ledger(self.remote, folder)
            try:
                self.assertEqual(writer.current, self.live_name)
                self.assertEqual(writer.tasks.get('job-1')['data']['step'], 2)
            finally:
                writer.tasks.close()

    def test_bootstrap_without_history_reads_live_once(self):
        self.ledger.tasks.add(request())
        self.ledger.save(force=True)
        self.download.reset_mock()
        self.assertEqual(self.read().current, self.remote.body['snapshot']['name'])
        self.assertEqual(len(self.snapshot_downloads()), 1)

    def test_inventory_entrypoints_read_committed_without_staging_or_pointer_writes(self):
        self.ledger.tasks.add(request())
        self.committed()
        self.update('job-1', 'running', {'agent_id': 'synthetic-agent'})
        self.publish()
        pointer = copy.deepcopy(self.remote.body)
        assets = copy.deepcopy(self.remote.assets)
        for args in [('status',), ('status', '--compact'), ('work',), ('reviews',), ('exceptions',)]:
            with self.subTest(args=args):
                self.download.reset_mock()
                self.cli(*args)
                self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        self.download.reset_mock()
        with redirect_stdout(io.StringIO()) as output:
            local_run.main(['list'])
        self.assertIn('job-1\tresearch\tscholar-a\tqueued', output.getvalue())
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        self.assertEqual(self.remote.body, pointer)
        self.assertEqual(self.remote.assets, assets)

    def test_local_batch_from_stale_committed_rejects_claimed_task_and_accepts_unclaimed_task(self):
        for task_id in ('job-1', 'job-2'):
            self.ledger.tasks.add(request(task_id))
        self.committed()
        self.update('job-1', 'running', {'agent_id': 'synthetic-agent'})
        self.publish()
        def execute(row, releases, directory, config, capacity, **_options):
            directory.mkdir(parents=True, exist_ok=True)
            envelope = control.sign_review({'schema_version': 1, 'task_id': row['id'],
                'task_revision': row['revision'], 'request_hash': row['request_hash'],
                'executor': 'local-codex', 'session_id': 'fixture-session', 'context': {},
                'result': self.result(row['id'])}, 'fixture-key')
            return control.stage(envelope, 'local-result', releases, directory)
        with patch.object(local_run, 'execute', side_effect=execute), redirect_stdout(io.StringIO()):
            local_run.main(['run', '--task', 'job-1', '--task', 'job-2', '--workspace', str(self.root)])
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        errors = self.ledger.ingest('fixture-key')
        self.assertEqual(len(errors), 1)
        self.assertIn('revision is stale', errors[0]['error'])
        self.assertEqual(self.ledger.tasks.get('job-1')['state'], 'running')
        self.assertEqual(self.ledger.tasks.get('job-2')['state'], 'awaiting-review')

    def test_local_target_created_during_run_falls_back_then_ingests(self):
        self.committed()
        self.ledger.tasks.add(request())
        self.publish()
        snapshot = self.read(lambda tasks: local_run.target(tasks.all(), 'job-1'))
        self.assertEqual(snapshot.current, self.live_name)
        self.assertEqual(self.snapshot_downloads(), [self.committed_name, self.live_name])
        row = snapshot.tasks.get('job-1')
        envelope = control.sign_review({'schema_version': 1, 'task_id': row['id'],
            'task_revision': row['revision'], 'request_hash': row['request_hash'],
            'executor': 'local-codex', 'session_id': 'fixture-session', 'context': {},
            'result': self.result()}, 'fixture-key')
        control.stage(envelope, 'local-result', self.remote, self.root)
        self.assertEqual(self.ledger.ingest('fixture-key'), [])
        self.assertEqual(self.ledger.tasks.get('job-1')['state'], 'awaiting-review')

    def test_review_preflight_from_stale_committed_cannot_approve_changed_result(self):
        self.ledger.tasks.add(request())
        row = self.update('job-1', 'awaiting-review', {'result': self.result()})
        envelope = self.review(row)
        self.committed()
        self.update('job-1', 'awaiting-review', {'result': {**self.result(), 'report': 'Changed live result'}})
        self.publish()
        control.submit_review(envelope, self.remote, self.root)
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('obsolete result', error['error'])
        self.assertEqual(self.ledger.tasks.get('job-1')['state'], 'awaiting-review')

    def test_review_stale_only_by_cleanup_still_ingests(self):
        self.ledger.tasks.add(request())
        row = self.update('job-1', 'awaiting-review', {'result': self.result()})
        envelope = self.review(row)
        self.committed()
        self.update('job-1', 'awaiting-review', {**row['data'], 'cleanup': {'stopped': True}})
        self.publish()
        control.submit_review(envelope, self.remote, self.root)
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        self.assertEqual(self.ledger.ingest('fixture-key'), [])
        self.assertEqual(self.ledger.tasks.get('job-1')['state'], 'approved')

    def test_review_newly_awaiting_or_new_result_falls_back_and_ingests(self):
        for initial in ('absent', 'queued', 'awaiting-review'):
            with self.subTest(initial=initial):
                task_id = 'new-' + initial
                if initial != 'absent':
                    self.ledger.tasks.add(request(task_id))
                if initial == 'awaiting-review':
                    self.update(task_id, initial, {'result': self.result(task_id)})
                self.committed()
                if initial == 'absent':
                    self.ledger.tasks.add(request(task_id))
                row = self.update(task_id, 'awaiting-review', {
                    'result': {**self.result(task_id), 'report': 'Produced this tick'}})
                self.publish()
                control.submit_review(self.review(row), self.remote, self.root)
                self.assertEqual(self.snapshot_downloads(), [self.committed_name, self.live_name])
                self.assertEqual(self.ledger.ingest('fixture-key'), [])
                self.assertEqual(self.ledger.tasks.get(task_id)['state'], 'approved')

    def test_decision_from_stale_inventory_is_rechecked_at_ingest(self):
        self.ledger.tasks.add(request(kind='reply'))
        result = {'outcome': 'needs-decision', 'packet': None, 'routing': {
            'mail': 'owner', 'questions': [{'id': 'meeting', 'question': 'Meet?'}]}}
        self.update('job-1', 'awaiting-user', {'result': result})
        self.committed()
        self.update('job-1', 'answered-by-mail', {'result': result})
        self.publish()
        observed = self.read().tasks.get('job-1')
        envelope = control.sign_review({'schema_version': 1, 'task_id': observed['id'],
            'result_hash': digest(observed['data']['result']), 'reviewer': 'local-claude-loop',
            'action': 'close', 'reason': 'Synthetic decision', 'evidence_ref': 'fixture:decision'}, 'fixture-key')
        source = self.root / 'decision.json'
        source.write_text(canonical(envelope))
        self.cli('decision', str(source))
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('not awaiting a user decision', error['error'])
        self.assertEqual(self.ledger.tasks.get('job-1')['state'], 'answered-by-mail')

    def test_inbound_stale_coverage_is_rechecked_at_ingest(self):
        self.committed()
        covering = thread_staging.build_inbound_request('in@example.invalid', 'scholar-a',
                                                        'Existing selection', self.root, 'b' * 40)
        self.ledger.tasks.add(covering)
        self.publish()
        thread_staging.stage_inbound('in@example.invalid', 'scholar-a', 'New selection',
                                    self.root, self.remote, self.root)
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('already covered', error['error'])
        self.assertEqual(len(self.ledger.tasks.all()), 1)

    def test_thread_request_from_stale_inventory_cannot_replace_current_immutable_request(self):
        record = {'id': 'synthetic-thread', 'stage': 'exchange', 'ball': 'us',
                  'correspondent': {'name': 'Dr. Example', 'email': 'scholar@example.invalid'}}
        (self.root / 'tables/threads.json').write_text(canonical({'lines': [record]}))
        self.committed()
        value = thread_staging.build_request('synthetic-thread', 'reply', '', self.root, 'b' * 40)
        conflicting = copy.deepcopy(value)
        conflicting['inputs']['instructions'] += ' Already bound to different synthetic inputs.'
        self.ledger.tasks.add(conflicting)
        self.publish()
        self.assertEqual(self.read().tasks.all(), [])
        thread_staging.stage_thread('synthetic-thread', 'reply', '', self.root, self.remote, self.root)
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('Task ID already has different inputs', error['error'])
        self.assertEqual(self.ledger.tasks.get(value['id'])['request'], conflicting)

    def test_inbound_coverage_finished_this_run_falls_back_then_ingests(self):
        covering = thread_staging.build_inbound_request('in@example.invalid', 'scholar-a',
                                                        'Existing selection', self.root, 'b' * 40)
        self.ledger.tasks.add(covering)
        self.committed()
        self.update(covering['id'], 'no-reply', {})
        self.publish()
        thread_staging.stage_inbound('in@example.invalid', 'scholar-a', 'New selection',
                                    self.root, self.remote, self.root)
        self.assertEqual(self.snapshot_downloads(), [self.committed_name, self.live_name])
        self.assertEqual(self.ledger.ingest('fixture-key'), [])
        self.assertEqual(len(self.ledger.tasks.all()), 2)

    def test_requeue_failed_stale_revision_is_rejected(self):
        self.ledger.tasks.add(request())
        self.update('job-1', 'failed', {'reason': 'Synthetic failure'})
        self.committed()
        self.update('job-1', 'failed', {'reason': 'Changed failure'})
        self.publish()
        self.cli('requeue-failed', '--task', 'job-1', '--reason', 'Synthetic retry')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('revision changed', error['error'])

    def test_recovery_entrypoints_fall_back_for_new_tasks_and_ingest_current_bindings(self):
        for action, state, data in [
            ('requeue-large', 'failed', {'error_class': 'request-too-large'}),
            ('requeue-failed', 'failed', {'reason': 'Synthetic failure'}),
            ('task-clear-check', 'failed', {'cleanup': {'operator_check': {'reason': 'Synthetic check'}}}),
            ('independent-review-reset', 'awaiting-review', {'hosted_review': {
                'phase': 'needs_attention', 'cleanup_complete': True}}),
        ]:
            with self.subTest(action=action):
                self.committed()
                self.ledger.tasks.add(request(action))
                self.update(action, state, data)
                self.publish()
                args = [action, '--task', action]
                if action != 'requeue-large':
                    args += ['--reason', 'Synthetic acknowledgement']
                self.cli(*args)
                self.assertEqual(self.snapshot_downloads(), [self.committed_name, self.live_name])
                self.assertEqual(self.ledger.ingest('fixture-key'), [])

    def test_requeue_large_rechecks_current_failure_eligibility(self):
        self.ledger.tasks.add(request())
        self.update('job-1', 'failed', {'error_class': 'request-too-large'})
        self.committed()
        self.update('job-1', 'running', {'agent_id': 'synthetic-agent'})
        self.publish()
        self.cli('requeue-large', '--task', 'job-1')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('Only failed', error['error'])

    def test_cleanup_task_stale_check_is_rejected(self):
        self.ledger.tasks.add(request())
        self.update('job-1', 'failed', {'cleanup': {'operator_check': {'reason': 'Original check'}}})
        self.committed()
        self.update('job-1', 'failed', {'cleanup': {'operator_check': {'reason': 'Changed check'}}})
        self.publish()
        self.cli('task-clear-check', '--task', 'job-1', '--reason', 'Synthetic acknowledgement')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('check changed', error['error'])

    def test_cleanup_pool_stale_check_is_rejected(self):
        def pool(reason):
            self.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                ('sandbox_pool_cleanup', canonical([{'sandbox_id': 'sbx_synthetic',
                                                    'operator_check': {'reason': reason}}])))
        pool('Original check')
        self.committed()
        pool('Changed check')
        self.publish()
        self.cli('pool-clear-check', '--sandbox', 'sbx_synthetic', '--reason', 'Synthetic acknowledgement')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('check changed', error['error'])

    def test_independent_review_reset_stale_run_is_rejected(self):
        self.ledger.tasks.add(request())
        self.update('job-1', 'awaiting-review', {'hosted_review': {
            'phase': 'needs_attention', 'cleanup_complete': True, 'attempt': 1}})
        self.committed()
        self.update('job-1', 'awaiting-review', {'hosted_review': {
            'phase': 'needs_attention', 'cleanup_complete': True, 'attempt': 2}})
        self.publish()
        self.cli('independent-review-reset', '--task', 'job-1', '--reason', 'Synthetic reset')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('Parked review changed', error['error'])

    def test_submission_review_stale_result_is_rejected(self):
        value = request(kind='submission')
        value['inputs'] = {'submission_round': 'finalize', 'paper': {'id': 'synthetic-paper'}}
        self.ledger.tasks.add(value)
        self.update('job-1', 'submission-ready', {'result': self.result(), 'awaiting_operator_review': True})
        self.committed()
        self.update('job-1', 'submission-ready', {
            'result': {**self.result(), 'report': 'Changed final result'}, 'awaiting_operator_review': True})
        self.publish()
        self.cli('request-submission-review', '--paper', 'synthetic-paper')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('obsolete result', error['error'])

    def test_draft_revision_stale_packet_is_rejected(self):
        packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        self.ledger.tasks.add(request(kind='reply'))
        def draft(packet):
            return {'result': {'packet': packet}, 'draft_receipt': {
                'content_hash': digest(packet), 'remote_id': 'synthetic-draft'}}
        self.update('job-1', 'owner-draft', draft(packet))
        self.committed()
        self.update('job-1', 'owner-draft', draft({**packet, 'body': 'Changed live letter'}))
        self.publish()
        source = self.root / 'packet.json'
        source.write_text(canonical({**packet, 'body': 'Synthetic operator revision'}))
        self.cli('stage-draft-revision', '--task', 'job-1', '--packet', str(source), '--reason', 'Synthetic edit')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('obsolete draft receipt', error['error'])

    def test_mathesis_selection_stale_review_is_rejected_at_ingest(self):
        from managed import mathesis_delivery
        directory = self.root / 'handoff'
        directory.mkdir()
        raw = b'Synthetic scientific source; no real correspondence.\n'
        (directory / 'note.tex').write_bytes(raw)
        handoff = {'schema_version': 'outreach-mathesis-handoff.v1', 'private_correspondence_included': False,
            'source_note': {'id': 'synthetic-note', 'revision': 1, 'title': 'Synthetic result',
                'abstract': 'Synthetic scope', 'creators': [{'name': 'Synthetic Author'}],
                'problem_ids': ['synthetic-problem'], 'evidence_url': 'https://example.invalid/source',
                'license': 'CC0-1.0'}, 'files': {'note.tex': hashlib.sha256(raw).hexdigest()}}
        (directory / 'handoff.json').write_text(canonical(handoff))
        artifacts = [{'release_tag': 'outreach-task-job-1', 'name': name,
                      'bytes': (directory / name).stat().st_size,
                      'sha256': hashlib.sha256((directory / name).read_bytes()).hexdigest(), 'role': role}
                     for name, role in [('note.tex', 'note-tex'), ('handoff.json', 'handoff')]]
        self.ledger.tasks.add(request(kind='mathesis'))
        result = {**self.result(), 'artifacts': artifacts}
        row = self.update('job-1', 'awaiting-review', {'result': result})
        self.ledger.tasks.verdict(self.review(row), 'fixture-key')
        self.committed()
        changed = {**result, 'report': 'Changed live scientific result'}
        row = self.update('job-1', 'awaiting-review', {'result': changed})
        self.ledger.tasks.verdict(self.review(row), 'fixture-key')
        self.publish()
        choices = {'decision_ref': 'fixture:author-choice', 'processing_consent': 'synthetic-consent',
                   'ai_disclosure': {'level': 'assisted', 'statement': 'Synthetic fixture'},
                   'purpose': 'review_only', 'source_file': 'note.tex'}
        source = self.root / 'choices.json'
        source.write_text(canonical(choices))
        self.cli('stage-mathesis', '--task', 'job-1', '--directory', str(directory), '--decisions', str(source))
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('differs from the reviewed task', error['error'])
        self.assertNotIn('mathesis_delivery', self.ledger.tasks.get('job-1')['data'])

    def test_journal_resolution_stale_scope_is_rejected_at_ingest(self):
        asset = {'id': 123, 'name': 'send-journal-synthetic.json', 'digest': 'sha256:' + 'a' * 64}
        key = 'send-journal-quarantine:' + hashlib.sha256(control.input_identity(asset).encode()).hexdigest()
        entry = {'asset': asset, 'validated': False, 'task_id': None}
        self.ledger.tasks.add(request(kind='reply'))
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (key, canonical(entry)))
        self.committed()
        self.ledger.tasks.add(request('job-2', kind='reply'))
        self.publish()
        self.cli('send-journal-resolve', '--quarantine', key, '--all-mail-tasks', '--reason', 'Synthetic resolution')
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])
        error, = self.ledger.ingest('fixture-key')
        self.assertIn('every possibly affected mail identity', error['error'])
        self.assertIsNotNone(self.ledger.tasks.db.execute(
            'SELECT 1 FROM pipeline_state WHERE key=?', (key,)).fetchone())

    def test_live_fallback_keeps_missing_asset_retry_and_partial_cleanup(self):
        self.committed()
        self.ledger.tasks.add(request())
        self.publish()
        download = self.remote.download
        calls = []
        def disappearing(name, folder):
            calls.append(name)
            self.assertFalse((Path(folder) / name).exists())
            if calls == [self.committed_name, self.live_name]:
                (Path(folder) / name).write_bytes(b'partial')
                raise RuntimeError('Not Found (HTTP 404)')
            return download(name, folder)
        with patch.object(self.remote, 'download', side_effect=disappearing):
            snapshot = self.read(lambda tasks: local_run.target(tasks.all(), 'job-1'))
        self.assertEqual(snapshot.current, self.live_name)
        self.assertEqual(calls, [self.committed_name, self.live_name, self.live_name])

    def test_both_sources_stop_after_three_missing_attempts(self):
        self.ledger.tasks.add(request())
        self.committed()
        self.update('job-1', 'running', {})
        self.publish()
        for operator in (False, True):
            with self.subTest(committed=operator), tempfile.TemporaryDirectory(dir=self.root) as folder, \
                    patch.object(self.remote, 'release', wraps=self.remote.release) as pointer, \
                    patch.object(self.remote, 'download', side_effect=RuntimeError('HTTP 404')) as download:
                with self.assertRaisesRegex(RuntimeError, 'HTTP 404'):
                    control.Ledger(self.remote, folder, operator_read=operator)
                self.assertEqual(pointer.call_count, control.SNAPSHOT_READ_ATTEMPTS)
                self.assertEqual(download.call_count, control.SNAPSHOT_READ_ATTEMPTS)
                expected = self.committed_name if operator else self.live_name
                self.assertEqual([call.args[0] for call in download.call_args_list], [expected] * 3)

    def test_missing_retry_refreshes_and_reselects_committed_source(self):
        self.ledger.tasks.add(request())
        self.committed()
        self.update('job-1', 'running', {'agent_id': 'synthetic-agent'})
        self.publish()
        older = copy.deepcopy(self.remote.release())
        missing = json.loads(older['body'])
        missing['run_history'][0]['name'] = 'state-pruned.sqlite3'
        older['body'] = canonical(missing)
        download = self.remote.download
        def disappearing(name, folder):
            if name == 'state-pruned.sqlite3':
                (Path(folder) / name).write_bytes(b'partial')
                raise RuntimeError('no assets match the file pattern')
            return download(name, folder)
        with patch.object(self.remote, 'release', side_effect=[older, self.remote.release()]), \
                patch.object(self.remote, 'download', side_effect=disappearing):
            self.assertEqual(self.read().current, self.committed_name)
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])

    def test_committed_checksum_mismatch_never_uses_live(self):
        self.ledger.tasks.add(request())
        self.committed()
        self.update('job-1', 'running', {})
        self.publish()
        self.remote.assets[self.committed_name] = b'Corrupt synthetic checkpoint'
        with patch.object(self.remote, 'release', wraps=self.remote.release) as pointer:
            with self.assertRaisesRegex(ValueError, 'Control snapshot mismatch'):
                self.read()
        self.assertEqual(pointer.call_count, 1)
        self.assertEqual(self.snapshot_downloads(), [self.committed_name])

    def test_fallback_live_checksum_mismatch_fails_closed(self):
        self.committed()
        self.ledger.tasks.add(request())
        self.publish()
        self.remote.assets[self.live_name] = b'Corrupt synthetic live checkpoint'
        with self.assertRaisesRegex(ValueError, 'Control snapshot mismatch'):
            self.read(lambda tasks: local_run.target(tasks.all(), 'job-1'))
        self.assertEqual(self.snapshot_downloads(), [self.committed_name, self.live_name])


if __name__ == '__main__':
    unittest.main()
