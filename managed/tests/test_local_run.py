"""Local execution uses immutable task inputs and the coordinator's trust boundary."""
import copy
from contextlib import nullcontext, redirect_stderr, redirect_stdout
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fixture_config import test_config
from fixture_config import use_cli_config
from managed import control, local_run
from managed.queue import canonical, digest
from test_tasks import CMA, Releases, request, use_fixture_workflow_revisions


class LocalReleases(Releases):
    repo = 'fixture/repo'
    tag = 'outreach-control'

    def __init__(self):
        super().__init__()
        self.files = {}
        self.corrupt = False

    def ensure(self):
        pass

    def preserve_task(self, path, tag):
        self.files[tag, path.name] = path.read_bytes()

    def run(self, *args):
        raw = self.files[args[2], args[args.index('--pattern') + 1]]
        if self.corrupt:
            raw = b'x' * len(raw)
        (Path(args[args.index('--dir') + 1]) / args[args.index('--pattern') + 1]).write_bytes(raw)


class LocalRunTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.temp = tempfile.TemporaryDirectory()
        self.directory = Path(self.temp.name)
        self.remote = LocalReleases()
        self.ledger = control.Ledger(self.remote, self.directory)
        self.row = self.ledger.tasks.add(request())
        self.result = {'schema_version': 1, 'task_id': 'job-1', 'outcome': 'completed',
                       'report': 'Checked the selected question.', 'artifacts': [], 'packet': None}

    def tearDown(self):
        self.ledger.tasks.close()
        self.temp.cleanup()

    def envelope(self, **changes):
        value = {'schema_version': 1, 'task_id': self.row['id'], 'task_revision': self.row['revision'],
                 'request_hash': self.row['request_hash'], 'executor': 'local-codex',
                 'session_id': 'fixture-session', 'context': {}, 'result': copy.deepcopy(self.result)}
        value.update(changes)
        return control.sign_review(value, 'fixture-key')

    def failed_row(self, *, retired=True, suggested='local-codex'):
        data = {**self.row['data'], 'agent_id': 'agt-failed', 'response_id': 'resp-failed',
                'command_key': 'command-failed',
                'recovery': {'status': 'needs-operator', 'error_class': 'request-too-large',
                             'suggested_exit': suggested, 'reason': 'Take over this failed task'},
                'cleanup': {'stopped': retired, 'deleted': retired}}
        self.row = self.ledger.tasks.update(self.row['id'], self.row['revision'], 'failed', data)
        return self.row

    def takeover_envelope(self, **changes):
        row = self.row
        value = {'takeover': True,
                 'failed_execution': local_run.failed_execution_identity(row)}
        value.update(changes)
        value = self.envelope(**value)
        return value

    def stage(self, envelope):
        name = 'local-result-' + digest(envelope) + '.json'
        self.remote.assets[name] = canonical(envelope).encode()
        return name

    def polished(self, name, kind, original, polished):
        directory = self.directory / ('polish-' + name)
        (directory / 'polish').mkdir(parents=True)
        (directory / 'polish' / 'body.txt').write_text(polished)
        result = {**copy.deepcopy(self.result), 'packet': {'body': original}}
        return local_run.polish(result, directory, {}, kind), directory

    def test_firstcontact_polish_keeps_the_required_closing_and_signature(self):
        # 2026-12-05: the polish brief said "no affiliation lines", so a local first
        # contact lost the required signature line and its PASS was rejected.
        def gate(body, packet):
            control.require(body.rstrip().endswith('Wenlin and Haobo\nAffiliation'), 'closing')
        signed = 'Dear Dr. Example,\n\nResult.\n\nBest regards,\nWenlin and Haobo\nAffiliation'
        stripped = 'Dear Dr. Example,\n\nThe result.\n\nBest regards,\nWenlin and Haobo'
        kept = 'Dear Dr. Example,\n\nThe result.\n\nBest regards,\nWenlin and Haobo\nAffiliation'
        with patch('managed.control.firstcontact_review_body_gate', side_effect=gate):
            result, directory = self.polished('stripped', 'firstcontact', signed, stripped)
            self.assertEqual(result['packet']['body'], signed)
            self.assertIn('closing', (directory / 'polish' / 'skipped.txt').read_text())
            result, directory = self.polished('kept', 'firstcontact', signed, kept)
            self.assertEqual(result['packet']['body'], kept)
            self.assertFalse((directory / 'polish' / 'skipped.txt').exists())
            # A reply keeps its ordinary ending and has no first-contact closing guard.
            result, _ = self.polished('reply', 'reply', signed, stripped)
            self.assertEqual(result['packet']['body'], stripped)
        self.assertIn('affiliation line', local_run.ENDINGS['firstcontact'])
        self.assertIn('no affiliation lines', local_run.ENDINGS['reply'])

    def test_list_mail_first_oldest_first_and_only_unstarted(self):
        tasks = self.ledger.tasks
        reply = tasks.add(request('reply-old', 'other', 'reply'))
        first = tasks.add(request('first-new', 'third', 'firstcontact'))
        waiting = tasks.add(request('credit-wait', 'fourth', 'reply'))
        tasks.update(waiting['id'], 1, 'credit-wait', {'credit_waiting': True})
        for index, field in enumerate(('agent_id', 'create_key', 'command_key', 'response_id', 'prompt', 'result', 'review')):
            row = tasks.add(request('started-' + str(index), 'x', 'reply'))
            tasks.update(row['id'], 1, 'queued', {field: 'retained-handle'})
        done = tasks.add(request('done', 'x', 'reply'))
        tasks.update(done['id'], 1, 'awaiting-review', {'result': {}})
        parent = tasks.add(request('parent', 'other', 'reply'))
        tasks.update(parent['id'], 1, 'revising', {'continuation_id': reply['id'], 'result': {}})
        created = {'reply-old': 1, 'first-new': 2, 'credit-wait': 3, 'job-1': 0}
        rows = tasks.all()
        self.assertEqual([r['id'] for r in local_run.selection(rows, created=created)],
                         ['job-1', 'reply-old', 'first-new', 'credit-wait'])
        self.assertEqual([r['id'] for r in local_run.selection(rows, {'firstcontact'})], ['first-new'])
        self.assertEqual(local_run.target(rows, 'parent')['id'], 'reply-old')
        with self.assertRaisesRegex(ValueError, 'already'):
            local_run.target(rows, 'started-0')

    def test_selection_orders_letters_then_handoffs_then_non_draft_notes_then_drafts_and_others(self):
        def row(task_id, kind, updated, **inputs):
            return dict(id=task_id, kind=kind, updated=updated, request={'inputs': inputs},
                        state='queued', data={})

        rows = [row('draft', 'shortnote', 1, note_round='draft'),
                row('daily', 'daily', 2),
                row('closure', 'shortnote', 3),
                row('submission', 'submission', 4),
                row('uplift', 'shortnote', 5, note_round='uplift'),
                row('mathesis', 'mathesis', 6),
                row('reply', 'reply', 7),
                row('research', 'research', 8),
                row('first', 'firstcontact', 9)]
        self.assertEqual([r['id'] for r in local_run.selection(rows)],
                         ['reply', 'research', 'first', 'submission', 'mathesis',
                          'closure', 'uplift', 'draft', 'daily'])

    def test_selection_puts_new_mathesis_and_submission_before_an_older_uplift_backlog(self):
        uplifts = [f'uplift-{i}' for i in range(500)]
        rows = [dict(self.row, id=task_id, kind='shortnote', request={'inputs': {'note_round': 'uplift'}})
                for task_id in uplifts]
        rows.extend(dict(self.row, id=kind, kind=kind) for kind in ('mathesis', 'submission'))
        created = {row['id']: i for i, row in enumerate(rows)}

        selected = local_run.selection(reversed(rows), created=created)
        self.assertEqual([row['id'] for row in selected], ['mathesis', 'submission', *uplifts])

    def test_list_and_failed_local_use_creation_time_updated_fallback_and_id(self):
        rows = [dict(self.row, id='draft', kind='shortnote', updated=1,
                     request={'inputs': {'note_round': 'draft'}}),
                dict(self.row, id='z', kind='reply', updated=9),
                dict(self.row, id='b', kind='research', updated=8),
                dict(self.row, id='a', kind='firstcontact', updated=3)]
        created = {'z': 2, 'b': 3}
        for args in (['list'], ['list', '--failed-local']):
            if '--failed-local' in args:
                rows = [dict(row, state='failed', data={'recovery': {'suggested_exit': 'local-codex'}})
                        for row in rows]
            output = io.StringIO()
            with self.subTest(args=args), patch.object(control, 'Releases', return_value=self.remote), \
                 patch.object(local_run, 'snapshot', return_value=nullcontext(self.ledger)), \
                 patch.object(self.ledger.tasks, 'in_states', return_value=rows), \
                 patch.object(local_run, '_creation_times', return_value=created), \
                 redirect_stdout(output):
                local_run.main(args)
                self.assertEqual([line.split('\t')[0] for line in output.getvalue().splitlines()],
                                 ['z', 'a', 'b', 'draft'])

    def test_prompt_contains_exact_cma_prompt_including_private_context(self):
        row = copy.deepcopy(self.row)
        row['kind'] = row['request']['kind'] = 'reply'
        row['data'] = {'thread_inputs': {'thread': [{'id': 'fixture-inbound'}]},
                       'mailbox_history': {'complete': True, 'messages': []}}
        config = {'github': {'connection': 'fixture'}}
        capacity = {'available': 4, 'workers': 4, 'cooling': 0, 'queued': 0}
        expected = control.task_prompt(row, config['github'], capacity)
        self.assertEqual(local_run.prompt(row, config, capacity), local_run.PREAMBLE + expected)
        self.assertIn(canonical(row['data']['thread_inputs']), expected)
        self.assertIn(canonical(row['data']['mailbox_history']), expected)

    def test_missing_reply_history_uses_existing_local_adapter_and_resolver_without_db_write(self):
        row = self.ledger.tasks.add(request('reply-local', 'other', 'reply'))
        mailbox = Mock()
        with patch('managed.affairs._live_mailbox', return_value=mailbox) as adapter, \
             patch('managed.firstcontact_history.resolve_reply') as resolve:
            prepared = local_run.prepare(row, self.ledger, {})
        adapter.assert_called_once_with(control.ROOT, {}, fresh_process_on_invalid_record=False)
        mailbox.begin_history_tick.assert_called_once()
        resolve.assert_called_once()
        self.assertIs(resolve.call_args.args[0], prepared)
        self.assertEqual(self.ledger.tasks.get(row['id']), row)

    def test_existing_context_is_not_refetched(self):
        row = self.ledger.tasks.add(request('reply-local', 'other', 'reply'))
        row['data']['mailbox_history'] = {'complete': True}
        with patch('managed.affairs._live_mailbox') as adapter:
            prepared = local_run.prepare(row, self.ledger, {})
        self.assertEqual(prepared['data'].pop('note_bindings'),
                         {'scope': 'pinned and correspondent exact PASS', 'entries': [], 'omitted': 0})
        self.assertEqual(prepared, row)
        adapter.assert_not_called()

    def test_signed_ingest_is_reviewable_durable_idempotent_and_never_dispatches_cma(self):
        envelope = self.envelope()
        self.stage(envelope)
        self.assertEqual(self.ledger.ingest('fixture-key'), [])
        row = self.ledger.tasks.get(self.row['id'])
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertEqual(row['data']['result'], self.result)
        self.assertEqual(row['data']['executor'], 'local-codex')
        self.assertEqual(row['data']['local_session_id'], 'fixture-session')
        self.assertEqual(self.ledger.tasks.reviews()[0]['binding']['result_hash'], digest(self.result))
        self.assertEqual(self.ledger.ingest('fixture-key'), [])
        self.assertEqual(self.ledger.tasks.get(row['id'])['revision'], row['revision'])
        cma = CMA()
        cfg = {'paused': False, 'kinds': {'research': True}, 'max_active': 2, 'agent_template': {}}
        control.advance(self.ledger, cma, cfg, self.directory)
        self.assertFalse(cma.creates)
        self.assertFalse(cma.commands)
        with tempfile.TemporaryDirectory() as folder:
            restored = control.Ledger(self.remote, folder)
            try:
                self.assertEqual(restored.tasks.get(row['id']), row)
            finally:
                restored.tasks.close()

    def test_signature_request_revision_and_started_rejections_are_admission_errors(self):
        for changes, key, reason in [({}, 'wrong-key', 'signature'),
                                     ({'request_hash': 'b' * 64}, 'fixture-key', 'hash'),
                                     ({'task_revision': 99}, 'fixture-key', 'revision')]:
            with self.subTest(reason=reason):
                self.remote.assets = {}
                self.stage(self.envelope(**changes))
                errors = self.ledger.ingest(key)
                self.assertEqual(len(errors), 1)
                self.assertIn(reason, errors[0]['error'])
                self.assertEqual(self.ledger.tasks.get(self.row['id'])['state'], 'queued')
        self.remote.assets = {}
        self.row = self.ledger.tasks.update(self.row['id'], 1, 'admitting', {'agent_id': 'cma-agent'})
        self.stage(self.envelope())
        errors = self.ledger.ingest('fixture-key')
        self.assertIn('already started', errors[0]['error'])
        self.assertEqual(self.ledger.tasks.get(self.row['id'])['data'], {'agent_id': 'cma-agent'})

    def test_cma_claim_after_local_snapshot_rejects_stale_result(self):
        envelope = self.envelope()
        self.ledger.tasks.claim(self.row['id'], 1)
        self.stage(envelope)
        self.assertIn('revision', self.ledger.ingest('fixture-key')[0]['error'])
        self.assertEqual(self.ledger.tasks.get(self.row['id'])['state'], 'provisioning')

    def test_same_revision_queued_row_with_uncertain_intent_is_rejected(self):
        self.row = self.ledger.tasks.update(self.row['id'], 1, 'queued', {'create_key': 'original'})
        with self.assertRaisesRegex(ValueError, 'already started'):
            local_run.ingest(self.ledger, self.envelope(), 'fixture-key')

    def test_revising_parent_runs_child_with_feedback_and_does_not_replace_parent(self):
        from managed.automation import reconcile
        row = self.ledger.tasks.update(self.row['id'], 1, 'awaiting-review', {'result': self.result})
        verdict = control.sign_review({'binding': self.ledger.tasks.review_binding(row),
            'reviewer': 'local-claude-loop', 'verdict': 'BOUNCE', 'reason': 'Clarify the scope.',
            'evidence_ref': 'fixture:review'}, 'fixture-key')
        self.ledger.tasks.verdict(verdict, 'fixture-key')
        cfg = test_config()
        reconcile(self.ledger, cfg, control.ROOT, revision='a' * 40)
        parent = self.ledger.tasks.get(row['id'])
        self.row = local_run.target(self.ledger.tasks.all(), parent['id'])
        self.assertEqual(self.row['request']['inputs']['review_feedback'], verdict)
        self.result['task_id'] = self.row['id']
        accepted = local_run.ingest(self.ledger, self.envelope(), 'fixture-key')
        self.assertEqual(accepted['state'], 'awaiting-review')
        self.assertEqual(self.ledger.tasks.get(parent['id']), parent)

    def artifact(self):
        path = self.directory / 'deliverables/evidence.txt'
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b'Checked fixture evidence.')
        return {'release_tag': 'outreach-task-job-1', 'name': 'evidence.txt', 'role': 'evidence',
                'agent_path': 'deliverables/evidence.txt', 'bytes': path.stat().st_size,
                'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}

    def test_artifacts_are_preserved_read_back_and_only_portable_metadata_is_admitted(self):
        artifact = self.artifact()
        self.result['artifacts'] = [artifact]
        result = local_run.preserve(self.result, self.row, self.remote, self.directory)
        expected = {k: v for k, v in artifact.items() if k != 'agent_path'}
        self.assertEqual(result['artifacts'], [expected])
        self.assertEqual(set(expected), {'release_tag', 'name', 'sha256', 'bytes', 'role'})
        self.assertIn((artifact['release_tag'], artifact['name']), self.remote.files)
        accepted = local_run.ingest(self.ledger, self.envelope(result=result), 'fixture-key')
        self.assertEqual(accepted['data']['result'], result)

    def test_invalid_artifact_identity_size_hash_path_and_readback_fail(self):
        artifact = self.artifact()
        for changes in [{'release_tag': 'outreach-task-other'}, {'bytes': 1}, {'sha256': '0' * 64},
                        {'agent_path': 'deliverables/../binding.json'}, {'name': '../escape'}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                local_run.preserve({**self.result, 'artifacts': [{**artifact, **changes}]},
                                   self.row, self.remote, self.directory)
        self.remote.corrupt = True
        with self.assertRaisesRegex(ValueError, 'readback'):
            local_run.preserve({**self.result, 'artifacts': [artifact]}, self.row, self.remote, self.directory)

    def test_invalid_referenced_metadata_is_rejected_before_any_local_upload(self):
        from managed.publication import InvalidPackage

        tag = 'outreach-task-job-1'
        (self.directory / 'deliverables').mkdir()
        artifacts = []
        for name, role in [('invented.tex', 'note-tex'), ('invented.pdf', 'note-pdf')]:
            path = self.directory / 'deliverables' / name
            path.write_bytes(b'fixture')
            artifacts.append(dict(name=name, role=role, release_tag=tag, agent_path=f'deliverables/{name}',
                                  bytes=7, sha256=hashlib.sha256(b'fixture').hexdigest()))
        raw = b'[]'
        self.remote.files[tag, 'metadata.json'] = raw
        artifacts.append(dict(name='metadata.json', role='evidence', release_tag=tag,
                              bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
        row = {**self.row, 'kind': 'shortnote', 'request': {'inputs': {'note_round': 'draft'}}}
        with self.assertRaisesRegex(InvalidPackage, 'metadata.json must contain an object'):
            local_run.preserve({**self.result, 'artifacts': artifacts}, row, self.remote, self.directory)
        self.assertEqual(self.remote.files, {(tag, 'metadata.json'): raw})

    def test_symlink_cannot_export_outside_deliverables(self):
        artifact = self.artifact()
        outside = self.directory / 'outside.txt'
        outside.write_bytes(b'Checked fixture evidence.')
        path = self.directory / artifact['agent_path']
        path.unlink()
        path.symlink_to(outside)
        with self.assertRaisesRegex(ValueError, 'escapes'):
            local_run.preserve({**self.result, 'artifacts': [artifact]}, self.row, self.remote, self.directory)

    def test_ingest_checks_artifact_readback_again(self):
        artifact = self.artifact()
        self.result['artifacts'] = [artifact]
        result = local_run.preserve(self.result, self.row, self.remote, self.directory)
        self.remote.corrupt = True
        self.stage(self.envelope(result=result))
        self.assertIn('readback', self.ledger.ingest('fixture-key')[0]['error'])
        self.assertEqual(self.ledger.tasks.get(self.row['id'])['state'], 'queued')

    def test_ingest_rejects_runtime_paths_or_changed_coordinator_evidence(self):
        self.result['artifacts'] = [self.artifact()]
        with self.assertRaisesRegex(ValueError, 'preserved'):
            local_run.ingest(self.ledger, self.envelope(), 'fixture-key')
        self.result['artifacts'] = []
        self.row = self.ledger.tasks.update(self.row['id'], 1, 'queued', {'mailbox_history': {'complete': True}})
        with self.assertRaisesRegex(ValueError, 'replace'):
            local_run.ingest(self.ledger, self.envelope(context={'mailbox_history': {}}), 'fixture-key')

    def test_shortnote_restart_rebuilds_prompt_and_admits_signed_result_with_history(self):
        tasks = self.ledger.tasks
        config = {'sandbox_pool': {'groups': [], 'local_kinds': ['shortnote']}}
        fresh = tasks.add(request('note-retry', kind='shortnote'))
        result = dict(self.result, task_id=fresh['id'], outcome='hold', report='Synthetic review needed.')
        previous = dict(executor='local-codex', local_session_id='prior-session', prompt='obsolete prompt',
                        result=dict(result, report='Source staging unavailable: transport timeout'))
        held = tasks.update(fresh['id'], fresh['revision'], 'held', previous)
        data = control.execution_restart(held, dict(previous, source_staging_retries=1),
                                         previous['prompt'], 'source-staging-1')
        row = tasks.update(held['id'], held['revision'], 'queued', data)
        selected, current = local_run._pool_selection(tasks, {'shortnote'}, config)
        self.assertEqual(selected, {row['id']: row})
        self.assertEqual(current[row['id']], dict(task_revision=row['revision'], request_hash=row['request_hash'],
                                                  restart_sessions=['prior-session']))
        selected, current = local_run._pool_selection(tasks, {'shortnote'}, {})
        self.assertFalse(selected)
        self.assertNotIn('restart_sessions', current[row['id']])
        inventory = dict(scope='synthetic', entries=[], omitted=0)
        with patch('managed.source_notes.call_native', return_value=inventory):
            expected = local_run.prompt(local_run.prepare(fresh, self.ledger, config), config, None)
            prepared = local_run.prepare(row, self.ledger, config)
        self.assertEqual(prepared['data']['execution_history'], [previous])
        self.assertEqual(prepared['data']['execution_restart'], 'source-staging-1')
        self.assertEqual(local_run.prompt(prepared, config, None), expected)

        def launch(task, directory, *args, **kwargs):
            self.assertEqual((directory / 'prompt.txt').read_text(), expected)
            event = {'type': 'thread.started', 'thread_id': 'retry-session'}
            (directory / 'codex.jsonl').write_text(canonical(event) + '\n')
            (directory / 'result.json').write_text(canonical(result))

        directory = self.directory / 'local-runs' / fresh['id']
        with patch.object(local_run, 'launch_codex', side_effect=launch) as worker, \
             patch.object(control, 'review_key', return_value='fixture-key'):
            receipt = local_run.execute(prepared, self.remote, directory, config, None)
            self.assertEqual(local_run.execute(prepared, self.remote, directory, config, None), receipt)
        worker.assert_called_once()
        self.assertEqual(tasks.get(row['id']), row)
        envelope = json.loads(self.remote.assets[receipt['asset']])
        self.assertEqual(envelope, self.envelope(task_id=row['id'], task_revision=row['revision'],
                                                 request_hash=row['request_hash'], session_id='retry-session',
                                                 result=result))
        with self.assertRaisesRegex(ValueError, 'already started'):
            local_run.ingest(self.ledger, envelope, 'fixture-key', config={})
        self.assertFalse(self.ledger.ingest('fixture-key', config=config))
        admitted = tasks.get(row['id'])
        self.assertEqual(admitted['state'], 'held')
        self.assertEqual(admitted['data'], dict(data, executor='local-codex', local_session_id='retry-session',
                                                result=result))
        self.assertEqual(local_run.ingest(self.ledger, envelope, 'fixture-key', config=config), admitted)

    def test_list_only_widens_configured_local_kinds_and_still_works_offline(self):
        tasks = self.ledger.tasks
        note = tasks.add(request('retry', kind='shortnote'))
        tasks.update(note['id'], note['revision'], 'queued', dict(prompt=None, execution_restart='retry-1'))
        fresh = tasks.add(request('fresh', kind='shortnote'))
        for kinds, expected in [(['shortnote'], [note['id'], fresh['id']]), (['reply'], [fresh['id']]),
                                (None, [fresh['id']])]:
            config = {'sandbox_pool': {'local_kinds': kinds}}
            with self.subTest(kinds=kinds), patch.object(control, 'Releases', return_value=self.remote), \
                 patch.object(control, 'load_config', return_value=config,
                              side_effect=FileNotFoundError if kinds is None else None), \
                 patch.object(local_run, 'snapshot', return_value=nullcontext(self.ledger)), \
                 redirect_stdout(io.StringIO()) as output:
                local_run.main(['list', '--kinds', 'shortnote'])
                self.assertCountEqual([line.split('\t')[0] for line in output.getvalue().splitlines()], expected)

    def test_failed_and_large_requeues_cannot_reuse_an_archived_local_session(self):
        tasks = self.ledger.tasks
        config = {'sandbox_pool': {'local_kinds': ['shortnote']}}
        for action in ('requeue-failed', 'requeue-large'):
            with self.subTest(action=action):
                row = tasks.add(dict(request(action, kind='shortnote'), policy_revision='b' * 40))
                failed = tasks.update(row['id'], row['revision'], 'failed', {
                    'executor': 'local-codex', 'local_session_id': 'prior', 'error_class': 'request-too-large'})
                binding = dict(task_id=row['id'], request_hash=row['request_hash'])
                if action == 'requeue-failed':
                    value = control.sign_review(dict(binding, schema_version=1, failed_revision=failed['revision'],
                                                     reason='Synthetic retry'), 'fixture-key')
                    control.requeue_failed_task(self.ledger, value, 'fixture-key')
                else:
                    control.requeue_large_task(self.ledger, binding)

                selected, current = local_run._pool_selection(tasks, {'shortnote'}, config)
                queued = selected[row['id']]
                self.assertEqual(queued['data']['execution_history'], [failed['data']])
                self.assertNotIn('restart_sessions', current[row['id']])
                directory = self.directory / action
                directory.mkdir()
                (directory / 'binding.json').write_text(canonical(dict(binding, task_revision=row['revision'])))
                with patch.object(local_run.subprocess, 'run') as native, self.assertRaisesRegex(ValueError, 'obsolete'):
                    local_run.execute(queued, self.remote, directory, config, None)
                native.assert_not_called()

    def test_restart_never_reuses_an_unbound_or_unverified_receipt(self):
        row = self.ledger.tasks.add(request('note', kind='shortnote'))
        prior = dict(task_id=row['id'], request_hash=row['request_hash'], task_revision=row['revision'])
        history = [dict(executor='local-codex', local_session_id='prior', prompt='private prompt')]
        data = dict(prompt=None, execution_restart='source-staging-1', execution_history=history)
        retry = self.ledger.tasks.update(row['id'], row['revision'], 'queued', data)
        config = {'sandbox_pool': {'local_kinds': ['shortnote']}}
        staged = self.directory / 'staged.json'
        staged.write_text('{}')
        binding = self.directory / 'binding.json'

        def refuse(command, **options):
            self.assertEqual(command, [str(local_run.NATIVE)])
            self.assertEqual(options['cwd'], self.directory)
            expected = dict(prior, action='prepare-restart', task_revision=retry['revision'], restart_sessions=['prior'])
            self.assertEqual(json.loads(options['input']), expected)
            with (self.directory / '.lock').open('a') as lock, self.assertRaises(BlockingIOError):
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return SimpleNamespace(returncode=1)

        with patch.object(local_run.subprocess, 'run', side_effect=refuse) as native, \
             patch.object(local_run, 'launch_codex') as worker:
            with self.assertRaisesRegex(ValueError, 'binding is missing'):
                local_run.execute(retry, self.remote, self.directory, config, None)
            binding.write_text(canonical(prior))
            with self.assertRaisesRegex(ValueError, 'obsolete'):
                local_run.execute(retry, self.remote, self.directory, {}, None)
            native.assert_not_called()
            with self.assertRaisesRegex(ValueError, 'obsolete'):
                local_run.execute(retry, self.remote, self.directory, config, None)
            native.assert_called_once()
            worker.assert_not_called()
        self.assertEqual(binding.read_text(), canonical(prior))
        self.assertEqual(staged.read_text(), '{}')

    def test_local_release_inputs_reach_codex_before_any_proxy_read(self):
        raw = b'%PDF-synthetic\x00\xff'
        ref = dict(release_tag='fixture-tag', name='example.pdf', bytes=len(raw),
                   sha256=hashlib.sha256(raw).hexdigest())
        path = 'assets/fixture-tag/example.pdf'
        offload = canonical({'fields': {'request.inputs.previous_result': {'artifacts': [ref]}}}).encode()
        stub = dict(offloaded=True, asset='example.json', release_tag='fixture-tag', bytes=len(offload),
                    sha256=hashlib.sha256(offload).hexdigest())
        manifest = [dict(tag=stub['release_tag'], name=stub['asset'], path='assets/fixture-tag/example.json',
                         bytes=len(offload), sha256=stub['sha256']),
                    dict(tag=ref['release_tag'], name=ref['name'], path=path, bytes=len(raw), sha256=ref['sha256'])]
        reply = request(kind='reply')
        reply['policy_revision'] = 'b' * 40
        reply['inputs']['selected'] = [ref, dict(ref, name='over.pdf', bytes=1024**3 + 1)]
        self.row.update(kind='reply', request=reply, request_hash=digest(reply))
        self.result.update(outcome='no-reply', routing=dict(mail='none', questions=[], independent_submission=None))
        data = self.row['data']
        data.update(thread_inputs={'thread': [{'attachments': [ref]}]},
                    mailbox_history={'messages': [{'attachments': [ref]}]},
                    sibling_inventory={'entries': [ref]}, note_bindings={'entries': [ref]}, prompt_offload=stub)
        prompt = self.directory / 'prompt.txt'
        prompt.write_text('LOCAL RUNTIME:\nOld prompt without a manifest.\n')
        marker = 'PRE-STAGED RELEASE INPUTS\n'
        cancel = self.directory / 'stop'

        def stage(command, **kwargs):
            self.assertEqual(command, [str(local_run.NATIVE)])
            self.assertEqual(kwargs['cwd'], self.directory)
            self.assertTrue(kwargs['pass_fds'])
            self.assertNotIn('OUTREACH_REVIEW_KEY', kwargs['env'])
            self.assertNotIn('OUTREACH_REVIEW_KEY_FILE', kwargs['env'])
            job = json.loads(kwargs['input'])
            self.assertEqual(job['action'], 'stage-local-inputs')
            self.assertEqual(job['release_repo'], self.remote.repo)
            self.assertEqual(job['release_inputs'], [reply['inputs'], data['thread_inputs'],
                                                     data['mailbox_history'], data['sibling_inventory'],
                                                     data['note_bindings'], data['prompt_offload']])
            self.assertEqual(job['cancel'], str(cancel))
            self.assertNotIn('argv', job)
            self.assertNotIn('service', job)
            self.assertIn(marker + '[]\n', prompt.read_text())
            self.assertFalse((self.directory / 'codex.jsonl').exists())
            target = self.directory / path
            target.parent.mkdir(parents=True)
            target.write_bytes(raw)
            (target.parent / stub['asset']).write_bytes(offload)
            prompt.write_text(prompt.read_text().replace(marker + '[]', marker + canonical(manifest), 1))
            return subprocess.CompletedProcess(command, 0, '{"over_cap":1}', '')

        def launch(command, **kwargs):
            self.assertEqual(command[:2], ['codex', 'exec'])
            self.assertEqual((self.directory / path).read_bytes(), raw)
            text = prompt.read_text()
            self.assertEqual(json.loads(text.split(marker, 1)[1].splitlines()[0]), manifest)
            self.assertIn('verify and use each listed file', text)
            self.assertIn('nyxid proxy request', text)
            self.assertNotIn('existing gh session', text)
            kwargs['stdout'].write('{"type":"thread.started","thread_id":"fixture-session"}\n')
            (self.directory / 'result.json').write_text(canonical(self.result))
            return Mock()

        with patch.dict(os.environ, OUTREACH_REVIEW_KEY='fixture-key', OUTREACH_REVIEW_KEY_FILE='private'), \
             patch.object(subprocess, 'run', side_effect=stage) as native, \
             patch.object(subprocess, 'Popen', side_effect=launch) as codex, \
             patch.object(local_run, 'wait_local', return_value=0), \
             patch.object(control, 'review_key', return_value='fixture-key'), redirect_stderr(io.StringIO()) as log:
            receipt = local_run.execute(self.row, self.remote, self.directory, {}, None, cancel=cancel)
            self.assertEqual(local_run.execute(self.row, self.remote, self.directory, {}, None), receipt)
        native.assert_called_once()
        codex.assert_called_once()
        self.assertEqual(log.getvalue(), 'Release inputs over-cap=1\n')

    def test_local_and_remote_prompts_share_the_release_contract(self):
        self.row.update(kind='mathesis', request=request(kind='mathesis'))
        config = {'github': {'service': 'fixture-read', 'user_service_id': 'synthetic'}}
        legacy = local_run.prompt(self.row, config, None)
        self.assertIn(local_run.STAGED_RELEASE_INPUTS, legacy)
        self.assertIn(local_run.MATHESIS_HANDOFF, legacy)
        self.assertIn('existing gh session', legacy)
        self.row['request']['policy_revision'] = 'b' * 40
        local = local_run.prompt(self.row, config, None)
        remote = local_run.prompt(self.row, config, None, {'service': 'fixture'})
        marker = 'PRE-STAGED RELEASE INPUTS\n'
        self.assertEqual(local.count(marker), 1)
        self.assertIn('1 GiB staging budget', legacy)
        self.assertIn('1 GiB staging budget', local)
        self.assertIn('8 MiB staging budget', remote)
        self.assertEqual(local.split(marker, 1)[1].replace('1 GiB staging budget', '8 MiB staging budget', 1),
                         remote.split(marker, 1)[1])
        self.assertIn(local_run.MATHESIS_HANDOFF, local)
        self.assertIn('nyxid proxy request fixture-read', local)
        self.assertIn(' --stream > "$scratch"', local)

    def test_local_release_digest_failure_stops_before_codex(self):
        self.row['data']['mailbox_history'] = {'attachments': [
            dict(release_tag='fixture-tag', name='example.pdf', bytes=3, sha256=hashlib.sha256(b'abc').hexdigest())]}
        attempt = {}
        failure = subprocess.CompletedProcess([], 3, '', 'fixture diagnostic\nRelease input verification failed\n')
        with patch.object(subprocess, 'run', return_value=failure) as native, \
             patch.object(subprocess, 'Popen', side_effect=AssertionError('Codex started')) as codex, \
             self.assertRaisesRegex(local_run.ReleaseInputError, '^Release input verification failed$'):
            local_run.execute(self.row, self.remote, self.directory, {}, None, attempt=attempt)
        self.assertEqual(attempt['stage'], 'inputs')
        native.assert_called_once()
        codex.assert_not_called()
        for name in ('codex.jsonl', 'result.json', 'staged.json'):
            self.assertFalse((self.directory / name).exists())

    def test_local_without_release_descriptors_needs_no_native_staging(self):
        self.row['request']['inputs'] = {'instructions': 'Read the selected thread.'}
        self.row['data']['thread_inputs'] = {'thread': [{'from': 'sender@example.invalid'}]}
        with (self.directory / '.lock').open('a') as lock, patch.object(subprocess, 'run') as native, \
             patch.object(subprocess, 'Popen') as codex, patch.object(local_run, 'wait_local', return_value=0):
            local_run.launch_codex(self.row, self.directory, None, None, None, lock, {})
        native.assert_not_called()
        codex.assert_called_once()
        self.assertFalse((self.directory / 'assets').exists())

    def test_local_staging_observes_cancellation_and_the_codex_deadline(self):
        self.row['data']['thread_inputs'] = {'attachments': [
            dict(release_tag='fixture-tag', name='example.pdf', bytes=3, sha256=hashlib.sha256(b'abc').hexdigest())]}
        cancel = self.directory / 'stop'
        with (self.directory / '.lock').open('a') as lock, \
             patch.object(subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, '', '')) as native, \
             patch.object(subprocess, 'Popen') as codex, patch.object(local_run, 'wait_local', return_value=0) as wait:
            def launch():
                local_run.launch_codex(self.row, self.directory, None, 10, cancel, lock, {},
                                       release_repo=self.remote.repo)
            with patch.object(local_run.time, 'monotonic', side_effect=[100, 107]):
                launch()
            self.assertEqual(wait.call_args.args[2], 3)
            with patch.object(local_run.time, 'monotonic', side_effect=[100, 110]), \
                 self.assertRaisesRegex(ValueError, 'timed out'):
                launch()
            def interrupt(*args, **kwargs):
                cancel.touch()
                return subprocess.CompletedProcess([], 0, '', '')
            native.side_effect = interrupt
            with self.assertRaisesRegex(ValueError, 'interrupted'):
                launch()
        codex.assert_called_once()

    def test_executor_logs_pid_session_and_reuses_staged_result_without_second_process(self):
        pid = os.getpgrp() + 2
        def launch(command, **kwargs):
            self.assertEqual(command[:5], ['codex', 'exec', '-s', 'workspace-write', '--skip-git-repo-check'])
            self.assertEqual(kwargs['stdin'], subprocess.DEVNULL)
            self.assertTrue(kwargs['start_new_session'])
            self.assertEqual(kwargs['cwd'], self.directory)
            self.assertNotIn('OUTREACH_REVIEW_KEY', kwargs['env'])
            kwargs['stdout'].write(canonical({'type': 'thread.started', 'thread_id': 'fixture-session'}) + '\n')
            (self.directory / 'result.json').write_text(canonical(self.result))
            return Mock(pid=pid, wait=Mock(return_value=0))
        with patch('managed.local_run.subprocess.Popen', side_effect=launch) as process, \
             patch.object(os, 'killpg', side_effect=ProcessLookupError), \
             patch('managed.control.review_key', return_value='fixture-key'):
            receipt = local_run.execute(self.row, self.remote, self.directory, {}, None)
            self.assertEqual(local_run.execute(self.row, self.remote, self.directory, {}, None), receipt)
        process.assert_called_once()
        self.assertEqual((self.directory / 'pid').read_text(), f'{pid}\n')
        self.assertEqual((self.directory / 'prompt.txt').read_text(), local_run.prompt(self.row, {}, None))
        envelope = json.loads((self.directory / 'local-result.json').read_text())
        self.assertEqual(envelope['session_id'], 'fixture-session')
        self.assertTrue(receipt['asset'].startswith('local-result-'))
        self.assertEqual(self.ledger.tasks.get(self.row['id']), self.row)

    def test_sweep_refuses_reserved_and_own_group_before_any_signal(self):
        with patch.object(os, 'killpg') as kill:
            for pgid in (-1, 0, 1, os.getpgrp()):
                with self.subTest(pgid=pgid), self.assertRaisesRegex(ValueError, 'unsafe process group'):
                    local_run.sweep_local_group(pgid, reaped=True)
            kill.assert_not_called()

    def test_sweep_stops_probing_as_soon_as_the_group_disappears(self):
        pid = os.getpgrp() + 2
        with patch.object(os, 'killpg', side_effect=[None, None, ProcessLookupError]) as kill:
            local_run.sweep_local_group(pid, reaped=True)
        self.assertEqual([call.args for call in kill.call_args_list],
                         [(pid, signal.SIGTERM), (pid, 0), (pid, 0)])

    def test_wait_interrupted_after_reaping_does_not_retry_a_missing_group(self):
        process = Mock(pid=os.getpgrp() + 2, returncode=0, wait=Mock(side_effect=[KeyboardInterrupt, 0]))
        with patch.object(os, 'killpg', side_effect=ProcessLookupError) as kill, \
             self.assertRaises(KeyboardInterrupt):
            local_run.wait_local(process, self.directory / 'pid', None, None)
        kill.assert_called_once_with(process.pid, signal.SIGTERM)

    def test_local_timeout_escalates_even_when_term_reports_eperm(self):
        popen = subprocess.Popen
        killpg = os.killpg
        def signal_group(pgid, sig):
            killpg(pgid, sig)
            if sig == signal.SIGTERM:
                raise PermissionError  # macOS may signal the child and still report EPERM.
        def launch(command, **kwargs):
            self.assertEqual(command[0], 'codex')
            self.assertTrue(kwargs['start_new_session'])
            # Start the timeout only once the child has inherited the lock.
            kwargs['stdout'] = subprocess.PIPE
            process = popen(['sh', '-c', 'trap "" TERM; sleep 10 & echo "$!"; wait'], **kwargs)
            with process.stdout as ready:
                self.assertTrue(ready.readline().strip().isdigit())
            return process
        with patch.object(subprocess, 'Popen', side_effect=launch), \
             patch.object(os, 'killpg', side_effect=signal_group) as kill, self.assertRaisesRegex(ValueError, 'timed out'):
            local_run.execute(self.row, self.remote, self.directory, {}, None, timeout=0.05)
        pid = int((self.directory / 'pid').read_text())
        kill.assert_any_call(pid, 0)
        self.assertEqual([call.args for call in kill.call_args_list if call.args[1]],
                         [(pid, signal.SIGTERM), (pid, signal.SIGKILL)])
        self.assert_unlocked(self.directory)

    def test_normal_exit_sweeps_term_ignoring_child_before_staging(self):
        popen = subprocess.Popen
        def launch(command, **kwargs):
            self.assertTrue(kwargs['start_new_session'])
            kwargs['stdout'].write(canonical({'type': 'thread.started', 'thread_id': 'fixture-session'}) + '\n')
            kwargs['stdout'].flush()
            (self.directory / 'result.json').write_text(canonical(self.result))
            return popen(['sh', '-c', 'trap "" TERM; sleep 10 & exit 0'], **kwargs)
        with patch.object(subprocess, 'Popen', side_effect=launch), \
             patch.object(os, 'killpg', wraps=os.killpg) as kill, \
             patch.object(control, 'review_key', return_value='fixture-key'):
            local_run.execute(self.row, self.remote, self.directory, {}, None)
        pid = int((self.directory / 'pid').read_text())
        kill.assert_any_call(pid, 0)
        self.assertEqual([call.args for call in kill.call_args_list if call.args[1]],
                         [(pid, signal.SIGTERM), (pid, signal.SIGKILL)])
        self.assertTrue((self.directory / 'staged.json').exists())
        self.assert_unlocked(self.directory)

    def assert_unlocked(self, directory):
        with (directory / '.lock').open() as lock:
            deadline = time.monotonic() + 2
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        self.fail('Child retained the task lock')
                    time.sleep(0.01)

    def test_inherited_ignored_hangup_does_not_cancel(self):
        previous = signal.signal(signal.SIGHUP, signal.SIG_IGN)
        self.addCleanup(signal.signal, signal.SIGHUP, previous)
        args = SimpleNamespace(action='run', timeout_seconds=None, remote_service=None, remote_principal=None)
        with patch.object(signal, 'signal', wraps=signal.signal) as install:
            with local_run.options(args) as opts:
                self.assertIs(signal.getsignal(signal.SIGHUP), signal.SIG_IGN)
                signal.pthread_kill(threading.main_thread().ident, signal.SIGHUP)
                self.assertFalse(opts['cancel'].exists())
            self.assertIs(signal.getsignal(signal.SIGHUP), signal.SIG_IGN)
            self.assertFalse(any(call.args[0] == signal.SIGHUP for call in install.call_args_list))

    def test_options_off_main_thread_leave_handlers_alone(self):
        args = SimpleNamespace(action='run', timeout_seconds=None, remote_service=None, remote_principal=None)
        def run():
            with local_run.options(args) as opts:
                self.assertFalse(opts['cancel'].exists())
        with patch.object(signal, 'signal', wraps=signal.signal) as install, \
             local_run.ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(run).result(timeout=5)
        install.assert_not_called()

    def test_second_signal_interrupts_snapshot_and_restores_handler(self):
        sig = signal.SIGTERM
        previous = signal.getsignal(sig)
        def snapshot(*args):
            signal.pthread_kill(threading.main_thread().ident, sig)
            try:
                signal.pthread_kill(threading.main_thread().ident, sig)
                self.fail('Second signal did not interrupt snapshot')
            finally:
                self.assertEqual(signal.getsignal(sig), previous)
        with patch.object(control, 'Releases', return_value=self.remote), \
             patch.object(local_run, 'snapshot', side_effect=snapshot), self.assertRaises(KeyboardInterrupt):
            local_run.main(['run', '--task', 'job-1'])
        self.assertEqual(signal.getsignal(sig), previous)

    def test_reentered_stop_handler_defaults_after_previous_handler_was_popped(self):
        args = SimpleNamespace(action='run', timeout_seconds=None, remote_service=None, remote_principal=None)
        with patch.object(signal, 'getsignal', return_value=signal.default_int_handler), \
             patch.object(signal, 'signal') as install, local_run.options(args):
            stop = next(call.args[1] for call in install.call_args_list if call.args[0] == signal.SIGTERM)
            stop(signal.SIGTERM, None)
            for expected in (signal.default_int_handler, signal.SIG_DFL):
                with self.assertRaises(KeyboardInterrupt):
                    stop(signal.SIGTERM, None)
                install.assert_called_with(signal.SIGTERM, expected)

    def test_local_interrupt_stops_unlimited_worker_and_skips_queued_task(self):
        self.ledger.tasks.add(request('job-2', 'other'))
        popen = subprocess.Popen
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            previous = signal.getsignal(sig)
            directory = self.directory / 'local-runs/job-1'
            def launch(command, **kwargs):
                self.assertEqual(command[0], 'codex')
                self.assertTrue(kwargs['start_new_session'])
                kwargs['stdout'] = subprocess.PIPE
                process = popen(['sh', '-c', 'sleep 10 & echo "$!"; wait'], **kwargs)
                with process.stdout as ready:
                    self.assertTrue(ready.readline().strip().isdigit())
                signal.pthread_kill(threading.main_thread().ident, sig)
                return process
            with patch.object(control, 'Releases', return_value=self.remote), \
                 patch.object(local_run, 'snapshot', return_value=nullcontext(self.ledger)), \
                 patch.object(local_run, 'prepare', side_effect=lambda row, *_: row), \
                 patch.object(subprocess, 'Popen', side_effect=launch) as launched, \
                 patch.object(os, 'killpg', wraps=os.killpg) as kill, \
                 redirect_stdout(io.StringIO()) as log, self.assertRaises(SystemExit) as error:
                local_run.main(['run', '--task', 'job-1', '--task', 'job-2', '--workspace', str(self.directory)])
            self.assertEqual(error.exception.code, 1)
            self.assertEqual(log.getvalue().count('Local Codex interrupted'), 2, log.getvalue())
            launched.assert_called_once()
            pid = int((directory / 'pid').read_text())
            signals = [call.args for call in kill.call_args_list if call.args[1]]
            self.assertIn(signals, ([(pid, signal.SIGTERM)], [(pid, signal.SIGTERM), (pid, signal.SIGKILL)]))
            self.assert_unlocked(directory)
            self.assertFalse((directory / 'staged.json').exists())
            self.assertEqual(signal.getsignal(sig), previous)

    def test_executor_takeover_writes_failed_execution_binding(self):
        self.failed_row()

        def launch(command, **kwargs):
            kwargs['stdout'].write(canonical({'type': 'thread.started',
                                              'thread_id': 'takeover-session'}) + '\n')
            (self.directory / 'result.json').write_text(canonical(self.result))
            return Mock(pid=os.getpgrp() + 2, wait=Mock(return_value=0))

        with patch('managed.local_run.subprocess.Popen', side_effect=launch), \
             patch.object(os, 'killpg', side_effect=ProcessLookupError), \
             patch('managed.control.review_key', return_value='fixture-key'):
            local_run.execute(self.row, self.remote, self.directory, {}, None, takeover=True)
        envelope = json.loads((self.directory / 'local-result.json').read_text())
        self.assertTrue(envelope['takeover'])
        self.assertEqual(envelope['failed_execution'],
                         local_run.failed_execution_identity(self.row))

    def test_workspace_index_contact_fallback_and_maintenance(self):
        root = self.directory / 'checkout'
        (root / 'tables').mkdir(parents=True)
        (root / 'tables/workspaces.json').write_text(canonical({'workspace_root': '../mail', 'workspaces': [
            {'id': 'person', 'path': '../mail/person', 'contact_ids': ['scholar-a']}]}))
        (root / 'tables/contacts.json').write_text(canonical({'contacts': [
            {'id': 'scholar-b', 'hub': {'workspace_paths': ['../mail/second']}}]}))
        self.assertEqual(local_run.workspace(self.row, root), (self.directory / 'mail/person').resolve())
        self.assertEqual(local_run.workspace({**self.row, 'owner': 'scholar-b'}, root), (self.directory / 'mail/second').resolve())
        self.assertEqual(local_run.workspace({**self.row, 'owner': 'missing'}, root), (self.directory / 'mail/outreach-maintenance').resolve())

    def test_mail_packet_artifact_is_expanded_before_signing_and_review(self):
        self.row = self.ledger.tasks.add(request('reply-packet', 'other', 'reply'))
        packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        packet.update(kind='reply', thread_id='fixture-thread', latest_inbound_message_id='<fixture-inbound>',
                      user_decision_ever=False)
        raw = canonical(packet).encode()
        (self.directory / 'deliverables').mkdir()
        (self.directory / 'deliverables/mail.json').write_bytes(raw)
        artifact = {'release_tag': 'outreach-task-reply-packet', 'name': 'mail.json', 'role': 'mail-packet',
                    'agent_path': 'deliverables/mail.json', 'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
        self.result.update(task_id=self.row['id'], packet={'artifact': 'mail.json'}, artifacts=[artifact])
        result = local_run.preserve(self.result, self.row, self.remote, self.directory)
        self.assertEqual(result['packet'], packet)
        accepted = local_run.ingest(self.ledger, self.envelope(result=result), 'fixture-key')
        self.assertEqual(self.ledger.tasks.review_binding(accepted)['result_hash'], digest(result))

    def test_local_hold_uses_existing_reviewable_hold_state(self):
        self.result['outcome'] = 'hold'
        accepted = local_run.ingest(self.ledger, self.envelope(), 'fixture-key')
        self.assertEqual(accepted['state'], 'held')
        self.assertEqual(self.ledger.tasks.reviews()[0]['result'], self.result)

    def test_stale_workflow_and_missing_key_are_rejected_before_admission(self):
        self.stage(self.envelope())
        self.assertIn('key', self.ledger.ingest()[0]['error'])
        with patch('managed.control.workflow', return_value='f' * 64):
            self.assertIn('Workflow changed', self.ledger.ingest('fixture-key')[0]['error'])
        self.assertEqual(self.ledger.tasks.get(self.row['id'])['state'], 'queued')

    def test_batch_preparation_failure_keeps_independent_work_moving(self):
        self.ledger.tasks.add(request('job-2', 'other'))
        self.ledger.save(force=True)

        def prepare(row, *args):
            if row['id'] == 'job-1':
                raise ValueError('Fixture mailbox unavailable')
            return row

        with patch('managed.control.Releases', return_value=self.remote), \
             patch('managed.local_run.prepare', side_effect=prepare), \
             patch('managed.local_run.execute', return_value={'asset': 'fixture'}) as execute, \
             redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as error:
            local_run.main(['run', '--task', 'job-1', '--task', 'job-2', '--workspace', str(self.directory)])
        self.assertEqual(error.exception.code, 1)
        execute.assert_called_once()
        self.assertEqual(execute.call_args.args[0]['id'], 'job-2')

    def test_lock_prevents_overlapping_local_processes(self):
        with (self.directory / '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with patch('managed.local_run.subprocess.Popen') as process, self.assertRaisesRegex(ValueError, 'already running'):
                local_run.execute(self.row, self.remote, self.directory, {}, None)
            process.assert_not_called()

    def test_run_parallel_is_bounded_deduplicated_and_uses_distinct_directories(self):
        for task_id in ('job-2', 'job-3'):
            self.ledger.tasks.add(request(task_id, task_id))
        self.ledger.save(force=True)
        pointer = copy.deepcopy(self.remote.body)
        lock = threading.Lock()
        barrier = threading.Barrier(2, timeout=5)
        active = maximum = started = 0
        directories = []

        def execute(row, releases, directory, config, capacity, *, cancel, **_options):
            self.assertFalse(cancel.exists())
            nonlocal active, maximum, started
            with lock:
                active += 1
                started += 1
                index = started
                maximum = max(maximum, active)
                directories.append(directory)
            if index <= 2:
                barrier.wait()
            with lock:
                active -= 1
            return {'asset': 'fixture-' + row['id']}

        with patch('managed.control.Releases', return_value=self.remote), \
             patch('managed.local_run.prepare', side_effect=lambda row, *args: row), \
             patch('managed.local_run.execute', side_effect=execute), redirect_stdout(io.StringIO()):
            local_run.main(['run', '--task', 'job-1', '--task', 'job-2', '--task', 'job-3',
                            '--task', 'job-1', '--parallel', '2', '--workspace', str(self.directory)])
        self.assertEqual(maximum, 2)
        self.assertEqual(set(directories), {self.directory / 'local-runs' / task for task in ('job-1', 'job-2', 'job-3')})
        self.assertEqual(started, 3)
        self.assertEqual(self.remote.body, pointer)

    def test_list_cli_is_read_only_and_prints_only_identity_fields(self):
        self.ledger.tasks.add(request('reply-list', 'other', 'reply'))
        self.ledger.save(force=True)
        pointer = copy.deepcopy(self.remote.body)
        output = io.StringIO()
        with patch('managed.control.Releases', return_value=self.remote), redirect_stdout(output):
            local_run.main(['list', '--kinds', 'reply,firstcontact'])
        self.assertEqual(output.getvalue(), 'reply-list\treply\tother\tqueued\n')
        self.assertEqual(self.remote.body, pointer)

    def test_failed_local_listing_shows_recovery_fields_and_only_eligible_rows(self):
        self.failed_row()
        other = self.ledger.tasks.add(request('failed-rewrite', 'other', 'reply'))
        self.ledger.tasks.update(other['id'], other['revision'], 'failed', {
            'recovery': {'suggested_exit': 'rewrite-task', 'error_class': 'unknown',
                         'reason': 'Rewrite it'}})
        self.ledger.save(force=True)
        output = io.StringIO()
        with patch('managed.control.Releases', return_value=self.remote), redirect_stdout(output):
            local_run.main(['list', '--failed-local'])
        self.assertEqual(output.getvalue(),
                         'job-1\tresearch\trequest-too-large\tTake over this failed task\n')

    def test_takeover_refuses_non_local_failure_and_live_original_agent(self):
        self.failed_row(suggested='rewrite-task')
        with self.assertRaisesRegex(ValueError, 'suggested exit local-codex'):
            local_run.target(self.ledger.tasks.all(), self.row['id'], takeover=True)
        self.failed_row(retired=False)
        with self.assertRaisesRegex(ValueError, 'may still execute'):
            local_run.target(self.ledger.tasks.all(), self.row['id'], takeover=True)

    def test_takeover_envelope_binds_original_execution_identity(self):
        self.failed_row()
        envelope = self.takeover_envelope()
        self.assertIs(envelope['takeover'], True)
        self.assertEqual(envelope['failed_execution'], {
            'agent_id': 'agt-failed', 'response_id': 'resp-failed', 'command_key': 'command-failed'})
        self.stage(envelope)
        accepted = self.ledger.ingest('fixture-key')
        self.assertEqual(accepted, [])
        row = self.ledger.tasks.get(self.row['id'])
        self.assertTrue(row['data']['local_takeover'])
        self.assertEqual(row['data']['failed_execution'], envelope['failed_execution'])

    def test_takeover_admission_survives_cleanup_revision_bump(self):
        self.failed_row()
        envelope = self.takeover_envelope()
        # Cleanup bookkeeping on the still-failed row bumps its revision.
        row = self.ledger.tasks.get(self.row['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'failed',
                                 {**row['data'], 'cleanup_note': 'retire confirmed'})
        self.assertNotEqual(self.ledger.tasks.get(row['id'])['revision'], envelope['task_revision'])
        admitted = local_run.ingest(self.ledger, envelope, 'fixture-key')
        self.assertTrue(admitted['data']['local_takeover'])

    def test_ordinary_local_result_still_rejects_stale_revision(self):
        envelope = self.envelope()
        row = self.ledger.tasks.get(self.row['id'])
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], {**row['data'], 'note': 'x'})
        with self.assertRaisesRegex(ValueError, 'revision is stale'):
            local_run.ingest(self.ledger, envelope, 'fixture-key')

    def test_takeover_admission_rejects_live_or_stale_failed_execution(self):
        self.failed_row(retired=False)
        with self.assertRaisesRegex(ValueError, 'may still execute'):
            local_run.ingest(self.ledger, self.takeover_envelope(), 'fixture-key')
        self.failed_row(retired=True)
        stale = self.takeover_envelope(failed_execution={'agent_id': 'other-agent',
                                                          'response_id': 'resp-failed',
                                                          'command_key': 'command-failed'})
        with self.assertRaisesRegex(ValueError, 'identity is stale'):
            local_run.ingest(self.ledger, stale, 'fixture-key')


if __name__ == '__main__':
    unittest.main()


def setUpModule():
    use_cli_config()
