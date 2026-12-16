"""Offline checks for the engine and private-data boundary."""
from contextlib import redirect_stderr, redirect_stdout
import base64
import io
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest.mock import patch

from managed import control, data_writes, location, run_log
from test_tasks import CMA, Releases, request


class LocationTests(unittest.TestCase):
    def test_advance_section_is_validated_at_config_load(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for section in (True, False, None, [], 'enabled'):
                with self.subTest(section=section):
                    (root/'config.json').write_text(json.dumps({'advance':section}))
                    with self.assertRaisesRegex(ValueError,'advance must be an object'):
                        location.load_config(root,production=True)
            for fraction in (True, False, None, '0.5', 0, -0.1, 1.01, 10**400, float('inf'), float('nan')):
                with self.subTest(fraction=fraction):
                    (root/'config.json').write_text(json.dumps({'advance':{'retire_budget_fraction':fraction}}))
                    with self.assertRaisesRegex(ValueError,'Invalid advance.retire_budget_fraction'):
                        location.load_config(root,production=True)
            for section in ({}, {'retire_budget_fraction':0.01}, {'retire_budget_fraction':1}):
                config={'advance':section}
                (root/'config.json').write_text(json.dumps(config))
                self.assertEqual(location.load_config(root,production=True),config)

    def test_defaults_and_explicit_split(self):
        root, data, branch, engine = location.resolve({})
        self.assertEqual((root, branch, engine), (location.ENGINE_ROOT, 'main', data))
        self.assertTrue(data)
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(location.resolve({
                'OUTREACH_DATA_ROOT': directory,
                'OUTREACH_DATA_REPO': 'sample/data',
                'OUTREACH_DATA_BRANCH': 'private/live',
                'OUTREACH_ENGINE_REPO': 'sample/engine',
            }), (Path(directory).resolve(), 'sample/data', 'private/live', 'sample/engine'))

    def test_production_needs_data_config_and_example_has_same_shape(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'managed').mkdir()
            config = location.example_config()
            (root / 'managed/config.example.json').write_text(json.dumps(config))
            with self.assertRaisesRegex(FileNotFoundError, 'OUTREACH_DATA_ROOT'):
                location.load_config(root, production=True)
            config['mailbox']['account'] = 'sample-owner@private.example.invalid'
            (root / 'config.json').write_text(json.dumps(config))
            self.assertEqual(location.load_config(root, production=True), config)
            self.assertEqual(set(config), set(location.example_config()))

    def test_prompt_selects_the_engine_for_new_pins(self):
        row = {'id': 'reply-a1', 'kind': 'reply', 'request': request('reply-a1', kind='reply'), 'data': {}}
        row['request']['policy_revision'] = 'b' * 40
        with patch.object(control, 'ENGINE_REPO', 'sample/engine'), patch.object(control, 'REPO', 'sample/data'), \
                patch.object(control, 'settings', side_effect=location.example_config().__getitem__):
            prompt = control.task_prompt(row)
        self.assertIn('https://github.com/sample/engine', prompt)
        self.assertIn('"repository":"sample/data"', prompt)

    def test_direct_download_requires_a_distinct_public_engine_pin(self):
        for split, engine in ((False, 'sample/engine'), (True, 'sample/data'), (True, 'Sample/Data')):
            with self.subTest(split=split, engine=engine), patch.object(control, 'ENGINE_REPO', engine), \
                    patch.object(control, 'REPO', 'sample/data'):
                task = request('reply-a1', kind='reply')
                if split:
                    task['policy_revision'] = 'b' * 40
                prompt = control.task_prompt({'kind': 'reply', 'request': task, 'data': {}})
                self.assertNotIn('codeload.github.com', prompt)
                self.assertNotIn('curl ', prompt)

    @patch.object(control, 'ENGINE_REPO', 'sample/engine')
    @patch.object(control, 'REPO', 'sample/data')
    def test_prompt_verifies_streamed_tarball_for_each_pin_layout(self):
        github = {'service': 'api-github-pat', 'user_service_id': 'sample-connection'}
        for split in (False, True):
            with self.subTest(split=split):
                task = request('reply-a1', kind='reply')
                if split:
                    task['policy_revision'] = 'b' * 40
                prompt = control.task_prompt({'kind': 'reply', 'request': task, 'data': {}}, github)
                commands = [line for line in prompt.splitlines()
                            if line.startswith('nyxid proxy request api-github-pat ')]
                self.assertEqual(len(commands), 3)
                for command in commands:
                    self.assertIn('--via-service "$user_service_id"', command)
                self.assertIn('/commits/$sha', commands[0])
                self.assertIn('commit.tree.sha', prompt)
                self.assertIn('/git/trees/$tree?recursive=1', commands[1])
                self.assertIn('/tarball/$sha', commands[2])
                self.assertIn('--stream > src.tgz', commands[2])
                text = ' '.join(prompt.split())
                remaining = text.lower()
                for prohibition in ('never read a raw token', 'use no token',
                                    'do not upload with native github credentials or search for tokens'):
                    remaining = remaining.replace(prohibition, '')
                self.assertNotRegex(remaining, r'\btokens?\b|github_token|gh_token')
                for rule in ('truncated=false', 'per-directory Git tree reads', '--strip-components=1',
                             'Verify locally', 'Git blob SHA-1', r'blob %d\0', '100755 executable',
                             '120000 symlink', 'Reject extra files', 'only for individual missing or mismatched blobs',
                             'never for the whole tree', 'all NyxID proxy requests strictly sequentially',
                             'No thread pools, background jobs or xargs -P', 'connect timeout',
                             'HTTP 5xx', 'exponential backoff', '6 attempts total',
                             '20, 40, 80, 160 and 300 seconds', 'at most 50 blobs',
                             'Never rebuild the source tree file by file', 'outcome=hold with packet=null, artifacts=[]',
                             'Never use direct requests for the private policy/data repository',
                             'In the report, state which route served each repository',
                             'report beginning "Source staging unavailable:" followed by the last error'):
                    self.assertIn(rule, text)
                self.assertNotIn('Read the commits, Git trees and contents APIs', text)
                self.assertIn(control.POLICY_IDENTITY_MISMATCH, text)
                if split:
                    direct = ('curl -fsSL --connect-timeout 10 --max-time 120 '
                              'https://codeload.github.com/sample/engine/tar.gz/$sha -o src.tgz')
                    # The only direct request in the prompt is the anonymous engine download.
                    self.assertEqual([line for line in prompt.splitlines() if line.startswith('curl ')],
                                     [direct])
                    self.assertLess(prompt.index(commands[1]), prompt.index(direct))
                    self.assertLess(prompt.index(direct), prompt.index(commands[2]))
                    for rule in ('one anonymous download', 'no token, no Authorization header or credential lookup',
                                 'If download or verification fails, discard the archive and extracted files',
                                 'If the policy tarball remains unavailable', 'only files under policy/',
                                 'sequential NyxID contents reads at ref=$sha', 'separate cap of 80 files',
                                 'route "direct"', 'route "nyxid-tarball"', 'route "nyxid-files"'):
                        self.assertIn(rule, text)
                    self.assertIn('overlay only policy/ files at their original paths', text)
                    self.assertIn('OUTREACH_DATA_ROOT', text)
                else:
                    self.assertNotIn('nyxid-files', text)
                    self.assertNotIn('80 files', text)


class DataBranchTests(unittest.TestCase):
    def test_contents_write_uses_the_same_branch_and_its_blob_sha(self):
        calls = []

        def api(*args):
            calls.append(args)
            if args[1] == '--method':
                calls.append(json.loads(Path(args[-1]).read_text()))
                return b'{}'
            return json.dumps({'sha': 'existing-sha', 'content': 'e30='})

        with patch.object(data_writes, 'DATA_BRANCH', 'automation/latest'):
            result = data_writes.contents_update(api, 'sample/data', 'tables/publications.json',
                                                 lambda old: (old + b'\n', 7), 'Update table')
        self.assertEqual(result, 7)
        self.assertEqual(calls[0], ('api', 'repos/sample/data/contents/tables/publications.json'
                                    '?ref=automation%2Flatest'))
        self.assertEqual(calls[2], {'message': 'Update table', 'sha': 'existing-sha',
                                    'branch': 'automation/latest',
                                    'content': base64.b64encode(b'{}\n').decode()})

    def test_git_writer_targets_configured_data_branch(self):
        with patch.object(data_writes, 'DATA_BRANCH', 'automation/latest'), \
                patch.object(data_writes, 'git') as git:
            data_writes.push(Path('/tmp/fixture-data'))
        git.assert_called_once_with(Path('/tmp/fixture-data'), 'push', 'origin',
                                    'HEAD:refs/heads/automation/latest', check=True)


class PublicLogTests(unittest.TestCase):
    def test_tick_keeps_mail_inputs_and_native_output_in_private_log(self):
        planted = ('Professor Tamsin Coppervale', 'planted-recipient@example.invalid', 'Unreleased subject',
                   'private-note-id', 'remote-Message-Id', 'Private Attachment.pdf')
        remote = Releases()
        remote.ensure = lambda: None
        remote.prune_snapshots = lambda *args: 0
        detailed = []

        def store(path, tick):
            self.assertTrue(tick)
            detailed.append(path.read_text())

        def intake(*args, **kwargs):
            os.write(2, planted[-1].encode() + b'\n')
            print(planted[0], file=sys.stderr)

        with tempfile.TemporaryDirectory() as directory:
            ledger = control.Ledger(remote, directory)
            value = request('reply-1a2b', kind='reply')
            value['inputs']['private_fixture'] = dict(zip(
                ('name', 'email', 'subject', 'note', 'mid', 'filename'), planted))
            ledger.tasks.add(value)
            ledger.save(force=True)
            ledger.tasks.close()
            output = io.StringIO()
            with patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1', 'GITHUB_ACTIONS': 'true'}), \
                    patch.object(control, 'load_config', return_value=location.example_config()), \
                    patch.object(control, 'Releases', return_value=remote), \
                    patch.object(control, 'CMA', return_value=CMA()), \
                    patch('managed.mailbox.configured', return_value=object()), \
                    patch('managed.mailbox.intake', side_effect=intake), \
                    patch('managed.pipeline.reconcile'), patch('managed.pipeline.status', return_value={}), \
                    patch.object(run_log, '_upload', side_effect=store), \
                    redirect_stdout(output), redirect_stderr(output):
                result = control.main(['tick'])
        public = output.getvalue()
        self.assertEqual(result, 0, detailed[0])
        self.assertRegex(public, r'tick-phase restore [\d.]+s units=\d+')
        self.assertRegex(public, r'tick complete [\d.]+s')
        for value in planted:
            self.assertNotIn(value, public)
        for value in (planted[0],planted[-1]):self.assertIn(value,detailed[0])
        for value in planted[1:-1]:self.assertNotIn(value,detailed[0])
        self.assertNotIn('"tasks":',detailed[0])
        self.assertIn('"counts_by_kind":',detailed[0])

    def test_quiet_success_still_uploads_a_nonempty_private_log(self):
        public = io.StringIO()
        sizes = []
        with patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1'}), \
                patch.object(run_log, '_upload', side_effect=lambda path, tick: sizes.append(path.stat().st_size)), \
                redirect_stdout(public), redirect_stderr(public):
            self.assertEqual(run_log.public_run(lambda: 0, 'checkout'), 0)
        self.assertGreater(sizes[0], 0)
        self.assertRegex(public.getvalue(), r'^checkout complete [\d.]+s\n$')

    def test_uncaught_exception_has_an_opaque_incident_and_private_traceback(self):
        public = io.StringIO()
        detailed = []

        def fail():
            raise ValueError('unreleased subject and correspondence filename')

        with patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1'}), \
                patch.object(run_log, '_upload', side_effect=lambda path, tick: detailed.append(path.read_text())), \
                redirect_stdout(public), redirect_stderr(public):
            self.assertEqual(run_log.public_run(fail, 'control'), 1)
        self.assertRegex(public.getvalue(), r'^ValueError incident-[a-f\d]{12}\ncontrol failed [\d.]+s\n$')
        self.assertIn('Traceback', detailed[0])
        self.assertIn('unreleased subject and correspondence filename', detailed[0])


class HostedShortNoteImportTest(unittest.TestCase):
    def test_hosted_pages_and_notes_can_import_the_short_note_service(self):
        import subprocess
        import sys
        result = subprocess.run(
            [sys.executable, '-c', 'from scripts.short_notes import service; print(service.w.__name__)'],
            cwd=Path(__file__).resolve().parents[2], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout.strip().endswith('workflow'))


class MathesisOnceTest(unittest.TestCase):
    ACCOUNT = 'owner@example.invalid'
    PARAGRAPH = ("If you'd like to try the system behind the result above, we recently launched Mathesis "
                 "(https://mathesis-omega-research.apps.chrono-ai.fun/).")

    def sent(self, text, at='2026-11-20T10:00:00Z', mid='<a@example.invalid>', html=False):
        return {'from': {'emailAddress': {'address': self.ACCOUNT}}, 'isDraft': False,
                'sentDateTime': at, 'internetMessageId': mid,
                'body': {'contentType': 'html' if html else 'text', 'content': text}}

    def test_own_paragraph_counts_and_quoted_history_does_not(self):
        from managed.mailbox import mathesis_introduced
        quoted = self.sent('Dear Professor X,\n\nThanks.\n\nFrom: Owner\n' + self.PARAGRAPH)
        self.assertIsNone(mathesis_introduced([quoted], self.ACCOUNT))
        incoming = {**self.sent(self.PARAGRAPH), 'from': {'emailAddress': {'address': 'x@example.invalid'}}}
        self.assertIsNone(mathesis_introduced([incoming], self.ACCOUNT))
        first = self.sent('<p>Dear X,</p><p>' + self.PARAGRAPH + '</p>', at='2026-11-18T00:00:00Z', mid='<first>', html=True)
        later = self.sent('Dear X,\n\n' + self.PARAGRAPH, at='2026-11-21T00:00:00Z', mid='<later>')
        self.assertEqual(mathesis_introduced([later, first], self.ACCOUNT)['message_id'], '<first>')

    def test_reply_rule_tells_agents_to_introduce_mathesis_once(self):
        from managed.mailbox import REPLY_OWNER_RULE
        self.assertIn('Introduce Mathesis at most once per correspondent', REPLY_OWNER_RULE)

    def test_preflight_refuses_a_second_introduction_in_another_conversation(self):
        from managed.mailbox import GraphMailbox
        from managed.queue import GateError
        box = GraphMailbox.__new__(GraphMailbox)
        box.settings = {'team_addresses': ['team@example.invalid']}
        earlier = {**self.sent('Dear X,\n\n' + self.PARAGRAPH, mid='<earlier>'), 'id': 'm1'}
        box.recipient_history = lambda recipient: [{'folder': 'sentitems', 'id': 'm1', 'isDraft': False,
                                                    'conversationId': 'other'}]
        box.message = lambda identity: earlier
        packet = {'body': 'Dear X,\n\n' + self.PARAGRAPH, 'to': ['x@example.invalid'], 'cc': ['team@example.invalid'],
                  'thread_id': 'current'}
        with self.assertRaisesRegex(GateError, 'Mathesis was already introduced'):
            box._require_mathesis_not_introduced(packet, [], self.ACCOUNT)
        box.recipient_history = lambda recipient: []
        box._require_mathesis_not_introduced(packet, [], self.ACCOUNT)
