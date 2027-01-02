"""Offline checks for the engine and private-data boundary."""
from contextlib import redirect_stderr, redirect_stdout
import base64
import io
import json
import os
from pathlib import Path
import re
import subprocess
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


class StagingTests(unittest.TestCase):
    def prompt(self, split, kind='reply'):
        task = request('sample-task', kind=kind)
        if split:
            task['policy_revision'] = 'b' * 40
        with patch.object(control, 'ENGINE_REPO', 'sample/engine'), patch.object(control, 'REPO', 'sample/data'), \
                patch.object(control, 'settings', side_effect=location.example_config().__getitem__):
            return control.task_prompt({'kind': kind, 'request': task, 'data': {}},
                                       {'service': 'api-github-pat', 'user_service_id': 'sample-connection'})

    def test_mathesis_handoff_preserves_passed_bytes_and_required_provenance(self):
        provenance = (
            "This result was found with trureturing, the authors' AI orchestration system; "
            'its Codex agents wrote the proof and the Lean formalization, and the note is '
            'deposited only after an independent review passes it.'
        )
        for split in (False, True):
            with self.subTest(split=split):
                text = ' '.join(self.prompt(split, 'mathesis').split())
                self.assertNotIn('neutral coverage statements', text)
                self.assertNotIn('instead of holding', text)
                for instruction in (
                    'In a short note, and in the PASSed note bytes that a Mathesis handoff or a letter '
                    'carries, the fixed provenance sentence prescribed by the pinned research/workflow.json '
                    'is the one permitted and required process sentence, closing the verification '
                    f'section: "{provenance}"',
                    "A note without Lean formalization uses the same sentence ending 'its Codex agents wrote the proof, and the note is deposited only after an independent review passes it.' Either form of this sentence is exempt from the process-wording prohibitions in this prompt. Submission manuscripts use only the locked AI statement above.",
                    'For a Mathesis handoff, deliver the selected PASSed note bytes unchanged: '
                    'the PDF, every source-archive member, and metadata.json including its revision, '
                    'byte-identical to the reviewed artifacts.',
                    'If the selected PASSed artifacts contain no source archive, package '
                    'source-v<metadata revision>.zip from the PASSed main .tex source under its '
                    'PASSed name and only the PASSed companion files it needs (check scripts, '
                    'figures, bibliography), with the main .tex source at the archive root and '
                    'companions at their required relative paths, each member byte-identical to '
                    'its PASSed file.',
                    'If the PASSed source archive is not a ZIP, repack its members into '
                    'source-v<metadata revision>.zip byte for byte, each under its original '
                    'relative path.',
                    'Use safe relative member paths without traversal, backslashes, duplicates or '
                    'symlinks, keep the ZIP itself at most 30 MiB and its members at most 64 MiB '
                    'uncompressed in total, and exclude private correspondence, build state and '
                    'runtime.py: no path segment named .git, .lake, __pycache__, correspondence or '
                    'mail, no file ending in .log, .aux, .bin, .npz, .pkl, .eml, .emlx or .mbox, '
                    'and no file named outreach.json, outreach-polished.json, review-polished.json, '
                    'body.txt, meta.json or .env, all compared case-insensitively.',
                    'If a needed companion or archive member would break one of these rules, do '
                    'not package it: name it in your report and hold the handoff for short-note '
                    'review.',
                    "The archive name must match metadata.json's revision.",
                    'This repack is the only file you may add to the PASSed note files: return the '
                    'new ZIP as the single artifact with the role source-archive and never the '
                    'original non-ZIP archive, list it and the PDF in handoff.json files with their '
                    'SHA-256, return handoff.json with the role handoff, and still write the '
                    'required evidence report.',
                    'Never edit or reword a file, add or remove a sentence, recompile the PDF, '
                    'or raise the revision during the handoff.',
                    'If you believe any wording in the selected artifacts violates a rule, report '
                    'the exact file and lines in your report and still deliver the unchanged bytes; '
                    'any needed change must go back through short-note review.',
                ):
                    self.assertIn(instruction, text)
                for stale in (
                    'repack is the only file you may add.',
                    'from the PASSed note.tex',
                    'Never edit, recompile, reword',
                    'do not repack it',
                    'at most 30 MiB per file',
                ):
                    self.assertNotIn(stale, text)

    def test_shortnote_provenance_is_the_only_process_wording_exception(self):
        for split in (False, True):
            with self.subTest(split=split):
                text = ' '.join(self.prompt(split, 'shortnote').split())
                self.assertIn('the one permitted and required process sentence', text)
                self.assertIn('Either form of this sentence is exempt from the process-wording '
                              'prohibitions in this prompt.', text)
                self.assertIn('the fixed short-note provenance sentence above excepted', text)

    def test_prompt_uses_staged_runtime_for_linux_and_macos_pdf_builds(self):
        for kind in control.KINDS - {'daily'}:
            with self.subTest(kind=kind):
                text = ' '.join(self.prompt(True, kind).split())
                self.assertIn('verified staged managed/runtime.py on Linux x86_64/aarch64', text)
                self.assertIn('macOS (Darwin) arm64/x86_64, including local lanes and the Mac Studio pool', text)
                self.assertIn('A supported macOS host is sufficient for the required PDF build', text)
                self.assertIn('python3 "$engine/managed/runtime.py" --runtime .runtime/tex', text)

    def test_prompt_verifies_blobs_for_each_pin_layout(self):
        for split in (False, True):
            for kind in control.KINDS:
                with self.subTest(split=split, kind=kind):
                    prompt = self.prompt(split, kind)
                    text = ' '.join(prompt.split())
                    for retired in ('curl ', 'codeload', 'tarball', 'src.tgz', 'nyxid-files',
                                    '/contents/', '80 files', 'fetch managed/runtime.py'):
                        self.assertNotIn(retired, text)
                    commands = [line for line in prompt.splitlines()
                                if line.startswith('nyxid proxy request api-github-pat ')]
                    self.assertEqual(commands, [
                        f'nyxid proxy request api-github-pat "repos/$repo/{endpoint}" '
                        '--via-service "$user_service_id" --output json'
                        for endpoint in ('commits/$sha', 'git/trees/$tree?recursive=1', 'git/blobs/$blob_sha')])
                    remaining = text.lower().replace('never read a raw token', '').replace(
                        'do not upload with native github credentials or search for tokens', '')
                    self.assertNotRegex(remaining, r'\btokens?\b|github_token|gh_token')
                    for rule in ('returned sha to equal $sha', 'commit.tree.sha', 'truncated=false',
                                 'base64', 'Git blob SHA-1', r'blob %d\0', '100644 regular', '100755 executable',
                                 '120000 symlink', 'Reject extra files', 'all NyxID proxy requests strictly sequentially',
                                 '60-second wall-clock timeout', 'connect timeout', 'HTTP 429', 'rate-limit 403',
                                 'HTTP 5xx', '5 attempts per request', '5, 15, 45 and 90 seconds',
                                 'Honor Retry-After', 'exceeds 300 seconds', 'SHA only once per task',
                                 'Ignore newlines in the base64 content', 'new empty staging directory per pin',
                                 'outcome=hold with packet=null, artifacts=[]', 'route "nyxid-blobs"',
                                 'state which route served each repository', 'missing required path',
                                 'truncated tree', 'SHA or mode mismatch', 'report beginning "Source staging incomplete:"',
                                 'Only for exhausted transient transport or rate-limit failures',
                                 'report beginning "Source staging unavailable:" followed by the last error',
                                 'managed.control.workflow(kind)', 'report beginning "Policy identity mismatch:"'):
                        self.assertIn(rule, text)
                    if split:
                        self.assertIn('GITHUB_ACTIONS=true OUTREACH_DATA_ROOT="$data"', text)
                        self.assertIn('take precedence over the engine copies', text)

    def select(self, prompt, pin, tree):
        # Exercise the exact selector printed in the synthetic task, including missing keys.
        paths = json.loads(prompt.split('Required paths by pin', 1)[1].splitlines()[1])
        start = prompt.index('rules = {')
        end = prompt.index('def verified_bundle', start)
        scope = dict(paths=paths)
        exec(prompt[start:end], scope)
        return set(scope['select_paths'](pin, {p: p for p in tree}))

    def test_missing_required_blob_stops_selection(self):
        for split in (True, False):
            prompt = self.prompt(split)
            trees = {'source_revision': set(control.AGENT_ENGINE_PATHS)}
            if split:
                trees['policy_revision'] = {'policy/' + p for p in control.AGENT_POLICY_PATHS}
            else:
                trees['source_revision'].update(control.AGENT_POLICY_PATHS, ['managed/config.example.json'])
            for pin, tree in trees.items():
                for missing in tree:
                    with self.subTest(pin=pin, missing=missing), self.assertRaisesRegex(
                            ValueError, '^Source staging incomplete:') as error:
                        self.select(prompt, pin, tree - {missing})
                    self.assertIn(missing, str(error.exception))

    def test_workflow_references_are_staged(self):
        root = location.ENGINE_ROOT
        policy = set(control.AGENT_POLICY_PATHS)
        references = set()
        for path in policy | {'AGENTS.md', 'managed/WORKSPACE.md'}:
            # Resolve repository, managed/ and document-relative references. External
            # sources, private tables and output names are absent from the engine.
            for name in re.findall(r'[\w./-]+\.\w+\b', (root / path).read_text()):
                if name.startswith('/'):
                    continue
                for base in (root, root / 'managed', (root / path).parent):
                    candidate = Path(os.path.normpath(base / name))
                    if candidate.is_relative_to(root) and candidate.is_file():
                        references.add(str(candidate.relative_to(root)))
                        break
        self.assertTrue({'docs/REGISTRY.md', 'managed/tests/fixtures/letter.json',
                         'scripts/short_notes/metadata.example.json'} <= references)
        for split in (False, True):
            prompt = self.prompt(split)
            tree = set(control.AGENT_ENGINE_PATHS) | (references - policy)
            if not split:
                tree.update(policy, ['managed/config.example.json'])
            staged = self.select(prompt, 'source_revision', tree)
            if split:
                private = self.select(prompt, 'policy_revision', {'policy/' + p for p in policy})
                staged.update(p.removeprefix('policy/') for p in private)
            self.assertFalse(references - staged, references - staged)

    def test_subset_alone_matches_full_workflow_for_every_kind(self):
        full = location.ENGINE_ROOT
        policy = {'managed/' + p for kind in control.KINDS for p in control.workflow_inputs(kind)
                  if p != 'runtime.py'}
        self.assertEqual(set(control.AGENT_POLICY_PATHS), policy)
        probe = """
import json, sys
from pathlib import Path
from managed import control
digests = {k: control.workflow(k) for k in control.KINDS}
imports = [str(Path(m.__file__).relative_to(Path.cwd())) for m in sys.modules.values()
           if getattr(m, '__file__', None) and Path(m.__file__).is_relative_to(Path.cwd())]
print(json.dumps([digests, sorted(imports)]))
"""
        for split, older in ((False, False), (True, False), (True, True)):
            with self.subTest(split=split, older=older), tempfile.TemporaryDirectory() as tmp:
                engine, data = Path(tmp) / 'engine', Path(tmp) / 'data'
                env = {'PATH': os.environ['PATH']}
                prompt = self.prompt(split)
                if split:
                    env.update(GITHUB_ACTIONS='true', OUTREACH_DATA_ROOT=str(data))
                    files = {'policy/' + p: (full / p).read_bytes() + b'\n' for p in policy}
                    files.update({f'policy/extra/{i}': b'synthetic' for i in range(81)})
                    selected = self.select(prompt, 'policy_revision', [*files, 'config.json', 'tables/other'])
                    self.assertEqual(selected, set(files))
                    for path in selected:
                        (data / path).parent.mkdir(parents=True, exist_ok=True)
                        (data / path).write_bytes(files[path])

                def run(root):
                    return json.loads(subprocess.check_output(
                        [sys.executable, '-B', '-E', '-S', '-c', probe], cwd=root, env=env))

                digests, imports = run(full)
                modules = {str(p.relative_to(full)) for p in (full / 'managed').glob('*.py')}
                modules.update(str(p.relative_to(full)) for p in (full / 'scripts/short_notes').glob('*.py')
                               if not p.name.startswith('test_'))
                expected = modules | set(control.AGENT_ENGINE_PATHS)
                if not split:
                    expected.update(policy, ['managed/config.example.json'])
                files = {p: (full / p).read_bytes() for p in expected}
                if older:
                    # Simulate a pin whose imports depend on a module no longer in HEAD.
                    files = {p.replace('cma_journal', 'legacy_journal'):
                             b.replace(b'cma_journal', b'legacy_journal') if p.endswith('.py') else b
                             for p, b in files.items()}
                    self.assertNotIn('managed/cma_journal.py', files)
                    self.assertIn('managed/legacy_journal.py', files)
                tree = [*files, 'rust/Cargo.toml', 'managed/tests/example.py',
                        'scenarios/runner.py', 'scripts/short_notes/test_workflow.py',
                        'scripts/short_notes/nested/extra.py']
                selected = self.select(prompt, 'source_revision', tree)
                self.assertEqual(selected, set(files))
                if not older:
                    self.assertLessEqual(set(imports), selected)
                for path in selected:
                    (engine / path).parent.mkdir(parents=True, exist_ok=True)
                    (engine / path).write_bytes(files[path])
                if older:
                    self.assertIn('managed/legacy_journal.py', run(engine)[1])
                command = next(line for line in prompt.splitlines() if ' python3 -B -E -S -c ' in line)
                for kind, digest in digests.items():
                    actual = subprocess.check_output(
                        ['/bin/sh', '-c', command], cwd=engine, text=True,
                        env={'PATH': str(Path(sys.executable).parent) + os.pathsep + os.environ['PATH'],
                             'data': str(data), 'kind': kind})
                    self.assertEqual(actual.strip(), digest, kind)
                if split:
                    self.assertNotEqual(digests, {k: control.workflow(k) for k in control.KINDS})
                    self.check_runtime(engine, Path(tmp), env)

    def check_runtime(self, engine, task, env):
        # Exercise the actual CLI offline, replacing only Tectonic installation.
        output = task / 'deliverables'
        output.mkdir()
        (output / 'note.tex').write_text('Synthetic source')
        compiler = task / 'tectonic'
        compiler.write_text('#!/bin/sh\nprintf "%%PDF-synthetic" > note.pdf\n')
        compiler.chmod(0o700)
        command = """
import sys
from managed import runtime
compiler = sys.argv.pop(1)
runtime.install = lambda root: compiler
runtime.main()
"""
        result = subprocess.check_output(
            [sys.executable, '-B', '-E', '-S', '-c', command, str(compiler),
             '--runtime', str(task / '.runtime/tex'), '--source', str(output / 'note.tex'),
             '--output', str(output)], cwd=engine, env=env)
        self.assertEqual(json.loads(result)['name'], 'note.pdf')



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
        def upload(path, tick):
            sizes.append(path.stat().st_size)
            self.assertTrue(0 < control.artifact_io_timeout() <= 60)

        with patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1'}), \
                patch.object(run_log, '_upload', side_effect=upload), \
                redirect_stdout(public), redirect_stderr(public):
            self.assertEqual(run_log.public_run(lambda: 0, 'checkout'), 0)
        self.assertGreater(sizes[0], 0)
        self.assertRegex(public.getvalue(), r'^checkout complete [\d.]+s\n$')

    def test_checkout_log_errors_report_only_the_incident_and_preserve_exit_status(self):
        for error, outcome in [(TimeoutError('synthetic private message'), 'timeout'),
                               (subprocess.TimeoutExpired('private', 60), 'timeout'),
                               (RuntimeError('HTTP 502 from example.invalid'), 'failed')]:
            for code in (0, 7):
                public = io.StringIO()
                with self.subTest(error=type(error).__name__, code=code), \
                        patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1'}), \
                        patch.object(run_log, '_upload', side_effect=error), redirect_stderr(public):
                    self.assertEqual(run_log.public_run(lambda: code, 'checkout'), code)
                    status = 'failed' if code else 'complete'
                    self.assertRegex(public.getvalue(), rf'^log-upload {outcome} incident-[a-f0-9]{{12}}\n'
                                                        rf'checkout {status} [\d.]+s\n$')

    def test_only_checkout_log_errors_are_nonfatal(self):
        for action, error in [('control', TimeoutError()), ('submissions', RuntimeError())]:
            public = io.StringIO()
            with self.subTest(action=action), patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1'}), \
                    patch.object(run_log, '_upload', side_effect=error), redirect_stderr(public):
                self.assertEqual(run_log.public_run(lambda: 0, action), 1)
            self.assertIn('log-upload failed incident-', public.getvalue())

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
