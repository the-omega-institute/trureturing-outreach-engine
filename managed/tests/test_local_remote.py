"""Offline CLI, native executor and coordinator-boundary integration."""
from contextlib import redirect_stdout
import copy
import fcntl
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

from fixture_config import use_cli_config
from managed import control, local_run, operator_snapshot
from managed.location import ENGINE_ROOT
from test_local_run import LocalReleases
from test_tasks import request, use_fixture_workflow_revisions


NYX = r'''#!/bin/sh
set -e
test "$#" = 6
test "$1 $2 $3 $4 $5" = "ssh exec fixture --principal tester"
test -z "$OUTREACH_REVIEW_KEY$OUTREACH_REVIEW_KEY_FILE"
test ! -t 0
cmd=$(printf %s "$6" | sed 's@/bin/zsh -lc@sh -c@g')
exec sh -c "$cmd"
'''

CODEX = r'''#!/bin/sh
set -eu
test -f binding.json
test -f context.json
test -f prompt.txt
test ! -e .lock
printf '%s\n' "$@" > "$HOME/args"
echo '{"type":"thread.started","thread_id":"remote-session"}'
echo fixture-stderr >&2
if test -f "$HOME/long"; then sleep 30; fi
mkdir deliverables
echo fixture-output > deliverables/example.txt
echo '{"schema_version":1,"task_id":"job-1","outcome":"completed","report":"Checked.","artifacts":[],"packet":null}' > result.json
'''


class RemoteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        subprocess.run(['cargo', 'build', '--locked', '--offline', '--release', '--bin', 'outreach-local-run'],
                       cwd=ENGINE_ROOT / 'rust', check=True)

    def setUp(self):
        use_fixture_workflow_revisions(self)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.workspace = self.home / 'operator'
        self.directory = self.workspace / 'local-runs/job-1'
        self.remote = self.home / 'outreach-runs'
        self.releases = LocalReleases()
        ledger = control.Ledger(self.releases, self.home)
        self.row = ledger.tasks.add(request())
        ledger.save(force=True)
        ledger.tasks.close()
        self.pointer = copy.deepcopy(self.releases.body)
        self.enterContext(patch.object(control, 'Releases', return_value=self.releases))
        self.enterContext(patch.object(control, 'review_key', return_value='fixture-key'))
        self.enterContext(patch.dict(os.environ, {
            'HOME': str(self.home), 'PATH': str(self.home) + os.pathsep + os.environ['PATH'],
            'OUTREACH_REMOTE_SERVICE': 'fixture', 'OUTREACH_REMOTE_PRINCIPAL': 'tester',
            'OUTREACH_REMOTE_POLL_SECONDS': '1', 'OUTREACH_REVIEW_KEY': 'must-not-leak',
            'OUTREACH_REVIEW_KEY_FILE': 'private', 'OUTREACH_REMOTE_GITHUB_CONNECTION': 'example-read',
        }))
        for name, script in {
            'nyxid': NYX,
            'codex': CODEX,
            'memory_pressure': '#!/bin/sh\necho "System-wide memory free percentage: 35%"\n',
            'ps': '''#!/bin/sh
case "$*" in
  *pgid=*) echo "$2" ;;
  *command=*) cat "$HOME/outreach-runs/.job-1.lock/owner" ;;
esac
''',
        }.items():
            path = self.home / name
            path.write_text(script)
            path.chmod(0o700)

    def test_cli_remote_stages_locally_once_and_refreshes_old_preamble(self):
        self.directory.mkdir(parents=True)
        (self.directory / 'prompt.txt').write_text(local_run.PREAMBLE)
        args = ['run', '--task', 'job-1', '--workspace', str(self.workspace)]
        with redirect_stdout(io.StringIO()):
            local_run.main(args)
            (self.home / 'nyxid').write_text('#!/bin/sh\nexit 1\n')
            local_run.main(args)
        self.assertEqual(list(self.remote.iterdir()), [])
        self.assertEqual(self.pointer, self.releases.body)
        text = (self.directory / 'prompt.txt').read_text()
        self.assertNotIn('existing gh session', text)
        self.assertIn(local_run.LOCAL_OUTPUT, text)
        self.assertEqual(text.count('nyxid proxy request example-read '), 6)
        self.assertNotIn('nyxid proxy request api-github-pat ', text)
        self.assertIn('Accept: application/octet-stream', text)
        self.assertIn('redirect-free', text)
        self.assertIn('contents/$path?ref=$sha', text)
        args = (self.home / 'args').read_text().splitlines()
        self.assertEqual(args[-1], local_run.RUN_INSTRUCTION)
        self.assertIn('model_reasoning_effort=high', args)
        self.assertIn('sandbox_workspace_write.network_access=true', args)
        self.assertEqual((self.directory / 'deliverables/example.txt').read_text(), 'fixture-output\n')
        self.assertEqual((self.directory / 'codex.stderr.log').read_text(), 'fixture-stderr\n')
        envelope = json.loads((self.directory / 'local-result.json').read_text())
        self.assertEqual(envelope['session_id'], 'remote-session')
        self.assertEqual(envelope['executor'], 'local-codex')
        self.assertEqual(envelope['signature'], control.sign_review(
            {k: v for k, v in envelope.items() if k != 'signature'}, 'fixture-key')['signature'])
        self.assertTrue((self.directory / 'staged.json').exists())

    def test_default_prompt_and_pinned_policy(self):
        for split in (False, True):
            row = copy.deepcopy(self.row)
            if split:
                row['request']['policy_revision'] = 'a' * 40
            config = {'github': {'service': 'api-github-pat', 'user_service_id': 'synthetic'}}
            text = local_run.prompt(row, config, None, {'service': 'fixture'})
            self.assertIn(local_run.LOCAL_OUTPUT + control.task_prompt(row, config['github'], None), text)
            self.assertEqual(text.count('nyxid proxy request api-github-pat '), 6)
            self.assertEqual(text.count('--via-service "$user_service_id"'), 6)
            self.assertNotIn('existing gh session', text)
            other = local_run.prompt(row, config, None, {'github_connection': 'fixture-other'})
            self.assertEqual(other.count('nyxid proxy request fixture-other '), 6)
            self.assertNotIn('--via-service', other)
            self.assertEqual(config['github']['user_service_id'], 'synthetic')

    def test_pool_success_stages_once_and_reuses_local_result(self):
        original = operator_snapshot.read
        steps = []
        def read(*params):
            steps.append(1)
            if (self.directory / 'staged.json').exists() or len(steps) >= 15:
                signal.raise_signal(signal.SIGTERM)
            return original(*params)
        with patch.object(operator_snapshot, 'read', side_effect=read), redirect_stdout(io.StringIO()) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--remote-service', 'fixture', '--remote-principal', 'tester',
                            '--remote-root', '~/custom runs', '--remote-reasoning-effort', 'medium',
                            '--min-parallel', '1', '--max-parallel', '1'])
        status = [json.loads(line) for line in log.getvalue().splitlines()]
        self.assertEqual(sum(s['starting'] for s in status), 1)
        self.assertEqual(sum(s['failed'] for s in status), 0)
        self.assertEqual(list((self.home / 'custom runs').iterdir()), [])
        self.assertIn('model_reasoning_effort=medium', (self.home / 'args').read_text())
        staged = json.loads((self.directory / 'staged.json').read_text())
        self.assertIn(staged['asset'], self.releases.assets)
        self.assertEqual(self.pointer, self.releases.body)

    def test_incomplete_remote_flags_do_not_open_a_ledger(self):
        with patch.dict(os.environ, {'OUTREACH_REMOTE_PRINCIPAL': ''}), \
             patch.object(operator_snapshot, 'read') as read, self.assertRaisesRegex(ValueError, 'both'):
            local_run.main(['run', '--task', 'job-1', '--remote-service', 'fixture'])
        read.assert_not_called()

    def test_pool_refreshes_selection_and_checks_each_expansion(self):
        pressure = self.home / 'memory_pressure'
        pressure.write_text('#!/bin/sh\ncat "$HOME/reading"\n')
        release = threading.Event()
        starts = []
        samples = iter(['first', 34, 35, 90, None])
        original = operator_snapshot.read
        def read(*params):
            ledger = original(*params)
            value = next(samples, None)
            if value is None:
                signal.raise_signal(signal.SIGTERM)
                release.set()
            elif value != 'first':
                (self.home / 'reading').write_text(f'System-wide memory free percentage: {value}%\n')
                # The new rows become visible only after the first selection.
                for task in ('job-2', 'job-3'):
                    ledger.tasks.add(request(task, task))
            return ledger
        def execute(row, *args, **kwargs):
            starts.append(row['id'])
            self.assertTrue(release.wait(15))
            return {'asset': 'synthetic'}
        with patch.object(operator_snapshot, 'read', side_effect=read), \
             patch.object(local_run, 'execute', side_effect=execute), redirect_stdout(io.StringIO()) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '2'])
        steps = [json.loads(line) for line in log.getvalue().splitlines()]
        self.assertEqual([s['free_percent'] for s in steps], [None, 34, 35, None, None])
        self.assertEqual([s['starting'] for s in steps], [1, 0, 1, 0, 0])
        self.assertEqual(starts, ['job-1', 'job-2'])
        self.assertTrue(all(step['active'] + step['starting'] <= 2 for step in steps))
        self.assertEqual(self.pointer, self.releases.body)

    def test_pool_respects_locked_and_staged_runs_and_drains_both_signals(self):
        self.directory.mkdir(parents=True)
        (self.home / 'long').touch()
        args = ['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                '--min-parallel', '1', '--max-parallel', '1']
        original = operator_snapshot.read
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous = signal.getsignal(sig)
            with (self.directory / '.lock').open('a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                (self.home / 'args').unlink(missing_ok=True)
                seen = []
                def read(*params):
                    seen.append(1)
                    if len(seen) == 2:
                        fcntl.flock(lock, fcntl.LOCK_UN)
                        (self.directory / 'staged.json').write_text('{}')
                    elif len(seen) == 3:
                        (self.directory / 'staged.json').unlink()
                    elif (self.home / 'args').exists() or len(seen) >= 8:
                        signal.raise_signal(sig)
                    return original(*params)
                with patch.object(operator_snapshot, 'read', side_effect=read), redirect_stdout(io.StringIO()) as log:
                    local_run.main(args)
                steps = [json.loads(line) for line in log.getvalue().splitlines()]
                self.assertEqual([s['starting'] for s in steps[:3]], [0, 0, 1])
                self.assertEqual(sum(s['starting'] for s in steps), 1)
                self.assertEqual(len(steps), len(seen))
                self.assertTrue((self.home / 'args').exists())
                self.assertEqual(list(self.remote.iterdir()), [])
                self.assertFalse((self.directory / 'result.json').exists())
                self.assertEqual(signal.getsignal(sig), previous)
                self.assertEqual(self.pointer, self.releases.body)


def setUpModule():
    use_cli_config()
