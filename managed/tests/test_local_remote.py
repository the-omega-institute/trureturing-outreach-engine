"""Offline CLI, native executor and coordinator-boundary integration."""
from contextlib import redirect_stderr, redirect_stdout
import copy
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import unittest
from unittest.mock import Mock, patch

from fixture_config import test_config, use_cli_config
from managed import control, credentials, local_run, operator_snapshot
from managed.location import ENGINE_ROOT
from managed.tests.fixture_clock import patch_sleep
from test_credentials_retry import KeychainError, invalid_record
from test_local_run import LocalReleases
from test_tasks import request, use_fixture_workflow_revisions


PRIVATE = ('https://operator:synthetic-password@example.invalid/?token=ghp_must-not-leak '
           'Authorization: Bearer must-not-leak\nprivate prompt ' + 'x' * 3000)


NYX = r'''#!/bin/sh
set -e
test "$#" = 7
test "$1 $2 $3 $4 $5 $6" = "ssh exec fixture --principal tester --"
test "${#7}" -le 8192
test -z "$OUTREACH_REVIEW_KEY$OUTREACH_REVIEW_KEY_FILE"
test ! -t 0
touch "$HOME/nyxid-called"
case "$(printf %s "$7" | LC_ALL=C tr '[:upper:]' '[:lower:]')" in
    *'dd if='*|*mkfs*|*shutdown*|*reboot*|*halt*|*'init 0'*|*'rm -rf /'*|*':(){ :|:& };:'*)
        exit 1 ;;
esac
unavailable() {
    echo 'Error: /ssh/fixture/exec failed (HTTP 503 Service Unavailable): {"error":"unavailable","error_code":1020}' >&2
    exit 1
}
retry=
case "$7" in
    *'tail -c +'*) retry=download ;;
    *'mkdir -p "$root"'*)
        if test -f "$HOME/remote-stderr"; then
            cat "$HOME/remote-stdout"
            cat "$HOME/remote-stderr" >&2
            exit 1
        fi ;;
    *'part="$lock/input-'*) retry=upload ;;
    *'echo running'*) retry=poll ;;
    *'group_alive()'*) retry=cleanup ;;
esac
if test -n "$retry" && test -f "$HOME/limit-$retry"; then
    echo 'Error: /ssh/fixture/exec failed (HTTP 429 Too Many Requests): {"error":"rate_limit","error_code":1005}' >&2
    echo 'Retry-After: 10' >&2
    exit 1
fi
if test -n "$retry" && test -f "$HOME/retry-$retry"; then
    mv "$HOME/retry-$retry" "$HOME/retried-$retry"
    unavailable
fi
if test -f "$HOME/reject"; then
    case "$7" in
        *'part="$lock/input-'*)
            if test -s "$HOME/reject"; then
                cat "$HOME/reject" >&2
                exit 1
            fi
            echo 'Error: /ssh/fixture/exec failed (HTTP 400 Bad Request): {"error":"validation_error","error_code":1008,"message":"private input","token":"secret"}' >&2
            # More than a pipe buffer. It must be drained and discarded.
            head -c 262144 /dev/zero >&2
            exit 1 ;;
        *'group_alive()'*)
            if test -f "$HOME/reject-cleanup"; then
                if test -s "$HOME/reject-cleanup"; then
                    echo 'Error: /ssh/fixture/exec failed (HTTP 403 Forbidden): {"error":"forbidden"}' >&2
                    exit 1
                fi
                echo 'Retry-After: 60' >&2
                unavailable
            fi ;;
        *memory_pressure*)
            echo 'Retry-After: 90' >&2
            echo 'Error: /ssh/fixture/exec failed (HTTP 429 Too Many Requests): {"error":"rate_limit","error_code":1012}' >&2
            exit 1 ;;
    esac
fi
shell='sh -c'
case "$7" in *nohup*) if test -f "$HOME/start-failure"; then shell=false; fi ;; esac
case "$7" in *'echo running'*) touch "$HOME/polled";; esac
if test -f "$HOME/no-remote-cli"; then export PATH=/usr/bin:/bin; fi
if test -f "$HOME/remote-home"; then
    export HOME="$(cat "$HOME/remote-home")"
    export ZDOTDIR="$HOME" FIXTURE_PATH="$PATH"
    if test -x /bin/zsh; then shell='/bin/zsh -lc'; else export NYXID_PROFILE=fixture; fi
fi
cmd=$(printf %s "$7" | sed "s@/bin/zsh -lc@$shell@g")
# A real SSH transport cannot pass the operator's flock to the remote
# detached worker. Close inherited local descriptors at this boundary.
exec perl -MPOSIX -e 'POSIX::close($_) for 3..255; exec @ARGV' sh -c "$cmd"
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
if test -f "$HOME/codex-failure"; then exit 7; fi
if test -f "$HOME/long"; then sleep 30; fi
if test -f "$HOME/hold"; then cp "$HOME/hold" result.json; exit 0; fi
mkdir deliverables
echo fixture-output > deliverables/example.txt
echo '{"schema_version":1,"task_id":"job-1","outcome":"completed","report":"Checked.","artifacts":[],"packet":null}' > result.json
'''


class PoolLog(io.StringIO):
    """Drive the operator from status lines, including steps with no ledger read."""
    def __init__(self, observe):
        super().__init__()
        self.observe = observe
        self.failures = []

    def write(self, text):
        if text.strip():
            event = json.loads(text)
            if 'stage' in event:
                self.failures.append(event)
            else:
                self.observe(event)
        return super().write(text)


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
        (self.home / '.nyxid').mkdir()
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
            'NYXID_PROFILE': '',
            'OUTREACH_REMOTE_SERVICE': 'fixture', 'OUTREACH_REMOTE_PRINCIPAL': 'tester',
            'OUTREACH_REMOTE_POLL_SECONDS': '1', 'OUTREACH_REVIEW_KEY': 'must-not-leak',
            'OUTREACH_REMOTE_MIN_INTERVAL_MS': '5',
            'OUTREACH_REVIEW_KEY_FILE': 'private', 'OUTREACH_REMOTE_GITHUB_CONNECTION': 'example-read',
        }))
        for name, script in {
            'nyxid': NYX,
            'codex': CODEX,
            'memory_pressure': '#!/bin/sh\necho "System-wide memory free percentage: 35%"\n',
            'ps': '''#!/bin/sh
case "$*" in
  *pgid=*) if test -f "$HOME/wrong-group"; then touch "$HOME/observed"; echo 7; else echo "$2"; fi ;;
  *command=*)
    if test -f "$HOME/reused"; then touch "$HOME/observed"; echo unrelated; exit 0; fi
    for lock in "$HOME"/*/.job-*.lock; do
      test -f "$lock/pid" && test "$(cat "$lock/pid")" = "$3" || continue
      for run in "$HOME"/*/job-*-r*; do
        test -f "$run/pid" && test "$(cat "$run/pid")" = "$3" || continue
        echo "worker $run $lock $(cat "$lock/owner")"
      done
    done ;;
esac
''',
        }.items():
            path = self.home / name
            path.write_text(script)
            path.chmod(0o700)

    def release_fixture(self, *, raw=bytes(range(256)) * 45):
        tag, name = 'outreach-input-invented', 'invented-draft.pdf'
        (self.home / 'payload').write_bytes(raw)
        ref = dict(release_tag=tag, name=name, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        self.row['request']['inputs']['selected'] = [ref, ref]
        self.row['request_hash'] = control.digest(self.row['request'])
        listing = dict(tag_name=tag, assets=[
            dict(id=81, name='other.pdf', size=len(raw), state='uploaded'),
            dict(id=82, name=name, size=len(raw), state='uploaded')])
        (self.home / 'listing').write_text(json.dumps(listing))
        gh = self.home / 'gh'
        gh.write_text(r"""#!/bin/sh
set -e
test -z "$OUTREACH_REVIEW_KEY$OUTREACH_REVIEW_KEY_FILE"
case "$*" in
  'api repos/fixture/repo/releases/tags/outreach-input-invented')
    echo list >> "$HOME/reads"
    if test -f "$HOME/outage"; then echo 'gh: invented private content (HTTP 503)' >&2; exit 1; fi
    cat "$HOME/listing" ;;
  'api -H Accept: application/octet-stream repos/fixture/repo/releases/assets/82')
    echo read >> "$HOME/reads"
    cat "$HOME/payload" ;;
  *) exit 1 ;;
esac
""")
        gh.chmod(0o700)
        proxy = """if test "$1" = proxy; then
    touch "$HOME/redirect"
    echo 'Proxy request failed (HTTP 302 Found):' >&2
    exit 1
fi
"""
        (self.home / 'nyxid').write_text(NYX.replace('set -e\n', 'set -e\n' + proxy, 1))
        # Simulate the old proxy-only agent if the run starts without the selected file.
        check = r"""
if ! test -f assets/outreach-input-invented/invented-draft.pdf; then
    nyxid proxy request fixture repos/fixture/repo/releases/assets/82 --stream > scratch || :
    test ! -s scratch
    echo '{"schema_version":1,"task_id":"job-1","outcome":"hold","report":"Source staging incomplete: HTTP 302 Found and zero file bytes","artifacts":[],"packet":null}' > result.json
    exit 0
fi
cmp "$HOME/payload" assets/outreach-input-invented/invented-draft.pdf
cp prompt.txt "$HOME/seen"
"""
        (self.home / 'codex').write_text(CODEX.replace('mkdir deliverables', check + 'mkdir deliverables'))
        return ref

    def run_release(self, *, timeout=None):
        self.row['request_hash'] = control.digest(self.row['request'])
        remote = dict(service='fixture', principal='tester', root='~/outreach-runs',
                      poll_seconds=1, reasoning_effort='high', cancel=str(self.home / 'stop'),
                      pool_worker=True, min_interval_ms=5)
        local_run.execute(self.row, self.releases, self.directory, {}, None, remote=remote, timeout=timeout)

    def test_private_release_staged_before_proxy_302(self):
        self.row.update(kind='mathesis', request=request(kind='mathesis'))
        ref = self.release_fixture()
        self.row['request']['inputs']['selected'].extend([
            dict(ref, repository='fixture/elsewhere', name='foreign'),
            dict(ref, name='over', bytes=8 * 1024 * 1024 + 1)])
        with redirect_stderr(io.StringIO()) as log:
            self.run_release()
        self.assertEqual(json.loads((self.directory / 'result.json').read_text())['outcome'], 'completed')
        self.assertFalse((self.home / 'redirect').exists())
        self.assertEqual((self.home / 'reads').read_text().splitlines(), ['list', 'read'])
        text = (self.home / 'seen').read_text()
        self.assertEqual(text, (self.directory / 'prompt.txt').read_text())
        assets = json.loads(text.split('PRE-STAGED RELEASE INPUTS\n', 1)[1].splitlines()[0])
        self.assertEqual(assets, [dict(tag=ref['release_tag'], name=ref['name'], bytes=ref['bytes'],
                                       sha256=ref['sha256'], path='assets/' + ref['release_tag'] + '/' + ref['name'])])
        self.assertIn('Only for Release inputs absent from this list', text)
        self.assertIn('verify and use', text)
        preamble = ' '.join(text.split(local_run.LOCAL_OUTPUT, 1)[0].split())
        self.assertIn('Never include inputs in deliverables.', preamble)
        self.assertIn('When a Mathesis handoff reuses the approved note PDF and source archive unchanged', preamble)
        self.assertIn('copy those staged files byte for byte into deliverables/', preamble)
        self.assertIn('names the workflow specifies', preamble)
        self.assertIn("each copy's SHA-256 matches the listed input hash", preamble)
        self.assertIn("If the task's revision rule requires a repack, follow that rule instead.", preamble)
        self.assertIn('over-cap=1', log.getvalue())
        self.assertNotIn(ref['name'], log.getvalue())
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_same_machine_release_retry_stages_offload_before_proxy_302(self):
        # Exercise the real native action with the same offline gh and Codex
        # as the remote case. Only the operator directory contains the flock.
        ref = self.release_fixture(raw=b'\x80' * (9 * 1024 * 1024))
        # The two files alone would fit exactly, but the offload counts too.
        extra = dict(ref, name='z-extra.pdf', bytes=1024**3 - ref['bytes'])
        stub = self.release_offload([ref, ref, extra])
        self.row['request']['policy_revision'] = 'b' * 40
        self.row['request_hash'] = control.digest(self.row['request'])
        codex = self.home / 'codex'
        codex.write_text(codex.read_text().replace('test ! -e .lock', 'test -f .lock'))
        payload = self.home / 'payload'
        original = payload.read_bytes()
        payload.write_bytes(b'X' * len(original))
        attempt = {}
        with self.assertRaisesRegex(local_run.ReleaseInputError, '^Release input verification failed$'):
            local_run.execute(self.row, self.releases, self.directory, {}, None, attempt=attempt)
        self.assertEqual(attempt['stage'], 'inputs')
        self.assertFalse((self.home / 'args').exists())
        self.assertIn('PRE-STAGED RELEASE INPUTS\n[]\n', (self.directory / 'prompt.txt').read_text())
        payload.write_bytes(original)
        with redirect_stderr(io.StringIO()) as log:
            local_run.execute(self.row, self.releases, self.directory, {}, None)
        self.assertEqual(log.getvalue(), 'Release inputs over-cap=1\n')
        self.assertFalse((self.home / 'nyxid-called').exists())
        self.assertFalse((self.home / 'redirect').exists())
        self.assertFalse((self.directory / 'remote-reservation.json').exists())
        text = (self.home / 'seen').read_text()
        assets = json.loads(text.split('PRE-STAGED RELEASE INPUTS\n', 1)[1].splitlines()[0])
        self.assertEqual({a['name'] for a in assets}, {ref['name'], stub['asset']})
        self.assertEqual((self.home / 'reads').read_text().splitlines(), ['list', 'read'] * 3)
        self.assertEqual(json.loads((self.directory / 'result.json').read_text())['outcome'], 'completed')

    def test_release_blocked_filename_is_held_before_download(self):
        ref = self.release_fixture()
        ref['name'] = 'invented-HaLt.pdf'
        self.row['request_hash'] = control.digest(self.row['request'])
        with patch.object(local_run, 'prepare', return_value=self.row):
            log = self.assert_pool_failure('inputs', 'ReleaseInputError',
                                           'Release input path contains a blocked pattern', transient=False)
        self.assertNotIn(ref['name'], log.getvalue())
        for marker in ('reads', 'args', 'redirect'):
            self.assertFalse((self.home / marker).exists())

    def test_release_second_blocked_filename_is_rejected_before_any_download(self):
        ref = self.release_fixture()
        self.row['request']['inputs']['selected'] = [ref, dict(ref, name='z-HaLt.pdf')]
        with self.assertRaisesRegex(local_run.ReleaseInputError, 'blocked pattern'):
            self.run_release()
        for marker in ('reads', 'args', 'redirect', 'nyxid-called'):
            self.assertFalse((self.home / marker).exists())
        self.assertFalse((self.directory / 'remote-reservation.json').exists())

    def test_release_worker_response_preserves_last_error_and_ignores_invalid_counts(self):
        remote = dict(reasoning_effort='high')
        attempt = {}
        with (self.home / '.lock').open('a') as lock, patch.object(subprocess, 'run') as native:
            def launch():
                local_run.launch_codex(self.row, self.home, remote, None, None, lock, attempt,
                                       release_repo=self.releases.repo)

            native.return_value = subprocess.CompletedProcess(
                [], 3, '', 'invented preamble\nRelease input temporarily unavailable\n \n')
            with self.assertRaisesRegex(local_run.ReleaseInputError, '^Release input temporarily unavailable$'):
                launch()
            self.assertEqual(attempt['stage'], 'inputs')
            with redirect_stderr(io.StringIO()) as log:
                for output in ('noise\n{}', '[]', 'null', '{"over_cap":true}', '{"over_cap":-1}'):
                    native.return_value = subprocess.CompletedProcess([], 0, output, '')
                    launch()
            self.assertEqual(log.getvalue(), '')

    def test_release_digest_failure_is_bounded_and_prevents_launch(self):
        ref = self.release_fixture()
        (self.home / 'payload').write_bytes(b'X' * ref['bytes'])
        with patch.object(local_run, 'prepare', return_value=self.row):
            log = self.assert_pool_failure('inputs', 'ReleaseInputError', 'Release input verification failed',
                                           transient=False)
        self.assertIn('origin', log.failures[0])
        self.assertFalse((self.home / 'args').exists())
        self.assertEqual((self.home / 'reads').read_text().splitlines().count('read'), 2)

    def test_release_outage_uses_transient_attempt(self):
        self.release_fixture()
        (self.home / 'outage').touch()
        with patch.object(local_run, 'prepare', return_value=self.row):
            self.assert_pool_failure('inputs', 'ReleaseInputError', 'Release input temporarily unavailable',
                                     transient=True)
        self.assertFalse((self.home / 'args').exists())

    def test_release_run_deadline_is_a_transfer_failure_on_both_destinations(self):
        self.release_fixture()
        attempt = {}
        with self.assertRaisesRegex(local_run.ReleaseInputError, '^Release input transfer failed$'):
            local_run.execute(self.row, self.releases, self.directory, {}, None, timeout=0, attempt=attempt)
        self.assertEqual(attempt['stage'], 'inputs')
        self.assertFalse((self.home / 'reads').exists())

        # Remote staging can exhaust the deadline before the first read.
        # Otherwise the first 503 consumes the remaining time in retry backoff.
        (self.home / 'outage').touch()
        timeout = 2
        started = time.monotonic()
        with self.assertRaisesRegex(local_run.ReleaseInputError, '^Release input transfer failed$'):
            self.run_release(timeout=timeout)
        self.assertGreaterEqual(time.monotonic() - started, timeout)
        reads = self.home / 'reads'
        if reads.exists():
            self.assertEqual(reads.read_text().splitlines(), ['list'])
        self.assertFalse((self.home / 'args').exists())
        self.assertFalse((self.directory / 'remote-reservation.json').exists())
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_release_pool_resumes_owned_partial_upload_under_original_binding(self):
        ref = self.release_fixture()
        # A previous process stopped during upload, before the launch boundary.
        # Model its durable private state and one verified prefix on the fake host.
        self.directory.mkdir(parents=True)
        binding = dict(task_id='job-1', task_revision=1, request_hash=self.row['request_hash'])
        (self.directory / 'binding.json').write_text(control.canonical(binding))
        file = dict(tag=ref['release_tag'], name=ref['name'], bytes=ref['bytes'], sha256=ref['sha256'],
                    path='assets/' + ref['release_tag'] + '/' + ref['name'])
        saved = dict(task_id='job-1', task_revision=1, owner='invented-owner',
                     target_sha256=hashlib.sha256(b'fixture\0tester\0~/outreach-runs').hexdigest(),
                     binding_sha256=control.digest(binding), pid=None, cleanup=False,
                     staging_sha256=control.digest([self.releases.repo, [file], []]),
                     expires_ms=int(time.time() * 1000) + 60000)
        (self.directory / 'remote-reservation.json').write_text(json.dumps(saved))
        run = self.remote / 'job-1-r1'
        run.mkdir(parents=True)
        lock = self.remote / '.job-1.lock'
        lock.mkdir()
        (lock / 'owner').write_text(saved['owner'])
        (lock / 'identity').write_text(f'{run.stat().st_dev}:{run.stat().st_ino}')
        part = lock / ('asset-' + ref['sha256'] + '.hex')
        part.write_text((self.home / 'payload').read_bytes().hex()[:3333])
        nyx = self.home / 'nyxid'
        nyx.write_text(nyx.read_text().replace('touch "$HOME/nyxid-called"', '''
case "$7" in
    *'offset=3333'*) touch "$HOME/resumed" ;;
    *'offset=0'*'data="'*) exit 1 ;;
esac'''))
        source = self.home / 'pool-source'
        source.mkdir()
        releases = LocalReleases()
        ledger = control.Ledger(releases, source)
        ledger.tasks.add(self.row['request'])
        ledger.save(force=True)
        ledger.tasks.close()
        steps = []
        def observe(status):
            steps.append(status)
            if (self.directory / 'staged.json').exists() or len(steps) >= 18:
                signal.raise_signal(signal.SIGTERM)
        with patch.object(control, 'Releases', return_value=releases), redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        self.assertTrue((self.home / 'resumed').exists())
        self.assertTrue((self.directory / 'staged.json').exists())
        self.assertNotIn('exception_class', log.getvalue())
        self.assertEqual(list(self.remote.iterdir()), [])

    def release_offload(self, artifacts):
        raw = control.canonical({'fields': {'request.inputs.previous_result': {'artifacts': artifacts}}}).encode()
        (self.home / 'offload').write_bytes(raw)
        stub = dict(release_tag='outreach-task-invented', asset='invented.json', offloaded=True,
                    bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        self.row['request']['inputs'] = {}
        self.row['data']['thread_inputs'] = {'earlier': stub}
        gh = self.home / 'gh'
        gh.write_text(gh.read_text().replace('case "$*" in', f'''case "$*" in
  'api repos/fixture/repo/releases/tags/outreach-task-invented')
    echo '{{"tag_name":"outreach-task-invented","assets":[{{"id":83,"state":"uploaded","size":{len(raw)},"name":"invented.json"}}]}}' ;;
  'api -H Accept: application/octet-stream repos/fixture/repo/releases/assets/83')
    cat "$HOME/offload" ;;'''))
        return stub

    def test_release_blocked_nested_batch_stops_before_any_member_download(self):
        ref = self.release_fixture()
        self.release_offload([ref, dict(ref, name='z-HaLt.pdf')])
        with self.assertRaisesRegex(local_run.ReleaseInputError, 'blocked pattern'):
            self.run_release()
        for marker in ('reads', 'args', 'redirect'):
            self.assertFalse((self.home / marker).exists())
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_release_offload_shares_the_task_cap_with_nested_files(self):
        ref = self.release_fixture()
        # Exactly 8 MiB without the stub. The stub itself consumes space too.
        extra = dict(ref, name='z-extra.pdf', bytes=8 * 1024 * 1024 - ref['bytes'])
        stub = self.release_offload([extra, ref, extra])
        with redirect_stderr(io.StringIO()) as log:
            self.run_release()
        self.assertIn('over-cap=1', log.getvalue())
        self.assertNotIn(extra['name'], log.getvalue())
        self.assertEqual((self.home / 'reads').read_text().splitlines(), ['list', 'read'])
        text = (self.home / 'seen').read_text()
        assets = json.loads(text.split('PRE-STAGED RELEASE INPUTS\n', 1)[1].splitlines()[0])
        self.assertEqual({a['name'] for a in assets}, {stub['asset'], ref['name']})
        self.assertIn('Only for Release inputs absent from this list', text)

    def test_release_offload_expansion_and_lost_append_reply(self):
        ref = self.release_fixture()
        stub = self.release_offload([ref])
        nyx = self.home / 'nyxid'
        nyx.write_text(nyx.read_text().replace("exec perl -MPOSIX", f'''
case "$7" in
    *'asset-{stub["sha256"]}.hex'*) file=stub ;;
    *'asset-{ref["sha256"]}.hex'*) file=pdf ;;
    *) file=other ;;
esac
case "$7" in
    *'set -C'*) echo "$file create" >> "$HOME/release-commands" ;;
    *'tmp=$(mktemp "$lock/decoded.'*) echo "$file decode" >> "$HOME/release-commands" ;;
esac
case "$7" in
    *'offset=0'*'data="'*)
        if ! test -e "$HOME/lost"; then
            touch "$HOME/lost"
            sh -c "$cmd" >/dev/null
            unavailable
        fi ;;
esac
exec perl -MPOSIX'''))
        self.run_release()
        self.assertTrue((self.home / 'lost').exists())
        text = (self.home / 'seen').read_text()
        assets = json.loads(text.split('PRE-STAGED RELEASE INPUTS\n', 1)[1].splitlines()[0])
        self.assertEqual({a['name'] for a in assets}, {stub['asset'], ref['name']})
        self.assertFalse((self.home / 'redirect').exists())
        commands = (self.home / 'release-commands').read_text().splitlines()
        self.assertEqual(commands, ['stub create', 'stub decode', 'pdf create', 'pdf decode'])

    def test_remote_release_corruption_retries_and_never_launches(self):
        self.release_fixture()
        nyx = self.home / 'nyxid'
        nyx.write_text(nyx.read_text().replace("exec perl -MPOSIX", '''
case "$7" in
    *'tmp=$(mktemp "$lock/decoded.'*)
        echo attempt >> "$HOME/corrupted"
        for part in "$HOME"/outreach-runs/.job-1.lock/asset-*.hex; do printf %s 58 > "$part"; done ;;
esac
exec perl -MPOSIX'''))
        with self.assertRaisesRegex(local_run.ReleaseInputError, 'verification failed'):
            self.run_release()
        self.assertEqual((self.home / 'corrupted').read_text().splitlines(), ['attempt', 'attempt'])
        self.assertFalse((self.home / 'args').exists())
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_release_transfer_refusal_suppresses_provider_text(self):
        ref = self.release_fixture()
        nyx = self.home / 'nyxid'
        reject = r'''
case "$7" in
    *'offset=0'*'data="'*)
        echo 'Error: /ssh/fixture/exec failed (HTTP 403 Forbidden): {"error":"forbidden","error_code":1002,"message":"Validation error: invented private content"}' >&2
        exit 1 ;;
esac
'''
        nyx.write_text(nyx.read_text().replace("retry=", reject + "retry=", 1))
        with patch.object(local_run, 'prepare', return_value=self.row):
            log = self.assert_pool_failure('inputs', 'ReleaseInputError', 'Release input transfer failed',
                                           http_status=403, error_code=1002, transient=False)
        self.assertNotIn(ref['name'], log.getvalue())
        self.assertFalse((self.home / 'args').exists())

    def test_cli_remote_stages_locally_once_and_refreshes_old_preamble(self):
        (self.directory / 'deliverables').mkdir(parents=True)
        (self.directory / 'deliverables/stale').write_text('previous')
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
        self.assertNotIn('resolves the asset redirect server-side', text)
        self.assertIn('contents/$path?ref=$sha', text)
        args = (self.home / 'args').read_text().splitlines()
        self.assertEqual(args[-1], local_run.RUN_INSTRUCTION)
        self.assertIn('model_reasoning_effort=high', args)
        self.assertIn('sandbox_workspace_write.network_access=true', args)
        self.assert_writable_root(args, self.home / '.nyxid')
        self.assertEqual((self.directory / 'deliverables/example.txt').read_text(), 'fixture-output\n')
        self.assertFalse((self.directory / 'deliverables/stale').exists())
        saved, = self.directory.glob('deliverables.superseded-*/stale')
        self.assertEqual(saved.read_text(), 'previous')
        self.assertEqual((self.directory / 'codex.stderr.log').read_text(), 'fixture-stderr\n')
        envelope = json.loads((self.directory / 'local-result.json').read_text())
        self.assertEqual(envelope['session_id'], 'remote-session')
        self.assertEqual(envelope['executor'], 'local-codex')
        self.assertEqual(envelope['signature'], control.sign_review(
            {k: v for k, v in envelope.items() if k != 'signature'}, 'fixture-key')['signature'])
        self.assertTrue((self.directory / 'staged.json').exists())

    def assert_writable_root(self, args, expected):
        setting, = [arg for arg in args if arg.startswith('sandbox_workspace_write.writable_roots=')]
        self.assertEqual(args[args.index(setting) - 1], '-c')
        self.assertEqual(tomllib.loads(setting), {'sandbox_workspace_write': {'writable_roots': [str(expected)]}})

    def test_remote_profile_is_resolved_and_quoted_only_on_the_worker(self):
        home = self.home / 'other user\'s "home" \\ $(false) \t\x7f\U00010000'
        state = home / '.nyxid/profiles/fixture'
        state.mkdir(parents=True)
        (self.home / 'remote-home').write_text(str(home))
        (home / '.zprofile').write_text('export PATH="$FIXTURE_PATH" NYXID_PROFILE=fixture\necho "Login banner"\n')
        with redirect_stdout(io.StringIO()):
            local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
        self.assert_writable_root((home / 'args').read_text().splitlines(), state)
        self.assertEqual(list((home / 'outreach-runs').iterdir()), [])

    def test_remote_preflight_reports_missing_cli_or_state_before_reservation(self):
        (self.home / '.nyxid').rmdir()
        for missing, reason in [(True, 'nyxid is missing from the remote login PATH'),
                                (False, 'Remote NyxID state directory is missing')]:
            with self.subTest(reason=reason):
                if missing:
                    (self.home / 'no-remote-cli').touch()
                else:
                    (self.home / 'no-remote-cli').unlink()
                with redirect_stdout(io.StringIO()) as log, self.assertRaises(SystemExit):
                    local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
                self.assertEqual(json.loads(log.getvalue()), {'task_id': 'job-1', 'error': reason})
                self.assertFalse(self.remote.exists())
                self.assertFalse((self.home / 'args').exists())
                self.assertFalse((self.directory / 'staged.json').exists())

    def test_remote_incomplete_staging_preserves_permanent_verification_hold(self):
        result = dict(schema_version=1, task_id='job-1', outcome='hold', packet=None,
                      report='Source staging incomplete: blob SHA mismatch', artifacts=[])
        (self.home / 'hold').write_text(json.dumps(result))
        with redirect_stdout(io.StringIO()):
            local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
        self.assertEqual(json.loads((self.directory / 'local-result.json').read_text())['result'], result)
        self.assertTrue((self.directory / 'staged.json').exists())
        self.assertFalse((self.directory / 'attempts').exists())

    def test_pool_restarts_an_admitted_local_hold_in_the_same_workspace(self):
        self.restart_local_hold(operator=False)

    def test_pool_restarts_an_operator_staging_hold_in_the_same_workspace(self):
        self.restart_local_hold(operator=True)

    def restart_local_hold(self, *, operator):
        config = {'sandbox_pool': {'groups': [], 'local_kinds': ['shortnote']}}
        source = self.home / 'synthetic-ledger'
        source.mkdir()
        releases = LocalReleases()
        ledger = control.Ledger(releases, source)
        self.addCleanup(ledger.tasks.close)
        row = ledger.tasks.add(request('job-1', kind='shortnote'))
        ledger.save(force=True)
        self.enterContext(patch.object(control, 'Releases', return_value=releases))
        self.enterContext(patch.object(control, 'load_config', return_value=config))
        report = ('Source staging incomplete: missing pinned file' if operator else
                  'Source staging unavailable: transport timeout')
        result = dict(schema_version=1, task_id=row['id'], outcome='hold', packet=None, artifacts=[], report=report)
        (self.home / 'hold').write_text(json.dumps(result))
        with redirect_stdout(io.StringIO()):
            local_run.main(['run', '--task', row['id'], '--workspace', str(self.workspace)])
        self.assertFalse(ledger.ingest('fixture-key', config=config))
        held = ledger.tasks.get(row['id'])
        self.assertEqual(held['state'], 'held')
        prior = (self.directory / 'staged.json').read_bytes()
        if operator:
            with patch.object(control, 'load_config', return_value=test_config()), redirect_stdout(io.StringIO()) as output:
                control.main(['requeue-held-staging', '--task', row['id'], '--reason', 'Pinned files restored.'])
            marker = 'operator-staging-' + json.loads(output.getvalue())['sha256'][:16]
            self.assertFalse(ledger.ingest('fixture-key', config=config))
            retry = ledger.tasks.get(row['id'])
        else:
            marker = 'source-staging-1'
            data = control.execution_restart(held, dict(held['data'], source_staging_retries=1),
                                             held['data'].get('prompt'), marker)
            retry = ledger.tasks.update(row['id'], held['revision'], 'queued', data)
            ledger.save(force=True)
        (self.home / 'codex').write_text(CODEX.replace('remote-session', 'retry-session'))
        (self.home / 'hold').write_text(json.dumps(dict(result, report='Synthetic review needed.')))
        steps = []
        def observe(status):
            steps.append(status)
            if status['staged'] or status['failed'] or len(steps) >= 12:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'shortnote', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        self.assertFalse(log.failures)
        self.assertEqual(sum(step['starting'] for step in steps), 1)
        self.assertEqual(sum(step['staged'] for step in steps), 1)
        saved, = self.directory.glob('obsolete-*/staged.json')
        self.assertEqual(saved.read_bytes(), prior)
        envelope = json.loads((self.directory / 'local-result.json').read_text())
        self.assertEqual(envelope['task_revision'], retry['revision'])
        self.assertEqual(envelope['session_id'], 'retry-session')
        self.assertFalse(ledger.ingest('fixture-key', config=config))
        admitted = ledger.tasks.get(row['id'])
        self.assertEqual(admitted['data']['execution_history'], [held['data']])
        self.assertEqual(admitted['data']['execution_restart'], marker)
        self.assertEqual(admitted['data']['local_session_id'], 'retry-session')

    def test_only_local_pinned_policy_uses_nyxid_for_github(self):
        for split, profile in [(False, ''), (True, ''), (True, 'fixture')]:
            row = copy.deepcopy(self.row)
            if split:
                row['request']['policy_revision'] = 'a' * 40
            directory = self.home / f'local-{split}-{profile}'
            with self.subTest(split=split, profile=profile), patch.dict(os.environ, NYXID_PROFILE=profile), \
                 patch.object(subprocess, 'Popen', side_effect=RuntimeError('captured')) as launch, \
                 self.assertRaisesRegex(RuntimeError, 'captured'):
                local_run.execute(row, self.releases, directory, {}, None)
            args = launch.call_args.args[0]
            prompt = (directory / 'prompt.txt').read_text()
            if split:
                self.assertNotIn('existing gh session', prompt)
                self.assertIn('nyxid proxy request api-github-pat', prompt)
                state = self.home / '.nyxid'
                self.assert_writable_root(args, state / 'profiles' / profile if profile else state)
            else:
                self.assertIn('existing gh session', prompt)
                self.assertFalse(any('writable_roots' in arg for arg in args))

    def test_default_prompt_and_pinned_policy(self):
        for split in (False, True):
            row = copy.deepcopy(self.row)
            if split:
                row['request']['policy_revision'] = 'a' * 40
            config = {'github': {'service': 'api-github-pat', 'user_service_id': 'synthetic'}}
            text = local_run.prompt(row, config, None, {'service': 'fixture'})
            self.assertIn('Never include inputs in deliverables.', text)
            self.assertNotIn('When a Mathesis handoff reuses', text)
            self.assertIn(local_run.LOCAL_OUTPUT + control.task_prompt(row, config['github'], None), text)
            self.assertEqual(text.count('nyxid proxy request api-github-pat '), 6)
            self.assertEqual(text.count('--via-service "$user_service_id"'), 6)
            self.assertNotIn('existing gh session', text)
            other = local_run.prompt(row, config, None, {'github_connection': 'fixture-other'})
            self.assertEqual(other.count('nyxid proxy request fixture-other '), 6)
            self.assertNotIn('--via-service', other)
            self.assertNotIn('user_service_id', other)
            self.assertEqual(config['github']['user_service_id'], 'synthetic')
            for prompt in (text, other, local_run.prompt(row, {}, None, {'service': 'fixture'})):
                reads = [line for line in prompt.splitlines() if '/releases/assets/' in line]
                self.assertTrue(reads)
                self.assertIn('without --stream is invalid', prompt)
                for line in reads:
                    self.assertTrue(line.startswith('nyxid proxy request '))
                    self.assertTrue(line.endswith('-H "Accept: application/octet-stream" --stream > "$scratch"'))

    def test_native_exit_two_reports_unconfirmed_cleanup(self):
        with patch.object(subprocess, 'run', return_value=subprocess.CompletedProcess([], 2)), \
             self.assertRaisesRegex(local_run.CleanupUnconfirmed, '^Remote cleanup unconfirmed for job-1-r1$'):
            local_run.execute(self.row, self.releases, self.directory, {}, None,
                              remote={'reasoning_effort': 'high'})
        self.assertFalse((self.directory / 'staged.json').exists())

    def test_standalone_cleanup_prints_only_a_recognized_first_line(self):
        prefix = 'Remote cleanup unconfirmed for job-1-r1'
        safe = prefix + '. Manually check the reservation.'
        for message, expected in [(prefix, prefix + '\n'),
                                  (safe + '\n' + PRIVATE, safe + '\n'),
                                  (safe + ' ' + PRIVATE, ''),
                                  (prefix + '. ' + 'x' * 201, ''),
                                  ('Remote cleanup unconfirmed for ../job-r1 ' + PRIVATE, ''),
                                  (PRIVATE, '')]:
            with self.subTest(expected=expected), \
                 patch.object(local_run, 'execute', side_effect=local_run.CleanupUnconfirmed(message)), \
                 redirect_stdout(io.StringIO()) as log, redirect_stderr(io.StringIO()) as errors, \
                 self.assertRaises(SystemExit) as exit_status:
                local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
            self.assertEqual(exit_status.exception.code, 2)
            self.assertEqual(errors.getvalue(), expected)
            self.assertEqual(log.getvalue(), '')

    def test_blocked_root_is_a_local_error_before_any_nyxid_call(self):
        with redirect_stdout(io.StringIO()) as log, self.assertRaises(SystemExit):
            local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace),
                            '--remote-root', "~/user's private xHaLtx runs"])
        self.assertEqual(json.loads(log.getvalue()), {
            'task_id': 'job-1', 'error': 'NyxID exec command contains a blocked pattern'})
        self.assertFalse((self.home / 'nyxid-called').exists())
        self.assertFalse((self.directory / 'attempts').exists())

    def test_ten_separate_helpers_share_the_pool_exec_interval(self):
        # Each scheduler needs one memory probe. All share one pool session,
        # just as the actual scheduler and its per-task processes do.
        config = dict(action='pool', service='fixture', principal='tester', cancel=str(self.home / 'stop'),
                      poll_seconds=1, workspace=str(self.workspace), min_parallel=1, max_parallel=1,
                      min_free_percent=35, root='~/outreach-runs', min_interval_ms=80)
        # Seed an occupied slot. Each helper must move the shared timestamp
        # forward by at least one interval, independent of completion order.
        (self.home / 'nyxid').write_text(
            '#!/bin/sh\necho probe >> "$HOME/probes"\n'
            'echo "System-wide memory free percentage: 50%"\necho OUTREACH_OK\n')
        initial = time.time_ns() // 1000
        clock = self.home / 'stop.nyxid'
        clock.write_text(f'{initial:020d}')
        def probe(index):
            snapshot = dict(ordered=[dict(id=f'job-{index}', revision=1)], active=[], failed=[], staged=0)
            requests = [config, snapshot, dict(stop=True, failed=[])]
            result = subprocess.run([str(local_run.NATIVE)], input=''.join(json.dumps(r) + '\n' for r in requests),
                                    capture_output=True, env=local_run.env_without_review_key(), text=True, timeout=15)
            self.assertEqual(result.returncode, 0)
            self.assertEqual(json.loads(result.stdout.splitlines()[1])['status']['free_percent'], 50)
        with local_run.ThreadPoolExecutor(max_workers=10) as workers:
            list(workers.map(probe, range(10)))
        self.assertEqual((self.home / 'probes').read_text().splitlines(), ['probe'] * 10)
        self.assertGreaterEqual(int(clock.read_text()) - initial, 10 * 80_000)

    def test_run_rejects_malformed_and_wrong_revision_repair_seeds(self):
        self.directory.mkdir(parents=True)
        (self.directory / 'binding.json').write_text(json.dumps(dict(task_id='job-1', task_revision=1)))
        parsed = self.directory / 'parsed.json'
        parsed.write_text('{}')
        for seed in [[], '../package-repair-r1-1-42', 'package-repair-r1-1-+42',
                     'package-repair-r2-1-42']:
            with self.subTest(seed=seed):
                request = dict(action='run', service='fixture', principal='tester',
                               cancel=str(self.home / 'stop'), poll_seconds=1, root='~/outreach-runs',
                               argv=['codex'], repair_seed=seed)
                result = subprocess.run([str(local_run.NATIVE)], cwd=self.directory,
                                        input=json.dumps(request) + '\n', text=True, capture_output=True,
                                        env=local_run.env_without_review_key(), timeout=10)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stderr.strip(), 'Invalid package repair seed')
                self.assertFalse((self.home / 'nyxid-called').exists())
                self.assertTrue(parsed.is_file())

    def test_pool_skips_blocked_ids_before_probing_and_preserves_other_work(self):
        config = dict(action='pool', service='fixture', principal='tester', cancel=str(self.home / 'stop'),
                      poll_seconds=1, workspace=str(self.workspace), min_parallel=2, max_parallel=2,
                      min_free_percent=35, root='~/outreach-runs')
        for healthy in [[], ['job-1']]:
            ordered = [dict(id=task, revision=1) for task in ['job-MkFs-test', *healthy]]
            snapshot = dict(ordered=ordered, active=['running'], failed=[], staged=0)
            requests = [config, snapshot, dict(stop=True, failed=[])]
            result = subprocess.run([str(local_run.NATIVE)], input=''.join(json.dumps(r) + '\n' for r in requests),
                                    capture_output=True, env=local_run.env_without_review_key(), text=True, timeout=10)
            self.assertEqual(result.returncode, 0)
            self.assertIn('NyxID exec command contains a blocked pattern', result.stderr)
            self.assertNotIn('job-MkFs-test', result.stderr)
            _, step, _ = map(json.loads, result.stdout.splitlines())
            self.assertEqual(step['start'], healthy)
            self.assertEqual(step['status']['active'], 1)
            self.assertEqual((self.home / 'nyxid-called').exists(), bool(healthy))

    def test_validation_messages_are_private_and_do_not_include_other_fields(self):
        for status, phrase, code, reason, message in [
            (400, 'Bad Request', 1008, 'validation_error', 'Validation error: command must not exceed 8192 characters'),
            (403, 'Forbidden', 1002, 'forbidden', 'Forbidden: Command contains a blocked pattern: dd if='),
        ]:
            body = dict(error=reason, error_code=code, message=message, token='secret', body='private input')
            (self.home / 'reject').write_text(f'Error: /ssh/fixture/exec failed (HTTP {status} {phrase}): {json.dumps(body)}\n')
            with redirect_stdout(io.StringIO()) as log, self.assertRaises(SystemExit):
                local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
            self.assertEqual(json.loads(log.getvalue()), {'task_id': 'job-1', 'error': 'Remote execution failed'})
            record, = (self.directory / 'attempts').iterdir()
            self.assertEqual(json.loads(record.read_text()),
                             {'http_status': status, 'error_code': code, 'message': message})
            self.assertEqual(record.stat().st_mode & 0o077, 0)
            self.assertEqual(list(self.remote.iterdir()), [])
            record.unlink()

    def test_rejected_upload_records_only_numeric_class_and_cleans_reservation(self):
        (self.home / 'reject').touch()
        with redirect_stdout(io.StringIO()) as log, self.assertRaises(SystemExit):
            local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
        self.assertEqual(json.loads(log.getvalue()), {'task_id': 'job-1', 'error': 'Remote execution failed'})
        record, = (self.directory / 'attempts').iterdir()
        self.assertTrue(record.name.startswith('r1-nyxid-'))
        self.assertEqual(json.loads(record.read_text()), {'http_status': 400, 'error_code': 1008})
        self.assertEqual(record.stat().st_mode & 0o077, 0)
        self.assertFalse((self.home / 'args').exists())
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_remote_text_clears_only_the_current_sessions_stale_diagnostic(self):
        cancel = str(self.home / 'stop')
        session = hashlib.sha256(os.fsencode(cancel)).hexdigest()[:16]
        attempts = self.directory / 'attempts'
        attempts.mkdir(parents=True)
        stale = attempts / f'r1-nyxid-{session}'
        other = attempts / 'r1-nyxid-0000000000000000'
        other.write_text('other session')
        remote = dict(service='fixture', principal='tester', root='~/outreach-runs',
                      poll_seconds=1, reasoning_effort='high', cancel=cancel)
        cli = b'Error: /ssh/fixture/exec failed (HTTP 403 Forbidden): {"error":"x","error_code":7}'
        for stdout, stderr in [
            (b'', b'exit status 404'),
            (b'', b'{"error":"x","error_code":7}'),
            (cli, b''),
            (b'remote output', cli),
            (b'\xff', cli),
        ]:
            with self.subTest(stdout=stdout, stderr=stderr):
                stale.write_text('stale')
                (self.home / 'remote-stdout').write_bytes(stdout)
                (self.home / 'remote-stderr').write_bytes(stderr)
                with self.assertRaisesRegex(ValueError, '^Remote execution failed$'):
                    local_run.execute(self.row, self.releases, self.directory, {}, None, remote=remote)
                self.assertEqual(list(attempts.iterdir()), [other])
                self.assertEqual(other.read_text(), 'other session')

    def test_pool_rejections_count_only_the_failed_worker_and_preserve_probe_class(self):
        (self.home / 'reject').touch()
        steps = []
        def observe(status):
            steps.append(status)
            if status['failed'] or len(steps) >= 5:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        self.assertEqual(sum(s['failed'] for s in steps), 1)
        self.assertIsNone(steps[0]['free_percent'])
        for text in ('error_code', 'http_status', 'secret', 'private input'):
            self.assertNotIn(text, log.getvalue())
        self.assert_failure(log, 'remote', 'GateError', 'Remote execution failed', http_status=400, error_code=1008)
        self.assertEqual(json.loads((self.workspace / 'nyxid-pool.json').read_text()),
                         {'http_status': 429, 'error_code': 1012})
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_cleanup_rejection_waits_for_deadline_without_masking_initial_private_diagnosis(self):
        (self.home / 'reject').touch()
        reject = self.home / 'reject-cleanup'
        reject.touch()
        steps = []
        def observe(status):
            steps.append(status)
            if sum(s['cleanup_pending'] for s in steps) == 4 and not reject.stat().st_size:
                # The saved 60-second hint outlives the two-second grace.
                # Make the next probe due and keep rejecting cleanup.
                saved = self.directory / 'remote-reservation.json'
                record = json.loads(saved.read_text())
                self.assertGreater(record['retry_ms'], time.time() * 1000)
                self.assertEqual(status['active'], 1)
                self.assertFalse(status['unresolved'])
                reject.write_text('permanent')
                saved.write_text(json.dumps({**record, 'retry_ms': 1}))
            if status['unresolved'] or len(steps) >= 12:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(observe)) as log, self.assertRaisesRegex(
                local_run.CleanupUnconfirmed, '^Remote cleanup unconfirmed for job-1-r1$'):
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1', '--remote-cleanup-seconds', '2',
                            '--timeout-seconds', '10'])
        self.assertEqual(sum(s['starting'] for s in steps), 1)
        self.assertGreaterEqual(sum(s['cleanup_pending'] for s in steps), 5)
        self.assertEqual(steps[-1]['active'], 1)
        self.assertEqual(steps[-1]['unresolved'], [
            dict(run='job-1-r1', reason='Remote cleanup grace period expired')])
        self.assert_failure(log, 'cleanup', 'CleanupUnconfirmed', 'Remote cleanup unconfirmed',
                            http_status=400, error_code=1008)
        self.assertTrue((self.remote / '.job-1.lock').is_dir())

    def assert_failure(self, log, stage, name, message, **extra):
        event, = log.failures
        fields = dict(stage=stage, exception_class=name)
        for field in ('keychain_status', 'msal_error'):
            if field in extra:
                fields[field] = extra.pop(field)
        if 'origin' in event:
            origin = event['origin']
            self.assertRegex(origin, r'^[a-z0-9_]{1,40}\.py:[0-9]{1,6} [A-Za-z_][A-Za-z0-9_]{0,63}$')
            fields['origin'] = origin
        log_fields = ({'message': 'Short-note package validation failed'}
                      if stage == 'preserve' and name == 'InvalidPackage' else {})
        self.assertEqual(event, dict(task_id=self.directory.name, revision=1, **fields, **log_fields))
        record, = (self.directory / 'attempts').iterdir()
        self.assertEqual(record.name, 'r1-1')
        self.assertEqual(record.stat().st_mode & 0o077, 0)
        text = record.read_text()
        self.assertEqual(len(text.splitlines()), 1)
        self.assertEqual(json.loads(text), dict(**fields, message=message, **extra))
        for value in ('must-not-leak', 'synthetic-password', 'ghp_', 'Bearer', 'private prompt', 'https://'):
            self.assertNotIn(value, text + log.getvalue())

    def assert_pool_failure(self, stage, name, message, kind='research', **extra):
        steps = []
        def observe(status):
            steps.append(status)
            if status['failed'] or len(steps) >= 15:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', kind, '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        self.assertEqual(sum(s['failed'] for s in steps), 1)
        self.assert_failure(log, stage, name, message, **extra)
        if self.remote.exists():
            self.assertEqual(list(self.remote.iterdir()), [])
        return log

    def test_pool_preparation_error_drops_arbitrary_input(self):
        with patch.object(local_run, 'prepare', side_effect=ValueError('Workflow changed ' + PRIVATE)):
            self.assert_pool_failure('prepare', 'ValueError', 'Workflow changed')
        self.assertFalse((self.directory / 'binding.json').exists())

    def test_pool_records_keychain_status_and_transient_cooldown(self):
        msal = Mock()
        app = msal.PublicClientApplication.return_value
        app.get_accounts.side_effect = KeychainError(PRIVATE)
        steps = []

        def observe(status):
            steps.append(status)
            if status['failed'] or len(steps) >= 5:
                signal.raise_signal(signal.SIGTERM)

        with patch.dict(sys.modules, msal=msal), patch_sleep('managed.credentials.time'), \
             patch.object(local_run, 'prepare', lambda *_, **kwargs:
                          credentials.graph_access(Mock(_outreach_keychain=True), **kwargs)), \
             patch.object(credentials, '_graph_child_access') as child, redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        child.assert_not_called()
        self.assertEqual(sum(step['failed'] for step in steps), 1)
        self.assertEqual(app.get_accounts.call_count, 3)
        event, = log.failures
        self.assertRegex(event['origin'], r'^credentials\.py:\d+ graph_access$')
        self.assertEqual(event['keychain_status'], -25308)
        self.assertNotIn(PRIVATE[:50], log.getvalue())
        marker, = (self.directory / 'attempts').iterdir()
        self.assertEqual(json.loads(marker.read_text()), {
            'stage': 'prepare', 'exception_class': 'KeychainError', 'origin': event['origin'],
            'message': 'Task preparation failed', 'keychain_status': -25308, 'transient': True,
        })
        self.assertEqual(self.releases.body, self.pointer)

    def test_pool_exits_after_two_distinct_invalid_records_survive_fallback(self):
        original = operator_snapshot.read

        def read(*args):
            ledger = original(*args)
            for task in ('job-2', 'job-3', 'job-4'):
                ledger.tasks.add(request(task, task, 'reply'))
            return ledger

        steps = []

        def observe(status):
            steps.append(status)
            if len(steps) >= 5:
                signal.raise_signal(signal.SIGTERM)

        msal = Mock()
        msal.PublicClientApplication.return_value.get_accounts.side_effect = [
            invalid_record() for _ in range(6)]
        with patch.dict(sys.modules, msal=msal), patch_sleep('managed.credentials.time'), \
             patch.object(credentials, 'local_graph_cache', return_value=Mock(_outreach_keychain=True)), \
             patch.object(credentials, '_graph_child_access', return_value=('exit', None)) as child, \
             patch.object(operator_snapshot, 'read', side_effect=read), \
             patch.object(local_run, 'prepare', wraps=local_run.prepare) as prepare, \
             patch.object(local_run, 'execute') as execute, redirect_stdout(PoolLog(observe)) as log, \
             redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as exit_status:
            local_run.main(['pool', '--kinds', 'reply', '--workspace', str(self.workspace),
                            '--min-parallel', '3', '--max-parallel', '3'])
        self.assertEqual(exit_status.exception.code, 75)
        self.assertEqual([call.args[0]['id'] for call in prepare.call_args_list], ['job-2', 'job-3'])
        self.assertEqual(child.call_count, 2)
        execute.assert_not_called()
        self.assertEqual([event['keychain_status'] for event in log.failures],
                         [credentials.INVALID_KEYCHAIN_RECORD] * 2)
        self.assertEqual([event['fallback'] for event in log.failures], ['exit'] * 2)
        self.assertEqual(errors.getvalue().splitlines(), [
            'Pool restarting after Graph Keychain error -67701 on two tasks within ten minutes.'])
        markers = list(self.workspace.glob('local-runs/*/attempts/r*'))
        self.assertEqual(len(markers), 2)
        for marker in markers:
            event = json.loads(marker.read_text())
            self.assertTrue(event['transient'])
            self.assertEqual(event['keychain_status'], credentials.INVALID_KEYCHAIN_RECORD)
            self.assertNotIn('fallback', event)
        self.assertEqual(self.releases.body, self.pointer)

    def test_pool_limits_keychain_restart_across_three_runs_and_serves_non_graph_work(self):
        original = operator_snapshot.read

        def read(*args):
            ledger = original(*args)
            for task in ('job-2', 'job-3'):
                ledger.tasks.add(request(task, task, 'reply'))
            return ledger

        def prepare(row, *_, **kwargs):
            if row['id'] == 'job-1':
                return row
            return credentials.graph_access(Mock(_outreach_keychain=True), **kwargs)

        msal = Mock()
        msal.PublicClientApplication.return_value.get_accounts.side_effect = [
            invalid_record() for _ in range(18)]
        exits = []
        with patch.dict(sys.modules, msal=msal), patch_sleep('managed.credentials.time'), \
             patch.object(credentials, '_graph_child_access', return_value=('timeout', None)) as child, \
             patch.object(operator_snapshot, 'read', side_effect=read), \
             patch.object(local_run, 'prepare', side_effect=prepare), \
             patch.object(local_run, 'execute') as execute:
            for run in range(3):
                # Permit both Graph tasks to reach the restart gate again while
                # keeping the persisted one-hour restart window in force.
                for marker in self.workspace.glob('local-runs/*/attempts/r1-1'):
                    expired = time.time() - 901
                    os.utime(marker, (expired, expired))

                steps = []

                def observe(status):
                    steps.append(status)
                    if status['failed'] or len(steps) >= 5:
                        signal.raise_signal(signal.SIGTERM)

                with redirect_stdout(PoolLog(observe)) as log, redirect_stderr(io.StringIO()):
                    try:
                        local_run.main(['pool', '--kinds', 'reply' if run == 0 else 'research,reply',
                                        '--workspace', str(self.workspace),
                                        '--min-parallel', '3', '--max-parallel', '3'])
                    except SystemExit as exc:
                        exits.append(exc.code)
                    else:
                        exits.append(0)
                self.assertEqual([event['fallback'] for event in log.failures], ['timeout'] * 2)
        self.assertEqual(exits, [75, 0, 0])
        self.assertEqual(child.call_count, 6)
        self.assertEqual([call.args[0]['id'] for call in execute.call_args_list], ['job-1', 'job-1'])

    def test_pool_restart_prints_cleanup_and_final_recording_errors(self):
        original_read = operator_snapshot.read
        original_run = subprocess.run

        def read(*args):
            ledger = original_read(*args)
            for task in ('job-2', 'job-3'):
                ledger.tasks.add(request(task, task, 'reply'))
            return ledger

        def prepare(row, *_, **kwargs):
            if row['id'] == 'job-1':
                return row
            return credentials.graph_access(Mock(_outreach_keychain=True), **kwargs)

        def run(*args, **kwargs):
            if (args[0] == [str(local_run.NATIVE)] and kwargs.get('input') and
                    json.loads(kwargs['input'])['action'] == 'record-failures'):
                return subprocess.CompletedProcess(args[0], 1, stderr=PRIVATE)
            return original_run(*args, **kwargs)

        msal = Mock()
        msal.PublicClientApplication.return_value.get_accounts.side_effect = [
            invalid_record() for _ in range(6)]
        steps = []

        def observe(status):
            steps.append(status)
            if len(steps) >= 5:
                signal.raise_signal(signal.SIGTERM)

        with patch.dict(sys.modules, msal=msal), patch_sleep('managed.credentials.time'), \
             patch.object(credentials, '_graph_child_access', return_value=('invalid_output', None)), \
             patch.object(operator_snapshot, 'read', side_effect=read), \
             patch.object(local_run, 'prepare', side_effect=prepare), \
             patch.object(local_run, 'execute', side_effect=local_run.CleanupUnconfirmed()), \
             patch.object(subprocess, 'run', side_effect=run), \
             redirect_stdout(PoolLog(observe)), redirect_stderr(io.StringIO()) as errors, \
             self.assertRaises(SystemExit) as result:
            local_run.main(['pool', '--kinds', 'research,reply', '--workspace', str(self.workspace),
                            '--min-parallel', '3', '--max-parallel', '3'])
        self.assertEqual(result.exception.code, 75)
        self.assertEqual(errors.getvalue().splitlines(), [
            'Could not record final pool failures',
            'Remote cleanup unconfirmed for job-1-r1',
            'Pool restarting after Graph Keychain error -67701 on two tasks within ten minutes.',
        ])

    def test_pool_successful_keychain_fallback_dispatches_without_marker(self):
        msal = Mock()
        msal.PublicClientApplication.return_value.get_accounts.side_effect = invalid_record()

        def prepare(row, *_, **kwargs):
            credentials.graph_access(Mock(_outreach_keychain=True), **kwargs)
            return row

        steps = []

        def observe(status):
            steps.append(status)
            if status['staged'] or len(steps) >= 5:
                signal.raise_signal(signal.SIGTERM)

        with patch.dict(sys.modules, msal=msal), patch_sleep('managed.credentials.time'), \
             patch.object(credentials, '_graph_child_access', return_value=('ok', 'fake-child-result')) as child, \
             patch.object(local_run, 'prepare', side_effect=prepare), patch.object(local_run, 'execute') as execute, \
             redirect_stdout(PoolLog(observe)) as log, redirect_stderr(io.StringIO()) as errors:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        child.assert_called_once()
        execute.assert_called_once()
        self.assertEqual(log.failures, [])
        self.assertEqual(errors.getvalue().splitlines(), ['{"fallback":"ok"}'])
        self.assertFalse((self.directory / 'attempts').exists())

    def assert_graph_failure(self, result, name, attempts, **extra):
        msal = Mock()
        app = msal.PublicClientApplication.return_value
        app.get_accounts.return_value = [{}]
        app.acquire_token_silent.return_value = None
        app.acquire_token_silent_with_error.side_effect = [result] * attempts
        with patch.dict(sys.modules, msal=msal), patch_sleep('managed.credentials.time'), \
             patch.object(local_run, 'prepare', lambda *_, **kwargs:
                          credentials.graph_access(Mock(_outreach_keychain=True), **kwargs)):
            self.assert_pool_failure('prepare', name, 'Task preparation failed', **extra)
        self.assertEqual(app.acquire_token_silent_with_error.call_count, attempts)
        app.acquire_token_silent.assert_not_called()

    def test_revoked_consent_counts_and_records_only_the_code(self):
        self.assert_graph_failure({'error': 'invalid_grant', 'error_description': PRIVATE},
                                  'GateError', 1, msal_error='invalid_grant', transient=False)

    def test_invalid_msal_code_is_discarded(self):
        self.assert_graph_failure({'error': 'invalid_grant\n' + PRIVATE, 'error_description': PRIVATE},
                                  'GateError', 1, transient=False)

    def test_server_error_cools_down_and_records_only_the_code(self):
        self.assert_graph_failure({'error': 'server_error', 'error_description': PRIVATE},
                                  'GateError', 3, msal_error='server_error', transient=True)

    def test_exhausted_graph_network_outage_cools_down(self):
        self.assert_graph_failure(ConnectionError(PRIVATE), 'ConnectionError', 3, transient=True)

    def test_pool_reports_every_failure_in_a_batch_with_malformed_text(self):
        original = operator_snapshot.read
        def read(*args):
            ledger = original(*args)
            ledger.tasks.add(request('job-2', 'writer'))
            return ledger
        def prepare(row, *_, **_options):
            if row['id'] == 'job-1':
                raise ValueError('\udcff' + PRIVATE)
            raise PermissionError(PRIVATE)
        def observe(status):
            if status['failed'] or status['starting'] == 0:
                signal.raise_signal(signal.SIGTERM)
        with patch.object(operator_snapshot, 'read', side_effect=read), \
             patch.object(local_run, 'prepare', side_effect=prepare), redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '2', '--max-parallel', '2'])
        self.assertEqual(len(log.failures), 2)
        for task, name, message in [('job-1', 'ValueError', 'Task preparation failed'),
                                    ('job-2', 'PermissionError', 'Permission denied')]:
            event, = [event for event in log.failures if event['task_id'] == task]
            self.assertRegex(event['origin'], r'^test_local_remote\.py:\d+ prepare$')
            self.assertEqual(event, dict(task_id=task, revision=1, stage='prepare', exception_class=name,
                                         origin=event['origin']))
            marker = self.directory.parent / task / 'attempts/r1-1'
            self.assertEqual(json.loads(marker.read_text()), dict(stage='prepare', exception_class=name,
                                                                 message=message, origin=event['origin']))

    def test_pool_remote_error_does_not_format_command_or_stderr(self):
        error = subprocess.CalledProcessError(7, ['codex', PRIVATE], stderr=PRIVATE)
        with patch.object(local_run, 'execute', side_effect=error):
            self.assert_pool_failure('remote', 'CalledProcessError', 'Remote execution failed')

    def test_pool_parse_error_keeps_location_only(self):
        (self.home / 'hold').write_text('{\n' + PRIVATE)
        self.assert_pool_failure('parse', 'JSONDecodeError', 'Invalid JSON at line 2 column 1')
        self.assertFalse((self.directory / 'local-result.json').exists())

    def test_pool_empty_report_names_the_failing_check(self):
        result = dict(schema_version=1, task_id='job-1', outcome='completed', packet=None,
                      report='', artifacts=[])
        (self.home / 'hold').write_text(json.dumps(result))
        log = self.assert_pool_failure('preserve', 'GateError', 'Missing research judgment')
        self.assertRegex(log.failures[0]['origin'], r'^control\.py:\d+ validate_result$')

    def test_unknown_validation_failure_keeps_only_the_managed_origin(self):
        def validate(*args, **kwargs):
            raise ValueError('Invalid headline ' + PRIVATE)
        with patch.object(control, 'validate_result', side_effect=validate):
            log = self.assert_pool_failure('preserve', 'ValueError',
                                           'Result validation or artifact preservation failed')
        self.assertRegex(log.failures[0]['origin'], r'^test_local_remote\.py:[0-9]+ validate$')

    def test_pool_shortnote_contract_failure_after_successful_download(self):
        self.directory = self.workspace / 'local-runs/job-2'
        note = request('job-2', 'writer', 'shortnote')
        note['inputs']['note_round'] = 'draft'
        original = operator_snapshot.read
        def read(*args):
            ledger = original(*args)
            ledger.tasks.add(note)
            return ledger
        (self.home / 'codex').write_text(CODEX.replace('job-1', 'job-2'))
        with patch.object(operator_snapshot, 'read', side_effect=read):
            self.assert_pool_failure('preserve', 'GateError', 'Short note needs source and PDF', 'shortnote')
        self.assertTrue((self.directory / 'result.json').is_file())
        self.assertTrue((self.directory / 'deliverables/example.txt').is_file())
        self.assertFalse((self.directory / 'local-result.json').exists())
        self.assertFalse((self.directory / 'staged.json').exists())

    def test_pool_repairs_invalid_metadata_on_retry_with_previous_outputs(self):
        self.check_pool_package_retry()

    def test_pool_restarts_an_oversized_package_with_only_the_repair_prompt(self):
        self.check_pool_package_retry(oversized=True)

    def test_pool_restarts_a_package_with_a_missing_member_using_the_repair_prompt(self):
        self.check_pool_package_retry(missing_member=True)

    def check_pool_package_retry(self, *, oversized=False, missing_member=False):
        self.directory = self.workspace / 'local-runs/job-invented-note'
        note = request('job-invented-note', 'invented-writer', 'shortnote')
        note['inputs']['note_round'] = 'draft'
        original = operator_snapshot.read

        def read(*args):
            ledger = original(*args)
            ledger.tasks.add(note)
            return ledger

        metadata = json.loads((ENGINE_ROOT / 'scripts/short_notes/metadata.example.json').read_text())
        (self.home / 'metadata').write_text(json.dumps(metadata))
        if oversized:
            (self.home / 'oversized').touch()
        if oversized:
            logged_reason = 'Result validation or artifact preservation failed'
        else:
            logged_reason = "metadata.json: missing fields []; unknown fields ['invented_reviewer', 'source_url']"
        script = """#!/usr/bin/env python3.12
import hashlib, json, os
from pathlib import Path
home = Path(os.environ['HOME'])
deliverables = Path('deliverables')
metadata = json.loads((home / 'metadata').read_text())
previous = Path('previous-result.json')
fresh_retry = (home / 'fresh-retry').exists()
if fresh_retry:
    assert not previous.exists()
    assert not deliverables.exists()
if fresh_retry or previous.exists():
    prompt = Path('prompt.txt').read_text()
    assert prompt.count(REASON) == 1
    assert 'scripts/short_notes/metadata.example.json' in prompt
    assert 'evidence.md' in prompt
if previous.exists():
    assert not (deliverables / 'invented-unused.txt').exists()
    assert (deliverables / 'invented-note.pdf').read_bytes() == b'fixture-pdf'
    assert (deliverables / 'invented-note.tex').read_bytes() == b'fixture-tex'
    result = json.loads(previous.read_text())
else:
    deliverables.mkdir()
    (deliverables / 'invented-note.pdf').write_bytes(b'fixture-pdf')
    (deliverables / 'invented-note.tex').write_bytes(b'fixture-tex')
    if not fresh_retry:
        (deliverables / 'invented-unused.txt').write_text('unselected fixture')
        if (home / 'oversized').exists():
            metadata.update({'Invented_Name': 'invented', 'x0000-0002-1825-0097': 'invented'})
            with (deliverables / 'invented-note.pdf').open('ab') as pdf:
                pdf.write(b'x' * (4 * 1024 * 1024))
        else:
            metadata.update(invented_reviewer='invented', source_url='https://example.org')
    result = dict(schema_version=1, task_id='job-invented-note', outcome='completed',
                  report='Checked the example.', packet=None)
(deliverables / 'metadata.json').write_text(json.dumps(metadata))
artifacts = []
for name, role in [('invented-note.pdf', 'note-pdf'), ('invented-note.tex', 'note-tex'),
                   ('metadata.json', 'evidence')]:
    raw = (deliverables / name).read_bytes()
    artifacts.append(dict(name=name, role=role, agent_path='deliverables/' + name,
                          release_tag='outreach-task-job-invented-note', bytes=len(raw),
                          sha256=hashlib.sha256(raw).hexdigest()))
result['artifacts'] = artifacts
Path('result.json').write_text(json.dumps(result))
print(json.dumps(dict(type='thread.started', thread_id='invented-session')))
""".replace('REASON', repr(logged_reason))
        (self.home / 'codex').write_text(script)
        with patch.object(operator_snapshot, 'read', side_effect=read):
            log = self.assert_pool_failure('preserve', 'InvalidPackage', logged_reason, 'shortnote')
            self.assertNotRegex(log.getvalue(), r'invented_reviewer|Invented_Name|x0000-0002-1825-0097')
            self.assertEqual(self.releases.files, {})
            self.assertTrue((self.directory / 'result.json').is_file())
            self.assertFalse((self.directory / 'staged.json').exists())
            if missing_member:
                (self.directory / 'deliverables/invented-note.pdf').unlink()
            if oversized or missing_member:
                (self.home / 'fresh-retry').touch()
            steps = []

            def observe(status):
                steps.append(status)
                if status['staged'] or status['failed'] or len(steps) >= 15:
                    signal.raise_signal(signal.SIGTERM)

            with redirect_stdout(PoolLog(observe)) as log:
                local_run.main(['pool', '--kinds', 'shortnote', '--workspace', str(self.workspace),
                                '--min-parallel', '1', '--max-parallel', '1'])
        self.assertEqual(log.failures, [])
        self.assertEqual(sum(step['staged'] for step in steps), 1)
        self.assertTrue((self.directory / 'staged.json').exists())
        if oversized or missing_member:
            self.assertEqual(list(self.directory.glob('package-repair-*')), [])
            self.assertTrue((self.directory / 'result.json.superseded-1').is_file())
        self.assertEqual(json.loads(self.releases.files['outreach-task-job-invented-note', 'metadata.json']),
                         metadata)

    def test_local_package_failure_resumes_original_session_once(self):
        from managed.publication import InvalidPackage
        reason = "metadata.json: missing fields []; unknown fields ['coverage', 'source_url']"
        result = dict(schema_version=1, task_id='job-1', outcome='completed',
                      report='Checked the example.', packet=None, artifacts=[])

        def launch(*args, **kwargs):
            (self.directory / 'codex.jsonl').write_text(
                '{"type":"thread.started","thread_id":"invented-session"}\n')
            (self.directory / 'result.json').write_text(json.dumps(result))

        with patch.object(local_run, 'launch_codex', side_effect=launch) as codex, \
             patch.object(local_run.time, 'monotonic', side_effect=[100, 107]), \
             patch.object(local_run, 'preserve', side_effect=[InvalidPackage(reason),
                                                             InvalidPackage(reason)]) as preserve:
            with self.assertRaisesRegex(InvalidPackage, 'unknown fields'):
                local_run.execute(self.row, self.releases, self.directory, {}, None, timeout=10)
        self.assertEqual(preserve.call_count, 2)
        self.assertEqual(codex.call_count, 2)
        self.assertEqual([call.args[3] for call in codex.call_args_list], [10, 3])
        repair = codex.call_args.kwargs
        self.assertEqual(repair['session'], 'invented-session')
        self.assertIn(reason, repair['repair'])
        self.assertFalse((self.directory / 'staged.json').exists())

    def test_local_provenance_repair_resumes_before_upload_with_the_pinned_sentence(self):
        from test_shortnote_provenance import WORKFLOW, WRITTEN, note
        self.check_local_note_repair(WORKFLOW, note(''), ['Missing provenance sentence', WRITTEN])

    def test_local_pronoun_repair_recovers_all_excerpts_from_selected_files(self):
        from test_shortnote_provenance import WORKFLOW, PRONOUN_LABEL, note
        # Exceed the 1024-character exception transport bound. The full prompt
        # is reconstructed from the checked source, including the last line.
        tex = note(scope='His first example. ' + 'She extended the proof. ' * 60 + '\nWe cite him here.')
        self.check_local_note_repair(WORKFLOW, tex, [PRONOUN_LABEL, 'note.tex:3: His first example.',
                                                     'note.tex:4: We cite him here.', '[2, §3, p. 3]'])

    def test_local_manuscript_excerpts_stay_in_the_private_prompt(self):
        self.directory.mkdir(parents=True)
        prompt = self.directory / 'prompt.txt'
        prompt.write_text('Original task.\n')
        repair = 'Gendered third-person pronouns.\nnote.tex:2: His synthetic example.'
        with (self.directory / '.lock').open('a') as lock, \
             patch.object(local_run, 'native_with_inputs'), \
             patch.object(local_run.subprocess, 'Popen') as launch, \
             patch.object(local_run, 'wait_local', return_value=0):
            local_run.launch_codex(self.row, self.directory, None, None, None, lock, {},
                                   session='invented-session', repair=repair)
        args = launch.call_args.args[0]
        self.assertIn('resume', args)
        self.assertIn('prompt.txt', args[-1])
        self.assertNotIn('His synthetic', ' '.join(args))
        self.assertIn(repair, prompt.read_text())

    def check_local_note_repair(self, workflow, initial, expected):
        from test_shortnote_provenance import note
        self.row.update(kind='shortnote', request=request(kind='shortnote'))
        self.row['request_hash'] = control.digest(self.row['request'])

        def launch(*args, **kwargs):
            self.assertFalse(self.releases.files)
            repair = kwargs.get('repair')
            if repair:
                self.assertEqual(kwargs['session'], 'invented-session')
                for text in expected:
                    self.assertIn(text, repair)
                self.assertIn('Rebuild the PDF', repair)
            (self.directory / 'codex.jsonl').write_text(
                '{"type":"thread.started","thread_id":"invented-session"}\n')
            (self.directory / 'deliverables').mkdir(exist_ok=True)
            tex = (note() if repair else initial).encode()
            artifacts = []
            for name, role, raw in [('note.pdf', 'note-pdf', b'%PDF-' + tex), ('note.tex', 'note-tex', tex)]:
                path = 'deliverables/' + name
                (self.directory / path).write_bytes(raw)
                artifacts.append(dict(name=name, role=role, agent_path=path, release_tag='outreach-task-job-1',
                                      bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
            result = dict(schema_version=1, task_id=self.row['id'], outcome='completed', report='Synthetic.',
                          packet=None, artifacts=artifacts, formalization_gaps=[],
                          value_assessment=dict(verdict='incremental', reasons='New endpoint.'))
            (self.directory / 'result.json').write_text(json.dumps(result))

        with patch.object(control, 'shortnote_workflow', return_value=workflow), \
             patch.object(local_run, 'launch_codex', side_effect=launch) as codex:
            local_run.execute(self.row, self.releases, self.directory, {}, None)
        self.assertEqual(codex.call_count, 2)
        self.assertEqual(self.releases.files['outreach-task-job-1', 'note.tex'], note().encode())
        self.assertTrue((self.directory / 'staged.json').exists())

    def test_local_repair_stages_saved_context_for_a_pre_manifest_prompt(self):
        from managed.publication import InvalidPackage
        self.row.update(kind='shortnote', request=request(kind='shortnote'))
        ref = self.release_fixture()
        self.row['request']['inputs'] = {}
        self.row['request_hash'] = control.digest(self.row['request'])
        self.directory.mkdir(parents=True)
        context = {'thread_inputs': {'attachments': [ref]}}
        (self.directory / 'context.json').write_text(control.canonical(context))
        (self.directory / 'prompt.txt').write_text('LOCAL RUNTIME:\nOriginal draft.\n')
        (self.directory / 'codex.jsonl').write_text('{"type":"thread.started","thread_id":"fixture-session"}\n')
        result = dict(schema_version=1, task_id=self.row['id'], outcome='completed',
                      report='Synthetic package.', packet=None, artifacts=[])
        (self.directory / 'result.json').write_text(control.canonical(result))
        self.row['data']['thread_inputs'] = {'attachments': [dict(ref, name='different.pdf')]}
        codex = self.home / 'codex'
        codex.write_text(codex.read_text().replace('test ! -e .lock', 'test -f .lock'))
        with patch.object(local_run, 'preserve', side_effect=[InvalidPackage('Invalid metadata'), result]):
            local_run.execute(self.row, self.releases, self.directory, {}, None)
        self.assertIn('resume', (self.home / 'args').read_text().splitlines())
        text = (self.home / 'seen').read_text()
        assets = json.loads(text.split('PRE-STAGED RELEASE INPUTS\n', 1)[1].splitlines()[0])
        self.assertEqual([a['name'] for a in assets], [ref['name']])
        self.assertNotIn('different.pdf', text)
        self.assertFalse((self.home / 'redirect').exists())

    def test_non_allowlisted_package_errors_pass_only_fixed_summary_to_codex(self):
        from managed.publication import InvalidPackage
        result = dict(schema_version=1, task_id='job-1', outcome='completed',
                      report='Checked the example.', packet=None, artifacts=[])
        (self.home / 'codex').write_text('''#!/bin/sh
printf '%s\\n' "$@" > "$HOME/args"
cp "$HOME/result" result.json
echo '{"type":"thread.started","thread_id":"invented-session"}'
''')
        (self.home / 'result').write_text(json.dumps(result))
        messages = ["metadata.json: missing fields []; unknown fields ['Invented_Name']",
                    "metadata.json: missing fields []; unknown fields ['x0000-0002-1825-0097']",
                    'handoff.json: missing note-pdf member invented-private.md']
        for message in messages:
            with self.subTest(message=message), \
                 patch.object(local_run, 'preserve', side_effect=InvalidPackage(message)), \
                 self.assertRaises(InvalidPackage):
                local_run.execute(self.row, self.releases, self.directory, {}, None)
            args = (self.home / 'args').read_text().splitlines()
            self.assertEqual(args[-2], 'invented-session')
            self.assertIn('InvalidPackage): Result validation or artifact preservation failed.', args[-1])
            self.assertNotIn(message, args[-1])
            self.assertNotRegex(args[-1], r'Invented_Name|x0000-0002-1825-0097|invented-private')

    def retry_without_codex(self):
        (self.home / 'args').unlink(missing_ok=True)
        (self.home / 'codex-failure').touch()
        steps = []
        def observe(status):
            steps.append(status)
            if status['staged'] or status['failed'] or len(steps) >= 8:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(observe)) as log, \
             patch.object(local_run, 'native_package', side_effect=ValueError('Unsupported native action')):
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        self.assertEqual(log.failures, [])
        self.assertEqual(sum(step['staged'] for step in steps), 1)
        self.assertFalse((self.home / 'args').exists())
        self.assertTrue((self.directory / 'staged.json').exists())
        envelope = json.loads((self.directory / 'local-result.json').read_text())
        self.assertEqual(envelope['session_id'], 'remote-session')
        self.assertEqual(envelope['request_hash'], self.row['request_hash'])
        self.assertEqual(self.pointer, self.releases.body)

    def test_preexisting_download_needs_its_binding_and_keeps_old_attempt(self):
        attempts = self.directory / 'attempts'
        attempts.mkdir(parents=True)
        (attempts / 'r1-1').touch()
        (self.directory / 'context.json').write_text('{}')
        (self.directory / 'codex.jsonl').write_text('{"type":"thread.started","thread_id":"remote-session"}\n')
        (self.directory / 'result.json').write_text(json.dumps(dict(schema_version=1, task_id='job-1',
            outcome='completed', report='Checked.', artifacts=[], packet=None)))
        with self.assertRaisesRegex(ValueError, 'binding is missing'):
            local_run.execute(self.row, self.releases, self.directory, {}, None, remote={'service': 'fixture'})
        binding = dict(task_id='job-1', task_revision=1, request_hash=self.row['request_hash'])
        (self.directory / 'binding.json').write_text(json.dumps(binding))
        legacy = local_run.digest(dict(**binding, session_id='remote-session', context={},
                                      result=json.loads((self.directory / 'result.json').read_text())))
        digest = self.directory / 'parsed.sha256'
        digest.write_text('0' * 64)
        with self.assertRaisesRegex(ValueError, 'identity changed'):
            local_run.execute(self.row, self.releases, self.directory, {}, None, remote={'service': 'fixture'})
        self.assertFalse((self.directory / 'parsed.json').exists())
        digest.write_text(legacy)
        self.retry_without_codex()
        self.assertEqual(list(attempts.iterdir()), [attempts / 'r1-1'])
        self.assertEqual((attempts / 'r1-1').read_bytes(), b'')
        self.assertTrue((self.directory / 'parsed.json').is_file())
        self.assertNotEqual(digest.read_text(), legacy)

    def test_pool_preserve_retry_uses_verified_download_and_original_session(self):
        raw = b'fixture-output\n'
        asset = dict(name='example.txt', role='evidence', agent_path='deliverables/example.txt',
                     release_tag='outreach-task-job-1', bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        (self.home / 'codex').write_text(CODEX.replace('"artifacts":[]', '"artifacts":' + json.dumps([asset])))
        error = RuntimeError('GitHub release operation failed: ' + PRIVATE)
        error.github_diagnostic = 'gh release upload HTTP 503'
        with patch.object(self.releases, 'preserve_task', side_effect=error) as upload:
            self.assert_pool_failure('preserve', 'RuntimeError', 'gh release upload HTTP 503')
        upload.assert_called_once()
        self.assertFalse((self.directory / 'local-result.json').exists())
        self.assertFalse((self.directory / 'staged.json').exists())
        self.assertEqual((self.directory / 'parsed.sha256').stat().st_mode & 0o077, 0)
        with patch.object(local_run, 'preserve') as preserve:
            for filename, changed in [('codex.jsonl', dict(type='thread.started', thread_id='another-session')),
                                      ('context.json', dict(thread_inputs={'changed': True})),
                                      ('result.json', dict(report='changed')),
                                      ('parsed.json', dict(report='changed'))]:
                with self.subTest(filename=filename):
                    path = self.directory / filename
                    original = path.read_bytes()
                    path.write_text(json.dumps(changed))
                    with self.assertRaisesRegex(ValueError, 'identity changed'):
                        local_run.execute(self.row, self.releases, self.directory, {}, None, remote={'service': 'fixture'})
                    path.write_bytes(original)
            cache = self.directory / 'parsed.json'
            saved = cache.rename(self.directory / 'original.json')
            cache.symlink_to(saved)
            with self.assertRaisesRegex(ValueError, 'Unsafe result cache'):
                local_run.execute(self.row, self.releases, self.directory, {}, None, remote={'service': 'fixture'})
            cache.unlink()
            saved.rename(cache)
            digest = self.directory / 'parsed.sha256'
            saved = digest.rename(self.directory / 'original.sha256')
            with self.assertRaisesRegex(ValueError, 'identity changed'):
                local_run.execute(self.row, self.releases, self.directory, {}, None, remote={'service': 'fixture'})
            self.assertFalse(digest.exists())
            saved.rename(digest)
            for change in [dict(request_hash='0' * 64), dict(revision=2)]:
                with self.assertRaisesRegex(ValueError, 'obsolete task revision'):
                    local_run.execute({**self.row, **change}, self.releases, self.directory, {}, None,
                                      remote={'service': 'fixture'})
            preserve.assert_not_called()
        self.retry_without_codex()
        self.assertEqual(self.releases.files[asset['release_tag'], asset['name']], raw)

    def test_retry_reuses_normalized_letter_without_polishing_or_looking_up_people_again(self):
        row = copy.deepcopy(self.row)
        row['kind'] = 'reply'
        row['request']['inputs']['mailbox_observation'] = {'email': 'reply@example.invalid'}
        raw = dict(outcome='completed', packet=dict(body='Original', extra='ignored'),
                   registry_patch=dict(alias_of='other', new_contact={'name': 'Fixture'}))
        (self.home / 'hold').write_text(json.dumps(raw))
        remote = dict(service='fixture', principal='tester', root='~/outreach-runs',
                      poll_seconds=1, reasoning_effort='high', cancel=str(self.home / 'stop'))
        normalized = dict(outcome='completed', packet=dict(body='Original'),
                          registry_patch=dict(alias_of=None, new_contact=None))
        with patch.object(local_run, 'prompt', return_value='fixture'), \
             patch('managed.registry.people', side_effect=[[{'emails': ['reply@example.invalid']}], []]) as people, \
             patch.object(local_run, 'polish', side_effect=lambda value, *_: value) as polish, \
             patch.object(local_run, 'preserve', side_effect=[TimeoutError(), normalized]) as preserve, \
             patch.object(control, 'stage', return_value={'asset': 'fixture'}):
            with self.assertRaises(TimeoutError):
                local_run.execute(row, self.releases, self.directory, {}, None, remote=remote)
            self.assertFalse((self.directory / 'polish/body.txt').exists())
            cached = self.directory / 'parsed.json'
            self.assertEqual(json.loads(cached.read_text()), normalized)
            self.assertEqual(cached.stat().st_mode & 0o077, 0)
            polish.side_effect = AssertionError('A retry must not rewrite the draft')
            (self.home / 'codex-failure').touch()
            local_run.execute(row, self.releases, self.directory, {}, None, remote=remote)
        self.assertEqual([call.args[0] for call in preserve.call_args_list], [normalized, normalized])
        polish.assert_called_once()
        people.assert_called_once()

    def test_forced_remote_rerun_supersedes_both_parsed_files(self):
        args = ['run', '--task', 'job-1', '--workspace', str(self.workspace)]
        with patch.object(local_run, 'preserve', side_effect=TimeoutError()), \
             redirect_stdout(io.StringIO()), self.assertRaises(SystemExit):
            local_run.main(args)
        saved = {name: (self.directory / name).read_bytes() for name in ('parsed.json', 'parsed.sha256')}
        (self.directory / 'parsed.json.superseded-1').write_text('prior')
        (self.directory / 'polish').mkdir()
        (self.directory / 'polish/body.txt').write_text('Old letter')
        (self.directory / 'result.json').unlink()
        (self.home / 'codex').write_text(CODEX.replace('Checked.', 'Checked again.'))
        with redirect_stdout(io.StringIO()):
            local_run.main(args)
        self.assertEqual((self.directory / 'parsed.json.superseded-1').read_text(), 'prior')
        self.assertEqual((self.directory / 'polish.superseded-2/body.txt').read_text(), 'Old letter')
        self.assertFalse((self.directory / 'polish/body.txt').exists())
        for name, contents in saved.items():
            self.assertEqual((self.directory / (name + '.superseded-2')).read_bytes(), contents)
            self.assertNotEqual((self.directory / name).read_bytes(), contents)
        envelope = json.loads((self.directory / 'local-result.json').read_text())
        self.assertEqual(envelope['result']['report'], 'Checked again.')

    def test_recovered_rejections_do_not_label_a_later_python_staging_failure(self):
        (self.home / 'retry-poll').touch()
        (self.home / 'retry-cleanup').touch()
        upload = self.releases.upload
        def lose_reply(path):
            upload(path)
            raise TimeoutError(PRIVATE)
        with patch.object(self.releases, 'upload', side_effect=lose_reply) as stage:
            self.assert_pool_failure('stage', 'TimeoutError', 'Operation timed out')
        stage.assert_called_once()
        self.assertTrue((self.home / 'retried-poll').exists())
        self.assertTrue((self.home / 'retried-cleanup').exists())
        self.assertTrue((self.directory / 'result.json').exists())
        self.assertFalse((self.directory / 'staged.json').exists())
        envelope = (self.directory / 'local-result.json').read_bytes()
        uploaded = dict(self.releases.assets)
        self.retry_without_codex()
        self.assertEqual((self.directory / 'local-result.json').read_bytes(), envelope)
        self.assertEqual(self.releases.assets, uploaded)

    def test_cleanup_503_does_not_label_a_codex_failure(self):
        (self.home / 'codex-failure').touch()
        (self.home / 'retry-cleanup').touch()
        self.assert_pool_failure('remote', 'GateError', 'Remote Codex failed')
        self.assertTrue((self.home / 'retried-cleanup').exists())
        self.assertEqual((self.directory / 'codex.stderr.log').read_text(), 'fixture-stderr\n')
        self.assertFalse((self.directory / 'result.json').exists())

    def assert_cleanup_refused(self, fault):
        (self.home / fault).touch()
        with redirect_stdout(io.StringIO()) as log, redirect_stderr(io.StringIO()) as errors, \
             self.assertRaises(SystemExit) as error:
            local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
        self.assertEqual(error.exception.code, 2)
        self.assertEqual(log.getvalue(), '')
        self.assertIn('Remote cleanup unconfirmed for job-1-r1', errors.getvalue())
        self.assertTrue((self.home / 'observed').exists())
        self.assertFalse((self.directory / 'staged.json').exists())
        self.assertEqual(self.pointer, self.releases.body)
        lock = self.remote / '.job-1.lock'
        self.assertTrue((self.remote / 'job-1-r1').is_dir())
        self.assertFalse((lock / 'stopping').exists())
        pid = int((lock / 'pid').read_text())
        os.kill(pid, 0)
        # Release the synthetic leader through its loop condition.
        lock.rename(self.remote / 'released')

    def test_remote_wrong_group_preserves_worker_and_reservation(self):
        self.assert_cleanup_refused('wrong-group')

    def test_remote_reused_pid_preserves_worker_and_reservation(self):
        self.assert_cleanup_refused('reused')
        self.assertFalse((self.home / 'polled').exists())

    def test_failed_launch_with_empty_group_requires_manual_check(self):
        (self.home / 'start-failure').touch()
        with redirect_stdout(io.StringIO()) as log, redirect_stderr(io.StringIO()) as errors, \
             self.assertRaises(SystemExit) as exit_status:
            local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace)])
        self.assertEqual(exit_status.exception.code, 2)
        self.assertEqual(log.getvalue(), '')
        error = errors.getvalue()
        self.assertIn('Remote cleanup unconfirmed for job-1-r1', error)
        self.assertIn('without a stopping record', error)
        self.assertIn('Manually check', error)
        self.assertNotIn(str(self.home), error)
        self.assertFalse((self.home / 'polled').exists())
        lock = self.remote / '.job-1.lock'
        self.assertTrue((self.remote / 'job-1-r1').is_dir())
        self.assertTrue((lock / 'pid').is_file())
        self.assertFalse((lock / 'stopping').exists())
        self.assertFalse((self.directory / 'staged.json').exists())

    def test_pool_restart_reattaches_original_success_after_rate_limited_download(self):
        marker = self.home / 'limit-download'
        marker.touch()
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
            local_run.main(['run', '--task', 'job-1', '--workspace', str(self.workspace), '--timeout', '10'])
        self.assertEqual(error.exception.code, 2)
        saved = self.directory / 'remote-reservation.json'
        self.assertEqual(json.loads(saved.read_text())['owner'], (self.remote / '.job-1.lock/owner').read_text().strip())
        self.assertFalse((self.directory / 'result.json').exists())
        self.assertEqual((self.remote / 'job-1-r1/exit.status').read_text(), '0\n')
        marker.unlink()
        retry_at = json.loads(saved.read_text())['retry_ms'] / 1000
        (self.home / 'args').unlink()
        context = (self.directory / 'context.json').read_bytes()
        steps = []
        def observe(status):
            steps.append(status)
            if time.time() < retry_at - .05:
                self.assertFalse((self.directory / 'result.json').exists())
            if status['staged'] or len(steps) >= 16:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1'])
        self.assertEqual(sum(s['staged'] for s in steps), 1)
        self.assertFalse((self.home / 'args').exists())
        self.assertFalse(saved.exists())
        self.assertEqual((self.directory / 'context.json').read_bytes(), context)
        self.assertEqual((self.directory / 'deliverables/example.txt').read_text(), 'fixture-output\n')
        self.assertEqual(list(self.remote.iterdir()), [])
        self.assertNotIn('error_code', log.getvalue())
        self.assertEqual(self.pointer, self.releases.body)

    def test_pool_retries_unconfirmed_cleanup_then_stages_without_new_execution(self):
        marker = self.home / 'limit-cleanup'
        marker.touch()
        saved = self.directory / 'remote-reservation.json'
        steps = []
        # Retry-After and the cleanup sweep may span a variable number of polls.
        # Stop on a terminal status. The deadline only guards against a hang.
        deadline = time.monotonic() + 60
        def observe(status):
            steps.append(status)
            if status.get('cleanup_pending') and marker.exists():
                self.assertTrue(json.loads(saved.read_text())['retry_ms'])
                self.assertTrue((self.directory / 'result.json').exists())
                marker.unlink()
                (self.home / 'args').unlink()
            if status['staged'] or status['unresolved'] or time.monotonic() >= deadline:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '1', '--timeout', '10'])
        self.assertFalse(marker.exists())
        self.assertFalse(saved.exists())
        self.assertEqual(sum(s['staged'] for s in steps), 1)
        self.assertFalse((self.home / 'args').exists())
        self.assertEqual(sum(s['failed'] for s in steps), 1)
        self.assert_failure(log, 'cleanup', 'CleanupUnconfirmed', 'Remote cleanup unconfirmed',
                            http_status=429, error_code=1005)
        self.assertTrue((self.directory / 'staged.json').exists())
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_standalone_recovery_precedes_refresh_and_skips_new_codex(self):
        # The result was installed but the original cleanup could not verify
        # the group. Restoring the probe should suffice for the next run.
        blocker = self.home / 'wrong-group'
        blocker.touch()
        args = ['run', '--task', 'job-1', '--workspace', str(self.workspace)]
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exit_status:
            local_run.main(args)
        self.assertEqual(exit_status.exception.code, 2)
        self.assertTrue((self.directory / 'result.json').exists())
        blocker.unlink()
        (self.home / 'args').unlink()
        with redirect_stdout(io.StringIO()):
            local_run.main(args)
        self.assertFalse((self.home / 'args').exists())
        self.assertFalse((self.directory / 'remote-reservation.json').exists())
        self.assertTrue((self.directory / 'staged.json').exists())
        self.assertEqual(list(self.remote.iterdir()), [])

    def test_missing_handles_report_every_outstanding_task_without_private_details(self):
        original = operator_snapshot.read
        def read(*params):
            ledger = original(*params)
            ledger.tasks.add(request('job-2', 'job-2'))
            return ledger
        with patch.object(operator_snapshot, 'read', side_effect=read), \
             patch.object(local_run, 'execute', side_effect=local_run.CleanupUnconfirmed(PRIVATE)), \
             redirect_stdout(PoolLog(lambda s: signal.raise_signal(signal.SIGTERM) if s['failed'] else None)) as log, \
             redirect_stderr(io.StringIO()) as errors, \
             self.assertRaises(SystemExit) as status:
            try:
                local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                                '--min-parallel', '2', '--max-parallel', '2', '--remote-cleanup-seconds', '1'])
            except local_run.CleanupUnconfirmed as exc:
                local_run.exit_cleanup(exc)
        self.assertEqual(status.exception.code, 2)
        self.assertEqual(len(log.failures), 2)
        summary, *messages = errors.getvalue().splitlines()
        self.assertEqual(json.loads(summary)['unresolved'], [
            dict(run=f'job-{n}-r1', reason='Missing local reservation') for n in [1, 2]])
        self.assertEqual(messages, [
            'Remote cleanup unconfirmed for job-1-r1', 'Remote cleanup unconfirmed for job-2-r1'])
        self.assertNotIn('private prompt', log.getvalue())

    def test_pool_success_stages_once_and_reuses_local_result(self):
        (self.home / 'retry-upload').touch()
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
        self.assertTrue((self.home / 'retried-upload').exists())
        self.assertFalse((self.directory / 'attempts').exists())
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

    def test_cleanup_failure_blocks_only_that_task_and_continues_healthy_work(self):
        original = operator_snapshot.read
        barrier = threading.Barrier(2, timeout=10)
        started, finished, steps = [], [], []
        def observe(status):
            steps.append(status)
            if len(finished) == 2 or len(steps) >= 12:
                signal.raise_signal(signal.SIGTERM)
        def read(*params):
            ledger = original(*params)
            for task in ('job-2', 'job-3'):
                if task not in started:
                    ledger.tasks.add(request(task, task))
            return ledger
        def execute(row, *args, remote, **_options):
            started.append(row['id'])
            if row['id'] == 'job-3':
                time.sleep(2.5)
                finished.append((row['id'], Path(remote['cancel']).exists()))
                return
            barrier.wait()
            if row['id'] == 'job-1':
                raise local_run.CleanupUnconfirmed('fixture ' + PRIVATE)
            # Keep the sibling in flight through the next scheduler poll.
            time.sleep(3.5)
            finished.append((row['id'], Path(remote['cancel']).exists()))
        with patch.object(operator_snapshot, 'read', side_effect=read) as reads, \
             patch.object(local_run, 'execute', side_effect=execute), redirect_stdout(PoolLog(observe)) as log, \
             self.assertRaisesRegex(local_run.CleanupUnconfirmed, 'job-1-r1'):
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '2', '--max-parallel', '2', '--remote-cleanup-seconds', '2'])
        self.assertCountEqual(started, ['job-1', 'job-2', 'job-3'])
        self.assertCountEqual(finished, [('job-2', False), ('job-3', False)])
        self.assertGreaterEqual(reads.call_count, 2)
        self.assertTrue(any(s['unresolved'] and s['starting'] for s in steps))
        self.assert_failure(log, 'cleanup', 'CleanupUnconfirmed', 'Remote cleanup unconfirmed')

    def test_orphan_is_listed_without_spending_an_attempt_then_rechecked_on_restart(self):
        orphan = self.remote / 'job-1-r1'
        orphan.mkdir(parents=True)
        (orphan / 'evidence').write_text(PRIVATE)
        steps = []
        def observe(status):
            steps.append(status)
            if status['unresolved'] or len(steps) >= 6:
                signal.raise_signal(signal.SIGTERM)
        args = ['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                '--min-parallel', '1', '--max-parallel', '1']
        with redirect_stdout(PoolLog(observe)), redirect_stderr(io.StringIO()), \
             self.assertRaisesRegex(local_run.CleanupUnconfirmed, 'job-1-r1'):
            local_run.main(args)
        reason = 'Remote run directory without a lock'
        self.assertEqual(steps[-1]['unresolved'], [dict(run='job-1-r1', reason=reason)])
        self.assertEqual(sum(s['failed'] for s in steps), 0)
        self.assertEqual((orphan / 'evidence').read_text(), PRIVATE)
        self.assertFalse((self.remote / '.job-1.lock').exists())
        self.assertFalse((self.directory / 'attempts/r1-1').exists())
        marker = self.directory / 'quarantine-r1.json'
        self.assertEqual(json.loads(marker.read_text())['message'], reason)
        self.assertEqual(marker.stat().st_mode & 0o077, 0)
        (self.home / 'nyxid-called').unlink()
        with patch.object(operator_snapshot, 'read') as read, redirect_stdout(io.StringIO()) as listing:
            local_run.main(['list-unresolved', '--workspace', str(self.workspace)])
        read.assert_not_called()
        self.assertFalse((self.home / 'nyxid-called').exists())
        self.assertEqual(listing.getvalue(), f'job-1-r1\t{reason}\n')
        (orphan / 'evidence').unlink()
        orphan.rmdir()
        steps.clear()
        def restart(status):
            steps.append(status)
            if status['staged'] or len(steps) >= 12:
                signal.raise_signal(signal.SIGTERM)
        with redirect_stdout(PoolLog(restart)):
            local_run.main(args)
        self.assertEqual(sum(s['staged'] for s in steps), 1)
        self.assertFalse(marker.exists())

    def test_scheduler_failure_still_reports_in_flight_cleanup_failure(self):
        scheduler = self.home / 'scheduler'
        scheduler.write_text('''#!/bin/sh
read -r settings
echo '"snapshot"'
read -r tasks
echo '{"status":{},"start":["job-1"]}'
exit 1
''')
        scheduler.chmod(0o700)
        def execute(row, *args, remote, **_options):
            deadline = time.monotonic() + 5
            while not Path(remote['cancel']).exists():
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            raise local_run.CleanupUnconfirmed(row['id'])
        with patch.object(local_run, 'NATIVE', scheduler), patch.object(local_run, 'execute', side_effect=execute), \
             redirect_stdout(io.StringIO()), self.assertRaisesRegex(local_run.CleanupUnconfirmed, 'job-1') as error:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace)])
        self.assertIn('scheduler failed', str(error.exception.__context__))

    def test_gate_and_worker_failures_exhaust_a_revision_across_restarts(self):
        args = ['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                '--min-parallel', '1', '--max-parallel', '1']
        def prepare(row, *_, **_options):
            if not (self.directory / 'attempts').exists():
                raise ValueError('gate')
            return row
        def observe(status):
            steps.append(status)
            if status['failed'] or len(steps) >= 3 or not (status['starting'] or status['active']):
                signal.raise_signal(signal.SIGTERM)
        with patch.object(local_run, 'prepare', side_effect=prepare) as gate, \
             patch.object(local_run, 'execute', side_effect=ValueError('worker')) as execute:
            for expected in [1, 1, 1, 0]:
                steps = []
                with redirect_stdout(PoolLog(observe)):
                    local_run.main(args)
                self.assertEqual(sum(step['starting'] for step in steps), expected)
                self.assertEqual(sum(step['failed'] for step in steps), expected)
        self.assertEqual(gate.call_count, 3)
        self.assertEqual(execute.call_count, 2)
        self.assertCountEqual([p.name for p in (self.directory / 'attempts').iterdir()],
                              ['r1-1', 'r1-2', 'r1-3'])

    def test_pool_refreshes_selection_and_checks_each_expansion(self):
        pressure = self.home / 'memory_pressure'
        pressure.write_text('#!/bin/sh\ncat "$HOME/reading"\n')
        release = threading.Event()
        starts = []
        samples = iter(['first', 34, 35, 90])
        reads = []
        original = operator_snapshot.read
        def read(*params):
            ledger = original(*params)
            reads.append(1)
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
        def observe(status):
            if status['active'] == 2:
                release.set()
                signal.raise_signal(signal.SIGTERM)
        with patch.object(operator_snapshot, 'read', side_effect=read), \
             patch.object(local_run, 'execute', side_effect=execute), redirect_stdout(PoolLog(observe)) as log:
            local_run.main(['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                            '--min-parallel', '1', '--max-parallel', '2'])
        steps = [json.loads(line) for line in log.getvalue().splitlines()]
        self.assertEqual([s['free_percent'] for s in steps], [None, 34, 35, 90, None])
        self.assertEqual([s['starting'] for s in steps], [1, 0, 0, 1, 0])
        self.assertEqual(len(reads), 4)
        self.assertIsNone(steps[-1]['snapshot_ok'])
        self.assertEqual(starts, ['job-1', 'job-2'])
        self.assertTrue(all(step['active'] + step['starting'] <= 2 for step in steps))
        self.assertEqual(self.pointer, self.releases.body)

    def test_cancel_drops_only_interruption_and_still_records_other_failures(self):
        args = ['pool', '--kinds', 'research', '--workspace', str(self.workspace),
                '--min-parallel', '1', '--max-parallel', '1']
        def execute(*args, remote, **kwargs):
            Path(remote['cancel']).touch()
            raise error
        with patch.object(local_run, 'execute', side_effect=execute):
            for number, error in enumerate([ValueError('Local Codex interrupted'),
                                            ValueError('Local Codex interrupted later'),
                                            local_run.CleanupUnconfirmed('Remote run interrupted')]):
                with redirect_stdout(PoolLog(lambda _: None)) as log:
                    if isinstance(error, local_run.CleanupUnconfirmed):
                        with self.assertRaises(local_run.CleanupUnconfirmed):
                            local_run.main(args)
                    else:
                        local_run.main(args)
                self.assertEqual(len(log.failures), 1)
                self.assertEqual(len(list((self.directory / 'attempts').glob('r1-*'))), number)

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
                    return original(*params)
                def observe(status):
                    if (self.home / 'args').exists() or len(seen) >= 8:
                        signal.raise_signal(sig)
                with patch.object(operator_snapshot, 'read', side_effect=read), redirect_stdout(PoolLog(observe)) as log:
                    local_run.main(args)
                steps = [s for line in log.getvalue().splitlines() if 'starting' in (s := json.loads(line))]
                failure, = log.failures
                self.assertRegex(failure['origin'], r'^local_run\.py:\d+ launch_codex$')
                self.assertEqual(failure, dict(task_id='job-1', revision=1, stage='remote',
                                               exception_class='GateError', origin=failure['origin']))
                self.assertEqual(list((self.directory / 'attempts').glob('r1-*')), [])
                self.assertEqual([s['starting'] for s in steps[:3]], [0, 0, 1])
                self.assertEqual(sum(s['starting'] for s in steps), 1)
                self.assertEqual(len(seen), 3)
                self.assertIsNone(steps[-1]['snapshot_ok'])
                self.assertTrue((self.home / 'args').exists())
                self.assertEqual(list(self.remote.iterdir()), [])
                self.assertFalse((self.directory / 'result.json').exists())
                self.assertEqual(signal.getsignal(sig), previous)
                self.assertEqual(self.pointer, self.releases.body)


def setUpModule():
    use_cli_config()
