"""GitHub-hosted commands with one private output boundary."""
from . import data_writes, recording

import base64
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
from tempfile import TemporaryDirectory

from .location import DATA_BRANCH, DATA_REPO, DATA_ROOT, load_config
from .process_groups import TERMINATION_GRACE_SECONDS
from .run_log import OUTPUT, public_run, register_secret

# One deadline covers the private check, Git, backoffs and the success log.
# The coordinator sets 150s. Other jobs allow up to half the 900s delivery
# window, so a healthy full fetch can run longer than a typical checkout.
CHECKOUT_BUDGET_SECONDS = 450
CHECKOUT_FETCH_TIMEOUT = 300
CHECKOUT_FETCH_RETRY_DELAYS = (1, 2)


def checkout_deadline():
    try:
        seconds = float(os.environ.get('OUTREACH_CHECKOUT_BUDGET_SECONDS', CHECKOUT_BUDGET_SECONDS))
    except ValueError:
        raise ValueError('Invalid checkout budget seconds') from None
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError('Invalid checkout budget seconds')
    return time.monotonic() + seconds


def data_checkout(deadline=None):
    from .control import KINDS, Releases, workflow
    from .tick import artifact_io_budget
    if deadline is None:
        deadline = checkout_deadline()

    def remaining(cap=None, *, grace=0):
        seconds = deadline - time.monotonic() - grace
        if seconds <= 0:
            raise TimeoutError('Data checkout deadline reached')
        return seconds if cap is None else min(seconds, cap)

    # The initial gh API check runs before any Git timeout can take effect.
    with artifact_io_budget(time.monotonic, time.monotonic() + remaining(30)):
        Releases().require_private()
    DATA_ROOT.mkdir(exist_ok=True)
    token = os.environ['GH_TOKEN']
    # GitHub accepts this username for both PATs and App installation tokens.
    auth = base64.b64encode(('x-access-token:' + token).encode()).decode()
    register_secret(auth)
    url = f'https://github.com/{DATA_REPO}.git'
    if not (DATA_ROOT / '.git').exists():
        recording.run(['git', 'init', '--quiet', str(DATA_ROOT)], check=True, timeout=remaining())
    origin = recording.run(['git', 'remote', 'get-url', 'origin'], cwd=DATA_ROOT,
                           capture_output=True, timeout=remaining())
    if origin.returncode:
        recording.run(['git', 'remote', 'add', 'origin', url], cwd=DATA_ROOT, check=True, timeout=remaining())
    elif origin.stdout.strip()!=url.encode():
        recording.run(['git', 'remote', 'set-url', 'origin', url], cwd=DATA_ROOT, check=True, timeout=remaining())
    for attempt in range(len(CHECKOUT_FETCH_RETRY_DELAYS) + 1):
        timeout = remaining(CHECKOUT_FETCH_TIMEOUT, grace=TERMINATION_GRACE_SECONDS)
        # Backoff can oversleep. Recheck the usable Git time before a retry.
        if attempt and timeout < data_writes.FETCH_LOW_SPEED_SECONDS:
            raise TimeoutError('Insufficient time for another data fetch')
        started = time.monotonic()
        outcome = 'failed'
        try:
            data_writes.network_git(
                '-c', f'http.https://github.com/.extraheader=AUTHORIZATION: basic {auth}',
                *data_writes.FETCH_HTTP_OPTIONS, 'fetch', '--quiet', '--no-tags', 'origin',
                f'refs/heads/{DATA_BRANCH}', cwd=DATA_ROOT, timeout=timeout)
            outcome = 'ok'
            break
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            outcome = 'TimeoutExpired' if isinstance(error, subprocess.TimeoutExpired) else 'CalledProcessError'
            if attempt == len(CHECKOUT_FETCH_RETRY_DELAYS):
                raise
            delay = CHECKOUT_FETCH_RETRY_DELAYS[attempt]
            required = delay + data_writes.FETCH_LOW_SPEED_SECONDS + TERMINATION_GRACE_SECONDS
            if deadline - time.monotonic() < required:
                raise
        finally:
            emit = OUTPUT.get()
            if emit is not None:
                emit(f'checkout-fetch attempt={attempt+1} {outcome} {time.monotonic()-started:.1f}s')
        time.sleep(delay)
    data_writes.network_git('checkout', '--quiet', '--detach', 'FETCH_HEAD', cwd=DATA_ROOT,
                            timeout=remaining(60, grace=TERMINATION_GRACE_SECONDS))
    # Save scoped authentication inside the private checkout for subsequent git operations.
    recording.run(['git', 'config', 'http.https://github.com/.extraheader', 'AUTHORIZATION: basic ' + auth],
                   cwd=DATA_ROOT, check=True, timeout=remaining())
    load_config(production=True)
    for kind in sorted(KINDS):
        workflow(kind)


def credentials():
    if not os.environ.get('OUTREACH_NYX_SESSION'):
        return
    recording.run([sys.executable, '-m', 'pip', 'install', '--quiet', 'PyNaCl==1.6.2', 'msal==1.37.0'],
                   check=True)
    from .credentials import main
    return main(['hosted'] + (['--force-refresh'] if os.environ.get('FORCE_REFRESH') == 'true' else []))


def restore_credentials():
    path = os.environ.get('OUTREACH_CREDENTIAL_FILE')
    if path and Path(path).is_file():
        for line in Path(path).read_text().splitlines():
            key, value = line.split('=', 1)
            register_secret(value)
            os.environ[key] = value


def coverage():
    from . import maintenance
    paths = ('tables/results.json',)
    with TemporaryDirectory() as directory:
        upstream = Path(directory) / 'upstream'
        data_writes.network_git('clone', '--quiet', '--filter=blob:none', '--depth=1', '--no-checkout',
                                '--single-branch', '--branch', 'dev',
                                'https://github.com/the-omega-institute/trureturing.git', str(upstream))
        # Both worktree commands can fetch missing blobs from the partial clone.
        data_writes.network_git('-C', str(upstream), 'sparse-checkout', 'set', 'Blueprint')
        data_writes.network_git('-C', str(upstream), 'checkout', '--quiet', 'dev')
        for attempt in range(3):
            print(maintenance.upstream(upstream, 'HEAD'))
            print(maintenance.check())
            if not data_writes.commit_paths(paths, 'Refresh upstream short-note coverage'):
                return 0
            if data_writes.push(check=False).returncode == 0:
                return 0
            if attempt < 2:
                source = data_writes.fetch()
                data_writes.git(DATA_ROOT, 'reset', '--hard', source)
    return 1


def foundation(action):
    from .unittest_summary import public_lines

    env = {**os.environ, 'OUTREACH_PUBLIC_LOG': '0', 'GIT_ALLOW_PROTOCOL': 'file'}
    if action == 'foundation':
        recording.run([sys.executable, '-m', 'managed.maintenance', 'check-engine'], env=env, check=True)
        directory = 'managed/tests'
    else:
        directory = 'scripts/short_notes'
    with TemporaryDirectory() as temporary:
        summary = Path(temporary) / 'unittest-summary.json'
        result = recording.run([sys.executable, '-m', 'managed.unittest_summary', str(summary),
                                'discover', '-s', directory], env=env)
        emit = OUTPUT.get()
        if emit is not None:
            for line in public_lines(summary):
                emit(line)
        return result.returncode


def command(action, *, deadline=None):
    if action in {'foundation', 'delivery-tests'}:
        return foundation(action)
    if action == 'checkout':
        return data_checkout(deadline)
    if action == 'credentials':
        return credentials()
    if action == 'coverage':
        return coverage()
    restore_credentials()
    if action == 'control':
        from .control import main
        return main([os.environ.get('CONTROL_ACTION') or 'tick'])
    if action == 'submissions':
        from .submission_sync import main
        return main(['--apply', '--push'])
    from scripts.short_notes import service
    if action == 'pages':
        with feed_cache():
            return service.main(['sync'])
    # Actions prints step env values. Read private selection fields from the
    # event file inside the captured process instead of interpolating them in YAML.
    selection = None
    probe = False
    if os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch':
        event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text(encoding='utf-8'))
        inputs = event.get('inputs') or {}
        selection = service.workflow_selection(inputs)
        raw_probe = inputs.get('zenodo_probe', False)
        if type(raw_probe) is not bool and raw_probe not in ('true', 'false'):
            raise ValueError('Invalid Zenodo probe input')
        probe = raw_probe is True or raw_probe == 'true'
        if probe and (not selection or selection['action'] != 'publish'):
            raise ValueError('Zenodo probe requires an explicit single-note publish selection')
    if selection is None:
        selection = json.loads(os.environ.get('OUTREACH_NOTE_REQUEST') or '{}')
    else:
        os.environ['NOTE_ACTION'] = selection['action']
        # No stale secret or environment field may bleed into a manual selection.
        for variable in ('NOTE_ID', 'NOTE_REVISION', 'RECOVER_RECORD', 'REUSE_DRAFT_FROM',
                         'PREFERRED_PUBLICATION', 'BATCH_LIMIT'):
            os.environ.pop(variable, None)
    for key, variable in (('id', 'NOTE_ID'), ('revision', 'NOTE_REVISION'),
                          ('recover_record', 'RECOVER_RECORD'), ('reuse_draft_from', 'REUSE_DRAFT_FROM'),
                          ('limit', 'BATCH_LIMIT'), ('publication', 'PREFERRED_PUBLICATION')):
        if key in selection:
            value = json.dumps(selection[key]) if key == 'publication' else str(selection[key])
            os.environ[variable] = value
    with feed_cache():
        return service.main(['ci', '--zenodo-probe'] if probe else ['ci'])


@contextmanager
def feed_cache():
    """Restore a disposable control-Release asset outside the data checkout."""
    from .control import Releases
    from .location import ENGINE_ROOT, hosted
    from scripts.short_notes.service import FEED_CACHE_ASSET, FEED_CACHE_ENV
    if not hosted() or DATA_ROOT == ENGINE_ROOT:
        yield
        return
    releases = Releases()
    with TemporaryDirectory(prefix='outreach-feed-cache-') as directory:
        path = Path(directory) / FEED_CACHE_ASSET
        private = False
        try:
            releases.require_private()
            private = True
            release = releases.release()
            if any(asset['name'] == FEED_CACHE_ASSET for asset in (release or {}).get('assets', [])):
                releases.download(FEED_CACHE_ASSET, directory)
        except (ValueError, RuntimeError, OSError, subprocess.TimeoutExpired):
            # Missing/unavailable/partial cache downloads are just cold jobs.
            path.unlink(missing_ok=True)
        before = path.read_bytes() if path.is_file() else None
        previous = os.environ.get(FEED_CACHE_ENV)
        os.environ[FEED_CACHE_ENV] = str(path)
        try:
            yield
        finally:
            if previous is None:
                os.environ.pop(FEED_CACHE_ENV, None)
            else:
                os.environ[FEED_CACHE_ENV] = previous
            if private and path.is_file() and path.read_bytes() != before:
                try:
                    releases.ensure()
                    # Only this disposable asset is mutable; never use the
                    # ledger pointer or immutable-input upload interfaces.
                    releases.run('release', 'upload', releases.tag, str(path),
                                 '--repo', releases.repo, '--clobber')
                except (ValueError, RuntimeError, OSError, subprocess.TimeoutExpired) as error:
                    print('feed-cache upload skipped: ' + type(error).__name__, file=sys.stderr)


def main(action):
    tick = action == 'control' and (os.environ.get('CONTROL_ACTION') or 'tick') == 'tick'
    persist = action not in {'foundation', 'delivery-tests'}
    deadline = checkout_deadline() if action == 'checkout' else None
    return public_run(lambda: command(action, deadline=deadline), action, tick=tick, persist=persist,
                      deadline=deadline)


if __name__ == '__main__':
    action = sys.argv[1] if len(sys.argv) == 2 else ''
    if action not in {'checkout', 'credentials', 'control', 'coverage', 'submissions', 'pages', 'notes', 'foundation', 'delivery-tests'}:
        raise SystemExit(2)
    raise SystemExit(main(action))
