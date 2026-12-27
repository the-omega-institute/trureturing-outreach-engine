"""Branch-aware persistence for maintained data tables."""
from . import recording

import base64
import json
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import urlencode

from .location import DATA_BRANCH, DATA_ROOT

# Git requires an author address. This synthetic one carries no account identity.
AUTHOR = ('-c', 'user.name=Outreach automation', '-c', 'user.email=automation@example.invalid')
FETCH_LOW_SPEED_SECONDS = 30
FETCH_HTTP_OPTIONS = ('-c', 'http.lowSpeedLimit=1', '-c', f'http.lowSpeedTime={FETCH_LOW_SPEED_SECONDS}')


def network_git(*args, cwd=None, check=True, timeout=60):
    """Bound Git and its transport helpers, including lazy fetches on checkout."""
    return recording.run(['git', *args], cwd=cwd, check=check, timeout=timeout, kill_group=True)


def git(root, *args, check=True):
    if args[0] in ('fetch', 'push'):
        options = FETCH_HTTP_OPTIONS if args[0] == 'fetch' else ()
        return network_git(*AUTHOR, *options, *args, cwd=root, check=check)
    return recording.run(['git', *AUTHOR, *args], cwd=root, check=check)


def commit_paths(paths, message, root=DATA_ROOT):
    changes = recording.check_output(['git', 'status', '--porcelain', '--', *paths], cwd=root)
    if not changes:
        return False
    git(root, 'add', '--', *paths)
    git(root, 'diff', '--cached', '--check', '--', *paths)
    git(root, 'commit', '--only', '-m', message, '--', *paths)
    return True


def push(root=DATA_ROOT, *, check=True):
    return git(root, 'push', 'origin', f'HEAD:refs/heads/{DATA_BRANCH}', check=check)


def publish_submission_files(files, root=DATA_ROOT):
    """Publish an isolated Rust transaction on the configured private branch."""
    from .submissions import sync_native
    limits = sync_native('limits')
    return sync_native('persist', root=str(Path(root).resolve()), branch=DATA_BRANCH,
                       files=files, timeout=limits['publication_seconds'])


def fetch(root=DATA_ROOT):
    git(root, 'fetch', 'origin', f'refs/heads/{DATA_BRANCH}')
    return 'FETCH_HEAD'


def contents_update(run, repo, path, transform, message):
    endpoint = f'repos/{repo}/contents/{path}'
    current = json.loads(run('api', endpoint + '?' + urlencode({'ref': DATA_BRANCH})))
    original = base64.b64decode(current['content'])
    updated, result = transform(original)
    if updated != original:
        body = {'message': message, 'sha': current['sha'], 'branch': DATA_BRANCH,
                'content': base64.b64encode(updated).decode('ascii')}
        with tempfile.TemporaryDirectory() as directory:
            request = Path(directory) / 'update.json'
            request.write_text(json.dumps(body), encoding='utf-8')
            run('api', '--method', 'PUT', endpoint, '--input', str(request))
    return result
