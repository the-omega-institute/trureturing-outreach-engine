"""Wire the native first-turn bundle decisions to existing Release, CMA and ledger ports."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

from . import cma_journal
from .cma import CMA
from .note_chain import call_native
from .tick import artifact_io_budget, artifact_io_timeout


def anchor(state):
    return json.dumps({key: state[key] for key in ('bytes', 'sha256', 'manifest_sha256')},
                      separators=(',', ':'))


# Reserve the maximum rendered length before offload selection. Zero disables the bundle.
EMPTY_ANCHOR = anchor(dict(bytes=0, sha256='0'*64, manifest_sha256='0'*64)) + ' '*6


def native(operation, previous, **values):
    return call_native({'schema': 'outreach.inputs-bundle.v1', 'operation': operation,
                        'previous': previous, **values}, program='outreach-creation-recovery',
                       label='Inputs bundle')


def prepare(row, releases, folder, roots, paths, worktree, *, clock=time.monotonic, deadline=None):
    from .control import AGENT_PATH_RULES
    request, data = row['request'], row['data']
    previous = data['inputs_bundle']
    args = dict(task=row['id'], agent=data['agent_id'], root=str(worktree),
                command=data['command_key'], repo=releases.repo,
                inputs=[request['inputs'], data.get('prompt_offload'),
                        data.get('thread_inputs'), data.get('mailbox_history')],
                roots={pin: str(root) for pin, root in roots.items()}, paths=paths,
                rules=AGENT_PATH_RULES, pins={pin: request[pin] for pin in paths})
    plan = native('plan', previous, **args)
    if plan.get('state', {}).get('reason') == 'source-unavailable':
        artifact_io_timeout()
        if releases.fetch_workflow_revision(request['source_revision'], engine='policy_revision' in paths):
            plan = native('plan', previous, **args)
    if 'assets' not in plan:
        return plan
    with tempfile.TemporaryDirectory(dir=folder) as temp:
        cutoff = (deadline if deadline is not None else clock() + 30) - plan['reserve_seconds']
        with artifact_io_budget(clock, cutoff):
            for index, asset in enumerate(plan['assets']):
                if clock() >= cutoff:
                    print('inputs-bundle-asset-skip', row['id'], 'budget', file=sys.stderr)
                    break
                dest = Path(temp) / str(index)
                dest.mkdir()
                tag, name = asset['tag'], asset['name']
                try:
                    releases.run('release', 'download', tag, '--repo', releases.repo,
                                 '--pattern', name, '--dir', str(dest))
                except Exception as exc:
                    print('inputs-bundle-asset-skip', row['id'], type(exc).__name__, file=sys.stderr)
        effect = native('build', previous, folder=temp, **args)
        for reason in effect.pop('omissions', []):
            print('inputs-bundle-asset-skip', row['id'], reason, file=sys.stderr)
        return effect


def problem_body(exc):
    try:
        body = getattr(exc, 'body', None)
        if body is None and hasattr(exc, 'read'):
            body = exc.read(65536)
        if isinstance(body, bytes):
            return body.decode('utf-8', 'replace')
        return json.dumps(body)
    except Exception:
        pass
    return None


def check_metadata(state):
    if (state.keys() - {'status', 'reason', 'key', 'path', 'sha256', 'manifest_sha256',
                        'bytes', 'files', 'attempt', 'assets'}
            or any(asset.keys() != {'path', 'sha256', 'bytes'} for asset in state.get('assets', []))):
        raise ValueError('Unexpected inputs bundle metadata')


def check_intent(effect, agent, path):
    state = effect['state']
    check_metadata(state)
    if state['status'] == 'skipped' and isinstance(state['reason'], str):
        return state
    body = effect['body']
    if (state['status'] != 'pending' or state['attempt'] not in (1, 2) or not isinstance(state['assets'], list)
            or not state['key'].startswith('outreach-inputs-')
            or not 0 < state['bytes'] <= 8 * 1024 * 1024 or state['files'] <= 0
            or effect['endpoint'] != '/api/v1/agents/' + agent + '/files'
            or body['directory'] is not False or not body['content_base64']
            or body.get('expected_sha256') is not None or len(state['sha256']) != 64
            or len(state['manifest_sha256']) != 64
            or body['path'] != path or state['path'] != path):
        raise ValueError('Invalid inputs bundle intent')
    return state


def mutate(cma, effect, state, task, step):
    artifact_io_timeout()
    try:
        if step == 'delete':
            query = urlencode({'path': state['path']})
            view = cma.request(effect['endpoint'] + '?' + query, 'DELETE', key=state['key'] + '-replace')
        else:
            key = state['key'] + ('-retry' if step == 'retry' else '')
            view = cma.request(effect['endpoint'], 'POST', effect['body'], key)
    except Exception as exc:
        status, code, view = getattr(exc, 'code', None), problem_body(exc), None
        print('inputs-bundle-write', task, type(exc).__name__, file=sys.stderr)
    else:
        status, code = 200, None
    return dict(http=status, code=code, view=view, step=step)


def receipt(state, response):
    # The POST may have consumed the remaining budget. Resolve its receipt
    # locally even then, so a lost response keeps the original handle.
    decision = native('receipt', state, **response)
    result = decision['state']
    step = decision.get('next')
    check_metadata(result)
    if (result['status'] not in ('written', 'skipped', 'pending')
            or any(result[k] != v for k, v in state.items() if k != 'status')
            or (result['status'] == 'skipped' and not result['reason'])
            or (result['status'] == 'pending' and state['attempt'] != 1)
            or (step is not None and (response['step'], step) not in (('create', 'delete'), ('delete', 'retry')))):
        raise ValueError('Invalid inputs bundle receipt')
    return result, step, decision.get('problem')


def deliver(ledger, cma, row, folder, roots, paths):
    tick = getattr(ledger, 'tick', None)
    clock = tick.clock if tick else time.monotonic
    deadline = min(clock() + 30, tick.limit()) if tick else clock() + 30
    task = row['id']
    problems = []
    fallback = None

    def update(current, state):
        data = {**current['data'], 'inputs_bundle': state}
        if state.get('manifest_sha256') and 'prompt' in data:
            data['prompt'] = data['prompt'].replace(EMPTY_ANCHOR, anchor(state), 1)
        return ledger.tasks.update(task, current['revision'], current['state'],
                                   data)

    agent = row['data']['agent_id']
    try:
        with artifact_io_budget(clock, deadline):
            artifact_io_timeout()
            root = CMA.worktree_root(cma, agent)
            if not root.parts:
                raise ValueError('Missing worktree')
            effect = prepare(row, ledger.releases, folder, roots, paths, root, clock=clock, deadline=deadline)
            state = check_intent(effect, agent, str(root / '.outreach-inputs' / (task + '.tar')))
        if state['status'] == 'pending':
            row = update(row, state)
            cma_journal.checkpoint(ledger, 'inputs-bundle', state['key'], row)
            start = clock()
            intent, step = state, 'create'
            while step:
                with artifact_io_budget(clock, deadline):
                    if step == 'delete':
                        artifact_io_timeout()
                        row = update(row, state)
                        cma_journal.checkpoint(ledger, 'inputs-bundle', intent['key'] + '-replace', row)
                    response = mutate(cma, effect, intent, task, step)
                state, step, problem = receipt(intent, response)
                if step:
                    fallback = state
                if problem and problem not in problems:
                    problems.append(problem)
            if state['status'] == 'written':
                print(f"inputs-bundle {task} bytes={state['bytes']} files={state['files']} {clock()-start:.3f}s",
                      file=sys.stderr, flush=True)
    except Exception as exc:
        # The optional native helper may be absent or speak an older protocol.
        reason = 'budget' if isinstance(exc, (TimeoutError, subprocess.TimeoutExpired)) else 'input-unavailable'
        state = fallback or {**row['data']['inputs_bundle'], 'status': 'skipped', 'reason': reason}
        state.pop('asset_cache', None)
        print('inputs-bundle-error', task, type(exc).__name__, file=sys.stderr)
    if state['status'] == 'pending':
        print('inputs-bundle-pending', task, file=sys.stderr, flush=True)
    elif state['status'] == 'skipped':
        print('inputs-bundle-skip', task, state['reason'], *problems, file=sys.stderr, flush=True)
    if state != row['data']['inputs_bundle']:
        row = update(row, state)
        ledger.save()
    return row


def delete_bundle(cma, data, *, task, tick=None):
    state = data.get('inputs_bundle', {})
    if not state.get('path') or state.get('deleted') or (data.get('cleanup') or {}).get('deleted'):
        return
    clock = tick.clock if tick else time.monotonic
    try:
        deadline = clock() + artifact_io_timeout(3)
        with artifact_io_budget(clock, min(deadline, tick.limit()) if tick else deadline):
            artifact_io_timeout()
            query = urlencode({'path': state['path']})
            cma.request('/api/v1/agents/' + data['agent_id'] + '/files?' + query,
                        'DELETE', key=state['key'] + '-delete')
    except Exception as exc:
        if getattr(exc, 'code', None) != 404:
            print('inputs-bundle-cleanup', task, type(exc).__name__, file=sys.stderr)
            return
    state['deleted'] = True
