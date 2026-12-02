"""Python-first pool memory admission scripts. Refresh with --extract."""
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

import runner
from managed.scenario_contract import dump
from managed.tasks import Tasks

ROOT = Path(__file__).resolve().parents[1]
CASES = ROOT / 'scenarios/cases'
SOURCE = 'test_sandbox_memory.MemoryTests.test_python_first_cases'
GIB = 1024 ** 3
ENTRY = dict(sandbox_id='sbx_memory', workspace_id='wks_memory', state='active',
             agents_placed=4, idle_since=runner.NOW)


def reading(**overrides):
    return dict(sandbox_id=ENTRY['sandbox_id'], memory_bytes_used=2 * GIB,
                memory_bytes_limit=8 * GIB, memory_bytes_peak=3 * GIB,
                cpu_millis_limit=2000, kills=0, allocation_failures=0, **overrides)


def call(adapter, method, args=(), kwargs=None, **observation):
    return dict(adapter=adapter, method=method, args=list(args), kwargs=kwargs or {},
                **observation)


def expected_admissions(name):
    if name in {'red-line', 'kills', 'allocation_failures', 'cooldown-fallback',
                'cooldown-above-fixed'}:return 0
    if name in {'estimate', 'projection-red-line', 'configured-ceiling',
                'workspace-ceiling', 'review-reserve'}:return 1
    if name in {'healthy-below-fixed', 'at-red-line'}:return 7
    if name in {'fresh-cache', 'stale-cache', 'future-cache', 'no-reading'}:return 4
    return 2


def candidates():
    variants = ['step', 'estimate', 'ceiling-16', 'configured-ceiling', 'workspace-ceiling',
                'red-line', 'nullable', 'fresh-cache', 'stale-cache', 'future-cache',
                'same-tick-completion', 'review-reserve', 'simultaneous-review', 'absent',
                'kills', 'allocation_failures', 'cooldown-fallback', 'cooldown-expired',
                '404', '422', 'timeout', 'malformed', 'wrong-sandbox', 'bad-counter',
                'healthy-below-fixed', 'healthy-growth-above-fixed', 'projection-red-line',
                'at-red-line', 'cooldown-above-fixed', 'no-reading']
    variants += ['missing-' + field for field in reading() if field != 'sandbox_id']
    for name in variants:
        config = dict(max_sandboxes=1, agents_per_sandbox=6, memory_admission={})
        resource = reading()
        live = 4
        prior = None
        options = {}
        sandbox = dict(status='active', limits={'max_agents_per_workspace': 16})
        if name == 'estimate': live = 6; resource['memory_bytes_used'] = 5 * GIB
        if name == 'same-tick-completion': live = 6
        if name in {'healthy-below-fixed', 'at-red-line'}:
            live = 3
            config['agents_per_sandbox'] = 10
            resource.update(memory_bytes_used=1_860_000_000, memory_bytes_limit=8_590_000_000)
        if name == 'healthy-growth-above-fixed': live = 10; config['agents_per_sandbox'] = 10
        if name == 'projection-red-line':
            live = 10
            config['agents_per_sandbox'] = 10
            config['memory_admission']['min_agent_bytes'] = GIB
            resource.update(memory_bytes_used=7 * GIB, memory_bytes_limit=10 * GIB)
        if name == 'at-red-line':
            resource.update(memory_bytes_used=8 * GIB, memory_bytes_limit=10 * GIB)
        if name == 'no-reading': live = 0
        if name == 'ceiling-16': live = 14; resource['memory_bytes_limit'] = 16 * GIB
        if name == 'configured-ceiling': config['memory_admission']['max_agents_per_sandbox'] = 5
        if name == 'workspace-ceiling': sandbox['limits']['max_agents_per_workspace'] = 5
        if name == 'red-line': resource['memory_bytes_used'] = 7 * GIB
        if name == 'nullable':
            for key in ('memory_bytes_peak', 'cpu_millis_limit', 'kills', 'allocation_failures'):
                resource[key] = None
        if name.endswith('cache') or name in {'kills', 'allocation_failures', 'cooldown-fallback', 'cooldown-expired', 'cooldown-above-fixed', '404', '422'}:
            prior = dict(reading=reading(), reading_at=runner.NOW)
        if name.endswith('cache'):
            live = 0
            prior['reading_at'] = runner.NOW + (1 if name == 'future-cache' else
                                               -901 if name == 'stale-cache' else -900)
        if name in {'kills', 'allocation_failures'}: resource[name] = 1
        if name.startswith('cooldown-'):
            prior['cooldown_until'] = runner.NOW + (0 if name == 'cooldown-expired' else 100)
        if name == 'cooldown-above-fixed': live = 12; config['agents_per_sandbox'] = 10
        if name == 'wrong-sandbox': resource['sandbox_id'] = 'sbx_other'
        if name == 'bad-counter': resource['kills'] = True
        if name == 'malformed': resource = []
        if name.startswith('missing-'): resource.pop(name.removeprefix('missing-'))
        if name == 'absent': config.pop('memory_admission')
        if name in {'review-reserve', 'simultaneous-review'}: options['reserve_review_slots'] = 1
        attempts = 8 if name in {'healthy-below-fixed', 'at-red-line'} else 4
        with tempfile.TemporaryDirectory() as directory:
            tasks = Tasks(Path(directory) / 'state.sqlite3', clock=lambda: runner.NOW)
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('sandbox_pool', json.dumps([ENTRY])))
            if prior:
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                 ('sandbox_pool_memory', json.dumps({ENTRY['sandbox_id']: prior})))
            for i in range(live + attempts):
                request = dict(schema_version=1, id=f'memory-{i}', kind='research',
                               owner=f'owner-{i}', inputs={}, source_revision='a' * 40,
                               workflow_hash='b' * 64)
                row = tasks.add(request)
                if i < live:
                    data = dict(agent_id=f'agt_memory_{i}', sandbox_id=ENTRY['sandbox_id'])
                    if i == 0 and name == 'simultaneous-review':
                        data['hosted_review'] = dict(agent_id='agt_review', create_key='review-key',
                                                     phase='running', sandbox_id=ENTRY['sandbox_id'])
                    tasks.update(row['id'], row['revision'], 'running', data)
            initial = dump(tasks)
            tasks.close()
        script = [call('cma', 'request', ['/api/v1/sandboxes/' + ENTRY['sandbox_id']], result=sandbox)]
        if live and 'memory_admission' in config:
            observation = dict(result=resource)
            if name in {'404', '422', 'cooldown-fallback'}:
                observation = dict(error=dict(type='CMARequestError', status=422 if name == '422' else 404,
                                              message='synthetic resource refusal', cma_body={}))
            if name == 'timeout': observation = dict(error=dict(type='TimeoutError', message='synthetic timeout'))
            agent = 'agt_review' if name == 'simultaneous-review' else 'agt_memory_0'
            script.append(call('cma', 'request', [f'/api/v1/agents/{agent}/resources'], **observation))
        script.append(call('ledger', 'save', result=None))
        actions = [dict(op='health')]
        updates = 0
        success = expected_admissions(name)
        for i in range(attempts):
            actions.append(dict(op='admit', id=f'memory-{live+i}'))
            if i < success: updates += 1
            if i == 1 and name == 'same-tick-completion':
                actions.append(dict(op='complete', id=f'memory-{live}'))
                updates += 1
        yield dict(schema_version=1, id='memory-' + name, stage='pool', operation='memory-tick',
                   source_test=SOURCE, initial_rows=initial, initial_files={}, runtime={},
                   config={'sandbox_pool': config}, options=options, arguments=[], keywords={},
                   script=script, adapter_attributes={}, now=runner.NOW, workflow='b' * 64,
                   actions=actions, update_times=[[runner.NOW, runner.NOW]] * updates)


def extract():
    ids = []
    for case in candidates():
        case.update(runner.execute(copy.deepcopy(case), capture=True))
        assert case['error'] is None, case['error']
        case.pop('error')
        runner.execute(case)
        (CASES / (case['id'] + '.json')).write_text(json.dumps(case, ensure_ascii=False, separators=(',', ':')) + '\n')
        ids.append(case['id'])
    path = ROOT / 'scenarios/test-map.json'
    mapping = json.loads(path.read_text())
    mapping[SOURCE] = ids
    path.write_text(json.dumps(mapping, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({'extracted': len(ids)}))


class MemoryTests(unittest.TestCase):
    def test_python_first_cases(self):
        for path in sorted(CASES.glob('memory-*.json')):
            case = json.loads(path.read_text())
            with self.subTest(case=path.stem):
                runner.execute(case)
                admitted = sum(available for available, _ in case['expected_result'])
                name = path.stem.removeprefix('memory-')
                self.assertEqual(admitted, expected_admissions(name))
                if name == 'absent':continue
                decision = case['expected_runtime']['memory_states'][ENTRY['sandbox_id']]['decision']
                telemetry = case['expected_runtime']['memory_states'][ENTRY['sandbox_id']]['telemetry']
                for field in ('admission_limit', 'remaining_admissions', 'allowed_new_agents', 'reason'):
                    self.assertIn(field, telemetry)
                explicit = {
                    'healthy-below-fixed': (10, 2, 'healthy'),
                    'healthy-growth-above-fixed': (12, 2, 'healthy'),
                    'projection-red-line': (11, 1, 'healthy'),
                    'at-red-line': (10, 0, 'healthy'),
                    'red-line': (4, 0, 'below_red_line'),
                    'cooldown-fallback': (4, 0, 'oom_cooldown'),
                    'cooldown-above-fixed': (10, 0, 'oom_cooldown'),
                    'no-reading': (6, 0, 'reading_unavailable'),
                }
                if name in explicit:
                    self.assertEqual(tuple(decision[k] for k in
                                           ('admission_limit', 'allowed_new_agents', 'reason')), explicit[name])


if __name__ == '__main__':
    if sys.argv[1:] == ['--extract']: extract()
    else: unittest.main()
