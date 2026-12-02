"""Python-first pool memory admission scripts. Refresh with --extract."""
import copy
import json
from pathlib import Path
import sys
import subprocess
import tempfile
import unittest
from unittest.mock import patch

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
                'cooldown-above-fixed', 'saved-red-timeout', 'saved-red-invalid',
                'saved-red-cooldown', 'peak-blocks-growth', 'oom-null-usage'}:return 0
    if name in {'estimate', 'projection-red-line', 'configured-ceiling',
                'workspace-ceiling', 'review-reserve', 'peak-bounds-growth'}:return 1
    if name in {'healthy-below-fixed', 'at-red-line'}:return 7
    if name in {'fresh-cache', 'stale-cache', 'future-cache', 'no-reading',
                'saved-red-empty', 'saved-red-completion', 'saved-red-stale',
                'saved-growth-timeout', 'prune-state', 'prune-disabled'}:return 4
    return 2


def candidates():
    variants = ['step', 'estimate', 'ceiling-16', 'configured-ceiling', 'workspace-ceiling',
                'red-line', 'nullable', 'fresh-cache', 'stale-cache', 'future-cache',
                'same-tick-completion', 'review-reserve', 'simultaneous-review', 'absent',
                'kills', 'allocation_failures', 'cooldown-fallback', 'cooldown-expired',
                '404', '422', 'timeout', 'malformed', 'wrong-sandbox', 'bad-counter',
                'healthy-below-fixed', 'healthy-growth-above-fixed', 'projection-red-line',
                'at-red-line', 'cooldown-above-fixed', 'no-reading',
                'saved-red-timeout', 'saved-red-invalid', 'saved-red-cooldown',
                'saved-red-empty', 'saved-red-completion', 'saved-red-stale',
                'saved-growth-timeout', 'peak-bounds-growth', 'peak-blocks-growth',
                'prune-state', 'prune-disabled', 'oom-null-usage']
    variants += ['missing-' + field for field in reading()]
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
        if name == 'configured-ceiling':
            config['agents_per_sandbox'] = 5
            config['memory_admission']['max_agents_per_sandbox'] = 5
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
        if name.startswith('saved-'):
            live = 6
            prior = dict(reading=reading(), reading_at=runner.NOW - 600,
                         decision={'admission_limit': 6})
            if name != 'saved-growth-timeout':
                prior['reading'].update(memory_bytes_used=7_500_000_000,
                                        memory_bytes_limit=8_590_000_000)
            else:prior['decision']['admission_limit'] = 8; live = 2
            if name == 'saved-red-stale':prior['reading_at'] = runner.NOW - 901; live = 2
            if name == 'saved-red-empty':live = 0
            if name == 'saved-red-completion':live = 1; prior['decision']['admission_limit'] = 1
            if name == 'saved-red-invalid':resource.pop('sandbox_id')
            if name == 'saved-red-cooldown':prior['cooldown_until'] = runner.NOW + 100
        if name.startswith('peak-'):
            live = 6
            resource['memory_bytes_peak'] = int((5.5 if name == 'peak-bounds-growth' else 6.5) * GIB)
        if name == 'oom-null-usage':
            prior = dict(reading=reading(), reading_at=runner.NOW - 600)
            resource.update(memory_bytes_used=None, kills=1)
        if name == 'prune-disabled':config.pop('memory_admission')
        if name == 'absent': config.pop('memory_admission')
        if name in {'review-reserve', 'simultaneous-review'}: options['reserve_review_slots'] = 1
        attempts = 8 if name in {'healthy-below-fixed', 'at-red-line'} else 4
        with tempfile.TemporaryDirectory() as directory:
            tasks = Tasks(Path(directory) / 'state.sqlite3', clock=lambda: runner.NOW)
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('sandbox_pool', json.dumps([ENTRY])))
            if prior:
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                 ('sandbox_pool_memory', json.dumps({ENTRY['sandbox_id']: prior})))
            if name in {'prune-state', 'prune-disabled'}:
                live = 0
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                 ('sandbox_pool_cleanup', json.dumps([dict(ENTRY, sandbox_id='sbx_cleanup',
                                      state='failed', cleanup_checked_at=runner.NOW,
                                      cleanup={'agent_sweep_version': 1,
                                               'reason': 'synthetic retained Sandbox',
                                                              'sandbox_retired': False})])))
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                 ('sandbox_pool_memory', json.dumps({sid: {'cooldown_until': runner.NOW + 100}
                                      for sid in ('sbx_cleanup', 'sbx_removed')})))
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
            if name == 'timeout' or (name.startswith('saved-') and name != 'saved-red-invalid'):
                observation = dict(error=dict(type='TimeoutError', message='synthetic timeout'))
            agent = 'agt_review' if name == 'simultaneous-review' else 'agt_memory_0'
            script.append(call('cma', 'request', [f'/api/v1/agents/{agent}/resources'], **observation))
        script.append(call('ledger', 'save', result=None))
        actions = [dict(op='health')]
        updates = 0
        if name == 'saved-red-completion':
            actions.append(dict(op='complete', id='memory-0'))
            updates += 1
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
    def test_saved_red_line_timeout_preserves_six_with_fixed_count_ten(self):
        case = next(case for case in candidates() if case['id'] == 'memory-saved-red-timeout')
        case['config']['sandbox_pool']['agents_per_sandbox'] = 10
        result = runner.execute(copy.deepcopy(case), capture=True)
        self.assertIsNone(result['error'])
        self.assertEqual(sum(available for available, _ in result['expected_result']), 0)
        decision = result['expected_runtime']['memory_states'][ENTRY['sandbox_id']]['decision']
        self.assertEqual(decision['admission_limit'], 6)
        self.assertEqual(decision['fixed_limit'], 10)
        self.assertEqual(decision['reading_age_seconds'], 600)

    def test_python_native_adapter_failure_scenarios_preserve_fixed_admission(self):
        # Rust's in-process policy has no executable boundary. Exercise the
        # Python adapter's process boundary against a real pool tick separately.
        case = next(case for case in candidates() if case['id'] == 'memory-saved-growth-timeout')
        for failure in (FileNotFoundError('synthetic missing binary'),
                        subprocess.TimeoutExpired('synthetic policy', 5),
                        subprocess.CompletedProcess([], 0, stdout='{'),
                        subprocess.CompletedProcess([], 0, stdout='[]')):
            kwargs = {'side_effect': failure} if isinstance(failure, Exception) else {'return_value': failure}
            with self.subTest(failure=failure), patch('managed.sandbox_memory.subprocess.run', **kwargs):
                result = runner.execute(copy.deepcopy(case), capture=True)
                self.assertIsNone(result['error'])
                self.assertEqual(sum(available for available, _ in result['expected_result']), 4)

    def test_config_ceiling_scenarios_use_native_validation(self):
        from managed.sandbox_memory import validate
        for fixed, maximum in ((6, 5), (10, 9)):
            with self.subTest(fixed=fixed, maximum=maximum), self.assertRaises(ValueError):
                validate({'agents_per_sandbox': fixed,
                          'memory_admission': {'max_agents_per_sandbox': maximum}})
        validate({'agents_per_sandbox': 6, 'memory_admission': {'max_agents_per_sandbox': 6}})

    def test_python_first_cases(self):
        for path in sorted(CASES.glob('memory-*.json')):
            case = json.loads(path.read_text())
            with self.subTest(case=path.stem):
                runner.execute(case)
                admitted = sum(available for available, _ in case['expected_result'])
                name = path.stem.removeprefix('memory-')
                self.assertEqual(admitted, expected_admissions(name))
                if name in {'absent', 'prune-disabled'}:
                    if name == 'prune-disabled':
                        rows = case['expected_final_rows']['pipeline_state']['rows']
                        saved = next(row['payload'] for row in rows if row['key'] == 'sandbox_pool_memory')
                        self.assertEqual(set(saved), {'sbx_cleanup'})
                    continue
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
                    'saved-red-timeout': (6, 0, 'below_red_line'),
                    'saved-red-invalid': (6, 0, 'below_red_line'),
                    'saved-red-cooldown': (6, 0, 'oom_cooldown'),
                    'saved-red-empty': (6, 0, 'empty_sandbox'),
                    'saved-red-completion': (6, 0, 'empty_sandbox'),
                    'saved-red-stale': (6, 0, 'reading_unavailable'),
                    'saved-growth-timeout': (6, 0, 'healthy'),
                    'peak-bounds-growth': (7, 1, 'healthy'),
                    'peak-blocks-growth': (6, 0, 'healthy'),
                    'oom-null-usage': (4, 0, 'oom_cooldown'),
                }
                if name in explicit:
                    self.assertEqual(tuple(decision[k] for k in
                                           ('admission_limit', 'allowed_new_agents', 'reason')), explicit[name])
                if name == 'prune-state':
                    rows = case['expected_final_rows']['pipeline_state']['rows']
                    saved = next(row['payload'] for row in rows if row['key'] == 'sandbox_pool_memory')
                    self.assertEqual(set(saved), {ENTRY['sandbox_id'], 'sbx_cleanup'})


if __name__ == '__main__':
    if sys.argv[1:] == ['--extract']: extract()
    else: unittest.main()
