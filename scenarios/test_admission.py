"""Python-first workflow-repin regressions. Refresh with --extract."""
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
SOURCE = 'test_admission.AdmissionTests.test_python_first_cases'


def request(index, *, workflow='a'*64):
    return dict(schema_version=1, id=f'note-{index:03d}', kind='shortnote',
                owner=f'owner-{index:03d}', inputs={}, source_revision='a'*40,
                workflow_hash=workflow)


def candidates():
    from chain_order import candidates as chain_candidates
    yield from chain_candidates()
    for name, count, limit, mismatch in [
            ('queue-300-workflow-change', 300, 12, False),
            ('queue-300-pin-mismatch', 300, 12, True),
            ('successor-keeps-position', 3, 1, False),
            ('repeated-repins-and-recovery', 3, 1, False),
            ('unreached-queue-unchanged', 20, 0, False),
            ('budget-reserve', 1, 1, False),
            ('credit-refusal-no-churn', 3, 1, False),
            ('dirty-current-pin-refused', 3, 1, False),
            ('unavailable-old-pin', 3, 2, False),
            ('unavailable-current-pin-refused', 3, 1, True),
            ('legacy-alias-requires-new-request', 3, 1, False),
    ]:
        with tempfile.TemporaryDirectory() as directory:
            tasks = Tasks(Path(directory)/'state.sqlite3', clock=lambda: runner.NOW)
            # The normal coordinator has already initialized pool bookkeeping.
            for key in ('sandbox_pool', 'sandbox_pool_cleanup', 'sandbox_pool_errors'):
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (key, '[]'))
            for index in range(count): tasks.add(request(index, workflow='b'*64 if mismatch else 'a'*64))
            initial = dump(tasks)
            tasks.close()
        case = dict(schema_version=1, id='admission-'+name, stage='admission', source_test=SOURCE,
                    initial_rows=initial, initial_files={}, script=[], adapter_attributes={},
                    config=dict(paused=False, kinds={'shortnote': True}, max_active=limit, agent_template={}),
                    now=runner.NOW, workflow='b'*64, revision='b'*40,
                    pin_workflows={'a'*40: 'a'*64, 'b'*40: 'b'*64})
        if name in {'successor-keeps-position', 'repeated-repins-and-recovery'}:
            case['steps'] = [dict(op='repin', id='note-000', workflow='b'*64, source='b'*40)]
        if name == 'repeated-repins-and-recovery':
            case['steps'] += [dict(op='repin', id='$last', workflow='c'*64, source='c'*40),
                              dict(op='update', id='$last', state='queued', data={})]
            case.update(workflow='c'*64, revision='c'*40)
            case['pin_workflows']['c'*40] = 'c'*64
        if name == 'budget-reserve': case['tick_seconds'] = 149
        if name == 'credit-refusal-no-churn': case['slot_blocked'] = ['note-000']
        if name == 'dirty-current-pin-refused': case['pin_workflows']['b'*40] = 'c'*64
        if name == 'unavailable-old-pin': case['pin_workflows']['a'*40] = None
        if name == 'legacy-alias-requires-new-request':
            case['legacy_workflow'] = 'a'*64
            case['steps'] = [dict(op='update', id='note-000', state='queued', data={
                'workflow_binding': dict(legacy_hash='a'*64, workflow_hash='b'*64)})]
        if name == 'unavailable-current-pin-refused':
            case['revision'] = 'a'*40
            case['pin_workflows']['a'*40] = None
            # Binding is deliberately unavailable: both implementations fail closed.
        yield case


def extract():
    ids = []
    for case in candidates():
        observation = runner.execute(case, capture=True)
        case.update(observation)
        if case['error'] is None: case.pop('error')
        runner.execute(case)
        (CASES/(case['id']+'.json')).write_text(json.dumps(case, ensure_ascii=False, separators=(',', ':'))+'\n')
        ids.append(case['id'])
    mapping = json.loads((ROOT/'scenarios/test-map.json').read_text())
    mapping[SOURCE] = ids
    (ROOT/'scenarios/test-map.json').write_text(json.dumps(mapping, ensure_ascii=False, indent=2)+'\n')
    print(json.dumps({'extracted': len(ids)}))


class AdmissionTests(unittest.TestCase):
    def test_python_first_cases(self):
        for path in sorted(CASES.glob('admission-*.json')):
            with self.subTest(case=path.stem):
                case = json.loads(path.read_text())
                runner.execute(case)
                rows = case['expected_final_rows']['tasks']['rows']
                requests = case['expected_result'] or []
                name = path.stem.removeprefix('admission-')
                if name.startswith('chain-'):
                    ids=[r['id'] for r in requests]
                    if name in {'chain-global','chain-global-saved','chain-free-group','chain-free-group-saved'}:
                        self.assertEqual(set(ids),{'contact','mathesis'})
                    elif name=='chain-blocked-downstream':
                        self.assertEqual(ids,['revision','new-note'])
                    elif name=='chain-local-kinds-saved':
                        self.assertEqual(ids,['reply','triage'])
                        block=next(r['payload'] for r in case['expected_final_rows']['pipeline_state']['rows']
                                   if r['key']=='credit_block')
                        self.assertIsNone(block['probe_task'])
                        initial = {r['id']: r for r in case['initial_rows']['tasks']['rows']}
                        for row in rows:
                            if row['kind'] in case['config']['sandbox_pool']['local_kinds']:
                                self.assertEqual(row, initial[row['id']])
                    else:
                        self.assertEqual(ids[:6:2],['reply','triage','correspondence'])
                        self.assertLess(ids.index('contact'),ids.index('revision'))
                        self.assertLess(ids.index('mathesis'),ids.index('new-note'))
                        if name=='chain-followup':
                            self.assertEqual(ids[3:6:2],['followup-note','followup-mathesis'])
                elif name.startswith('queue-300'):
                    self.assertEqual([r['owner'] for r in requests], [f'owner-{i:03d}' for i in range(12)])
                    self.assertEqual(len(rows), 312)
                    initial = {r['id']: r for r in case['initial_rows']['tasks']['rows']}
                    self.assertEqual([r for r in rows if r['id'].startswith('note-') and r['id'] >= 'note-012'],
                                     [initial[f'note-{i:03d}'] for i in range(12, 300)])
                elif name in {'successor-keeps-position', 'repeated-repins-and-recovery'}:
                    self.assertEqual([r['owner'] for r in requests], ['owner-000'])
                    successors = [r for r in rows if r['id'].startswith('shortnote-')]
                    self.assertTrue(all(r['data']['queue_order'] == 1 for r in successors))
                elif name in {'budget-reserve', 'unreached-queue-unchanged', 'dirty-current-pin-refused', 'unavailable-current-pin-refused'}:
                    self.assertFalse(requests)
                    self.assertEqual(case['expected_final_rows'], runner.logical(case['initial_rows']))
                elif name == 'credit-refusal-no-churn':
                    self.assertEqual([r['owner'] for r in requests], ['owner-001'])
                    self.assertEqual(next(r for r in rows if r['id'] == 'note-000'), case['initial_rows']['tasks']['rows'][0])
                elif name == 'legacy-alias-requires-new-request':
                    self.assertEqual([r['owner'] for r in requests], ['owner-000'])
                    self.assertEqual(next(r for r in rows if r['id'] == 'note-000')['data']['reason'],
                                     'Workflow changed; stage a new request revision')
                for request in requests:
                    self.assertEqual(request['workflow_hash'], case['workflow'])
                    self.assertEqual(request['workflow_hash'], case['pin_workflows'][request['source_revision']])


if __name__ == '__main__':
    if sys.argv[1:] == ['--extract']: extract()
    else: unittest.main()
