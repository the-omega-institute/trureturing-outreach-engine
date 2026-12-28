"""Python-first workflow-repin regressions. Refresh with --extract."""
import base64
from contextlib import closing
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import runner
from managed import control
from managed.queue import Queue, canonical, digest
from managed.scenario_contract import dump
from managed.tasks import Tasks, WORKFLOW_CHANGED
from managed.tests.fixture_legacy_pins import apply_case, cases as legacy_cases

ROOT = Path(__file__).resolve().parents[1]
CASES = ROOT / 'scenarios/cases'
SOURCE = 'test_admission.AdmissionTests.test_python_first_cases'
LEGACY_SHAPES = (
    'matching-digest', 'local-after-uplift', 'split-local', 'prior-provisioning',
    'local-after-cma', 'cma-hidden-result', 'local-hidden-result', 'local-path-suffix',
    'cma-explanation', 'missing-executor', 'active-gate-hold', 'local-live-successor',
    'prior-execution',
)


def request(index, *, workflow='a'*64):
    return dict(schema_version=1, id=f'note-{index:03d}', kind='shortnote',
                owner=f'owner-{index:03d}', inputs={}, source_revision='a'*40,
                workflow_hash=workflow)


def uplift(tasks, index, name):
    held = name == 'uplift-recovery'
    parent = tasks.add(dict(request(index), id=f'draft-{index}', inputs=dict(note_round='draft')))
    result = dict(outcome='completed', report='Synthetic draft')
    link = dict(task_id=parent['id'], purpose='shortnote-uplift', result_hash=digest(result))
    child = request(index)
    if held and index != 1:
        child.update(source_revision='b'*40, workflow_hash='b'*64)
    child['inputs'] = dict(automation_parent=link, previous_result=result, note_round='uplift')
    tasks.add(child)
    data = dict(result=result, continuation_id='different-child' if held and index == 2 else child['id'])
    parent = tasks.update(parent['id'], parent['revision'], 'round-complete', data)
    if name == 'uplift-blocked-repin' or (held and index >= 3):
        state = 'superseded' if index in (0, 3) else 'held'
        parent = tasks.update(parent['id'], parent['revision'], state,
                              dict(data, reason='Separate operator decision'))
    if name == 'workflow-registered-uplift':
        tasks.update(child['id'], 1, 'held', dict(reason=WORKFLOW_CHANGED))
    elif held or name == 'workflow-recovery-limits':
        # Historical repins could overwrite an unrelated hold or supersession.
        for _ in range(2):
            parent = tasks.update(parent['id'], parent['revision'], 'revising', parent['data'])
        tasks.update(child['id'], 1, 'held', dict(reason='Shortnote uplift needs the completed previous round'))


def candidates():
    from chain_order import candidates as chain_candidates
    yield from chain_candidates()
    for name, count, limit, mismatch in [
            ('uplift-repin', 1, 1, False),
            ('uplift-blocked-repin', 2, 2, False),
            ('uplift-recovery', 5, 0, False),
            ('workflow-holds', 3, 0, False),
            ('workflow-registered-uplift', 1, 0, False),
            ('workflow-delivery-evidence', 3, 0, False),
            ('workflow-recovery-limits', 9, 0, False),
            ('legacy-source-pins', len(LEGACY_SHAPES), 3, True),
            ('queue-300-workflow-change', 300, 12, False),
            ('local-queue-300-workflow-change', 300, 12, False),
            ('local-resume-wrap', 35, 0, False),
            ('local-letters-first', 35, 0, False),
            ('local-letters-wrap', 70, 0, False),
            ('local-budget-reserve', 1, 0, False),
            ('local-cma-restart', 1, 1, True),
            ('local-covered-answer', 2, 0, True),
            ('local-contact-holds', 2, 0, True),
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
            if name in {'local-resume-wrap', 'local-letters-first'}:
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('local_admission_cursor', '33'))
            if name == 'local-letters-wrap':
                # Three full passes of 16 checks each through 20 notes and 50 letters.
                tasks.db.executemany('INSERT INTO pipeline_state VALUES(?,?)',
                                     [('local_admission_cursor', '8'), ('local_letter_cursor', '68')])
            if name == 'workflow-delivery-evidence':
                Queue(None, {'reply': 'e'*64}, connection=tasks.db)
            if name == 'legacy-source-pins':
                shapes = legacy_cases()
                for stale in ('note-002', 'deleted'):
                    tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('legacy-pin-status:' + stale, '{}'))
            for index in range(count):
                if name.startswith('uplift-') or name == 'workflow-registered-uplift':
                    uplift(tasks, index, name)
                    continue
                task = request(index, workflow='b'*64 if mismatch else 'a'*64)
                if name == 'workflow-recovery-limits':
                    # Same scheduling priority so the two budgets really alternate.
                    uplift(tasks, index, 'workflow-registered-uplift')
                    uplift(tasks, 100 + index, name)
                    continue
                if name == 'workflow-delivery-evidence':
                    task['kind'] = ('shortnote', 'reply', 'research')[index]
                    tasks.add(task)
                    tasks.update(task['id'], 1, 'held', dict(reason=WORKFLOW_CHANGED))
                    tasks.db.execute("INSERT INTO items VALUES(?,'verified',1,?,'')", (task['id'], task['kind']))
                    if index == 2:
                        tasks.db.execute("""INSERT INTO attempts(item,key,transport,status,calls,policy_revision,authority)
                                            VALUES(?, 'fixture-attempt', 'fixture', 'sending', 1, 1, '{}')""",
                                         (task['id'],))
                    continue
                if name == 'workflow-holds':
                    if index == 0:
                        task.update(kind='mathesis', inputs={'result_id': 'fixture'})
                    tasks.add(task)
                    evidence = {'execution_history': []} if index == 2 else {}
                    tasks.update(task['id'], 1, 'held', dict(reason=WORKFLOW_CHANGED, **evidence))
                    if index == 0:
                        tasks.add(dict(task, id='continued'))
                    continue
                if name == 'legacy-source-pins':
                    shape = shapes[LEGACY_SHAPES[index]]
                    if shape.get('split'):
                        task['policy_revision'] = 'd' * 40
                    apply_case(tasks, tasks.add(task), shape)
                    continue
                if name == 'local-covered-answer':
                    task.update(kind='reply', inputs=dict(user_answers=[{'answers': {'question': 'proceed'}}],
                                latest_inbound_message_id='inbound@example.invalid'))
                if name == 'local-letters-first' and 30 <= index <= 32:
                    task.update(kind=('firstcontact', 'research', 'reply')[index-30])
                if name == 'local-letters-wrap' and index >= 20:
                    task.update(kind='firstcontact' if index == count-1 else ('reply', 'research')[index % 2])
                if name == 'local-contact-holds' or task['kind'] == 'firstcontact':
                    task.update(kind='firstcontact')
                    if index in (0, 30):
                        task['inputs']['excluded_recipients'] = [
                            dict(contact_id='author', reason='active thread; continue as a reply')]
                tasks.add(task)
            initial = dump(tasks)
            tasks.close()
        case = dict(schema_version=1, id='admission-'+name, stage='admission', source_test=SOURCE,
                    initial_rows=initial, initial_files={}, script=[], adapter_attributes={},
                    config=dict(paused=False, kinds={'shortnote': True}, max_active=limit, agent_template={}),
                    now=runner.NOW, workflow='b'*64, revision='b'*40,
                    pin_workflows={'a'*40: 'a'*64, 'b'*40: 'b'*64})
        if name == 'workflow-holds':
            case['config']['kinds']['mathesis'] = True
        if name == 'workflow-delivery-evidence':
            case['config']['kinds'].update(reply=True, research=True)
        if name == 'legacy-source-pins':
            case['policy_revision'] = 'c' * 40
            case['pin_workflows']['a'*40] = case['workflow']
        if name.startswith('local-'):
            kinds = sorted({row['kind'] for row in initial['tasks']['rows']})
            pool = dict(local_kinds=kinds, max_sandboxes=1, agents_per_sandbox=2, groups=[])
            case['config'].update(kinds=dict.fromkeys(kinds, True), sandbox_pool=pool)
            case['pool_available'] = []
            if mismatch:
                case['pin_workflows']['a'*40] = 'b'*64
            if 'firstcontact' in kinds:
                case['initial_files'] = {f'tables/{key}.json':
                    base64.b64encode(json.dumps({key: []}).encode()).decode()
                    for key in ('contacts', 'refusals')}
            if name == 'local-cma-restart':
                pool['groups'] = [dict(name='mail', kinds=['reply'], max_sandboxes=1)]
                case['config']['kinds']['reply'] = True
                case['steps'] = [dict(op='update', id='note-000', state='queued', data=dict(
                    prompt='cached prompt', execution_restart='runtime-lost-1',
                    execution_history=[dict(agent_id='agt_old', cleanup=dict(deleted=True))],
                    recovery=dict(status='retry-scheduled', next_at=0, attempts=1)))]
        if name in {'successor-keeps-position', 'repeated-repins-and-recovery'}:
            case['steps'] = [dict(op='repin', id='note-000', workflow='b'*64, source='b'*40)]
        if name == 'repeated-repins-and-recovery':
            case['steps'] += [dict(op='repin', id='$last', workflow='c'*64, source='c'*40),
                              dict(op='update', id='$last', state='queued', data={})]
            case.update(workflow='c'*64, revision='c'*40)
            case['pin_workflows']['c'*40] = 'c'*64
        if name in {'budget-reserve', 'local-budget-reserve'}: case['tick_seconds'] = 149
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
    @patch.dict('os.environ')
    def test_local_result_for_prompt_only_reply_restart_without_local_route(self):
        from managed.tests.test_tasks import request as task_request
        from rust.parity import ingestion

        ingestion.build()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'config.json').write_text('{"sandbox_pool":{"local_kinds":["shortnote"]}}')
            snapshot = root / 'snapshot.sqlite3'
            with closing(Tasks(snapshot, clock=lambda: runner.NOW - 1)) as tasks:
                row = tasks.add(task_request(kind='reply'))
                row = tasks.update(row['id'], row['revision'], 'queued',
                                   dict(prompt='cached prompt', execution_restart='network-1'))
            result = dict(schema_version=1, task_id=row['id'], outcome='hold',
                          report='Synthetic hold.', artifacts=[], packet=None)
            envelope = control.sign_review(dict(
                schema_version=1, task_id=row['id'], request_hash=row['request_hash'],
                task_revision=row['revision'], executor='local-codex', session_id='retry',
                context={}, result=result), runner.KEY)
            inputs = root / 'inputs'
            inputs.mkdir()
            (inputs / f'local-result-{digest(envelope)}.json').write_text(canonical(envelope))
            python, rust = ingestion.compare(snapshot, inputs, root, runner.KEY)
            self.assertEqual(python['errors'], [[]])
            self.assertEqual(python['tables']['tasks']['rows'][0]['state'], 'held')
            self.assertEqual(python, rust)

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
                    elif name.startswith('chain-local-kinds-'):
                        if name=='chain-local-kinds-saved':
                            self.assertEqual(ids,['reply','triage'])
                            block=next(r['payload'] for r in case['expected_final_rows']['pipeline_state']['rows']
                                       if r['key']=='credit_block')
                            self.assertIsNone(block['probe_task'])
                        else:
                            self.assertEqual(ids,['reply','science-a','triage','science-b'])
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
                elif name == 'workflow-registered-uplift':
                    self.assertFalse(requests)
                    by_id = {r['id']: r for r in rows}
                    child = by_id['note-000']
                    self.assertEqual(child['state'], 'superseded')
                    successor = by_id[child['data']['successor']]
                    self.assertEqual(successor['state'], 'queued')
                    self.assertEqual(successor['request']['inputs'], child['request']['inputs'])
                    self.assertEqual(by_id['draft-0']['state'], 'revising')
                    self.assertEqual(by_id['draft-0']['data']['continuation_id'], successor['id'])
                elif name == 'workflow-delivery-evidence':
                    self.assertFalse(requests)
                    self.assertEqual(case['expected_final_rows'], runner.logical(case['initial_rows']))
                elif name == 'workflow-recovery-limits':
                    self.assertFalse(requests)
                    by_id = {r['id']: r for r in rows}
                    events = case['expected_final_rows']['task_events']['rows']
                    self.assertEqual([e['id'] for e in events if e['state'] == 'superseded'],
                                     [f'note-{n:03d}' for i in range(8) for n in (i, 100 + i)])
                    for index in range(9):
                        for number in (index, 100 + index):
                            row = by_id[f'note-{number:03d}']
                            self.assertEqual(row['state'], 'superseded' if index < 8 else 'held')
                            if index < 8:
                                self.assertEqual(by_id[row['data']['successor']]['state'], 'queued')
                            self.assertEqual(by_id[f'draft-{number}']['data']['continuation_id'],
                                             row['data'].get('successor', row['id']))
                elif name == 'workflow-holds':
                    self.assertFalse(requests)
                    by_id = {r['id']: r for r in rows}
                    self.assertEqual(by_id['note-000']['data'], {
                        'reason': 'Superseded by newer work for the same owner and result',
                        'successor': 'continued'})
                    self.assertEqual(by_id['note-000']['state'], 'superseded')
                    self.assertEqual(by_id['note-001']['state'], 'superseded')
                    self.assertEqual(by_id[by_id['note-001']['data']['successor']]['state'], 'queued')
                    self.assertEqual(by_id['note-002']['state'], 'held')
                elif name == 'legacy-source-pins':
                    by_id = {r['id']: r for r in rows}
                    self.assertEqual([r['id'] for r in requests],
                                     [by_id['note-000']['data']['successor'], by_id['note-003']['data']['successor'],
                                      'synthetic-live-successor'])
                    initial = {r['id']: r for r in case['initial_rows']['tasks']['rows']}
                    self.assertEqual(requests[2], initial['synthetic-live-successor']['request'])
                    repaired = requests[:2]
                    for task_id, revision in [('note-001', 4), ('note-004', 17)]:
                        self.assertEqual(initial[task_id]['revision'], revision)
                        old = by_id[task_id]
                        self.assertEqual(old['state'], 'superseded')
                        self.assertTrue(old['data']['legacy_source_pin_recovered'])
                        self.assertEqual(old['data']['result'], initial[task_id]['data']['result'])
                        recovered = by_id[old['data']['successor']]
                        self.assertNotIn('legacy_source_pin_recovered', recovered['data'])
                        self.assertEqual(recovered['state'], 'queued')
                        repaired.append(recovered['request'])
                    for req in repaired:
                        self.assertEqual(req['policy_revision'], case['policy_revision'])
                        self.assertEqual(req['source_revision'], case['revision'])
                    for index in (2, *range(5, len(LEGACY_SHAPES))):
                        task_id = f'note-{index:03d}'
                        self.assertEqual(by_id[task_id], initial[task_id], LEGACY_SHAPES[index])
                    cached = {r['key']: r['payload']['status']
                              for r in case['expected_final_rows']['pipeline_state']['rows']
                              if r['key'].startswith('legacy-pin-status:')}
                    self.assertEqual(cached, {f'legacy-pin-status:note-{i:03d}':
                                              'successor-live' if i == 11 else 'task-history'
                                              for i in (5, 6, 10, 11, 12)})
                elif name.startswith('uplift-'):
                    by_id = {r['id']: r for r in rows}
                    if name == 'uplift-repin':
                        self.assertEqual([r['id'] for r in requests], [by_id['note-000']['data']['successor']])
                        self.assertEqual(by_id['draft-0']['data']['continuation_id'], requests[0]['id'])
                    elif name == 'uplift-blocked-repin':
                        self.assertFalse(requests)
                        initial = {r['id']: r for r in case['initial_rows']['tasks']['rows']}
                        for index in range(2):
                            parent = f'draft-{index}'
                            self.assertEqual(by_id[parent], initial[parent])
                            successor = by_id[f'note-{index:03d}']['data']['successor']
                            self.assertEqual(by_id[successor]['state'], 'held')
                            self.assertEqual(by_id[successor]['data']['reason'],
                                             'Shortnote uplift needs the completed previous round')
                    else:
                        self.assertFalse(requests)
                        self.assertEqual(by_id['note-000']['state'], 'queued')
                        self.assertEqual(by_id['note-001']['state'], 'superseded')
                        successor = by_id['note-001']['data']['successor']
                        self.assertEqual(by_id[successor]['state'], 'queued')
                        self.assertEqual(by_id['draft-1']['data']['continuation_id'], successor)
                        for index in (2, 3, 4):
                            self.assertEqual(by_id[f'note-{index:03d}']['state'], 'held')
                elif name == 'local-queue-300-workflow-change':
                    self.assertFalse(requests)
                    self.assertEqual(len(rows), 308)
                    self.assertEqual(next(r['payload'] for r in case['expected_final_rows']['pipeline_state']['rows']
                                          if r['key'] == 'local_admission_cursor'), 32)
                    by_id = {r['id']: r for r in rows}
                    for index, original in enumerate(case['initial_rows']['tasks']['rows']):
                        old = by_id[original['id']]
                        if index >= 8:
                            self.assertEqual(old, original)
                            continue
                        self.assertEqual(old['state'], 'superseded')
                        self.assertEqual(old['data']['reason'], WORKFLOW_CHANGED)
                        successor = by_id[old['data']['successor']]
                        self.assertEqual(successor['state'], 'queued')
                        self.assertEqual(successor['data']['queue_order'], index+1)
                        self.assertEqual(successor['request']['workflow_hash'], case['workflow'])
                elif name == 'local-resume-wrap':
                    self.assertFalse(requests)
                    self.assertEqual([r['id'] for r in rows if r['state'] == 'superseded'],
                                     [f'note-{i:03d}' for i in [0, 1, 2, 3, 4, 5, 33, 34]])
                    self.assertEqual(next(r['payload'] for r in case['expected_final_rows']['pipeline_state']['rows']
                                          if r['key'] == 'local_admission_cursor'), 30)
                elif name == 'local-letters-first':
                    self.assertFalse(requests)
                    final = case['expected_final_rows']
                    self.assertEqual([r['id'] for r in final['task_events']['rows'] if r['state'] == 'superseded'],
                                     [f'note-{i:03d}' for i in (30, 33, 31, 34, 32, 0, 1, 2)])
                    self.assertEqual(next(r['payload'] for r in final['pipeline_state']['rows']
                                          if r['key'] == 'local_admission_cursor'), 27)
                elif name == 'local-letters-wrap':
                    self.assertFalse(requests)
                    final = case['expected_final_rows']
                    self.assertEqual([r['id'] for r in final['task_events']['rows'] if r['state'] == 'superseded'],
                                     [f'note-{i:03d}' for i in (68, 8, 69, 9, 20, 10, 21, 11)])
                    state = {r['key']: r['payload'] for r in final['pipeline_state']['rows']}
                    self.assertEqual(state['local_letter_cursor'], 34)
                    self.assertEqual(state['local_admission_cursor'], 4)
                elif name == 'local-cma-restart':
                    self.assertFalse(requests)
                    self.assertEqual(rows[0]['state'], 'queued')
                    self.assertEqual(rows[0]['data'], case['steps'][0]['data'])
                elif name == 'local-covered-answer':
                    self.assertFalse(requests)
                    self.assertEqual([r['state'] for r in rows], ['superseded', 'queued'])
                    self.assertEqual(rows[0]['data']['superseded_by'], 'note-001')
                elif name == 'local-contact-holds':
                    self.assertFalse(requests)
                    self.assertEqual([r['state'] for r in rows], ['held', 'held'])
                    self.assertEqual(rows[0]['data']['excluded_contact_ids'], ['author'])
                    self.assertIn('recipient_emails', rows[1]['data']['reason'])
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
                elif name in {'budget-reserve', 'local-budget-reserve', 'unreached-queue-unchanged', 'dirty-current-pin-refused', 'unavailable-current-pin-refused'}:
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
