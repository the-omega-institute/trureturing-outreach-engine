"""Synthetic automation ledgers shared by equivalence, regression and timings."""
import copy
from managed.tasks import KINDS, STATES
from managed.queue import canonical, digest
from managed.tasks import validate_request


def row(name, kind='reply', state='queued', inputs=None, data=None):
    return {'id': name, 'kind': kind, 'owner': 'synthetic-owner', 'state': state,
            'revision': 1, 'request': {
                'schema_version': 1, 'id': name, 'kind': kind, 'owner': 'synthetic-owner',
                'source_revision': 'a' * 40, 'workflow_hash': 'b' * 64,
                'inputs': inputs or {}}, 'data': data or {}}


def completed(name):
    return {'result': {'schema_version': 1, 'task_id': name, 'outcome': 'completed',
                       'report': 'Synthetic checked result.', 'packet': None, 'artifacts': [],
                       'routing': {'mail': 'none', 'questions': [], 'independent_submission': None}},
            'review': {'verdict': 'PASS', 'reason': 'Synthetic checked review.'},
            'user_decision': {'answer': 'Synthetic owner answer.'}}


def guard(name, kind='research', **inputs):
    data = completed(name)
    data.update(response_id='synthetic-response', agent_id='synthetic-agent', runtime_guard={
        'response_id': 'synthetic-response',
        'controls': [{'kind': 'steer', 'status': 'admitted'}]})
    data['result']['outcome'] = 'hold'
    return row(name, kind, 'held', inputs, data)


def matrix_rows():
    """Every state x kind, with branch boundaries and effective-input overrides."""
    for state in sorted(STATES):
        for kind in sorted(KINDS):
            for variant in range(29):
                name = f'synthetic-{state}-{kind}-{variant}'
                item = row(name, kind, state, data=completed(name))
                data, inputs = item['data'], item['request']['inputs']
                result = data['result']
                if variant in (1, 10, 11, 13, 14, 15, 16, 17):
                    item['data'] = data = guard(name, kind)['data']
                    result = data['result']
                if variant == 2:
                    result['outcome'] = 'no-reply'
                if variant in (3, 9, 12):
                    result.update(formalization_gaps=[], value_assessment={
                        'verdict': 'substantial', 'reasons': 'Synthetic boundary case.'})
                if variant == 4:
                    inputs['note_round'] = 'draft'
                if variant == 5:
                    result['value_assessment'] = {'verdict': 'trivial', 'reasons': 'Synthetic limit.'}
                    inputs['note_value_uplifts'] = 2
                if variant == 6:
                    data['submission_review_requested'] = True
                if variant == 7:
                    inputs['submission_round'] = 'finalize'
                if variant == 8:
                    data['continuation_id'] = 'synthetic-existing-child'
                if variant in (9, 12):
                    result['routing']['independent_submission'] = {
                        'id': name, 'title': 'Synthetic paper', 'authors': ['Synthetic Author'],
                        'target_journal': 'Synthetic Journal', 'source_quote': 'Synthetic request',
                        'message_id': '<synthetic@example.invalid>', 'artifact_names': []}
                if variant == 10:
                    inputs.update(submission_round='improve', guard_continuations=0)
                    data['thread_inputs'] = {'submission_round': 'finalize', 'guard_continuations': 3}
                if variant == 11:
                    data['runtime_guard']['response_id'] = 'earlier-response'
                    data['runtime_guard']['controls'][0]['receipt'] = {
                        'control': {'receipt': {'agent_id': data['agent_id']}}}
                if variant == 12:
                    data['review']['verdict'] = 'HOLD'
                if variant == 13:
                    inputs['guard_continuations'] = 3
                if variant == 14:
                    data['runtime_guard']['response_id'] = 'different-response'
                    data['runtime_guard']['controls'][0]['receipt'] = {
                        'control': {'receipt': {'agent_id': 'different-agent'}}}
                if variant == 15:
                    data['runtime_guard']['controls'][0]['status'] = 'pending'
                if variant == 16:
                    data['runtime_guard']['controls'][0]['kind'] = 'cancel'
                if variant == 17:
                    data['response_id'] = ''
                if variant == 18:
                    inputs['review_revisions'] = 3
                if variant == 19:
                    result.update(formalization_gaps=None, value_assessment=None)
                if variant == 20:
                    inputs['review_revisions'] = 2
                if variant == 21:
                    inputs['review_revisions'] = 4
                if variant == 22:
                    inputs['review_revisions'] = 0
                    data['thread_inputs'] = {'review_revisions': 4}
                if variant == 23:
                    inputs['review_revisions'] = 4
                    data['thread_inputs'] = {'review_revisions': 0}
                if variant in (24, 25):
                    inputs['note_round'] = 'draft' if variant == 24 else 'uplift'
                    data['thread_inputs'] = {'note_round': 'uplift' if variant == 24 else 'draft'}
                    result.update(formalization_gaps=[], value_assessment={
                        'verdict': 'substantial', 'reasons': 'Synthetic thread override.'})
                if variant in (26, 27, 28):
                    data['continuation_id'] = {26: '', 27: 0, 28: None}[variant]
                yield item
    for name in ('synthetic-reopened', 'synthetic-already-revising'):
        data = completed(name)
        data['review'].update(verdict='BOUNCE', operator_reopen='a' * 64,
                              operator_reason='Check the citation.')
        if name == 'synthetic-already-revising':
            data['continuation_id'] = 'synthetic-existing-child'
        yield row(name, 'shortnote', 'bounced', {'review_revisions': 10}, data)


def seed(tasks, rows):
    """Bulk-load a synthetic snapshot, without unrelated intake supersession."""
    with tasks.tx():
        for item in rows:
            request = copy.deepcopy(item['request'])
            validate_request(request)
            tasks.db.execute('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?,?)', (
                item['id'], canonical(request), digest(request), item['owner'], item['kind'],
                item['state'], item['revision'], canonical(item['data']), tasks.clock()))
