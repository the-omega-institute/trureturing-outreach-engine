"""Shared synthetic bridge scenarios, with expectations from Python selectors.

The envelope expectations use the existing pre_reviewed.select byte contract;
case outcomes are declared independently of the new Rust reducer.
"""
import base64
import copy
import json
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def blocked_record(request, reason):
    """Independent cache-format fixture; expectations never call the reducer."""
    import hashlib
    from managed.queue import digest
    snapshot = request['snapshot']
    row = next(r for r in snapshot['rows'] if r['id'] == request['task_id'])
    config = snapshot['config']
    deciding = {key: snapshot.get(key) for key in ('engine_revision', 'tables', 'reservations')}
    deciding['config'] = dict(paused=config.get('paused'), mathesis_enabled=config.get('kinds', {}).get('mathesis'),
        mode=config.get('mathesis', {}).get('mode'), test_only=config.get('mathesis', {}).get('test_only'),
        note_chain={key: config.get('note_chain', {}).get(key) for key in ('enabled', 'mathesis')},
        identity={'direct_display_decision_ref': config.get('identity', {}).get('direct_display_decision_ref')})
    deciding.update(rules='note-chain-blocked.v1',
        rows=[{key: r.get(key) for key in ('id', 'kind', 'owner', 'state', 'request', 'data')} for r in snapshot['rows']],
        states=snapshot['ledger_tables'], review_key_hash=hashlib.sha256(request['secret'].encode()).hexdigest())
    return dict(inputs_hash=digest(deciding), engine_revision=snapshot.get('engine_revision'), result_hash=digest(row['data']['result']),
        review_hash=digest(row['data']['review']), workflow_hash=row['request']['workflow_hash'],
        identifiers=[], reason=reason, shadow=None)


def cases():
    collection = json.loads((ROOT / 'scenarios/note-chain.json').read_text())
    assert collection['schema'] == 'outreach.note-chain-scenarios.v2'
    def patched(base, changes):
        request = copy.deepcopy(base)
        for change in changes:
            parent = request
            for key in change['path'][:-1]:
                parent = parent[key]
            key = change['path'][-1]
            if change.get('remove'):
                del parent[key]
            elif isinstance(parent, list) and key == len(parent):
                parent.append(copy.deepcopy(change['value']))
            else:
                parent[key] = copy.deepcopy(change['value'])
        return request
    bases = {'base': collection['base']}
    for name, variant in collection['variants'].items():
        bases[name] = patched(bases[variant['base']], variant['patch'])
    values = []
    for case in collection['cases']:
        request = patched(bases[case['base']], case['patch'])
        expected = copy.deepcopy(case['expected'])
        if expected.get('envelope') == 'python-selection' or expected.get('reason') == 'reserved':
            expected['envelope'] = python_selection(request)
        from managed.note_chain import owns
        expected['owns'] = owns(next(r for r in request['snapshot']['rows'] if r['id'] == request['task_id']))
        if expected.get('rescope'):
            # Existing Python exclusion is the independent oracle for these
            # metadata-only families; it never calls the native reducer.
            from managed.publication import exclusion
            from managed.queue import digest
            from types import SimpleNamespace
            rows = request['snapshot']['rows']
            row = next(r for r in rows if r['id'] == request['task_id'])
            manifest = next(a for a in row['data']['result']['artifacts'] if a['name'].endswith('.json'))
            metadata = json.loads(base64.b64decode(request['resources'][digest(manifest)]))['metadata']
            table = request['snapshot']['tables']['decisions']
            tasks = SimpleNamespace(all=lambda: rows, get=lambda task_id: next(r for r in rows if r['id'] == task_id))
            assert row['request']['inputs'] == {} and not request['snapshot']['ledger_tables']['pipeline_state']['rows']
            assert exclusion(row, tasks, table, table['short_note_publication'], metadata) == expected['reason']
        values.append(dict(id=case['id'], input=request, expected=expected))
    assert len({c['id'] for c in values}) == len(values)
    return values


def python_selection(request):
    """Existing Python builder only; never invoke the new native reducer.

    Dispositions are independently authored scenario contracts. Exact envelope
    expectations are rebuilt from the reviewed fixture bytes at comparison time.
    These are contract comparisons, not full Python/Rust reducer parity.
    """
    from managed import pre_reviewed
    from managed.queue import digest
    row = next(r for r in request['snapshot']['rows'] if r['id'] == request['task_id'])
    artifacts = row['data']['result']['artifacts']
    manifest = next(a for a in artifacts if a['name'].endswith('.json'))
    raw = json.loads(base64.b64decode(request['resources'][digest(manifest)]))
    metadata = raw.get('source_note', raw.get('metadata', raw))
    source = next(a for a in artifacts if a['role'] == 'source-archive')
    evidence = next(a for a in artifacts if a['name'] == 'evidence.md')
    prior = pre_reviewed.prior_section(base64.b64decode(request['resources'][digest(evidence)]).decode())
    prior.update(task_id=row['id'], result_hash=digest(row['data']['result']), evidence=evidence)
    previous = [r['data']['mathesis_delivery']['envelope']['metadata']['version']
                for r in request['snapshot']['rows'] if r['id'] != row['id']
                and r['data'].get('mathesis_delivery', {}).get('phase') == 'delivered'
                and r['data']['mathesis_delivery'].get('envelope', {}).get('metadata', {}).get('work_id') == metadata['id']]
    decisions = {**request['snapshot']['tables']['decisions']['short_note_publication'],
                 'source_file': source['name'], 'collection_previous_version': max(previous, default=None)}
    with patch.object(pre_reviewed, 'settings', side_effect=lambda key: request['snapshot']['config'][key]):
        return pre_reviewed.select({**row, 'kind': 'mathesis'}, ROOT, decisions, request['secret'],
                                   metadata=metadata, prior_work=prior)


def check(case, value):
    expected = case['expected']
    assert value['schema'] == 'outreach.note-chain.v1', case['id']
    effect = value['effect']
    assert (effect['kind'] if effect else None) == expected['effect'], (case['id'], value)
    assert [edit['state'] for edit in value['edits']] == expected['states'], (case['id'], value)
    if 'reason' in expected:
        assert value['reason'] == expected['reason'], (case['id'], value)
    if 'envelope' in expected:
        actual = value['shadow']['envelope'] if value['shadow'] and value['shadow']['outcome'] == 'would-deliver' else (effect['payload'] if effect else value['edits'][0]['data']['mathesis_delivery']['envelope'])
        assert actual == expected['envelope'], (case['id'], actual, expected['envelope'])
    if 'blocked' in expected:
        assert (value['blocked'] is not None) == expected['blocked'], (case['id'], value)
    if expected.get('shadow'):
        assert value['shadow']['outcome'] == expected['shadow'], (case['id'], value)
        assert value['reservation'] is None and not value['edits']
    if case['id'] == 'predecessor-collected':
        assert value['edits'][0]['data']['mathesis_delivery']['envelope']['metadata']['previous_version'] == 1


def run():
    from managed.note_chain import native, call_native
    values = cases()
    for case in values:
        check(case, native(case['input']))
        if case['expected'].get('rescope'):
            full = case['input']
            def project(plan):
                request = copy.deepcopy(full)
                snapshot = request['snapshot']
                snapshot['rows'] = [r for r in snapshot['rows'] if r['id'] in plan['rows']]
                snapshot['tables'] = plan['tables']
                snapshot['ledger_tables']['pipeline_state']['rows'] = [
                    s for s in snapshot['ledger_tables']['pipeline_state']['rows'] if s['key'] in plan['state_keys']]
                snapshot['scope'] = {'identifiers': plan['identifiers'], 'work_id': plan['work_id']}
                return request
            plan = call_native(full, '--plan')['plans'][0]
            assert plan['rows'] == [full['task_id']]
            value = native(project(plan))
            assert not value['edits'] and value['reservation'] is None and value['effect']['kind'] == 'rescope', value
            expanded = call_native({**full, 'scope': value['effect']['payload']}, '--rescope')['plans'][0]
            assert 'metadata-family' in expanded['rows']
            value = native(project(expanded))
            assert value['reservation'] is None
            check(case, value)
    return len(values)


def run_sequences():
    """Actual adapter/crash sequences, counted separately from contract checks."""
    import io
    import unittest
    sys.path.insert(0, str(ROOT / 'managed/tests'))
    from test_note_chain import NoteChainTests
    from test_tick_budget import TickBudgetTests
    collection = json.loads((ROOT / 'scenarios/note-chain.json').read_text())
    suite = unittest.TestSuite(NoteChainTests(name) for name in collection['bridge_sequences'])
    suite.addTests(TickBudgetTests(name) for name in collection.get('tick_sequences', []))
    stream = io.StringIO()
    result = unittest.TextTestRunner(stream=stream).run(suite)
    assert result.wasSuccessful(), stream.getvalue()
    return result.testsRun


if __name__ == '__main__':
    if sys.argv[1:] == ['--jsonl']:
        for case in cases():
            print(json.dumps(case, ensure_ascii=True))
    else:
        print(run())
