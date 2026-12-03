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
        actual = effect['payload'] if effect else value['edits'][0]['data']['mathesis_delivery']['envelope']
        assert actual == expected['envelope'], (case['id'], actual, expected['envelope'])
    if case['id'] == 'predecessor-collected':
        assert value['edits'][0]['data']['mathesis_delivery']['envelope']['metadata']['previous_version'] == 1


def run():
    from managed.note_chain import native
    values = cases()
    for case in values:
        check(case, native(case['input']))
    return len(values)


def run_sequences():
    """Actual adapter/crash sequences, counted separately from contract checks."""
    import io
    import unittest
    sys.path.insert(0, str(ROOT / 'managed/tests'))
    from test_note_chain import NoteChainTests
    collection = json.loads((ROOT / 'scenarios/note-chain.json').read_text())
    suite = unittest.TestSuite(NoteChainTests(name) for name in collection['bridge_sequences'])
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
