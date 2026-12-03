"""Shared synthetic bridge scenarios, with expectations from Python selectors.

The envelope expectations use the existing pre_reviewed.select byte contract;
case outcomes are declared independently of the new Rust reducer.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def cases():
    return json.loads((ROOT / 'scenarios/note-chain.json').read_text())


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


if __name__ == '__main__':
    print(run())
