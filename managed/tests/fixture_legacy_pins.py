"""Shared synthetic task histories for the native classifier and admission replay."""
import json
from pathlib import Path


REPORT = 'Source staging incomplete: missing required path managed/config.example.json'
CASES = Path(__file__).resolve().parents[2] / 'rust/parity/legacy_source_pins.json'


def cases():
    return {case['name']: case for case in json.loads(CASES.read_text())}


def apply_case(tasks, row, case):
    if successor := case.get('live_successor'):
        tasks.add(dict(row['request'], id=successor, policy_revision='c' * 40))
    for event in case.get('history', []):
        if isinstance(event, str):
            event = {'state': event}
        row = tasks.update(row['id'], row['revision'], event['state'], event.get('data', {}))
    data = dict(case.get('data', {}))
    if case['state'] == 'held':
        result = dict(schema_version=1, task_id=row['id'], outcome='hold', report=REPORT,
                      packet=None, artifacts=[])
        result.update(case.get('result', {}))
        data['result'] = result
    return tasks.update(row['id'], row['revision'], case['state'], data) if data else row
