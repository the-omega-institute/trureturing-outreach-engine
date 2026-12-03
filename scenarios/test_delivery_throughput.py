"""Python-first eligibility scenarios for the optional delivery backlog reserve."""
import base64
import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

import runner

ROOT = runner.ROOT
CASES = ROOT / 'scenarios/cases'
TEST = 'test_delivery_throughput.BacklogScenarios.test_python_first_eligibility'


def source(pattern):
    return json.loads(next(CASES.glob(pattern)).read_text())


def candidates():
    blocked = source('delivery-*test_stuck_rows_do_not_keep_backlog_reserve_open-1.json')
    cleaned = source('delivery-*test_expiry_after_draft_creation_aborts_cleans_and_retries-1.json')
    uncertain = source('delivery-*test_send_call_timeout_never_retries_or_deletes_even_if_draft_remains-1.json')
    for name, expected in [('backed-off', False), ('due', True), ('hold-lifted', True),
                           ('automatic-disabled', False), ('kind-disabled', False),
                           ('send-unknown', False), ('attempt-budget-exhausted', False),
                           ('cleanup-pending', False), ('cleaned-retry', True)]:
        template = (uncertain if name in {'send-unknown', 'attempt-budget-exhausted'}
                    else cleaned if name in {'cleanup-pending', 'cleaned-retry'} else blocked)
        c = copy.deepcopy(template)
        c['id'] = 'delivery-backlog-' + name
        c['operation'] = 'backlog'
        c['initial_rows'] = c['expected_final_rows']
        c['initial_files'] = c['expected_final_files']
        c['script'] = []
        c['admissions'] = []
        c['update_times'] = []
        c['queue_clock_values'] = []
        c.pop('saved_input', None)
        c.pop('queue_event_times', None)
        if name == 'due': c['now'] += 21600
        if name == 'hold-lifted':
            c['initial_files']['tables/decisions.json'] = base64.b64encode(b'{"owner_controlled_threads":[]}').decode()
        if name == 'automatic-disabled': c['config']['automation']['automatic_mail'] = False
        if name == 'kind-disabled': c['config']['kinds']['reply'] = False
        if name == 'cleanup-pending':
            c['initial_rows']['events']['rows'] = [r for r in c['initial_rows']['events']['rows'] if r['action'] != 'draft-cleaned']
        if name == 'attempt-budget-exhausted':
            c['initial_rows']['attempts']['rows'][0].update(status='not-sent', calls=3)
            c['initial_rows']['items']['rows'][0]['state'] = 'not-sent'
        c['expected_result'] = expected
        c['expected_final_rows'] = copy.deepcopy(c['initial_rows'])
        c['expected_final_files'] = copy.deepcopy(c['initial_files'])
        c['expected_writes'] = []
        c['error'] = None
        yield c


def extract():
    mapping = json.loads((ROOT / 'scenarios/test-map.json').read_text())
    ids = []
    for case in candidates():
        runner.execute(case)
        (CASES / (case['id'] + '.json')).write_text(json.dumps(case, ensure_ascii=False, separators=(',', ':')) + '\n')
        ids.append(case['id'])
    mapping[TEST] = ids
    (ROOT / 'scenarios/test-map.json').write_text(json.dumps(mapping, indent=2) + '\n')
    print(json.dumps({'extracted': len(ids)}))


class BacklogScenarios(unittest.TestCase):
    def test_python_first_eligibility(self):
        for case in candidates():
            with self.subTest(case=case['id']):
                runner.execute(case)
                self.assertEqual(case, json.loads((CASES / (case['id'] + '.json')).read_text()))

    def test_rust_eligibility_matches_python(self):
        paths = sorted(CASES.glob('delivery-backlog-*.json'))
        self.assertEqual(len(paths), 9)
        result = subprocess.run([str(ROOT / 'rust/target/debug/examples/scenarios'), '--jsonl'],
                                input=''.join(p.read_text() for p in paths), text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {'equal': 9, 'different': 0, 'skipped': 0})


if __name__ == '__main__':
    if sys.argv[1:] == ['--extract']: extract()
    else: unittest.main()
