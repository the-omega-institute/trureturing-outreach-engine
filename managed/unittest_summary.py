"""Run unittest privately and export only bounded, structured test outcomes."""
from itertools import chain, islice
import json
from pathlib import Path
import re
import sys
import unittest


MAX_TEST_IDS = 50
MAX_SUMMARY_BYTES = 16 * 1024
TEST_ID = re.compile(r'[A-Za-z_][A-Za-z0-9_.]{0,200}')
COUNTS = ('ran', 'failures', 'errors', 'skipped', 'expected_failures', 'unexpected_successes')


def safe_id(value):
    return value if isinstance(value, str) and TEST_ID.fullmatch(value) else '<invalid-id>'


class SummaryRunner(unittest.TextTestRunner):
    def __init__(self, summary_path):
        super().__init__()
        self.summary_path = summary_path

    def run(self, test):
        result = super().run(test)
        outcomes = []
        failed = chain((('FAIL', test) for test, _ in result.failures),
                       (('ERROR', test) for test, _ in result.errors))
        for kind, test in islice(failed, MAX_TEST_IDS):
            is_subtest = False
            try:
                parent = getattr(test, 'test_case', None)
                is_subtest = isinstance(parent, unittest.TestCase) and parent is not test
                identifier = safe_id((parent if is_subtest else test).id())
            except Exception:
                identifier = '<invalid-id>'
            outcome = [kind, identifier]
            if is_subtest:
                outcome.append('subtest')
            outcomes.append(outcome)
        summary = dict(zip(COUNTS, (result.testsRun, len(result.failures), len(result.errors),
                                   len(result.skipped), len(result.expectedFailures),
                                   len(result.unexpectedSuccesses))))
        summary['outcomes'] = outcomes
        self.summary_path.write_text(json.dumps(summary), encoding='utf-8')
        return result


def public_lines(path):
    """Validate the child report; never forward captured text or arbitrary fields."""
    try:
        with path.open('rb') as stream:
            raw = stream.read(MAX_SUMMARY_BYTES + 1)
        if len(raw) > MAX_SUMMARY_BYTES:
            return []
        summary = json.loads(raw)
        if not isinstance(summary, dict):
            return []
        if any(type(summary.get(key)) is not int or not 0 <= summary[key] <= sys.maxsize
               for key in COUNTS):
            return []
        outcomes = summary.get('outcomes')
        if not isinstance(outcomes, list) or len(outcomes) > MAX_TEST_IDS:
            return []
        lines = ['unittest ' + ' '.join(f'{key}={summary[key]}' for key in COUNTS)]
        for outcome in outcomes:
            if (not isinstance(outcome, list) or len(outcome) not in (2, 3)
                    or outcome[0] not in ('FAIL', 'ERROR')
                    or (len(outcome) == 3 and outcome[2] != 'subtest')):
                return []
            suffix = ' [subtest]' if len(outcome) == 3 else ''
            lines.append(f'{outcome[0]}: {safe_id(outcome[1])}{suffix}')
        return lines
    except (OSError, ValueError):
        return []


if __name__ == '__main__':
    # Let unittest own exit semantics, including unexpected successes and no tests.
    unittest.main(module=None, argv=['unittest', *sys.argv[2:]],
                  testRunner=SummaryRunner(Path(sys.argv[1])))
