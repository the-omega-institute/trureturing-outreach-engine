"""Public hosted test summaries disclose outcomes, never private diagnostics."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from managed import unittest_summary as summary


PRIVATE_TEXT_MARKER = 'synthetic-private-text-marker-4b93d8e17c25'
PRIVATE_SUBTEST_PARAMS = 'synthetic.person@example.invalid private spaces'
DRIVER = '''
import json
import subprocess
import sys
from unittest.mock import patch
from managed import hosted, run_log

directory, action, required = sys.argv[1:]
run = hosted.recording.run
excerpt = run_log._excerpt

def child(args, **kwargs):
    assert kwargs['env']['OUTREACH_PUBLIC_LOG'] == '0'
    assert kwargs['env']['GIT_ALLOW_PROTOCOL'] == 'file'
    if args[2] == 'managed.maintenance':
        assert action == 'foundation' and args[3:] == ['check-engine']
        return subprocess.CompletedProcess(args, 0)
    assert args[2] == 'managed.unittest_summary'
    assert args[-3:] == ['discover', '-s',
        'managed/tests' if action == 'foundation' else 'scripts/short_notes']
    return run([*args[:-1], directory], **kwargs)

def private(raw, limit, secrets):
    captured = raw.read_text()
    for marker in json.loads(required):
        assert marker in captured, 'Private capture lost a synthetic diagnostic'
    return excerpt(raw, limit, secrets)

with patch.object(hosted.recording, 'run', side_effect=child), \\
     patch.object(run_log, '_excerpt', side_effect=private), \\
     patch.object(run_log, '_upload', side_effect=AssertionError('No test log uploads')):
    raise SystemExit(run_log.public_run(lambda: hosted.command(action), action, persist=False))
'''
NOISE = f'''
import os
import sys
import unittest

class Synthetic(unittest.TestCase):
    def setUp(self):
        print('stdout {PRIVATE_TEXT_MARKER}', flush=True)
        print('stderr {PRIVATE_TEXT_MARKER}', file=sys.stderr, flush=True)
        os.write(1, b'native stdout {PRIVATE_TEXT_MARKER}\\n')
        os.write(2, b'native stderr {PRIVATE_TEXT_MARKER}\\n')
'''


class HostedUnittestSummaryTests(unittest.TestCase):
    def run_summary(self, source):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, 'test_synthetic.py').write_text(source, encoding='utf-8')
            path = Path(directory, 'summary.json')
            result = subprocess.run(
                [sys.executable, '-m', 'managed.unittest_summary', str(path),
                 'discover', '-s', directory],
                cwd=Path(__file__).resolve().parents[2],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 1)
            raw = path.read_text(encoding='utf-8')
            self.assertNotIn(PRIVATE_TEXT_MARKER, raw)
            return raw, json.loads(raw), summary.public_lines(path)

    def run_public(self, source, action='foundation', private=()):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, 'test_synthetic.py').write_text(source, encoding='utf-8')
            result = subprocess.run(
                [sys.executable, '-c', DRIVER, directory, action, json.dumps(private)],
                cwd=Path(__file__).resolve().parents[2],
                env={**os.environ, 'OUTREACH_PUBLIC_LOG': '1', 'GITHUB_ACTIONS': 'false'},
                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.stdout, '')
        self.assertNotIn(PRIVATE_TEXT_MARKER, result.stderr)
        self.assertNotIn('Traceback', result.stderr)
        self.assertNotIn('AssertionError', result.stderr)
        lines = result.stderr.splitlines()
        self.assertRegex(lines[-1], rf'^{action} (failed|complete) [0-9.]+s$')
        return result.returncode, lines[:-1]

    def test_failures_errors_and_all_counts_are_public_but_diagnostics_stay_private(self):
        source = NOISE + f'''
    def test_failure(self):
        self.fail('assertion message {PRIVATE_TEXT_MARKER}')
    def test_error(self):
        raise RuntimeError('error message {PRIVATE_TEXT_MARKER}')
    def test_pass(self):
        pass
    @unittest.skip('skip reason {PRIVATE_TEXT_MARKER}')
    def test_skip(self):
        pass
    @unittest.expectedFailure
    def test_expected_failure(self):
        self.fail('expected failure {PRIVATE_TEXT_MARKER}')
    @unittest.expectedFailure
    def test_unexpected_success(self):
        pass
'''
        for action in ('foundation', 'delivery-tests'):
            with self.subTest(action=action):
                code, lines = self.run_public(source, action, private=(
                    'assertion message ' + PRIVATE_TEXT_MARKER, 'error message ' + PRIVATE_TEXT_MARKER,
                    'stdout ' + PRIVATE_TEXT_MARKER, 'stderr ' + PRIVATE_TEXT_MARKER,
                    'native stdout ' + PRIVATE_TEXT_MARKER, 'native stderr ' + PRIVATE_TEXT_MARKER, 'Traceback'))
                self.assertEqual(code, 1)
                self.assertEqual(lines, [
                    'unittest ran=6 failures=1 errors=1 skipped=1 expected_failures=1 unexpected_successes=1',
                    'FAIL: test_synthetic.Synthetic.test_failure',
                    'ERROR: test_synthetic.Synthetic.test_error'])

    def test_passing_runs_print_only_counts(self):
        for action in ('foundation', 'delivery-tests'):
            with self.subTest(action=action):
                code, lines = self.run_public(NOISE + '\n    def test_pass(self): pass\n', action,
                                             private=('stdout ' + PRIVATE_TEXT_MARKER, 'stderr ' + PRIVATE_TEXT_MARKER))
                self.assertEqual(code, 0)
                self.assertEqual(lines, [
                    'unittest ran=1 failures=0 errors=0 skipped=0 expected_failures=0 unexpected_successes=0'])

    def test_failure_and_error_ids_share_one_fifty_line_limit(self):
        source = NOISE + f'''
def failure(self): self.fail('{PRIVATE_TEXT_MARKER}')
def error(self): raise RuntimeError('{PRIVATE_TEXT_MARKER}')
for n in range(30):
    setattr(Synthetic, 'test_fail_%02d' % n, failure)
    setattr(Synthetic, 'test_error_%02d' % n, error)
'''
        code, lines = self.run_public(source)
        self.assertEqual(code, 1)
        self.assertEqual(len(lines), 51)
        self.assertEqual(lines[0],
            'unittest ran=60 failures=30 errors=30 skipped=0 expected_failures=0 unexpected_successes=0')
        self.assertEqual(sum(line.startswith('FAIL: ') for line in lines), 30)
        self.assertEqual(sum(line.startswith('ERROR: ') for line in lines), 20)

    def test_invalid_ids_and_subtest_parameters_never_reach_public_output(self):
        source = NOISE + f'''
    def id(self):
        return 'invalid\\n::error::{PRIVATE_TEXT_MARKER}'
    def test_failure(self): self.fail('{PRIVATE_TEXT_MARKER}')
    def test_error(self): raise RuntimeError('{PRIVATE_TEXT_MARKER}')
    def test_subtest(self):
        with self.subTest(private='{PRIVATE_TEXT_MARKER}'):
            self.fail('{PRIVATE_TEXT_MARKER}')
'''
        code, lines = self.run_public(source)
        self.assertEqual(code, 1)
        self.assertEqual(lines, [
            'unittest ran=3 failures=2 errors=1 skipped=0 expected_failures=0 unexpected_successes=0',
            'FAIL: <invalid-id>', 'FAIL: <invalid-id> [subtest]', 'ERROR: <invalid-id>'])

    def test_failing_subtest_exports_parent_id_without_private_parameters(self):
        source = NOISE + f'''
    def test_failure(self):
        with self.subTest('{PRIVATE_TEXT_MARKER}', contact='{PRIVATE_SUBTEST_PARAMS}'):
            self.fail('{PRIVATE_TEXT_MARKER}')
'''
        code, lines = self.run_public(source, private=(PRIVATE_SUBTEST_PARAMS,))
        self.assertEqual(code, 1)
        for private in (PRIVATE_SUBTEST_PARAMS, 'synthetic.person@example.invalid', 'private spaces', 'contact'):
            self.assertNotIn(private, '\n'.join(lines))
        self.assertEqual(lines, [
            'unittest ran=1 failures=1 errors=0 skipped=0 expected_failures=0 unexpected_successes=0',
            'FAIL: test_synthetic.Synthetic.test_failure [subtest]'])

    def test_erroring_subtest_exports_parent_id_without_private_parameters(self):
        source = NOISE + f'''
    def test_error(self):
        with self.subTest('{PRIVATE_TEXT_MARKER}', contact='{PRIVATE_SUBTEST_PARAMS}'):
            raise RuntimeError('{PRIVATE_TEXT_MARKER}')
'''
        raw, report, lines = self.run_summary(source)
        for private in (PRIVATE_SUBTEST_PARAMS, 'synthetic.person@example.invalid', 'private spaces', 'contact'):
            self.assertNotIn(private, raw)
        self.assertEqual(report, {
            **dict.fromkeys(summary.COUNTS, 0), 'ran': 1, 'errors': 1,
            'outcomes': [['ERROR', 'test_synthetic.Synthetic.test_error', 'subtest']]})
        self.assertEqual(lines, [
            'unittest ran=1 failures=0 errors=1 skipped=0 expected_failures=0 unexpected_successes=0',
            'ERROR: test_synthetic.Synthetic.test_error [subtest]'])

    def test_normal_failure_keeps_two_element_outcome(self):
        _, report, lines = self.run_summary(
            NOISE + f'\n    def test_failure(self): self.fail("{PRIVATE_TEXT_MARKER}")\n')
        self.assertEqual(report, {
            **dict.fromkeys(summary.COUNTS, 0), 'ran': 1, 'failures': 1,
            'outcomes': [['FAIL', 'test_synthetic.Synthetic.test_failure']]})
        self.assertEqual(lines, [
            'unittest ran=1 failures=1 errors=0 skipped=0 expected_failures=0 unexpected_successes=0',
            'FAIL: test_synthetic.Synthetic.test_failure'])

    def test_method_named_test_case_exports_own_id_without_subtest_marker(self):
        _, report, lines = self.run_summary(
            NOISE + f'\n    def test_case(self): self.fail("{PRIVATE_TEXT_MARKER}")\n')
        self.assertEqual(report, {
            **dict.fromkeys(summary.COUNTS, 0), 'ran': 1, 'failures': 1,
            'outcomes': [['FAIL', 'test_synthetic.Synthetic.test_case']]})
        self.assertEqual(lines, [
            'unittest ran=1 failures=1 errors=0 skipped=0 expected_failures=0 unexpected_successes=0',
            'FAIL: test_synthetic.Synthetic.test_case'])

    def test_old_two_element_summary_still_renders(self):
        report = {
            **dict.fromkeys(summary.COUNTS, 0), 'ran': 2, 'failures': 1, 'errors': 1,
            'outcomes': [['FAIL', 'module.Class.failure'], ['ERROR', 'module.Class.error']]}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, 'summary.json')
            path.write_text(json.dumps(report), encoding='utf-8')
            self.assertEqual(summary.public_lines(path), [
                'unittest ran=2 failures=1 errors=1 skipped=0 expected_failures=0 unexpected_successes=0',
                'FAIL: module.Class.failure', 'ERROR: module.Class.error'])

    def test_unittest_exit_codes_for_empty_skipped_and_unexpected_success_runs(self):
        for source, code, counts in (
            ('', 5, 'ran=0 failures=0 errors=0 skipped=0 expected_failures=0 unexpected_successes=0'),
            (NOISE + '\n    @unittest.skip("private reason")\n    def test_skip(self): pass\n',
             0, 'ran=1 failures=0 errors=0 skipped=1 expected_failures=0 unexpected_successes=0'),
            (NOISE + '\n    @unittest.expectedFailure\n    def test_success(self): pass\n',
             1, 'ran=1 failures=0 errors=0 skipped=0 expected_failures=0 unexpected_successes=1')):
            with self.subTest(code=code, counts=counts):
                actual, lines = self.run_public(source)
                self.assertEqual(actual, code)
                self.assertEqual(lines, ['unittest ' + counts])

    def test_import_failure_has_an_error_id_without_import_diagnostics(self):
        code, lines = self.run_public(f'raise RuntimeError("{PRIVATE_TEXT_MARKER}")\n',
                                      private=('RuntimeError: ' + PRIVATE_TEXT_MARKER,))
        self.assertEqual(code, 1)
        self.assertEqual(lines, [
            'unittest ran=1 failures=0 errors=1 skipped=0 expected_failures=0 unexpected_successes=0',
            'ERROR: unittest.loader._FailedTest.test_synthetic'])

    def test_public_boundary_revalidates_ids_and_rejects_unbounded_or_malformed_reports(self):
        valid = {**dict.fromkeys(summary.COUNTS, 0), 'outcomes': [['FAIL', 'module.Class.method']]}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'summary.json'
            self.assertEqual(summary.public_lines(path), [])
            for identifier in ('bad\n' + PRIVATE_TEXT_MARKER, 'é.Class.method', 'a' * 202, None, 7, {}):
                with self.subTest(identifier=identifier):
                    path.write_text(json.dumps({**valid, 'outcomes': [['FAIL', identifier]]}))
                    self.assertEqual(summary.public_lines(path)[-1], 'FAIL: <invalid-id>')
            for invalid in ([], {**valid, 'ran': True}, {**valid, 'errors': -1},
                            {**valid, 'ran': PRIVATE_TEXT_MARKER}, {**valid, 'outcomes': [['FAIL', 'a']] * 51},
                            {**valid, 'outcomes': [['FAIL\n' + PRIVATE_TEXT_MARKER, 'a']]},
                            {**valid, 'outcomes': [['FAIL', 'a', PRIVATE_TEXT_MARKER]]},
                            {**valid, 'outcomes': [['FAIL', 'a', None]]},
                            {**valid, 'outcomes': [['FAIL', 'a', 'subtest', PRIVATE_TEXT_MARKER]]},
                            {**valid, 'outcomes': [None]},
                            {**valid, 'private': PRIVATE_TEXT_MARKER * summary.MAX_SUMMARY_BYTES}):
                path.write_text(json.dumps(invalid))
                self.assertEqual(summary.public_lines(path), [])
            path.write_bytes(b'not-json\xff')
            self.assertEqual(summary.public_lines(path), [])


if __name__ == '__main__':
    unittest.main()
