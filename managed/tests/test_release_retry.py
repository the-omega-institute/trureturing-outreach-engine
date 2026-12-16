import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from managed.control import Releases
from managed.queue import canonical
from managed.tests.fixture_clock import patch_sleep


def result(code, stderr=b'', stdout=b'ok'):
    return subprocess.CompletedProcess([], code, stdout if not code else b'', stderr)


class ReleaseRetryTests(unittest.TestCase):
    def setUp(self):
        self.releases = Releases('owner/repo', 'tag')
        self.sleep = self.enterContext(patch_sleep('managed.control.time')).sleep

    def pointer_body(self, body):
        return result(0, stdout=json.dumps({'body': body}).encode())

    def write_pointer(self, calls):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        run = self.enterContext(patch('managed.control.recording.run', side_effect=calls))
        self.releases.pointer({'generation': 2, 'schema_version': 1}, folder)
        self.assertEqual((Path(folder) / 'pointer.json').read_text(), self.intended)
        return run

    intended = canonical({'generation': 2, 'schema_version': 1})
    previous = '{"schema_version":1,"generation":1}\n'

    def test_pointer_lost_success_needs_no_second_edit(self):
        for stderr in (b'HTTP 500', b'connection reset by peer', b'TLS handshake timeout'):
            with self.subTest(stderr=stderr):
                run = self.write_pointer([self.pointer_body(self.previous), result(1, stderr),
                                          self.pointer_body(self.intended)])
                self.assertEqual([c.args[0][1:3] for c in run.call_args_list],
                                 [['release', 'view'], ['release', 'edit'], ['release', 'view']])
                self.assertEqual(run.call_args_list[0].args[0],
                                 ['gh', 'release', 'view', 'tag', '--repo', 'owner/repo', '--json', 'body'])
        self.sleep.assert_not_called()

    def test_pointer_unchanged_body_allows_identical_retry(self):
        run = self.write_pointer([self.pointer_body(self.previous), result(1, b'HTTP 500'),
                                  self.pointer_body(self.previous), result(0)])
        self.assertEqual(run.call_count, 4)
        self.assertEqual(run.call_args_list[1], run.call_args_list[3])
        self.sleep.assert_called_once_with(2)

    def test_pointer_third_body_preserves_original_error(self):
        for body in ('{"generation":3}', self.previous.rstrip(), None):
            with self.subTest(body=body):
                calls = [self.pointer_body(self.previous), result(1, b'original HTTP 500'),
                         self.pointer_body(body)]
                with self.assertRaisesRegex(RuntimeError, 'original HTTP 500') as raised:
                    self.write_pointer(calls)
                self.assertTrue(raised.exception.github_diagnostic)
        self.sleep.assert_not_called()

    def test_pointer_permanent_error_never_reads_back_or_retries(self):
        for stderr in (b'HTTP 403', b'HTTP 404', b'HTTP 429', b'bad notes file'):
            with self.subTest(stderr=stderr):
                with self.assertRaises(RuntimeError):
                    self.write_pointer([self.pointer_body(self.previous), result(1, stderr)])
        self.sleep.assert_not_called()

    def test_pointer_rechecks_after_every_failure_and_bounds_retries(self):
        run = self.write_pointer([
            self.pointer_body(self.previous), result(1, b'HTTP 500'),
            self.pointer_body(self.previous), result(1, b'HTTP 502'),
            self.pointer_body(self.previous), result(1, b'HTTP 503'),
            self.pointer_body(self.intended)])
        self.assertEqual(run.call_count, 7)
        edits = [c for c in run.call_args_list if c.args[0][1:3] == ['release', 'edit']]
        self.assertEqual(edits, [edits[0]] * 3)
        self.assertEqual([c.args for c in self.sleep.call_args_list], [(2,), (5,)])

    def test_pointer_unchanged_body_after_exhaustion_raises_original_error(self):
        with self.assertRaisesRegex(RuntimeError, 'original HTTP 500'):
            self.write_pointer([
                self.pointer_body(self.previous), result(1, b'original HTTP 500'),
                self.pointer_body(self.previous), result(1, b'HTTP 502'),
                self.pointer_body(self.previous), result(1, b'HTTP 503'),
                self.pointer_body(self.previous)])
        self.assertEqual([c.args for c in self.sleep.call_args_list], [(2,), (5,)])

    def test_pointer_second_failure_cannot_overwrite_another_writer(self):
        with self.assertRaisesRegex(RuntimeError, 'original HTTP 500'):
            self.write_pointer([
                self.pointer_body(self.previous), result(1, b'original HTTP 500'),
                self.pointer_body(self.previous), result(1, b'HTTP 502'),
                self.pointer_body('{"generation":3}')])
        self.sleep.assert_called_once_with(2)

    def test_pointer_readback_exhaustion_preserves_edit_error(self):
        with self.assertRaisesRegex(RuntimeError, 'original HTTP 500'):
            self.write_pointer([
                self.pointer_body(self.previous), result(1, b'original HTTP 500'),
                result(1, b'HTTP 502'), result(1, b'HTTP 502'), result(1, b'HTTP 502')])
        self.assertEqual([c.args for c in self.sleep.call_args_list], [(2,), (5,)])

    def test_pointer_malformed_readback_cannot_authorize_another_edit(self):
        for readback in (result(0, stdout=b'invalid JSON'), result(0, stdout=b'{}')):
            with self.subTest(readback=readback.stdout):
                with self.assertRaisesRegex(RuntimeError, 'original HTTP 500'):
                    self.write_pointer([self.pointer_body(self.previous),
                                        result(1, b'original HTTP 500'), readback])
        self.sleep.assert_not_called()

    def failed_pointer_pre_reads(self):
        return (
            ([result(1, b'pre-read HTTP 403')], []),
            ([result(1, b'pre-read HTTP 503') for _ in range(3)], [2, 5]),
            ([result(0, stdout=b'invalid JSON')], []),
            ([result(0, stdout=b'{}')], []),
            ([self.pointer_body(None)], []),
            ([subprocess.TimeoutExpired(['gh', 'release', 'view'], 1)], []),
        )

    def test_pointer_failed_pre_read_still_allows_one_successful_edit(self):
        for pre_read, delays in self.failed_pointer_pre_reads():
            with self.subTest(pre_read=pre_read):
                self.sleep.reset_mock()
                run = self.write_pointer([*pre_read, result(0)])
                self.assertEqual(run.call_count, len(pre_read) + 1)
                self.assertEqual([c.args[0][1:3] for c in run.call_args_list],
                                 [['release', 'view']] * len(pre_read) + [['release', 'edit']])
                self.assertEqual([c.args[0] for c in self.sleep.call_args_list], delays)

    def test_pointer_failed_pre_read_can_confirm_a_lost_success(self):
        for pre_read, delays in self.failed_pointer_pre_reads():
            with self.subTest(pre_read=pre_read):
                self.sleep.reset_mock()
                run = self.write_pointer([*pre_read, result(1, b'edit HTTP 500'),
                                          self.pointer_body(self.intended)])
                self.assertEqual([c.args[0][1:3] for c in run.call_args_list],
                                 [['release', 'view']] * len(pre_read) +
                                 [['release', 'edit'], ['release', 'view']])
                self.assertEqual([c.args[0] for c in self.sleep.call_args_list], delays)

    def test_pointer_failed_pre_read_never_authorizes_an_edit_retry(self):
        for pre_read, delays in self.failed_pointer_pre_reads():
            for body in (self.previous, self.intended + '\n', None):
                with self.subTest(pre_read=pre_read, body=body):
                    self.sleep.reset_mock()
                    folder = self.enterContext(tempfile.TemporaryDirectory())
                    with patch('managed.control.recording.run', side_effect=[
                            *pre_read, result(1, b'original edit HTTP 500'),
                            self.pointer_body(body)]) as run:
                        with self.assertRaisesRegex(RuntimeError, 'original edit HTTP 500') as raised:
                            self.releases.pointer({'generation': 2, 'schema_version': 1}, folder)
                    self.assertTrue(raised.exception.github_diagnostic)
                    self.assertEqual([c.args[0][1:3] for c in run.call_args_list],
                                     [['release', 'view']] * len(pre_read) +
                                     [['release', 'edit'], ['release', 'view']])
                    self.assertEqual([c.args[0] for c in self.sleep.call_args_list], delays)

    def test_pointer_failed_pre_read_and_failed_readback_preserve_edit_error(self):
        for readback, delays in (
                ([result(0, stdout=b'invalid JSON')], []),
                ([result(0, stdout=b'{}')], []),
                ([result(1, b'readback HTTP 502') for _ in range(3)], [2, 5])):
            with self.subTest(readback=readback):
                self.sleep.reset_mock()
                folder = self.enterContext(tempfile.TemporaryDirectory())
                with patch('managed.control.recording.run', side_effect=[
                        result(1, b'pre-read HTTP 403'), result(1, b'original edit HTTP 500'),
                        *readback]) as run:
                    with self.assertRaisesRegex(RuntimeError, 'original edit HTTP 500') as raised:
                        self.releases.pointer({'generation': 2, 'schema_version': 1}, folder)
                self.assertTrue(raised.exception.github_diagnostic)
                self.assertEqual(run.call_count, 2 + len(readback))
                self.assertEqual(sum(c.args[0][1:3] == ['release', 'edit']
                                     for c in run.call_args_list), 1)
                self.assertEqual([c.args[0] for c in self.sleep.call_args_list], delays)

    def test_pointer_failed_pre_read_and_permanent_edit_failure_stop_immediately(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        with patch('managed.control.recording.run', side_effect=[
                result(1, b'pre-read HTTP 403'), result(1, b'original edit HTTP 429')]) as run:
            with self.assertRaisesRegex(RuntimeError, 'original edit HTTP 429'):
                self.releases.pointer({'generation': 2, 'schema_version': 1}, folder)
        self.assertEqual([c.args[0][1:3] for c in run.call_args_list],
                         [['release', 'view'], ['release', 'edit']])
        self.sleep.assert_not_called()

    def test_pointer_classifies_the_full_stderr_before_diagnostic_truncation(self):
        run = self.write_pointer([self.pointer_body(self.previous),
                                  result(1, b'HTTP 500 ' + b'x' * 600),
                                  self.pointer_body(self.intended)])
        self.assertEqual(run.call_count, 3)
        self.sleep.assert_not_called()

    def test_pointer_reads_keep_their_own_retry_budget(self):
        run = self.write_pointer([
            result(1, b'HTTP 503'), self.pointer_body(self.previous), result(1, b'HTTP 500'),
            result(1, b'connection reset'), self.pointer_body(self.previous), result(0)])
        self.assertEqual(run.call_count, 6)
        self.assertEqual([c.args for c in self.sleep.call_args_list], [(2,), (2,), (2,)])

    def test_pointer_success_is_single_attempt(self):
        run = self.write_pointer([self.pointer_body(self.previous), result(0)])
        self.assertEqual(run.call_count, 2)
        self.sleep.assert_not_called()

    def test_download_retries_transient_5xx(self):
        calls = [result(1, b'HTTP 500 (https://api.github.com/x)'), result(0)]
        with patch('managed.control.recording.run', side_effect=calls) as run:
            self.assertEqual(self.releases.run('release', 'download', 'tag'), b'ok')
        self.assertEqual(run.call_count, 2)
        self.sleep.assert_called_once_with(2)

    def test_api_get_retries_503_with_all_get_method_spellings(self):
        for options in ((), ('-X', 'GET'), ('--method', 'GET'), ('--method=GET',),
                        ('-XGET',), ('-X=GET',), ('-X', 'GET', '--method=GET'),
                        ('-i', '-s', '-q', '.private'), ('-q.private',),
                        ('--paginate', '--jq', '.private')):
            with self.subTest(options=options):
                self.sleep.reset_mock()
                with patch('managed.control.recording.run',
                           side_effect=[result(1, b'gh: unavailable (HTTP 503)'), result(0)]) as run:
                    self.assertEqual(self.releases.run('api', 'repos/x', *options), b'ok')
                self.assertEqual(run.call_count, 2)
                self.assertEqual(run.call_args_list[0], run.call_args_list[1])
                self.sleep.assert_called_once_with(2)

    def test_read_retries_server_and_connection_failures(self):
        for stderr in (b'HTTP 500', b'HTTP 502', b'HTTP 504', b'HTTP 599',
                       b'gh: No server is currently available',
                       b'read tcp: connection reset by peer', b'CONNECTION RESET',
                       b'connection aborted', b'unexpected EOF',
                       b'net/http: TLS handshake timeout', b'dial tcp: i/o timeout'):
            for args in (('api', 'repos/x'), ('release', 'view', 'tag'),
                         ('release', 'download', 'tag')):
                with self.subTest(stderr=stderr, args=args):
                    with patch('managed.control.recording.run',
                               side_effect=[result(1, stderr), result(0)]) as run:
                        self.assertEqual(self.releases.run(*args), b'ok')
                    self.assertEqual(run.call_count, 2)

    def test_api_write_methods_are_never_retried(self):
        for method in ('POST', 'PATCH', 'PUT', 'DELETE', 'HEAD'):
            for options in (('-X', method), ('--method', method), ('--method='+method,),
                            ('-X'+method,), ('-X='+method,),
                            ('--method', method, '-X', 'GET'),
                            ('--method=GET', '-X', method)):
                with self.subTest(options=options):
                    with patch('managed.control.recording.run', return_value=result(1, b'HTTP 503')) as run:
                        with self.assertRaises(RuntimeError):
                            self.releases.run('api', 'repos/x', *options)
                    self.assertEqual(run.call_count, 1)
        self.sleep.assert_not_called()

    def test_short_flag_clusters_cannot_hide_write_methods_or_fields(self):
        for options in (('-iXPOST',), ('-iX', 'PATCH'), ('-sXDELETE',),
                        ('-if', 'key=value'), ('-iFkey=value',), ('-sfkey=value',)):
            with self.subTest(options=options):
                with patch('managed.control.recording.run', return_value=result(1, b'HTTP 503')) as run:
                    with self.assertRaises(RuntimeError):
                        self.releases.run('api', 'repos/x', *options)
                self.assertEqual(run.call_count, 1)
        self.sleep.assert_not_called()

    def test_api_fields_and_input_are_never_retried_even_with_get(self):
        for options in (('-f', 'key=value'), ('-fkey=value',), ('-f=key=value',),
                        ('-F', 'key=value'), ('-Fkey=value',), ('-F=key=value',),
                        ('--field', 'key=value'), ('--field=key=value',),
                        ('--raw-field', 'key=value'), ('--raw-field=key=value',),
                        ('--input', 'synthetic.json'), ('--input=synthetic.json',)):
            for method in ((), ('-X', 'GET')):
                with self.subTest(options=options, method=method):
                    with patch('managed.control.recording.run',
                               return_value=result(1, b'connection reset by peer')) as run:
                        with self.assertRaises(RuntimeError):
                            self.releases.run('api', 'repos/x', *method, *options)
                    self.assertEqual(run.call_count, 1)
        self.sleep.assert_not_called()

    def test_release_writes_are_never_retried(self):
        for operation in ('upload', 'create', 'edit', 'delete'):
            for stderr in (b'HTTP 503', b'No server is currently available', b'connection reset'):
                with self.subTest(operation=operation, stderr=stderr):
                    with patch('managed.control.recording.run', return_value=result(1, stderr)) as run:
                        with self.assertRaises(RuntimeError):
                            self.releases.run('release', operation, 'tag')
                    self.assertEqual(run.call_count, 1)
        self.sleep.assert_not_called()

    def test_release_lookup_retries_and_retains_release_identity(self):
        with patch('managed.control.recording.run', side_effect=[
                result(1, b'HTTP 503'), result(0, stdout=b'{"id":42,"assets":[]}')]) as run:
            self.assertEqual(self.releases.release(), {'id':42,'assets':[]})
        self.assertEqual(self.releases._journal_release_id, 42)
        self.assertEqual(run.call_count, 2)

    def test_private_guard_retries_api_lookup(self):
        with patch('managed.control.recording.run', side_effect=[
                result(1, b'No server is currently available (HTTP 503)'),
                result(0, stdout=b'true\n')]) as run:
            self.releases.require_private()
        self.assertEqual(run.call_count, 2)
        self.assertEqual(run.call_args.args[0], ['gh','api','repos/owner/repo','--jq','.private'])

    def test_api_client_errors_are_not_retried(self):
        for status in (401,403,404,429):
            with self.subTest(status=status):
                with patch('managed.control.recording.run',
                           return_value=result(1, f'error (HTTP {status})'.encode())) as run:
                    with self.assertRaises(RuntimeError):
                        self.releases.run('api','repos/x')
                self.assertEqual(run.call_count, 1)
        self.sleep.assert_not_called()

    def test_missing_release_does_not_retry(self):
        with patch('managed.control.recording.run', return_value=result(1, b'error (HTTP 404)')) as run:
            self.assertIsNone(self.releases.release())
        self.assertEqual(run.call_count, 1)
        self.sleep.assert_not_called()

    def test_upload_and_client_errors_are_not_retried(self):
        with patch('managed.control.recording.run', return_value=result(1, b'HTTP 500')) as run:
            with self.assertRaises(RuntimeError):
                self.releases.run('release', 'upload', 'tag', 'file')
        self.assertEqual(run.call_count, 1)
        with patch('managed.control.recording.run', return_value=result(1, b'release not found (HTTP 404)')) as run:
            self.assertIsNone(self.releases.run('release', 'view', 'tag', missing=True))
        self.assertEqual(run.call_count, 1)

    def test_persistent_5xx_still_fails(self):
        with patch('managed.control.recording.run', return_value=result(1, b'HTTP 502')) as run:
            with self.assertRaises(RuntimeError):
                self.releases.run('release', 'download', 'tag')
        self.assertEqual(run.call_count, 3)
        self.assertEqual([call.args for call in self.sleep.call_args_list], [(2,),(5,)])

    def test_api_exhaustion_preserves_final_error_and_diagnostic(self):
        with patch('managed.control.recording.run', side_effect=[
                result(1, b'HTTP 500'), result(1, b'HTTP 502'), result(1, b'final error (HTTP 503)')]) as run:
            with self.assertRaisesRegex(RuntimeError, 'final error') as raised:
                self.releases.run('api','repos/x')
        self.assertEqual(run.call_count, 3)
        self.assertEqual([call.args for call in self.sleep.call_args_list], [(2,),(5,)])
        self.assertTrue(raised.exception.github_diagnostic)

    def test_retry_stops_when_failure_becomes_permanent(self):
        with patch('managed.control.recording.run', side_effect=[
                result(1, b'HTTP 503'), result(1, b'HTTP 403')]) as run:
            with self.assertRaises(RuntimeError):
                self.releases.run('api','repos/x')
        self.assertEqual(run.call_count, 2)
        self.sleep.assert_called_once_with(2)


if __name__ == '__main__':
    unittest.main()
