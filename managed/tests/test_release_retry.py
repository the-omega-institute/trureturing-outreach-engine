import subprocess
import unittest
from unittest.mock import patch

from managed.control import Releases


def result(code, stderr=b'', stdout=b'ok'):
    return subprocess.CompletedProcess([], code, stdout if not code else b'', stderr)


class ReleaseRetryTests(unittest.TestCase):
    def setUp(self):
        self.releases = Releases('owner/repo', 'tag')
        self.sleep = self.enterContext(patch('managed.control.time.sleep'))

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
