"""Only idempotent credential requests retry transient failures."""
from contextlib import redirect_stderr
from http.client import IncompleteRead, RemoteDisconnected
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, call, patch
from urllib.error import HTTPError

from fixture_config import test_config
from fixture_config import use_example_config
from managed import credentials, mailbox
from managed.queue import GateError
from managed.tests.fixture_clock import patch_sleep


class FakeResponse(io.BytesIO):
    def __enter__(self):return self
    def __exit__(self,*a):return False


class KeychainError(Exception):
    exit_status = -25308


def invalid_record():
    error = KeychainError('synthetic Keychain diagnostic')
    error.exit_status = credentials.INVALID_KEYCHAIN_RECORD
    return error


class GraphAccessTests(unittest.TestCase):
    def setUp(self):
        msal = Mock()
        self.enterContext(patch.dict(sys.modules, msal=msal, msal_extensions=Mock()))
        self.client = msal.PublicClientApplication
        self.app = self.client.return_value
        self.app.get_accounts.return_value = [{}]
        # MSAL suppresses refresh errors on acquire_token_silent.
        self.app.acquire_token_silent.return_value = None
        self.silent = self.app.acquire_token_silent_with_error
        self.silent.return_value = None
        with patch.object(credentials.Path, 'home'):
            self.cache = credentials.local_graph_cache()
        self.sleep = self.enterContext(patch_sleep('managed.credentials.time')).sleep
        self.mask = self.enterContext(patch.object(credentials, 'mask'))
        self.graph = self.enterContext(patch.object(mailbox, 'Graph'))
        self.graph.return_value.request.return_value = {'mail': test_config()['mailbox']['account']}

    def test_keychain_and_cache_read_errors_retry_then_succeed(self):
        self.app.get_accounts.side_effect = [KeychainError(), OSError(), [{}]]
        self.silent.return_value = {'access_token': 'synthetic'}
        self.assertEqual(credentials.graph_access(self.cache, force_refresh=True), 'synthetic')
        self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])
        self.silent.assert_called_once_with(credentials.SCOPES, account={}, force_refresh=True)
        self.assertEqual(self.client.call_args.kwargs['timeout'], 30)
        self.app.acquire_token_interactive.assert_not_called()
        self.mask.assert_called_once_with('synthetic')
        self.graph.return_value.request.assert_called_once()

    def test_transient_silent_failures_retry_then_succeed(self):
        for first in (None, TimeoutError(), ConnectionError(), {'error': 'temporarily_unavailable'}):
            with self.subTest(first=first):
                self.sleep.reset_mock()
                self.silent.side_effect = [first, {'error': 'server_error'}, {'access_token': 'synthetic'}]
                self.assertEqual(credentials.graph_access(self.cache), 'synthetic')
                self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])
        self.app.acquire_token_interactive.assert_not_called()

    def test_only_exhausted_transient_results_get_the_retry_gate(self):
        for code in (None, 'server_error', 'temporarily_unavailable'):
            with self.subTest(code=code):
                self.sleep.reset_mock()
                self.silent.reset_mock()
                self.silent.return_value = {'error': code, 'error_description': 'private'} if code else None
                with self.assertRaises(GateError) as raised:
                    credentials.graph_access(self.cache)
                self.assertEqual(str(raised.exception), credentials.TRANSIENT_SIGN_IN)
                self.assertEqual(getattr(raised.exception, 'msal_error', None), code)
                self.assertEqual(self.silent.call_count, 3)
                self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])
        self.app.acquire_token_interactive.assert_not_called()
        self.graph.assert_not_called()

    def test_final_keychain_exception_is_preserved(self):
        last = KeychainError('synthetic')
        self.app.get_accounts.side_effect = [OSError(), KeychainError(), last]
        with self.assertRaises(KeychainError) as raised:
            credentials.graph_access(self.cache)
        self.assertIs(raised.exception, last)
        self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])

    def test_stale_record_recovers_through_isolated_child_after_retries(self):
        self.app.get_accounts.side_effect = invalid_record()
        proxies = {name: f'http://{name.lower()}.example.invalid:8080' for name in (
            'HTTPS_PROXY', 'HTTP_PROXY', 'https_proxy', 'http_proxy')}
        proxies.update(NO_PROXY='upper.example.invalid', no_proxy='lower.example.invalid')
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory) / 'managed'
            package.mkdir()
            (package / '__init__.py').touch()
            (package / 'credentials.py').write_text(
                "import os, sys\n"
                "def local_graph_cache(): return 'fake-cache'\n"
                "def graph_access(cache):\n"
                "    assert sys.flags.isolated and cache == 'fake-cache'\n"
                "    assert 'OUTREACH_GRAPH_ACCESS_TOKEN' not in os.environ\n"
                "    assert 'OUTREACH_RECORD_DIR' not in os.environ\n"
                f"    assert all(os.environ.get(k) == v for k, v in {proxies!r}.items())\n"
                "    print('synthetic stdout diagnostic')\n"
                "    return 'synthetic-child-result'\n"
            )
            with patch.object(credentials, 'ENGINE_ROOT', Path(directory)), \
                 patch.dict(os.environ, OUTREACH_GRAPH_ACCESS_TOKEN='fake-env-token',
                            OUTREACH_RECORD_DIR=directory, **proxies), \
                 patch.object(subprocess, 'Popen', wraps=subprocess.Popen) as child, \
                 redirect_stderr(io.StringIO()) as log:
                result = credentials.graph_access(self.cache, fresh_process_on_invalid_record=True)
        child.assert_called_once()
        self.assertNotIn(result, repr(child.call_args))
        self.assertEqual(result, 'synthetic-child-result')
        self.assertEqual(self.app.get_accounts.call_count, 3)
        self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])
        self.mask.assert_called_once_with(result)
        self.assertEqual(log.getvalue(), '{"fallback":"ok"}\n')

    def test_child_timeout_cleans_up_only_the_lock_it_owned(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, HOME=directory):
            root = Path(directory)
            package = root / 'managed'
            package.mkdir()
            (package / '__init__.py').touch()
            lock = credentials._graph_cache_location().with_suffix('.lockfile')
            lock.parent.mkdir(parents=True)
            for ignore_term, foreign_owner in ((False, False), (True, False), (True, True)):
                with self.subTest(ignore_term=ignore_term, foreign_owner=foreign_owner):
                    cleanup = root / 'clean-exit'
                    (package / 'credentials.py').write_text(
                        "import os, signal, time\n"
                        "from pathlib import Path\n"
                        "def local_graph_cache(): return None\n"
                        "def graph_access(cache):\n"
                        f"    if {ignore_term}: signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                        f"    lock = Path({str(lock)!r})\n"
                        f"    owner = str(os.getpid()) + ('0' if {foreign_owner} else '')\n"
                        "    with lock.open('x') as file: file.write(owner + ' -c')\n"
                        "    try: time.sleep(30)\n"
                        "    finally:\n"
                        "        lock.unlink()\n"
                        f"        Path({str(cleanup)!r}).touch()\n"
                    )
                    with patch.object(credentials, 'ENGINE_ROOT', root):
                        self.assertEqual(credentials._graph_child_access(timeout=1), ('timeout', None))
                    self.assertEqual(cleanup.exists(), not ignore_term)
                    self.assertEqual(lock.exists(), foreign_owner)
                    cleanup.unlink(missing_ok=True)
                    lock.unlink(missing_ok=True)

    def test_invalid_record_can_recover_in_process_without_starting_child(self):
        self.app.get_accounts.side_effect = [invalid_record(), [{}]]
        self.silent.return_value = {'access_token': 'synthetic'}
        with patch.object(credentials, '_graph_child_access') as child:
            self.assertEqual(credentials.graph_access(self.cache, fresh_process_on_invalid_record=True),
                             'synthetic')
        child.assert_not_called()

    def test_requests_timeout_retries_but_permanent_error_does_not(self):
        module = 'requests.exceptions'
        timeout = type('Timeout', (OSError,), {'__module__': module})
        invalid = type('InvalidURL', (OSError,), {'__module__': module})()
        self.silent.side_effect = [timeout(), invalid]
        with patch.dict(sys.modules, {module: Mock(Timeout=timeout, ConnectionError=ConnectionError)}):
            with self.assertRaises(OSError) as raised:
                credentials.graph_access(self.cache)
        self.assertIs(raised.exception, invalid)
        self.sleep.assert_called_once_with(2)

    def test_urllib3_connection_and_timeout_errors_retry(self):
        module = 'urllib3.exceptions'
        protocol = type('ProtocolError', (Exception,), {'__module__': module})
        timeout = type('TimeoutError', (Exception,), {'__module__': module})
        read = type('ReadTimeoutError', (timeout,), {'__module__': module})
        connect = type('NewConnectionError', (timeout,), {'__module__': module})
        self.silent.side_effect = [protocol(), read(), connect()]
        with patch.dict(sys.modules, {module: Mock(ProtocolError=protocol, TimeoutError=timeout)}):
            with self.assertRaises(connect):
                credentials.graph_access(self.cache)
        self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])

    def test_permanent_error_ends_an_in_progress_retry(self):
        self.silent.side_effect = [{'error': 'server_error'}, {'error': 'invalid_grant'}]
        with self.assertRaises(GateError) as raised:
            credentials.graph_access(self.cache)
        self.assertEqual(str(raised.exception), credentials.RENEW_SIGN_IN)
        self.assertEqual(raised.exception.msal_error, 'invalid_grant')
        self.sleep.assert_called_once_with(2)

    def test_permanent_errors_require_renewal_without_retry(self):
        valid = ('invalid_grant', 'interaction_required', 'invalid_client', 'unknown_error', 'a' * 64)
        for code in (*valid, 'a' * 65, 'private\n', 'Bad-1', '', 123):
            with self.subTest(code=code):
                self.silent.reset_mock()
                self.silent.return_value = {'error': code, 'error_description': 'private'}
                with self.assertRaises(GateError) as raised:
                    credentials.graph_access(self.cache)
                self.assertEqual(str(raised.exception), credentials.RENEW_SIGN_IN)
                expected = code if code in valid else None
                self.assertEqual(getattr(raised.exception, 'msal_error', None), expected)
                self.silent.assert_called_once()
        self.app.acquire_token_silent.assert_not_called()
        self.app.acquire_token_interactive.assert_not_called()
        self.sleep.assert_not_called()
        self.graph.assert_not_called()

    def test_no_accounts_require_renewal_without_retry(self):
        self.app.get_accounts.return_value = []
        with self.assertRaises(GateError) as raised:
            credentials.graph_access(self.cache)
        self.assertEqual(str(raised.exception), credentials.RENEW_SIGN_IN)
        self.app.get_accounts.assert_called_once()
        self.silent.assert_not_called()
        self.sleep.assert_not_called()
        self.graph.assert_not_called()

    def test_hosted_miss_keeps_single_attempt_and_client_defaults(self):
        with self.assertRaises(GateError):
            credentials.graph_access(object())
        self.silent.assert_called_once()
        self.assertNotIn('timeout', self.client.call_args.kwargs)
        self.sleep.assert_not_called()
        self.app.acquire_token_interactive.assert_not_called()

    def test_interactive_is_only_attempted_once_when_requested(self):
        self.app.get_accounts.return_value = []
        self.app.acquire_token_interactive.return_value = {'access_token': 'synthetic'}
        self.assertEqual(credentials.graph_access(self.cache, interactive=True), 'synthetic')
        self.app.acquire_token_interactive.assert_called_once()
        self.sleep.assert_not_called()

    def test_explicit_login_can_renew_revoked_consent(self):
        self.silent.return_value = {'error': 'invalid_grant'}
        self.app.acquire_token_interactive.return_value = {'access_token': 'synthetic'}
        self.assertEqual(credentials.graph_access(self.cache, interactive=True), 'synthetic')
        self.app.acquire_token_interactive.assert_called_once()
        self.sleep.assert_not_called()


def opener(outcomes, calls):
    class Opener:
        def open(self, request, timeout=None):
            calls.append(request.get_method())
            item = outcomes.pop(0)
            if isinstance(item, int):
                raise HTTPError(request.full_url, item, 'err', {}, None)
            if isinstance(item, Exception):
                raise item
            return FakeResponse(item)
    return lambda *a, **k: Opener()


URL = test_config()['credentials']['nyx_base_url'] + '/api/v1/test'


class CredentialRetryTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.sleep = self.enterContext(patch_sleep('managed.credentials.time')).sleep

    def run_with(self, outcomes, method='GET'):
        with patch.object(credentials, 'build_opener', opener(list(outcomes), self.calls)):
            return credentials.request(URL, method, {'a': 1} if method != 'GET' else None)

    def test_get_retries_read_timeout(self):
        result = self.run_with([TimeoutError('The read operation timed out'), b'{"ok": true}'])
        self.assertEqual(result, {'ok': True})
        self.assertEqual(self.calls, ['GET', 'GET'])
        self.sleep.assert_called_once_with(2)

    def test_get_raises_last_timeout_after_all_attempts(self):
        errors = [TimeoutError() for _ in range(credentials.RETRY_ATTEMPTS)]
        with self.assertRaises(TimeoutError) as raised:
            self.run_with(errors)
        self.assertIs(raised.exception, errors[-1])
        self.assertEqual(self.calls, ['GET'] * credentials.RETRY_ATTEMPTS)
        self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])

    def test_post_timeout_is_not_retried(self):
        with self.assertRaises(TimeoutError):
            self.run_with([TimeoutError(), b'{}'], 'POST')
        self.assertEqual(self.calls, ['POST'])
        self.sleep.assert_not_called()

    def test_get_retries_connection_failures(self):
        result = self.run_with([ConnectionError(), RemoteDisconnected(), b'{}'])
        self.assertEqual(result, {})
        self.assertEqual(self.calls, ['GET'] * 3)

    def test_put_retries_incomplete_response_body(self):
        with patch.object(FakeResponse, 'read', side_effect=[IncompleteRead(b'{'), b'']):
            self.assertEqual(self.run_with([b'', b''], 'PUT'), {})
        self.assertEqual(self.calls, ['PUT', 'PUT'])
        self.sleep.assert_called_once_with(2)

    def test_get_retries_transient_gateway_error(self):
        self.assertEqual(self.run_with([502, b'{"ok": true}']), {'ok': True})
        self.assertEqual(self.calls, ['GET', 'GET'])

    def test_put_retries_then_gives_up(self):
        with self.assertRaises(HTTPError):
            self.run_with([503, 503, 503], 'PUT')
        self.assertEqual(self.calls, ['PUT'] * 3)

    def test_post_is_never_repeated(self):
        with self.assertRaises(HTTPError):
            self.run_with([503, b'{}'], 'POST')
        self.assertEqual(self.calls, ['POST'])

    def test_client_error_is_not_retried(self):
        with self.assertRaises(HTTPError):
            self.run_with([401, b'{}'])
        self.assertEqual(self.calls, ['GET'])


if __name__ == '__main__':
    unittest.main()


def setUpModule():
    use_example_config()
