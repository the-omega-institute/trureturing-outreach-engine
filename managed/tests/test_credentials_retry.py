"""Only idempotent credential requests retry transient failures."""
from http.client import IncompleteRead, RemoteDisconnected
import io
import sys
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


class GraphAccessTests(unittest.TestCase):
    def setUp(self):
        msal = Mock()
        self.enterContext(patch.dict(sys.modules, msal=msal, msal_extensions=Mock()))
        self.app = msal.PublicClientApplication.return_value
        self.app.get_accounts.return_value = [{}]
        with patch.object(credentials.Path, 'home'):
            self.cache = credentials.local_graph_cache()
        self.sleep = self.enterContext(patch_sleep('managed.credentials.time')).sleep
        self.mask = self.enterContext(patch.object(credentials, 'mask'))
        self.graph = self.enterContext(patch.object(mailbox, 'Graph'))
        self.graph.return_value.request.return_value = {'mail': test_config()['mailbox']['account']}

    def test_keychain_and_cache_read_errors_retry_then_succeed(self):
        self.app.get_accounts.side_effect = [KeychainError(), OSError(), [{}]]
        self.app.acquire_token_silent.return_value = {'access_token': 'synthetic'}
        self.assertEqual(credentials.graph_access(self.cache, force_refresh=True), 'synthetic')
        self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])
        self.app.acquire_token_silent.assert_called_once_with(credentials.SCOPES, account={}, force_refresh=True)
        self.app.acquire_token_interactive.assert_not_called()
        self.mask.assert_called_once_with('synthetic')
        self.graph.return_value.request.assert_called_once()

    def test_transient_silent_failures_retry_then_succeed(self):
        for first in (None, TimeoutError(), ConnectionError(), {'error': 'temporarily_unavailable'}):
            with self.subTest(first=first):
                self.sleep.reset_mock()
                self.app.acquire_token_silent.side_effect = [first, {'error': 'server_error'},
                                                            {'access_token': 'synthetic'}]
                self.assertEqual(credentials.graph_access(self.cache), 'synthetic')
                self.assertEqual(self.sleep.call_args_list, [call(2), call(5)])
        self.app.acquire_token_interactive.assert_not_called()

    def test_silent_miss_preserves_gate_after_retries(self):
        self.app.acquire_token_silent.return_value = None
        with self.assertRaises(GateError) as raised:
            credentials.graph_access(self.cache)
        self.assertEqual(str(raised.exception), 'Microsoft requires interactive sign-in; no mailbox operation was attempted')
        self.assertEqual(self.app.acquire_token_silent.call_count, 3)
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

    def test_requests_timeout_retries_but_permanent_error_does_not(self):
        module = 'requests.exceptions'
        timeout = type('Timeout', (OSError,), {'__module__': module})
        invalid = type('InvalidURL', (OSError,), {'__module__': module})()
        self.app.acquire_token_silent.side_effect = [timeout(), invalid]
        with patch.dict(sys.modules, {module: Mock(Timeout=timeout, ConnectionError=ConnectionError)}):
            with self.assertRaises(OSError) as raised:
                credentials.graph_access(self.cache)
        self.assertIs(raised.exception, invalid)
        self.sleep.assert_called_once_with(2)

    def test_permanent_error_and_hosted_miss_do_not_retry(self):
        for cache, result in [(self.cache, {'error': 'invalid_client', 'error_description': 'private'}),
                              (object(), None)]:
            with self.subTest(result=result):
                self.app.reset_mock()
                self.app.acquire_token_silent.return_value = result
                with self.assertRaises(GateError) as raised:
                    credentials.graph_access(cache)
                self.assertNotIn('private', str(raised.exception))
                self.app.acquire_token_silent.assert_called_once()
                self.app.acquire_token_interactive.assert_not_called()
                self.sleep.assert_not_called()

    def test_interactive_is_only_attempted_once_when_requested(self):
        self.app.get_accounts.return_value = []
        self.app.acquire_token_interactive.return_value = {'access_token': 'synthetic'}
        self.assertEqual(credentials.graph_access(self.cache, interactive=True), 'synthetic')
        self.app.acquire_token_interactive.assert_called_once()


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
