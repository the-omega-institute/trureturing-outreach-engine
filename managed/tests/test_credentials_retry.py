"""Only idempotent credential requests retry transient failures."""
from http.client import IncompleteRead, RemoteDisconnected
import io
import unittest
from unittest.mock import call, patch
from urllib.error import HTTPError

from fixture_config import test_config
from fixture_config import use_example_config
from managed import credentials
from managed.tests.fixture_clock import patch_sleep


class FakeResponse(io.BytesIO):
    def __enter__(self):return self
    def __exit__(self,*a):return False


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
