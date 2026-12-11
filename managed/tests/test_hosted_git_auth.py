"""Exercise native Git credential selection without making network requests."""
import base64
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from managed import control, data_writes, hosted


class HostedGitAuthTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())) / 'data'
        self.url = 'https://github.com/example/synthetic-data.git'
        self.auth = []
        self.enterContext(patch.object(hosted, 'DATA_ROOT', self.root))
        self.enterContext(patch.object(hosted, 'DATA_REPO', 'example/synthetic-data'))
        self.enterContext(patch.object(hosted, 'DATA_BRANCH', 'synthetic-branch'))
        self.enterContext(patch.object(data_writes, 'DATA_BRANCH', 'synthetic-branch'))
        self.enterContext(patch.object(control, 'Releases'))
        self.enterContext(patch.object(control, 'workflow'))
        self.enterContext(patch.object(hosted, 'load_config'))
        self.secret = self.enterContext(patch.object(hosted, 'register_secret'))
        self.enterContext(patch.object(hosted.recording, 'run', side_effect=self.git))

    def git(self, args, **kwargs):
        # Keep Git's real command/config precedence, intercepting only transport
        # and checkout (the synthetic fetch does not create FETCH_HEAD).
        for operation in ('fetch', 'push'):
            if operation in args:
                index = args.index(operation)
                header = subprocess.run(
                    [*args[:index], 'config', '--get-urlmatch', 'http.extraheader', self.url],
                    cwd=kwargs['cwd'], capture_output=True, check=True).stdout.decode().strip()
                self.auth.append((operation, header))
                return subprocess.CompletedProcess(args, 0, b'', b'')
        if 'checkout' in args:
            return subprocess.CompletedProcess(args, 0, b'', b'')
        return subprocess.run(args, **kwargs)

    def assert_token_checkout_and_writes(self, token):
        encoded = base64.b64encode(('x-access-token:' + token).encode()).decode()
        expected = 'AUTHORIZATION: basic ' + encoded
        with patch.dict(os.environ, {'GH_TOKEN': token}):
            hosted.data_checkout()
            data_writes.fetch(self.root)
            data_writes.push(self.root)
        self.assertEqual(self.auth, [('fetch', expected), ('fetch', expected), ('push', expected)])
        self.secret.assert_called_once_with(encoded)
        origin = subprocess.run(['git', 'remote', 'get-url', 'origin'], cwd=self.root,
                                capture_output=True, check=True).stdout.decode().strip()
        self.assertEqual(origin, self.url)
        # The private checkout's saved header remains scoped to GitHub.
        unrelated = subprocess.run(
            ['git', 'config', '--get-urlmatch', 'http.extraheader', 'https://example.invalid/data'],
            cwd=self.root, capture_output=True)
        self.assertEqual(unrelated.returncode, 1)

    def test_pat_authenticates_checkout_fetch_and_push(self):
        self.assert_token_checkout_and_writes('synthetic-pat')

    def test_installation_token_authenticates_checkout_fetch_and_push(self):
        self.assert_token_checkout_and_writes('synthetic-installation-token')

    def test_new_installation_token_replaces_previous_checkout_credentials(self):
        with patch.dict(os.environ, {'GH_TOKEN': 'synthetic-old-pat'}):
            hosted.data_checkout()
        self.auth.clear()
        self.secret.reset_mock()
        self.assert_token_checkout_and_writes('synthetic-fresh-installation-token')


if __name__ == '__main__':
    unittest.main()
