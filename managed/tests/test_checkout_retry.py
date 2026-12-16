"""Checkout retries use a synthetic git transport and never access the network."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from managed import control, hosted
from managed.tests.fixture_clock import patch_sleep


class CheckoutRetryTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(directory) / 'private-data'
        self.origin = None
        self.fetch_results = []
        self.command_errors = {}
        self.enterContext(patch.object(hosted, 'DATA_ROOT', self.root))
        self.enterContext(patch.object(hosted, 'DATA_REPO', 'example/private-data'))
        self.enterContext(patch.object(hosted, 'DATA_BRANCH', 'synthetic-branch'))
        self.enterContext(patch.dict(os.environ, {'GH_TOKEN':'synthetic-token'}))
        self.enterContext(patch.object(hosted, 'register_secret'))
        self.releases = self.enterContext(patch.object(control, 'Releases')).return_value
        self.load = self.enterContext(patch.object(hosted, 'load_config'))
        self.workflow = self.enterContext(patch.object(control, 'workflow'))
        self.sleep = self.enterContext(patch_sleep('managed.hosted.time')).sleep
        self.run = self.enterContext(patch.object(hosted.recording, 'run', side_effect=self.git))

    def git(self, args, **kwargs):
        operation = 'fetch' if args[1] == '-c' else args[1]
        if operation in self.command_errors:
            raise self.command_errors[operation]
        if operation == 'remote' and 'remote '+args[2] in self.command_errors:
            raise self.command_errors['remote '+args[2]]
        if operation == 'init':
            (self.root / '.git').mkdir()
        elif operation == 'remote':
            if args[2] == 'get-url':
                return subprocess.CompletedProcess(args, int(self.origin is None),
                                                   (self.origin or '').encode(), b'')
            self.origin = args[4]
        elif operation == 'fetch' and self.fetch_results:
            outcome = self.fetch_results.pop(0)
            if outcome is not None:
                raise outcome
        return subprocess.CompletedProcess(args, 0, b'', b'')

    def commands(self, name):
        return [call for call in self.run.call_args_list
                if ('fetch' if call.args[0][1] == '-c' else call.args[0][1]) == name]

    def assert_preparation_once(self):
        self.assertEqual(len(self.commands('init')), 1)
        self.assertEqual([call.args[0][2] for call in self.commands('remote')], ['get-url','add'])

    def test_fetch_transient_failure_then_success(self):
        self.fetch_results = [subprocess.CalledProcessError(128, 'git fetch'), None]
        hosted.data_checkout()
        fetches = self.commands('fetch')
        self.assertEqual(len(fetches), 2)
        self.assertEqual(fetches[0], fetches[1])
        self.assertEqual(fetches[0].args[0][-4:],
                         ['--quiet','--no-tags','origin','refs/heads/synthetic-branch'])
        self.assert_preparation_once()
        self.sleep.assert_called_once_with(1)
        self.assertEqual(len(self.commands('checkout')), 1)
        self.load.assert_called_once_with(production=True)
        self.assertEqual(self.workflow.call_count, len(control.KINDS))

    def test_fetch_failing_three_times_raises_last_failure(self):
        errors = [subprocess.CalledProcessError(128, 'git fetch') for _ in range(3)]
        self.fetch_results = errors.copy()
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            hosted.data_checkout()
        self.assertIs(raised.exception, errors[-1])
        self.assertEqual(len(self.commands('fetch')), 3)
        self.assertEqual([call.args for call in self.sleep.call_args_list], [(1,),(2,)])
        self.assert_preparation_once()
        self.assertEqual(self.commands('checkout'), [])
        self.assertEqual(self.commands('config'), [])
        self.load.assert_not_called()

    def test_first_fetch_success_has_no_backoff(self):
        hosted.data_checkout()
        self.assertEqual(len(self.commands('fetch')), 1)
        self.sleep.assert_not_called()
        self.assert_preparation_once()

    def test_fetch_timeout_then_success(self):
        self.fetch_results = [subprocess.TimeoutExpired('git fetch', 30), None]
        hosted.data_checkout()
        self.assertEqual(len(self.commands('fetch')), 2)
        self.sleep.assert_called_once_with(1)
        self.assert_preparation_once()

    def test_checkout_can_resume_after_exhausted_fetch(self):
        self.fetch_results = [subprocess.CalledProcessError(128, 'git fetch') for _ in range(3)]
        with self.assertRaises(subprocess.CalledProcessError):
            hosted.data_checkout()
        self.run.reset_mock()
        self.sleep.reset_mock()
        hosted.data_checkout()
        self.assertEqual(self.commands('init'), [])
        self.assertEqual([call.args[0][2] for call in self.commands('remote')], ['get-url'])
        self.assertEqual(len(self.commands('fetch')), 1)
        self.sleep.assert_not_called()

    def test_existing_origin_is_updated_to_configured_repository(self):
        self.root.mkdir()
        (self.root / '.git').mkdir()
        self.origin = 'https://github.com/example/old-data.git'
        hosted.data_checkout()
        self.assertEqual(self.origin, 'https://github.com/example/private-data.git')
        self.assertEqual(self.commands('init'), [])
        self.assertEqual([call.args[0][2] for call in self.commands('remote')], ['get-url','set-url'])

    def test_side_effect_failures_are_not_retried(self):
        for operation in ('init','checkout','config'):
            with self.subTest(operation=operation):
                if self.root.exists():
                    if (self.root / '.git').exists():
                        (self.root / '.git').rmdir()
                    self.root.rmdir()
                self.origin = None
                self.run.reset_mock()
                self.command_errors = {operation:subprocess.CalledProcessError(1, 'git '+operation)}
                with self.assertRaises(subprocess.CalledProcessError):
                    hosted.data_checkout()
                self.assertEqual(len(self.commands(operation)), 1)
        self.sleep.assert_not_called()

    def test_private_guard_failure_prevents_checkout_side_effects(self):
        self.releases.require_private.side_effect = RuntimeError('unavailable private lookup')
        with self.assertRaises(RuntimeError):
            hosted.data_checkout()
        self.run.assert_not_called()
        self.assertFalse(self.root.exists())

    def test_remote_add_failure_is_not_retried(self):
        self.command_errors = {'remote add':subprocess.CalledProcessError(1, 'git remote add')}
        with self.assertRaises(subprocess.CalledProcessError):
            hosted.data_checkout()
        self.assert_preparation_once()
        self.assertEqual(self.commands('fetch'), [])
        self.sleep.assert_not_called()


if __name__ == '__main__':
    unittest.main()
