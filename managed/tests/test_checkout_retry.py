"""Checkout retries use a synthetic git transport and never access the network."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from managed import control, data_writes, hosted, maintenance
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
            if outcome == 'timeout':
                # A stalled fetch can only time out if the caller supplied a limit.
                raise subprocess.TimeoutExpired('git fetch', kwargs['timeout'])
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
        self.fetch_results = ['timeout', None]
        hosted.data_checkout()
        first, retry = self.commands('fetch')
        self.assertEqual(first, retry)
        self.assertEqual(first.kwargs['timeout'], 120)
        self.assertTrue(first.kwargs['kill_group'])
        self.assertIn('http.lowSpeedLimit=1', first.args[0])
        self.assertIn('http.lowSpeedTime=30', first.args[0])
        self.sleep.assert_called_once_with(1)
        self.assert_preparation_once()
        checkout, = self.commands('checkout')
        self.assertEqual(checkout.kwargs['timeout'], 60)
        self.assertTrue(checkout.kwargs['kill_group'])
        self.load.assert_called_once_with(production=True)

    def test_repeated_fetch_timeouts_raise_within_delivery_budget(self):
        self.fetch_results = ['timeout'] * 3
        with self.assertRaises(subprocess.TimeoutExpired) as raised:
            hosted.data_checkout()
        self.assertEqual(raised.exception.timeout, 120)
        limits = [call.kwargs['timeout'] for call in self.commands('fetch')]
        delays = [call.args[0] for call in self.sleep.call_args_list]
        self.assertEqual(limits, [120, 120, 120])
        self.assertEqual(delays, [1, 2])
        # Leave at least half of the 15-minute worker window for setup and delivery.
        self.assertLess(sum(limits) + sum(delays) + 60, 15 * 60 / 2)
        self.assert_preparation_once()
        self.assertEqual(self.commands('checkout'), [])
        self.assertEqual(self.commands('config'), [])
        self.load.assert_not_called()
        self.workflow.assert_not_called()

    def test_checkout_timeout_does_not_retry_fetch_or_configure_credentials(self):
        self.command_errors['checkout'] = subprocess.TimeoutExpired('git checkout', 60)
        with self.assertRaises(subprocess.TimeoutExpired):
            hosted.data_checkout()
        self.assertEqual(len(self.commands('fetch')), 1)
        self.assertEqual(len(self.commands('checkout')), 1)
        self.assertEqual(self.commands('config'), [])
        self.sleep.assert_not_called()
        self.load.assert_not_called()

    def test_coverage_clone_lazy_checkout_and_publication_retries_are_bounded(self):
        def reject_push(args, **kwargs):
            return subprocess.CompletedProcess(args, int('push' in args))

        self.run.side_effect = reject_push
        with patch.object(maintenance, 'upstream'), patch.object(maintenance, 'check'), \
                patch.object(data_writes, 'commit_paths', return_value=True), patch('builtins.print'):
            self.assertEqual(hosted.coverage(), 1)
        operations = ['clone', 'sparse-checkout', 'checkout', 'push', 'fetch', 'push', 'fetch', 'push']
        commands = [call for call in self.run.call_args_list if 'reset' not in call.args[0]]
        self.assertEqual(len(commands), len(operations))
        for operation, command in zip(operations, commands):
            self.assertIn(operation, command.args[0])
            self.assertEqual(command.kwargs['timeout'], 60)
            self.assertTrue(command.kwargs['kill_group'])
            self.assertEqual(command.kwargs['check'], operation != 'push')

    def test_push_timeout_is_not_retried_as_a_rejection(self):
        self.run.side_effect = subprocess.TimeoutExpired('git push', 60)
        with self.assertRaises(subprocess.TimeoutExpired):
            data_writes.push(self.root, check=False)
        self.run.assert_called_once()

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
        def unavailable():
            self.assertTrue(0 < control.artifact_io_timeout() <= 30)
            raise RuntimeError('unavailable private lookup')

        self.releases.require_private.side_effect = unavailable
        with self.assertRaises(RuntimeError):
            hosted.data_checkout()
        self.assertIsNone(control.artifact_io_timeout())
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
