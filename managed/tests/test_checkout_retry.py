"""Checkout retries use a synthetic git transport and never access the network."""
from contextlib import redirect_stderr
import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from managed import control, data_writes, hosted, maintenance, run_log
from managed.tests.fixture_clock import patch_sleep


class CheckoutRetryTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(directory) / 'private-data'
        self.origin = None
        self.fetch_results = []
        self.fetch_seconds = []
        self.checkout_seconds = 0
        self.command_errors = {}
        self.enterContext(patch.object(hosted, 'DATA_ROOT', self.root))
        self.enterContext(patch.object(hosted, 'DATA_REPO', 'example/private-data'))
        self.enterContext(patch.object(hosted, 'DATA_BRANCH', 'synthetic-branch'))
        self.enterContext(patch.dict(os.environ, {'GH_TOKEN':'synthetic-token'}))
        self.enterContext(patch.object(hosted, 'register_secret'))
        self.releases = self.enterContext(patch.object(control, 'Releases')).return_value
        self.load = self.enterContext(patch.object(hosted, 'load_config'))
        self.workflow = self.enterContext(patch.object(control, 'workflow'))
        self.now = 0
        clock = self.enterContext(patch_sleep('managed.hosted.time'))
        clock.monotonic = lambda: self.now
        self.enterContext(patch.object(run_log, 'time', clock))
        self.sleep = clock.sleep
        self.sleep.side_effect = self.advance
        self.run = self.enterContext(patch.object(hosted.recording, 'run', side_effect=self.git))

    def advance(self, seconds):
        self.now += seconds

    def public_checkout(self, expected=0):
        public = io.StringIO()
        # Spend the entire allowance actually made available to log retention.
        with patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1'}), \
                patch.object(run_log, '_upload') as upload, redirect_stderr(public):
            upload.side_effect = lambda path, tick: self.advance(control.artifact_io_timeout())
            self.assertEqual(hosted.main('checkout'), expected)
        self.upload = upload
        return public.getvalue().splitlines()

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
                self.advance(kwargs['timeout'])
                raise subprocess.TimeoutExpired('git fetch', kwargs['timeout'])
            if self.fetch_seconds:
                self.advance(self.fetch_seconds.pop(0))
            if outcome is not None:
                raise outcome
        elif operation == 'checkout':
            self.advance(self.checkout_seconds)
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
        self.fetch_seconds = [41.2]
        lines = self.public_checkout()
        self.assertEqual(lines[:2], ['checkout-fetch attempt=1 TimeoutExpired 300.0s',
                                     'checkout-fetch attempt=2 ok 41.2s'])
        self.assertEqual(lines[2:], ['checkout complete 402.200s'])
        first, retry = self.commands('fetch')
        self.assertEqual(first.args, retry.args)
        self.assertEqual(first.kwargs['timeout'], 300)
        self.assertEqual(retry.kwargs['timeout'], 147)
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
        self.releases.require_private.side_effect = lambda: self.advance(30)
        with self.assertRaises(subprocess.TimeoutExpired) as raised:
            hosted.data_checkout()
        self.assertEqual(raised.exception.timeout, 117)
        limits = [call.kwargs['timeout'] for call in self.commands('fetch')]
        delays = [call.args[0] for call in self.sleep.call_args_list]
        self.assertEqual(limits, [300, 117])
        self.assertEqual(delays, [1])
        self.assertEqual(30 + sum(limits) + sum(delays) + hosted.TERMINATION_GRACE_SECONDS, 450)
        self.assert_preparation_once()
        self.assertEqual(self.commands('checkout'), [])
        self.assertEqual(self.commands('config'), [])
        self.load.assert_not_called()
        self.workflow.assert_not_called()

    def test_delivery_budget_includes_private_check_checkout_and_retained_log(self):
        def private_check():
            self.assertEqual(control.artifact_io_timeout(), 30)
            self.advance(30)

        self.releases.require_private.side_effect = private_check
        self.fetch_results = [None]
        self.fetch_seconds = [300]
        self.checkout_seconds = 60
        lines = self.public_checkout()
        self.assertEqual(self.commands('checkout')[0].kwargs['timeout'], 60)
        self.assertEqual(self.now, 30 + 300 + 60 + 60)
        self.assertEqual(self.now, 15 * 60 / 2)
        self.assertEqual(lines[-1], 'checkout complete 450.000s')

    def test_coordinator_caps_each_attempt_checkout_and_upload_after_two_slow_transfers(self):
        self.releases.require_private.side_effect = lambda: self.advance(10)
        error = subprocess.CalledProcessError(128, 'private-command', stderr=b'private-data')
        self.fetch_results = [error, error, None]
        self.fetch_seconds = [36, 36, 40]
        self.checkout_seconds = 10
        with patch.dict(os.environ, {'OUTREACH_CHECKOUT_BUDGET_SECONDS': '150'}):
            lines = self.public_checkout()
        self.assertEqual([call.kwargs['timeout'] for call in self.commands('fetch')], [138, 101, 63])
        self.assertEqual(self.commands('checkout')[0].kwargs['timeout'], 23)
        self.assertEqual(self.commands('config')[0].kwargs['timeout'], 15)
        self.assertEqual(lines, ['checkout-fetch attempt=1 CalledProcessError 36.0s',
                                 'checkout-fetch attempt=2 CalledProcessError 36.0s',
                                 'checkout-fetch attempt=3 ok 40.0s',
                                 'checkout complete 150.000s'])

    def test_coordinator_cannot_retry_after_first_timeout(self):
        self.fetch_results = ['timeout', None]
        with patch.dict(os.environ, {'OUTREACH_CHECKOUT_BUDGET_SECONDS': '150'}), \
                self.assertRaises(subprocess.TimeoutExpired) as raised:
            hosted.data_checkout()
        self.assertEqual(raised.exception.timeout, 148)
        self.assertEqual(len(self.commands('fetch')), 1)
        self.sleep.assert_not_called()

    def test_retry_needs_a_full_low_speed_window_after_backoff_and_grace(self):
        error = subprocess.CalledProcessError(128, 'git fetch')
        self.fetch_results = [error, None]
        self.fetch_seconds = [117.1]  # 29.9 seconds left after 1s backoff and 2s grace.
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            hosted.data_checkout(deadline=150)
        self.assertIs(raised.exception, error)
        self.sleep.assert_not_called()
        self.assertEqual(len(self.commands('fetch')), 1)
        self.assertEqual(self.commands('checkout'), [])

    def test_retry_can_use_exactly_one_low_speed_window(self):
        self.fetch_results = [subprocess.CalledProcessError(128, 'git fetch'), None]
        self.fetch_seconds = [117]
        hosted.data_checkout(deadline=150)
        self.sleep.assert_called_once_with(1)
        self.assertEqual([call.kwargs['timeout'] for call in self.commands('fetch')], [148, 30])

    def test_overslept_backoff_cannot_start_a_short_retry(self):
        self.fetch_results = [subprocess.CalledProcessError(128, 'git fetch'), None]
        self.fetch_seconds = [117]
        self.sleep.side_effect = lambda seconds: self.advance(seconds + 1)
        with self.assertRaises(TimeoutError):
            hosted.data_checkout(deadline=150)
        self.sleep.assert_called_once_with(1)
        self.assertEqual(len(self.commands('fetch')), 1)
        self.assertEqual(self.commands('checkout'), [])

    def test_coordinator_rechecks_deadline_after_an_overslept_backoff(self):
        self.sleep.side_effect = lambda seconds: self.advance(150)
        self.fetch_results = [subprocess.CalledProcessError(128, 'git fetch'), None]
        with patch.dict(os.environ, {'OUTREACH_CHECKOUT_BUDGET_SECONDS': '150'}), \
                self.assertRaises(TimeoutError):
            hosted.data_checkout()
        self.assertEqual(len(self.commands('fetch')), 1)
        self.assertEqual(self.commands('checkout'), [])

    def test_expired_checkout_skips_git_but_can_upload_the_failure(self):
        with patch.dict(os.environ, {'OUTREACH_CHECKOUT_BUDGET_SECONDS': '0'}):
            lines = self.public_checkout(expected=1)
        self.releases.require_private.assert_not_called()
        self.run.assert_not_called()
        self.upload.assert_called_once()
        self.assertRegex(lines[0], r'^TimeoutError incident-[a-f0-9]{12}$')
        self.assertEqual(lines[1:], ['checkout failed 60.000s'])

    def test_fetch_timeout_and_grace_leave_a_bounded_private_log_upload(self):
        diagnostic = b'fatal: synthetic fetch error at example.invalid\n'
        retained = []

        def stalled_fetch(*args, timeout, **kwargs):
            os.write(2, diagnostic)
            self.advance(timeout + hosted.TERMINATION_GRACE_SECONDS)
            raise subprocess.TimeoutExpired('git fetch', timeout)

        def retain(path):
            retained.append((path.read_bytes(), control.artifact_io_timeout()))

        self.releases.ensure.side_effect = lambda: self.advance(5)
        self.releases.upload_retained.side_effect = retain
        public = io.StringIO()
        with patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1', 'OUTREACH_CHECKOUT_BUDGET_SECONDS': '150'}), \
                patch.object(data_writes, 'network_git', side_effect=stalled_fetch) as fetch, \
                redirect_stderr(public):
            self.assertEqual(hosted.main('checkout'), 1)
        fetch.assert_called_once()
        self.assertEqual(fetch.call_args.kwargs['timeout'], 148)
        self.assertEqual(self.releases.require_private.call_count, 2)
        (log, remaining), = retained
        self.assertEqual(remaining, 55)  # Release preparation used 5 of the new 60 seconds.
        self.assertIsNone(control.artifact_io_timeout())
        self.assertIn(diagnostic, log)
        self.assertNotIn('example.invalid', public.getvalue())
        self.assertRegex(public.getvalue(), r'^checkout-fetch attempt=1 TimeoutExpired 150\.0s\n'
                                            r'TimeoutExpired incident-[a-f0-9]{12}\ncheckout failed 155\.000s\n$')

    def test_success_at_deadline_does_not_start_a_fresh_log_budget(self):
        self.load.side_effect = lambda **kwargs: self.advance(150)
        with patch.dict(os.environ, {'OUTREACH_CHECKOUT_BUDGET_SECONDS': '150'}):
            lines = self.public_checkout()
        self.upload.assert_not_called()
        self.assertRegex(lines[-2], r'^log-upload timeout incident-[a-f0-9]{12}$')
        self.assertEqual(lines[-1], 'checkout complete 150.000s')

    def test_invalid_checkout_budget_fails_before_private_lookup(self):
        for value in ('bad', 'nan', 'inf', '-1'):
            with self.subTest(value=value), patch.dict(os.environ, {'OUTREACH_CHECKOUT_BUDGET_SECONDS': value}):
                with self.assertRaises(ValueError):
                    hosted.data_checkout()
        self.releases.require_private.assert_not_called()
        self.run.assert_not_called()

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

    def test_coverage_propagates_uncertain_push_without_fetch_reset_or_retry(self):
        timeout = subprocess.TimeoutExpired('git push', 60)

        def time_out_push(args, **kwargs):
            if 'push' in args:
                raise timeout
            return subprocess.CompletedProcess(args, 0)

        self.run.side_effect = time_out_push
        with patch.object(maintenance, 'upstream'), patch.object(maintenance, 'check'), \
                patch.object(data_writes, 'commit_paths', return_value=True) as commit, \
                patch('builtins.print'), self.assertRaises(subprocess.TimeoutExpired) as raised:
            hosted.coverage()
        self.assertIs(raised.exception, timeout)
        commit.assert_called_once()
        self.assertEqual(self.run.call_count, 4)
        self.assertIn('push', self.run.call_args.args[0])
        self.assertFalse(self.run.call_args.kwargs['check'])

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
