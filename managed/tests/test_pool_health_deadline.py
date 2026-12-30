"""Offline pool health against a monotonic clock and a synthetic Release."""
from contextlib import redirect_stderr
import hashlib
import io
import json
import signal
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.error import URLError

from managed import control, run_log, sandbox_lifecycle
from managed.cma import CMA, CMARequestError
from managed.queue import canonical
from managed.sandbox_pool import SandboxPool
from managed.tests.fixture_clock import patch_sleep
from managed.tick import Tick, artifact_io_timeout
from test_cma_journal import Remote as JournalRemote
from test_sandbox_pool import PoolCMA
from test_tasks import Releases
from test_tick_budget import Clock


class HealthDeadlineTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.remote = Releases()
        self.ledger = self.open()
        self.cma = PoolCMA()
        self.config = {'max_sandboxes': 10, 'agents_per_sandbox': 6}
        self.public = []
        token = run_log.OUTPUT.set(self.public.append)
        self.addCleanup(run_log.OUTPUT.reset, token)
        self.enterContext(redirect_stderr(io.StringIO()))

    def open(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        ledger = control.Ledger(self.remote, folder, clock=self.clock)
        ledger.tasks.clock = lambda: 1000
        self.addCleanup(ledger.tasks.close)
        return ledger

    def seed(self, key, entries):
        self.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                     (key, canonical(entries)))

    def pool(self, seconds):
        self.tick = Tick(seconds, self.clock)
        self.tick.bind(self.ledger)
        return SandboxPool(self.ledger, self.config)

    def test_status_hang_defers_untouched_entries_and_restores_priority(self):
        entries = [{'sandbox_id': f'sbx_private_{i}', 'state': 'paused', 'agents_placed': 0}
                   for i in range(3)]
        self.seed('sandbox_pool', entries)
        pool = self.pool(12)
        self.tick.reserve('delivery', 3)
        calls = []
        def request(path):
            timeout = artifact_io_timeout(30)
            calls.append((path, timeout))
            if len(calls) == 1:
                self.clock.advance(1)
                return {'status': 'active'}
            self.clock.advance(timeout)
            raise URLError(TimeoutError('private provider response'))
        self.cma.request = request
        with self.tick.phase('pool-health'):
            pool.health(self.cma)
        self.assertEqual(self.clock(), self.tick.started + 9)
        self.assertEqual([t for _, t in calls], [9, 8])
        self.assertEqual(pool.available, {'sbx_private_0'})
        self.assertEqual(pool.read('sandbox_pool')[1:], entries[1:])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_private_1', 'sbx_private_2'])
        self.assertEqual(self.public.count('pool-health-deferred 2 max_streak=1'), 1)
        slow = [line for line in self.public if line.startswith('pool-health-slow ')]
        self.assertEqual(len(slow), 1)
        self.assertIn('8.000s', slow[0])
        self.assertNotIn('private', str(self.public))
        self.assertIsNone(artifact_io_timeout())
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.ledger = self.open()
        pool = self.pool(40)
        retried = []
        self.cma.request = lambda path: retried.append(path.split('/')[-1]) or {'status': 'active'}
        pool.health(self.cma)
        self.assertEqual(retried, ['sbx_private_1', 'sbx_private_2', 'sbx_private_0'])
        self.assertEqual(self.tick.pending['pool-health'], [])

    def test_inventory_timeout_does_not_consume_attempt_or_mark_clean(self):
        entry = {'sandbox_id': 'sbx_cleanup', 'state': 'failed', 'agents_placed': 1,
                 'cleanup_intent': {'key': 'original'},
                 'cleanup': {'sandbox_delete_attempts': 1, 'sandbox_retired': False},
                 'cleanup_checked_at': 42}
        self.seed('sandbox_pool_cleanup', [entry])
        pool = self.pool(8)
        timeouts = []
        def request(path, method='GET', *args):
            self.assertEqual(method, 'GET')
            timeout = artifact_io_timeout(35)
            timeouts.append(timeout)
            if 'cursor=' in path:
                self.clock.advance(timeout)
                raise subprocess.TimeoutExpired('synthetic', timeout)
            self.clock.advance(1)
            if 'agents?' in path:
                return {'items': [], 'next': 'synthetic'}
            return {'status': 'failed'}
        self.cma.request = request
        pool.health(self.cma)
        self.assertEqual(timeouts, [8, 7, 6, 5])
        self.assertEqual(self.clock(), self.tick.deadline)
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(pool.read('sandbox_pool_cleanup'), [entry])
        self.assertFalse(pool.read('sandbox_retired_sbx_cleanup'))
        self.assertFalse(pool.errors)
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_cleanup'])
        self.assertIn('pool-health-deferred 1 max_streak=1', self.public)

    def test_single_call_and_all_pages_have_separate_caps(self):
        entry = {'sandbox_id': 'sbx_pages', 'state': 'failed', 'agents_placed': 1}
        self.seed('sandbox_pool_cleanup', [entry])
        pool = self.pool(120)
        timeouts = []
        def page(path):
            timeouts.append(artifact_io_timeout(35))
            self.clock.advance(11 if len(timeouts) <= 5 else timeouts[-1])
            if 'agents?' in path:
                return {'items': [], 'next': 'synthetic'}
            return {'status': 'failed'}
        self.cma.request = page
        pool.health(self.cma)
        self.assertEqual(timeouts, [15] * 5 + [5])
        self.assertEqual(self.clock() - self.tick.started, 60)
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_pages'])
        self.assertEqual(sum('pool-health-slow ' in line for line in self.public), 1)
        self.assertIn('cma=60.000s', str(self.public))

    def test_too_little_time_for_a_call_or_debounced_save(self):
        entries = [{'sandbox_id': f'sbx_{i}', 'state': 'active', 'agents_placed': 0}
                   for i in range(3)]
        self.seed('sandbox_pool', entries)
        pool = self.pool(0.49)
        with patch.object(self.ledger, 'save') as save:
            pool.health(self.cma)
        save.assert_not_called()
        self.assertFalse(self.cma.calls)
        self.assertEqual(pool.read('sandbox_pool'), entries)
        self.assertIn('pool-health-deferred 3 max_streak=1', self.public)

    def test_local_work_refreshes_idle_grace_on_timeout_and_skipped_unit(self):
        ids = ['sbx_timeout', 'sbx_skipped']
        entries = [{'sandbox_id': sid, 'state': 'active', 'agents_placed': 1, 'idle_since': 0}
                   for sid in ids]
        legacy = {'sandbox_id': 'sbx_empty', 'state': 'active', 'agents_placed': 0}
        self.seed('sandbox_pool', entries + [legacy])
        rows = [{'id': sid, 'state': 'running', 'kind': 'research',
                 'data': {'sandbox_id': sid, 'agent_id': 'agt_' + sid}} for sid in ids]
        pool = self.pool(2)
        def late(path):
            self.clock.advance(2)
            return {'status': 'retired'}
        with patch.object(self.cma, 'request', side_effect=late) as read:
            pool.health(self.cma, rows=rows)
        read.assert_called_once_with('/api/v1/sandboxes/sbx_timeout')
        self.assertEqual(self.tick.pending['pool-health'], ids + ['sbx_empty'])
        self.assertFalse(pool.available or pool.observed)
        self.assertEqual(pool.read('sandbox_pool'), [{**e, 'idle_since': 1000} for e in entries] + [legacy])
        # A later placement can also refresh a deferred entry before its task finishes.
        self.ledger.tasks.clock = lambda: 1010
        pool.observe_live(rows)
        self.assertEqual(pool.read('sandbox_pool'), [{**e, 'idle_since': 1010} for e in entries] + [legacy])
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.ledger = self.open()
        self.ledger.tasks.clock = lambda: 1510
        pool = self.pool(30)
        pool.health(self.cma, rows=[])
        pool.idle(self.cma, rows=[])
        self.assertEqual([e['idle_since'] for e in pool.entries], [1010, 1010, 1510])
        self.assertEqual(pool.available, set(ids + ['sbx_empty']))
        self.assertFalse(pool.failed)
        self.assertTrue(all(method == 'GET' for _, method, _ in self.cma.calls))

    def test_configured_call_cap_still_yields_to_the_remaining_window(self):
        self.config['health_call_seconds'] = 4
        self.seed('sandbox_pool', [{'sandbox_id': sid, 'state': 'active'}
                                   for sid in ('sbx_first', 'sbx_last')])
        limits = []
        def late(path):
            limits.append(artifact_io_timeout(30))
            self.clock.advance(limits[-1])
            return {'status': 'retired'}
        self.cma.request = late
        pool = self.pool(6)
        pool.health(self.cma)
        self.assertEqual(limits, [4, 2])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_first', 'sbx_last'])
        self.assertEqual(len(pool.entries), 2)

    def test_invalid_call_caps_fail_configuration_before_health_io(self):
        from fixture_config import test_config
        from managed.maintenance import check_config
        config = test_config()
        for bad in (0, -1, True, None, '5', 1.5):
            config['sandbox_pool']['health_call_seconds'] = bad
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, 'health_call_seconds'):
                check_config(config)
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, 'health_call_seconds'):
                SandboxPool(self.ledger, config['sandbox_pool'], config['kinds'])
        self.assertFalse(self.cma.calls)

    def test_slow_pool_transition_only_logs_a_hash(self):
        sid = 'sbx_private_pause'
        self.seed('sandbox_pool', [{'sandbox_id': sid, 'state': 'active'}])
        pool = self.pool(60)
        pool.health(self.cma)
        self.cma.before_lifecycle = lambda *args: self.clock.advance(21)
        with redirect_stderr(io.StringIO()) as log:
            pool.transition(self.cma, pool.entries[0], 'pause')
        digest = hashlib.sha256(sid.encode()).hexdigest()[:10]
        self.assertIn(f'tick-slow sandbox={digest} pause 21.000s', log.getvalue())
        self.assertNotIn(sid, log.getvalue())

    def test_deferred_pause_shares_health_priority_without_extending_the_streak(self):
        sid = 'sbx_pause'
        self.seed('sandbox_pool', [{'sandbox_id': sid, 'state': 'active'}])
        pool = self.pool(10)
        pool.health(self.cma)
        self.clock.advance(10)
        pool.transition(self.cma, pool.entries[0], 'pause')
        self.assertEqual(self.tick.pending['pool-health'], [sid])
        self.assertFalse(pool.read('sandbox_pool_health_streaks'))
        self.tick.finish()
        self.cma.statuses[sid] = TimeoutError('synthetic')
        pool = self.pool(10)
        self.assertEqual(self.tick.previous['pool-health'], [sid])
        pool.health(self.cma)
        self.assertEqual(pool.read('sandbox_pool_health_streaks'),
                         {hashlib.sha256(sid.encode()).hexdigest(): 1})

    def test_deferral_streaks_survive_restarts_and_only_clear_their_own_checks(self):
        ids = ['sbx_private_slow', 'sbx_private_peer']
        hashes = [hashlib.sha256(sid.encode()).hexdigest() for sid in ids]
        existing = [{'sandbox_id': ids[0], 'check': {'kind': kind}} for kind in
                    ('cma-sandbox-cleanup', 'cma-sandbox-replacement')]
        self.seed('sandbox_pool', [{'sandbox_id': sid, 'state': 'active'} for sid in ids])
        self.seed('sandbox_pool_operator_checks', existing)
        self.cma.statuses = {sid: TimeoutError('synthetic') for sid in ids}
        for n in range(1, 8):
            if n == 3:
                del self.cma.statuses[ids[1]]
            if n == 6:
                self.cma.statuses[ids[1]] = TimeoutError('synthetic')
            pool = self.pool(30)
            pool.health(self.cma)
            peer = n if n < 3 else max(0, n - 5)
            expected = {hashes[0]: n}
            if peer:
                expected[hashes[1]] = peer
            self.assertEqual(pool.read('sandbox_pool_health_streaks'), expected)
            self.assertEqual(self.public.count(f'pool-health-deferred {len(expected)} max_streak={n}'), 1)
            checks = pool.read('sandbox_pool_operator_checks')
            self.assertEqual(checks[:2], existing)
            self.assertEqual(len(checks), 2 + int(n >= 6))
            if n >= 6:
                self.assertEqual(checks[2]['sandbox_hash'], hashes[0][:10])
                self.assertEqual(checks[2]['check']['kind'], 'cma-sandbox-health')
                self.assertEqual(checks[2]['check']['streak'], n)
                self.assertNotIn('private', str(checks[2]))
            self.tick.finish()
            self.ledger.save(force=True, final=True)
            self.ledger = self.open()
        self.cma.statuses.clear()
        pool = self.pool(30)
        pool.health(self.cma)
        self.assertFalse(pool.read('sandbox_pool_health_streaks'))
        self.assertEqual(pool.read('sandbox_pool_operator_checks'), existing)
        self.assertNotIn('private', str(self.public))

    def test_nine_slow_gets_leave_the_reserved_stage_time_and_no_duplicate_logs(self):
        entries = [{'sandbox_id': f'sbx_synthetic{i}', 'state': 'active', 'agents_placed': 0}
                   for i in range(9)]
        self.seed('sandbox_pool', entries)
        pool = self.pool(120)
        self.tick.reserve('delivery', 20)
        timeouts = []
        def hang(path):
            timeouts.append(artifact_io_timeout(35))
            self.clock.advance(timeouts[-1])
            return {'status': 'retired'}  # A late success is unusable too.
        self.cma.request = hang
        pool.health(self.cma)
        self.assertEqual(timeouts, [15] * 6 + [10])
        self.assertEqual(self.clock(), self.tick.deadline - 20)
        self.assertEqual(pool.entries, entries)
        self.assertEqual(self.tick.pending['pool-health'], [e['sandbox_id'] for e in entries])
        slow = [line for line in self.public if line.startswith('pool-health-slow ')]
        self.assertEqual(len(slow), 7)
        self.assertEqual(len(set(slow)), 7)
        self.assertEqual(self.public.count('pool-health-deferred 9 max_streak=1'), 1)
        self.assertNotIn('sbx_synthetic', str(self.public))
        self.tick.current = 'delivery'
        self.assertTrue(self.tick.allow('delivery', 'still-reserved'))

    @unittest.skipUnless(hasattr(signal, 'setitimer'), 'POSIX coordinator')
    def test_hung_http_body_is_stopped_even_without_socket_activity(self):
        entry = {'sandbox_id': 'sbx_http', 'state': 'active', 'agents_placed': 0}
        self.seed('sandbox_pool', [entry])
        pool = SandboxPool(self.ledger, self.config)
        cma = CMA('https://example.invalid', token='synthetic')
        alarm = signal.getsignal(signal.SIGALRM)
        def stalled():
            time.sleep(5)
            return b'{"status":"retired"}'
        with patch('managed.cma.recording.open') as opened:
            opened.return_value.__enter__.return_value.read.side_effect = stalled
            tick = Tick(0.8)
            tick.bind(self.ledger)
            pool.health(cma)
        self.assertLess(time.monotonic() - tick.started, 2)
        self.assertTrue(0 < opened.call_args.kwargs['timeout'] <= 0.8)
        self.assertEqual(signal.getsignal(signal.SIGALRM), alarm)
        self.assertEqual(pool.entries, [entry])
        self.assertEqual(tick.pending['pool-health'], ['sbx_http'])

    def test_proxy_timeout_is_capped_and_other_sandboxes_still_make_progress(self):
        entries = [{'sandbox_id': f'sbx_{i}', 'state': 'paused', 'agents_placed': 0}
                   for i in range(2)]
        self.seed('sandbox_pool', entries)
        old_error = {'sandbox_id': 'sbx_0', 'error': 'private previous error'}
        self.seed('sandbox_pool_errors', [old_error])
        pool = self.pool(23)
        cma = CMA('https://example.invalid')
        cma.token = None
        def proxy(args, timeout, **kwargs):
            if 'sbx_0' in args[4]:
                self.clock.advance(timeout)
                raise subprocess.TimeoutExpired('synthetic', timeout)
            return subprocess.CompletedProcess([], 0, '{"status":"active"}', '')
        with patch('managed.cma.recording.run', side_effect=proxy) as run:
            pool.health(cma)
        self.assertEqual([c.kwargs['timeout'] for c in run.call_args_list], [15, 8])
        self.assertEqual(pool.available, {'sbx_1'})
        self.assertEqual(pool.errors, [old_error])
        self.assertEqual(pool.entries[0], entries[0])
        self.assertNotIn('private', str(self.public))

    def test_proxy_reports_its_own_timeout_without_a_subprocess_exception(self):
        entry = {'sandbox_id': 'sbx_proxy', 'state': 'paused', 'agents_placed': 0}
        self.seed('sandbox_pool', [entry])
        pool = self.pool(16)
        cma = CMA('https://example.invalid')
        cma.token = None
        result = subprocess.CompletedProcess([], 1, '', 'synthetic private request timed out')
        with patch('managed.cma.recording.run', return_value=result):
            pool.health(cma)
        self.assertEqual(pool.entries, [entry])
        self.assertFalse(pool.errors)
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_proxy'])
        self.assertNotIn('private', str(self.public))

    def test_memory_probe_does_not_escape_or_repeat_after_the_cutoff(self):
        self.config['memory_admission'] = {}
        entry = {'sandbox_id': 'sbx_memory', 'state': 'paused', 'agents_placed': 1}
        saved = {'sbx_memory': {'telemetry': {'source': 'synthetic'}}}
        row = {'id': 'live', 'state': 'running', 'kind': 'research',
               'data': {'agent_id': 'agt_live', 'sandbox_id': 'sbx_memory'}}
        self.seed('sandbox_pool', [entry])
        self.seed('sandbox_pool_memory', saved)
        pool = self.pool(4)
        calls = []
        def request(path):
            calls.append((path, artifact_io_timeout(30)))
            if path.endswith('/resources'):
                self.clock.advance(calls[-1][1])
                raise TimeoutError('synthetic')
            self.clock.advance(3)
            return {'status': 'active'}
        self.cma.request = request
        pool.health(self.cma, rows=[row])
        pool.idle(self.cma, rows=[row])
        pool.slot(cma=self.cma, rows=[row])
        self.tick.finish()
        self.assertEqual(calls, [('/api/v1/sandboxes/sbx_memory', 4),
                                 ('/api/v1/agents/agt_live/resources', 1)])
        self.assertEqual(pool.entries, [{**entry, 'idle_since': 1000}])
        self.assertFalse(pool.available)
        self.assertEqual(pool.read('sandbox_pool_memory'), saved)
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_memory'])

    def test_timeout_is_never_agent_gone_evidence(self):
        entry = {'sandbox_id': 'sbx_failed', 'state': 'failed', 'agents_placed': 1,
                 'cleanup': {'agent_cleanup': [{'agent_id': 'agt_one', 'delete_outcome': 'accepted'}]}}
        self.seed('sandbox_pool_cleanup', [entry])
        pool = self.pool(40)
        calls = []
        def request(path, method='GET', *args):
            calls.append((path, method))
            if 'agents?' in path:return {'items': []}
            if path.endswith('/agt_one'):raise CMARequestError(504, {'code': 'agent_gone'})
            return {'status': 'failed'}
        self.cma.request = request
        pool.health(self.cma)
        self.assertEqual(calls[-1], ('/api/v1/agents/agt_one', 'GET'))
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_failed'])

    def test_status_timeout_envelope_is_not_a_sandbox_state(self):
        entries = [{'sandbox_id': f'sbx_{code}', 'state': 'paused', 'agents_placed': 1}
                   for code in (408, 504)]
        self.seed('sandbox_pool', entries)
        pool = self.pool(20)
        self.cma.request = lambda path: {'status': int(path[-3:]), 'code': 'sandbox_gone'}
        pool.health(self.cma)
        self.assertEqual(pool.entries, entries)
        self.assertEqual(pool.observed, {})
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_408', 'sbx_504'])

    def test_lost_delete_response_keeps_the_original_barrier_and_observes_retiring(self):
        entry = {'sandbox_id': 'sbx_retire', 'state': 'failed', 'agents_placed': 1,
                 'cleanup_intent': {'key': 'original'}, 'cleanup': {'sandbox_retired': False}}
        self.seed('sandbox_pool_cleanup', [entry])
        self.cma.lose_retire = True
        pool = self.pool(30)
        pool.health(self.cma)
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_retire'])
        self.assertEqual(pool.agent_cleanup_remaining, 0)
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.ledger = self.open()
        pool = self.pool(30)
        pool.health(self.cma)
        self.assertFalse(pool.failed[0]['cleanup']['sandbox_retired'])
        self.cma.statuses['sbx_retire'] = {'status': 'retired'}
        self.pool(30).health(self.cma)
        self.assertEqual(pool.read('sandbox_pool_cleanup'), [])
        self.assertEqual([k for _, method, k in self.cma.calls if method == 'DELETE'],
                         ['original-sandbox-delete'])

    def test_retiring_after_a_refusal_retries_once_then_observes_the_accepted_key(self):
        entry = {'sandbox_id': 'sbx_retry', 'state': 'failed', 'agents_placed': 1,
                 'cleanup_intent': {'key': 'original'},
                 'cleanup': {'sandbox_delete_requested': False, 'sandbox_delete_attempts': 1,
                             'sandbox_delete_error': {'status': 409}}}
        self.seed('sandbox_pool_cleanup', [entry])
        self.cma.statuses['sbx_retry'] = {'status': 'retiring'}
        # A retiring GET followed by a failed inventory is still no evidence
        # that the previously refused DELETE was accepted.
        request = self.cma.request
        def incomplete_inventory(path):
            if 'agents?' in path:
                raise CMARequestError(503, 'synthetic inventory failure')
            return request(path)
        with patch.object(self.cma, 'request', side_effect=incomplete_inventory):
            pool = self.pool(30)
            pool.health(self.cma)
        self.assertEqual(pool.read('sandbox_pool_cleanup')[0]['cleanup'], entry['cleanup'])
        for _ in range(2):
            pool = self.pool(30)
            pool.health(self.cma)
            cleanup = pool.read('sandbox_pool_cleanup')[0]['cleanup']
            self.assertTrue(cleanup['sandbox_delete_requested'])
            self.assertNotIn('sandbox_delete_error', cleanup)
        self.assertEqual([k for _, method, k in self.cma.calls if method == 'DELETE'],
                         ['original-sandbox-delete-retry-1'])

    def test_stuck_retiring_after_a_lost_reply_gets_a_bounded_observation_period(self):
        self.seed('sandbox_pool_cleanup', [{'sandbox_id': 'sbx_wait', 'state': 'failed',
                                           'cleanup_intent': {'key': 'original'}}])
        self.cma.statuses['sbx_wait'] = {'status': 'retiring'}
        for elapsed in (0, 86399, 86400):
            self.ledger.tasks.clock = lambda: 1000 + elapsed
            pool = self.pool(30)
            pool.health(self.cma)
            cleanup = pool.read('sandbox_pool_cleanup')[0]['cleanup']
            self.assertEqual(cleanup['sandbox_delete_started_at'], 1000)
            self.assertEqual(bool(cleanup.get('operator_check')), elapsed == 86400)
            self.assertFalse(cleanup['sandbox_retired'])
        self.assertEqual(pool.read('sandbox_pool_operator_checks')[0]['check']['kind'],
                         'cma-sandbox-cleanup')
        self.assertTrue(all(method == 'GET' for _, method, _ in self.cma.calls))

    def test_unconfirmed_agent_handle_survives_a_later_unit_failure_and_final_save(self):
        entries = [{'sandbox_id': 'sbx_' + name, 'state': 'failed', 'agents_placed': 1,
                    'cleanup_intent': {'key': name}, 'cleanup': {'sandbox_retired': False}}
                   for name in ('one', 'two')]
        self.seed('sandbox_pool_cleanup', entries)
        rows = [{'id': 'one', 'state': 'failed', 'kind': 'research', 'data': {}}]
        pool = self.pool(30)
        def request(path, method='GET', body=None, key=None):
            if 'agents?' in path:
                return {'items': [{'id': 'agt_one', 'name': 'outreach-one', 'status': 'stopped'}]}
            if path.endswith('/agt_one'):
                if method == 'DELETE':
                    raise TimeoutError('lost reply')
                return {'status': 'stopped'}
            return {'status': 'failed'}
        self.cma.request = request
        native = sandbox_lifecycle.native
        def fail_next_window(operation, **values):
            if operation == 'health-window' and self.tick.pending.get('pool-health'):
                raise RuntimeError('second unit failed')
            return native(operation, **values)
        with patch.object(sandbox_lifecycle, 'native', side_effect=fail_next_window), \
                self.assertRaisesRegex(RuntimeError, 'second unit failed'):
            pool.health(self.cma, rows=rows)
        expected = {'agt_one': {'action': 'delete', 'key': 'one-agent-agt_one-delete',
                                'accepted': False}}
        self.assertEqual(pool.read('sandbox_pool_cleanup')[0]['cleanup_intent']['agent_requests'], expected)
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.ledger = self.open()
        restored = self.pool(30)
        self.assertEqual(restored.failed[0]['cleanup_intent']['agent_requests'], expected)
        self.assertEqual(restored.failed[1], entries[1])
        self.assertEqual(self.tick.previous['pool-health'], ['sbx_one'])

    def test_lost_agent_readback_keeps_the_handle_even_when_inventory_omits_it(self):
        entry = {'sandbox_id': 'sbx_sweep', 'state': 'failed', 'agents_placed': 1,
                 'cleanup_intent': {'key': 'original'}, 'cleanup': {'sandbox_retired': False}}
        self.seed('sandbox_pool_cleanup', [entry])
        rows = [{'id': 'one', 'state': 'failed', 'kind': 'research', 'data': {}}]
        calls = []
        def request(path, method='GET', body=None, key=None):
            calls.append((path, method, key))
            if 'agents?' in path:
                return {'items': [] if omitted else [
                    {'id': 'agt_one', 'name': 'outreach-one', 'status': 'stopped'}]}
            if path.endswith('/agt_one'):
                if method == 'DELETE':return {}
                if not omitted and any(m == 'DELETE' for _,m,_ in calls):
                    raise TimeoutError('lost agent readback')
                return {'status': 'stopped'}
            if path.endswith('/workspaces'):return {'items': []}
            return {'status': 'failed'}
        self.cma.request = request
        omitted = False
        pool = self.pool(20)
        pool.health(self.cma, rows=rows)
        self.assertEqual(pool.failed[0]['cleanup'], entry['cleanup'])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_sweep'])
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.ledger = self.open()
        omitted = True
        pool = self.pool(20)
        pool.health(self.cma, rows=rows)
        self.assertEqual(calls[-1][:2], ('/api/v1/agents/agt_one', 'GET'))
        self.assertEqual([k for _, m, k in calls if m != 'GET'], ['original-agent-agt_one-delete'])
        self.assertFalse(pool.failed[0]['cleanup']['sandbox_retired'])
        self.assertEqual(pool.failed[0]['cleanup']['agent_cleanup'][0]['delete_outcome'], 'accepted')

    def test_unconfirmed_agent_delete_rechecks_original_id_and_key(self):
        entry = {'sandbox_id': 'sbx_sweep', 'state': 'failed', 'agents_placed': 1,
                 'cleanup_intent': {'key': 'original'}, 'cleanup': {'sandbox_retired': False}}
        self.seed('sandbox_pool_cleanup', [entry])
        rows = [{'id': 'one', 'state': 'failed', 'kind': 'research', 'data': {}}]
        calls = []
        def request(path, method='GET', body=None, key=None):
            if 'agents?' in path:
                return {'items': [] if calls else [
                    {'id': 'agt_one', 'name': 'outreach-one', 'status': 'stopped'}]}
            if path.endswith('/agt_one'):
                calls.append((method, key))
                if method == 'GET':return {'status': 'stopped'}
                if len(calls) == 2:raise TimeoutError('lost response')
                return {'status': 'deleting'}
            return {'status': 'failed'}
        self.cma.request = request
        pool = self.pool(20)
        pool.health(self.cma, rows=rows)
        self.assertEqual(pool.failed[0]['cleanup'], entry['cleanup'])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_sweep'])
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.ledger = self.open()
        pool = self.pool(20)
        pool.health(self.cma, rows=rows)
        self.assertEqual(calls, [('GET', None), ('DELETE', 'original-agent-agt_one-delete')] * 2)
        self.assertFalse(pool.failed[0]['cleanup']['sandbox_retired'])
        self.assertEqual(pool.failed[0]['cleanup']['agent_cleanup'][0]['delete_outcome'], 'accepted')

    def test_late_retirement_result_is_not_evidence(self):
        entry = {'sandbox_id': 'sbx_cleanup', 'state': 'failed', 'agents_placed': 0,
                 'cleanup_intent': {'key': 'original'}, 'cleanup': {'sandbox_retired': False}}
        self.seed('sandbox_pool_cleanup', [entry])
        pool = self.pool(8)
        def retire(agent, sandbox, key, previous, **kwargs):
            self.assertEqual(key, 'original')
            previous['sandbox_retired'] = True
            self.clock.advance(8)
            return previous
        self.cma.retire_sandbox = retire
        pool.health(self.cma)
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(pool.read('sandbox_pool_cleanup'), [entry])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_cleanup'])

    def test_release_backoff_and_each_attempt_share_one_cutoff(self):
        self.seed('sandbox_pool_cleanup', [{'sandbox_id': 'sbx_failed', 'state': 'failed',
                                           'agents_placed': 0, 'cleanup_intent': {'key': 'original'}}])
        pool = self.pool(6)
        timeouts = []
        def transient(*args, timeout, **kwargs):
            timeouts.append(timeout)
            self.clock.advance(1)
            return subprocess.CompletedProcess([], 1, b'', b'HTTP 503')
        release = control.Releases('synthetic/example')
        def checkpoint(*args, **kwargs):
            release.release()
        with patch('managed.sandbox_pool.cma_journal.checkpoint', side_effect=checkpoint), \
                patch('managed.control.recording.run', side_effect=transient), \
                patch_sleep('managed.control.time', self.clock.advance):
            pool.health(self.cma)
        self.assertEqual(timeouts, [6, 3])
        self.assertEqual(self.clock(), self.tick.deadline)
        self.assertEqual(len(self.cma.calls), 1)
        self.assertNotIn('cleanup_error', pool.failed[0])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_failed'])

    def test_stalled_sandbox_checkpoint_timeout_rolls_back_replacement(self):
        entry = {'sandbox_id': 'sbx_stall', 'state': 'reviving', 'agents_placed': 0,
                 'lifecycle_stall': {'broken': True, 'reason': 'revive', 'retire_allowed': False}}
        self.seed('sandbox_pool', [entry])
        self.seed('sandbox_pool_replacements', [{'sandbox_id': 'sbx_previous'}])
        pool = self.pool(10)
        self.cma.statuses['sbx_stall'] = {'status': 'reviving', 'lifecycle': {'actions': ['retire']}}
        def stalled(*args, **kwargs):
            self.clock.advance(artifact_io_timeout())
            raise TimeoutError('checkpoint offline')
        with patch('managed.sandbox_pool.cma_journal.checkpoint', side_effect=stalled):
            pool.health(self.cma)
        self.assertEqual(pool.read('sandbox_pool'), [entry])
        self.assertEqual(pool.read('sandbox_pool_cleanup'), [])
        self.assertEqual(pool.read('sandbox_pool_replacements'), [{'sandbox_id': 'sbx_previous'}])
        self.assertFalse(pool.available)
        self.assertEqual(len(self.cma.calls), 1)
        self.assertIn('save=10.000s', str(self.public))

    def test_journal_timeout_stops_before_effect_and_final_save_still_compacts(self):
        self.remote = JournalRemote()
        self.ledger = self.open()
        entry = {'sandbox_id': 'sbx_journal', 'state': 'failed', 'agents_placed': 0}
        self.seed('sandbox_pool_cleanup', [entry])
        self.ledger.save(force=True)
        pool = self.pool(20)
        self.remote.fail = 'upload'
        pool.health(self.cma)
        self.assertEqual(len(self.remote.records), 1)
        self.assertEqual(self.remote.full, 1)
        self.assertEqual(self.remote.records[0]['intent']['key'], 'outreach-pool-retire-sbx_journal')
        self.assertEqual(len(self.cma.calls), 1)
        self.assertEqual(pool.failed, [entry])
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.assertEqual(self.remote.full, 2)
        self.ledger = self.open()
        self.assertEqual(self.pool(20).failed, [entry])
        self.assertEqual(self.tick.previous['pool-health'], ['sbx_journal'])

    def test_oversized_journal_upload_timeout_defers_and_preserves_final_snapshot(self):
        self.remote = JournalRemote()
        self.ledger = self.open()
        entries = [{'sandbox_id': f'sbx_large{i}', 'state': 'failed', 'agents_placed': 0}
                   for i in range(2)]
        self.seed('sandbox_pool_cleanup', entries)
        self.ledger.save(force=True)
        self.ledger.tasks.db.execute("INSERT INTO pipeline_state VALUES('big',hex(zeroblob(4194304)))")
        pool = self.pool(12)
        release = control.Releases('synthetic/example')
        calls = []
        def stalled(args, timeout, **kwargs):
            calls.append((args[1], timeout))
            if args[1] == 'api':
                self.clock.advance(2)
                return subprocess.CompletedProcess([], 0, b'{"id":1,"assets":[]}', b'')
            self.clock.advance(timeout)
            raise subprocess.TimeoutExpired('synthetic', timeout)
        with patch.object(self.remote, 'upload', side_effect=release.upload), \
                patch('managed.control.recording.run', side_effect=stalled):
            pool.health(self.cma)
        self.assertTrue(any(s.startswith('snapshot-full-reason oversized') for s in self.public))
        self.assertEqual(calls, [('api', 12), ('release', 10)])
        self.assertIn('save=12.000s', str(self.public))
        self.assertEqual(self.clock(), self.tick.deadline)
        self.assertEqual(len(self.cma.calls), 1)
        self.assertEqual(pool.failed, entries)
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_large0', 'sbx_large1'])
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.assertEqual(self.remote.full, 2)
        self.ledger = self.open()
        self.assertEqual(self.pool(20).failed, entries)
        self.assertEqual(self.ledger.tasks.db.execute(
            "SELECT length(payload) FROM pipeline_state WHERE key='big'").fetchone()[0], 8388608)

    def test_expired_native_receipt_allowance_starts_no_gh_process(self):
        from managed.note_chain import call_native
        # The remaining allowance fits only the helper's shutdown margin.
        # No process can be found on this synthetic, empty path.
        with patch.dict('os.environ', {'PATH': str(self.ledger.folder)}, clear=True):
            result = call_native({'schema': 'outreach.send-journal-io.v1', 'operation': 'cma-checkpoint',
                                  'repository': 'synthetic/example', 'release_id': 1, 'health_seconds': 0.05,
                                  'receipt': {'schema': 'outreach.cma-journal.v2', 'rows': [],
                                              'intent': {'key': 'synthetic'}}},
                                 program='outreach-creation-recovery', kill_group=True)
        self.assertEqual(result, {'error': 'deadline'})

    def test_native_receipt_reports_cli_timeout_to_health(self):
        entry = {'sandbox_id': 'sbx_native', 'state': 'failed', 'agents_placed': 0}
        self.seed('sandbox_pool_cleanup', [entry])
        pool = self.pool(20)
        release = control.Releases('synthetic/example')
        release._journal_release_id = 1
        command = self.ledger.folder / 'gh'
        command.write_text('#!/bin/sh\necho "private (HTTP 504)" >&2\nexit 1\n')
        command.chmod(0o700)
        def checkpoint(*args, **kwargs):
            release.cma_checkpoint({'schema': 'outreach.cma-journal.v2', 'rows': [],
                                    'intent': {'key': 'synthetic'}})
        with patch.dict('os.environ', {'PATH': str(self.ledger.folder)}, clear=True), \
                patch('managed.sandbox_pool.cma_journal.checkpoint', side_effect=checkpoint):
            pool.health(self.cma)
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_native'])
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(len(self.cma.calls), 1)
        self.assertNotIn('private', str(self.public))

    def test_larger_measured_snapshot_shrinks_the_deadline_before_retirement(self):
        entries = [{'sandbox_id': f'sbx_full_{i}', 'state': 'failed', 'agents_placed': 0}
                   for i in range(2)]
        self.seed('sandbox_pool_cleanup', entries)
        with patch.dict('os.environ', {'OUTREACH_COORDINATOR_JOB_STARTED_AT': '1000',
                                       'OUTREACH_COORDINATOR_JOB_TIMEOUT_SECONDS': '180',
                                       'OUTREACH_SAVE_RESERVE_SECONDS': '60'}), \
                patch('managed.tick.time.time', return_value=1070):
            tick = Tick(clock=self.clock)
        tick.bind(self.ledger)
        self.assertEqual(tick.save_deadline - tick.started, 50)
        pool = SandboxPool(self.ledger, self.config)
        def full(*args, **kwargs):
            with tick.measure('snapshot-full'):
                self.clock.advance(40)
        with patch('managed.sandbox_pool.cma_journal.checkpoint', side_effect=full):
            pool.health(self.cma)
        self.assertEqual(tick.save_deadline - tick.started, 30)
        self.assertEqual(tick.save_reserve, 80)
        self.assertEqual(pool.failed, entries)
        self.assertEqual(len(self.cma.calls), 1)
        self.assertEqual(tick.pending['pool-health'], ['sbx_full_0', 'sbx_full_1'])
        self.assertIn('pool-health-deferred 2 max_streak=1', self.public)

    def test_lost_pointer_read_does_not_start_an_edit(self):
        entry = {'sandbox_id': 'sbx_pointer', 'state': 'failed', 'agents_placed': 0}
        self.seed('sandbox_pool_cleanup', [entry])
        pool = self.pool(20)
        release = control.Releases('synthetic/example')
        def checkpoint(*args, **kwargs):
            release.pointer({'schema_version': 1}, self.ledger.folder)
        with patch('managed.sandbox_pool.cma_journal.checkpoint', side_effect=checkpoint), \
                patch('managed.control.recording.run',
                      side_effect=subprocess.TimeoutExpired('synthetic', 15)) as run:
            pool.health(self.cma)
        self.assertEqual([call.args[0][1:3] for call in run.call_args_list], [['release', 'view']])
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_pointer'])

    def test_release_cli_timeout_prevents_retry_edit_and_retirement(self):
        entry = {'sandbox_id': 'sbx_pointer', 'state': 'failed', 'agents_placed': 0}
        self.seed('sandbox_pool_cleanup', [entry])
        release = control.Releases('synthetic/example')
        def checkpoint(*args, **kwargs):
            release.pointer({'schema_version': 1}, self.ledger.folder)
        for reason in (b'(HTTP 504)', b'HTTP 408', b'TLS handshake timeout', b'i/o timeout',
                       b'context deadline exceeded'):
            with self.subTest(reason=reason):
                pool = self.pool(50)
                failed = subprocess.CompletedProcess([], 1, b'', b'private ' + reason)
                # Keep subprocess polling on real time.sleep; only Release backoff is mocked.
                with patch('managed.sandbox_pool.cma_journal.checkpoint', side_effect=checkpoint), \
                        patch('managed.control.recording.run', return_value=failed) as run, \
                        patch_sleep('managed.control.time') as clock:
                    pool.health(self.cma)
                self.assertEqual([c.args[0][1:3] for c in run.call_args_list], [['release', 'view']])
                clock.sleep.assert_not_called()
                self.assertEqual(pool.failed, [entry])
                self.assertEqual(self.tick.pending['pool-health'], ['sbx_pointer'])
                self.assertNotIn('private', str(self.public))

    def test_late_release_read_cannot_authorize_an_edit_in_the_remaining_unit_time(self):
        entry = {'sandbox_id': 'sbx_pointer', 'state': 'failed', 'agents_placed': 0}
        self.seed('sandbox_pool_cleanup', [entry])
        release = control.Releases('synthetic/example')
        pool = self.pool(50)
        def checkpoint(*args, **kwargs):
            release.pointer({'schema_version': 1}, self.ledger.folder)
        def late(args, timeout, **kwargs):
            self.clock.advance(timeout)
            return subprocess.CompletedProcess([], 0, b'{"body":"previous"}', b'')
        with patch('managed.sandbox_pool.cma_journal.checkpoint', side_effect=checkpoint), \
                patch('managed.control.recording.run', side_effect=late) as run:
            pool.health(self.cma)
        self.assertEqual([c.args[0][1:3] for c in run.call_args_list], [['release', 'view']])
        self.assertEqual(self.clock(), self.tick.started + 15)
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_pointer'])

    def test_post_commit_prune_timeout_defers_the_effect_without_losing_the_pointer(self):
        self.remote = JournalRemote()
        self.ledger = self.open()
        entry = {'sandbox_id': 'sbx_prune', 'state': 'failed', 'agents_placed': 0}
        self.seed('sandbox_pool_cleanup', [entry])
        pool = self.pool(45)
        def hang(*args):
            self.clock.advance(artifact_io_timeout())
            raise TimeoutError('synthetic prune')
        with patch.object(self.remote, 'prune_snapshots', side_effect=hang):
            pool.health(self.cma)
        self.assertEqual(self.remote.full, 1)
        self.assertEqual(self.ledger.current, self.remote.body['snapshot']['name'])
        self.assertEqual(self.clock() - self.tick.started, 15)
        self.assertEqual(pool.failed, [entry])
        self.assertEqual(self.tick.pending['pool-health'], ['sbx_prune'])
        self.assertEqual(len(self.cma.calls), 1)
        self.tick.finish()
        self.ledger.save(force=True, final=True)
        self.ledger = self.open()
        self.assertEqual(self.pool(45).failed, [entry])

    def test_coordinator_saves_and_stops_inside_advance_at_job_cutoff(self):
        # The job has 10 s of work left, 3 s of which belong to restore. Remove
        # the normal stage holds so the save cutoff itself is the binding limit.
        entries = [{'sandbox_id': f'sbx_synthetic{i}', 'state': 'failed', 'agents_placed': 0}
                   for i in range(2)]
        self.seed('sandbox_pool_cleanup', entries)
        with patch.dict('os.environ', {'OUTREACH_COORDINATOR_JOB_STARTED_AT': '1000',
                                       'OUTREACH_COORDINATOR_JOB_TIMEOUT_SECONDS': '200',
                                       'OUTREACH_SAVE_RESERVE_SECONDS': '100'}), \
                patch('managed.tick.time.time', return_value=1090):
            tick = Tick(clock=self.clock)
        self.clock.advance(3)
        config = {'paused': True, 'kinds': {}, 'max_active': 1}
        calls = []
        def hang(path):
            timeout = artifact_io_timeout(30)
            calls.append(timeout)
            self.clock.advance(timeout)
            raise TimeoutError('synthetic hang')
        self.cma.request = hang
        saved = []
        save = self.ledger.save
        def checkpoint(*args, **kwargs):
            if kwargs.get('final'):
                saved.append((self.clock(), artifact_io_timeout()))
            return save(*args, **kwargs)
        with patch.object(self.ledger, 'save', side_effect=checkpoint), \
                patch.object(self.ledger, 'ingest', return_value=[]), \
                patch('managed.control.CMA', return_value=self.cma), \
                patch('managed.control.stage_reserves', return_value={}), \
                patch('managed.control.refresh_oracle_capacity'), \
                patch('managed.mailbox.configured', return_value=None), \
                patch('managed.pipeline.reconcile'), patch('managed.control.status_summary', return_value={}), \
                patch('managed.delivery.sendable_backlog', return_value=False), \
                patch('managed.sandbox_lifecycle.native', wraps=control.sandbox_lifecycle.native) as policy, \
                patch('managed.automation.reconcile') as automation, patch('managed.delivery.advance') as deliver:
            control._tick_result(self.ledger, config, self.ledger.folder, tick)
        automation.assert_not_called()
        deliver.assert_not_called()
        self.assertNotIn('retire-sandboxes', [c.args[0] for c in policy.call_args_list])
        self.assertEqual(calls, [7])
        self.assertEqual(saved, [(tick.save_deadline, None)])
        self.assertIn('pool-health-deferred 2 max_streak=1', self.public)
        self.assertNotIn('tick-phase approved ', str(self.public))
        self.assertIn('tick-phase final-save ', str(self.public))
        state = dict(self.open().tasks.db.execute('SELECT key,payload FROM pipeline_state'))
        self.assertEqual(json.loads(state['sandbox_pool_cleanup']), entries)
        self.assertEqual(json.loads(state['tick_deferred'])['resume'], 'automation')
        self.assertEqual(json.loads(state['tick_deferred'])['units']['pool-health'],
                         [e['sandbox_id'] for e in entries])
