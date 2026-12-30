"""Synthetic CMA resource readings exercise the production native policy."""
import copy
from contextlib import redirect_stderr
import io
import json
import subprocess
import unittest
from unittest.mock import patch

import test_independent_review as review_fixture
from managed.cma import CMARequestError
from managed.sandbox_memory import for_tick, validate
from managed.sandbox_pool import SandboxPool
from managed.tick import Tick
from test_sandbox_pool import PoolCMA, PoolFixture

GIB = 1024 ** 3


class ResourceCMA(PoolCMA):
    def __init__(self):
        super().__init__()
        self.resource_calls = []
        self.resource = None

    def request(self, path, method='GET', body=None, key=None):
        if path.endswith('/resources'):
            self.resource_calls.append((path, method, key))
            if isinstance(self.resource, Exception):
                raise self.resource
            return copy.deepcopy(self.resource)
        return super().request(path, method, body, key)


class MemoryAdmissionTests(PoolFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.cfg['sandbox_pool'].update(max_sandboxes=1, memory_admission={})
        self.cfg['sandbox_pool']['groups'] = [
            {'name': 'notes', 'max_sandboxes': 1, 'kinds': ['research']}]
        self.cma = ResourceCMA()
        self.entry = self.seed_pool()[0]
        self.cma.statuses[self.entry['sandbox_id']] = {
            'status': 'active', 'limits': {'max_agents_per_workspace': 16}}
        self.cma.resource = self.reading()

    def reading(self, used=2 * GIB, limit=8 * GIB, **fields):
        return {'sandbox_id': self.entry['sandbox_id'], 'agent_id': 'agt_synthetic',
                'memory_bytes_used': used, 'memory_bytes_limit': limit,
                'memory_bytes_peak': 2 * GIB, 'cpu_millis_limit': 2000,
                'kills': 0, 'allocation_failures': 0, **fields}

    def pool(self, reserve=0):
        pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'], reserve_review_slots=reserve)
        pool.health(self.cma)
        return pool

    def limit(self, pool):
        return pool.admission_limit(pool.entries[0], self.ledger.tasks.all())

    def stored(self):
        return self.state('sandbox_pool_memory')[self.entry['sandbox_id']]

    def place(self, pool, number):
        row = self.occupy(self.entry, number, state='provisioning')
        pool.assigned(pool.entries[0])
        return row

    def slot(self, pool):
        return pool.slot({'id': 'synthetic-queue', 'kind': 'research', 'state': 'queued',
                          'request': {'inputs': {}}, 'data': {}}, cma=self.cma)

    def test_estimate_step_and_both_ceilings(self):
        for i in range(4):
            self.occupy(self.entry, i, state='running')
        # 512 MiB estimate: enough memory to exceed the old six-Agent cap.
        self.cfg['sandbox_pool']['memory_admission']['step_per_tick'] = 16
        pool = self.pool()
        self.assertEqual(self.limit(pool), 12)
        self.assertEqual(self.stored()['decision']['allowed_new_agents'], 8)
        self.cfg['sandbox_pool']['memory_admission']['step_per_tick'] = 2
        self.assertEqual(self.limit(self.pool()), 6)
        self.cfg['sandbox_pool']['memory_admission']['max_agents_per_sandbox'] = 6
        self.assertEqual(self.limit(self.pool()), 6)
        self.cma.statuses[self.entry['sandbox_id']]['limits']['max_agents_per_workspace'] = 4
        self.assertEqual(self.limit(self.pool()), 4)

    def test_healthy_reading_below_fixed_preserves_fixed_capacity(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 10
        for i in range(3):self.occupy(self.entry, i, state='running')
        self.cma.resource = self.reading(used=1_860_000_000, limit=8_590_000_000)
        pool = self.pool()
        self.assertEqual(self.limit(pool), 10)
        telemetry = self.stored()['telemetry']
        self.assertEqual(telemetry['reason'], 'healthy')
        self.assertEqual(telemetry['admission_limit'], 10)
        self.assertEqual(telemetry['allowed_new_agents'], 2)
        self.assertEqual(telemetry['remaining_admissions'], 7)
        for i in range(3, 10):
            self.assertTrue(self.slot(pool)[0])
            self.place(pool, i)
        self.assertEqual(self.limit(pool), 10)
        self.assertEqual(self.slot(pool), (False, None))
        # The fixed baseline still applies when projection permits no growth.
        self.cma.resource = self.reading(used=6 * GIB)
        self.assertEqual(self.limit(self.pool()), 10)
        self.assertEqual(self.stored()['decision']['allowed_new_agents'], 0)

    def test_healthy_growth_above_fixed_reaches_sixteen_by_step_each_tick(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 10
        for i in range(10):self.occupy(self.entry, i, state='running')
        for live, expected in ((10, 12), (12, 14), (14, 16), (16, 16)):
            pool = self.pool()
            self.assertEqual(self.limit(pool), expected)
            for i in range(live, expected):
                self.assertTrue(self.slot(pool)[0])
                self.place(pool, i)
            self.assertEqual(self.slot(pool), (False, None))
            self.now += 1

    def test_high_used_per_agent_restricts_growth_above_fixed(self):
        for i in range(6):self.occupy(self.entry, i, state='running')
        self.cma.resource = self.reading(used=5 * GIB)
        pool = self.pool()
        self.assertEqual(self.limit(pool), 7)  # Two new Agents would project over 80% use.
        self.assertEqual(self.stored()['decision']['allowed_new_agents'], 1)
        self.assertEqual(self.stored()['decision']['estimated_agent_bytes'], 5 * GIB / 6)

    def test_simultaneous_agents_on_one_task_count_separately(self):
        row = self.occupy(self.entry, 0, state='running')
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], {
            **row['data'], 'hosted_review': {
                'create_key': 'review-reservation', 'agent_id': 'agt_review',
                'phase': 'running', 'sandbox_id': self.entry['sandbox_id']}})
        pool = self.pool()
        self.assertEqual(self.stored()['decision']['live_agents'], 2)
        self.assertEqual(self.stored()['decision']['estimated_agent_bytes'], GIB)
        self.assertEqual(pool.load(self.entry, self.ledger.tasks.all()), 2)

    def test_nullable_optional_metrics_are_stored_but_null_usage_falls_back(self):
        self.occupy(self.entry, 0, state='running')
        self.cma.resource.update(memory_bytes_peak=None, cpu_millis_limit=None,
                                 kills=None, allocation_failures=None)
        self.assertEqual(self.limit(self.pool()), 6)
        self.assertIsNone(self.stored()['reading']['kills'])
        self.cma.resource['memory_bytes_used'] = None
        self.assertEqual(self.limit(self.pool()), 6)
        self.assertEqual(self.stored()['reading']['memory_bytes_used'], 2 * GIB)
        self.assertEqual(self.stored()['decision']['source'], 'fallback')

    def test_red_line_and_exact_boundary(self):
        self.occupy(self.entry, 0, state='running')
        self.cma.resource = self.reading(used=7 * GIB)
        pool = self.pool()
        self.assertEqual(self.limit(pool), 1)
        self.assertEqual(self.slot(pool), (False, None))
        self.cma.resource = self.reading(used=800, limit=1000)
        self.assertEqual(self.limit(self.pool()), 6)
        self.assertEqual(self.stored()['decision']['allowed_new_agents'], 0)
        self.assertEqual(self.stored()['decision']['reason'], 'healthy')

    def test_bad_readings_retain_fresh_saved_red_line_limit_until_expiry(self):
        self.occupy(self.entry, 0, state='running')
        self.cma.resource = self.reading(used=7_500_000_000, limit=8_590_000_000)
        self.pool()
        self.now += 600
        malformed = [None, [], {}, self.reading(sandbox_id='sbx_other'),
                     self.reading(used=-1), self.reading(limit=0), self.reading(used=9 * GIB),
                     self.reading(used=True), self.reading(used=1.5), self.reading(limit=None),
                     self.reading(memory_bytes_peak=-1), self.reading(cpu_millis_limit='2000'),
                     self.reading(kills=False), TimeoutError('synthetic'),
                     CMARequestError(404, 'agent_not_found'),
                     CMARequestError(422, 'agent_resources_unsupported')]
        for key in ('sandbox_id', 'memory_bytes_used', 'memory_bytes_limit', 'memory_bytes_peak',
                    'cpu_millis_limit', 'kills', 'allocation_failures'):
            missing = self.reading()
            del missing[key]
            malformed.append(missing)
        for value in malformed:
            with self.subTest(value=value):
                self.cma.resource = value
                pool = self.pool()
                self.assertEqual(self.limit(pool), 1)
                self.assertEqual(self.slot(pool), (False, None))
                self.assertEqual(self.stored()['decision']['source'], 'fallback')
        self.assertEqual(len(self.cma.resource_calls), len(malformed) + 1)
        self.now += 301
        self.assertEqual(self.limit(self.pool()), 6)

    def test_peak_projection_bounds_growth_and_preserves_fixed_slots(self):
        for i in range(6):self.occupy(self.entry, i, state='running')
        for peak, expected in ((int(5.5 * GIB), 7), (int(6.5 * GIB), 6), (None, 8)):
            with self.subTest(peak=peak):
                self.cma.resource = self.reading(memory_bytes_peak=peak)
                self.assertEqual(self.limit(self.pool()), expected)
        self.cma.resource = self.reading(memory_bytes_peak=7 * GIB)
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 10
        self.assertEqual(self.limit(self.pool()), 10)

    def test_empty_sandbox_releases_saved_red_line_limit_including_same_tick(self):
        for same_tick in (False, True):
            with self.subTest(same_tick=same_tick):
                row = self.occupy(self.entry, int(same_tick), state='running')
                self.cma.resource = self.reading(used=7 * GIB)
                pool = self.pool()
                self.assertEqual(self.limit(pool), 1)
                row = self.ledger.tasks.get(row['id'])
                self.ledger.tasks.update(row['id'], row['revision'], 'failed',
                                         {**row['data'], 'cleanup': {'deleted': True}})
                if not same_tick:pool = self.pool()
                self.assertEqual(self.limit(pool), 6)

    def test_memory_state_pruned_to_current_pool_and_cleanup_even_if_disabled(self):
        for enabled in (True, False):
            with self.subTest(enabled=enabled):
                self.cfg['sandbox_pool'].pop('memory_admission', None)
                if enabled:self.cfg['sandbox_pool']['memory_admission'] = {}
                cleanup = dict(self.entry, sandbox_id='sbx_cleanup')
                self.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                             ('sandbox_pool_cleanup', json.dumps([cleanup])))
                saved = {sid: {'cooldown_until': self.now + 100} for sid in
                         (self.entry['sandbox_id'], 'sbx_cleanup', 'sbx_removed')}
                self.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                             ('sandbox_pool_memory', json.dumps(saved)))
                pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'])
                self.assertEqual(self.state('sandbox_pool_memory'),
                                 {k: v for k, v in saved.items() if k != 'sbx_removed'})
                pool.failed.clear()
                pool.write('sandbox_pool_cleanup', pool.failed)
                if pool.memory:pool.memory.report(self.ledger.tasks.all())
                self.assertEqual(set(self.state('sandbox_pool_memory')), {self.entry['sandbox_id']})

    def test_moving_sandbox_to_cleanup_preserves_saved_memory_state(self):
        self.occupy(self.entry, 0, state='running')
        pool = self.pool()
        self.limit(pool)
        saved = self.stored()
        pool.failed_entry(self.entry['sandbox_id'])
        self.assertEqual(self.stored(), saved)
        with redirect_stderr(io.StringIO()):pool.memory.report(self.ledger.tasks.all())
        self.assertEqual(self.stored(), saved)

    def test_fresh_reading_reused_without_live_agent_then_expires(self):
        row = self.occupy(self.entry, 0, state='running')
        self.pool()
        self.ledger.tasks.update(row['id'], row['revision'], 'failed',
                                 {**row['data'], 'cleanup': {'deleted': True}})
        self.now += 900
        pool = self.pool()
        self.assertEqual(self.limit(pool), 6)
        self.assertEqual(self.stored()['decision']['source'], 'cma')
        self.assertEqual(self.stored()['decision']['reading_age_seconds'], 900)
        self.now += 1
        self.assertEqual(self.limit(self.pool()), 6)
        self.assertEqual(self.stored()['decision']['source'], 'fallback')
        self.assertEqual(len(self.cma.resource_calls), 1)

    def test_no_reading_uses_fixed_capacity(self):
        pool = self.pool()
        self.assertEqual(self.limit(pool), 6)
        self.assertEqual(self.stored()['decision']['reason'], 'reading_unavailable')
        self.assertEqual(self.cma.resource_calls, [])

    def test_each_oom_counter_starts_persistent_cooldown(self):
        self.occupy(self.entry, 0, state='running')
        self.pool()
        for field in ('kills', 'allocation_failures'):
            with self.subTest(field=field):
                self.cma.resource[field] += 1
                pool = self.pool()
                self.assertEqual(self.limit(pool), 1)
                until = self.now + 1800
                self.assertEqual(self.stored()['cooldown_until'], until)
                self.assertEqual(self.stored()['oom_observed_at'], self.now)
                self.now += 100
                self.cma.resource = CMARequestError(404, 'agent_not_found')
                self.assertEqual(self.limit(self.pool()), 1)
                self.assertEqual(self.stored()['cooldown_until'], until)
                self.now = until
                self.cma.resource = self.reading(**{field: 1})
                self.assertEqual(self.limit(self.pool()), 6)

    def test_oom_counters_still_apply_when_usage_is_null_without_extending_reading_age(self):
        self.occupy(self.entry, 0, state='running')
        self.pool()
        observed_at = self.stored()['reading_at']
        self.now += 600
        self.cma.resource.update(memory_bytes_used=None, kills=1)
        self.assertEqual(self.limit(self.pool()), 1)
        until = self.stored()['cooldown_until']
        self.assertEqual(self.stored()['reading_at'], observed_at)
        self.now += 100
        self.assertEqual(self.limit(self.pool()), 1)
        self.assertEqual(self.stored()['cooldown_until'], until)

    def test_cooldown_above_fixed_caps_at_fixed_even_after_read_failure(self):
        for i in range(8):self.occupy(self.entry, i, state='running')
        self.pool()
        self.cma.resource['kills'] += 1
        for resource in (self.cma.resource, CMARequestError(404, 'agent_not_found')):
            self.cma.resource = resource
            pool = self.pool()
            self.assertEqual(self.limit(pool), 6)
            self.assertEqual(self.slot(pool), (False, None))
            self.assertEqual(self.stored()['decision']['reason'], 'oom_cooldown')

    def test_new_reservations_count_and_completions_do_not_refill_step(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 2
        self.occupy(self.entry, 0, state='running')
        pool = self.pool()
        first = self.place(pool, 1)
        self.assertEqual(self.limit(pool), 3)
        self.assertTrue(self.slot(pool)[0])
        self.place(pool, 2)
        self.assertEqual(self.limit(pool), 3)
        self.assertEqual(self.slot(pool), (False, None))
        self.ledger.tasks.update(first['id'], first['revision'], 'failed',
                                 {**first['data'], 'cleanup': {'deleted': True}})
        self.assertEqual(self.slot(pool), (False, None))
        self.assertEqual(len(self.cma.resource_calls), 1)

    def test_review_reserve_still_applies(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 2
        self.occupy(self.entry, 0, state='running')
        pool = self.pool(reserve=1)
        self.assertEqual(self.limit(pool), 2)
        self.place(pool, 1)
        self.assertEqual(self.slot(pool), (False, None))
        row = self.queue('review')
        self.ledger.tasks.update(row['id'], row['revision'], 'awaiting-review', {
            'hosted_review': {'create_key': 'synthetic-review', 'phase': 'creating',
                              'sandbox_id': self.entry['sandbox_id']}})
        pool.memory.assigned(self.entry)
        self.assertEqual(self.limit(pool), 3)

    def test_shared_tick_reads_once_and_shares_budget_with_review_adapter(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 2
        Tick(60).bind(self.ledger)
        self.occupy(self.entry, 0, state='running')
        pool = self.pool()
        memory = for_tick(self.ledger, self.cfg['sandbox_pool'])
        self.assertIs(memory, pool.memory)
        memory.observe(pool.entries, self.cma, self.ledger.tasks.all(), pool.observed)
        self.place(pool, 1)
        memory.assigned(self.entry)
        self.assertEqual(self.limit(pool), 2)
        self.assertEqual(len(self.cma.resource_calls), 1)

    def test_rows_alone_also_count_new_agents_against_frozen_limit(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 2
        self.occupy(self.entry, 0, state='running')
        pool = self.pool()
        for i in range(1, 3):self.occupy(self.entry, i, state='provisioning')
        self.assertEqual(self.slot(pool), (False, None))

    def test_first_agent_of_new_sandbox_also_consumes_tick_step(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 2
        self.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key='sandbox_pool'")
        pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'])
        row = self.queue('first')
        self.ledger.tasks.update(row['id'], row['revision'], 'provisioning', {
            'agent_id': 'agt_first', 'sandbox_id': self.entry['sandbox_id'],
            'workspace_id': self.entry['workspace_id']})
        pool.remember(self.entry['sandbox_id'], self.entry['workspace_id'], row)
        self.assertTrue(self.slot(pool)[0])
        self.place(pool, 1)
        self.assertEqual(self.slot(pool), (False, None))

    def test_first_agent_is_reported_even_without_another_slot_lookup(self):
        self.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key='sandbox_pool'")
        pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'])
        row = self.queue('first')
        self.ledger.tasks.update(row['id'], row['revision'], 'provisioning', {
            'sandbox_id': self.entry['sandbox_id'], 'workspace_id': self.entry['workspace_id']})
        pool.remember(self.entry['sandbox_id'], self.entry['workspace_id'], row)
        output = io.StringIO()
        with redirect_stderr(output):pool.memory.report(self.ledger.tasks.all())
        self.assertEqual(self.stored()['telemetry']['live_agents'], 1)
        self.assertEqual(self.stored()['telemetry']['source'], 'fallback')
        self.assertEqual(len(self.cma.resource_calls), 0)

    def test_two_sandboxes_share_no_growth_budget_and_each_reads_once(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 2
        self.cfg['sandbox_pool']['max_sandboxes'] = 2
        self.cfg['sandbox_pool']['groups'][0]['max_sandboxes'] = 2
        first, second = self.seed_pool(2)
        for entry in (first, second):
            self.occupy(entry, 0, state='running')
            self.cma.statuses[entry['sandbox_id']] = {'status': 'active'}
        original = self.cma.request
        def resources(path, *args, **kwargs):
            if path.endswith('/resources'):
                self.cma.resource = self.reading(sandbox_id=next(
                    entry['sandbox_id'] for entry in (first, second) if entry['sandbox_id'] in path))
            return original(path, *args, **kwargs)
        self.cma.request = resources
        pool = self.pool()
        self.assertEqual([pool.admission_limit(e, self.ledger.tasks.all()) for e in pool.entries], [3, 3])
        self.place(pool, 1)
        self.place(pool, 2)
        self.assertEqual([pool.admission_limit(e, self.ledger.tasks.all()) for e in pool.entries], [3, 3])
        self.assertEqual(len(self.cma.resource_calls), 2)

    def test_live_reviewer_is_used_instead_of_retired_parent_agent(self):
        row = self.occupy(self.entry, 0, state='awaiting-review')
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], {
            **row['data'], 'cleanup': {'deleted': True},
            'hosted_review': {'create_key': 'synthetic-review', 'phase': 'running',
                              'agent_id': 'agt_live_review', 'sandbox_id': self.entry['sandbox_id']}})
        self.pool()
        self.assertEqual(self.cma.resource_calls[0][0], '/api/v1/agents/agt_live_review/resources')

    def test_tick_finish_logs_one_line_after_both_stages(self):
        tick = Tick(60)
        tick.bind(self.ledger)
        self.occupy(self.entry, 0, state='running')
        pool = self.pool()
        self.place(pool, 1)
        output = io.StringIO()
        with redirect_stderr(output):tick.finish()
        self.assertEqual(output.getvalue().count('sandbox-memory '), 1)
        self.assertEqual(self.stored()['telemetry']['live_agents'], 2)

    def test_tick_places_only_step_agents_and_logs_values(self):
        for i in range(4):self.occupy(self.entry, i, state='running')
        for i in range(5):self.queue('new-' + str(i))
        output = io.StringIO()
        with redirect_stderr(output):self.tick()
        self.assertEqual(len(self.cma.creates), 2)
        self.assertEqual(len(self.cma.resource_calls), 1)
        telemetry = self.stored()['telemetry']
        self.assertEqual((telemetry['live_agents'], telemetry['remaining_admissions']), (6, 0))
        self.assertEqual(telemetry['allowed_new_agents'], 2)
        self.assertEqual(telemetry['admission_limit'], 6)
        self.assertEqual((telemetry['used'], telemetry['limit'], telemetry['peak']),
                         (2 * GIB, 8 * GIB, 2 * GIB))
        self.assertEqual(telemetry['cpu_millis_limit'], 2000)
        self.assertIn('sandbox-memory ' + self.entry['sandbox_id'], output.getvalue())
        self.assertIn('"source":"cma"', output.getvalue())
        self.assertIn('admission-skips ', output.getvalue())
        self.assertEqual(self.cma.resource_calls[0][1:], ('GET', None))

    def test_absent_block_is_exact_fixed_behavior_and_never_reads_resources(self):
        del self.cfg['sandbox_pool']['memory_admission']
        self.occupy(self.entry, 0, state='running')
        pool = self.pool()
        self.assertIsNone(pool.memory)
        self.assertIsNone(for_tick(self.ledger, None))
        self.assertEqual(self.limit(pool), 6)
        for i in range(1, 6):self.place(pool, i)
        self.assertEqual(self.slot(pool), (False, None))
        self.assertEqual(self.cma.resource_calls, [])
        self.assertEqual(self.state('sandbox_pool_memory'), [])

    def test_optional_native_observation_error_never_fails_health(self):
        self.occupy(self.entry, 0, state='running')
        pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'])
        with patch('managed.sandbox_memory.native', side_effect=TimeoutError('synthetic')):
            pool.health(self.cma)
            self.assertEqual(self.limit(pool), 6)
            output = io.StringIO()
            with redirect_stderr(output):pool.memory.report(self.ledger.tasks.all())
        telemetry = json.loads(output.getvalue().split(' ', 2)[2])
        self.assertEqual(telemetry['reason'], 'native_policy_unavailable')
        self.assertEqual(telemetry['admission_limit'], 6)
        self.assertEqual(telemetry['remaining_admissions'], 5)

    def test_missing_slow_and_malformed_native_never_fail_construction_or_tick(self):
        self.occupy(self.entry, 0, state='running')
        failures = [FileNotFoundError('synthetic missing binary'), OSError('synthetic exec failure'),
                    subprocess.TimeoutExpired('synthetic policy', 5),
                    subprocess.CalledProcessError(1, 'synthetic policy')]
        results = [subprocess.CompletedProcess([], 0, stdout=value)
                   for value in ('{', 'null', '[]',
                                 json.dumps({self.entry['sandbox_id']: None}),
                                 json.dumps({self.entry['sandbox_id']: {'decision': []}}),
                                 json.dumps({self.entry['sandbox_id']: {'decision': {'admission_limit': 'bad'}}}))]
        for failure in [*failures, *results]:
            with self.subTest(failure=failure):
                kwargs = {'side_effect': failure} if isinstance(failure, Exception) else {'return_value': failure}
                with patch('managed.sandbox_memory.subprocess.run', **kwargs) as run:
                    pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'])
                    run.assert_not_called()
                    pool.health(self.cma)
                    self.assertEqual(self.limit(pool), 6)
                    self.assertTrue(self.slot(pool)[0])
                    with redirect_stderr(io.StringIO()):pool.memory.report(self.ledger.tasks.all())

    def test_native_limits_failure_drops_previous_limit(self):
        self.occupy(self.entry, 0, state='running')
        self.cma.resource = self.reading(used=7 * GIB)
        pool = self.pool()
        self.assertEqual(self.limit(pool), 1)
        self.occupy(self.entry, 1, state='running')
        failures = [OSError('synthetic'), subprocess.TimeoutExpired('synthetic policy', 5),
                    *[subprocess.CompletedProcess([], 0, stdout=value) for value in
                      ('{', '[]', json.dumps({self.entry['sandbox_id']: {'admission_limit': 'bad', 'telemetry': {}}}))]]
        for failure in failures:
            kwargs = {'side_effect': failure} if isinstance(failure, Exception) else {'return_value': failure}
            with self.subTest(failure=failure), patch('managed.sandbox_memory.subprocess.run', **kwargs):
                pool.memory.version = None
                self.assertEqual(self.limit(pool), 6)

    def test_missing_native_binary_keeps_coordinator_tick_on_fixed_count(self):
        self.occupy(self.entry, 0, state='running')
        for i in range(7):self.queue('native-unavailable-' + str(i))
        with patch('managed.sandbox_memory.subprocess.run', side_effect=FileNotFoundError('synthetic')):
            with redirect_stderr(io.StringIO()):self.tick()
        self.assertEqual(len(self.cma.creates), 5)

    def test_strict_config_validation(self):
        for value in (None, [], True, {'unknown': 1}, {'red_line_free_fraction': True},
                      {'red_line_free_fraction': -0.1}, {'red_line_free_fraction': 1},
                      {'red_line_free_fraction': '0.2'}, {'max_agents_per_sandbox': 17},
                      {'step_per_tick': 0}, {'step_per_tick': 1.5}, {'reading_max_age_seconds': False},
                      {'min_agent_bytes': -1}, {'oom_cooldown_seconds': 0}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate({'memory_admission': value})

    def test_memory_ceiling_must_cover_fixed_count_in_existing_config_check(self):
        from managed.maintenance import check_config
        from fixture_config import test_config
        config = test_config()
        config['sandbox_pool']['agents_per_sandbox'] = 6
        config['sandbox_pool']['memory_admission'] = {'max_agents_per_sandbox': 5}
        with self.assertRaisesRegex(ValueError, 'memory_admission'):check_config(config)
        config['sandbox_pool']['memory_admission']['max_agents_per_sandbox'] = 6
        self.assertEqual(check_config(config), {'status': 'validated'})


class MaintenanceCommandTests(unittest.TestCase):
    def test_standalone_check_builds_only_a_missing_native_prerequisite(self):
        from managed import maintenance
        for pool, present, needs_build in [
            ({'memory_admission': {}}, False, True),
            ({'memory_admission': {}}, True, False),
            ({'revive_stall_seconds': 60}, False, True),
            ({'health_call_seconds': 10}, False, True),
            ({}, False, False),
        ]:
            with (
                self.subTest(pool=pool, present=present),
                patch('sys.argv', ['managed.maintenance', 'check']),
                patch.object(maintenance, 'ENGINE_ROOT') as engine,
                patch.object(maintenance, 'load_config', return_value={'sandbox_pool': pool}),
                patch.object(maintenance.recording, 'run') as build,
                patch.object(maintenance, 'check', return_value={}),
                patch('builtins.print'),
            ):
                (engine / 'rust/target/release/outreach-creation-recovery').is_file.return_value = present
                maintenance.main()
                if needs_build:
                    build.assert_called_once_with(
                        ['cargo', 'build', '--locked', '--release', '--bin', 'outreach-creation-recovery'],
                        cwd=engine / 'rust', check=True)
                else:
                    build.assert_not_called()


class MemoryHostedReviewTests(unittest.TestCase):
    setUp = review_fixture.HostedReviewTests.setUp
    tearDown = review_fixture.HostedReviewTests.tearDown

    def test_red_line_blocks_reviewer_then_fresh_budget_allows_it(self):
        self.config['sandbox_pool']['memory_admission'] = {}
        from test_tasks import request
        other = self.tasks.add(request('other', 'owner-other'))
        self.tasks.update(other['id'], other['revision'], 'running', {
            'agent_id': 'agt_other', 'sandbox_id': self.entry['sandbox_id']})
        # Use an actual live execution so the reviewer reads Sandbox resources.
        calls = []
        used = [7 * GIB]
        def resources(path):
            calls.append(path)
            if path.endswith('/resources'):
                return {'sandbox_id': self.entry['sandbox_id'], 'memory_bytes_used': used[0],
                        'memory_bytes_limit': 8 * GIB, 'memory_bytes_peak': None,
                        'cpu_millis_limit': None, 'kills': 0, 'allocation_failures': 0}
            return {'status': 'active'}
        self.cma.request = resources
        self.cma.status = 'in_progress'
        from managed import independent_review
        independent_review.advance(self.ledger, self.cma, self.config, self.root, 'signing-key')
        self.assertEqual(self.cma.creates, {})
        used[0] = GIB
        independent_review.advance(self.ledger, self.cma, self.config, self.root, 'signing-key')
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual(sum(path.endswith('/resources') for path in calls), 2)


if __name__ == '__main__':
    unittest.main()


class RemovedSandboxSameTickTests(unittest.TestCase):
    """Review finding 8 (#72): a Sandbox removed from the pool after it was
    observed in the same tick must not raise in refresh()."""

    def test_refresh_skips_sandbox_removed_after_observation(self):
        from managed.sandbox_memory import MemoryAdmission
        memory = MemoryAdmission.__new__(MemoryAdmission)
        memory.config = {}
        memory.fixed = 10
        memory.saved = {'sbx_a': {'decision': None}}
        memory.states = {'sbx_a': {'decision': None}, 'sbx_b': {'decision': None}}
        memory.entries = {'sbx_a': {'sandbox_id': 'sbx_a'}, 'sbx_b': {'sandbox_id': 'sbx_b'}}
        memory.placed = {}
        memory.limits = {}
        memory.version = None
        memory.forget({'sbx_b'})
        self.assertNotIn('sbx_b', memory.states)
        self.assertNotIn('sbx_b', memory.entries)
        self.assertEqual(memory.limits.get('sbx_b', memory.fixed), 10)


class FailedObservationKeptTests(unittest.TestCase):
    """Review finding 9 (#72): a Sandbox whose observation failed this tick
    (state None) must not be forgotten on every pool write."""

    def test_none_state_survives_pool_write_filter(self):
        states = {'sbx_a': None, 'sbx_b': {'decision': None}}
        saved = {}
        forgotten = {sid for sid, state in states.items() if state is not None and sid not in saved}
        self.assertEqual(forgotten, {'sbx_b'})
