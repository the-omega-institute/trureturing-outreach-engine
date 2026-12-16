"""Terminal CMA failures must retry within a budget or name an operator exit."""
import copy
import io
import json
import unittest
from unittest.mock import patch

from managed import control
from managed.automation import work
from managed.cma import CMARequestError
from managed.tasks import ACTIVE
from test_sandbox_pool import PoolFixture, TRANSPORT_ERROR


TURN_ERROR = {'code': 'agent_turn_failed', 'message':
              'The Agent run failed. The failed turn will not be replayed automatically. '
              'Earlier work may have completed; review the conversation before sending a new message to continue.'}
RATE_ERROR = {'code': 'agent_turn_failed', 'message':
              'exceeded retry limit, last status: 429 Too Many Requests, request id: synthetic-request'}
SIZE_ERROR = {'code': 'agent_turn_failed', 'message':
              'unexpected status 413 Payload Too Large: proxy request body is too large, '
              'url: http://127.0.0.1:9091/responses'}

INPUT_NOT_WRITTEN = {'code': 'input_not_written', 'message':
                     'the retired connection refused the original prompt before it was written; '
                     'the original message is preserved and was not resent'}
BILLING_BUSY = {'code': 'agent_turn_failed', 'message':
                'unexpected status 409 Conflict: {"error":"conflict","error_code":1004,'
                '"message":"Conflict: Billing settlement is busy; retry"}, url: http://127.0.0.1:9091/responses'}


class ExecutionRecoveryTests(PoolFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.cfg.pop('sandbox_pool')

    def running(self, name, error, **extra):
        row = self.queue(name)
        data = {'agent_id': 'agt_'+name, 'response_id': 'resp_'+name,
                'command_key': 'original-'+name, 'prompt': 'Synthetic task context', **extra}
        self.cma.response = lambda _: {'status': 'failed', 'error': error}
        return self.ledger.tasks.update(name, row['revision'], 'running', data)

    def legacy(self, name, error, deleted=True, cached=True, **extra):
        row = self.running(name, error, **extra)
        data = {**row['data'], 'cleanup': {'deleted': deleted, 'sandbox_retired': deleted},
                'reason': 'Original CMA response ended failed', 'credit_checked': True}
        if cached:
            data['response_error'] = error
        return self.ledger.tasks.update(name, row['revision'], 'failed', data)

    def inventory(self):
        with patch('managed.daily_local.status', return_value={}):
            return work(self.ledger.tasks, control.ROOT)

    def test_source_staging_cooldown_and_budget_survive_restore(self):
        row = self.running('staging', None)
        result = dict(schema_version=1, task_id=row['id'], outcome='hold', packet=None,
                      artifacts=[], report='Source staging unavailable: HTTP 502')
        self.cma.response = lambda _: {'status': 'completed', 'output': [{'type': 'message',
            'content': [{'type': 'output_text', 'text': json.dumps(result)}]}]}
        for attempt in range(1, 5):
            self.tick()
            held = self.ledger.tasks.get(row['id'])
            self.assertEqual(held['state'], 'held')
            self.assertEqual(held['data']['source_staging_held_at'], self.now)
            self.restore()
            self.now += 1799
            self.tick()
            self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'held')
            self.now += 1
            with patch('sys.stderr', new_callable=io.StringIO) as log:
                self.tick()
            current = self.ledger.tasks.get(row['id'])
            if attempt == 4:
                self.assertEqual(current, held)
                self.assertNotIn('source-staging-retry', log.getvalue())
                break
            self.assertIn(f'source-staging-retry staging attempt={attempt}', log.getvalue())
            self.assertEqual(current['state'], 'queued')
            self.assertEqual(current['request'], row['request'])
            self.assertEqual(current['data']['execution_restart'], f'source-staging-{attempt}')
            self.assertEqual(current['data']['source_staging_retries'], attempt)
            self.assertEqual(current['data']['execution_history'][-1]['result'], result)

    def test_incomplete_staging_does_not_start_a_retry_clock(self):
        row = self.running('incomplete', None)
        result = dict(schema_version=1, task_id=row['id'], outcome='hold', packet=None,
                      artifacts=[], report='Source staging incomplete: blob SHA mismatch')
        self.cma.response = lambda _: {'status': 'completed', 'output': [{'type': 'message',
            'content': [{'type': 'output_text', 'text': json.dumps(result)}]}]}
        self.tick()
        held = self.ledger.tasks.get(row['id'])
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['data']['result'], result)
        self.assertFalse(control.source_staging_hold(held))
        self.assertNotIn('source_staging_held_at', held['data'])
        self.restore()
        self.now += 3600
        self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id']), held)

    def test_source_staging_requires_output_free_unreviewed_agent_hold(self):
        result = dict(outcome='hold', packet=None, artifacts=[], report='Source staging unavailable: timeout')
        cases = [{key: {}} for key in ('review','delivery_attempt','sent_receipt','draft_receipt')]
        cases.append({'execution_history': [{'source_staging_retries': 3}]})
        cases += [{'result': {**result, **change}} for change in
                  ({'packet': {}}, {'artifacts': [{}]}, {'report': 'Ordinary hold'},
                   {'report': 'Other issue. Source staging unavailable: timeout'})]
        for index, extra in enumerate(cases):
            row = self.queue(f'protected-{index}')
            self.ledger.tasks.update(row['id'], row['revision'], 'held', {'result':result, **extra})
        self.now += 3600
        self.tick()
        self.assertEqual([r['state'] for r in self.ledger.tasks.all()], ['held'] * len(cases))

    def test_failed_turn_continues_twice_then_retires(self):
        row = self.running('resume', TURN_ERROR)
        with patch('sys.stderr', new_callable=io.StringIO) as log:
            self.tick()
            for n, delay in enumerate((120, 600), 1):
                self.restore()
                waiting = self.ledger.tasks.get('resume')
                data = waiting['data']
                self.assertEqual(waiting['state'], 'admitting')
                self.assertEqual(data['turn_continuations'], n)
                self.assertEqual(data['recovery']['next_at'], self.now + delay)
                command = control.admission_command(data)
                self.assertEqual(command['source_response_id'], data['response_id'])
                self.assertIn('deliverables/', command['prompt'])
                self.assertIn(f'turn-continue resume n={n}', log.getvalue())
                self.now += delay - 1
                self.tick()
                self.assertEqual(len(self.cma.admissions), n - 1)
                self.assertFalse(self.cma.retired)
                self.now += 1
                self.tick()
                self.assertEqual(self.cma.admissions[-1],
                                 (row['data']['agent_id'], command['prompt'], command['command_key']))
            self.restore()
            self.tick()
        failed = self.ledger.tasks.get('resume')
        self.assertEqual(failed['state'], 'failed')
        self.assertEqual(failed['data']['recovery']['suggested_exit'], 'rewrite-task')
        self.assertEqual(failed['data']['recovery']['attempts'], 2)
        self.assertIn('turn-continue-exhausted resume', log.getvalue())
        self.assertEqual(len(self.cma.commands), 2)
        self.assertEqual(len(self.cma.admissions), 2)
        self.assertFalse(self.cma.creates)

    def test_null_turn_plan_uses_operator_path_and_preserves_error(self):
        row = self.running('no-plan', TURN_ERROR)
        with patch('managed.note_chain.call_native', return_value=None):
            control.recover_execution_failure(self.ledger, row, self.cma.response('resp_no-plan'), self.cfg)
        self.restore()
        failed = self.ledger.tasks.get('no-plan')
        self.assertEqual(failed['state'], 'failed')
        self.assertEqual(failed['data']['response_error'], TURN_ERROR)
        self.assertEqual(failed['data']['recovery']['status'], 'needs-operator')
        self.assertNotIn('turn_commands', failed['data'])

    def test_direct_codes_follow_billing_backoff_and_continuation_paths(self):
        for code in ('upstream_rate_limited', 'upstream_unavailable', 'upstream_timeout',
                     'runtime_lost', 'provider_turn_failed', 'agent_turn_no_progress', 'insufficient_credits'):
            with self.subTest(code=code):
                row = self.running(code, {'code': code.upper(), 'message': 'Synthetic failure.'})
                self.tick()
                current = self.ledger.tasks.get(code)
                data = current['data']
                self.assertEqual(data['agent_id'], row['data']['agent_id'])
                command = control.admission_command(data)
                self.assertEqual(command['source_response_id'], row['data']['response_id'])
                if code == 'insufficient_credits':
                    self.assertEqual(current['state'], 'credit-wait')
                    self.assertEqual(data['credit_retries'], 1)
                else:
                    self.assertEqual(current['state'], 'admitting')
                    backoff = code.startswith('upstream_')
                    self.assertEqual(data['recovery']['next_at'], self.now + (60 if backoff else 120))
                    self.assertEqual(command['prompt'] == row['data']['prompt'], backoff)

    def test_direct_turn_failures_respect_retirement_and_limits(self):
        for code in ('runtime_lost', 'provider_turn_failed', 'agent_turn_no_progress'):
            for suffix, extra in [('gone', {'cleanup': {'stopped': True}}), ('limit', {'turn_continuations': 2})]:
                row = self.running(code+'-'+suffix, {'code': code}, **extra)
                self.tick()
                failed = self.ledger.tasks.get(row['id'])
                self.assertEqual(failed['state'], 'failed')
                self.assertNotIn('turn_commands', failed['data'])
        self.assertFalse(self.cma.admissions or self.cma.creates)

    def test_runtime_loss_checks_original_agent_once_when_due(self):
        states = ('paused', 'ready', 'failed', 'deleted', 'stopped', 'starting')
        for status in states:
            self.running(status, {'code': 'RUNTIME_LOST'})
        self.tick()
        self.restore()
        self.now += 120
        self.cma.response = lambda _: {'status': 'in_progress'}
        def probe(path):
            return {'status': path.split('agt_')[-1]}
        with patch.object(self.cma, 'request', side_effect=probe) as read:
            self.tick()
        self.assertCountEqual([call.args[0] for call in read.call_args_list],
                              ['/api/v1/agents/agt_'+s for s in states])
        self.assertCountEqual([a[0] for a in self.cma.admissions], ['agt_paused', 'agt_ready'])
        self.assertEqual(self.ledger.tasks.get('starting')['state'], 'admitting')
        for status in ('failed', 'deleted', 'stopped'):
            failed = self.ledger.tasks.get(status)
            self.assertEqual(failed['state'], 'failed')
            self.assertEqual(failed['data']['recovery']['suggested_exit'], 'local-codex')
            self.assertEqual(failed['data']['response_id'], 'resp_'+status)
        self.assertFalse(self.cma.creates)

    def test_runtime_probe_uses_remaining_tick_and_defers_post_at_deadline(self):
        self.running('bounded', {'code': 'runtime_lost'})
        self.tick()
        self.now += 120
        before = self.ledger.tasks.get('bounded')
        clock = [0]
        control.Tick(3, clock=lambda: clock[0]).bind(self.ledger)
        timeouts = []
        def probe(path):
            timeouts.append(control.artifact_io_timeout(30))
            clock[0] = 3
            return {'status': 'ready'}
        with patch.object(self.cma, 'request', side_effect=probe):
            self.tick()
        self.assertEqual(timeouts, [3])
        self.assertFalse(self.cma.admissions)
        self.assertEqual(self.ledger.tasks.get('bounded'), before)

    def test_pool_conflict_only_retires_on_specific_continuation_refusal(self):
        self.cfg['sandbox_pool'] = {'max_sandboxes': 4, 'agents_per_sandbox': 6}
        for name in ('retired', 'unrelated'):
            self.running(name, {'code': 'agent_turn_no_progress'})
        self.tick()
        self.now += 120
        def reject(agent, *_):
            code = 'agent_command_not_admissible' if agent == 'agt_retired' else 'admission_paused'
            raise CMARequestError(409, {'error': {'code': code}})
        self.cma.before_admit = reject
        self.tick()
        failed = self.ledger.tasks.get('retired')
        self.assertEqual(failed['state'], 'failed')
        self.assertEqual(failed['data']['recovery']['status'], 'needs-operator')
        self.assertNotIn('admission_conflict_since', failed['data'])
        waiting = self.ledger.tasks.get('unrelated')
        self.assertEqual(waiting['state'], 'admission-unknown')
        self.assertEqual(waiting['data']['admission_conflict_since'], self.now)
        self.assertFalse(self.cma.creates)

    def test_lost_continuation_receipt_replays_original_checkpoint_key(self):
        self.running('lost', TURN_ERROR)
        self.tick()
        self.now += 120
        admit = self.cma.admit
        def interrupt(*args):
            admit(*args)
            raise KeyboardInterrupt
        with patch.object(self.cma, 'admit', side_effect=interrupt), self.assertRaises(KeyboardInterrupt):
            self.tick()
        self.restore()
        data = self.ledger.tasks.get('lost')['data']
        self.assertEqual(data['turn_continuations'], 1)
        self.assertEqual(control.admission_command(data)['command_key'], self.cma.admissions[0][2])
        self.cma.response = lambda _: {'status': 'in_progress'}
        self.tick()
        self.restore()
        self.tick()
        self.assertEqual(self.cma.admissions, [self.cma.admissions[0]] * 2)
        self.assertEqual(len(self.cma.commands), 1)
        self.assertEqual(self.ledger.tasks.get('lost')['state'], 'running')

    def test_rate_limit_during_continuation_retries_the_continuation(self):
        self.running('limited-turn', TURN_ERROR)
        self.tick()
        self.now += 120
        self.cma.response = lambda _: {'status': 'failed', 'error': RATE_ERROR}
        self.tick()
        data = self.ledger.tasks.get('limited-turn')['data']
        self.assertEqual(data['turn_continuations'], 1)
        self.assertEqual(data['rate_limit_retries'], 1)
        self.assertEqual(control.admission_command(data)['prompt'], self.cma.admissions[0][1])

    def test_disabled_turn_recovery_and_retired_agent_never_post(self):
        self.running('gone', TURN_ERROR, cleanup={'deleted': True})
        self.tick()
        self.cfg['recovery'] = {'turn_continue_max_attempts': 0}
        self.running('disabled', TURN_ERROR)
        self.tick()
        self.assertEqual([r['state'] for r in self.ledger.tasks.all()], ['failed', 'failed'])
        self.assertFalse(self.cma.admissions or self.cma.creates)

    def test_rate_limit_backoff_survives_restore_and_retains_same_agent(self):
        row = self.running('limited', RATE_ERROR)
        self.tick()
        waiting = self.ledger.tasks.get(row['id'])
        recovery = waiting['data']['recovery']
        self.assertIn(waiting['state'], ACTIVE)
        self.assertEqual(recovery['error_class'], 'rate-limit')
        self.assertEqual(recovery['attempts'], 1)
        self.assertEqual(recovery['next_at'], self.now+60)
        self.assertFalse(self.cma.retired)
        self.restore()
        self.now += 59
        self.tick()
        self.assertFalse(self.cma.admissions)
        self.now += 1
        self.tick()
        second = self.ledger.tasks.get(row['id'])
        self.assertEqual(second['data']['recovery']['attempts'], 2)
        self.assertEqual(second['data']['recovery']['next_at'], self.now+120)
        self.assertEqual(self.cma.admissions[0][:2],
                         (row['data']['agent_id'], row['data']['prompt']))
        self.assertFalse(self.cma.creates)

    def test_rate_limit_configured_cap_requires_operator_and_cleans_up(self):
        self.cfg['recovery'] = {'rate_limit_max_attempts': 1}
        row = self.running('cap', RATE_ERROR)
        self.tick()
        self.now += 60
        self.tick()
        failed = self.ledger.tasks.get(row['id'])
        self.assertEqual(failed['state'], 'failed')
        self.assertEqual(failed['data']['recovery']['status'], 'needs-operator')
        self.assertEqual(failed['data']['recovery']['attempts'], 1)
        self.assertIn('limit', failed['data']['recovery']['reason'])
        self.assertTrue(failed['data']['cleanup']['deleted'])
        self.restore()
        self.tick()
        self.assertEqual(len(self.cma.admissions), 1)

    def test_default_rate_limit_cap_is_five_and_delay_is_bounded(self):
        row = self.running('default-cap', RATE_ERROR)
        self.tick()
        for attempt in range(1, 6):
            row = self.ledger.tasks.get(row['id'])
            self.assertEqual(row['data']['recovery']['attempts'], attempt)
            self.assertLessEqual(row['data']['recovery']['next_at']-self.now, 3600)
            self.now = row['data']['recovery']['next_at']
            self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['recovery']['status'], 'needs-operator')
        self.assertEqual(len(self.cma.admissions), 5)

    def test_pause_and_disabled_kind_defer_rate_retry(self):
        row = self.running('pause', RATE_ERROR)
        self.tick()
        self.now += 60
        self.cfg['paused'] = True
        self.tick()
        self.cfg['paused'] = False
        self.cfg['kinds']['research'] = False
        self.tick()
        self.assertFalse(self.cma.admissions)
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['recovery']['attempts'], 1)

    def test_network_uses_transport_budget_and_marks_exhaustion(self):
        row = self.running('network', TRANSPORT_ERROR)
        self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['transport_retries'], 1)
        self.tick()
        self.tick()
        failed = self.ledger.tasks.get(row['id'])
        self.assertEqual(failed['data']['recovery']['error_class'], 'network')
        self.assertEqual(failed['data']['recovery']['status'], 'needs-operator')
        self.assertEqual(failed['data']['recovery']['attempts'], control.TRANSPORT_RETRIES)
        self.assertEqual(len(self.cma.admissions), control.TRANSPORT_RETRIES)
        self.assertTrue(all('-transport-' in key for _, _, key in self.cma.admissions))

    def test_413_keeps_complete_context_and_requests_local_takeover(self):
        row = self.running('large', SIZE_ERROR)
        original = copy.deepcopy(row['request'])
        self.tick()
        failed = self.ledger.tasks.get(row['id'])
        self.assertEqual(failed['state'], 'failed')
        self.assertEqual(failed['request'], original)
        self.assertEqual(failed['data']['prompt'], row['data']['prompt'])
        self.assertEqual(failed['data']['recovery']['error_class'], 'request-too-large')
        self.assertEqual(failed['data']['recovery']['status'], 'needs-operator')
        self.assertEqual(failed['data']['recovery']['suggested_exit'], 'local-codex')
        self.assertFalse(self.cma.admissions)

    def test_unknown_error_has_rewrite_exit_without_automatic_retry(self):
        row = self.running('unknown', {'code': 'permission_denied', 'message': 'Forbidden'})
        self.tick()
        failed = self.ledger.tasks.get(row['id'])
        self.assertEqual(failed['data']['recovery']['status'], 'needs-operator')
        self.assertEqual(failed['data']['recovery']['suggested_exit'], 'rewrite-task')
        self.assertFalse(self.cma.admissions)

    def test_existing_17_failures_are_classified_once_including_cleaned_agents(self):
        for i in range(14):
            self.legacy('rate-'+str(i), RATE_ERROR)
        for i in range(2):
            self.legacy('size-'+str(i), SIZE_ERROR)
        self.legacy('network', TRANSPORT_ERROR)
        self.cfg['paused'] = True  # Classify while paused; dispatch waits for activation.
        self.cma.response = lambda _: self.fail('Cached errors must avoid a new CMA lookup')
        self.tick()
        rows = self.ledger.tasks.all()
        self.assertEqual(sum(r['state'] == 'queued' for r in rows), 15)
        self.assertEqual(sum(r['data']['recovery']['status'] == 'needs-operator' for r in rows), 2)
        self.assertEqual(self.cma.creates, {})
        revisions = [r['revision'] for r in rows]
        self.restore()
        self.cfg['paused'] = True
        self.tick()
        self.assertEqual([r['revision'] for r in self.ledger.tasks.all()], revisions)
        self.assertEqual(len(self.inventory()['failed_unrecovered']), 2)

    def test_legacy_live_network_uses_original_transport_command(self):
        row = self.legacy('live-network', TRANSPORT_ERROR, deleted=False)
        self.tick()
        self.assertEqual(self.cma.admissions[0][:2],
                         (row['data']['agent_id'], row['data']['prompt']))
        self.assertIn('-transport-', self.cma.admissions[0][2])
        self.assertFalse(self.cma.creates)

    def test_deleted_agent_recovery_uses_new_lifecycle_keys_and_normal_admission(self):
        row = self.legacy('retired', RATE_ERROR, create_key='old-create-key',
                          create_body={'name': 'old'})
        self.tick()
        queued = self.ledger.tasks.get(row['id'])
        self.assertEqual(queued['state'], 'queued')
        self.assertNotIn('agent_id', queued['data'])
        self.assertEqual(queued['data']['execution_history'][0]['response_id'], row['data']['response_id'])
        self.cma.response = lambda _: {'status': 'in_progress'}
        self.now += 60
        self.tick()
        restarted = self.ledger.tasks.get(row['id'])
        self.assertEqual(restarted['state'], 'running')
        self.assertNotEqual(restarted['data']['create_key'], row['data']['create_key'])
        self.assertNotEqual(restarted['data']['command_key'], row['data']['command_key'])
        self.assertEqual(self.cma.admissions[0][1], control.task_prompt(restarted))
        self.assertEqual(restarted['request'], row['request'])
        self.cma.response = lambda _: {'status': 'failed', 'error': SIZE_ERROR}
        self.tick()
        self.assertEqual(self.cma.retire_calls[-1][1],
                         'outreach-retire-'+row['request_hash']+'-execution-rate-limit-1')

    def test_stopped_agent_recovery_restarts_with_new_agent(self):
        row = self.legacy('stopped', RATE_ERROR, deleted=False)
        row = self.ledger.tasks.update(row['id'], row['revision'], 'failed', {
            **row['data'], 'cleanup': {'agent_id': 'agt_stopped', 'stopped': True, 'deleted': False,
                                       'status': 'stopped'}})
        self.tick()
        queued = self.ledger.tasks.get(row['id'])
        self.assertEqual(queued['state'], 'queued')
        self.assertNotIn('agent_id', queued['data'])
        self.assertNotIn('cleanup', queued['data'])
        self.assertEqual(queued['data']['execution_restart'], 'rate-limit-1')
        self.assertFalse(self.cma.admissions)

    def test_scheduled_retry_on_stopped_agent_restarts_after_conflict(self):
        from urllib.error import HTTPError
        row = self.running('conflict', RATE_ERROR)
        retry = {'command_key': 'original-conflict-rate-limit-1', 'source_response_id': 'resp_conflict',
                 'error': RATE_ERROR, 'prompt': row['data']['prompt']}
        data = {**row['data'], 'rate_limit_retries': 1, 'rate_limit_commands': [retry],
                'cleanup': {'agent_id': 'agt_conflict', 'stopped': True, 'deleted': False, 'status': 'stopped'},
                'recovery': {'status': 'retry-scheduled', 'error_class': 'rate-limit', 'attempts': 1,
                             'next_at': self.now-1}}
        row = self.ledger.tasks.update(row['id'], row['revision'], 'admission-unknown', data)

        def conflict(agent_id, prompt, key):
            if agent_id == 'agt_conflict':
                raise HTTPError('fixture', 409, 'Conflict', {}, None)
        self.cma.before_admit = conflict
        self.tick()
        queued = self.ledger.tasks.get(row['id'])
        self.assertEqual(queued['state'], 'queued')
        self.assertEqual(queued['data']['execution_restart'], 'rate-limit-1')
        self.assertEqual(queued['data']['prompt'], row['data']['prompt'])
        self.assertEqual(queued['data']['execution_history'][-1]['agent_id'], 'agt_conflict')
        self.assertNotIn('rate_limit_commands', queued['data'])
        self.cma.response = lambda _: {'status': 'in_progress'}
        self.tick()
        restarted = self.ledger.tasks.get(row['id'])
        self.assertEqual(restarted['state'], 'running')
        self.assertNotEqual(restarted['data']['agent_id'], 'agt_conflict')

    def test_legacy_missing_error_reads_original_response_once(self):
        row = self.legacy('lookup', RATE_ERROR, cached=False)
        calls = []
        self.cma.response = lambda rid: calls.append(rid) or {'status': 'failed', 'error': RATE_ERROR}
        self.tick()
        self.tick()
        self.assertEqual(calls, [row['data']['response_id']])
        self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'queued')

    def test_legacy_lookup_failure_never_replays_or_cleans_up_original(self):
        row = self.legacy('lookup-wait', RATE_ERROR, deleted=False, cached=False)
        self.cma.response = lambda _: (_ for _ in ()).throw(TimeoutError('Unavailable'))
        self.tick()
        self.assertFalse(self.cma.admissions)
        self.assertFalse(self.cma.retired)
        failed = self.ledger.tasks.get(row['id'])
        self.assertEqual(failed['data']['recovery']['status'], 'lookup-pending')
        self.cma.response = lambda _: {'status': 'failed', 'error': RATE_ERROR}
        self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['recovery']['status'], 'retry-scheduled')

    def test_existing_cap_is_not_reset_by_reclassification(self):
        row = self.legacy('exhausted', RATE_ERROR, rate_limit_retries=5)
        self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['recovery']['status'], 'needs-operator')
        self.assertFalse(self.cma.creates)

    def test_missing_stored_prompt_requires_local_takeover(self):
        row = self.legacy('missing-prompt', RATE_ERROR)
        data = dict(row['data'])
        data.pop('prompt')
        self.ledger.tasks.update(row['id'], row['revision'], 'failed', data)
        self.tick()
        recovery = self.ledger.tasks.get(row['id'])['data']['recovery']
        self.assertEqual(recovery['status'], 'needs-operator')
        self.assertEqual(recovery['suggested_exit'], 'local-codex')
        self.assertFalse(self.cma.creates)

    def test_work_exposes_compact_failed_exit_even_before_migration(self):
        row = self.legacy('inventory', SIZE_ERROR)
        item = self.inventory()['failed_unrecovered'][0]
        self.assertEqual(item, {'task_id': row['id'], 'kind': row['kind'], 'owner': row['owner'],
                               'error_class': 'request-too-large', 'attempts': 0,
                               'suggested_exit': 'local-codex'})
        self.assertNotIn('prompt', json.dumps(item))

    def test_rate_retry_checkpoint_and_unknown_admission_reuse_exact_key(self):
        row = self.running('lost', RATE_ERROR)
        self.tick()
        self.now += 60
        calls = []
        admit = self.cma.admit

        def lose_receipt(agent, prompt, key):
            saved = control.Ledger(self.remote, self.folder/'checkpoint')
            try:
                command = saved.tasks.get(row['id'])['data']['rate_limit_commands'][-1]
                self.assertEqual((command['prompt'], command['command_key']), (prompt, key))
            finally:
                saved.tasks.close()
            calls.append((agent, prompt, key))
            admit(agent, prompt, key)
            raise TimeoutError('Synthetic lost receipt')

        (self.folder/'checkpoint').mkdir()
        self.cma.admit = lose_receipt
        self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'admission-unknown')
        self.restore()
        self.cma.admit = admit
        self.cma.response = lambda _: {'status': 'in_progress'}
        self.tick()
        self.assertEqual(self.cma.admissions[-1], calls[0])
        self.assertEqual(len(self.cma.commands), 1)
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['recovery']['attempts'], 1)

    def test_completed_retry_leaves_unrecovered_inventory(self):
        row = self.running('success', RATE_ERROR)
        self.tick()
        result = {'schema_version': 1, 'task_id': row['id'], 'outcome': 'completed',
                  'report': 'Synthetic checked result', 'artifacts': [], 'packet': None}
        self.cma.response = lambda _: {'status': 'completed', 'output': [{'type': 'message',
            'content': [{'type': 'output_text', 'text': json.dumps(result)}]}]}
        self.now += 60
        self.tick()
        recovered = self.ledger.tasks.get(row['id'])
        self.assertEqual(recovered['state'], 'awaiting-review')
        self.assertEqual(recovered['data']['recovery']['status'], 'recovered')
        self.assertEqual(self.inventory()['failed_unrecovered'], [])

    def test_zero_rate_budget_immediately_names_operator_exit(self):
        self.cfg['recovery'] = {'rate_limit_max_attempts': 0}
        row = self.running('no-budget', RATE_ERROR)
        self.tick()
        failed = self.ledger.tasks.get(row['id'])
        self.assertEqual(failed['data']['recovery']['status'], 'needs-operator')
        self.assertEqual(failed['data']['recovery']['attempts'], 0)
        self.assertFalse(self.cma.admissions)

    def test_saved_correction_prompt_is_retained_for_rate_retry(self):
        row = self.running('correction', RATE_ERROR, repairs=[{
            'response_id': 'resp_correction', 'command_key': 'repair-key', 'prompt': 'Exact correction'}])
        self.tick()
        self.cma.response = lambda _: {'status': 'in_progress'}
        self.now += 60
        self.tick()
        self.assertEqual(self.cma.admissions[0][:2], (row['data']['agent_id'], 'Exact correction'))

    def test_deleted_correction_agent_requires_local_takeover(self):
        row = self.legacy('lost-correction', RATE_ERROR, repairs=[{
            'response_id': 'resp_lost-correction', 'command_key': 'repair-key', 'prompt': 'Exact correction'}])
        self.tick()
        recovery = self.ledger.tasks.get(row['id'])['data']['recovery']
        self.assertEqual(recovery['status'], 'needs-operator')
        self.assertEqual(recovery['suggested_exit'], 'local-codex')
        self.assertIn('correction context', recovery['reason'])
        self.assertFalse(self.cma.creates)

    def test_legacy_http_observation_reconciles_original_running_response(self):
        row = self.legacy('observation', None, deleted=False, cached=False)
        row = self.ledger.tasks.update(row['id'], row['revision'], 'failed',
                                      {**row['data'], 'reason': 'HTTPError: HTTP Error 503: Service Unavailable'})
        self.cma.response = lambda _: {'status': 'in_progress'}
        self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'running')
        self.assertFalse(self.cma.admissions)
        self.assertFalse(self.cma.retired)

    def test_parked_unknown_transient_failure_is_reclassified_once(self):
        row = self.legacy('parked', BILLING_BUSY, deleted=False)
        data = {**row['data'], 'recovery': {'status': 'needs-operator', 'error_class': 'unknown',
                                            'attempts': 0, 'suggested_exit': 'rewrite-task'}}
        row = self.ledger.tasks.update(row['id'], row['revision'], 'failed', data)
        self.tick()
        retried = self.ledger.tasks.get(row['id'])
        self.assertIn(retried['state'], ACTIVE)
        self.assertEqual(retried['data']['recovery']['error_class'], 'rate-limit')
        self.assertEqual(retried['data']['recovery']['status'], 'retry-scheduled')
        other = self.legacy('unrelated', {'code': 'permission_denied', 'message': 'no'}, deleted=False)
        other = self.ledger.tasks.update(other['id'], other['revision'], 'failed',
                                         {**other['data'], 'recovery': data['recovery']})
        self.tick()
        self.assertEqual(self.ledger.tasks.get(other['id'])['state'], 'failed')

    def test_classifier_keeps_billing_and_unrelated_permissions_separate(self):
        for error, expected in [
            (TURN_ERROR, 'turn-failed'), (RATE_ERROR, 'rate-limit'), (SIZE_ERROR, 'request-too-large'),
            (TRANSPORT_ERROR, 'network'),
            ({'code': 'AGENT_TURN_FAILED', 'message': 'stream disconnected'}, 'network'),
            ({'code': 'Agent_Turn_Failed', 'message': '402 Payment Required'}, 'credit'),
            ({'code': 'agent_log_capacity_exceeded'}, 'request-too-large'),
            ({'code': 'context_length_exceeded'}, 'request-too-large'),
            ({'code': 'provider_turn_failed', 'message': 'Request too large'}, 'request-too-large'),
            ({'code': 'http_error', 'http_status': 413}, 'request-too-large'),
            ({'code': 'owner_budget_exhausted'}, 'unknown'),
            ({'code': 'agent_turn_failed', 'message': 'stream disconnected before completion: '
              'Transport error: network error: error decoding response body'}, 'network'),
            ({'code': 'agent_turn_failed', 'message': '402 Payment Required: insufficient_credits'}, 'credit'),
            ({'code': 'permission_denied', 'message': RATE_ERROR['message']}, 'unknown'),
            (INPUT_NOT_WRITTEN, 'rate-limit'), (BILLING_BUSY, 'rate-limit'),
        ]:
            with self.subTest(error=error):
                self.assertEqual(control.execution_failure_class(error), expected)


if __name__ == '__main__':
    unittest.main()
