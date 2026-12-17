"""Synthetic checks for local execution alongside the serialized CMA writer."""
from contextlib import redirect_stderr
import io
import unittest
from unittest.mock import patch

from managed import control, lanes, local_run
from managed.queue import canonical
from managed.sandbox_pool import SandboxPool, group_config, rotate_groups, task_group
from managed.tick import Tick
from test_sandbox_groups import GroupFixture


class LocalKindTests(GroupFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.local = ['shortnote', 'mathesis', 'firstcontact']
        self.cfg.update(kind_quota='equal', followup_lane=True, advance={})
        self.cfg['kinds'].update(reply=True, mathesis=True, firstcontact=True)
        self.pool = self.cfg['sandbox_pool']
        self.pool.update(local_kinds=self.local, prioritize_correspondence_notes=True,
                         groups=[{'name': 'mail', 'kinds': ['reply', 'research'], 'max_sandboxes': 2}])

    def test_validate_local_kinds_and_group_coverage(self):
        lanes.validate(self.cfg)
        for invalid, reason in [
            (None, 'list'), ('shortnote', 'list'), ([{}], 'known'), (['other'], 'known'),
            (self.local * 2, 'duplicate'), (self.local + ['reply'], 'group'),
            (['mathesis'], 'missing'),
        ]:
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, reason):
                lanes.validate({**self.cfg, 'sandbox_pool': {**self.pool, 'local_kinds': invalid}})
        for groups in ({}, {'groups': []}):
            with self.subTest(groups=groups):
                pool = dict(max_sandboxes=1, local_kinds=self.local, **groups)
                group_config(pool, {'shortnote': True})
                with self.assertRaisesRegex(ValueError, 'missing'):
                    lanes.validate({**self.cfg, 'sandbox_pool': pool})
        with self.assertRaisesRegex(ValueError, 'known'):
            lanes.validate({'kinds': {}, 'sandbox_pool': {'local_kinds': ['other']}})

    def test_local_queue_is_untouched_while_mail_admits(self):
        reply = self.queue('mail', 'reply')
        queued = [self.queue('note', 'shortnote', reply_origin_task_id=reply['id']),
                  self.queue('followup', 'mathesis', owner_ids=['scholar']),
                  self.queue('contact', 'firstcontact'), self.queue('new', 'shortnote')]
        self.cfg['max_active'] = 1
        saved = {'units': {'advance': [r['id'] for r in queued]}}
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('tick_deferred', canonical(saved)))
        tick = Tick(540, clock=lambda: 0)
        tick.bind(self.ledger)
        tick.current = 'advance'
        log = io.StringIO()
        with redirect_stderr(log), patch('managed.recording.admission') as decisions:
            self.tick()
            tick.finish()
        self.assertEqual([c.args[0] for c in decisions.call_args_list], ['mail'])
        self.assertEqual(self.ledger.tasks.get('mail')['state'], 'running')
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual(len(self.cma.admissions), 1)
        self.assertEqual([line for line in log.getvalue().splitlines() if 'local-kinds' in line],
                         ['local-kinds queued=4 kinds=firstcontact,mathesis,shortnote'])
        self.assertFalse(tick.pending.get('advance'))
        self.assertFalse(self.state('tick_deferred'))
        rows = self.ledger.tasks.all()
        self.assertEqual([self.ledger.tasks.get(r['id']) for r in queued], queued)
        self.assertEqual({r['id'] for r in local_run.selection(rows, set(self.local))},
                         {r['id'] for r in queued})
        for row in queued:
            self.assertTrue(local_run.executable(row))
            self.assertEqual(local_run.target(rows, row['id']), row)

    def test_local_notes_never_use_reply_slots_or_quota(self):
        note = self.queue('linked', 'shortnote')
        note = self.ledger.tasks.update(note['id'], note['revision'], 'queued', {'pool_group': 'mail'})
        linked = {note['id']}
        pool = SandboxPool(self.ledger, self.pool, self.cfg['kinds'], correspondence=linked)
        self.assertIsNone(task_group(note, pool.kind_groups, linked))
        self.assertFalse(pool.can_admit(note, [note]))
        self.assertEqual(pool.slot(note, cma=self.cma), (False, None))
        self.assertFalse(pool.busy('mail', [note]))
        self.assertEqual(lanes.quotas(self.cfg), {'reply': 6, 'research': 6})
        self.assertFalse(control.lane_demand(note, self.ledger.tasks, self.cfg, [], set()))
        self.assertFalse(self.cma.calls)
        self.pool['groups'] = [dict(name=kind, kinds=[kind], max_sandboxes=1)
                               for kind in ('reply', 'research')]
        first = self.queue('first')
        second = self.queue('second')
        mail = self.queue('other', 'reply')
        rows = [first, note, second, mail]
        saved = {note['id']: 0}
        self.assertEqual(rotate_groups(rows, self.cfg, linked, saved), [first, note, mail, second])
        self.assertEqual(control.dispatch_order(rows, self.cfg, linked, saved), [mail, first, second])

    def test_all_local_queue_uses_no_admission_units_or_reserve(self):
        self.pool.update(local_kinds=list(self.cfg['kinds']), groups=[],
                         prioritize_correspondence_notes=False)
        rows = [self.queue('triage', kind_tag='triage'), self.queue('note', 'shortnote')]
        pool = SandboxPool(self.ledger, self.pool, self.cfg['kinds'])
        self.assertFalse(pool.busy(None, rows))
        self.assertFalse(pool.can_admit(rows[0], rows))
        self.assertEqual(pool.slot(rows[0], cma=self.cma), (False, None))
        tick = Tick(1, clock=lambda: 0)
        tick.bind(self.ledger)
        tick.current = 'advance'
        with patch('managed.recording.admission') as decisions, redirect_stderr(io.StringIO()) as log:
            self.tick()
        decisions.assert_not_called()
        self.assertNotIn('admission-skips', log.getvalue())
        self.assertFalse(tick.pending.get('advance'))
        self.assertFalse(self.cma.calls or self.cma.creates or self.cma.admissions)
        self.assertEqual(self.ledger.tasks.all(), rows)

    def test_queued_local_notes_do_not_keep_surplus_capacity_busy(self):
        self.pool['groups'].append(dict(name='notes', kinds=[], max_sandboxes=1))
        entries = self.seed_pool(3)
        for entry, group in zip(entries, ['mail', 'mail', 'notes']):
            entry.update(group=group, idle_since=self.now - 1000)
        self.ledger.tasks.db.execute('UPDATE pipeline_state SET payload=? WHERE key=?',
                                     (canonical(entries), 'sandbox_pool'))
        row = self.queue('linked', 'shortnote')
        pool = SandboxPool(self.ledger, self.pool, self.cfg['kinds'], correspondence={row['id']})
        pool.health(self.cma)
        pool.idle(self.cma)
        self.assertEqual([entry['group'] for entry in pool.entries], ['mail', 'notes'])
        self.assertEqual([(entry['sandbox_id'], entry['rotated']) for entry in pool.failed],
                         [(entries[1]['sandbox_id'], 'idle')])
        self.assertEqual(self.ledger.tasks.get(row['id']), row)

    def test_unstarted_local_probe_after_capacity_refusal_releases_only_the_reservation(self):
        self.pool['local_kinds'] = ['mathesis', 'firstcontact']
        self.pool['groups'].append(dict(name='notes', kinds=['shortnote'], max_sandboxes=1))
        self.queue('probe', 'shortnote')
        control.CreditGate(self.ledger, self.cfg).observe('prior')
        refused = {'status': 'failed', 'error': 'sandbox limit reached: 10 of 10'}
        with patch.object(self.cma, 'operation', return_value=refused):
            self.tick()
        row = self.ledger.tasks.get('probe')
        self.assertTrue(local_run.executable(row))
        self.assertEqual(self.state('credit_block')['probe_task'], 'probe')
        self.restore()
        self.pool['local_kinds'] = self.local
        self.pool['groups'].pop()
        self.queue('mail', 'reply')
        self.tick()
        self.assertEqual(self.ledger.tasks.get('probe'), row)
        self.assertEqual(self.ledger.tasks.get('mail')['state'], 'running')
        self.assertEqual(self.state('credit_block')['probe_task'], 'mail')

    def test_local_probe_with_uncertain_intent_keeps_its_handle(self):
        row = self.queue('uncertain', 'shortnote')
        row = self.ledger.tasks.update(row['id'], row['revision'], 'queued', {'create_key': 'original'})
        block = {'since': 900, 'last_probe_at': 950, 'probe_task': row['id']}
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('credit_block', canonical(block)))
        self.queue('mail', 'reply')
        self.tick()
        self.assertEqual(self.state('credit_block'), block)
        self.assertEqual(self.ledger.tasks.get(row['id']), row)
        self.assertFalse(local_run.executable(row))
        self.assertFalse(self.cma.creates)

    def test_legacy_hold_requeued_in_place_cannot_fall_through_to_admission(self):
        self.pool['local_kinds'] = [*self.local, 'research']
        self.pool['groups'][0]['kinds'] = ['reply']
        row = self.queue('retry', kind_tag='triage')
        self.ledger.tasks.update(row['id'], row['revision'], 'held',
            {'reason': 'Thread resolution failed: TimeoutError: synthetic timeout'})
        with patch('managed.recording.admission') as decisions:
            self.tick()
        decisions.assert_not_called()
        retry = self.ledger.tasks.get(row['id'])
        self.assertEqual(retry['state'], 'queued')
        self.assertTrue(local_run.executable(retry))
        self.assertFalse(self.cma.creates or self.cma.admissions)

    def test_removed_group_finishes_provisioning_collection_and_cleanup(self):
        self.cma.create_status = 'queued'
        self.queue('existing')
        self.tick()
        existing = self.ledger.tasks.get('existing')
        self.assertEqual(existing['state'], 'provisioning')
        self.assertEqual(existing['data']['pool_group'], 'mail')
        self.restore()
        self.pool.update(local_kinds=[*self.local, 'research'],
                         groups=[{'name': 'replies', 'kinds': ['reply'], 'max_sandboxes': 1}])
        queued = self.queue('new', kind_tag='triage')
        self.cma.operations[existing['data']['operation_id']]['status'] = 'succeeded'
        self.tick()
        running = self.ledger.tasks.get('existing')
        self.assertEqual(running['state'], 'running')
        self.assertEqual(running['data']['pool_group'], 'mail')
        self.assertEqual(self.state()[0]['group'], 'mail')
        self.assertFalse(self.cma.retire_calls)
        self.assertFalse(any(method == 'DELETE' for _, method, _ in self.cma.calls))
        result = dict(schema_version=1, task_id='existing', outcome='completed',
                      report='Checked synthetic result.', artifacts=[], packet=None)
        self.cma.response = lambda _: {'status': 'completed', 'output': [
            {'type': 'message', 'content': [{'type': 'output_text', 'text': canonical(result)}]}]}
        self.tick()
        done = self.ledger.tasks.get('existing')
        self.assertEqual(done['state'], 'awaiting-review')
        self.assertEqual(done['data']['result'], result)
        self.assertTrue(done['data']['cleanup']['deleted'])
        self.assertEqual(self.cma.retire_calls[0][0], running['data']['agent_id'])
        self.assertEqual(self.state('sandbox_pool_cleanup')[0]['rotated'], 'group-removed')
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual(self.ledger.tasks.get('new'), queued)
