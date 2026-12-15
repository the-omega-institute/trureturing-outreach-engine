"""Synthetic shared-Sandbox admission, recovery and ownership regressions."""
import copy
import unittest
from unittest.mock import patch

from managed import maintenance
from managed.queue import canonical
from managed.sandbox_pool import SandboxPool, group_config, placements, summary, task_group
from test_sandbox_groups import GroupFixture


class SharedSandboxTests(GroupFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.cfg['max_active'] = 40
        self.cfg['sandbox_pool'].update(max_sandboxes=1, agents_per_sandbox=16, groups=[
            {'name': 'mail', 'kinds': ['research', 'reply'], 'max_sandboxes': 1, 'agents_per_sandbox': 8},
            {'name': 'notes', 'kinds': ['shortnote', 'mathesis'], 'host': 'mail', 'agents_per_sandbox': 8},
        ])

    def host(self, count=1):
        entries = self.seed_pool(count)
        for entry in entries:entry.update(group='mail', agents_placed=0)
        self.ledger.tasks.db.execute('UPDATE pipeline_state SET payload=? WHERE key=?',
                                     (canonical(entries), 'sandbox_pool'))
        return entries

    def pool(self, **kwargs):
        pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'], self.cfg['kinds'], **kwargs)
        pool.health(self.cma)
        return pool

    def running(self, name, kind, entry, **data):
        row = self.queue(name, kind)
        return self.ledger.tasks.update(name, row['revision'], 'running', {
            'pool_group': 'notes' if kind == 'shortnote' else 'mail',
            'pool_sandbox_id': entry['sandbox_id'], 'workspace_id': entry['workspace_id'],
            'agent_id': 'agt_'+name, **data})

    def test_validation_and_maintenance_reject_invalid_host_graphs_and_caps(self):
        good = self.cfg['sandbox_pool']
        mail, notes = good['groups']
        cases = [
            ([mail, {**notes, 'max_sandboxes': 1}], 'must not set max_sandboxes'),
            ([mail, {**notes, 'host': 'unknown'}], 'Unknown Sandbox group host'),
            ([mail, {**notes, 'host': 'notes'}], 'must not host itself'),
            ([mail, {**notes, 'host': ''}], 'host must be a nonempty name'),
            ([mail, {**notes, 'host': None}], 'host must be a nonempty name'),
            ([mail, notes, {'name': 'extra', 'kinds': ['daily'], 'host': 'notes'}], 'must not itself be hosted'),
        ]
        for cap in (0, -1, True, 1.5, '8', None):
            cases.append(([mail, {**notes, 'agents_per_sandbox': cap}], 'agents_per_sandbox must be a positive integer'))
        for groups, message in cases:
            with self.subTest(groups=groups):
                config = {**good, 'groups': groups}
                with self.assertRaisesRegex(ValueError, message):group_config(config, self.cfg['kinds'])
                # Maintenance uses the same validator on a complete synthetic config.
                from fixture_config import test_config
                cfg = test_config(); cfg['sandbox_pool'] = config; cfg['kinds'] = self.cfg['kinds']
                with self.assertRaisesRegex(ValueError, message):maintenance.check_config(cfg)
        self.assertEqual(group_config(good, self.cfg['kinds'])[0], {'mail': 1, 'notes': 0})

    def test_twenty_each_admit_eight_each_and_finished_mail_only_frees_mail(self):
        [host] = self.host()
        for index in range(20):self.queue('mail-'+str(index))
        for index in range(20):self.queue('note-'+str(index), 'shortnote')
        self.tick()
        rows = self.ledger.tasks.all()
        self.assertEqual({kind: sum(r['state']=='running' and r['kind']==kind for r in rows)
                          for kind in ('research', 'shortnote')}, {'research': 8, 'shortnote': 8})
        live = [r for r in rows if r['state']=='running']
        for row in live:
            self.assertEqual(row['data']['pool_group'], 'mail' if row['kind']=='research' else 'notes')
            self.assertEqual(row['data']['pool_sandbox_id'], host['sandbox_id'])
        finished = self.ledger.tasks.get('mail-0')
        self.ledger.tasks.update(finished['id'], finished['revision'], 'held',
                                 {**finished['data'], 'cleanup': {'deleted': True}})
        pool = self.pool()
        self.assertEqual(pool.slot(self.ledger.tasks.get('note-8')), (False, None))
        self.assertTrue(pool.slot(self.ledger.tasks.get('mail-8'))[0])
        self.tick()
        self.assertEqual(self.ledger.tasks.get('mail-8')['state'], 'running')
        self.assertEqual(self.ledger.tasks.get('note-8')['state'], 'queued')
        [view] = summary(self.ledger.tasks, config=self.cfg)
        self.assertEqual(view['live_agents_by_group'], {'mail': 8, 'notes': 8})
        self.assertEqual(view['live_agents'], 16)
        self.assertEqual(self.state()[0]['agents_placed'], 17)

    def test_total_ten_obeys_flow_order_and_group_caps(self):
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 10
        self.host()
        for index in range(20):self.queue('mail-'+str(index))
        for index in range(20):self.queue('note-'+str(index), 'shortnote')
        self.tick()
        running = [r for r in self.ledger.tasks.all() if r['state']=='running']
        self.assertEqual([r['id'] for r in running],
                         ['mail-'+str(i) for i in range(8)]+['note-'+str(i) for i in range(2)])

    def test_hosted_creation_serializes_with_host_pending_and_keeps_task_group(self):
        self.cma.create_status = 'queued'
        self.queue('note-a', 'shortnote'); self.queue('note-b', 'shortnote'); self.queue('mail')
        self.tick()
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual(self.ledger.tasks.get('note-a')['data']['pool_group'], 'notes')
        self.restore()
        for operation in self.cma.operations.values():operation['status'] = 'succeeded'
        self.tick()
        [entry] = self.state()
        self.assertEqual(entry['group'], 'mail')
        for name in ('note-a', 'note-b', 'mail'):
            self.assertEqual(self.ledger.tasks.get(name)['data']['pool_sandbox_id'], entry['sandbox_id'])
        self.assertEqual(sum('workspace_id' not in body for body in self.cma.creates.values()), 1)

    def test_host_quota_and_host_pending_make_hosted_task_wait(self):
        [host] = self.host()
        for index in range(8):self.running('busy-'+str(index), 'shortnote', host)
        row = self.queue('note', 'shortnote')
        self.assertEqual(self.pool().slot(row), (False, None))
        self.assertFalse(self.cma.creates)
        # A pending host creation reserves the only Sandbox even when initiated by mail.
        self.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key='sandbox_pool'")
        pending = self.queue('pending')
        self.ledger.tasks.update(pending['id'],pending['revision'],'provisioning',{
            'pool_create': True, 'pool_group': 'mail', 'create_key': 'synthetic-key',
            'pool_create_started_at': self.now})
        self.assertEqual(self.pool().slot(row), (False, None))

    def test_replacement_backoff_and_quota_evidence_use_host_identity(self):
        row = self.queue('note','shortnote')
        pool = self.pool()
        pool.write('sandbox_pool_replacements',[{'synthetic':True}])
        with patch('managed.sandbox_lifecycle.native',return_value=False) as native:
            self.assertEqual(pool.slot(row),(False,None))
        self.assertEqual(native.call_args.kwargs['group'],'mail')
        pool.record_capacity_failure(row)
        self.assertEqual(self.state('sandbox_pool_capacity'),{'groups':{'mail':self.now}})
        pool.clear_capacity_failure(row)
        self.assertEqual(self.state('sandbox_pool_capacity'),{'groups':{}})

    def test_memory_total_limit_and_group_caps_both_apply(self):
        from types import SimpleNamespace
        [host] = self.host()
        self.cfg['sandbox_pool']['groups'][1]['agents_per_sandbox'] = 1
        self.running('note-live','shortnote',host)
        pool = self.pool()
        # The native policy supplies only the total. Group admission stays an overlay.
        pool.memory = SimpleNamespace(admission_limit=lambda entry,rows:2)
        note = self.queue('note','shortnote'); mail = self.queue('mail')
        rows = self.ledger.tasks.all()
        self.assertEqual(pool.slot_decision(note,rows),(False,None,None))
        self.assertTrue(pool.slot_decision(mail,rows)[0])
        self.running('mail-live','research',host)
        self.assertEqual(pool.slot_decision(mail,self.ledger.tasks.all()),(False,None,None))

    def test_paused_host_is_revived_for_hosted_task(self):
        [host] = self.host()
        self.cma.statuses[host['sandbox_id']] = {'status': 'paused'}
        self.queue('note', 'shortnote')
        self.tick()
        self.assertIn(('/api/v1/sandboxes/'+host['sandbox_id']+'/revive', 'POST',
                       'outreach-pool-revive-'+host['sandbox_id']+'-1'), self.cma.calls)
        self.assertFalse(self.cma.creates)
        self.cma.statuses[host['sandbox_id']] = {'status': 'active'}
        self.tick()
        self.assertEqual(self.ledger.tasks.get('note')['data']['pool_group'], 'notes')

    def test_only_hosted_agents_and_queued_work_prevent_idle_retirement(self):
        self.cfg['sandbox_pool']['max_sandboxes'] = 2
        self.cfg['sandbox_pool']['groups'][0]['max_sandboxes'] = 2
        keeper, surplus = self.host(2)
        row = self.running('only-note', 'shortnote', surplus)
        self.now += 6000
        pool = self.pool(); pool.idle(self.cma)
        self.assertEqual(len(pool.entries), 2)
        self.assertEqual(placements(self.ledger.tasks.all(), surplus), 1)
        self.ledger.tasks.update(row['id'],row['revision'],'held',{**row['data'],'cleanup':{'deleted':True}})
        queued = self.queue('queued-note', 'shortnote')
        self.now += 6000
        pool.health(self.cma); pool.idle(self.cma)
        self.assertEqual(len(pool.entries), 2)
        self.ledger.tasks.update(queued['id'],queued['revision'],'failed',{})
        self.now += 600
        pool.health(self.cma); pool.idle(self.cma)
        self.assertEqual([e['sandbox_id'] for e in pool.entries], [keeper['sandbox_id']])

    def test_review_and_reservations_count_in_own_group_and_total(self):
        [host] = self.host()
        self.cfg['sandbox_pool']['groups'][1]['agents_per_sandbox'] = 2
        row = self.running('reviewed', 'shortnote', host)
        row = self.ledger.tasks.update(row['id'],row['revision'],'running',{
            **row['data'], 'hosted_review': {'create_key':'review-key','phase':'creating',
                                            'sandbox_id':host['sandbox_id']}})
        note = self.queue('note', 'shortnote'); mail = self.queue('mail')
        pool = self.pool()
        self.assertEqual(pool.slot(note), (False, None))
        self.assertTrue(pool.slot(mail)[0])
        [view] = summary(self.ledger.tasks,config=self.cfg)
        self.assertEqual(view['live_agents_by_group'], {'mail': 0, 'notes': 2})
        self.assertEqual(view['live_agents'], 2)
        self.cfg['sandbox_pool']['agents_per_sandbox'] = 2
        self.assertEqual(self.pool().slot(mail), (False, None))
        row = self.ledger.tasks.update(row['id'],row['revision'],'held',{
            **row['data'], 'cleanup': {'stopped':True}})
        reserved = self.queue('reserved', 'shortnote')
        self.ledger.tasks.update(reserved['id'],reserved['revision'],'provisioning',{
            'pool_group':'notes','pool_sandbox_id':host['sandbox_id'],'create_key':'reservation-key'})
        self.assertEqual(self.pool().slot(note), (False, None))

    def test_removing_host_preserves_running_group_and_sandbox(self):
        [host] = self.host()
        live = self.running('live-note', 'shortnote', host)
        config = copy.deepcopy(self.cfg['sandbox_pool'])
        config['max_sandboxes'] = 2
        notes = config['groups'][1]; notes.pop('host'); notes['max_sandboxes'] = 1
        self.cfg['sandbox_pool'] = config
        pool = self.pool()
        self.assertEqual(self.ledger.tasks.get(live['id']), live)
        self.assertEqual(pool.entries[0]['group'], 'mail')
        self.assertEqual(task_group(live,pool.kind_groups,()), 'notes')
        [view] = summary(self.ledger.tasks,config=self.cfg)
        self.assertEqual(view['live_agents_by_group'], {'mail':0,'notes':1})
        self.assertEqual(pool.slot(self.queue('new-note','shortnote')), (True,None))

