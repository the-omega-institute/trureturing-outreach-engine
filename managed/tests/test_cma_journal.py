"""Synthetic crash boundaries against the native SQLite replay path."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from managed import cma_journal
from managed.cma import CMA
from managed.control import Ledger, Releases as ControlReleases, advance
from managed.sandbox_pool import SandboxPool
from managed.queue import GateError, canonical, require
from managed.send_journal import native as send_native
from test_tasks import Releases, request, use_fixture_workflow_revisions
from test_sandbox_pool import PoolCMA
from test_snapshot_prune import RetentionReleases


class Death(BaseException):
    pass


class JournalAssetTests(unittest.TestCase):
    def test_unreferenced_names_pruned_without_receipts(self):
        for sweep in (ControlReleases.prune_journal,ControlReleases.prune_ingested):
            with self.subTest(sweep=sweep.__name__):
                remote = RetentionReleases()
                live, retained, orphan = ['cma-journal-'+c*64+'.json' for c in 'abc']
                other = ['cma-journal-invalid.json','send-journal-'+'d'*64+'.json']
                remote.assets = dict.fromkeys([live,retained,orphan,*other],b'uploaded')
                remote.body = dict(schema_version=2,generation=7,
                                   snapshot=dict(name='state-current.sqlite3',sha256='e'*64),
                                   cma_journal=[dict(name=live,digest=None)],
                                   run_history=[dict(name='state-old.sqlite3',cma_journal=[dict(name=retained)])])
                self.assertEqual(sweep(remote,{}),1)
                self.assertEqual(remote.deleted,[orphan])
                self.assertEqual(set(remote.assets),{live,retained,*other})
                remote.body.pop('cma_journal')
                remote.body.update(schema_version=1,run_history=[])
                self.assertEqual(sweep(remote,{}),2)
                self.assertEqual(set(remote.assets),set(other))

    def test_capacity_prunes_and_retries_once(self):
        remote = ControlReleases('example/synthetic','outreach-control')
        remote._journal_release_id = 7
        limited = {'error':'file_count limited'}
        observed = {'asset':{'id':1},'readback':'synthetic'}
        for retry in (observed,limited):
            with patch('managed.note_chain.call_native',side_effect=[limited,retry]) as upload, \
                    patch.object(remote,'prune_snapshots',return_value=1) as prune:
                if retry == limited:
                    with self.assertRaisesRegex(RuntimeError,'file_count limited'):
                        remote.cma_checkpoint({})
                else:
                    self.assertEqual(remote.cma_checkpoint({}),observed)
                prune.assert_called_once()
                self.assertEqual(upload.call_count,2)
                self.assertEqual(upload.call_args_list[0],upload.call_args_list[1])


class Remote(Releases):
    def __init__(self):
        super().__init__()
        self.full = 0
        self.fail = None
        self.records = []

    def upload(self, path):
        if path.name.startswith('state-'):
            self.full += 1
        super().upload(path)

    def cma_checkpoint(self, receipt):
        self.records.append(receipt)
        if self.fail == 'upload':
            raise TimeoutError('synthetic')
        raw = canonical(receipt)
        sha = hashlib.sha256(raw.encode()).hexdigest()
        name = 'cma-journal-' + sha + '.json'
        self.assets[name] = raw.encode()
        return {'asset':{'id':len(self.records), 'name':name, 'digest':'sha256:' + sha},
                'readback':raw + (' ' if self.fail == 'verify' else '')}


class JournalTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.cfg = {'paused':False, 'kinds':{'research':True}, 'max_active':16, 'agent_template':{},
                    'sandbox_pool':{'max_sandboxes':1,'agents_per_sandbox':16}}
        self.remote = Remote()
        self.cma = PoolCMA()
        self.now = 1000
        self.open()

    def open(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.ledger = Ledger(self.remote, folder, clock=lambda:self.now)
        self.ledger.tasks.clock = lambda:self.now
        self.addCleanup(self.ledger.tasks.close)
        return self.ledger.tasks

    def seed(self, count=1, state='active'):
        tasks = self.ledger.tasks
        entry = dict(sandbox_id='sbx_shared', workspace_id='wks_shared', state=state,
                     created_by_task='seed', idle_since=self.now)
        tasks.db.execute("INSERT INTO pipeline_state VALUES('sandbox_pool',?)", (canonical([entry]),))
        for i in range(count):
            tasks.add(request('job-'+str(i), 'owner-'+str(i)))
        self.ledger.save(force=True)

    def advance(self):
        advance(self.ledger, self.cma, self.cfg, self.ledger.folder, revision='b'*40)

    def test_shared_pass_and_idempotent_replay(self):
        self.seed(8)
        self.advance()
        self.assertEqual(len(self.cma.commands), 8, self.ledger.tasks.get('job-0')['data'].get('last_error'))
        self.assertEqual(self.remote.full, 1)
        self.assertEqual(len(self.remote.body['cma_journal']), 16)
        self.assertEqual(self.remote.body['schema_version'], 2)
        with self.assertRaisesRegex(GateError, 'Unknown control ledger'):
            # Legacy restore gate.
            require(self.remote.body.get('schema_version') == 1, 'Unknown control ledger')
        tasks = self.open()
        rows = tasks.all()
        self.assertEqual(sum(row['state']=='running' for row in rows), 7)
        events = list(tasks.db.execute('SELECT * FROM task_events'))
        self.assertEqual(len(self.ledger.ingestion_receipts()), 16)
        cma_journal.restore(self.ledger, self.remote.body)
        self.assertEqual(tasks.all(), rows)
        self.assertEqual(list(tasks.db.execute('SELECT * FROM task_events')), events)
        self.ledger.save(force=True)
        self.assertEqual(self.remote.full, 2)
        self.assertEqual(self.remote.body['schema_version'], 1)
        self.assertNotIn('cma_journal', self.remote.body)
        self.assertEqual(self.open().all(), rows)

    def crash(self, method, after):
        original = getattr(self.cma, method)
        def lose(*args, **kwargs):
            if after:
                original(*args, **kwargs)
            raise Death()
        with patch.object(self.cma, method, side_effect=lose) as call, self.assertRaises(Death):
            self.advance()
        first = call.call_args
        self.open()
        with patch.object(self.cma, method, wraps=original) as replay:
            self.advance()
        self.assertEqual(replay.call_args, first)

    def test_invalid_pointer_version_pairs(self):
        self.seed()
        self.remote.body['schema_version'] = 2
        with self.assertRaisesRegex(GateError,'Unknown control ledger'):
            self.open()
        self.remote.body.update(schema_version=1, cma_journal=[])
        with self.assertRaisesRegex(GateError,'Unknown control ledger'):
            self.open()

    def test_stale_intent_precedes_even_empty_barrier_and_snapshot(self):
        self.seed()
        tasks = self.ledger.tasks
        row = tasks.get('job-0')
        with patch.object(self.ledger,'save',side_effect=AssertionError('snapshot')):
            with self.assertRaisesRegex(GateError,'CMA intent changed'):
                cma_journal.checkpoint(self.ledger,'create','key',dict(row,request_hash='changed'))
            tasks.update(row['id'],row['revision'],'held',{})
            with self.assertRaisesRegex(GateError,'CMA intent changed'):
                cma_journal.checkpoint(self.ledger,'create','key',row)
        self.assertFalse(self.remote.records)

    def test_no_change_skips_snapshot_and_journal(self):
        self.seed()
        tasks = self.ledger.tasks
        row = tasks.get('job-0')
        cma_journal.checkpoint(self.ledger,'history-retire','first',row)
        self.assertFalse(self.remote.records)
        row = tasks.update(row['id'],row['revision'],'held',{})
        for key in ('second','third'):
            cma_journal.checkpoint(self.ledger,'history-retire',key,row)
        self.assertEqual(len(self.remote.records),1)
        self.assertEqual(self.remote.full,1)

    def test_failure_falls_back_before_create_and_admit(self):
        for stage in ('upload','verify','pointer'):
            with self.subTest(stage=stage):
                self.remote = Remote()
                self.cma = PoolCMA()
                self.open()
                self.seed()
                self.remote.fail = stage
                publish = self.remote.pointer
                def pointer(body,folder):
                    if stage == 'pointer' and 'cma_journal' in body:
                        raise TimeoutError('synthetic')
                    publish(body,folder)
                with patch.object(self.remote,'pointer',side_effect=pointer):
                    self.advance()
                self.assertEqual(self.remote.full,3)
                self.assertEqual(len(self.cma.creates),1)
                self.assertEqual(len(self.cma.commands),1)
                self.assertNotIn('cma_journal', self.remote.body)
                data = self.open().get('job-0')['data']
                self.assertEqual(self.cma.admissions,[(data['agent_id'],data['prompt'],data['command_key'])])

    def test_double_failure_blocks_create(self):
        self.seed()
        self.remote.fail = 'upload'
        self.remote.fail_pointer = True
        self.advance()
        self.assertEqual(self.remote.full,2)
        self.assertFalse(self.cma.creates)
        self.assertFalse(self.cma.admissions)

    def test_corrupt_or_reordered_chain_fails_closed(self):
        self.seed()
        self.advance()
        chain = self.remote.body['cma_journal']
        chain.reverse()
        with self.assertRaises(subprocess.CalledProcessError):
            self.open()
        chain.reverse()
        self.remote.assets[chain[-1]['name']] += b' '
        with self.assertRaises(subprocess.CalledProcessError):
            self.open()

    def test_lost_pointer_acknowledgement_rebases_then_restores_original(self):
        self.seed()
        publish = self.remote.pointer
        def lost(pointer, folder):
            publish(pointer, folder)
            if len(pointer.get('cma_journal', [])) == 2:
                raise TimeoutError('lost pointer acknowledgement')
        with patch.object(self.remote,'pointer',side_effect=lost):
            self.advance()
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual(len(self.cma.admissions),1)
        self.assertEqual(self.remote.full, 2)
        self.assertEqual(self.remote.body['schema_version'],1)
        data = self.open().get('job-0')['data']
        with patch('managed.control.prepare_task_prompt',side_effect=AssertionError('prompt changed')):
            self.advance()
        self.assertEqual(self.cma.admissions, [(data['agent_id'],data['prompt'],data['command_key'])]*2)
        self.assertEqual(len(self.cma.commands),1)
        self.assertEqual(len(self.cma.creates), 1)

    def test_debounce_rebases_chain_and_prune_requires_oldest_coverage(self):
        self.seed()
        self.advance()
        assets = [{**a, 'id':str(a['id'])} for a in self.remote.body['cma_journal']]
        self.assertFalse(self.ledger.save())
        self.now += 46
        self.assertTrue(self.ledger.save())
        self.assertNotIn('cma_journal',self.remote.body)
        receipts = self.ledger.ingestion_receipts()
        self.assertEqual(send_native('prune',assets=assets,covered=receipts,retained={}), [])
        self.assertEqual(send_native('prune',assets=assets,covered=receipts,retained=receipts), assets)

    def test_failed_retire_barrier_keeps_agent(self):
        self.seed()
        tasks = self.ledger.tasks
        row = tasks.get('job-0')
        tasks.update(row['id'], row['revision'], 'held',
                     {'agent_id':'agt_synthetic','pool_sandbox_id':'sbx_shared'})
        self.remote.fail = 'verify'
        self.remote.fail_pointer = True
        self.advance()
        self.assertEqual(self.remote.records[-1]['intent']['action'],'retire')
        self.assertFalse(self.cma.retire_calls)

    def test_failed_history_barrier_leaves_next_entry_due(self):
        self.seed()
        tasks = self.ledger.tasks
        row = tasks.get('job-0')
        tasks.update(row['id'],row['revision'],'verified',
                     {'execution_history':[{'agent_id':'agt_first'},{'agent_id':'agt_second'}]})
        self.remote.fail = 'upload'
        with patch.object(self.remote,'upload',side_effect=TimeoutError('snapshot')):
            self.advance()
        self.assertEqual([r['intent']['action'] for r in self.remote.records],['history-retire']*2)
        self.assertFalse(self.cma.retire_calls)

    def test_untracked_write_requires_snapshot(self):
        self.seed()
        self.ledger.tasks.db.execute("INSERT INTO control_events VALUES('untracked','{}')")
        self.advance()
        self.assertEqual(self.remote.full, 2)
        self.assertEqual(len(self.cma.commands), 1)

    def test_retry_prompt_and_credit_probe_survive(self):
        self.seed()
        tasks = self.ledger.tasks
        row = tasks.get('job-0')
        data = {'agent_id':'agt_synthetic','pool_sandbox_id':'sbx_shared',
                'prompt':'original','command_key':'initial',
                'repairs':[{'prompt':'exact correction\n','command_key':'retry'}]}
        tasks.update(row['id'], row['revision'], 'admitting', data)
        tasks.db.execute("INSERT INTO pipeline_state VALUES('credit_block',?)",
                         (canonical({'probe_task':'job-0','last_probe_at':self.now}),))
        self.crash('admit', True)
        self.assertEqual(self.cma.admissions, [('agt_synthetic','exact correction\n','retry')]*2)
        self.assertEqual(len(self.cma.commands), 1)
        self.assertIn('job-0', self.ledger.tasks.db.execute(
            "SELECT payload FROM pipeline_state WHERE key='credit_block'").fetchone()[0])

    def lifecycle(self, action, after):
        status = 'paused' if action == 'revive' else 'active'
        self.seed(0, status)
        def transition():
            pool = SandboxPool(self.ledger, self.cfg['sandbox_pool'])
            pool.observed['sbx_shared'] = {'status':status}
            pool.revive_wait_seconds = 0
            pool.transition(self.cma, pool.entries[0], action)
        original = self.cma.request
        def lose(*args):
            if after:
                original(*args)
            raise Death()
        with patch.object(self.cma,'request',side_effect=lose) as call, self.assertRaises(Death):
            transition()
        self.assertEqual(self.remote.records[-1]['intent']['key'], call.call_args.args[-1])
        self.open()
        # Even if a stale GET still shows the source state, repeat only the original key.
        with patch.object(self.cma,'request',wraps=original) as retry:
            transition()
        self.assertEqual(retry.call_args, call.call_args)

    def agent_cleanup(self, target, after):
        self.seed()
        tasks = self.ledger.tasks
        row = tasks.get('job-0')
        tasks.update(row['id'], row['revision'], 'held',
                     {'agent_id':'agt_synthetic','pool_sandbox_id':'sbx_shared'})
        self.cma.retire = CMA.retire.__get__(self.cma)
        original = self.cma.request
        effects = []
        status = 'ready'
        def transport(path, method='GET', body=None, key=None):
            nonlocal status
            if '/agents/agt_synthetic' not in path:
                return original(path,method,body,key)
            if method != 'GET':
                crash = method == target and not self.remote.fail
                if not crash or after:
                    effects.append(key)
                    status = 'stopped' if method == 'POST' else 'deleted'
                if crash:
                    raise Death()
            return {'status':status}
        with patch.object(self.cma,'request',side_effect=transport):
            with self.assertRaises(Death):
                self.advance()
            key = self.remote.records[-1]['intent']['key']
            self.open()
            self.remote.fail = 'recovered'
            self.advance()
        self.assertEqual(effects, [key+'-stop',key+'-delete'])
        self.assertTrue(self.ledger.tasks.get('job-0')['data']['cleanup']['deleted'])


def crash_case(method, after):
    def test(self):
        if method in ('pause','revive'):
            return self.lifecycle(method, after)
        if method in ('stop','delete'):
            return self.agent_cleanup('POST' if method=='stop' else 'DELETE', after)
        self.seed()
        if method == 'retire':
            tasks = self.ledger.tasks
            row = tasks.get('job-0')
            tasks.update(row['id'], row['revision'], 'held', {'agent_id':'agt_synthetic',
                         'result':{'report':'preserved'}, 'pool_sandbox_id':'sbx_shared'})
        self.crash(method, after)
        if method != 'retire':
            self.assertEqual(len(self.cma.creates), 1)
            self.assertEqual(len(self.cma.commands), 1)
        else:
            self.assertEqual(self.ledger.tasks.get('job-0')['data']['result']['report'], 'preserved')
    return test


for method in ('create','admit','retire','pause','revive','stop','delete'):
    for when in ('before','after'):
        setattr(JournalTests, 'test_'+when+'_'+method, crash_case(method, when=='after'))
