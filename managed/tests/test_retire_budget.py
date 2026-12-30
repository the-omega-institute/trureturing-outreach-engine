"""Synthetic admission starvation and failed-Sandbox retire cadence regressions."""
from contextlib import redirect_stderr
import hashlib
import io
import unittest
from unittest.mock import patch

from managed import control, recheck, sandbox_lifecycle
from managed.queue import canonical
from managed.sandbox_pool import SandboxPool
from managed.tick import Tick
from test_cma_agent_cleanup import LifecycleCMA
from test_sandbox_pool import PoolFixture
from test_tick_budget import Remote


class RetireBudgetTests(PoolFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.elapsed=0.;self.calls=[]
        self.cfg['advance']={'retire_budget_fraction':0.1}
        # Sandbox cleanup has its own tests and budget. Isolate task retirement
        # here while still running real health observations and task persistence.
        self.sweep=patch.object(SandboxPool,'cleanup_entry')
        self.sweep.start();self.addCleanup(self.sweep.stop)

    def save_state(self,key,value):
        self.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                    (key,canonical(value)))

    def broken(self,sid='sbx_broken'):
        entry={'sandbox_id':sid,'workspace_id':'wks_'+sid,'state':'failed',
               'lifecycle_stall':{'broken':True,'retire_allowed':True},'agents_placed':1}
        self.save_state('sandbox_pool_cleanup',[*self.state('sandbox_pool_cleanup'),entry])
        self.cma.statuses[sid]={'status':'reviving'}
        return entry

    def finished(self,name,entry):
        row=self.queue(name)
        return self.ledger.tasks.update(row['id'],row['revision'],'awaiting-review',{
            'agent_id':'agt_'+name,'response_id':'resp_'+name,
            'pool_sandbox_id':entry['sandbox_id'],'sandbox_id':entry['sandbox_id'],
            'workspace_id':entry['workspace_id'],
            'result':{'schema_version':1,'task_id':name,'outcome':'completed',
                      'report':'Checked synthetic result.','artifacts':[],'packet':None}})

    def timed_tick(self,previous=(),seconds=100):
        tick=Tick(seconds,clock=lambda:self.elapsed);tick.bind(self.ledger)
        tick.current='advance';tick.previous={'advance':list(previous)}
        log=io.StringIO()
        with redirect_stderr(log):
            self.tick();tick.finish();self.ledger.save(force=True)
        return tick,log.getvalue()

    def slow_retire(self,*,timeout=False,seconds=25):
        def retire(agent,key,*args,**kwargs):
            self.calls.append((agent,key));self.elapsed+=seconds
            if timeout:raise TimeoutError('Synthetic retire timeout')
            return {'deleted':False,'status':'stopping','stopped':True}
        self.cma.retire=retire

    def test_empty_group_due_replacement_admits_before_saved_retire_backlog(self):
        self.cfg['sandbox_pool'].update(admission_reserve_seconds=50,groups=[
            {'name':'notes','kinds':['research'],'max_sandboxes':1},
            {'name':'other','kinds':['reply'],'max_sandboxes':3}])
        healthy=self.seed_pool(2)
        for entry in healthy:entry['group']='other'
        self.save_state('sandbox_pool',healthy)
        self.save_state('sandbox_pool_replacements',[{'sandbox_id':'sbx_old','group':'notes'}])
        backlog=[self.finished('done-'+str(i),healthy[0]) for i in range(20)]
        queued=self.queue('replacement')
        self.slow_retire()
        observed=[]
        self.cma.before_admit=lambda *args:observed.append(len(self.calls))
        tick,_=self.timed_tick([r['id'] for r in backlog]+[queued['id']])
        self.assertLessEqual(observed[0],1)  # The 10 s share permits one 25 s call.
        self.assertEqual(self.ledger.tasks.get(queued['id'])['state'],'running')
        self.assertEqual(len(self.cma.creates),1)
        self.assertNotIn('workspace_id',next(iter(self.cma.creates.values())))
        self.assertEqual(self.state('sandbox_pool_replacements'),[])
        self.assertIn('notes',[e.get('group') for e in self.state()])
        self.assertFalse(tick.exhausted)
        self.assertLess(self.elapsed,100)

    def test_empty_group_creation_opportunity_caps_retire_time(self):
        # A later slot gate can temporarily decline. The read-only opportunity
        # must still protect the queue's budget, without claiming any creation.
        self.cfg['sandbox_pool'].update(groups=[
            {'name':'notes','kinds':['research'],'max_sandboxes':1},
            {'name':'other','kinds':['reply'],'max_sandboxes':3}])
        healthy=self.seed_pool()[0];healthy['group']='other'
        self.save_state('sandbox_pool',[healthy])
        self.save_state('sandbox_pool_replacements',[{'sandbox_id':'sbx_old','group':'notes'}])
        backlog=[self.finished('done-'+str(i),healthy) for i in range(10)]
        queued=self.queue('waiting')
        self.slow_retire()
        with patch.object(SandboxPool,'slot',return_value=(False,None)):
            tick,_=self.timed_tick([r['id'] for r in backlog])
        self.assertEqual(len(self.calls),1)  # 25 s crosses the 10 s share once.
        self.assertFalse(tick.exhausted)
        self.assertEqual(self.ledger.tasks.get(queued['id'])['state'],'queued')
        self.assertFalse(self.cma.creates)

    def test_empty_group_due_check_is_read_only_and_respects_creation_gates(self):
        row=self.queue('waiting')
        for next_at,allowed in ((self.now+1,False),(self.now,True)):
            self.save_state('sandbox_pool_replacements',[{'sandbox_id':'sbx_old','group':None,'next_at':next_at}])
            pool=SandboxPool(self.ledger,self.cfg['sandbox_pool'],self.cfg['kinds'])
            before=self.ledger.version()
            self.assertEqual(pool.can_admit(row,self.ledger.tasks.all()),allowed)
            self.assertEqual(self.ledger.version(),before)
            self.assertFalse(self.cma.calls);self.assertFalse(self.cma.creates)
        pending=self.queue('pending')
        self.ledger.tasks.update(pending['id'],pending['revision'],'provisioning',
                                 {'pool_create':True,'pool_create_started_at':self.now})
        self.assertFalse(pool.can_admit(row,self.ledger.tasks.all()))

    def check_one_call_per_sandbox(self,*,timeout,seconds):
        entries=[self.broken('sbx_broken_'+str(i)) for i in range(2)]
        rows=[self.finished('done-'+str(i)+'-'+str(j),entry)
              for i,entry in enumerate(entries) for j in range(3)]
        self.slow_retire(timeout=timeout,seconds=seconds)
        tick,log=self.timed_tick()
        self.assertEqual(len(self.calls),2)
        self.assertEqual(len(tick.retire_deferred),6)
        self.assertEqual(set(tick.pending['advance']),{r['id'] for r in rows})
        self.assertIn('tick-retire deferred=6',log)
        for original in rows:
            cleanup=self.ledger.tasks.get(original['id'])['data']['cleanup']
            self.assertEqual(cleanup.get('cleanup_attempts',0),0)
            self.assertEqual(cleanup['next_at'],self.now+900)
            task=hashlib.sha256(original['id'].encode()).hexdigest()[:10]
            sandbox=hashlib.sha256(original['data']['sandbox_id'].encode()).hexdigest()[:10]
            self.assertIn(f'retire-deferred task={task} sandbox={sandbox} retry_at=',log)
            self.assertNotIn(original['id'],log)
            self.assertNotIn(original['data']['sandbox_id'][-12:],log)
        self.assertEqual(sum('retire_backoff_seconds' in self.ledger.tasks.get(r['id'])['data']['cleanup']
                             for r in rows),2)
        self.restore();self.timed_tick()
        self.assertEqual(len(self.calls),2)

    def test_timeout_fences_each_broken_sandbox_even_when_timeout_is_fast(self):
        self.check_one_call_per_sandbox(timeout=True,seconds=0)

    def test_slow_threshold_fences_each_broken_sandbox(self):
        self.check_one_call_per_sandbox(timeout=False,seconds=recheck.SLOW_SECONDS)

    def test_current_timeout_also_defers_historical_agents_without_attempts(self):
        entry=self.broken();self.finished('current',entry)
        row=self.queue('history')
        self.ledger.tasks.update(row['id'],row['revision'],'verified',{
            'execution_history':[{'agent_id':'agt_old_'+str(i),'sandbox_id':entry['sandbox_id']}
                                 for i in range(3)]})
        self.slow_retire(timeout=True,seconds=0)
        tick,_=self.timed_tick()
        self.assertEqual(len(self.calls),1)
        for entry in self.ledger.tasks.get(row['id'])['data']['execution_history']:
            self.assertEqual(entry.get('cleanup_errors',0),0)
            self.assertEqual(entry['cleanup']['next_at'],self.now+900)
        self.assertEqual(len(tick.retire_deferred),4)

    def test_fence_keeps_revision_of_rows_not_due_or_on_operator_check(self):
        entry=self.broken()
        due=self.finished('due',entry)
        waiting=self.finished('waiting',entry)
        checked=self.finished('checked',entry)
        waiting=self.ledger.tasks.update(waiting['id'],waiting['revision'],'awaiting-review',{
            **waiting['data'],'cleanup':{'deleted':False,'next_at':self.now+3600}})
        checked=self.ledger.tasks.update(checked['id'],checked['revision'],'awaiting-review',{
            **checked['data'],'cleanup':{'deleted':False,'operator_check':{'kind':'cma-agent-cleanup'}}})
        self.slow_retire(timeout=True,seconds=0)
        tick,_=self.timed_tick()
        self.assertEqual(len(self.calls),1)
        self.assertEqual(self.ledger.tasks.get(waiting['id'])['revision'],waiting['revision'])
        self.assertEqual(self.ledger.tasks.get(checked['id'])['revision'],checked['revision'])
        self.assertNotIn(waiting['id'],tick.retire_deferred)
        self.assertNotIn(checked['id'],tick.retire_deferred)
        self.assertEqual(self.calls[0][0],'agt_due')

    def test_exponential_backoff_survives_restore_and_keeps_original_key(self):
        row=self.finished('done',self.broken())
        self.slow_retire(timeout=True,seconds=25)
        for expected in (900,1800,3600,7200,14400,21600,21600):
            self.timed_tick()
            current=self.ledger.tasks.get(row['id'])
            cleanup=current['data']['cleanup']
            self.assertEqual(cleanup['retire_backoff_seconds'],expected)
            self.assertEqual(cleanup['next_at'],self.now+expected)
            self.assertEqual(cleanup['cleanup_attempts'],0)
            self.assertNotIn('operator_check',cleanup)
            self.assertEqual({k:v for k,v in current['data'].items() if k!='cleanup'},row['data'])
            count=len(self.calls)
            self.restore();self.now=cleanup['next_at']-1;self.timed_tick()
            self.assertEqual(len(self.calls),count)
            self.now+=1
        self.assertEqual(len({key for _,key in self.calls}),1)

    def test_healthy_sandbox_keeps_fixed_delay_and_no_tick_fence(self):
        entry=self.seed_pool()[0]
        rows=[self.finished('done-'+str(i),entry) for i in range(2)]
        self.slow_retire()
        tick,_=self.timed_tick()
        self.assertEqual(len(self.calls),2)
        self.assertFalse(tick.retire_deferred)
        for row in rows:
            self.assertNotIn('retire_backoff_seconds',self.ledger.tasks.get(row['id'])['data']['cleanup'])
            self.assertEqual(recheck.next_at(self.ledger.tasks,'retire',row['id'],row['data']['agent_id']),
                             self.now+recheck.RECHECK_SECONDS)
        self.timed_tick();self.assertEqual(len(self.calls),2)
        self.now+=recheck.RECHECK_SECONDS;self.timed_tick()
        self.assertEqual(len(self.calls),4)

    def test_retired_sandbox_agents_use_existing_marked_404_reconciliation(self):
        row=self.finished('done',self.broken())
        self.slow_retire(timeout=True,seconds=0);self.timed_tick()
        self.now=self.ledger.tasks.get(row['id'])['data']['cleanup']['next_at']
        self.restore();self.sweep.stop()
        self.cma=LifecycleCMA({});self.cma.sandbox_status='retired'
        self.timed_tick()
        cleanup=self.ledger.tasks.get(row['id'])['data']['cleanup']
        self.assertTrue(cleanup['deleted'])
        self.assertIn(('/api/v1/agents/agt_done','GET',None),self.cma.calls)
        self.assertTrue(all(method=='GET' for _,method,_ in self.cma.calls))
        self.assertEqual(self.state('sandbox_pool_cleanup'),[])

    def test_result_readback_precedes_slow_retire(self):
        self.remote=Remote();self.ledger.releases=self.remote
        entry=self.seed_pool()[0];entry['stalled']='synthetic'
        self.save_state('sandbox_pool',[entry])
        row=self.finished('artifact',entry)
        self.ledger.tasks.update(row['id'],row['revision'],'running',
                                 {k:v for k,v in row['data'].items() if k!='result'})
        raw=b'synthetic evidence'
        artifact={'release_tag':'outreach-task-artifact','agent_path':'deliverables/evidence.txt',
                  'name':'evidence.txt','role':'evidence','bytes':len(raw),
                  'sha256':hashlib.sha256(raw).hexdigest()}
        result={**row['data']['result'],'artifacts':[artifact]}
        self.cma.response=lambda _: {'status':'completed','output':[{'type':'message','content':[
            {'type':'output_text','text':canonical(result)}]}]}
        self.cma.artifact=lambda *args:raw
        events=[];readback=self.remote.run
        def read(*args):
            value=readback(*args)
            if args[:2]==('release','download'):events.append('readback')
            return value
        self.remote.run=read
        def retire(*args,**kwargs):
            self.assertIn('readback',events)
            events.append('retire');raise TimeoutError('Synthetic timeout after preservation')
        self.cma.retire=retire
        self.timed_tick()
        self.assertEqual(events,['readback','retire'])
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['cleanup']['retire_backoff_seconds'],900)


if __name__=='__main__':unittest.main()
