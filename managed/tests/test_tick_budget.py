"""Offline fake-clock ticks, including restoration of deferred work."""
from contextlib import ExitStack, redirect_stderr
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from fixture_clock import patch_sleep
from fixture_config import use_cli_config
from managed import control, delivery, mathesis_delivery, note_chain, run_log
from managed.queue import canonical, digest
from managed.tick import SaveReserveReached, Tick, units
from test_tasks import CMA, Ledger, Releases, request
from test_tasks import use_fixture_workflow_revisions


class Clock:
    def __init__(self):self.now=100
    def __call__(self):return self.now
    def advance(self,seconds):self.now+=seconds


class Remote(Releases):
    repo='fixture/repo'
    upload_retained=control.Releases.upload_retained
    def __init__(self):super().__init__();self.files={};self.downloaded=[]
    def ensure(self):pass
    def prune_snapshots(self,*args,**kwargs):pass
    def prune_logs(self,*args,**kwargs):pass
    def evict_oldest_log(self,*args):return 0
    def prune_ingested(self,receipts=None):pass
    def download(self,name,folder):
        self.downloaded.append(name)
        return super().download(name,folder)
    def preserve_task(self,path,tag):self.files[tag,path.name]=path.read_bytes()
    def run(self,*args):
        folder=Path(args[args.index('--dir')+1]);name=args[args.index('--pattern')+1]
        (folder/name).write_bytes(self.files[args[2],name])


class Worker(CMA):
    def __init__(self,clock):
        super().__init__();self.clock=clock;self.reads=[];self.cost=0
        self.completed=False;self.artifacts=False;self.artifact_reads=[]
    def response(self,response_id):
        name=response_id.removeprefix('resp_');self.reads.append(name);self.clock.advance(self.cost)
        if not self.completed:return {'status':'in_progress'}
        artifacts=[]
        if self.artifacts:
            raw=b'PRIVATE ATTACHMENT'
            artifacts=[{'name':'proof.txt','agent_path':'deliverables/proof.txt','role':'evidence',
                        'release_tag':'outreach-task-'+name,'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}]
        result={'schema_version':1,'task_id':name,'outcome':'completed','report':'PRIVATE REPORT',
                'packet':None,'artifacts':artifacts}
        return {'status':'completed','output':[{'type':'message','content':[{'type':'output_text','text':canonical(result)}]}]}
    def artifact(self,*args):
        self.artifact_reads.append(args[0]);self.clock.advance(22)
        return b'PRIVATE ATTACHMENT'


class TickBudgetTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.temp=tempfile.TemporaryDirectory();self.folder=Path(self.temp.name)
        self.clock=Clock();self.remote=Remote();self.cma=Worker(self.clock)
        (self.folder / 'tables').mkdir()
        (self.folder / 'tables/contacts.json').write_text('{"contacts": []}')
        (self.folder / 'tables/refusals.json').write_text('{"refusals": []}')

    def tearDown(self):self.temp.cleanup()

    def seed(self,names,state='running'):
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder)
            try:
                for name in names:
                    row=ledger.tasks.add(request(name,name))
                    if state!='queued':
                        ledger.tasks.update(name,row['revision'],state,{'agent_id':'agt_'+name,'response_id':'resp_'+name})
                ledger.save(force=True)
            finally:ledger.tasks.close()

    def rows(self):
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder)
            try:return {r['id']:r for r in ledger.tasks.all()}
            finally:ledger.tasks.close()

    def run_tick(self,seconds=600,mail=None,mailbox=None,reconcile=None):
        log=io.StringIO();forced=[];save=Ledger.save
        def record_save(ledger,force=False,**kwargs):
            forced.append(force)
            return save(ledger,force,**kwargs)
        output=self.folder/'status.json'
        with ExitStack() as stack:
            stack.enter_context(redirect_stderr(log))
            stack.enter_context(patch.dict('os.environ',{'GITHUB_ACTIONS':'true','OUTREACH_TICK_BUDGET_SECONDS':str(seconds)}))
            stack.enter_context(patch.object(Ledger,'save',record_save))
            for name,kwargs in {
                'managed.control.ROOT':{'new':self.folder},
                'managed.control.Releases':{'return_value':self.remote},
                'managed.control.CMA':{'return_value':self.cma},
                'managed.control.Tick':{'side_effect':lambda:Tick(clock=self.clock)},
                'managed.mailbox.configured':{'return_value':mailbox},
                'managed.pipeline.reconcile':{'side_effect':reconcile},'managed.pipeline.status':{'return_value':{}},
            }.items():stack.enter_context(patch(name,**kwargs))
            if mail:stack.enter_context(patch('managed.delivery.advance',side_effect=mail))
            self.assertIsNone(control.main(['--output',str(output),'tick']))
        self.assertTrue(forced[-1], 'The final save must be forced')
        return log.getvalue(),json.loads(output.read_text())

    def approve(self,ledger,name,kind='reply',route='auto',packet=None):
        row=ledger.tasks.add(request(name,name,kind))
        result={'outcome':'completed','report':'Checked result','routing':{'mail':route}}
        if packet is not None:result['packet']=packet
        if kind == 'shortnote':
            result.update(formalization_gaps=[], value_assessment={
                'verdict': 'substantial', 'reasons': 'Resolves the general case.'})
        row=ledger.tasks.update(name,row['revision'],'awaiting-review',{
            'agent_id':'agt_'+name,'response_id':'resp_'+name,'result':result})
        envelope={'binding':ledger.tasks.review_binding(row),'reviewer':'local-claude-loop',
                  'verdict':'PASS','reason':'Checked exact result','evidence_ref':'private:fixture'}
        envelope['signature']=hmac.new(b'fixture-key',canonical(envelope).encode(),hashlib.sha256).hexdigest()
        return ledger.tasks.verdict(envelope,'fixture-key')

    def test_approved_rows_route_before_expensive_work_even_with_exhausted_budget(self):
        for exhausted in (False,True):
            with self.subTest(exhausted=exhausted),tempfile.TemporaryDirectory() as folder:
                ledger=Ledger(Remote(),folder);self.addCleanup(ledger.tasks.close)
                tick=Tick(5,self.clock);tick.bind(ledger)
                worker=Worker(self.clock);worker.cost=6
                for i in range(40):
                    row=ledger.tasks.add(request('live-'+str(i),'live-'+str(i)))
                    ledger.tasks.update(row['id'],row['revision'],'running',{
                        'agent_id':'agt_'+row['id'],'response_id':'resp_'+row['id']})
                approved={}
                for i in range(20):
                    kind,route,expected=[('reply','auto','awaiting-mailbox'),
                        ('reply','owner','owner-draft'),('firstcontact','none','no-reply'),
                        ('shortnote','none','handoff-ready'),('mathesis','none','handoff-ready')][i%5]
                    name='approved-'+str(i)
                    approved[name]=(self.approve(ledger,name,kind,route),expected)
                if exhausted:self.clock.advance(5)
                config={'paused':True,'kinds':{},'max_active':24,'agent_template':{}}
                control.advance(ledger,worker,config,folder)
                for name,(before,expected) in approved.items():
                    after=ledger.tasks.get(name)
                    self.assertEqual(after['state'],expected,name)
                    self.assertEqual(after['data']['result'],before['data']['result'])
                    self.assertEqual(after['data']['review'],before['data']['review'])
                self.assertGreaterEqual(self.clock(),tick.deadline)
                self.assertEqual(worker.reads,[] if exhausted else ['live-0'])
                self.assertEqual(worker.retired,[])

    def test_approved_gates_and_unexpected_exception_handling_survive_exhaustion(self):
        gates=['managed.pipeline.source_gate','managed.automation.parent_gate',
               'managed.automation.paper_gate','managed.automation.owner_gate',
               'managed.thread_staging.gate','managed.control.firstcontact_gate']
        for failure in [*gates,'unexpected']:
            with self.subTest(failure=failure),tempfile.TemporaryDirectory() as folder,ExitStack() as stack:
                ledger=Ledger(Remote(),folder);stack.callback(ledger.tasks.close)
                self.approve(ledger,'approved','firstcontact')
                tick=Tick(0,self.clock);tick.bind(ledger)
                for gate in gates:
                    stack.enter_context(patch(gate,side_effect=ValueError('Policy changed') if gate==failure else None))
                if failure=='unexpected':
                    stack.enter_context(patch('managed.automation.approved_route',side_effect=RuntimeError('Routing failed')))
                control.advance(ledger,Worker(self.clock),{'paused':True,'kinds':{}},folder)
                row=ledger.tasks.get('approved')
                if failure=='unexpected':
                    self.assertEqual(row['state'],'approved')
                    self.assertEqual(row['data']['last_error'],'RuntimeError: Routing failed')
                else:
                    self.assertEqual(row['state'],'held')
                    self.assertEqual(row['data']['reason'],'Policy changed')

    def test_note_chain_runs_once_before_pipeline_derivation(self):
        self.seed([])
        with patch('managed.note_chain.advance') as chain:
            self.run_tick(600)
        self.assertEqual(chain.call_count, 1)

    def test_shadow_overrun_does_not_spend_reconcile_slice_in_same_tick(self):
        self.seed([])
        calls = []
        def chain(ledger, config, root, folder):
            calls.append('shadow')
            # A cooperative operation may overrun. Reconcile must still start
            # its dedicated deadline after that operation, even on a tiny tick.
            self.clock.advance(40)
        def reconcile(ledger, config, root, revision):
            calls.append('reconcile')
            self.assertEqual(ledger.tick.current, 'pipeline')
            self.assertGreater(ledger.tick.limit(), self.clock())
            self.assertTrue(ledger.tick.allow('pipeline-notes', 'synthetic-legacy-note'))
        with patch('managed.note_chain.advance', side_effect=chain):
            self.run_tick(5, reconcile=reconcile)
        self.assertEqual(calls, ['shadow', 'reconcile'])

    def test_sent_events_keeps_one_page_when_advance_and_delivery_use_their_slices(self):
        self.seed([])
        box=Mock(settings={'reconciled':True,'live_since':'2026-11-01T00:00:00Z'})
        box.verify_owner.return_value='owner@example.invalid'
        def page(*args):
            self.clock.advance(30)
            return [],'next-page'
        box.sent_events_page.side_effect=page
        def drain(ledger,*args,**kwargs):
            self.clock.advance(max(0,ledger.tick.limit()-self.clock()))
        with patch('managed.control.advance',side_effect=drain), \
                patch('managed.mailbox.intake'), \
                patch('managed.mathesis_delivery.advance',side_effect=drain), \
                patch('managed.sent_events.record_page',return_value=0), \
                patch('managed.sent_events.registry.render'), \
                patch('managed.sent_events.tables_need_push',return_value=True), \
                patch('managed.sent_events.commit_tables') as commit:
            for i in range(2):
                log,_=self.run_tick(600,mail=drain,mailbox=box)
                self.assertEqual(box.sent_events_page.call_count,i+1)
                self.assertIn('"pages": 1, "status": "deferred"',log)
                self.assertEqual(commit.call_count,i+1)
        self.assertIsNone(box.sent_events_page.call_args_list[0].args[2])
        self.assertEqual(box.sent_events_page.call_args_list[1].args[2],'next-page')

    def test_deferred_cleanup_gets_a_turn_before_live_polling_after_restore(self):
        self.seed(['live']);self.cma.cost=6
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder)
            try:
                row=ledger.tasks.add(request('cleanup','cleanup'))
                ledger.tasks.update(row['id'],row['revision'],'awaiting-review',{
                    'agent_id':'agt_cleanup','result':{'report':'Checked'},
                    'cleanup':{'stopped':True,'status':'deleting'}})
                ledger.save(force=True)
            finally:ledger.tasks.close()
        self.run_tick(5)
        self.assertEqual(self.cma.reads,['live'])
        self.assertEqual(self.cma.retired,[])
        self.run_tick(5)
        self.assertIn('agt_cleanup',self.cma.retired)
        self.assertTrue(self.rows()['cleanup']['data']['cleanup']['deleted'])

    def test_deferred_historical_cleanup_joins_the_same_fair_queue(self):
        self.seed(['live']);self.cma.cost=6
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder)
            try:
                row=ledger.tasks.add(request('finished','finished'))
                ledger.tasks.update(row['id'],row['revision'],'verified',{
                    'execution_history':[{'agent_id':'agt_previous'}]})
                ledger.save(force=True)
            finally:ledger.tasks.close()
        self.run_tick(5)
        self.assertEqual(self.cma.retired,[])
        self.run_tick(5)
        self.assertIn('agt_previous',self.cma.retired)
        self.assertTrue(self.rows()['finished']['data']['execution_history'][0]['cleanup']['deleted'])

    def test_main_logs_phases_and_only_slow_task_steps(self):
        self.seed(['slow','fast']);self.cma.cost=21
        original=self.cma.response
        def response(identity):
            self.cma.cost=21 if identity=='resp_slow' else 20
            return original(identity)
        self.cma.response=response
        log,_=self.run_tick()
        phases=[line.split()[1] for line in log.splitlines() if line.startswith('tick-phase ')]
        for name in ('snapshot-full','snapshot-journal'):
            self.assertEqual(phases.count(name),1)
            self.assertRegex(log,rf'tick-phase {name} \d+\.\d{{3}}s units=\d+')
        for name in ['restore','ingest','mailbox-intake','pipeline','advance','credit-recovery',
                     'pool-health','firstcontact-history','automation','delivery','mathesis','maintenance','final-save']:
            self.assertEqual(phases.count(name),1,name)
        self.assertIn('tick-slow slow result 21.000s',log)
        self.assertNotIn('tick-slow fast',log)

    def test_sent_events_follow_delivery_and_failure_does_not_stop_tick(self):
        self.seed([])
        calls=[]
        def fail(*args,**kwargs):
            calls.append('sent-events')
            raise RuntimeError('Synthetic mailbox failure')
        with patch('managed.sent_events.reconcile',side_effect=fail), \
                patch('managed.mathesis_delivery.advance',side_effect=lambda *args,again=False,**kwargs:
                      calls.append('mathesis-again' if again else 'mathesis')):
            log,status=self.run_tick(mail=lambda *args:calls.append('delivery'))
        self.assertEqual(calls,['delivery','sent-events','mathesis','mathesis-again'])
        self.assertIn('"status": "error"',log)
        self.assertIn('tick-phase final-save',log)
        self.assertIn({'connector':'sent-events','error':'RuntimeError'},status['connector_errors'])

    def test_sent_forced_save_failure_prevents_commit_and_later_tick_stages_run(self):
        self.seed([])
        calls=[];save=Ledger.save;failed=[]
        box=Mock(settings={'reconciled':True,'live_since':'2026-11-01T00:00:00Z'})
        box.verify_owner.return_value='owner@example.invalid'
        box.sent_events_page.return_value=([],None)
        def fail_intent(ledger,force=False,**kwargs):
            if force and not failed and ledger.tasks.db.execute(
                    "SELECT 1 FROM pipeline_state WHERE key='sent-events-pending'").fetchone():
                failed.append(True)
                raise TimeoutError('Synthetic checkpoint failure')
            return save(ledger,force,**kwargs)
        with patch.object(Ledger,'save',fail_intent), \
                patch('managed.mailbox.intake'), \
                patch('managed.sent_events.record_page',return_value=1), \
                patch('managed.sent_events.registry.render'), \
                patch('managed.sent_events.commit_tables') as commit, \
                patch('managed.mathesis_delivery.advance',side_effect=lambda *args,again=False,**kwargs:
                      calls.append('mathesis-again' if again else 'mathesis')):
            log,status=self.run_tick(mail=lambda *args:calls.append('delivery'),mailbox=box)
        self.assertEqual(failed,[True])
        commit.assert_not_called()
        self.assertEqual(calls,['delivery','mathesis','mathesis-again'])
        self.assertIn('tick-phase final-save',log)
        self.assertIn({'connector':'sent-events','error':'TimeoutError'},status['connector_errors'])

    def test_exhaustion_finishes_result_preservation_then_saves_and_succeeds(self):
        self.seed(['a','b']);self.cma.cost=2;self.cma.completed=True;self.cma.artifacts=True
        log,status=self.run_tick(5)
        self.assertEqual(self.cma.reads,['a'])
        self.assertEqual(self.cma.artifact_reads,['agt_a'])
        self.assertEqual(self.remote.files['outreach-task-a','proof.txt'],b'PRIVATE ATTACHMENT')
        rows=self.rows()
        self.assertEqual(rows['a']['state'],'awaiting-review')
        self.assertEqual(rows['a']['data']['result']['artifacts'][0]['name'],'proof.txt')
        self.assertEqual(rows['b']['state'],'running')
        self.assertFalse(self.cma.retired, 'Retirement is a separate unit after result preservation')
        self.assertIn('tick-budget exhausted after 24.000s; deferred ',log)
        self.assertIn('tick-phase final-save ',log)
        self.assertEqual(status['counts'],{'awaiting-review':1,'running':1})
        for private in ['PRIVATE ATTACHMENT','PRIVATE REPORT','deliverables/proof.txt']:
            self.assertNotIn(private,log)

    def test_result_window_defers_later_completions_to_next_tick(self):
        self.seed(['a','b','c']);self.cma.cost=2;self.cma.completed=True;self.cma.artifacts=True
        with patch.dict('os.environ',{'OUTREACH_RESULT_BUDGET_SECONDS':'10'}):
            self.run_tick(600)
        rows=self.rows()
        self.assertEqual(rows['a']['state'],'awaiting-review')
        self.assertEqual(rows['b']['state'],'running')
        self.assertEqual(rows['c']['state'],'running')
        self.assertEqual(self.cma.artifact_reads,['agt_a'])

    def test_deferred_tasks_precede_previously_polled_tasks_after_restore(self):
        self.seed(['a','b','c']);self.cma.cost=6
        for expected in ['a','b','c']:
            self.run_tick(5)
            self.assertEqual(self.cma.reads[-1],expected)
        self.assertEqual(self.cma.reads,['a','b','c'])
        self.assertTrue(all(r['state']=='running' for r in self.rows().values()))

    def test_later_phases_get_priority_over_another_result_batch(self):
        self.seed(['a','b']);self.cma.cost=6;delivered=[]
        def mail(ledger,*args):
            for row in units(ledger,'delivery',[ledger.tasks.get('b')]):
                delivered.append(row['id'])
        # Delivery now has a floor; a zero reserve leaves only the rotation under test.
        with patch.dict('os.environ',{'OUTREACH_DELIVERY_RESERVE_SECONDS':'0'}):
            self.run_tick(5,mail)
            self.assertEqual(delivered,[])
            log,_=self.run_tick(5,mail)
        self.assertEqual(delivered,['b'])
        self.assertLess(log.index('tick-phase delivery '),log.index('tick-phase advance '))

    def test_create_finishes_but_admission_waits_for_next_tick(self):
        self.seed(['a'],state='queued');original=self.cma.create
        def create(*args):
            # Even a provision started with the reserve can overrun.
            self.clock.advance(601)
            return original(*args)
        self.cma.create=create
        with patch('managed.sandbox_pool.SandboxPool',return_value=None):self.run_tick()
        row=self.rows()['a']
        self.assertEqual(len(self.cma.creates),1)
        self.assertEqual(row['state'],'admitting')
        self.assertEqual(row['data']['agent_id'],'agt_test')
        self.assertFalse(self.cma.commands)
        self.assertFalse(self.cma.reads)

    def test_ingest_drains_deferred_assets_without_redownloading_accepted_bytes(self):
        for name in ['a','b','c']:
            self.remote.assets['request-'+name+'.json']=canonical(request(name,name)).encode()
        download=self.remote.download
        def slow_download(name,folder):
            if name.startswith('request-'):self.clock.advance(6)
            return download(name,folder)
        self.remote.download=slow_download
        for count in [1,2,3]:
            self.run_tick(5)
            self.assertEqual(len(self.rows()),count)
        self.assertEqual([n for n in self.remote.downloaded if n.startswith('request-')],
                         ['request-a.json','request-b.json','request-c.json'])

    def test_mailbox_intake_retains_work_after_its_slice_when_ingest_exhausts_setup(self):
        self.remote.assets['request-bad.json']=b'{invalid json'
        download=self.remote.download
        def slow_download(name,folder):
            if name=='request-bad.json':self.clock.advance(85)
            return download(name,folder)
        self.remote.download=slow_download
        box=Mock(settings={'reconciled':True,'live_since':'2020-01-01T00:00:00Z'})
        box.verify_owner.return_value='owner@example.invalid'
        received = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        box.messages.return_value=[{'id':name,'conversationId':name,'internetMessageId':f'<{name}@example.invalid>',
                                    'receivedDateTime':received} for name in ('first','second')]
        def slow_thread(conversation):
            self.clock.advance(60)
            return []
        box.research_thread.side_effect=slow_thread
        with patch.dict('os.environ',{'OUTREACH_INTAKE_RESERVE_SECONDS':'60'}), \
                patch('managed.control.refresh_oracle_capacity') as oracle, \
                patch('managed.sent_events.advance',return_value={}):
            log,status=self.run_tick(mailbox=box)
        oracle.assert_not_called()
        box.research_thread.assert_called_once_with('first')
        self.assertIn('tick-phase mailbox-intake 60.000s units=2',log)
        self.assertEqual(status['connector_errors'],[])
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder)
            try:
                mailbox=json.loads(ledger.tasks.db.execute(
                    "SELECT payload FROM pipeline_state WHERE key='mailbox'").fetchone()[0])
                self.assertEqual([(m['id'],m['intake_reason']) for m in mailbox['unmapped']],
                                 [('first','Inbox message missing from conversation readback; retained'),
                                  ('second','tick budget; retained')])
            finally:ledger.tasks.close()

    def test_empty_inbox_releases_intake_reserve_before_advance(self):
        box=Mock(settings={'reconciled':True,'live_since':'2020-01-01T00:00:00Z'})
        box.verify_owner.return_value='owner@example.invalid'
        box.messages.return_value=[]
        advance_limits=[]
        def observe_advance(ledger,*args,**kwargs):
            tick=ledger.tick
            self.assertIn('mailbox-intake',tick.finished)
            held=sum(tick.reserves.get(stage,0) for stage in ('delivery','mathesis','sent-events','automation'))
            advance_limits.append((tick.limit(),tick.deadline-held))
        with patch('managed.control.advance',side_effect=observe_advance), \
                patch('managed.control.refresh_oracle_capacity'), \
                patch('managed.sent_events.advance',return_value={}):
            _,status=self.run_tick(mailbox=box)
        box.messages.assert_called_once()
        self.assertEqual(status['connector_errors'],[])
        self.assertEqual(len(advance_limits),1)
        self.assertEqual(*advance_limits[0])

    def test_expired_budget_never_starts_mail_or_mathesis_operations(self):
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder);tick=Tick(0,self.clock);tick.bind(ledger)
            try:
                packet=json.loads((Path(__file__).parent/'fixtures/letter.json').read_text())
                row=self.approve(ledger,'mail',packet=packet)
                ledger.tasks.update(row['id'],row['revision'],'awaiting-mailbox',row['data'])
                row=ledger.tasks.add(request('math','math','mathesis'))
                ledger.tasks.update(row['id'],row['revision'],'handoff-ready',
                                    {'mathesis_delivery':{'phase':'ready','envelope':{}}})
                config={'paused':False,'kinds':{'reply':True,'mathesis':True},'mathesis':{'mode':'deliver'}}
                from unittest.mock import Mock
                box=Mock();client=Mock()
                delivery.advance(ledger,config,self.folder,box)
                mathesis_delivery.advance(ledger,config,control.ROOT,folder,client=client)
                self.assertFalse(box.mock_calls);self.assertFalse(client.mock_calls)
                self.assertIn('mail',tick.pending['delivery'])
                self.assertIn('math',tick.pending['mathesis'])
            finally:ledger.tasks.close()

    def test_mail_preflight_can_finish_without_starting_a_write_after_deadline(self):
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder);tick=Tick(5,self.clock);tick.bind(ledger)
            try:
                packet=json.loads((Path(__file__).parent/'fixtures/letter.json').read_text())
                row=self.approve(ledger,'mail',packet=packet)
                ledger.tasks.update(row['id'],row['revision'],'awaiting-mailbox',row['data'])
                box=Mock()
                def preflight(*args):self.clock.advance(6);return {}
                box.preflight.side_effect=preflight
                delivery.advance(ledger,{'paused':False,'kinds':{'reply':True}},self.folder,box)
                self.assertEqual(box.preflight.call_count,1)
                self.assertFalse(box.submit.called);self.assertFalse(box.save_draft.called)
                self.assertIn('mail',tick.pending['delivery'])
                self.assertNotIn('draft_intent',ledger.tasks.get('mail')['data'])
            finally:ledger.tasks.close()

    def test_reserved_stage_keeps_its_slice_until_it_runs(self):
        clock=Clock();tick=Tick(100,clock);tick.stages=['delivery','advance']
        tick.reserve('advance',30)
        tick.current='delivery';clock.advance(69)
        self.assertTrue(tick.allow('delivery','a'))
        clock.advance(1)
        self.assertFalse(tick.allow('delivery','b'))
        self.assertEqual(tick.pending['delivery'],['b'])
        tick.finished.add('delivery');tick.current='advance'
        self.assertTrue(tick.allow('advance','c'))
        clock.advance(29)
        self.assertTrue(tick.allow('advance','d'))
        clock.advance(1)
        self.assertFalse(tick.allow('advance','e'))

    def test_two_reserves_keep_delivery_time_after_advance(self):
        clock=Clock();tick=Tick(100,clock);tick.stages=['advance','delivery']
        tick.reserve('advance',30);tick.reserve('delivery',15)
        tick.current='intake';clock.advance(55)
        self.assertFalse(tick.allow('intake','x'))
        tick.current='advance';self.assertTrue(tick.allow('advance','a'))
        clock.advance(30);self.assertFalse(tick.allow('advance','b'))
        tick.finished.add('advance');tick.current='delivery'
        self.assertTrue(tick.allow('delivery','send'))

    def test_ingest_keeps_a_floor_when_stage_reserves_exceed_the_budget(self):
        # 2026-12-05: with mail waiting, the reserves summed past the budget and
        # ingest ran 0 units on consecutive ticks, so signed reviews stayed unread.
        observed=[]
        def observe(ledger,review_secret=None,mailbox=None,*,config=None):
            tick=ledger.tick
            observed.append((tick.current,tick.allow('setup','ingest-list'),
                             tick.deadline-sum(tick.reserves[s] for s in ('advance','delivery'))<self.clock()))
            return []
        with patch('managed.control.stage_reserves',return_value={'advance':300,'delivery':300}), \
                patch.object(Ledger,'ingest',autospec=True,side_effect=observe), \
                patch('managed.control.refresh_oracle_capacity'):
            log,status=self.run_tick(seconds=540)
        self.assertEqual(observed,[('ingest',True,True)])
        self.assertIn('tick-phase ingest',log)

    def test_delivery_keeps_a_floor_when_later_reserves_exhaust_shared_time(self):
        # 2026-12-05: delivery ran before advance and mathesis in the rotation; their
        # held reserves left it no shared time and reviewed letters were never sent.
        observed=[]
        def mail(ledger,*args,**kwargs):
            tick=ledger.tick
            self.clock.advance(300)  # setup and earlier stages used most of the shared time
            shared=tick.deadline-sum(s for k,s in tick.reserves.items()
                                     if k!='delivery' and k not in tick.finished and k not in tick.unheld)
            observed.append((tick.current,shared<self.clock(),tick.allow('delivery','send')))
        with patch('managed.control.stage_reserves',return_value={'delivery':100,'mathesis':300}), \
                patch('managed.control.refresh_oracle_capacity'):
            self.run_tick(seconds=540,mail=mail)
        self.assertEqual(observed,[('delivery',True,True)])

    def test_ingest_reserve_default_and_validation(self):
        with patch.dict('os.environ',{},clear=True):
            self.assertEqual(control.ingest_reserve(540),54)
            self.assertEqual(control.ingest_reserve(1000),60)
        with patch.dict('os.environ',{'OUTREACH_INGEST_RESERVE_SECONDS':'20'}):
            self.assertEqual(control.ingest_reserve(540),20)
        for invalid in ('nan','inf','-1'):
            with patch.dict('os.environ',{'OUTREACH_INGEST_RESERVE_SECONDS':invalid}):
                with self.assertRaises(ValueError):control.ingest_reserve(540)

    def test_publication_stage_has_its_own_reserve(self):
        with patch.dict('os.environ',{},clear=True):
            self.assertEqual(control.stage_reserves(600),{'advance':270,'delivery':90,'mathesis':90,
                                                          'sent-events':30,'mailbox-intake':60,'pipeline':30})
            self.assertEqual(control.stage_reserves(100)['pipeline'],5)
            self.assertEqual(control.stage_reserves(100)['mathesis'],15)
            self.assertEqual(control.stage_reserves(100)['sent-events'],5)
            self.assertEqual(control.stage_reserves(100)['mailbox-intake'],10)
        with patch.dict('os.environ',{'OUTREACH_MATHESIS_RESERVE_SECONDS':'40','OUTREACH_INTAKE_RESERVE_SECONDS':'25'}):
            self.assertEqual(control.stage_reserves(600)['mathesis'],40)
            self.assertEqual(control.stage_reserves(600)['mailbox-intake'],25)
            self.assertEqual(control.stage_reserves(100)['mailbox-intake'],10)

    def test_delivery_backlog_reserve_only_expands_when_mail_is_waiting(self):
        with patch.dict('os.environ', {'OUTREACH_DELIVERY_BACKLOG_RESERVE_SECONDS': '240'}, clear=True):
            self.assertEqual(control.stage_reserves(540)['delivery'], 81)
            self.assertEqual(control.stage_reserves(540, awaiting_mailbox=True)['delivery'], 240)
            self.assertEqual(control.stage_reserves(100, awaiting_mailbox=True)['delivery'], 100)
        with patch.dict('os.environ', {}, clear=True):
            self.assertEqual(control.stage_reserves(540, awaiting_mailbox=True)['delivery'], 81)
        for invalid in ('nan', 'inf', '-1'):
            with patch.dict('os.environ', {'OUTREACH_DELIVERY_BACKLOG_RESERVE_SECONDS': invalid}):
                with self.assertRaises(ValueError):control.stage_reserves(540, awaiting_mailbox=True)

    def test_pipeline_slice_runs_after_setup_is_exhausted_without_shortening_other_stages(self):
        clock=Clock();tick=Tick(100,clock);tick.reserve('advance',45)
        tick.current='setup';shared=tick.limit()
        tick.reserve('pipeline',5,dedicated=True,hold=False)
        self.assertEqual(tick.limit(),shared)  # the slice takes no shared time
        clock.advance(200);self.assertFalse(tick.allow('setup','late'))
        tick.current='pipeline'
        self.assertTrue(tick.allow('pipeline','reconcile'))  # its own deadline starts now
        clock.advance(6);self.assertFalse(tick.allow('pipeline','more'))

    def test_reserve_released_after_reserved_stage_finishes(self):
        clock=Clock();tick=Tick(100,clock);tick.reserve('advance',30)
        tick.finished.add('advance');tick.current='delivery';clock.advance(90)
        self.assertTrue(tick.allow('delivery','late'))
        with self.assertRaises(ValueError):tick.reserve('advance',float('nan'))

    def test_budget_env_default_and_validation(self):
        with patch.dict('os.environ',{},clear=True):
            tick=Tick(clock=self.clock)
            self.assertEqual(tick.deadline-self.clock(),540)
        for value in ['-1','nan','inf','bad']:
            with self.subTest(value=value),patch.dict('os.environ',{'OUTREACH_TICK_BUDGET_SECONDS':value}):
                with self.assertRaises(ValueError):Tick(clock=self.clock)

    def test_coordinator_charges_only_excess_preparation_to_shared_time(self):
        env = {'OUTREACH_COORDINATOR_JOB_STARTED_AT': '1000', 'OUTREACH_TICK_BUDGET_SECONDS': '540'}
        for elapsed, expected in [(-1, 540), (60, 540), (90, 540), (90.5, 539.5),
                                  (150 + 86 + 60, 334), (150 + 300 + 60, 120), (630, 0), (700, 0)]:
            with self.subTest(elapsed=elapsed), patch.dict('os.environ', env), \
                    patch('managed.tick.time.time', return_value=1000 + elapsed) as wall:
                tick = Tick(clock=self.clock)
                self.assertEqual(tick.deadline - tick.started, expected)
                self.assertEqual(tick.allow('setup', 'first'), expected > 0)
                self.assertEqual(Tick(seconds=10, clock=self.clock).deadline, self.clock() + 10)
                wall.assert_called_once_with()

    def test_invalid_coordinator_timestamp_cannot_silently_restore_the_entire_budget(self):
        for value in ('', '1.5', '-1', '1e3', '0' * 13, 'bad'):
            with self.subTest(value=value), patch.dict('os.environ', {'OUTREACH_COORDINATOR_JOB_STARTED_AT': value}):
                with self.assertRaisesRegex(ValueError, 'coordinator job start'):
                    Tick(clock=self.clock)

    def job(self, elapsed, **overrides):
        env = {'OUTREACH_COORDINATOR_JOB_STARTED_AT': '1000', **overrides}
        self.enterContext(patch.dict('os.environ', env))
        wall = self.enterContext(patch_sleep('managed.tick.time'))
        wall.time = Mock(return_value=1000 + elapsed)
        return wall.time

    def test_save_cutoff_caps_floor_grace_and_dedicated_units(self):
        wall = self.job(100, OUTREACH_COORDINATOR_JOB_TIMEOUT_SECONDS='1000',
                        OUTREACH_SAVE_RESERVE_SECONDS='420', OUTREACH_TICK_BUDGET_SECONDS='1200')
        tick = Tick(clock=self.clock)
        self.assertEqual(tick.deadline - tick.started, 480)
        self.clock.advance(479)
        for name in ('delivery', 'note-chain'):
            tick.reserve(name, 30, floor=name == 'delivery', dedicated=name == 'note-chain')
            tick.current = name
            self.assertEqual(tick.limit(), tick.started + 480)
            self.assertTrue(tick.allow(name, 'last'))
        self.clock.advance(1)
        for name in ('delivery', 'note-chain'):
            tick.current = name
            self.assertFalse(tick.allow(name, 'too-late'))
        wall.assert_called_once_with()

    def test_save_reserve_rotation_without_a_denied_unit(self):
        self.job(710)
        for current, name, expected in (
                ('advance', None, 'automation'),
                ('advance', 'advance', 'advance'),
                ('delivery', None, 'delivery')):
            with self.subTest(current=current, name=name):
                tick = Tick(clock=self.clock)
                tick.order(['advance', 'automation', 'delivery'])
                tick.current = current
                self.clock.advance(tick.save_deadline - self.clock())
                with self.assertRaises(SaveReserveReached):
                    tick.check_work(name)
                self.assertEqual(tick.resume, expected)
                self.assertFalse(tick.pending)

    def test_note_chain_does_not_turn_a_reserve_stop_into_a_connector_error(self):
        self.job(710)
        tick = Tick(clock=self.clock)
        ledger = Ledger(self.remote, self.folder)
        self.addCleanup(ledger.tasks.close)
        tick.bind(ledger)
        def slow_policy(request, option):
            self.assertEqual(option, '--policy')
            self.clock.advance(10)
            return json.loads(note_chain.POLICY.read_text())
        config = {'note_chain': {'enabled': True, 'mathesis': 'shadow'}}
        with patch.object(note_chain, 'call_native', side_effect=slow_policy), \
                patch.object(note_chain, '_advance') as advance, self.assertRaises(SaveReserveReached):
            note_chain.advance(ledger, config, self.folder, self.folder)
        advance.assert_not_called()
        self.assertEqual(ledger.connector_errors, [])
        self.assertIsNone(tick.current)

    def test_reserve_uses_largest_full_attempt_not_sum_or_journal(self):
        self.job(50, OUTREACH_TICK_BUDGET_SECONDS='1200')
        public = []
        token = run_log.OUTPUT.set(public.append)
        self.addCleanup(run_log.OUTPUT.reset, token)
        tick = Tick(clock=self.clock)
        self.assertEqual(tick.limit() - tick.started, 670)
        with tick.measure('snapshot-full'):
            self.clock.advance(200)
        with self.assertRaises(TimeoutError), tick.measure('snapshot-full'):
            self.clock.advance(210)
            raise TimeoutError('Synthetic full snapshot timeout')
        with tick.measure('snapshot-full'):
            self.clock.advance(20)
        with tick.measure('snapshot-journal'):
            self.clock.advance(15)
        self.assertEqual(tick.limit() - tick.started, 610)
        self.assertEqual(tick.timings['snapshot-full'], (430, 3))
        self.assertTrue(any(line.startswith('tick-save-reserve ') and 'reserve=420.000s' in line
                            and 'snapshot_max=210.000s' in line for line in public), public)
        self.clock.advance(165)
        self.assertFalse(tick.allow('setup', 'late'))

    def test_no_job_clock_or_independent_budget_keeps_legacy_deadlines(self):
        with patch.dict('os.environ', {'OUTREACH_SAVE_RESERVE_SECONDS': 'bad'}, clear=True), \
                redirect_stderr(io.StringIO()) as log:
            tick = Tick(clock=self.clock)
            with tick.measure('snapshot-full'):
                self.clock.advance(400)
            self.assertEqual(tick.limit() - tick.started, 540)
            self.assertNotIn('tick-save-reserve', log.getvalue())
            # The original admission samples time before starting the slice.
            # An advancing clock distinguishes that order from a frozen clock.
            times = iter([100, 101, 102, 103])
            tick = Tick(clock=lambda: next(times))
            tick.reserve('automation', 0, dedicated=True)
            tick.current = 'automation'
            self.assertTrue(tick.allow('automation', 'first'))
            self.assertFalse(tick.allow('automation', 'second'))
        self.job(900, OUTREACH_SAVE_RESERVE_SECONDS='bad')
        self.assertEqual(Tick(seconds=15, clock=self.clock).deadline, self.clock() + 15)
        with patch.dict('os.environ', {'OUTREACH_COORDINATOR_JOB_TIMEOUT_SECONDS': '0',
                                       'OUTREACH_SAVE_RESERVE_SECONDS': '360'}):
            with self.assertRaisesRegex(ValueError, 'coordinator job timeout'):
                Tick(clock=self.clock)

    def test_save_reserve_bounds_are_inclusive_and_relative_to_job_timeout(self):
        self.job(90)
        ledger = Ledger(self.remote, self.folder)
        self.addCleanup(ledger.tasks.close)
        for timeout, raw, expected, invalid in [
            (1000, '60', 60, False), (1000, '360', 360, False), (1000, '500', 500, False),
            (1000, '59.9', 360, True), (1000, '500.1', 360, True), (600, '990', 300, True),
            (1000, '-1', 360, True), (1000, 'nan', 360, True), (1000, 'inf', 360, True), (1000, '', 360, True),
        ]:
            env = {'OUTREACH_COORDINATOR_JOB_TIMEOUT_SECONDS': str(timeout), 'OUTREACH_SAVE_RESERVE_SECONDS': raw}
            with self.subTest(raw=raw, timeout=timeout), patch.dict('os.environ', env):
                ledger.connector_errors.clear()
                tick = Tick(clock=self.clock)
                tick.bind(ledger)
                self.assertEqual(tick.save_reserve, expected)
                self.assertEqual(tick.save_deadline - tick.started, timeout - 90 - expected)
                self.assertEqual(bool(ledger.connector_errors), invalid)

    def test_bad_save_reserve_still_restores_ingests_and_records_one_safe_error(self):
        self.seed([])
        self.job(90)
        for raw in ('invalid-synthetic-value', '990'):
            with self.subTest(raw=raw), patch.dict('os.environ', {'OUTREACH_SAVE_RESERVE_SECONDS': raw}):
                log, status = self.run_tick()
                self.assertIn('reserve=360.000s', log)
                self.assertIn('tick-phase ingest ', log)
                error, = status['connector_errors']
                self.assertIn('OUTREACH_SAVE_RESERVE_SECONDS', error['error'])
                self.assertNotIn(raw, error['error'])
                self.assertEqual(self.saved_connector_errors(), [error])

    def saved_connector_errors(self):
        with tempfile.TemporaryDirectory() as folder:
            ledger = Ledger(self.remote, folder)
            try:
                row = ledger.tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='connector_errors'").fetchone()
                return json.loads(row[0])
            finally:
                ledger.tasks.close()

    def test_only_a_tick_that_started_work_clears_previous_connector_errors(self):
        self.seed([])
        self.job(720)
        with patch.dict('os.environ', {'OUTREACH_SAVE_RESERVE_SECONDS': 'bad'}):
            _, status = self.run_tick()
        previous = status['connector_errors']
        self.assertTrue(previous)
        self.assertEqual(self.saved_connector_errors(), previous)
        self.run_tick()
        self.assertEqual(self.saved_connector_errors(), previous)
        self.job(710)

        def slow_ingest(*args, **kwargs):
            self.clock.advance(10)
            return []

        with patch.object(Ledger, 'ingest', side_effect=slow_ingest):
            log, status = self.run_tick()
        self.assertIn('tick-phase ingest ', log)
        self.assertNotIn('tick-phase oracle-capacity ', log)
        self.assertEqual(status['connector_errors'], [])
        self.assertEqual(self.saved_connector_errors(), [])

    def test_only_final_save_if_preparation_or_restore_uses_the_work_window(self):
        self.seed(['invented-late'])
        download = self.remote.download
        for prep, restore in [(721, 0), (690, 30)]:
            with self.subTest(prep=prep, restore=restore):
                self.job(prep)
                def slow_restore(name, folder):
                    self.clock.advance(restore)
                    return download(name, folder)
                with patch.object(self.remote, 'download', side_effect=slow_restore), \
                        patch.object(Ledger, 'ingest') as ingest, \
                        patch('managed.delivery.sendable_backlog') as backlog, \
                        patch('managed.note_chain.advance') as notes:
                    log, status = self.run_tick()
                backlog.assert_not_called()
                ingest.assert_not_called()
                notes.assert_not_called()
                self.assertFalse(self.cma.reads)
                self.assertIn('tick-save-reserve ', log)
                self.assertIn('reserve=360.000s', log)
                self.assertNotIn('tick-phase ingest ', log)
                self.assertEqual(log.count('tick-phase final-save '), 1)
                self.assertEqual(status['counts'], {'running': 1})

    def test_slow_full_ingest_checkpoint_stops_following_phases_and_preserves_input(self):
        self.seed([])
        control.stage(request('invented-held-over'), 'request', self.remote, self.folder)
        self.job(90)
        upload = self.remote.upload
        def slow_upload(path):
            if path.name.startswith('state-'):
                self.clock.advance(350)
            upload(path)
        with patch.object(self.remote, 'upload', side_effect=slow_upload), \
                patch('managed.control.advance') as advance, patch('managed.note_chain.advance') as notes:
            log, _ = self.run_tick()
        advance.assert_not_called()
        notes.assert_not_called()
        self.assertIn('reserve=700.000s', log)
        self.assertIn('snapshot_max=350.000s', log)
        self.assertNotIn('tick-phase oracle-capacity ', log)
        self.assertEqual(log.count('tick-phase final-save '), 1)
        self.assertEqual(self.rows()['invented-held-over']['state'], 'queued')

    def test_overrun_finishes_current_phase_and_defers_even_dedicated_next_phase(self):
        self.seed([])
        self.job(100)
        calls = []
        def slow_advance(ledger, *args, **kwargs):
            self.clock.advance(620)
            ledger.tasks.add(request('invented-completed-unit'))
            ledger.connector_errors.append({'connector': 'invented', 'error': 'synthetic failure'})
            calls.append('finished')
        with patch('managed.control.advance', side_effect=slow_advance), \
                patch('managed.automation.reconcile') as automation, \
                patch('managed.draft_status.refresh') as drafts:
            log, status = self.run_tick()
        self.assertEqual(calls, ['finished'])
        automation.assert_not_called()
        drafts.assert_not_called()
        self.assertNotIn('tick-phase automation ', log)
        self.assertIn('tick-phase final-save ', log)
        self.assertEqual(self.rows()['invented-completed-unit']['state'], 'queued')
        with tempfile.TemporaryDirectory() as folder:
            ledger = Ledger(self.remote, folder)
            try:
                state = dict(ledger.tasks.db.execute('SELECT key,payload FROM pipeline_state'))
                self.assertEqual(json.loads(state['connector_errors']), status['connector_errors'])
                self.assertEqual(status['connector_errors'][-1]['connector'], 'invented')
                self.assertEqual(json.loads(state['tick_deferred'])['resume'], 'automation')
            finally:
                ledger.tasks.close()

    def test_phase_failure_still_forces_final_save_and_propagates(self):
        self.seed([])
        self.job(90)
        def failed_phase(ledger, *args, **kwargs):
            ledger.tasks.add(request('invented-before-failure'))
            self.clock.advance(650)
            raise RuntimeError('synthetic phase failure')
        with patch('managed.control.advance', side_effect=failed_phase), \
                self.assertRaisesRegex(RuntimeError, 'synthetic phase failure'):
            self.run_tick()
        self.assertEqual(self.rows()['invented-before-failure']['state'], 'queued')

    def test_final_save_failure_is_never_treated_as_a_budget_stop(self):
        self.seed([])
        self.job(730)
        def fail_save(ledger, force, final, cma):
            self.assertTrue(force and final)
            raise TimeoutError('synthetic final checkpoint failure')
        with patch.object(Ledger, '_save', fail_save), \
                self.assertRaisesRegex(TimeoutError, 'synthetic final checkpoint failure'):
            self.run_tick()

    def test_exhausted_preparation_still_saves_and_next_tick_resumes(self):
        self.seed(['a', 'b'])
        with patch.dict('os.environ', {'OUTREACH_COORDINATOR_JOB_STARTED_AT': '1000'}) as env, \
                patch_sleep('managed.tick.time') as clock:
            clock.time = lambda: 1630
            log, status = self.run_tick(540)
            self.assertIn('tick-budget exhausted', log)
            self.assertIn('tick-phase final-save', log)
            self.assertEqual(status['counts'], {'running': 2})
            self.assertEqual(self.cma.reads, [])
            env['OUTREACH_COORDINATOR_JOB_STARTED_AT'] = '1900'
            clock.time = lambda: 1970
            self.run_tick(540)
            self.assertCountEqual(self.cma.reads, ['a', 'b'])

    def test_last_unit_overrun_is_reported_even_without_deferred_work(self):
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder);tick=Tick(5,self.clock);tick.bind(ledger)
            log=io.StringIO()
            try:
                with redirect_stderr(log):
                    with tick.unit('advance','only','result') as ready:
                        self.assertTrue(ready);self.clock.advance(6)
                    tick.finish();ledger.save(force=True)
                self.assertIn('tick-budget exhausted after 6.000s; deferred 0 tasks',log.getvalue())
            finally:ledger.tasks.close()

    def test_exhausted_final_save_can_prune_at_release_asset_limit(self):
        self.seed(['a']);self.cma.cost=6;self.cma.completed=True
        upload=self.remote.upload;limited=True;pruned=[]
        def upload_at_limit(path):
            nonlocal limited
            if limited and self.clock.now>=106:
                limited=False
                raise RuntimeError('file_count limited')
            return upload(path)
        def prune(*args,**kwargs):
            self.assertIsNone(getattr(self.remote,'tick',None), 'Required checkpoint pruning cannot be deferred')
            pruned.append(args)
        self.remote.upload=upload_at_limit;self.remote.prune_snapshots=prune
        self.run_tick(5)
        self.assertFalse(limited);self.assertEqual(len(pruned),3)
        self.assertEqual(self.rows()['a']['state'],'awaiting-review')


    def test_review_and_author_registration_failures_are_isolated_and_tick_continues(self):
        self.seed([])
        from managed.location import example_config
        config = example_config()
        config['independent_review']['enabled'] = True
        config['automation']['enabled'] = True
        config['paused'] = False
        from managed.independent_review import advance as actual_review
        for failure in ('missing-key', 'row-exception'):
            calls = []
            def register(*args):
                calls.append('register')
                raise RuntimeError('Synthetic author stage error')
            review_failure = actual_review if failure == 'missing-key' else KeyError('synthetic malformed row')
            with patch.dict('os.environ', {'OUTREACH_REVIEW_KEY':''}), \
                 patch('managed.control.load_config', return_value=config), \
                 patch('managed.independent_review.advance', side_effect=review_failure), \
                 patch('managed.author_contacts.advance', side_effect=register), \
                 patch('managed.prior_work_issues.advance', side_effect=lambda *args:calls.append('later')):
                _, status = self.run_tick()
            self.assertIn('register', calls)
            self.assertIn('later', calls)
            errors = {e['connector']:e for e in status['connector_errors']}
            self.assertEqual(errors['independent-review']['phase'], 'needs_attention')
            self.assertEqual(errors['author-registration']['phase'], 'needs_attention')

    def test_tick_observes_existing_review_when_activation_is_disabled(self):
        self.seed([])
        with tempfile.TemporaryDirectory() as folder:
            ledger = Ledger(self.remote, folder)
            try:
                row = ledger.tasks.add(request('review-only','owner'))
                ledger.tasks.update(row['id'], row['revision'], 'awaiting-review', {
                    'hosted_review':{'phase':'reviewing','create_key':'original','response_id':'response'}})
                ledger.save(force=True)
            finally: ledger.tasks.close()
        with patch('managed.independent_review.advance') as observe:
            self.run_tick()
        observe.assert_called_once()


if __name__=='__main__':unittest.main()


def setUpModule():
    use_cli_config()
