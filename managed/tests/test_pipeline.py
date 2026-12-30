import copy
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from datetime import datetime
import hashlib
import hmac
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from fixture_config import use_example_config
from managed import cma_journal, control
from managed.control import Ledger, advance
from managed.pipeline import reconcile, source_gate, source_identity, status, note_coverage, ZONE
from managed.queue import canonical, digest
from test_tasks import Releases, CMA, use_fixture_workflow_revisions


class PipelineTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name)
        (self.root/'tables').mkdir()
        self.catalog={'schema_version':1,'source_commit':'a'*40,'results':[self.result('historical')]}
        self.contacts=[];self.refusals=[];self.write_tables()
        self.remote=Releases();self.folder=self.root/'ledger';self.folder.mkdir()
        self.ledger=Ledger(self.remote,self.folder)
        self.config={'paused':True,'kinds':{'shortnote':True,'firstcontact':True,'mathesis':True,'daily':True},
                     'max_active':4,'agent_template':{},
                     'pipeline':{'enabled':True,'max_new_tasks_per_tick':4,'backfill_result_ids':[],'daily':False}}
        self.time=datetime(2026,10,31,12,tzinfo=ZONE)

    def tearDown(self):
        self.ledger.tasks.close();self.temp.cleanup()

    def result(self,name):
        return {'id':name,'note_status':'missing','upstream_status':'resolved-at-current-snapshot',
                'upstream':{'repository':'the-omega-institute/trureturing','commit':'a'*40,
                            'resolution_kind':'proved','declaration_gids':[name+'.result']}}

    def contact(self,name='author',sent=False):
        row={'id':'contact-'+name,'name':name,'email':name+'@sample.example.invalid','problem_ids':['new-result']}
        if sent:row['relationship']={'last_sent':'2026-10-01T00:00:00Z','last_sent_message_id':'actual-message'}
        return row

    def write_tables(self):
        for name,value in [('results',self.catalog),('contacts',{'contacts':self.contacts}),('refusals',{'refusals':self.refusals})]:
            (self.root/'tables'/(name+'.json')).write_text(json.dumps(value))

    def tick(self):
        reconcile(self.ledger,self.config,self.root,now=self.time,revision='b'*40)

    def test_unchanged_pipeline_tick_has_no_journal_rows(self):
        self.new_note()
        with patch.object(self.ledger, 'save', return_value=False):
            journal = cma_journal.Journal(self.ledger, None)
            pointer = {'schema_version': 1, 'generation': 1,
                       'snapshot': {'sha256': '0' * 64}}
            for _ in range(2):
                journal.mark(self.ledger, pointer)
                before = self.ledger.version()
                self.tick()
                self.assertEqual(self.ledger.version(), before)
                self.assertEqual(journal.prepare(self.ledger, self.ledger.version(), None)['rows'], [])

    def test_claimed_note_never_derives_a_legacy_mathesis_child_after_disabling(self):
        row = self.review_note(self.new_note())
        claim = {'schema': 'outreach.note-chain.v1', 'result_hash': digest(row['data']['result']),
                 'workflow_hash': row['request']['workflow_hash'], 'phase': 'reserved'}
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], {**row['data'], 'note_chain': claim})
        self.config['note_chain'] = {'enabled': False, 'mathesis': False, 'firstcontact': False}
        self.tick(); self.tick()
        self.assertFalse(any(r['kind'] == 'mathesis' for r in self.ledger.tasks.all()))
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['note_chain'], claim)

    def test_changed_result_or_workflow_does_not_block_normal_derivation(self):
        row = self.review_note(self.new_note())
        claim = {'schema': 'outreach.note-chain.v1', 'result_hash': '0' * 64,
                 'workflow_hash': row['request']['workflow_hash'], 'phase': 'reserved'}
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], {**row['data'], 'note_chain': claim})
        self.tick()
        self.assertEqual(sum(r['kind'] == 'mathesis' for r in self.ledger.tasks.all()), 1)

    def test_automatic_history_is_bounded_and_new_sources_go_first(self):
        self.catalog['results'].append(self.result('historical-two'))
        self.write_tables(); self.tick()
        self.catalog['results'].append(self.result('new-result')); self.write_tables()
        self.config['paused'] = False
        self.config['pipeline'].update(auto_backfill=True, backfill_per_tick=1,
                                        backfill_pending_limit=16, max_new_tasks_per_tick=2)
        self.tick()
        notes = [r for r in self.ledger.tasks.all() if r['kind'] == 'shortnote']
        self.assertEqual(len(notes), 2)
        self.assertEqual(notes[0]['request']['inputs']['pipeline']['result_id'], 'new-result')
        self.tick(); self.tick()
        self.assertEqual(sum(r['kind'] == 'shortnote' for r in self.ledger.tasks.all()), 3)

    def test_automatic_history_waits_for_live_queue_capacity(self):
        self.tick()
        self.catalog['results'].append(self.result('new-result')); self.write_tables()
        self.config['paused'] = False
        self.config['pipeline'].update(auto_backfill=True, backfill_pending_limit=1)
        self.tick(); self.tick()
        notes = [r for r in self.ledger.tasks.all() if r['kind'] == 'shortnote']
        self.assertEqual(len(notes), 1)
        self.assertEqual(notes[0]['request']['inputs']['pipeline']['result_id'], 'new-result')
        self.assertIsNone(self.ledger.tasks.db.execute(
            "SELECT task_id FROM pipeline_sources WHERE result_id='historical'").fetchone()[0])

    def new_note(self):
        self.tick();self.catalog['results'].append(self.result('new-result'));self.write_tables()
        self.config['paused']=False;self.tick()
        note=next(r for r in self.ledger.tasks.all() if r['kind']=='shortnote')
        # These older pipeline scenarios intentionally retain a roundless
        # request so they continue to cover legacy review compatibility. New
        # production pipeline requests use the explicit draft round.
        if note['request']['inputs'].get('note_round') == 'draft':
            request=copy.deepcopy(note['request']);request['inputs'].pop('note_round')
            self.ledger.tasks.db.execute('UPDATE tasks SET request=?,request_hash=? WHERE id=?',
                                         (canonical(request),digest(request),note['id']))
            note=self.ledger.tasks.get(note['id'])
        return note

    def review_note(self,note,verdict='PASS',authors=None,metadata=None,manifest='metadata.json'):
        artifact=lambda name,role:{'release_tag':'outreach-task-'+note['id'],'name':name,
                                    'bytes':10,'sha256':'a'*64,'role':role}
        result={'schema_version':1,'task_id':note['id'],'outcome':'completed','report':'Checked source and complete argument.',
                'formalization_gaps':[], 'value_assessment':{'verdict':'incremental','reasons':'Extends the previously checked range.'},
                'artifacts':[artifact('note.tex','note-tex'),artifact('note.pdf','note-pdf')],'packet':None,
                'author_contacts':authors or [], 'author_contacts_reason':'Routing fixture: no researched author evidence.'}
        if metadata is not None:
            payload = ({'source_note':metadata} if manifest == 'handoff.json' else
                       {'metadata':metadata} if manifest != 'metadata.json' else metadata)
            raw = canonical(payload).encode()
            result['artifacts'].append({**artifact(manifest,'evidence'),
                'bytes':len(raw), 'sha256':hashlib.sha256(raw).hexdigest()})
            self.remote.repo = 'fixture/repo'
            self.remote.run = lambda *args: (Path(args[args.index('--dir')+1])/manifest).write_bytes(raw)
        row=self.ledger.tasks.update(note['id'],note['revision'],'awaiting-review',{'result':result})
        if verdict is None:return row
        envelope={'binding':self.ledger.tasks.review_binding(row),'reviewer':'local-claude-loop',
                  'verdict':verdict,'reason':'Reviewed exact source/PDF and argument','evidence_ref':'private:review'}
        envelope['signature']=hmac.new(b'secret',canonical(envelope).encode(),hashlib.sha256).hexdigest()
        return self.ledger.tasks.verdict(envelope,'secret')

    def family_note(self):
        return self.review_note(self.new_note(),metadata={
            'id':'family-note', 'problem_ids':['new-result','sibling','other-sibling']})

    def sibling(self, state='queued', **data):
        self.catalog['results'].append(self.result('sibling'));self.write_tables();self.tick()
        row=next(r for r in self.ledger.tasks.all() if r['owner']=='result-sibling')
        return self.ledger.tasks.update(row['id'],row['revision'],state,data) if state!='queued' or data else row

    def test_covered_result_reuses_note_without_second_delivery_and_survives_restart(self):
        note=self.family_note()
        before=self.ledger.tasks.get(note['id'])
        self.catalog['results'].append(self.result('sibling'));self.write_tables();self.tick()
        self.ledger.save(force=True)  # The coordinator's end-of-tick durability barrier.
        self.ledger.tasks.close();self.folder=self.root/'restored';self.folder.mkdir()
        self.ledger=Ledger(self.remote,self.folder)
        self.tick()
        rows=self.ledger.tasks.all()
        self.assertEqual([r['id'] for r in rows if r['kind']=='shortnote'],[note['id']])
        self.assertEqual(sum(r['kind']=='mathesis' for r in rows),1)
        self.assertEqual(self.ledger.tasks.db.execute(
            "SELECT task_id FROM pipeline_sources WHERE result_id='sibling'").fetchone()[0],note['id'])
        self.assertEqual(self.ledger.tasks.get(note['id']),before)

    def test_queued_sibling_superseded_atomically_with_covering_pointer(self):
        original=self.new_note();sibling=self.sibling()
        note=self.review_note(original,metadata={'id':'family-note','problem_ids':['new-result','sibling']})
        self.tick();self.tick()
        stopped=self.ledger.tasks.get(sibling['id'])
        self.assertEqual(stopped['state'],'superseded')
        self.assertEqual(stopped['revision'],sibling['revision']+1)
        self.assertEqual(stopped['data']['covering_note_task_id'],note['id'])
        self.assertEqual(self.ledger.tasks.db.execute(
            "SELECT task_id FROM pipeline_sources WHERE result_id='sibling'").fetchone()[0],note['id'])

    def test_covered_loop_moves_pointer_before_source_apply(self):
        note = self.review_note(self.new_note(), metadata={'id': 'fixture', 'problem_ids': ['new-result']})
        tasks = self.ledger.tasks
        self.tick()  # Cache reviewed coverage before the replay.
        old = copy.deepcopy(note['request'])
        old['inputs']['pipeline']['source_identity'] = 'f' * 64
        draft = tasks.add({**old, 'id': 'old-draft'})
        tasks.add({**note['request'], 'id': 'unlinked-note', 'inputs': {'result_id': 'new-result'}})
        tasks.db.execute("UPDATE pipeline_sources SET task_id=NULL WHERE result_id='new-result'")
        log = io.StringIO()
        with redirect_stderr(log):
            self.tick()
        self.assertIn('source-reconciliation skipped-stale=1', log.getvalue())
        self.assertEqual(tasks.get('unlinked-note')['state'], 'superseded')
        self.assertEqual(tasks.get(draft['id']), draft)
        self.assertEqual(tasks.db.execute("SELECT task_id FROM pipeline_sources WHERE result_id='new-result'")
                         .fetchone()[0], note['id'])
        self.tick()
        self.assertEqual(tasks.get(draft['id'])['data']['successor'], note['id'])
        after = tasks.all()
        self.tick()
        self.assertEqual(tasks.all(), after)

    def test_stale_source_does_not_stage_request_or_spend_creation_budget(self):
        from managed import source_notes
        self.tick()
        self.config['paused'] = False
        self.config['pipeline']['max_new_tasks_per_tick'] = 1
        self.catalog['results'].extend([self.result('first'), self.result('second')])
        self.write_tables()
        tasks = self.ledger.tasks
        apply = source_notes.apply

        def move(ledger, record, *args):
            if record['result_id'] == 'first':
                tasks.db.execute("UPDATE pipeline_sources SET identity='changed' WHERE result_id='first'")
            return apply(ledger, record, *args)

        with patch.object(source_notes, 'apply', side_effect=move):
            self.tick()
        self.assertEqual([r['owner'] for r in tasks.all()], ['result-second'])
        self.assertEqual(tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0], 1)

    def test_unresolved_queued_draft_still_retires_under_reviewed_family_coverage(self):
        original = self.new_note()
        sibling = self.sibling()
        note = self.review_note(original, metadata={'id': 'family', 'problem_ids': ['sibling']})
        self.catalog['results'].pop()
        self.write_tables()
        self.tick()
        tasks = self.ledger.tasks
        stopped = tasks.get(sibling['id'])
        self.assertEqual(stopped['state'], 'superseded')
        self.assertEqual(stopped['data']['covering_note_task_id'], note['id'])
        self.assertEqual(tasks.db.execute("SELECT task_id FROM pipeline_sources WHERE result_id='sibling'")
                         .fetchone()[0], note['id'])
        after = tasks.all()
        self.tick()
        self.assertEqual(tasks.all(), after)

    def test_unresolved_coverage_keeps_protected_drafts_and_their_pointer(self):
        from managed.queue import Queue
        original = self.new_note()
        sibling = self.sibling()
        tasks = self.ledger.tasks
        self.review_note(original, metadata={'id': 'family', 'problem_ids': ['sibling']})
        Queue(None, {'firstcontact': 'e' * 64}, connection=tasks.db)
        tasks.db.execute("INSERT INTO items VALUES(?,'verified',1,'firstcontact','')", (sibling['id'],))
        for key in ('requeued', 'held', 'unstarted'):
            tasks.add({**sibling['request'], 'id': key})
        tasks.update('requeued', 1, 'running', {'agent_id': 'fixture'})
        tasks.update('requeued', 2, 'queued', {})
        tasks.update('held', 1, 'held', {'reason': 'fixture'})
        protected = [tasks.get(key) for key in (sibling['id'], 'requeued', 'held')]
        self.catalog['results'][-1]['upstream_status'] = 'unresolved'
        self.write_tables()
        self.tick()
        self.assertEqual(tasks.get('unstarted')['state'], 'superseded')
        self.assertEqual([tasks.get(row['id']) for row in protected], protected)
        self.assertEqual(tasks.db.execute("SELECT task_id FROM pipeline_sources WHERE result_id='sibling'")
                         .fetchone()[0], sibling['id'])

    def test_unresolved_coverage_without_source_row_and_without_new_draft(self):
        original = self.new_note()
        sibling = self.sibling()
        note = self.review_note(original, metadata={'id': 'family', 'problem_ids': ['sibling']})
        self.catalog['results'].pop()
        self.write_tables()
        tasks = self.ledger.tasks
        tasks.db.execute("DELETE FROM pipeline_sources WHERE result_id='sibling'")
        self.tick()
        stopped = tasks.get(sibling['id'])
        self.assertEqual(stopped['state'], 'superseded')
        self.assertEqual(stopped['data']['covering_note_task_id'], note['id'])
        self.assertEqual(sum(r['kind'] == 'shortnote' for r in tasks.all()), 2)
        self.assertIsNone(tasks.db.execute("SELECT 1 FROM pipeline_sources WHERE result_id='sibling'").fetchone())

    def test_source_planner_failure_does_not_stage_work_or_log_helper_output(self):
        self.tick()
        self.config['paused'] = False
        self.catalog['results'].append(self.result('new-result'))
        self.write_tables()
        for failure in (subprocess.TimeoutExpired('fixture-command', 1),
                        {'plans': {}, 'covered_tasks': [], 'deferred': 'fixture-output'}):
            with self.subTest(failure=type(failure).__name__), redirect_stderr(io.StringIO()) as log, \
                    patch('managed.source_notes.call_native', side_effect=[failure]):
                self.tick()
                self.assertEqual(self.ledger.tasks.all(), [])
                self.assertIn('source-reconciliation plan-unavailable=1', log.getvalue())
                self.assertNotIn('fixture-', log.getvalue())
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 1)

    def test_source_limit_shared_by_covered_tasks_and_grouped_retirements(self):
        note = self.review_note(self.new_note(), metadata={'id': 'family', 'problem_ids': ['new-result']})
        self.tick()
        tasks = self.ledger.tasks
        for index in range(5):
            tasks.add({**note['request'], 'id': f'unlinked-{index}', 'inputs': {'result_id': 'new-result'}})
            tasks.add({**note['request'], 'id': f'duplicate-{index}'})
        with redirect_stderr(io.StringIO()) as log:
            self.tick()
        self.assertEqual(sum(r['state'] == 'superseded' for r in tasks.all()), 8)
        self.assertIn('deferred=2', log.getvalue())
        self.tick()
        self.assertEqual(sum(r['state'] == 'superseded' for r in tasks.all()), 10)

    def test_source_limit_counts_individual_retirements_and_relinks(self):
        note = self.new_note()
        tasks = self.ledger.tasks
        for index in range(11):
            old = copy.deepcopy(note['request'])
            old['inputs']['pipeline']['source_identity'] = 'f' * 64
            tasks.add({**old, 'id': f'old-{index}'})
        tasks.db.execute("UPDATE pipeline_sources SET task_id=NULL WHERE result_id='new-result'")
        log = io.StringIO()
        with redirect_stderr(log):
            self.tick()
        self.assertIn('deferred=4', log.getvalue())
        self.assertEqual(sum(r['state'] == 'superseded' for r in tasks.all()), 7)
        self.assertEqual(tasks.db.execute("SELECT task_id FROM pipeline_sources WHERE result_id='new-result'")
                         .fetchone()[0], note['id'])
        self.tick()
        self.assertEqual([r for r in tasks.all() if r['state'] != 'superseded'], [note])

    def test_started_siblings_are_only_reported_in_work(self):
        from managed.automation import work
        original=self.new_note();sibling=self.sibling()
        note=self.review_note(original,metadata={'id':'family-note','problem_ids':['sibling']})
        for state in ['running','revising','awaiting-review','handoff-ready','verified','queued']:
            with self.subTest(state=state):
                current=self.ledger.tasks.get(sibling['id'])
                row=self.ledger.tasks.update(current['id'],current['revision'],state,{'agent_id':'agt-existing'})
                self.tick()
                self.assertEqual(self.ledger.tasks.get(row['id']),row)
                overlaps=work(self.ledger.tasks,self.root)['note_coverage_overlap']
                self.assertIn({'task_id':row['id'],'state':state,'result_id':'sibling',
                               'covering_note_task_id':note['id']},overlaps)

    def test_own_note_uplift_is_not_superseded_or_reported(self):
        from managed.automation import work
        draft=self.new_note()
        note=self.review_note(draft,metadata={'id':'own-note','problem_ids':['new-result']})
        value=copy.deepcopy(draft['request']);value['id']='own-uplift'
        value['inputs'].update(note_round='uplift',automation_parent={
            'task_id':note['id'],'purpose':'shortnote-uplift','result_hash':digest(note['data']['result'])})
        uplift=self.ledger.tasks.add(value)
        self.tick();self.tick()
        self.assertEqual(self.ledger.tasks.get(uplift['id']),uplift)
        self.assertEqual(work(self.ledger.tasks,self.root)['note_coverage_overlap'],[])

    def test_covering_note_ancestor_is_not_reported(self):
        from managed.automation import work
        draft=self.new_note()
        value=copy.deepcopy(draft['request']);value['id']='child-revision'
        value['inputs'].update(note_round='uplift',automation_parent={
            'task_id':draft['id'],'purpose':'revision','result_hash':'0'*64})
        child=self.ledger.tasks.add(value)
        note=self.review_note(child,metadata={'id':'own-note','problem_ids':['new-result']})
        current=self.ledger.tasks.get(draft['id'])
        self.ledger.tasks.update(current['id'],current['revision'],'revising',{'agent_id':'agt-old'})
        self.tick()
        self.assertIn('new-result',__import__('managed.pipeline',fromlist=['x']).note_coverage(
            self.ledger.tasks.all(),self.ledger.tasks))
        self.assertEqual(work(self.ledger.tasks,self.root)['note_coverage_overlap'],[])

    def test_non_pass_non_completed_or_stale_metadata_does_not_cover(self):
        note=self.family_note();self.tick()
        self.config['kinds']['mathesis']=False
        current=self.ledger.tasks.get(note['id'])
        for verdict,outcome,changed in [('HOLD','completed',False),('BOUNCE','completed',False),
                                        ('PASS','hold',False),('PASS','needs-decision',False),
                                        ('PASS','completed',True)]:
            with self.subTest(verdict=verdict,outcome=outcome,changed=changed):
                data=copy.deepcopy(current['data']);data['review']['verdict']=verdict
                data['result']['outcome']=outcome
                if changed:data['result']['report']='Changed after PASS'
                row=self.ledger.tasks.update(note['id'],self.ledger.tasks.get(note['id'])['revision'],'approved',data)
                self.assertEqual(note_coverage([row],self.ledger.tasks),{})
        self.catalog['results'].append(self.result('sibling'));self.write_tables();self.tick()
        self.assertTrue(any(r['owner']=='result-sibling' for r in self.ledger.tasks.all()))

    def test_reviewed_manifest_formats(self):
        for manifest in ['metadata.json','handoff.json','note-v2.json']:
            with self.subTest(manifest=manifest):
                note=self.review_note(self.new_note(),metadata={'id':'family-note','problem_ids':['sibling']},manifest=manifest)
                self.tick()
                self.assertEqual(note_coverage(self.ledger.tasks.all(),self.ledger.tasks)['sibling'][0]['id'],note['id'])
                # Reset the candidate's cached coverage to exercise each format.
                self.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key LIKE 'note-coverage:%'")

    def test_existing_publication_metadata_is_reused_without_download(self):
        note=self.review_note(self.new_note())
        row=self.ledger.tasks.update(note['id'],note['revision'],'handoff-ready',{
            **note['data'], 'publication_loop':{'result_hash':digest(note['data']['result']),
                'note_id':'family-note','problem_ids':['new-result','sibling']}})
        self.catalog['results'].append(self.result('sibling'));self.write_tables();self.tick()
        self.assertEqual(self.ledger.tasks.get(row['id']),row)
        self.assertFalse(any(r['owner']=='result-sibling' for r in self.ledger.tasks.all()))

    def test_coverage_metadata_reads_obey_cap_and_tick_deadline(self):
        from managed.tick import Tick
        note=self.family_note()
        value=copy.deepcopy(note['request']);value['id']='second-family-note'
        self.review_note(self.ledger.tasks.add(value),metadata={
            'id':'family-note','problem_ids':['new-result','sibling','other-sibling']})
        self.catalog['results'].append(self.result('uncovered'));self.write_tables()
        self.config['pipeline']['max_new_tasks_per_tick']=1
        tick=Tick(seconds=0);tick.bind(self.ledger);self.tick()
        self.assertEqual(note_coverage(self.ledger.tasks.all(),self.ledger.tasks),{})
        del self.ledger.tick
        self.tick()
        self.assertEqual(len(note_coverage(self.ledger.tasks.all(),self.ledger.tasks)['sibling']),1)
        self.assertFalse(any(r['owner']=='result-uncovered' for r in self.ledger.tasks.all()))
        self.tick()
        self.assertEqual(len(note_coverage(self.ledger.tasks.all(),self.ledger.tasks)['sibling']),2)
        self.assertTrue(any(r['owner']=='result-uncovered' for r in self.ledger.tasks.all()))

    def test_metadata_hash_mismatch_does_not_establish_coverage(self):
        self.family_note();self.remote.run=lambda *args: (Path(args[args.index('--dir')+1])/'metadata.json').write_text('{}')
        self.catalog['results'].append(self.result('sibling'));self.write_tables();self.tick()
        self.assertTrue(any(r['owner']=='result-sibling' for r in self.ledger.tasks.all()))

    def test_first_snapshot_is_baseline_and_paused_changes_survive_restart(self):
        self.tick();self.assertEqual(self.ledger.tasks.all(),[])
        self.catalog['results'].append(self.result('new-result'));self.write_tables();self.tick()
        self.assertEqual(status(self.ledger.tasks,self.root)['new_results_waiting'],1)
        self.assertEqual(self.ledger.tasks.all(),[])
        self.ledger.tasks.close()
        # Ledger download names are immutable assets, so restore to a fresh directory.
        self.folder=self.root/'restored';self.folder.mkdir();self.ledger=Ledger(self.remote,self.folder)
        self.config['paused']=False;self.tick();self.tick()
        self.assertEqual(len(self.ledger.tasks.all()),1)
        self.assertEqual(self.ledger.tasks.all()[0]['request']['inputs']['pipeline']['result_id'],'new-result')

    def test_upstream_tip_and_workflow_updates_do_not_repeat_a_result(self):
        note=self.new_note()
        self.catalog['source_commit']='c'*40
        for row in self.catalog['results']:row['upstream']['commit']='c'*40
        self.write_tables()
        reconcile(self.ledger,self.config,self.root,self.time,revision='d'*40)
        self.assertEqual([r['id'] for r in self.ledger.tasks.all()],[note['id']])
        self.assertEqual(self.ledger.tasks.get(note['id'])['request']['inputs']['result']['upstream']['commit'],'a'*40)

    def test_repin_relinks_source_and_approved_successor_derives_downstream(self):
        self.contacts=[self.contact()];self.write_tables();note=self.new_note()
        for current in ['b'*64,'c'*64]:
            with patch('managed.control.workflow',return_value=current), patch.object(control,'ROOT',self.root), \
                    patch.object(control,'unit',side_effect=lambda ledger,lane,key,step=None:
                                 nullcontext(step!='claim')):
                advance(self.ledger,CMA(),self.config,self.folder,revision='d'*40)
            old=self.ledger.tasks.get(note['id'])
            self.assertEqual(old['state'],'superseded')
            note=self.ledger.tasks.get(old['data']['successor'])
            link=self.ledger.tasks.db.execute('SELECT task_id FROM pipeline_sources WHERE result_id=?',
                                               ('new-result',)).fetchone()[0]
            self.assertEqual(link,note['id'])
            self.assertEqual(status(self.ledger.tasks,self.root)['source_notes'],1)
        note=self.review_note(note);self.tick();self.tick()
        children=[r for r in self.ledger.tasks.all() if r['kind']!='shortnote']
        self.assertEqual(sorted(r['kind'] for r in children),['firstcontact','mathesis'])
        for child in children:
            self.assertEqual(child['request']['inputs']['pipeline']['note_task_id'],note['id'])
            source_gate(child['request'],self.ledger.tasks,self.root)

    def test_disabled_shortnote_retains_observations_across_restart_for_later_derivation(self):
        self.tick();self.config['paused']=False;self.config['kinds']['shortnote']=False
        self.catalog['results'].append(self.result('new-result'));self.write_tables();self.tick()
        self.catalog['results'][-1]['upstream']['resolution_kind']='refuted';self.write_tables();self.tick()
        self.assertEqual(self.ledger.tasks.all(),[])
        self.assertEqual(status(self.ledger.tasks,self.root)['new_results_waiting'],1)
        self.ledger.tasks.close();self.folder=self.root/'restored';self.folder.mkdir()
        self.ledger=Ledger(self.remote,self.folder)
        self.config['kinds']['shortnote']=True;self.tick();self.tick()
        rows=self.ledger.tasks.all();self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['kind'],'shortnote')
        self.assertEqual(rows[0]['request']['inputs']['result']['upstream']['resolution_kind'],'refuted')

    def test_downstream_kind_flags_are_independent_and_resume_once(self):
        self.contacts=[self.contact()];self.write_tables();self.review_note(self.new_note())
        self.config['pipeline']['max_new_tasks_per_tick']=1
        self.config['kinds']['firstcontact']=False;self.config['kinds']['mathesis']=False
        self.tick();self.assertEqual([r['kind'] for r in self.ledger.tasks.all()],['shortnote'])
        self.config['kinds']['firstcontact']=True;self.tick();self.tick()
        self.assertEqual(sorted(r['kind'] for r in self.ledger.tasks.all()),['firstcontact','shortnote'])
        self.config['kinds']['firstcontact']=False;self.config['kinds']['mathesis']=True
        self.tick();self.tick()
        self.assertEqual(sorted(r['kind'] for r in self.ledger.tasks.all()),['firstcontact','mathesis','shortnote'])
        self.config['kinds']['firstcontact']=True;self.tick()
        self.assertEqual(len(self.ledger.tasks.all()),3)

    def test_changed_resolution_creates_new_source_and_blocks_old_note(self):
        note=self.new_note();self.catalog['results'][-1]['upstream']['resolution_kind']='refuted';self.write_tables();self.tick()
        self.assertEqual(len(self.ledger.tasks.all()),2)
        with self.assertRaisesRegex(ValueError,'identity changed'):source_gate(note['request'],self.ledger.tasks,self.root)

    def test_changing_declarations_leave_one_live_draft_even_on_reversion(self):
        note = self.new_note()
        tasks = self.ledger.tasks
        upstream = self.catalog['results'][-1]['upstream']
        first = upstream['declaration_gids'][0]
        for step, declarations in enumerate(([first, 'Fixture.second'], ['Fixture.second', first],
                                             ['Fixture.third'], [first], ['Fixture.third'])):
            upstream.update(commit=str(step) * 40, declaration_gids=declarations)
            self.write_tables()
            if step == 2:
                note = tasks.update(note['id'], note['revision'], 'held', {'reason': 'Synthetic preflight'})
            self.tick()
            rows = tasks.all()
            self.tick()
            self.assertEqual(tasks.all(), rows)
            current, = [r for r in rows if r['state'] != 'superseded']
            self.assertEqual(current['state'], 'queued')
            source_gate(current['request'], tasks, self.root)
            self.assertEqual(tasks.db.execute("SELECT task_id FROM pipeline_sources WHERE result_id='new-result'")
                             .fetchone()[0], current['id'])
            if step == 1:
                self.assertEqual(note, current)
            else:
                prior = tasks.get(note['id'])
                self.assertEqual(prior['data']['successor'], current['id'])
                self.assertEqual(prior['request'], note['request'])
                self.assertEqual(prior['data']['reason'], 'Superseded by the current upstream short note')
                with self.assertRaisesRegex(ValueError, 'identity changed'):
                    source_gate(note['request'], tasks, self.root)
            note = current

    def test_dry_run_counts_historical_siblings_and_preserves_every_byte(self):
        from managed.tasks import WORKFLOW_CHANGED
        note = self.new_note()
        tasks = self.ledger.tasks
        for name, reason in [('old-queue', ''), ('old-hold', 'Synthetic source hold'),
                             ('protected', WORKFLOW_CHANGED), ('current-copy', '')]:
            value = copy.deepcopy(note['request'])
            value['id'] = name
            if name != 'current-copy':
                value['inputs']['pipeline']['source_identity'] = 'd' * 64
            tasks.add(value)
            if reason:
                data = {'reason': reason}
                if name == 'protected':
                    data['execution_history'] = [{'operation_id': 'synthetic-original'}]
                tasks.update(name, 1, 'held', data)
        tasks.update(note['id'], note['revision'], 'held', {'reason': WORKFLOW_CHANGED})
        path = self.root / 'private ?snapshot.sqlite'
        tasks.snapshot(path)
        before = path.read_bytes()
        command = [sys.executable, '-m', 'managed.control', 'source-reconciliation', '--dry-run', '--ledger']
        output = subprocess.run([*command, str(path)], check=True, capture_output=True, text=True,
                                env={**os.environ, 'OUTREACH_PUBLIC_LOG': '1'})
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(output.stderr, '')
        self.assertEqual(json.loads(output.stdout), {
            'supersede_queued': 1, 'supersede_held': 1, 'protected_notes': 1, 'stage_current': 0,
            'relink_current': 1, 'workflow_changed_eligible': 0, 'workflow_changed_superseded': 1,
            'workflow_changed_superseded_by_newer': 1, 'workflow_changed_retained': 1,
            'workflow_changed_retained_reasons': {'execution-evidence': 1}})
        missing = self.root / 'not-a-ledger.sqlite'
        refused = subprocess.run([*command, str(missing)], capture_output=True, text=True)
        self.assertNotEqual(refused.returncode, 0)
        self.assertFalse(missing.exists())
        self.assertNotIn(str(missing), refused.stderr)
        for suffix in ('-wal', '-journal'):
            sidecar = Path(str(path) + suffix)
            sidecar.write_bytes(b'synthetic')
            refused = subprocess.run([*command, str(path)], capture_output=True, text=True)
            self.assertNotEqual(refused.returncode, 0)
            self.assertEqual(refused.stdout, '')
            self.assertEqual(sidecar.read_bytes(), b'synthetic')
            sidecar.unlink()
        self.tick()
        for key in ('old-queue', 'old-hold'):
            self.assertEqual(tasks.get(key)['data']['successor'], 'current-copy')
        self.assertEqual(tasks.get('protected')['state'], 'held')
        self.assertEqual(tasks.get(note['id'])['state'], 'held')
        self.assertEqual(tasks.get('current-copy')['state'], 'queued')
        advance(self.ledger, CMA(), {**self.config, 'paused': False, 'max_active': 0},
                self.folder, revision='b' * 40)
        self.assertEqual(tasks.get(note['id'])['state'], 'superseded')
        self.assertEqual(tasks.get(note['id'])['data']['successor'], 'current-copy')
        self.assertEqual(tasks.db.execute("SELECT task_id FROM pipeline_sources WHERE result_id='new-result'")
                         .fetchone()[0], 'current-copy')

    def test_workflow_mathesis_checks_exact_reviewed_sources_and_direct_ownership(self):
        from managed import source_notes
        from managed.tasks import WORKFLOW_CHANGED
        tasks = self.ledger.tasks
        note = self.review_note(self.new_note())
        binding = {'task_id': note['id'], 'result_hash': digest(note['data']['result'])}
        for name, link in [('valid', binding), ('wrong', {**binding, 'result_hash': 'f' * 64}),
                           ('missing', {**binding, 'task_id': 'missing-parent'})]:
            value = {**note['request'], 'kind': 'mathesis', 'id': name, 'owner': 'owner-' + name,
                     'inputs': {'note_sources': [link], 'note': note['data']['result']}}
            tasks.add(value)
            tasks.update(name, 1, 'held', {'reason': WORKFLOW_CHANGED})
        def decisions():
            return source_notes.workflow_holds(tasks.db, tasks.all())
        self.assertEqual(decisions(), ({'valid'}, {}))
        claim = {'schema': 'outreach.note-chain.v1', 'result_hash': binding['result_hash'],
                 'workflow_hash': note['request']['workflow_hash']}
        owned = tasks.update(note['id'], note['revision'], note['state'], {**note['data'], 'note_chain': claim})
        self.assertEqual(decisions(), (set(), {}))
        with self.assertRaisesRegex(ValueError, 'Only workflow-stale'):
            tasks.repin('valid', 2, 'c' * 64, 'c' * 40)
        tasks.update(note['id'], owned['revision'], note['state'], note['data'])
        child = tasks.repin('valid', 2, 'c' * 64, 'c' * 40)
        self.assertEqual(child['state'], 'queued')
        self.assertEqual(child['request']['inputs']['note_sources'], [binding])
        self.assertEqual(decisions(), (set(), {}))

    def test_source_change_protects_execution_history_receipts_and_lineage(self):
        note = self.new_note()
        tasks = self.ledger.tasks
        from managed.queue import Queue
        Queue(None, {'firstcontact': 'f' * 64}, connection=tasks.db)
        tasks.add({**note['request'], 'id': 'delivery-bound'})
        tasks.db.execute("INSERT INTO items VALUES('delivery-bound','verified',1,'firstcontact','')")
        for key in ('agent_id', 'prompt', 'create_key', 'operation_id', 'command_key', 'response_id',
                    'execution_history', 'execution_restart', 'review', 'result', 'delivery_attempt',
                    'sent_receipt', 'draft_receipt', 'note_chain', 'hosted_review'):
            tasks.add({**note['request'], 'id': 'protected-' + key})
            tasks.update('protected-' + key, 1, 'held', {key: None})
        tasks.add({**note['request'], 'id': 'requeued'})
        tasks.update('requeued', 1, 'running', {'agent_id': 'synthetic'})
        tasks.update('requeued', 2, 'queued', {})
        child = copy.deepcopy(note['request'])
        child['inputs'].update(note_round='uplift', automation_parent={
            'task_id': note['id'], 'purpose': 'shortnote-uplift', 'result_hash': 'e' * 64})
        tasks.add({**child, 'id': 'continuation'})
        self.review_note(note)
        before = tasks.all()
        self.catalog['results'][-1]['upstream']['declaration_gids'].append('Fixture.extension')
        self.write_tables()
        self.tick()
        self.assertEqual([tasks.get(r['id']) for r in before], before)
        self.assertEqual(len(tasks.all()), len(before) + 1)

    def test_stale_pass_preserved_and_current_running_chain_reused(self):
        approved = self.review_note(self.new_note(), metadata={'id': 'fixture', 'problem_ids': ['new-result']})
        tasks = self.ledger.tasks
        self.catalog['results'][-1]['upstream']['declaration_gids'].append('Fixture.updated')
        self.write_tables()
        self.tick()
        current, = [r for r in tasks.all() if r['state'] == 'queued']
        current = tasks.update(current['id'], 1, 'running', {'agent_id': 'synthetic'})
        tasks.add({**approved['request'], 'id': 'replayed'})
        tasks.db.execute("UPDATE pipeline_sources SET task_id=NULL WHERE result_id='new-result'")
        self.tick()
        self.tick()
        self.assertEqual(len(tasks.all()), 3)
        self.assertEqual(tasks.get(approved['id']), approved)
        self.assertEqual(tasks.get(current['id']), current)
        self.assertEqual(tasks.get('replayed')['data']['successor'], current['id'])
        self.assertEqual(tasks.db.execute("SELECT task_id FROM pipeline_sources WHERE result_id='new-result'")
                         .fetchone()[0], current['id'])

    def test_new_draft_and_predecessor_retirement_roll_back_together(self):
        note = self.new_note()
        tasks = self.ledger.tasks
        self.catalog['results'][-1]['upstream']['declaration_gids'] = ['Fixture.changed']
        self.write_tables()
        tasks.db.execute("""CREATE TRIGGER reject_new_note BEFORE UPDATE OF task_id ON pipeline_sources
            WHEN NEW.task_id IS NOT NULL BEGIN SELECT RAISE(ABORT,'fixture rollback'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'fixture rollback'):
            self.tick()
        self.assertEqual(tasks.all(), [note])
        self.assertEqual(tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0], 1)
        tasks.db.execute('DROP TRIGGER reject_new_note')
        self.tick()
        self.assertEqual(tasks.get(note['id'])['state'], 'superseded')

    def test_approved_note_derives_mail_and_mathesis_once_with_exact_parent(self):
        self.contacts=[self.contact()];self.write_tables()
        note=self.review_note(self.new_note());self.tick();self.tick()
        rows=self.ledger.tasks.all()
        self.assertEqual(sorted(r['kind'] for r in rows),['firstcontact','mathesis','shortnote'])
        for child in rows:
            if child['kind']=='shortnote':continue
            self.assertEqual(child['request']['inputs']['pipeline']['note_task_id'],note['id'])
            source_gate(child['request'],self.ledger.tasks,self.root)
        self.assertEqual(next(r for r in rows if r['kind']=='firstcontact')['request']['inputs']['recipient_emails'],['author@sample.example.invalid'])
        mail=next(r for r in rows if r['kind']=='firstcontact')
        changed=copy.deepcopy(note['data']);changed['result']['report']='Revised result'
        self.ledger.tasks.update(note['id'],note['revision'],'approved',changed)
        with self.assertRaisesRegex(ValueError,'version changed'):source_gate(mail['request'],self.ledger.tasks,self.root)

    def test_operator_reopen_revises_and_derives_fresh_handoff(self):
        from managed import automation, note_closure
        from fixture_config import test_config

        self.contacts = [self.contact('invented-author')]
        self.contacts[0]['email'] = 'invented-author@example.org'
        self.write_tables()
        tasks = self.ledger.tasks
        note = self.new_note()
        original = copy.deepcopy(note['request'])
        original['inputs']['review_revisions'] = 1
        tasks.db.execute('UPDATE tasks SET request=?,request_hash=? WHERE id=?',
                         (canonical(original), digest(original), note['id']))
        note = self.review_note(tasks.get(note['id']))
        note = tasks.update(note['id'], note['revision'], 'handoff-ready', note['data'])
        self.tick()
        old_handoff, = tasks.of_kinds('mathesis')
        old_mail, = tasks.of_kinds('firstcontact')
        self.ledger.save(force=True)
        self.remote.ensure = lambda: None
        self.remote.send_journal_assets = lambda: []
        reason = '1. Credit the invented lemma at first use and in the abstract.'
        with patch.object(control, 'Releases', return_value=self.remote), \
             patch.object(control, 'load_config', return_value=test_config()), \
             patch.object(control, 'review_key', return_value='secret'), redirect_stdout(io.StringIO()) as output:
            control.main(['shortnote-reopen', '--task', note['id'], '--reason', reason])
        receipt = json.loads(output.getvalue())
        self.assertEqual(receipt['writer_reason'], reason)
        asset = receipt['asset']
        envelope = json.loads(self.remote.assets[asset])
        self.assertEqual(asset, 'shortnote-reopen-' + digest(envelope) + '.json')
        self.assertEqual(tasks.get(note['id']), note)
        self.assertEqual(self.ledger.ingest('secret'), [])
        reopened = tasks.get(note['id'])
        self.assertEqual(reopened['state'], 'bounced')
        self.assertEqual(reopened['data']['review']['verdict'], 'BOUNCE')
        self.assertEqual(reopened['data']['review']['operator_reopen'], digest(envelope))
        self.assertEqual(tasks.get(old_handoff['id'])['state'], 'superseded')
        self.assertEqual(tasks.get(old_handoff['id'])['data']['reason'], reason)
        with self.assertRaisesRegex(ValueError, 'exact PASS'):
            note_closure.source_gate(old_mail['request'], tasks)

        self.config['automation'] = {'enabled': True, 'max_revisions': 1}
        for _ in range(2):
            automation.reconcile(self.ledger, self.config, self.root, revision='b' * 40)
            self.tick()
        revision, = [row for row in tasks.of_kinds('shortnote') if row['id'] != note['id']]
        self.assertEqual(revision['request']['inputs']['review_feedback']['reason'], reason)
        self.assertEqual(revision['request']['inputs']['review_revisions'], 2)
        self.assertEqual(tasks.get(note['id'])['data']['continuation_id'], revision['id'])
        self.assertEqual(tasks.of_kinds('mathesis'), [tasks.get(old_handoff['id'])])
        self.review_note(revision)
        self.tick()
        self.tick()
        handoff, = [row for row in tasks.of_kinds('mathesis') if row['state'] != 'superseded']
        self.assertEqual(handoff['request']['inputs']['pipeline']['note_task_id'], revision['id'])
        self.assertEqual(len(tasks.of_kinds('mathesis')), 2)
        new_mail, = [row for row in tasks.of_kinds('firstcontact') if row['id'] != old_mail['id']]
        note_closure.source_gate(new_mail['request'], tasks)
        with self.assertRaisesRegex(ValueError, 'exact PASS'):
            note_closure.source_gate(old_mail['request'], tasks)

        before = tasks.all()
        self.remote.assets['shortnote-reopen-invented-replay.json'] = self.remote.assets[asset]
        self.assertEqual(self.ledger.ingest('secret'), [])
        self.assertEqual(tasks.all(), before)

    def test_pass_on_a_needs_decision_note_derives_nothing(self):
        self.contacts=[self.contact()];self.write_tables()
        note=self.new_note()
        row=self.review_note(note,None)
        data=copy.deepcopy(row['data']);data['result']['outcome']='needs-decision'
        row=self.ledger.tasks.update(row['id'],row['revision'],'awaiting-review',data)
        envelope={'binding':self.ledger.tasks.review_binding(row),'reviewer':'local-claude-loop',
                  'verdict':'PASS','reason':'Question is warranted','evidence_ref':'private:review'}
        envelope['signature']=hmac.new(b'secret',canonical(envelope).encode(),hashlib.sha256).hexdigest()
        self.ledger.tasks.verdict(envelope,'secret');self.tick();self.tick()
        self.assertEqual([r['kind'] for r in self.ledger.tasks.all()],['shortnote'])

    def test_unreviewed_or_bounced_note_produces_no_downstream_task(self):
        note=self.review_note(self.new_note(),None);self.tick()
        self.assertEqual(len(self.ledger.tasks.all()),1)
        self.ledger.tasks.update(note['id'],note['revision'],'bounced',note['data']);self.tick()
        self.assertEqual(len(self.ledger.tasks.all()),1)

    def test_refusal_and_prior_sent_block_cold_outreach_but_not_mathesis(self):
        self.contacts=[self.contact('refused'),self.contact('existing',sent=True)]
        self.refusals=[{'id':'boundary','active':True,'name':'refused','emails':['refused@sample.example.invalid']}]
        self.write_tables();self.review_note(self.new_note());self.tick()
        self.assertEqual(sorted(r['kind'] for r in self.ledger.tasks.all()),['mathesis','shortnote'])
        self.assertEqual(len(status(self.ledger.tasks,self.root)['outreach_waits']),2)

    def test_missing_contacts_are_visible_and_registration_resumes_outreach(self):
        self.review_note(self.new_note());self.tick()
        self.assertIn('No verified author',status(self.ledger.tasks,self.root)['outreach_waits'][0]['reason'])
        self.contacts=[self.contact()];self.write_tables();self.tick()
        self.assertEqual(sum(r['kind']=='firstcontact' for r in self.ledger.tasks.all()),1)

    def linked_note(self, name, **inputs):
        from managed.pipeline import request
        result = self.result(name)
        self.catalog['results'].append(result)
        link = {'scenario': 3, 'result_id': name, 'source_identity': source_identity(result)}
        note = self.ledger.tasks.add(request('shortnote', link, 'result-'+name,
            {'pipeline': link, 'result': result, **inputs}, 'b'*40))
        self.ledger.tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',
            (name, source_identity(result), canonical(result), 0, note['id']))
        return note

    def timed_notes(self, limit):
        from managed.tick import Tick
        visited = []
        # Charge one second per admitted note, independent of earlier lanes.
        tick = Tick(seconds=limit, clock=lambda: len(visited))
        tick.bind(self.ledger)
        allow = tick.allow

        def count(lane, key):
            admitted = allow(lane, key)
            if admitted and lane == 'pipeline-notes':
                visited.append(key)
            return admitted

        with patch.object(tick, 'allow', count):
            self.tick()
        tick.finish()
        return visited, tick.pending['pipeline-notes']

    def test_pipeline_notes_spends_first_tick_on_ready_notes_only(self):
        self.tick()
        self.config['paused'] = False
        self.config['kinds'].update(shortnote=False, mathesis=False)
        tasks = self.ledger.tasks
        for i in range(100):
            old = self.linked_note(f'old-{i}', note_round='draft')
            if i % 2:
                tasks.update(old['id'], old['revision'], 'superseded', {})
        draft = self.linked_note('draft', note_round='draft')
        tasks.update(draft['id'], draft['revision'], 'approved',
                     {'review': {'verdict': 'PASS'}, 'result': {'outcome': 'completed'}})
        self.review_note(self.linked_note('manual', pipeline={}))
        for name in ('unreviewed', 'question'):
            row = self.review_note(self.linked_note(name))
            data = row['data']
            if name == 'unreviewed':
                del data['review']
            else:
                data['result']['outcome'] = 'needs-decision'
            tasks.update(row['id'], row['revision'], 'approved', data)
        ready = [self.review_note(self.linked_note(name)) for name in ('one', 'two')]
        self.contacts = [{**self.contact(name), 'problem_ids': [name]} for name in ('one', 'two')]
        self.write_tables()
        self.assertEqual(self.timed_notes(2), ([row['id'] for row in ready], []))
        mail = tasks.of_kinds('firstcontact')
        self.assertEqual(len(mail), 2)
        for row, note, contact in zip(mail, ready, self.contacts):
            inputs = row['request']['inputs']
            self.assertEqual(inputs['pipeline'], {**note['request']['inputs']['pipeline'], 'scenario': 2,
                'note_task_id': note['id'], 'note_result_hash': digest(note['data']['result']),
                'recipient_group': 'posing-authors'})
            self.assertEqual(inputs['recipient_emails'], [contact['email']])
            self.assertEqual(row['owner'], contact['id'])

    def test_pipeline_notes_rotates_unreachable_notes_and_replaces_held_letter(self):
        self.tick()
        self.config['paused'] = False
        self.config['kinds']['shortnote'] = False
        notes = [self.review_note(self.linked_note(name))
                 for name in ('unknown', 'excluded', 'unregistered', 'reachable')]
        held = self.legacy_outreach(notes[-1], 'reachable', 'held')
        self.contacts = [{**self.contact('excluded', sent=True), 'problem_ids': ['excluded']},
                         {**self.contact('reachable'), 'problem_ids': ['reachable']}]
        self.write_tables()

        visits = [self.timed_notes(2)[0] for _ in range(6)]
        self.assertEqual(visits[0][0], notes[-1]['id'])
        self.assertCountEqual(visits[0] + visits[1], [n['id'] for n in notes])
        tasks = self.ledger.tasks
        self.assertCountEqual([r['request']['inputs']['pipeline']['note_task_id']
                               for r in tasks.of_kinds('mathesis')], [n['id'] for n in notes])
        self.assertEqual(tasks.get(held['id']), held)
        mail = [r for r in tasks.of_kinds('firstcontact') if r['id'] != held['id']]
        self.assertEqual(len(mail), 1)
        link = mail[0]['request']['inputs']['pipeline']
        self.assertEqual(link['note_task_id'], notes[-1]['id'])
        self.assertEqual(link['recipient_group'], 'posing-authors')

    def test_pipeline_notes_preserves_deferred_order_within_contact_groups(self):
        self.tick()
        self.config['paused'] = False
        self.config['kinds'].update(shortnote=False, mathesis=False)
        notes = [self.review_note(self.linked_note(name)) for name in ('a', 'b', 'c', 'd')]
        a, b, c, d = [note['id'] for note in notes]
        self.legacy_outreach(notes[0], 'a')
        self.legacy_outreach(notes[1], 'b')
        self.legacy_outreach(notes[3], 'd', 'superseded')
        self.contacts = [{**self.contact(name), 'problem_ids': [name]} for name in ('a', 'b', 'c', 'd')]
        self.write_tables()
        saved = {'units': {'pipeline-notes': ['obsolete', d, b, a]}}
        self.ledger.tasks.db.execute("INSERT INTO pipeline_state VALUES('tick_deferred',?)", (canonical(saved),))
        self.assertEqual(self.timed_notes(2), ([d, b], [c, a]))
        self.assertEqual(self.timed_notes(2), ([c, a], [b, d]))
        self.config['kinds'].update(firstcontact=False, mathesis=True)
        self.assertEqual(self.timed_notes(2), ([b, d], [a, c]))
        self.assertEqual([r['request']['inputs']['pipeline']['note_task_id']
                          for r in self.ledger.tasks.of_kinds('mathesis')], [b, d])

    def test_pipeline_notes_resumes_other_group_after_one_unit(self):
        self.tick()
        self.config['paused'] = False
        self.config['kinds']['shortnote'] = False
        other = self.review_note(self.linked_note('other'))
        self.legacy_outreach(other, 'other')
        names = ('one', 'two', 'three')
        ready = [self.review_note(self.linked_note(name)) for name in names]
        self.contacts = [{**self.contact(name), 'problem_ids': [name]} for name in names]
        self.write_tables()
        self.assertEqual(self.timed_notes(1)[0], [ready[0]['id']])
        self.assertEqual(self.timed_notes(1)[0], [other['id']])
        self.assertEqual(self.timed_notes(1)[0], [ready[1]['id']])
        self.assertIn(other['id'], [r['request']['inputs']['pipeline']['note_task_id']
                                    for r in self.ledger.tasks.of_kinds('mathesis')])

    def test_creation_budget_and_explicit_backfill(self):
        self.tick();self.config['paused']=False;self.config['pipeline']['max_new_tasks_per_tick']=1
        self.config['pipeline']['backfill_result_ids']=['historical']
        self.catalog['results'] += [self.result('second'),self.result('third')];self.write_tables()
        self.tick();self.assertEqual(len(self.ledger.tasks.all()),1)
        self.tick();self.assertEqual(len(self.ledger.tasks.all()),2)
        self.tick();self.assertEqual(len(self.ledger.tasks.all()),3)

    def test_daily_depends_on_upstream_calendar_window_without_mail_or_submission(self):
        self.tick();self.config['paused']=False;self.config['pipeline']['daily']=True
        self.time=datetime(2026,11,1,0,10,tzinfo=ZONE);self.tick()
        rows=self.ledger.tasks.all();self.assertEqual(len(rows),1)
        daily=rows[0];self.assertEqual(daily['kind'],'daily')
        self.assertEqual(daily['request']['inputs']['covered_days'],['2026-10-31'])
        self.assertEqual(daily['request']['inputs']['pipeline']['upstream_commit'],'a'*40)
        self.tick();self.assertEqual(len(self.ledger.tasks.all()),1)

    def test_source_removed_before_cma_admission_is_held_without_a_call(self):
        note=self.new_note();self.catalog['results'][-1]['upstream_status']='absent-at-current-snapshot';self.write_tables()
        cma=CMA()
        with patch('managed.control.ROOT',self.root), patch('managed.control.workflow',return_value=note['request']['workflow_hash']):
            advance(self.ledger,cma,self.config,self.folder)
        self.assertEqual(self.ledger.tasks.get(note['id'])['state'],'held')
        self.assertFalse(cma.creates)

    def test_malformed_provenance_fails_before_lookup_or_cma(self):
        note=self.new_note()
        for value in ['not-an-object',{}, {'scenario':2}, {'scenario':3}]:
            request=copy.deepcopy(note['request']);request['inputs']['pipeline']=value
            with self.assertRaises(ValueError):source_gate(request,self.ledger.tasks,self.root)

    def test_routed_note_runs_through_coordinator_and_waits_for_signed_review(self):
        self.contacts=[self.contact()];self.write_tables();note=self.new_note();cma=CMA()
        data={'note.tex':b'fixture source','note.pdf':b'%PDF-1.4 fixture'}
        result={'schema_version':1,'task_id':note['id'],'outcome':'completed','report':'Fixture for routing, not research.',
                'formalization_gaps':[], 'value_assessment':{'verdict':'substantial','reasons':'Proves the previously open general case.'},
                'author_contacts':[], 'author_contacts_reason':'Routing fixture: no researched author evidence.',
                'artifacts':[{'release_tag':'outreach-task-'+note['id'],'name':name,'bytes':len(raw),
                              'sha256':hashlib.sha256(raw).hexdigest(),'role':'note-pdf' if name.endswith('.pdf') else 'note-tex'}
                             for name,raw in data.items()],'packet':None}
        cma.response=lambda _: {'status':'completed','output':[{'type':'message','content':[{'type':'output_text','text':json.dumps(result)}]}]}
        def download(*args):
            name=args[args.index('--pattern')+1];folder=Path(args[args.index('--dir')+1]);(folder/name).write_bytes(data[name])
        self.remote.run=download;self.remote.repo='fixture/repo'
        with patch('managed.control.ROOT',self.root), patch('managed.control.workflow',return_value=note['request']['workflow_hash']):
            advance(self.ledger,cma,self.config,self.folder)
        row=self.ledger.tasks.get(note['id']);self.assertEqual(row['state'],'awaiting-review')
        self.assertEqual(len(cma.creates),1);self.assertEqual(len(cma.commands),1)
        self.assertEqual(cma.retired,['agt_test']);self.tick()
        self.assertEqual(len(self.ledger.tasks.all()),1)
        envelope={'binding':self.ledger.tasks.review_binding(row),'reviewer':'local-claude-loop','verdict':'PASS',
                  'reason':'Routing fixture reviewed','evidence_ref':'fixture:review'}
        envelope['signature']=hmac.new(b'secret',canonical(envelope).encode(),hashlib.sha256).hexdigest()
        self.ledger.tasks.verdict(envelope,'secret');self.tick()
        self.assertEqual(sorted(r['kind'] for r in self.ledger.tasks.all()),['firstcontact','mathesis','shortnote'])

    def test_reviewed_author_registration_then_next_tick_derives_one_firstcontact(self):
        from managed import author_contacts, automation, registry
        from test_author_contacts import proposal
        # Needed by the same production view renderer used by apply-author-contacts.
        registry.write(self.root,'positive',{'entries':[]})
        registry.write(self.root,'submissions',{'schema_version':1,'updated_on':'2026-11-01',
            'scope':'independent-team','verification':{'mailbox_check':'saved-evidence-only'},'papers':[]})
        self.contacts=[self.contact('existing',sent=True),
                       {'id':'contact-author','name':'Original Author','email':'author@example.invalid','problem_ids':[]}]
        self.refusals=[{'id':'boundary','active':True,'name':'Refused Author',
                        'emails':['refused@example.invalid'],'date':'2026-10-31',
                        'reason':'No further contact','quote':'Stop','source':'fixture'}]
        self.write_tables()
        note=self.new_note()
        authors=[proposal(),proposal('Refused Author','refused@example.invalid'),
                 proposal('existing','existing@sample.example.invalid')]
        # This alias must not create a second cold contact to the same scholar.
        authors[0]['emails'].append({'email':'alias@example.invalid','evidence_url':'https://example.invalid/author'})
        note=self.review_note(note,authors=authors)
        with patch('managed.daily_local.status',return_value={}):
            item=automation.work(self.ledger.tasks,self.root)['author_contacts_needed'][0]
        self.assertEqual(len(item['proposals']),1)  # The existing sent author is fully linked; the refused author is blocked.
        self.assertEqual(len(automation.work(self.ledger.tasks,self.root)['author_contacts_blocked']),1)
        outcome=author_contacts.apply(item['reviewed_proposal'],self.root,'secret')
        self.assertEqual(len(outcome['registered_or_linked']),2)
        self.assertEqual(len(outcome['linked_existing']),1)
        self.assertEqual(len(outcome['skipped']),1)
        linked=next(r for r in registry.read(self.root,'contacts')['contacts'] if r['id']=='contact-author')
        self.assertEqual(linked['problem_ids'],['new-result'])
        self.assertEqual(linked['problem_links'][0]['evidence'],authors[0]['source_url'])
        self.assertEqual(len(self.ledger.tasks.all()),1)  # Applying never enqueues.
        self.tick();self.tick()
        mail=[r for r in self.ledger.tasks.all() if r['kind']=='firstcontact']
        self.assertEqual(len(mail),1)
        self.assertEqual(mail[0]['request']['inputs']['recipient_emails'],['author@example.invalid'])
        self.assertEqual(mail[0]['request']['inputs']['pipeline']['note_task_id'],note['id'])
        source_gate(mail[0]['request'],self.ledger.tasks,self.root)

    def grouped_note(self):
        from test_author_contacts import proposal
        # Table order deliberately differs from the posing paper's author order.
        self.contacts = [self.contact('third'), self.contact('first'), self.contact('second')]
        self.contacts[1]['relationship'] = {'aliases': ['first-alias@sample.example.invalid']}
        self.write_tables()
        authors = [proposal(n, n+'@sample.example.invalid') for n in ('first', 'second', 'third')]
        authors[0]['emails'].append({'email':'first-alias@sample.example.invalid', 'evidence_url':'https://sample.example.invalid/first'})
        authors.insert(1, {**proposal('unreachable'), 'emails': [], 'email_omission_reason': 'No verified address'})
        return self.review_note(self.new_note(), authors=authors)

    def test_coauthors_get_one_letter_in_reviewed_author_order_without_alias_duplicates(self):
        note = self.grouped_note(); self.tick(); self.tick()
        mail = [r for r in self.ledger.tasks.all() if r['kind']=='firstcontact']
        self.assertEqual(len(mail), 1)
        inputs = mail[0]['request']['inputs']
        self.assertEqual(inputs['to'], ['first@sample.example.invalid'])
        self.assertEqual(inputs['cc'], ['second@sample.example.invalid', 'third@sample.example.invalid'])
        self.assertEqual(inputs['owner_ids'], ['contact-first', 'contact-second', 'contact-third'])
        self.assertEqual(inputs['recipient_emails'], inputs['to']+inputs['cc'])
        source_gate(mail[0]['request'], self.ledger.tasks, self.root)
        # Later registration/table reorder cannot create a second letter for the same note.
        self.contacts.reverse(); self.contacts.append(self.contact('later')); self.write_tables(); self.tick()
        self.assertEqual(len([r for r in self.ledger.tasks.all() if r['kind']=='firstcontact']), 1)

    def rederive_held_group(self, held):
        envelope = {'schema_version': 1, 'action': 'firstcontact-rederive',
            'task_id': held['id'], 'request_hash': held['request_hash'], 'revision': held['revision'],
            'reason': 'Updated registry'}
        envelope['signature'] = hmac.new(b'secret', canonical(envelope).encode(), hashlib.sha256).hexdigest()
        control.rederive_firstcontact(self.ledger.tasks, envelope, 'secret')

    def test_rederive_held_group_uses_new_registry_address_once(self):
        from managed import registry
        from test_author_contacts import proposal
        old = self.contact()
        self.contacts = [old]
        self.write_tables()
        note = self.review_note(self.new_note(), authors=[proposal(old['name'], old['email'])])
        self.tick()
        tasks = self.ledger.tasks
        group = next(r for r in tasks.all() if r['kind'] == 'firstcontact')
        pinned = tasks.repin(group['id'], group['revision'], 'c'*64, 'd'*40)
        held = tasks.update(pinned['id'], pinned['revision'], 'held', {'reason': 'Old address'})
        new = {**self.contact('current'), 'name': old['name'], 'problem_ids': []}
        self.contacts.append(new)
        self.write_tables()
        registry.mark_superseded(old['email'], new['email'], 'https://example.invalid/profile', self.root)
        self.tick()
        self.assertEqual(tasks.get(held['id']), held)
        self.rederive_held_group(held)
        self.tick()
        self.tick()
        self.assertEqual(tasks.get(held['id'])['state'], 'superseded')
        fresh, = [r for r in tasks.all() if r['kind'] == 'firstcontact' and r['state'] != 'superseded']
        self.assertEqual(fresh['state'], 'queued')
        inputs = fresh['request']['inputs']
        self.assertEqual(inputs['recipient_emails'], [new['email']])
        self.assertEqual(inputs['pipeline']['rederived_from'], held['id'])
        self.assertEqual(inputs['excluded_recipients'][0]['reason'], 'superseded-address')
        source_gate(fresh['request'], tasks, self.root)
        late = self.legacy_outreach(note, 'current')
        self.tick()
        self.assertEqual(tasks.get(late['id'])['data']['successor'], fresh['id'])

    def held_group_revision(self, revisions=1):
        from managed import registry
        from test_author_contacts import proposal
        old = {**self.contact('mira'), 'name': 'Mira Vale', 'email': 'mira.old@example.org'}
        self.contacts = [old]
        self.review_note(self.new_note(), authors=[proposal(old['name'], old['email'])])
        self.tick()
        tasks = self.ledger.tasks
        group, = tasks.of_kinds('firstcontact')
        for index in range(revisions):
            child = copy.deepcopy(group['request'])
            child['id'] = f'group-revision-{index + 1}'
            child['inputs']['automation_parent'] = {'task_id': group['id'], 'purpose': 'revision'}
            tasks.update(group['id'], group['revision'], 'revising', {'continuation_id': child['id']})
            group = tasks.add(child)
        held = tasks.update(group['id'], group['revision'], 'held', {'reason': 'Old address'})
        new = {**old, 'id': 'contact-current', 'email': 'mira.new@example.org', 'problem_ids': []}
        self.contacts.append(new)
        self.write_tables()
        registry.mark_superseded(old['email'], new['email'], 'https://example.org/profile', self.root)
        return held

    def test_rederive_group_revision_uses_new_registry_address_once(self):
        held = self.held_group_revision()
        self.rederive_held_group(held)
        self.tick()
        rows = self.ledger.tasks.of_kinds('firstcontact')
        self.assertEqual([r['state'] for r in rows], ['revising', 'superseded', 'queued'])
        inputs = rows[-1]['request']['inputs']
        self.assertEqual(inputs['recipient_emails'], ['mira.new@example.org'])
        self.assertEqual(inputs['pipeline']['rederived_from'], held['id'])
        self.tick()
        self.assertEqual(self.ledger.tasks.of_kinds('firstcontact'), rows)

    def test_rederive_group_releases_three_step_revision_chain(self):
        held = self.held_group_revision(revisions=2)
        self.rederive_held_group(held)
        self.tick()
        rows = self.ledger.tasks.of_kinds('firstcontact')
        self.assertEqual([r['state'] for r in rows], ['revising', 'revising', 'superseded', 'queued'])
        self.assertEqual(rows[-1]['request']['inputs']['pipeline']['rederived_from'], held['id'])

    def test_rederive_group_blocked_by_revising_row_without_descendant(self):
        tasks = self.ledger.tasks
        orphan = self.held_group_revision(revisions=0)
        tasks.update(orphan['id'], orphan['revision'], 'revising', {})
        other = tasks.add({**orphan['request'], 'id': 'unrelated-group'})
        held = tasks.update(other['id'], other['revision'], 'held', {'reason': 'Old address'})
        self.rederive_held_group(held)
        before = tasks.of_kinds('firstcontact')
        self.tick()
        self.assertEqual(tasks.of_kinds('firstcontact'), before)

    def test_held_group_revision_without_rederive_still_blocks(self):
        self.held_group_revision()
        before = self.ledger.tasks.of_kinds('firstcontact')
        self.tick()
        self.assertEqual(self.ledger.tasks.of_kinds('firstcontact'), before)

    def test_active_coauthor_thread_is_excluded_and_reported(self):
        self.grouped_note()
        (self.root/'tables/threads.json').write_text(json.dumps({'lines':[
            {'id':'active-first', 'stage':'exchange', 'correspondent':{'email':'first-alias@sample.example.invalid'}}]}))
        self.tick(); self.tick()
        mail = next(r for r in self.ledger.tasks.all() if r['kind']=='firstcontact')
        self.assertEqual(mail['request']['inputs']['to'], ['second@sample.example.invalid'])
        self.assertEqual(mail['request']['inputs']['cc'], ['third@sample.example.invalid'])
        excluded = mail['request']['inputs']['excluded_recipients']
        self.assertEqual(excluded[0]['email'], 'first@sample.example.invalid')
        self.assertEqual(excluded[0]['thread_ids'], ['active-first'])

    def legacy_outreach(self, note, name, state='queued'):
        from managed.pipeline import request
        link = {**note['request']['inputs']['pipeline'], 'scenario':2, 'note_task_id':note['id'],
                'note_result_hash':digest(note['data']['result']), 'contact_id':'contact-'+name}
        value = request('firstcontact',link,'contact-'+name,{'pipeline':link,
                        'recipient_emails':[name+'@sample.example.invalid']},'b'*40)
        row = self.ledger.tasks.add(value)
        if state!='queued':
            row = self.ledger.tasks.update(row['id'],row['revision'],state,{'reason':'Original agent hold',
                'result':{'outcome':'hold','report':'Keep this original review history'}})
        return row

    def test_group_supersedes_queued_per_contact_tasks_but_retains_held_history(self):
        note = self.grouped_note()
        old = self.legacy_outreach(note, 'first')
        held = self.legacy_outreach(note, 'second', 'held')
        self.tick(); self.tick()
        rows = [r for r in self.ledger.tasks.all() if r['kind']=='firstcontact']
        grouped = next(r for r in rows if r['request']['inputs']['pipeline'].get('recipient_group'))
        self.assertEqual(len(rows), 3)
        self.assertEqual(self.ledger.tasks.get(old['id'])['state'], 'superseded')
        self.assertEqual(self.ledger.tasks.get(old['id'])['data']['successor'], grouped['id'])
        self.assertEqual(self.ledger.tasks.get(held['id']), held)
        # A late legacy replay is superseded too, with no second group.
        late = self.legacy_outreach(note, 'third'); self.tick(); self.tick()
        self.assertEqual(self.ledger.tasks.get(late['id'])['state'], 'superseded')
        self.assertEqual(sum(r['kind']=='firstcontact' and r['state']=='queued' for r in self.ledger.tasks.all()), 1)

    def test_started_legacy_letter_prevents_duplicate_group_and_budget_preserves_queue(self):
        note = self.grouped_note()
        old = self.legacy_outreach(note, 'first')
        old = self.ledger.tasks.update(old['id'],old['revision'],'running',{'agent_id':'existing-agent'})
        self.tick(); self.tick()
        self.assertEqual(len([r for r in self.ledger.tasks.all() if r['kind']=='firstcontact']), 1)
        self.assertEqual(self.ledger.tasks.get(old['id']), old)

    def test_group_replaces_queued_slot_even_when_new_task_budget_is_used(self):
        note = self.grouped_note(); old = self.legacy_outreach(note, 'first')
        self.config['pipeline']['max_new_tasks_per_tick'] = 1
        self.tick()  # Mathesis uses the new-task budget; grouping reuses the old queued slot.
        self.assertEqual(self.ledger.tasks.get(old['id'])['state'], 'superseded')
        self.tick(); self.tick()
        self.assertEqual(self.ledger.tasks.get(old['id'])['state'], 'superseded')
        self.assertEqual(sum(r['kind']=='firstcontact' and r['state']=='queued' for r in self.ledger.tasks.all()), 1)

    def test_paper_hold_preserves_atomic_legacy_supersession_and_held_history(self):
        from managed.pipeline import request
        vectors = json.loads((Path(__file__).resolve().parents[2] / 'rust/parity/firstcontact_paper_gate.json').read_text())
        self.contacts = copy.deepcopy(vectors['tables']['contacts']['contacts'])
        for contact in self.contacts:
            contact['problem_ids'] = ['new-result']
        self.contacts[0]['relationship'].update(last_sent='2026-12-01', last_sent_message_id='invented-prior')
        self.write_tables()
        authors = [{'full_name':p['name'], 'title':'Professor', 'affiliation':'Invented University',
                    'title_evidence_url':'https://example.org/author', 'source_url':'https://example.org/paper',
                    'emails':[{'email':p['email'], 'evidence_url':'https://example.org/author'}],
                    'problem_ids':['new-result'], 'in_refusals':False, 'refusals_checked_revision':'b'*40}
                   for p in self.contacts]
        note = self.review_note(self.new_note(), authors=authors)
        self.config['kinds']['mathesis'] = False

        def legacy(person):
            link = {**note['request']['inputs']['pipeline'], 'scenario':2, 'note_task_id':note['id'],
                    'note_result_hash':digest(note['data']['result']), 'contact_id':person['id']}
            return self.ledger.tasks.add(request('firstcontact',link,person['id'],
                {'pipeline':link, 'recipient_emails':[person['email']]},'b'*40))

        old = legacy(self.contacts[1])
        history = legacy(self.contacts[2])
        history = self.ledger.tasks.update(history['id'], history['revision'], 'held', {'reason':'Invented prior hold'})
        self.tick()
        group = next(r for r in self.ledger.tasks.all() if r['kind']=='firstcontact'
                     and r['request']['inputs']['pipeline'].get('recipient_group'))
        self.assertEqual(self.ledger.tasks.get(old['id'])['data']['successor'], group['id'])
        self.assertEqual(self.ledger.tasks.get(old['id'])['state'], 'superseded')
        cma = CMA()
        with patch.object(control, 'ROOT', self.root):
            advance(self.ledger, cma, self.config, self.folder)
        held = self.ledger.tasks.get(group['id'])
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['data']['reason'], 'paper-author-already-contacted')
        self.assertEqual(held['data']['excluded_contact_ids'], ['invented-alden'])
        self.assertFalse(cma.creates)
        self.assertEqual(self.ledger.tasks.get(history['id']), history)
        late = legacy(self.contacts[0])
        self.tick(); self.tick()
        self.assertEqual(self.ledger.tasks.get(late['id'])['state'], 'superseded')
        self.assertEqual(self.ledger.tasks.get(group['id']), held)

    def test_group_workflow_repin_keeps_one_live_lineage_on_rerun(self):
        self.grouped_note(); self.tick()
        group = next(r for r in self.ledger.tasks.all() if r['kind']=='firstcontact')
        successor = self.ledger.tasks.repin(group['id'],group['revision'],'c'*64,'d'*40)
        self.tick(); self.tick()
        groups = [r for r in self.ledger.tasks.all() if r['kind']=='firstcontact']
        self.assertEqual(len(groups), 2)
        self.assertEqual([r['id'] for r in groups if r['state']!='superseded'], [successor['id']])


def setUpModule():
    use_example_config()


if __name__=='__main__':unittest.main()
