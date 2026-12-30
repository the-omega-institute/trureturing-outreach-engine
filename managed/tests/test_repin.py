"""Workflow changes replace only work that has never reached CMA or review."""
import copy
from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from managed import automation, control, pipeline
from managed.control import Ledger, advance, ROOT
from managed.queue import digest, GateError
from managed.tasks import ACTIVE, WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH
from test_tasks import CMA, Releases, request


class RepinTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.folder=Path(self.temp.name)
        self.remote=Releases();self.ledger=Ledger(self.remote,self.folder);self.cma=CMA()
        self.cfg={'paused':False,'kinds':{'research':True},'max_active':1,'agent_template':{}}
        self.current='b'*64
        self.committed={'a'*40: request()['workflow_hash']}

    def tearDown(self):
        self.ledger.tasks.close();self.temp.cleanup()

    def tick(self,revision='b'*40):
        if revision is not None:
            self.committed.setdefault(revision, self.current)
        def workflow(kind, source=None):
            return self.committed.get(source, self.current)
        with patch('managed.control.workflow',side_effect=workflow):
            advance(self.ledger,self.cma,self.cfg,self.folder,revision=revision)
        self.ledger.save(force=True)  # Match the production tick's final flush.

    def successor(self,old):
        old=self.ledger.tasks.get(old['id'])
        return self.ledger.tasks.get(old['data']['successor'])

    def test_queued_stale_request_is_replaced_and_started_in_same_pass(self):
        value=request();value['inputs']={'owner_ids':['coauthor'],'scientific_revision':'c'*40}
        old=self.ledger.tasks.add(value);self.tick()
        new=self.successor(old)
        expected={**value,'id':'research-'+digest({'supersedes':old['id'],'workflow_hash':self.current,
                                                  'source_revision':'b'*40})[:32],
                  'source_revision':'b'*40,'workflow_hash':self.current}
        self.assertEqual(new['request'],expected);self.assertEqual(new['state'],'running')
        old=self.ledger.tasks.get(old['id'])
        self.assertEqual(old['state'],'superseded')
        self.assertEqual(old['data'],{'reason':WORKFLOW_CHANGED,'successor':new['id']})
        self.assertEqual(old['request'],value);self.assertEqual(old['revision'],2)
        self.assertEqual(len(self.cma.creates),1)
        self.assertEqual(new['queue_order'],old['queue_order'])

    def test_default_revision_uses_the_same_repository_head_as_request_producers(self):
        old=self.ledger.tasks.add(request())
        with patch('managed.control.subprocess.check_output',return_value='c'*40+'\n') as git:
            self.tick(revision=None)
        git.assert_called_once_with(['git','rev-parse','HEAD'],cwd=ROOT,text=True)
        self.assertEqual(self.successor(old)['request']['source_revision'],'c'*40)

    def test_only_the_exact_legacy_workflow_hold_is_recovered(self):
        for name,reason in [('legacy',WORKFLOW_CHANGED),('other','Author timing hold')]:
            row=self.ledger.tasks.add(request(name))
            self.ledger.tasks.update(row['id'],row['revision'],'held',{'reason':reason})
        self.tick()
        self.assertEqual(self.ledger.tasks.get('legacy')['state'],'superseded')
        self.assertEqual(self.ledger.tasks.get('other')['state'],'held')
        self.assertEqual(len(self.ledger.tasks.all()),3)

    def test_failed_hold_plan_is_counted_and_unrelated_admission_continues(self):
        tasks = self.ledger.tasks
        tasks.add(request('workflow-hold'))
        held = tasks.update('workflow-hold', 1, 'held', {'reason': WORKFLOW_CHANGED})
        tasks.add({**request('ready', owner='other'), 'workflow_hash': self.current,
                   'source_revision': 'b' * 40})
        log = io.StringIO()
        with patch('managed.source_notes.call_native', side_effect=subprocess.TimeoutExpired('fixture-command', 1)), \
                redirect_stderr(log):
            self.tick()
        self.assertEqual(tasks.get(held['id']), held)
        self.assertEqual(tasks.get('ready')['state'], 'running')
        self.assertIn('"workflow-plan-unavailable": 1', log.getvalue())
        self.assertNotIn('fixture-command', log.getvalue())

    def test_failed_writer_recheck_leaves_correspondence_held(self):
        from managed import source_notes
        tasks = self.ledger.tasks
        for key in ('workflow-hold', 'later-hold'):
            tasks.add(request(key))
            tasks.update(key, 1, 'held', {'reason': WORKFLOW_CHANGED})
        before = tasks.all()
        plan = source_notes.plan(tasks.db, before, [], {})
        log = io.StringIO()
        with patch.object(source_notes, 'call_native', side_effect=[plan, OSError('fixture-failure')]) as native, \
                redirect_stderr(log):
            self.tick()
        self.assertEqual(native.call_count, 2)
        self.assertEqual(tasks.all(), before)
        self.assertIn('"workflow-plan-unavailable": 1', log.getvalue())
        self.assertNotIn('fixture-failure', log.getvalue())
        self.tick()
        self.assertTrue(all(self.successor(row)['state'] == 'queued' for row in before))

    def test_failed_closure_recheck_does_not_redirect_pointer_or_charge_a_repin(self):
        from managed import source_notes
        self.cfg.update(kinds={'mathesis': True}, max_active=0)
        tasks = self.ledger.tasks
        task = {**request('old', kind='mathesis'), 'inputs': {'result_id': 'fixture'}}
        tasks.add(task)
        tasks.update('old', 1, 'held', {'reason': WORKFLOW_CHANGED})
        tasks.add({**task, 'id': 'new'})
        tasks.db.execute("INSERT INTO pipeline_sources VALUES('fixture','identity','{}',0,'old')")
        before = tasks.all()
        plan = source_notes.plan(tasks.db, before, [], {})
        with redirect_stderr(io.StringIO()) as log, patch.object(
                source_notes, 'call_native', side_effect=[plan, subprocess.CalledProcessError(1, 'fixture-helper')]):
            self.tick()
        self.assertIn('"workflow-plan-unavailable": 1', log.getvalue())
        self.assertEqual(tasks.all(), before)
        self.assertEqual(tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0], 'old')
        self.tick()
        self.assertEqual(tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0], 'new')

    def test_cached_prompt_from_a_restart_does_not_pin_a_workflow_hold(self):
        old = self.ledger.tasks.add(request('restart'))
        evidence = [{'agent_id': 'retired-fixture', 'cleanup': {'deleted': True}}]
        self.ledger.tasks.update(old['id'], old['revision'], 'held', {
            'reason': WORKFLOW_CHANGED, 'prompt': 'Synthetic old prompt',
            'execution_restart': 'retry-1', 'execution_history': evidence})
        self.tick()
        successor = self.successor(old)
        self.assertEqual(successor['state'], 'queued')
        self.assertNotIn('prompt', successor['data'])
        self.assertEqual(self.ledger.tasks.get(old['id'])['data']['execution_history'], evidence)
        self.assertFalse(self.cma.creates)

    def test_workflow_holds_with_delivery_evidence_never_resume(self):
        from managed.queue import Queue
        tasks = self.ledger.tasks
        for field in ('sent_receipt', 'draft_receipt', 'delivery_attempt'):
            row = tasks.add(request('retained-' + field))
            tasks.update(row['id'], 1, 'held', {'reason': WORKFLOW_CHANGED, field: {}})
        self.cfg['kinds']['reply'] = True
        Queue(None, {'reply': self.current}, connection=tasks.db)
        row = tasks.add(request('delivery-item', kind='reply'))
        tasks.update(row['id'], 1, 'held', {'reason': WORKFLOW_CHANGED})
        tasks.db.execute("INSERT INTO items VALUES('delivery-item','verified',1,'reply','')")
        before = tasks.all()
        self.tick()
        self.assertEqual(tasks.all(), before)
        self.assertFalse(self.cma.creates)

    def test_registered_note_child_cannot_resume_through_either_held_repin_reason(self):
        tasks = self.ledger.tasks
        self.cfg['kinds'] = {'shortnote': True}
        for key in ('parent', 'child'):
            tasks.add({**request(key, kind='shortnote'), 'workflow_hash': self.committed['a' * 40]})
        tasks.update('parent', 1, 'round-complete', {'continuation_id': 'child'})
        child = tasks.update('child', 1, 'held', {'reason': WORKFLOW_CHANGED})
        before = tasks.all()
        self.tick()
        for reason in (WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH):
            with self.assertRaisesRegex(GateError, 'Only workflow-stale'):
                tasks.repin('child', child['revision'], self.current, 'b' * 40, reason)
        self.assertEqual(tasks.all(), before)
        self.assertFalse(self.cma.creates)

    def test_unstarted_legacy_workflow_holds_repin_even_when_old_pin_is_valid(self):
        from managed.tasks import unstarted
        for kind in ('shortnote', 'mathesis', 'firstcontact', 'submission'):
            self.cfg['kinds'][kind] = True
            row = self.ledger.tasks.add({**request(kind + '-held', kind=kind),
                                         'workflow_hash': self.committed['a' * 40]})
            held = self.ledger.tasks.update(row['id'], row['revision'], 'held', {'reason': WORKFLOW_CHANGED})
            self.assertFalse(unstarted({**held, 'data': {'prompt': 'Old prompt', 'execution_restart': 'retry-1'}}))
        before = self.ledger.tasks.all()
        self.tick()
        for row in before:
            successor = self.successor(row)
            self.assertEqual(successor['state'], 'queued')
            self.assertEqual(successor['request']['workflow_hash'], self.current)
            self.assertEqual(successor['request']['inputs'], row['request']['inputs'])
            self.assertEqual(self.ledger.tasks.get(row['id'])['data']['reason'], WORKFLOW_CHANGED)
        self.assertFalse(self.cma.creates)

    def test_legacy_note_holds_preserve_evidence_other_reasons_and_limit(self):
        tasks = self.ledger.tasks
        self.cfg['kinds'] = {'shortnote': True}
        self.cfg['max_active'] = 0
        def held(name, **data):
            row = tasks.add({**request(name, kind='shortnote'), 'workflow_hash': self.committed['a' * 40]})
            return tasks.update(name, row['revision'], 'held', {'reason': WORKFLOW_CHANGED, **data})
        protected = [held('evidence-' + key, **{key: value}) for key, value in [
            ('execution_history', [{'operation_id': 'synthetic'}]), ('delivery_attempt', {}),
            ('sent_receipt', {}), ('draft_receipt', {}), ('review', {}), ('result', {}),
            ('command_key', 'synthetic'), ('reason', 'Unrelated operator hold')]]
        protected.append(held('retired', agent_id='synthetic', cleanup={'deleted': True}))
        waiting = [held('waiting-%02d' % i) for i in range(control.WORKFLOW_REPIN_LIMIT + 1)]
        self.tick()
        self.assertEqual(sum(tasks.get(r['id'])['state'] == 'superseded' for r in waiting),
                         control.WORKFLOW_REPIN_LIMIT)
        self.tick()
        self.assertEqual([tasks.get(r['id']) for r in protected], protected)
        self.assertTrue(all(self.successor(r)['state'] == 'queued' for r in waiting))
        self.assertEqual(len(tasks.all()), len(protected) + 2 * len(waiting))

    def test_workflow_counts_partition_synthetic_holds_and_match_the_tick(self):
        from managed import source_notes
        tasks = self.ledger.tasks
        self.cfg.update(kinds={'mathesis': True, 'shortnote': True}, max_active=0)

        def hold(index, *, inputs=None, previous=False, **evidence):
            kind = 'mathesis' if index < 6 else 'shortnote'
            value = request(f'private-task-{index}', f'private-owner-{index}', kind)
            value['inputs'] = {'result_id': f'private-result-{index}', **(inputs or {})}
            row = tasks.add(value)
            if previous:
                row = tasks.update(row['id'], 1, 'running', {'agent_id': 'private-handle'})
            return tasks.update(row['id'], row['revision'], 'held', {'reason': WORKFLOW_CHANGED, **evidence})

        newer = []
        for index in (0, 6):
            old = hold(index)
            new = tasks.add({**old['request'], 'id': 'new-' + old['id']})
            newer.append((old, new))
        eligible = [hold(1), hold(7)]
        protected = [
            hold(2, prompt='private-prompt'), hold(3, result={}), hold(4, delivery_attempt={}),
            hold(5, execution_history=[]), hold(8, previous=True), hold(9, unknown_intent=None),
            hold(10, inputs={'note_round': 'uplift'}), hold(11, sent_receipt={}),
            hold(12, inputs={'pipeline': {'scenario': 3, 'result_id': 'private-result-12',
                                          'source_identity': 'unseen'}}),
            hold(13, continuation_id='private-child'),
        ]
        path = self.folder / 'fixture.sqlite3'
        tasks.snapshot(path)
        before = path.read_bytes()
        counts = source_notes.dry_run(path)
        self.assertEqual(path.read_bytes(), before)
        self.assertNotIn('private', json.dumps(counts))
        self.assertEqual(counts['workflow_changed_eligible'], 2)
        self.assertEqual(counts['workflow_changed_superseded'], 2)
        self.assertEqual(counts['workflow_changed_superseded_by_newer'], 2)
        self.assertEqual(counts['workflow_changed_retained'], 10)
        self.assertEqual(counts['workflow_changed_retained_reasons'], {
            'started': 1, 'execution-evidence': 2, 'delivery-evidence': 2, 'task-history': 1,
            'result-or-review': 1, 'parent-state': 1, 'lineage': 1, 'source-missing': 1,
        })
        for invalid in ({'private-id': 10}, {'started': 9}, {'started': True}):
            with patch.object(source_notes, 'plan', return_value={'counts': {
                    **counts, 'workflow_changed_retained_reasons': invalid}}):
                with self.assertRaisesRegex(GateError, 'Invalid source counts'):
                    source_notes.dry_run(path)
        self.tick()
        for old, new in newer:
            self.assertEqual(self.successor(old)['id'], new['id'])
            self.assertEqual(tasks.get(old['id'])['data']['reason'], source_notes.SUPERSEDED_BY_NEWER)
        for row in eligible:
            self.assertEqual(self.successor(row)['state'], 'queued')
        self.assertEqual([tasks.get(row['id']) for row in protected], protected)
        self.assertFalse(self.cma.creates)
        before = tasks.all()
        self.tick()
        self.assertEqual(tasks.all(), before)

    def test_workflow_successor_requires_a_later_live_exact_line_and_no_evidence(self):
        from managed import source_notes
        tasks = self.ledger.tasks
        value = {**request('old', kind='mathesis'), 'inputs': {'result_id': 'one'}}
        tasks.add({**value, 'id': 'earlier'})
        tasks.add(value)
        old = tasks.update('old', 1, 'held', {'reason': WORKFLOW_CHANGED})
        for name, changes in [('other-owner', {'owner': 'other'}), ('other-kind', {'kind': 'shortnote'}),
                              ('other-result', {'inputs': {'result_id': 'two'}}),
                              ('no-result', {'inputs': {}}),
                              ('ambiguous', {'inputs': {'result_id': 'one', 'result': {'id': 'two'}}})]:
            tasks.add({**value, **changes, 'id': name})
        for state in ('superseded', 'failed', 'held'):
            tasks.add({**value, 'id': state})
            tasks.update(state, 1, state, {})
        self.assertTrue(source_notes.resumable(tasks.db, old))
        tasks.add({**value, 'id': 'new', 'inputs': {'result': {'id': 'one'}}})
        tasks.update('new', 1, 'running', {'queue_order': 1})
        for reason in (WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH):
            with self.assertRaisesRegex(GateError, 'Only workflow-stale'):
                tasks.repin('old', 2, self.current, 'b' * 40, reason)
        tasks.update('new', 2, 'failed', {})
        with self.assertRaisesRegex(GateError, 'Stale workflow successor'):
            source_notes.supersede(tasks, old, 'new')
        self.assertEqual(tasks.get('old'), old)
        tasks.update('new', 3, 'verified', {})
        held = tasks.update('old', 2, 'held', {**old['data'], 'review': None})
        with self.assertRaisesRegex(GateError, 'Stale task writer'):
            source_notes.supersede(tasks, old, 'new')
        self.assertEqual(source_notes.workflow_holds(tasks.db, tasks.all()), (set(), {}))
        self.assertEqual(tasks.get('old'), held)

    def test_workflow_closures_and_repins_share_one_bounded_budget(self):
        tasks = self.ledger.tasks
        self.cfg.update(kinds={'mathesis': True}, max_active=0)
        old = []
        for n in range(control.WORKFLOW_REPIN_LIMIT + 2):
            value = {**request(f'held-{n}', kind='mathesis'), 'inputs': {'result_id': f'fixture-{n}'}}
            tasks.add(value)
            old.append(tasks.update(value['id'], 1, 'held', {'reason': WORKFLOW_CHANGED}))
            if n % 2:
                tasks.add({**value, 'id': f'new-{n}'})
        before = tasks.all()
        self.cfg['paused'] = True
        self.tick()
        self.cfg.update(paused=False, kinds={'mathesis': False})
        self.tick()
        self.assertEqual(tasks.all(), before)
        self.cfg['kinds']['mathesis'] = True
        self.tick()
        self.assertEqual(sum(tasks.get(r['id'])['state'] == 'superseded' for r in old),
                         control.WORKFLOW_REPIN_LIMIT)
        self.tick()
        for n, row in enumerate(old):
            new = self.successor(row)
            if n % 2:
                self.assertEqual(new['id'], f'new-{n}')
            else:
                self.assertEqual(new['request']['workflow_hash'], self.current)
        self.assertFalse(self.cma.creates)

    def test_two_workflow_holds_on_one_line_create_only_one_successor(self):
        from managed.source_notes import SUPERSEDED_BY_NEWER
        tasks = self.ledger.tasks
        self.cfg.update(kinds={'mathesis': True}, max_active=0)
        for name in ('first', 'second'):
            tasks.add({**request(name, kind='mathesis'), 'inputs': {'result_id': 'one'}})
            tasks.update(name, 1, 'held', {'reason': WORKFLOW_CHANGED})
        self.tick()
        self.assertEqual(len(tasks.all()), 3)
        first, second, new = tasks.all()
        self.assertEqual(first['data']['successor'], new['id'])
        self.assertEqual(second['data'], {'successor': new['id'], 'reason': SUPERSEDED_BY_NEWER})
        self.assertEqual(new['state'], 'queued')

    def test_workflow_closure_rolls_back_event_and_pointer_on_failure(self):
        from managed import source_notes
        tasks = self.ledger.tasks
        value = request('old', owner='result-fixture', kind='shortnote')
        tasks.add(value)
        old = tasks.update('old', 1, 'held', {'reason': WORKFLOW_CHANGED})
        tasks.add({**value, 'id': 'new'})
        tasks.db.execute("INSERT INTO pipeline_sources VALUES('fixture','identity','{}',0,'old')")
        tasks.db.execute("""CREATE TRIGGER reject_closure BEFORE UPDATE ON pipeline_sources
                            BEGIN SELECT RAISE(ABORT,'blocked pointer'); END""")
        before = tasks.all()
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'blocked pointer'):
            source_notes.supersede(tasks, old, 'new')
        self.assertEqual(tasks.all(), before)
        self.assertEqual(tasks.db.execute("SELECT count(*) FROM task_events WHERE id='old'").fetchone()[0], 2)
        self.assertEqual(tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0], 'old')
        tasks.db.execute('DROP TRIGGER reject_closure')
        source_notes.supersede(tasks, old, 'new')
        self.assertEqual(tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0], 'new')
        event = tasks.db.execute("SELECT data FROM task_events WHERE id='old' AND revision=3").fetchone()[0]
        self.assertEqual(json.loads(event), {'reason': source_notes.SUPERSEDED_BY_NEWER, 'successor': 'new'})

    def test_handles_results_reviews_and_uncertain_intents_prevent_repin(self):
        for state in ['queued','held']:
            for key,value in [('agent_id','agt_original'),('operation_id','op_original'),
                              ('response_id','resp_original'),('result',{}),('review',{}),
                              ('result',None),('review',None),('create_key','original-key'),
                              ('command_key','original-key'),('create_body',{})]:
                with self.subTest(state=state,key=key,value=value):
                    name='protected-'+str(len(self.ledger.tasks.all()))
                    row=self.ledger.tasks.add(request(name))
                    data={key:value,'reason':WORKFLOW_CHANGED}
                    row=self.ledger.tasks.update(name,row['revision'],state,data)
                    self.tick()
                    current=self.ledger.tasks.get(name)
                    self.assertEqual(current['state'],'held')
                    self.assertEqual({k:current['data'][k] for k in data},data)
                    self.assertNotIn('successor',current['data'])
        self.assertFalse(any(r['state']=='superseded' for r in self.ledger.tasks.all()))
        self.assertFalse(self.cma.creates)

    def test_admitted_task_retains_original_response_across_workflow_change(self):
        row=self.ledger.tasks.add(request())
        row=self.ledger.tasks.update(row['id'],row['revision'],'running',
                                     {'agent_id':'agt_original','response_id':'resp_original'})
        self.tick();self.tick()
        self.assertEqual(self.ledger.tasks.all(),[row]);self.assertFalse(self.cma.creates)

    def test_two_ticks_and_snapshot_restore_do_not_create_another_successor(self):
        blocker=self.ledger.tasks.add(request('busy','another-owner'))
        self.ledger.tasks.update(blocker['id'],blocker['revision'],'running',{'response_id':'resp_busy'})
        old=self.ledger.tasks.add(request());self.tick()
        before=copy.deepcopy(self.ledger.tasks.all())
        self.ledger.tasks.close();self.folder=self.folder/'restored';self.folder.mkdir()
        self.ledger=Ledger(self.remote,self.folder)
        self.tick(revision='c'*40)
        self.assertEqual(self.ledger.tasks.all(),before)
        self.assertEqual(self.ledger.tasks.get(old['id'])['state'],'queued')
        self.assertFalse(self.cma.creates)

    def test_successor_can_be_repinned_again_and_only_latest_consumes_capacity(self):
        old=self.ledger.tasks.add(request())
        first=self.ledger.tasks.repin(old['id'],old['revision'],self.current,'b'*40)
        self.committed['b'*40]=self.current
        self.current='c'*64;self.tick(revision='c'*40);last=self.successor(first)
        self.assertEqual(last['request']['source_revision'],'c'*40)
        self.assertEqual(last['request']['inputs'],old['request']['inputs'])
        self.assertEqual(last['state'],'running');self.assertNotEqual(first['id'],last['id'])
        self.tick(revision='d'*40)
        rows=self.ledger.tasks.all()
        self.assertEqual([r['state'] for r in rows],['superseded','superseded','running'])
        self.assertEqual(sum(r['state'] in ACTIVE for r in rows),1)
        self.assertEqual(len(self.cma.creates),1)

    def test_pause_and_disabled_kind_leave_stale_work_unchanged(self):
        row=self.ledger.tasks.add(request())
        for settings in [{'paused':True},{'kinds':{'research':False}}]:
            with self.subTest(settings=settings):
                original=self.cfg;self.cfg={**original,**settings}
                try:self.tick()
                finally:self.cfg=original
                self.assertEqual(self.ledger.tasks.all(),[row])

    def test_repinned_task_still_waits_for_shared_coauthor(self):
        self.cfg['max_active']=4
        blocker=request('busy','another-owner');blocker['inputs']['owner_ids']=['shared']
        row=self.ledger.tasks.add(blocker)
        self.ledger.tasks.update(row['id'],row['revision'],'running',{'response_id':'resp_busy'})
        value=request();value['inputs']['owner_ids']=['shared']
        old=self.ledger.tasks.add(value);self.tick();self.tick()
        self.assertEqual(self.ledger.tasks.get(old['id']),old)
        self.assertFalse(self.cma.creates)

    def test_stale_writer_cannot_create_successor_or_change_source_link(self):
        row=self.ledger.tasks.add(request())
        self.ledger.tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',
                                     ('result','identity','{}',0,row['id']))
        self.ledger.tasks.update(row['id'],row['revision'],'held',{'reason':'Actual decision'})
        with self.assertRaisesRegex(GateError,'Stale task writer'):
            self.ledger.tasks.repin(row['id'],row['revision'],self.current,'b'*40)
        self.assertEqual(len(self.ledger.tasks.all()),1)
        self.assertEqual(self.ledger.tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0],row['id'])

    def test_failure_inside_repin_rolls_back_tasks_events_and_source_link(self):
        row=self.ledger.tasks.add(request());tasks=self.ledger.tasks
        tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',('result','identity','{}',0,row['id']))
        tasks.db.execute("""CREATE TRIGGER reject_relink BEFORE UPDATE ON pipeline_sources
                            BEGIN SELECT RAISE(ABORT,'relink failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError,'relink failed'):self.tick()
        self.assertEqual(tasks.all(),[row])
        self.assertEqual(tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0],1)
        self.assertEqual(tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0],row['id'])

    def test_failed_snapshot_commit_replays_repin_from_prior_snapshot(self):
        row=self.ledger.tasks.add(request());self.ledger.save();self.remote.fail_pointer=True
        with self.assertRaises(TimeoutError):self.tick()
        successor=self.successor(row)
        self.ledger.tasks.close();self.folder=self.folder/'restored';self.folder.mkdir()
        self.ledger=Ledger(self.remote,self.folder);self.remote.fail_pointer=False
        self.assertEqual(self.ledger.tasks.all(),[row]);self.tick()
        replay=self.successor(row)
        self.assertEqual(replay['request'],successor['request'])
        self.assertEqual(replay['request_hash'],successor['request_hash'])
        self.assertEqual(replay['state'],'running')

    def test_repinned_registered_decision_continuation_restores_parent_registration(self):
        parent = request('decision-parent', 'coauthor', 'reply')
        parent['inputs'] = {'automation_contract': 1}
        parent = self.ledger.tasks.add(parent)
        result = {'outcome': 'needs-decision', 'packet': None}
        parent = self.ledger.tasks.update(parent['id'], parent['revision'], 'superseded',
                                          {'result': result, 'continuation_id': 'reply-old'})
        child = request('reply-old', 'coauthor', 'reply')
        child['workflow_hash'] = 'a' * 64
        child['inputs'] = {'automation_contract': 1,
                           'user_answers': [{'answers': {'coauthorship': '同意'},
                                             'evidence_ref': 'fixture:answer'},
                                            ],
                           'automation_parent': {'task_id': parent['id'],
                                                 'result_hash': digest(result),
                                                 'purpose': 'user-answer'}}
        child = self.ledger.tasks.add(child)
        successor = self.ledger.tasks.repin(child['id'], child['revision'], 'b' * 64, 'b' * 40)
        current_parent = self.ledger.tasks.get(parent['id'])
        self.assertEqual(current_parent['state'], 'revising')
        self.assertEqual(current_parent['data']['continuation_id'], successor['id'])
        automation.parent_gate(successor['request'], self.ledger.tasks)
        self.assertEqual(successor['request']['inputs']['user_answers'][0]['evidence_ref'], 'fixture:answer')

    def test_300_stale_shortnotes_start_in_order_next_pass_without_churning_backlog(self):
        self.cfg.update(kinds={'shortnote': True}, max_active=12)
        for mismatch in (False, True):
            with self.subTest(pin_mismatch=mismatch):
                # A new ledger for each case keeps the queue exactly 300 deep.
                folder = self.folder / str(mismatch)
                folder.mkdir()
                ledger = Ledger(Releases(), folder)
                self.addCleanup(ledger.tasks.close)
                rows = [ledger.tasks.add({**request('note-%03d' % i, 'owner-%03d' % i, 'shortnote'),
                                           'workflow_hash': self.current if mismatch else self.committed['a'*40]})
                        for i in range(300)]
                cma = CMA()
                started = []
                def create(body, key):
                    row = ledger.tasks.get(body['name'].removeprefix('outreach-'))
                    control.verify_request_workflow(row['request'])
                    self.assertEqual(row['request']['workflow_hash'], control.workflow(row['kind']))
                    self.assertEqual(row['request']['source_revision'], 'b'*40)
                    started.append(row['request']['owner'])
                    return {'id': 'operation-fixture'}
                def workflow(kind, revision=None):
                    return self.committed['a'*40] if revision == 'a'*40 else self.current
                with patch.object(control, 'workflow', side_effect=workflow), \
                        patch.object(cma, 'create', side_effect=create):
                    advance(ledger, cma, self.cfg, folder, revision='b'*40)
                self.assertEqual(started, ['owner-%03d' % i for i in range(12)])
                for row in rows[:12]:
                    old = ledger.tasks.get(row['id'])
                    self.assertEqual(old['state'], 'superseded')
                    successor = ledger.tasks.get(old['data']['successor'])
                    self.assertEqual(successor['state'], 'running')
                    self.assertEqual(successor['queue_order'], row['queue_order'])
                self.assertEqual([ledger.tasks.get(row['id']) for row in rows[12:]], rows[12:])
                self.assertEqual(len(ledger.tasks.all()), 312)

    def test_repeated_repins_keep_position_through_recovery_and_snapshot_restore(self):
        tasks = self.ledger.tasks
        old = tasks.add(request('old'))
        later = tasks.add(request('later', 'later-owner'))
        first = tasks.repin(old['id'], old['revision'], 'b'*64, 'b'*40)
        newest = tasks.add(request('newest', 'newest-owner'))
        second = tasks.repin(first['id'], first['revision'], 'c'*64, 'c'*40)
        second = tasks.update(second['id'], second['revision'], 'queued', {})
        self.assertEqual(second['queue_order'], old['queue_order'])
        self.assertEqual(second['data']['queue_order'], old['queue_order'])
        self.ledger.save(force=True)
        tasks.close()
        self.folder = self.folder / 'restore-order'
        self.folder.mkdir()
        self.ledger = Ledger(self.remote, self.folder)
        self.current = 'c'*64
        self.committed['c'*40] = self.current
        self.tick(revision='c'*40)
        self.assertEqual(self.ledger.tasks.get(second['id'])['state'], 'running')
        self.assertEqual(self.ledger.tasks.get(later['id']), later)
        self.assertEqual(self.ledger.tasks.get(newest['id']), newest)
        self.assertEqual(len(self.cma.creates), 1)

    def test_repin_carries_credit_fields_and_pipeline_source(self):
        tasks = self.ledger.tasks
        old = tasks.add(request())
        credit = {'credit_waiting': True, 'credit_wait_since': 123,
                  'credit_retries': 2, 'capacity_retries': 3, 'transport_retries': 1}
        old = tasks.update(old['id'], old['revision'], 'queued', credit)
        tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',
                         ('fixture-result', 'fixture-identity', '{}', 0, old['id']))
        successor = tasks.repin(old['id'], old['revision'], self.current, 'b'*40)
        self.assertEqual(successor['data'], {**credit, 'queue_order': old['queue_order']})
        self.assertEqual(tasks.db.execute('SELECT task_id FROM pipeline_sources').fetchone()[0], successor['id'])

    def test_closed_capacity_does_not_even_read_waiting_pins(self):
        self.cfg['max_active'] = 0
        rows = [self.ledger.tasks.add(request('waiting-%d' % i)) for i in range(20)]
        with patch.object(control, 'pinned_workflow_mismatch') as check:
            self.tick()
        check.assert_not_called()
        self.assertEqual(self.ledger.tasks.all(), rows)

    def test_credit_or_sandbox_block_leaves_stale_queue_intact(self):
        row = self.ledger.tasks.add(request())
        for gate in ('credit', 'pool'):
            with self.subTest(gate=gate):
                if gate == 'credit':
                    check = patch.object(control.CreditGate, 'allow', return_value=False)
                else:
                    self.cfg['sandbox_pool'] = {'max_sandboxes': 1, 'agents_per_sandbox': 1}
                    check = patch('managed.sandbox_pool.SandboxPool.slot', return_value=(False, None))
                with check, patch.object(control, 'pinned_workflow_mismatch') as pins:
                    self.tick()
                pins.assert_not_called()
                self.assertEqual(self.ledger.tasks.all(), [row])
        self.assertFalse(self.cma.creates)

    def test_current_checkout_must_match_committed_repin_before_agent_creation(self):
        row = self.ledger.tasks.add(request())
        self.committed['b'*40] = 'c'*64
        self.tick()
        self.assertEqual(self.ledger.tasks.all(), [row])
        self.assertFalse(self.cma.creates)

    def test_legacy_workflow_alias_is_repinned_before_starting_a_new_agent(self):
        old = self.ledger.tasks.add({**request(), 'workflow_hash': 'd'*64})
        old = self.ledger.tasks.update(old['id'], old['revision'], 'queued', {
            'workflow_binding': {'legacy_hash': 'd'*64, 'workflow_hash': self.current}})
        with patch.object(control, 'legacy_workflow', return_value='d'*64):
            self.tick()
        successor = self.successor(old)
        self.assertEqual(successor['request']['workflow_hash'], self.current)
        self.assertEqual(successor['request']['source_revision'], 'b'*40)
        self.assertEqual(successor['state'], 'running')

    def test_repinned_request_still_passes_policy_gates_before_claim(self):
        old = self.ledger.tasks.add(request())
        with patch.object(control, 'queued_gates', side_effect=GateError('Synthetic owner hold')):
            self.tick()
        successor = self.successor(old)
        self.assertEqual(successor['state'], 'held')
        self.assertEqual(successor['data']['reason'], 'Synthetic owner hold')
        self.assertFalse(self.cma.creates)

    def test_lazy_repin_keeps_correspondence_group_and_lane(self):
        self.cfg.update(kinds={'shortnote': True, 'reply': True}, sandbox_pool={
            'max_sandboxes': 2, 'agents_per_sandbox': 2, 'prioritize_correspondence_notes': True,
            'groups': [{'name': 'notes', 'max_sandboxes': 1, 'kinds': ['shortnote']},
                       {'name': 'mail', 'max_sandboxes': 1, 'kinds': ['reply']}]})
        old = self.ledger.tasks.add(request(kind='shortnote'))
        entry = {'sandbox_id': 'fixture-sandbox', 'workspace_id': 'fixture-workspace',
                 'group': 'mail', 'agents_placed': 0}
        with patch.object(control, 'linked_contacts', return_value={old['id']: [{'id': 'fixture-contact'}]}), \
                patch('managed.sandbox_pool.SandboxPool.health'), \
                patch('managed.sandbox_pool.SandboxPool.slot', return_value=(True, entry)):
            self.tick()
        successor = self.successor(old)
        self.assertEqual(successor['state'], 'running')
        self.assertEqual(successor['data']['pool_group'], 'mail')
        self.assertEqual(successor['data']['pool_lane'], 'correspondence')
        self.assertEqual(next(iter(self.cma.creates.values()))['workspace_id'], entry['workspace_id'])


class WorkflowPinTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.root = self.folder / 'repo'
        self.root.mkdir()
        self.git('init', '-q', '-b', 'main')
        for path in ('firstcontact/workflow.json', 'firstcontact/review.md', 'runtime.py',
                     'automation.json'):
            target = self.root / 'managed' / path
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / 'managed' / path, target)
        shutil.copyfile(ROOT / 'managed/config.example.json', self.root / 'config.json')
        self.old = self.commit('Old workflow')
        self.enterContext(patch.object(control, 'ROOT', self.root))
        self.enterContext(patch.object(control, 'ENGINE_ROOT', self.root))
        self.old_hash = control.workflow('firstcontact', self.old)
        voice = self.root / 'managed/replies/voice.md'
        voice.parent.mkdir()
        shutil.copyfile(ROOT / 'managed/replies/voice.md', voice)
        policy = self.root / 'managed/firstcontact/workflow.json'
        policy.write_text(policy.read_text() + '\n')
        self.main = self.commit('New workflow')
        self.current_hash = control.workflow('firstcontact')
        self.assertNotEqual(self.old_hash, self.current_hash)
        self.remote = Releases()
        self.remote.ensure = lambda: None
        self.ledger = Ledger(self.remote, self.folder)
        self.addCleanup(self.ledger.tasks.close)
        self.cma = CMA()
        self.config = {'paused': False, 'kinds': {'firstcontact': True}, 'max_active': 1,
                       'agent_template': {}}

    def git(self, *args):
        return subprocess.check_output(['git', *args], cwd=self.root, text=True).strip()

    def commit(self, message):
        self.git('add', 'managed')
        self.git('-c', 'user.email=test@example.invalid', '-c', 'user.name=Test',
                 '-c', 'commit.gpgsign=false', 'commit', '-qm', message)
        return self.git('rev-parse', 'HEAD')

    def request(self, identity, source, **overrides):
        value = pipeline.request('firstcontact', identity, 'contact-a',
                                 {'selection': identity, 'recipient_emails': ['author@example.invalid']}, source)
        return {**value, **overrides}

    def tick(self):
        # These fixtures exercise pin reads, not contact/mailbox evidence.
        with patch.object(control, 'queued_gates'), patch('managed.firstcontact_history.resolve'), \
                patch('managed.firstcontact_history.paper_contact_hold', return_value=None), \
                patch.object(control, 'prepare_task_prompt', return_value='Synthetic pin-test prompt'):
            advance(self.ledger, self.cma, self.config, self.folder, revision=self.main, mailbox=Mock())

    def successor(self, row):
        old = self.ledger.tasks.get(row['id'])
        self.assertEqual(old['state'], 'superseded')
        self.assertEqual(old['data']['reason'], WORKFLOW_PIN_MISMATCH)
        successor = self.ledger.tasks.get(old['data']['successor'])
        self.assertEqual(successor['request']['source_revision'], self.main)
        self.assertEqual(successor['request']['workflow_hash'], self.current_hash)
        self.assertEqual(successor['request']['inputs'], row['request']['inputs'])
        return successor

    def test_request_builder_plan_and_enqueue_hash_committed_workflow(self):
        self.assertEqual(self.request('fresh', self.old)['workflow_hash'], self.old_hash)
        policy = self.root / 'managed/firstcontact/review.md'
        policy.write_text(policy.read_text() + '\nUncommitted review text\n')
        self.assertNotEqual(control.workflow('firstcontact'), self.current_hash)
        inputs = self.folder / 'inputs.json'
        inputs.write_text('{}')
        with patch.object(control, 'Releases', return_value=self.remote), patch.object(control, 'firstcontact_gate'):
            with redirect_stdout(io.StringIO()) as out:
                control.main(['plan', 'firstcontact', '--id', 'planned', '--owner', 'contact-a',
                              '--inputs', str(inputs)])
            value = json.loads(out.getvalue())
            self.assertEqual(value['source_revision'], self.main)
            self.assertEqual(value['workflow_hash'], self.current_hash)
            staged = self.folder / 'request.json'
            staged.write_text(json.dumps({**value, 'source_revision': self.old}))
            with self.assertRaisesRegex(GateError, 'does not match the pinned source revision'):
                control.main(['enqueue', str(staged)])
            self.assertFalse(self.remote.assets)
            staged.write_text(json.dumps({**value, 'source_revision': self.old, 'workflow_hash': self.old_hash}))
            with redirect_stdout(io.StringIO()):
                control.main(['enqueue', str(staged)])
            self.assertEqual(len(self.remote.assets), 1)

    def test_queued_and_agent_held_mismatch_repin_idempotently_with_cleanup(self):
        waiting = self.ledger.tasks.add(self.request('waiting', self.old, workflow_hash=self.current_hash))
        held = self.ledger.tasks.add(self.request('held', self.old, workflow_hash=self.current_hash))
        result = {'outcome': 'hold', 'report': 'Policy-identity mismatch: different digests',
                  'packet': None, 'artifacts': []}
        self.ledger.tasks.update(held['id'], held['revision'], 'held',
                                 {'agent_id': 'original-agent', 'response_id': 'original-response', 'result': result})
        ordinary = self.ledger.tasks.add(self.request('ordinary', self.old, workflow_hash=self.current_hash))
        self.ledger.tasks.update(ordinary['id'], ordinary['revision'], 'held', {'reason': 'Author timing hold'})
        protected = self.ledger.tasks.add(self.request('reviewed', self.old, workflow_hash=self.current_hash))
        protected = self.ledger.tasks.update(protected['id'], protected['revision'], 'held',
                                             {'result': result, 'review': {'verdict': 'HOLD'}})
        self.tick()
        self.assertEqual(self.successor(waiting)['state'], 'running')
        self.assertEqual(self.successor(held)['state'], 'queued')
        self.assertEqual(self.successor(ordinary)['data']['reason'], 'Author timing hold')
        self.assertEqual(self.successor(ordinary)['state'], 'held')
        self.assertEqual(self.ledger.tasks.get(protected['id']), protected)
        self.assertEqual(self.ledger.tasks.get(held['id'])['data']['result'], result)
        self.assertEqual(len(self.cma.creates), 1)
        task_ids = [row['id'] for row in self.ledger.tasks.all()]
        blocker = self.ledger.tasks.add(self.request('blocker', self.main))
        self.ledger.tasks.update(blocker['id'], blocker['revision'], 'running', {'response_id': 'blocker'})
        self.tick()
        self.assertEqual([row['id'] for row in self.ledger.tasks.all()], [*task_ids, blocker['id']])
        self.assertEqual(self.cma.retired, ['original-agent'])

    def test_shallow_checkout_fetches_old_pin_without_limiting_admission_repins(self):
        shallow = self.folder / 'checkout'
        self.git('clone', '-q', '--depth=1', self.root.as_uri(), str(shallow))
        rows = [self.ledger.tasks.add(self.request(i, self.old, workflow_hash=self.current_hash,
                                                 owner='owner-%d' % i))
                for i in range(control.WORKFLOW_REPIN_LIMIT + 1)]
        self.config['max_active'] = len(rows)
        self.remote.fetch_workflow_revision = control.Releases().fetch_workflow_revision
        with patch.object(control, 'ENGINE_ROOT', shallow), patch.object(control, 'ROOT', shallow), \
                patch.object(self.remote, 'fetch_workflow_revision', wraps=self.remote.fetch_workflow_revision) as fetch:
            self.tick()
        fetch.assert_called_once_with(self.old)
        for row in rows:
            self.assertEqual(self.successor(row)['state'], 'running')
        self.assertEqual(len(self.cma.creates), len(rows))


    def test_unreadable_old_pin_is_repinned_instead_of_starving(self):
        shallow = self.folder / 'checkout-unreadable'
        self.git('clone', '-q', '--depth=1', self.root.as_uri(), str(shallow))
        rows = [self.ledger.tasks.add(self.request('old-%d' % i, self.old, workflow_hash=self.current_hash,
                                                 owner='owner-%d' % i))
                for i in range(3)]
        self.config['max_active'] = len(rows)
        self.remote.fetch_workflow_revision = lambda revision: False
        with patch.object(control, 'ENGINE_ROOT', shallow), patch.object(control, 'ROOT', shallow):
            self.tick()
        for row in rows:
            successor = self.successor(row)
            self.assertEqual(successor['state'], 'running')
            self.assertEqual(successor['request']['source_revision'], self.main)
            self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'superseded')

class SplitWorkflowPinTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.engine = self.folder / 'engine'
        self.data = self.folder / 'data'
        self.paths = ('automation.json', 'runtime.py', 'research/workflow.json', 'research/review.md')
        for root in (self.engine, self.data):
            root.mkdir()
            self.git(root, 'init', '-q')
            for path in self.paths:
                self.write(root / 'managed' / path, (ROOT / 'managed' / path).read_bytes())
        self.engine_pin = self.commit(self.engine)
        self.historical_pin = self.commit(self.data)
        for path in self.paths:
            if path.endswith('.py'):
                continue
            raw = (self.data / 'managed' / path).read_bytes()
            self.write(self.data / 'policy/managed' / path, raw + b'\n')
        self.policy_pin = self.commit(self.data)
        self.enterContext(patch.object(control, 'ENGINE_ROOT', self.engine))
        self.enterContext(patch.object(control, 'ROOT', self.data))
        self.enterContext(patch.dict('os.environ', {'OUTREACH_DATA_ROOT': str(self.data), 'GITHUB_ACTIONS': 'false'}))
        self.cma = CMA()
        self.ledger = Ledger(Releases(), self.folder)
        self.addCleanup(self.ledger.tasks.close)
        self.config = {'paused': False, 'kinds': {'research': True}, 'max_active': 1,
                       'agent_template': {}}

    @staticmethod
    def git(root, *args):
        return subprocess.check_output(['git', *args], cwd=root, text=True).strip()

    @staticmethod
    def write(path, raw):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)

    def commit(self, root):
        self.git(root, 'add', '-A')
        self.git(root, '-c', 'user.email=test@example.invalid', '-c', 'user.name=Test',
                 '-c', 'commit.gpgsign=false', 'commit', '-qm', f'Synthetic {root.name} workflow fixture')
        return self.git(root, 'rev-parse', 'HEAD')

    def request(self):
        return pipeline.request('research', 'split-fixture', 'fixture-owner', {}, self.engine_pin)

    def test_binds_resolved_policy_and_engine_bytes(self):
        value = self.request()
        self.assertEqual(value['policy_revision'], self.policy_pin)
        control.verify_request_workflow(value)
        self.assertEqual(value['workflow_hash'], control.workflow('research'))
        historical = control.workflow('research', self.historical_pin)
        self.assertNotEqual(value['workflow_hash'], historical)
        with self.assertRaises(ValueError):
            control.workflow('research', self.engine_pin)
        with self.assertRaisesRegex(ValueError, 'Workflow commit unavailable'):
            control.workflow('daily', self.historical_pin, self.policy_pin)

        overlay = self.data / 'policy/managed/research/review.md'
        self.assertEqual(control.workflow_text('research/review.md').encode(), overlay.read_bytes())
        self.write(self.engine / 'managed/research/review.md', b'Unused public reference change')
        self.assertEqual(control.workflow('research'), value['workflow_hash'])
        self.write(overlay, overlay.read_bytes() + b'\r\nNew private review rule.\r\n')
        self.assertNotEqual(control.workflow('research'), value['workflow_hash'])
        self.assertNotEqual(control.workflow_text('research/review.md'),
                            control.workflow_text('research/review.md', self.engine_pin, self.policy_pin))
        control.verify_request_workflow(value)

    def test_reference_fallback_is_for_offline_runs(self):
        overlay = self.data / 'policy/managed/research/review.md'
        overlay.unlink()
        incomplete = self.commit(self.data)
        expected = (self.engine / 'managed/research/review.md').read_text()
        self.assertEqual(control.workflow_text('research/review.md'), expected)
        self.assertEqual(control.workflow_text('research/review.md', self.engine_pin, incomplete), expected)
        historical = control.workflow('research', self.historical_pin)
        with patch.dict('os.environ', {'GITHUB_ACTIONS': 'true', 'OUTREACH_PUBLIC_LOG': '0'}):
            from managed.policy import MissingPolicy
            from managed.run_log import public_run
            for pins in ((), (self.engine_pin, incomplete)):
                with self.assertRaises(MissingPolicy):
                    control.workflow('research', *pins)
            from contextlib import redirect_stderr
            with redirect_stderr(io.StringIO()) as public:
                self.assertEqual(public_run(lambda: control.workflow('research'), 'control', persist=False), 1)
            self.assertIn('control failed', public.getvalue())
            self.assertNotIn('research/review.md', public.getvalue())
            self.assertEqual(control.workflow('research', self.historical_pin),
                             historical)

    def test_data_table_commit_alone_changes_neither_hash_nor_request_binding(self):
        value = self.request()
        row = self.ledger.tasks.add(value)
        self.write(self.data / 'tables/fixture.json', b'{"rows": []}\n')
        table_pin = self.commit(self.data)
        self.assertNotEqual(table_pin, self.policy_pin)
        self.assertEqual(control.current_policy_revision(), table_pin)
        self.assertEqual(control.workflow('research'), value['workflow_hash'])
        self.assertEqual(control.request_binding('research', self.engine_pin, table_pin)['workflow_hash'],
                         value['workflow_hash'])
        self.assertFalse(control.pinned_workflow_mismatch(row,
                         lambda kind, source, policy: control.request_binding(kind, source, policy)['workflow_hash']))
        advance(self.ledger, self.cma, self.config, self.folder, revision=self.engine_pin)
        self.assertEqual(len(self.ledger.tasks.all()), 1)
        self.assertEqual(self.ledger.tasks.get(row['id'])['request'], value)
        self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'running')

    def test_unavailable_old_policy_pin_can_repin_after_a_table_only_commit(self):
        value = self.request()
        row = self.ledger.tasks.add(value)
        self.write(self.data / 'tables/fixture.json', b'{"rows": []}\n')
        table_pin = self.commit(self.data)
        binding = control.request_binding
        def read(kind, source, policy):
            if policy == self.policy_pin:
                raise ValueError('Synthetic old policy commit unavailable')
            return binding(kind, source, policy)
        with patch.object(control, 'request_binding', side_effect=read):
            advance(self.ledger, self.cma, self.config, self.folder, revision=self.engine_pin)
        old = self.ledger.tasks.get(row['id'])
        self.assertEqual(old['data']['reason'], WORKFLOW_PIN_MISMATCH)
        successor = self.ledger.tasks.get(old['data']['successor'])
        self.assertEqual(successor['request']['workflow_hash'], value['workflow_hash'])
        self.assertEqual(successor['request']['policy_revision'], table_pin)
        self.assertEqual(successor['state'], 'running')

    def test_shallow_shortnote_read_requires_identical_scoped_inputs(self):
        request = control.request_binding('shortnote', self.engine_pin, self.policy_pin)
        expected = control.shortnote_workflow(request)
        self.write(self.data / 'tables/fixture.json', b'{"rows": []}\n')
        self.commit(self.data)
        shallow = self.folder / 'shallow'
        self.git(self.folder, 'clone', '-q', '--depth=1', self.data.as_uri(), str(shallow))
        with patch.object(control, 'ROOT', shallow):
            with self.assertRaisesRegex(ValueError, 'Workflow source unavailable'):
                control.workflow_text('research/workflow.json', self.engine_pin, self.policy_pin)
            self.assertEqual(control.shortnote_workflow(request), expected)
            # Even if the JSON itself matches, a changed rubric invalidates the fallback.
            self.write(shallow / 'policy/managed/research/review.md', b'Changed fixture rubric\n')
            with self.assertRaisesRegex(RuntimeError, 'Pinned short-note workflow unavailable'):
                control.shortnote_workflow(request)

    def assert_repin(self, change_engine):
        value = self.request()
        old = self.ledger.tasks.add(value)
        row = self.ledger.tasks.add({**value, 'id': 'already-reviewed'})
        result = {'outcome': 'completed', 'report': 'Checked fixture'}
        review = {'verdict': 'PASS', 'binding': {'task_id': row['id'],
                  'workflow_hash': value['workflow_hash'], 'result_hash': digest(result)}}
        row = self.ledger.tasks.update(row['id'], row['revision'], 'approved',
                                       {'result': result, 'review': review})
        self.assertTrue(control.matches_workflow(row, control.workflow('research')))
        if change_engine:
            self.write(self.engine / 'managed/runtime.py', b'# Changed bound engine source\n')
            self.engine_pin = self.commit(self.engine)
        else:
            self.write(self.data / 'policy/managed/research/review.md', b'Changed private review policy\n')
            self.policy_pin = self.commit(self.data)
        self.assertFalse(control.matches_workflow(row, control.workflow('research')))
        advance(self.ledger, self.cma, self.config, self.folder, revision=self.engine_pin)
        prior = self.ledger.tasks.get(old['id'])
        successor = self.ledger.tasks.get(prior['data']['successor'])['request']
        self.assertEqual(prior['state'], 'superseded')
        self.assertEqual(successor['source_revision'], self.engine_pin)
        self.assertEqual(successor['policy_revision'], self.policy_pin)
        self.assertNotEqual(successor['workflow_hash'], value['workflow_hash'])
        control.verify_request_workflow(successor)
        self.assertEqual(self.ledger.tasks.get(row['id'])['request'], row['request'])
        self.assertEqual(len(self.cma.creates), 1)

    def test_engine_change_repins_queued_work_and_stales_review(self):
        self.assert_repin(change_engine=True)

    def test_policy_change_repins_queued_work_and_stales_review(self):
        self.assert_repin(change_engine=False)


if __name__=='__main__':unittest.main()
