"""Synthetic Release loss/crash tests for the live Rust-backed mail barriers."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from managed import delivery, send_journal
from managed.control import Ledger
from managed.queue import Queue, digest
from managed.transports import Readback, Submission
import test_automation as fixtures
from managed import mailbox
from test_tasks import Releases, request


class ProcessDeath(BaseException):pass


class JournalReleases(Releases):
    def __init__(self):
        super().__init__();self.fail=None;self.mismatch=False;self.crash=None;self.uploads=[]
    def require_private(self):pass
    def send_journal_assets(self):
        return [a for a in self.release()['assets'] if a['name'].startswith('send-journal-')]
    def send_checkpoint(self, receipt, *, timeout=None):
        from managed.queue import canonical
        from hashlib import sha256
        raw=canonical(receipt)
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/('send-journal-'+sha256(raw.encode()).hexdigest()+'.json')
            path.write_text(raw);self.upload(path);path.unlink()
            return {'readback':self.download(path.name,folder).read_text(),
                    'asset':next(a for a in self.send_journal_assets() if a['name']==path.name)}
    def upload(self,path):
        if path.name.startswith('send-journal-'):
            receipt=json.loads(path.read_text())
            if receipt['phase']==self.fail:raise TimeoutError('Synthetic upload failure')
        super().upload(path);self.uploads.append(path.name)
        if path.name.startswith('send-journal-') and self.crash in (receipt['phase'], (receipt['phase'],receipt['task_id'])):
            self.crash=None;raise ProcessDeath()
    def download(self,name,folder):
        path=super().download(name,folder)
        if self.mismatch and name.startswith('send-journal-'):
            path.write_bytes(path.read_bytes()+b' ')
        return path


class TrackedMailbox(fixtures.Mailbox):
    def __init__(self,remote):
        super().__init__();self.remote=remote;self.drafts={};self.lookups=0
    def phases(self):
        phases=[]
        for name,raw in self.remote.assets.items():
            if not name.startswith('send-journal-'):continue
            try:phases.append(json.loads(raw).get('phase'))
            except ValueError:pass
        return phases
    def submit_tracked(self,packet,key,before_send):
        phases=self.phases()
        assert 'intent' in phases
        self.drafts[key]=copy.deepcopy(packet)
        before_send('draft-'+key)
        phases=self.phases()
        assert 'send-call' in phases
        self.calls.append((copy.deepcopy(packet),key))
        return Submission('draft-'+key)
    def lookup(self,packet,key):
        self.lookups+=1
        return Readback(key,digest(packet),'sent-'+key,'fixture:actual-sent') if any(k==key for _,k in self.calls) else None
    def discard_draft(self,packet,key):
        self.drafts.pop(key,None);return 'Original attempt draft absent'


class SentGraph:
    def __init__(self,calls,ambiguous=False,changed=False):
        self.scans=0;self.reads=[];self.messages={};self.attachments={};self.changed=changed
        for index,(packet,key) in enumerate(calls):
            identity=f'sent-{index}'
            self.messages[identity]={'id':identity,'internetMessageId':f'<synthetic-sent-{index}>',
                'isDraft':False,'sentDateTime':'2026-12-04T01:00:00Z',
                'from':{'emailAddress':{'address':packet['sender']}},
                'toRecipients':[{'emailAddress':{'address':a}} for a in packet['to']],
                'ccRecipients':[],'subject':packet['subject'],
                'body':{'contentType':'text','content':packet['body']},
                'internetMessageHeaders':[{'name':'X-Outreach-Attempt','value':key}]}
            self.attachments[identity]=[{'@odata.type':'#microsoft.graph.fileAttachment',
                'id':'file','name':a['name'],'contentType':a['media_type'],'contentBytes':a['content_b64']}
                for a in packet['attachments']]
        if ambiguous:
            self.messages['duplicate']={**self.messages['sent-0'],'id':'duplicate'}
    def pages(self,path):
        if '/sentitems/' in path:
            self.scans+=1;return copy.deepcopy(list(self.messages.values()))
        if '/attachments' in path:return copy.deepcopy(self.attachments[path.split('/')[3]])
        raise AssertionError(path)
    def request(self,path):
        identity=path.split('/')[3].split('?')[0];self.reads.append(identity)
        message=copy.deepcopy(self.messages[identity])
        if self.changed:message['internetMessageHeaders']=[]
        return message


class SendJournalTests(unittest.TestCase):
    def setUp(self):
        self.h=fixtures.AutomationTests();self.h.setUp()
        self.addCleanup(self.h.doCleanups);self.addCleanup(self.h.tearDown)
        self.remote=JournalReleases();self.h.ledger.releases=self.remote
        self.box=TrackedMailbox(self.remote)
    def ready(self,count=1):
        self.h.cfg['kinds']['firstcontact']=True
        for index in range(count):
            recipient='author@example.invalid' if index==0 else f'author{index}@example.invalid'
            if index:self.h.register_recipient(recipient)
            row=self.h.ledger.tasks.add({**request(f'journal-{index}','contact-a','firstcontact'),
                'inputs':{'automation_contract':1,'recipient_emails':[recipient]}})
            result=self.h.result(row)
            result['packet']=json.loads((Path(__file__).parent/'fixtures/letter.json').read_text())
            result['packet']['to']=[recipient]
            with patch('managed.control.ROOT',self.h.root):self.h.review(row,result)
        self.h.route()
        self.remote.uploads.clear()
    def mismatched_receipt(self, item):
        # Validated immutable bytes identify a task even when replay cannot
        # bind its review. A task_id in malformed bytes has no such authority.
        from hashlib import sha256
        from managed.queue import canonical
        row=self.h.ledger.tasks.get(item);packet_hash=digest(row['data']['result']['packet'])
        receipt={'schema':'outreach.send-journal.v1','task_id':item,'task_revision':row['revision'],
            'review_hash':'0'*64,'packet_hash':packet_hash,'workflow_hash':row['request']['workflow_hash'],
            'attempt_key':digest([item,1,packet_hash]),'packet_version':1,'calls':1,'phase':'intent',
            'at':time.time(),'reservations':[]}
        raw=canonical(receipt).encode()
        asset={'name':'send-journal-'+sha256(raw).hexdigest()+'.json'}
        self.remote.assets[asset['name']]=raw
        return asset

    def advance(self):delivery.advance(self.h.ledger,self.h.cfg,self.h.root,self.box)
    def restore(self):
        self.h.ledger.tasks.close()
        folder=self.h.root/'restored';folder.mkdir(exist_ok=True)
        self.h.ledger=Ledger(self.remote,folder)
        send_journal.replay(self.h.ledger)
    def queue(self):
        from managed.control import workflow
        q=Queue(self.h.ledger.tasks.path,{k:workflow(k) for k in ('firstcontact','reply')})
        self.addCleanup(q.close);return q

    def test_fourth_attempt_after_clean_aborts_has_replayable_receipts(self):
        self.ready()
        row = self.h.ledger.tasks.get('journal-0')
        self.h.submission_history(row)
        from managed.scenario_contract import dump, logical
        self.advance()
        self.assertEqual(len(self.box.calls), 1)
        receipts = [json.loads(raw) for name, raw in self.remote.assets.items()
                    if name.startswith('send-journal-')]
        self.assertEqual({r['phase'] for r in receipts}, {'intent', 'send-call'})
        self.assertTrue(all(r['calls'] == 4 for r in receipts))
        observed = [{'name': a['name'], 'receipt': json.loads(self.remote.assets[a['name']])}
                    for a in self.remote.send_journal_assets()]
        from managed.tasks import Tasks
        with tempfile.TemporaryDirectory() as folder:
            base = Tasks(self.remote.download(self.remote.body['snapshot']['name'], folder))
            try:before = dump(base)
            finally:base.close()
        mirrored = send_journal.native('fold', tables=before, receipts=observed)
        # The durable base predates the fourth intent; both reducers must add
        # that intent when restoring, retaining the three older clean aborts.
        self.restore()
        actual = dump(self.h.ledger.tasks)
        actual.pop('input_asset_receipts'); mirrored.pop('input_asset_receipts')
        self.assertEqual(logical(actual), logical(mirrored))
        q = self.queue()
        self.assertEqual(q.submission_budget('journal-0', time.time())['charged'], 1)
        self.assertEqual(q.get('journal-0')['state'], 'send-unknown')
        self.box.calls.clear()  # No matching Sent copy: the receipt still fences retry.
        self.advance();self.advance()
        self.assertFalse(self.box.calls)

    def test_two_and_three_sends_share_one_full_checkpoint(self):
        for count in (2,3):
            with self.subTest(count=count):
                # Each case uses an independent reviewed fixture and Release.
                if count==3:
                    self.h.tearDown();self.h.doCleanups();self.h.setUp()
                    self.remote=JournalReleases();self.h.ledger.releases=self.remote;self.box=TrackedMailbox(self.remote)
                self.ready(count);self.advance()
                self.assertEqual(len(self.box.calls),count)
                self.assertEqual(sum(n.startswith('state-') for n in self.remote.uploads),1)
                receipts=[v for n,v in self.remote.assets.items() if n.startswith('send-journal-')]
                self.assertEqual(len(receipts),2*count)
                self.assertTrue(all(len(r)<=1024 for r in receipts))
                self.assertTrue(all(b'@' not in r and b'subject' not in r for r in receipts))
    def test_crash_after_intent_uses_not_sent_proof(self):
        self.ready();self.remote.crash='intent'
        with self.assertRaises(ProcessDeath):self.advance()
        self.assertFalse(self.box.drafts);self.restore()
        self.h.cfg['paused']=True;self.advance()
        self.assertEqual(self.queue().get('journal-0')['state'],'not-sent')
        self.assertFalse(self.box.calls)
    def test_crash_after_send_call_never_resends_or_deletes(self):
        self.ready();self.remote.crash='send-call'
        with self.assertRaises(ProcessDeath):self.advance()
        self.assertEqual(len(self.box.drafts),1);self.restore()
        q=self.queue();self.assertEqual(q.get('journal-0')['state'],'send-unknown')
        for _ in range(3):self.advance()
        self.assertFalse(self.box.calls);self.assertEqual(len(self.box.drafts),1)
        self.assertEqual(q.get('journal-0')['state'],'send-unknown')
    def test_intent_replay_starts_an_existing_queue_item_without_an_attempt(self):
        self.ready(2)
        row=self.h.ledger.tasks.get('journal-1');q=self.queue()
        q.add(row['id'],row['data']['result']['packet'])
        self.remote.crash=('intent','journal-1')
        with self.assertRaises(ProcessDeath):self.advance()
        self.restore();q=self.queue()
        self.assertEqual(q.get('journal-1')['state'],'sending')
        self.h.cfg['paused']=True;self.advance()
        self.assertEqual(q.get('journal-1')['state'],'not-sent')
        self.assertEqual(len(self.box.calls),1)
    def test_upload_failure_cannot_create_or_send(self):
        self.ready();self.remote.fail='intent';self.advance()
        self.assertFalse(self.box.drafts);self.assertFalse(self.box.calls)
    def test_send_call_upload_failure_cannot_send(self):
        self.ready();self.remote.fail='send-call';self.advance()
        self.assertFalse(self.box.calls);self.assertEqual(len(self.box.drafts),1)
        self.assertEqual(self.queue().get('journal-0')['state'],'send-unknown')
    def test_authority_expiring_during_receipt_io_cannot_send(self):
        self.ready();now=[time.time()]
        preflight=self.box.preflight
        self.box.preflight=lambda *args:{**preflight(*args),'checked_at':now[0],'expires_at':now[0]+60}
        submit=self.box.submit_tracked
        def delayed(packet,key,before_send):
            def boundary(draft):
                now[0]+=46  # 14s remains: /send needs 10s and receipt I/O up to 5s.
                before_send(draft)
            return submit(packet,key,boundary)
        self.box.submit_tracked=delayed
        with patch('managed.delivery.Queue',side_effect=lambda *args,**kwargs:Queue(
                *args,clock=lambda:now[0],**kwargs)):
            self.advance()
        self.assertFalse(self.box.calls);self.assertFalse(self.box.drafts)
        q=self.queue()
        self.assertEqual(q.get('journal-0')['state'],'not-sent')
        self.assertTrue(any(e['action']=='send-aborted' for e in q.events('journal-0')))
        self.assertFalse(any(e['action']=='send-call' for e in q.events('journal-0')))
        self.box.submit_tracked=submit
        with patch('managed.delivery.Queue',side_effect=lambda *args,**kwargs:Queue(
                *args,clock=lambda:now[0],**kwargs)):
            self.advance()
        self.assertEqual(len(self.box.calls),1)

    def test_intent_crash_recovers_and_healthy_letter_uses_one_submission(self):
        self.ready(2);self.remote.crash=('intent','journal-0')
        with self.assertRaises(ProcessDeath):self.advance()
        self.restore();self.advance();q=self.queue()
        self.assertEqual(len(self.box.calls),2)
        self.assertEqual(q.get('journal-1')['state'],'sent')
        self.assertEqual(q.db.execute("SELECT calls FROM attempts WHERE item='journal-1'").fetchone()[0],1)
        self.assertLessEqual(self.h.ledger._delivery_forced_saves,2)

    def test_exhausted_capacity_defers_before_attempt_or_intent(self):
        self.ready();self.h.cfg['paused']=True;self.advance()
        # Prepare the exact approved queue row without touching a provider.
        self.h.cfg['paused']=False
        with patch('managed.send_journal.admit',return_value=False):self.advance()
        q=self.queue();before=q.get('journal-0')
        self.assertEqual(before['state'],'approved')
        self.assertEqual(q.db.execute('SELECT count(*) FROM attempts').fetchone()[0],0)
        self.assertFalse(any(e['action']=='send-intent' for e in q.events('journal-0')))
        self.assertFalse(self.box.calls)
        self.advance();self.assertEqual(len(self.box.calls),1)

    def test_owner_draft_save_cannot_consume_automatic_base_reservation(self):
        self.ready(3)
        for item in ('journal-0','journal-1'):
            row=self.h.ledger.tasks.get(item);data=copy.deepcopy(row['data'])
            data['result']['routing']['mail']='owner'
            # Re-sign through the real review gates after changing routing.
            from managed.control import sign_review
            row=self.h.ledger.tasks.update(item,row['revision'],'awaiting-review',{'result':data['result']})
            envelope=sign_review({'binding':self.h.ledger.tasks.review_binding(row),
                'reviewer':'local-claude-loop','verdict':'PASS','reason':'Synthetic owner routing',
                'evidence_ref':'fixture:owner'},'journal-secret')
            with patch('managed.control.ROOT', self.h.root):
                self.h.ledger.tasks.verdict(envelope,'journal-secret')
        self.h.route();self.advance()
        self.assertEqual(len(self.box.calls),1)
        self.assertEqual(self.queue().db.execute("SELECT calls FROM attempts WHERE item='journal-2'").fetchone()[0],1)
        self.assertLessEqual(self.h.ledger._delivery_forced_saves,2)

    def test_sent_owner_intent_outside_batch_is_individually_found(self):
        self.ready(2);self.advance()
        packet,key=self.box.calls[1]
        row=self.h.ledger.tasks.get('journal-1')
        data=copy.deepcopy(row['data']);data['draft_intent']={'key':key,'at':time.time()-8000}
        self.h.ledger.tasks.update(row['id'],row['revision'],'owner-draft',data)
        q=self.queue()
        with q._tx():q.db.execute("DELETE FROM attempts WHERE item='journal-1'")
        graph=SentGraph(self.box.calls)
        observed=mailbox.GraphMailbox(graph,{'account':'sender@example.invalid','reconciled':True})
        # Ensure this task's exact reviewed route is owner-draft for the
        # reconciliation path; no replacement draft may be created.
        from managed.automation import approved_route as route
        with patch('managed.automation.approved_route',side_effect=lambda r,*args:
                   'owner-draft' if r['id']=='journal-1' else route(r,*args)), \
             patch.object(observed,'save_draft',side_effect=AssertionError('duplicate owner draft')):
            delivery.advance(self.h.ledger,self.h.cfg,self.h.root,observed)
        self.assertEqual(self.h.ledger.tasks.get('journal-1')['state'],'verified')
        self.assertEqual(graph.scans,2)  # One batch plus the omitted owner key.

    def test_blocked_original_attempts_share_final_sent_scan(self):
        self.ready(3);self.advance();graph=SentGraph(self.box.calls)
        observed=mailbox.GraphMailbox(graph,{'account':'sender@example.invalid','reconciled':True})
        with patch('managed.control.workflow',return_value='c'*64):
            delivery.advance(self.h.ledger,self.h.cfg,self.h.root,observed)
            delivery.advance(self.h.ledger,self.h.cfg,self.h.root,observed)
        self.assertEqual(graph.scans,1)
        self.assertEqual(len(self.box.calls),3)
        self.assertTrue(all(r['state']=='verified' and r['data']['sent_receipt']
                            for r in self.h.ledger.tasks.all()))

    def test_failed_batch_falls_back_and_one_lookup_error_is_isolated(self):
        self.ready(3);self.advance();graph=SentGraph(self.box.calls)
        pages=graph.pages
        def failed(path):
            if '/sentitems/' in path:
                graph.scans+=1
                if graph.scans==1:raise TimeoutError('Synthetic batch failure')
                graph.scans-=1
            return pages(path)
        graph.pages=failed
        observed=mailbox.GraphMailbox(graph,{'account':'sender@example.invalid','reconciled':True})
        lookup=observed.lookup
        def read(packet,key):
            if key==self.box.calls[0][1]:raise TimeoutError('Synthetic one-row failure')
            return lookup(packet,key)
        observed.lookup=read
        observed._send_readback={'stale':[]}
        self.h.cfg['paused']=True
        delivery.advance(self.h.ledger,self.h.cfg,self.h.root,observed)
        self.assertIsNone(observed._send_readback)
        self.assertEqual(self.h.ledger.tasks.get('journal-0')['state'],'awaiting-mailbox')
        self.assertEqual([r['state'] for r in self.h.ledger.tasks.all()].count('verified'),2)

    def test_bad_receipt_is_quarantined_without_poisoning_other_replay(self):
        self.ready(3);self.advance()
        # Change only one restored review; the two other attempts must recover.
        snap=self.remote.body['snapshot']['name']
        from managed.scenario_contract import dump,logical
        from managed.tasks import Tasks
        with tempfile.TemporaryDirectory() as folder:
            path=self.remote.download(snap,folder);tasks=Tasks(path)
            row=tasks.get('journal-1');data=copy.deepcopy(row['data']);data['review']['reason']='Rebound review'
            tasks.db.execute('UPDATE tasks SET data=? WHERE id=?',(json.dumps(data),row['id']))
            tables=dump(tasks);tasks.close()
            self.remote.assets[snap]=path.read_bytes()
        import hashlib
        self.remote.body['snapshot']['sha256']=hashlib.sha256(self.remote.assets[snap]).hexdigest()
        receipts=[{'name':a['name'],'asset':a,'receipt':json.loads(self.remote.assets[a['name']])}
                  for a in self.remote.send_journal_assets()]
        mirrored=send_journal.native('fold',tables=tables,receipts=receipts)
        self.restore();actual=dump(self.h.ledger.tasks)
        actual.pop('input_asset_receipts');mirrored.pop('input_asset_receipts')
        self.assertEqual(logical(actual),logical(mirrored))
        self.assertEqual(self.h.ledger.tasks.get('journal-1')['state'],'held')
        self.advance()
        self.assertEqual(len(self.box.calls),3)
        self.assertEqual([r['state'] for r in self.h.ledger.tasks.all()].count('verified'),2)
        from managed.exceptions import inventory
        for name,value in (('decisions',{}),('submissions',{'papers':[]}),('threads',{'lines':[]})):
            (self.h.root/'tables'/f'{name}.json').write_text(json.dumps(value))
        report=inventory({'tasks':self.h.ledger.tasks.all()},self.h.root)
        self.assertIn('quarantined',json.dumps(report))
        projected=[{**{k:v for k,v in row.items() if k!='data'},**row['data']}
                   for row in self.h.ledger.tasks.all()]
        self.assertEqual(report,inventory({'affairs_tasks':projected},self.h.root))

    def test_readonly_ledger_restore_does_not_replay_or_need_native_helper(self):
        self.ready();self.advance()
        with patch.object(self.remote,'send_journal_assets',side_effect=AssertionError('read-only replay')), \
             patch('managed.send_journal.native',side_effect=AssertionError('read-only native')):
            with tempfile.TemporaryDirectory() as folder:
                ledger=Ledger(self.remote,folder);ledger.tasks.close()

    def test_review_dry_run_does_not_read_receipts_or_need_helper(self):
        from managed import control
        self.ready();row=self.h.ledger.tasks.get('journal-0')
        row=self.h.ledger.tasks.update(row['id'],row['revision'],'awaiting-review',row['data'])
        self.h.ledger.save(force=True)
        envelope=control.sign_review({'binding':self.h.ledger.tasks.review_binding(row),
            'reviewer':'local-claude-loop','verdict':'HOLD','reason':'Synthetic operator hold',
            'evidence_ref':'fixture:review'},'journal-secret')
        with patch.object(self.remote,'send_journal_assets',side_effect=AssertionError('read-only replay')), \
             patch('managed.send_journal.native',side_effect=AssertionError('read-only native')), \
             patch.object(control,'review_key',return_value='journal-secret'):
            control.review_dry_run(envelope,self.remote)

    def test_deleted_task_receipt_and_orphan_attempt_do_not_stop_other_letters(self):
        self.ready(2);self.advance()
        self.h.ledger.tasks.db.execute("DELETE FROM tasks WHERE id='journal-0'")
        self.h.ledger.tasks.db.execute('DELETE FROM input_asset_receipts')
        self.advance()
        self.assertEqual(self.h.ledger.tasks.get('journal-1')['state'],'verified')
        self.assertEqual(len(self.box.calls),2)
        records=list(self.h.ledger.tasks.db.execute(
            "SELECT payload FROM pipeline_state WHERE key LIKE 'send-journal-quarantine:%'"))
        self.assertTrue(records)
        self.assertTrue(all(json.loads(r[0])['task_id']=='journal-0' for r in records))

    def test_unidentifiable_receipt_is_visible_and_cannot_authorize_mail_writes(self):
        self.ready(2)
        self.remote.assets['send-journal-malformed.json']=b'{'
        self.advance()
        self.assertFalse(self.box.calls)
        self.assertTrue(self.h.ledger.tasks.db.execute(
            "SELECT 1 FROM pipeline_state WHERE key LIKE 'send-journal-quarantine:%'").fetchone())
        self.assertIn('send-journal-malformed.json',self.remote.assets)
        send_journal.quarantine(self.h.ledger,{'name':'send-journal-other.json'},{'task_id':'journal-0'})
        from managed.exceptions import inventory,render
        for name,value in (('decisions',{}),('submissions',{'papers':[]}),('threads',{'lines':[]})):
            (self.h.root/'tables'/f'{name}.json').write_text(json.dumps(value))
        records=[json.loads(r[0]) for r in self.h.ledger.tasks.db.execute(
            "SELECT payload FROM pipeline_state WHERE key LIKE 'send-journal-quarantine:%'")]
        report=inventory({'tasks':self.h.ledger.tasks.all(),'send_journal_quarantines':records},self.h.root)
        self.assertEqual(report['counts']['delivery'],2)
        self.assertIn('delivery send-journal-malformed.json:',render(report,'text'))
    def test_readback_mismatch_cannot_create_or_send(self):
        self.ready();self.remote.mismatch=True;self.advance()
        self.assertFalse(self.box.drafts);self.assertFalse(self.box.calls)
    def test_restore_mismatch_quarantines_before_delivery(self):
        self.ready();self.advance();self.remote.mismatch=True
        with tempfile.TemporaryDirectory() as folder:
            ledger=Ledger(self.remote,folder)
            self.addCleanup(ledger.tasks.close)
            send_journal.replay(ledger)
            self.assertEqual(ledger.tasks.get('journal-0')['state'],'awaiting-mailbox')
            records=[e for _,e in send_journal.entries(ledger)]
            self.assertTrue(records)
            self.assertTrue(all(e['task_id'] is None and e['validated'] is False for e in records))
            self.assertTrue(send_journal.native('barrier',entries=records)['block_all'])
            self.assertEqual(len(self.remote.send_journal_assets()),2)
    def test_replay_recreates_missing_later_queue_rows_and_is_idempotent(self):
        self.ready(3);self.advance();self.assertEqual(len(self.box.calls),3)
        from managed.scenario_contract import dump,logical
        from managed.tasks import Tasks
        with tempfile.TemporaryDirectory() as folder:
            path=self.remote.download(self.remote.body['snapshot']['name'],folder)
            base=Tasks(path)
            try:tables=dump(base)
            finally:base.close()
        receipts=[{'name':a['name'],'receipt':json.loads(self.remote.assets[a['name']])}
                  for a in self.remote.send_journal_assets()]
        mirrored=send_journal.native('fold',tables=tables,receipts=receipts)
        self.assertEqual(logical(mirrored),logical(send_journal.native('fold',tables=mirrored,receipts=receipts)))
        self.restore();q=self.queue()
        actual=dump(self.h.ledger.tasks)
        # Coverage is recorded after replay on the legacy adapter's connection.
        actual.pop('input_asset_receipts');mirrored.pop('input_asset_receipts')
        self.assertEqual(logical(actual),logical(mirrored))
        self.assertEqual(q.db.execute('SELECT count(*) FROM attempts').fetchone()[0],3)
        before=q.db.execute('SELECT count(*) FROM events').fetchone()[0]
        send_journal.replay(self.h.ledger)
        self.assertEqual(q.db.execute('SELECT count(*) FROM events').fetchone()[0],before)
        self.advance()
        self.assertEqual(len(self.box.calls),3)
        self.assertTrue(all(r['state']=='verified' for r in self.h.ledger.tasks.all()))
    def test_batch_verifies_five_accepted_attempts_with_one_sent_scan(self):
        self.ready(5);self.advance();self.assertEqual(len(self.box.calls),5)
        graph=SentGraph(self.box.calls)
        observed=mailbox.GraphMailbox(graph,{'account':'sender@example.invalid','reconciled':True})
        self.h.cfg['paused']=True
        delivery.advance(self.h.ledger,self.h.cfg,self.h.root,observed)
        self.assertEqual(graph.scans,1);self.assertEqual(len(graph.reads),5)
        self.assertTrue(all(r['state']=='verified' for r in self.h.ledger.tasks.all()))
    def test_batch_ambiguity_does_not_delay_other_accepted_attempts(self):
        self.ready(3);self.advance();graph=SentGraph(self.box.calls,ambiguous=True)
        observed=mailbox.GraphMailbox(graph,{'account':'sender@example.invalid','reconciled':True})
        self.h.cfg['paused']=True
        delivery.advance(self.h.ledger,self.h.cfg,self.h.root,observed)
        self.assertEqual(graph.scans,1)
        self.assertEqual(self.h.ledger.tasks.get('journal-0')['state'],'awaiting-mailbox')
        self.assertEqual([r['state'] for r in self.h.ledger.tasks.all()].count('verified'),2)
    def test_blocked_original_is_in_final_batch_and_new_send_runs_first(self):
        self.ready(2);self.advance()
        row=self.h.ledger.tasks.get('journal-0')
        changed=copy.deepcopy(row['request']);changed['workflow_hash']='c'*64
        self.h.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',(json.dumps(changed),row['id']))
        self.h.ready_firstcontact('journal-new','fresh@example.invalid')
        order=[];lookup=self.box.lookup;submit=self.box.submit_tracked
        def prepare(attempts):
            if attempts:
                order.append('batch')
                self.assertEqual([a['item'] for a in attempts],['journal-1'] if order.count('batch')==1 else ['journal-0'])
        def read(packet,key):
            self.assertEqual(order[0],'send')
            return lookup(packet,key)
        self.box.prepare_sent_readback=prepare;self.box.lookup=read
        self.box.submit_tracked=lambda *args:(order.append('send') or submit(*args))
        self.advance()
        self.assertEqual(order,['send','batch','batch'])
        self.assertEqual(self.h.ledger.tasks.get('journal-1')['state'],'verified')
        self.assertEqual(self.h.ledger.tasks.get('journal-0')['state'],'verified')
        self.assertEqual(self.queue().get('journal-0')['state'],'verified')
        self.assertEqual(len(self.box.calls),3)

    def test_row_readback_log_includes_shared_scan_duration(self):
        import io
        from contextlib import redirect_stderr
        self.ready();self.advance()
        now=[100.];lookup=self.box.lookup
        def prepare(attempts):
            if attempts:now[0]+=7
        def read(*args):
            now[0]+=2
            return lookup(*args)
        self.box.prepare_sent_readback=prepare;self.box.lookup=read
        output=io.StringIO()
        with patch('managed.delivery.time.monotonic',side_effect=lambda:now[0]),redirect_stderr(output):
            self.advance()
        self.assertIn('delivery-row journal-0 readback 9.000s',output.getvalue())
        self.assertNotIn('@',output.getvalue())
        self.assertEqual(len(self.box.calls),1)
        self.assertEqual(self.h.ledger.tasks.get('journal-0')['state'],'verified')

    def test_batch_rechecks_full_message_identity(self):
        self.ready();self.advance();graph=SentGraph(self.box.calls,changed=True)
        observed=mailbox.GraphMailbox(graph,{'account':'sender@example.invalid','reconciled':True})
        self.h.cfg['paused']=True
        delivery.advance(self.h.ledger,self.h.cfg,self.h.root,observed)
        self.assertEqual(graph.scans,1)
        self.assertEqual(self.h.ledger.tasks.get('journal-0')['state'],'awaiting-mailbox')
        self.assertIn('identity changed',self.h.ledger.tasks.get('journal-0')['data']['last_error'])
    def test_forced_full_saves_are_bounded(self):
        self.ready();self.h.ledger._delivery_journal_active=True
        self.h.ledger._delivery_forced_saves=0
        self.h.ledger._send_journal_base=True
        for index in range(2):
            self.h.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('fixture',str(index)))
            self.h.ledger.save(force=True)
        self.h.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key='fixture'")
        with self.assertRaisesRegex(Exception,'budget exhausted'):self.h.ledger.save(force=True)
        self.h.ledger._delivery_journal_active=False
        self.h.ledger.save(force=True)  # Final tick flush retains its authority.

    def emulate_base_without_send_call(self):
        self.ready();self.remote.crash='send-call'
        with self.assertRaises(ProcessDeath):self.advance()
        self.restore();q=self.queue()
        with q._tx():
            q.db.execute("DELETE FROM events WHERE action IN ('send-call','send-unknown')")
            q.db.execute("UPDATE items SET state='sending'")
            q.db.execute("UPDATE attempts SET status='sending',locator=''")
        self.h.ledger.tasks.db.execute('DELETE FROM input_asset_receipts')
        self.box.prepare_sent_readback=lambda attempts:None
        return q

    def test_transient_receipt_download_aborts_before_batch_and_recovers(self):
        from urllib.error import HTTPError
        q=self.emulate_base_without_send_call()
        download=self.remote.download
        errors=[TimeoutError('network'),OSError('disk'),subprocess.TimeoutExpired('gh',1),
                HTTPError('https://example.invalid',503,'Unavailable',{},None),
                HTTPError('https://example.invalid',429,'Rate limit',{},None),
                RuntimeError('GitHub HTTP 502')]
        for error in errors:
            with self.subTest(error=str(error)):
                def flaky(name,folder):
                    if json.loads(self.remote.assets[name]).get('phase')=='send-call':raise error
                    return download(name,folder)
                with patch.object(self.remote,'download',side_effect=flaky), \
                     patch.object(self.box,'prepare_sent_readback',side_effect=AssertionError('batch after failed load')):
                    self.advance()
                self.assertEqual(q.get('journal-0')['state'],'sending')
                self.assertFalse(send_journal.entries(self.h.ledger))
                self.assertFalse(self.box.calls)
                self.assertFalse(any(e['action']=='not-sent' for e in q.events('journal-0')))
        self.advance();self.advance()
        self.assertEqual(q.get('journal-0')['state'],'send-unknown')
        self.assertFalse(self.box.calls)
        self.assertTrue(any(e['action']=='send-call' for e in q.events('journal-0')))

    def test_transient_receipt_failure_defers_owner_draft_for_only_one_tick(self):
        self.ready();self.remote.crash='send-call'
        with self.assertRaises(ProcessDeath):self.advance()
        self.h.register_recipient('owner@example.invalid')
        row=self.h.ledger.tasks.add({**request('journal-owner','contact-a','firstcontact'),
            'inputs':{'automation_contract':1,'recipient_emails':['owner@example.invalid']}})
        result=self.h.result(row,route='owner')
        result['packet']=json.loads((Path(__file__).parent/'fixtures/letter.json').read_text())
        result['packet']['to']=['owner@example.invalid'];result['routing']['mail']='owner'
        with patch('managed.control.ROOT',self.h.root):self.h.review(row,result)
        self.h.route()
        self.h.ledger.tasks.db.execute('DELETE FROM input_asset_receipts')
        with patch.object(self.remote,'download',side_effect=TimeoutError('Synthetic transient read')):
            self.advance()
        self.assertFalse(self.box.saved)
        self.assertFalse(send_journal.entries(self.h.ledger))
        self.advance()
        self.assertEqual(len(self.box.saved),1)
        self.assertEqual(self.h.ledger.tasks.get('journal-owner')['state'],'owner-draft')
        self.advance();self.assertEqual(len(self.box.saved),1)
        self.assertFalse(self.box.calls)

    def test_unidentified_quarantine_blocks_batch_absence_and_every_send(self):
        q=self.emulate_base_without_send_call()
        # Keep only the intent receipt, as if the other asset cannot be parsed.
        call=next(n for n,v in self.remote.assets.items() if n.startswith('send-journal-')
                  and json.loads(v)['phase']=='send-call')
        raw=self.remote.assets[call];self.remote.assets[call]=b'{'
        for _ in range(2):self.advance()
        self.assertEqual(q.get('journal-0')['state'],'sending')
        self.assertFalse(self.box.calls)
        self.assertFalse(any(e['action']=='not-sent' for e in q.events('journal-0')))
        self.assertTrue(any(e.get('task_id') is None for _,e in send_journal.entries(self.h.ledger)))
        self.remote.assets[call]=raw
        self.advance()
        self.assertEqual(q.get('journal-0')['state'],'send-unknown')
        self.assertFalse(self.box.calls)
        self.assertFalse(any(k.startswith('send-journal-quarantine:') for k,_ in send_journal.entries(self.h.ledger)))

    def test_identified_quarantine_blocks_all_absence_but_only_affected_sends(self):
        self.ready(3);self.remote.crash=('intent','journal-0')
        with self.assertRaises(ProcessDeath):self.advance()
        self.mismatched_receipt('journal-1')
        self.box.prepare_sent_readback=lambda attempts:None
        self.advance();q=self.queue()
        self.assertEqual(q.get('journal-0')['state'],'sending')
        self.assertEqual(self.h.ledger.tasks.get('journal-1')['state'],'held')
        self.assertEqual(len(self.box.calls),1)
        self.assertEqual(self.box.calls[0][0]['to'],['author2@example.invalid'])
        self.advance()
        self.assertEqual(self.h.ledger.tasks.get('journal-2')['state'],'verified')
        self.assertFalse(any(e['action']=='not-sent' for e in q.events('journal-0')))
        self.assertEqual(len(self.box.calls),1)

    def test_unvalidated_task_id_blocks_every_letter_and_matches_rust_fold(self):
        from managed.scenario_contract import dump,logical
        self.ready(2)
        asset=self.mismatched_receipt('journal-0')
        receipt=json.loads(self.remote.assets[asset['name']])
        # The fields parse, but the bytes do not match this immutable name.
        receipt['task_id']='journal-1'
        self.remote.assets[asset['name']]=json.dumps(receipt).encode()
        tables=dump(self.h.ledger.tasks)
        asset=next(a for a in self.remote.send_journal_assets() if a['name']==asset['name'])
        mirrored=send_journal.native('fold',tables=tables,receipts=[
            {'name':asset['name'],'asset':asset,'receipt':receipt,'invalid':True}])
        self.assertTrue(send_journal.replay(self.h.ledger))
        actual=dump(self.h.ledger.tasks)
        actual.pop('input_asset_receipts');mirrored.pop('input_asset_receipts')
        self.assertEqual(logical(actual),logical(mirrored))
        self.advance();self.advance()
        self.assertFalse(self.box.calls);self.assertFalse(self.box.drafts)
        records=[e for _,e in send_journal.entries(self.h.ledger)]
        self.assertEqual(len(records),1)
        self.assertIsNone(records[0]['task_id']);self.assertIs(records[0]['validated'],False)
        self.assertTrue(all(row['state']=='awaiting-mailbox' for row in self.h.ledger.tasks.all()))

    def test_quarantine_retries_and_lifts_after_review_binding_is_restored(self):
        self.ready();self.advance()
        row=self.h.ledger.tasks.get('journal-0');original=copy.deepcopy(row['data'])
        changed=copy.deepcopy(original);changed['review']['reason']='Rebound review'
        self.h.ledger.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?',(json.dumps(changed),row['id']))
        self.h.ledger.tasks.db.execute('DELETE FROM input_asset_receipts')
        self.advance()
        held=self.h.ledger.tasks.get(row['id']);self.assertEqual(held['state'],'held')
        held['data']['review']=original['review']
        self.h.ledger.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?',(json.dumps(held['data']),row['id']))
        from managed.scenario_contract import dump,logical
        tables=dump(self.h.ledger.tasks)
        receipts=[{'name':a['name'],'asset':a,'receipt':json.loads(self.remote.assets[a['name']])}
                  for a in self.remote.send_journal_assets()]
        mirrored=send_journal.native('fold',tables=tables,receipts=receipts)
        self.assertTrue(send_journal.replay(self.h.ledger))
        actual=dump(self.h.ledger.tasks)
        actual.pop('input_asset_receipts');mirrored.pop('input_asset_receipts')
        self.assertEqual(logical(actual),logical(mirrored))
        self.advance()
        self.assertEqual(self.h.ledger.tasks.get(row['id'])['state'],'verified')
        self.assertEqual(len(self.box.calls),1)
        self.assertTrue(all(e['resolution']=='replayed' for _,e in send_journal.entries(self.h.ledger)))

    def test_verified_slow_send_call_receipt_does_not_lose_the_submission(self):
        self.ready();real=self.remote.send_checkpoint;base=time.monotonic;skew=[0]
        def slow(receipt,*,timeout=None):
            result=real(receipt,timeout=timeout)
            if receipt['phase']=='send-call':skew[0]+=6
            return result
        with patch.object(self.remote,'send_checkpoint',side_effect=slow), \
             patch('managed.send_journal.time.monotonic',side_effect=lambda:base()+skew[0]):self.advance()
        self.assertEqual(len(self.box.calls),1)
        self.assertEqual(self.queue().get('journal-0')['state'],'sent')
        self.advance();self.assertEqual(len(self.box.calls),1)

    def test_verified_receipt_still_checks_actual_authority_expiry(self):
        self.ready();now=[time.time()];real=self.remote.send_checkpoint;preflight=self.box.preflight
        self.box.preflight=lambda *args:{**preflight(*args),'checked_at':now[0],'expires_at':now[0]+60}
        def expires(receipt,*,timeout=None):
            observed=real(receipt,timeout=timeout)
            if receipt['phase']=='send-call':now[0]+=3600
            return observed
        with patch.object(self.remote,'send_checkpoint',side_effect=expires), \
             patch('managed.delivery.Queue',side_effect=lambda *args,**kwargs:Queue(*args,clock=lambda:now[0],**kwargs)):
            self.advance()
        self.assertFalse(self.box.calls)
        self.assertEqual(self.queue().get('journal-0')['state'],'send-unknown')

    def test_operator_resolution_is_signed_bound_idempotent_and_never_reenables_task(self):
        import hashlib,hmac
        self.ready(2)
        asset=self.mismatched_receipt('journal-0')
        self.advance()
        key,entry=next((k,e) for k,e in send_journal.entries(self.h.ledger) if k.startswith('send-journal-quarantine:'))
        value={'schema_version':1,'key':key,'entry_hash':digest(entry),'task_id':'journal-0',
               'reason':'Synthetic investigation: retire this task; preserve receipt'}
        value['signature']=hmac.new(b'fixture-key',json.dumps(value,sort_keys=True,separators=(',',':')).encode(),hashlib.sha256).hexdigest()
        with self.assertRaises(Exception):send_journal.resolve(self.h.ledger,value,'wrong-key')
        from managed.scenario_contract import dump,logical
        send_journal.resolve(self.h.ledger,value,'fixture-key')
        before=logical(dump(self.h.ledger.tasks));send_journal.resolve(self.h.ledger,value,'fixture-key')
        self.assertEqual(before,logical(dump(self.h.ledger.tasks)))
        self.advance();self.advance()
        self.assertEqual(len(self.box.calls),1)
        self.assertEqual(self.h.ledger.tasks.get('journal-0')['state'],'held')
        self.assertIn(asset['name'],self.remote.assets)
        records=send_journal.entries(self.h.ledger)
        self.assertTrue(any(e.get('resolution_reason')==value['reason'] for _,e in records))
        self.assertFalse(any(k.startswith('send-journal-quarantine:') for k,_ in records))

    def signed_resolution(self,key,entry,ids=None):
        import hashlib,hmac
        from managed.scenario_contract import dump
        from managed.queue import canonical
        scope=send_journal.native('resolution-scope',entry=entry,tables=dump(self.h.ledger.tasks))
        value={'schema_version':2,'key':key,'entry_hash':digest(entry),'task_ids':scope if ids is None else ids,
               'reason':'Synthetic operator investigation: original asset permanently unavailable; retire all possible tasks'}
        value['signature']=hmac.new(b'fixture-key',canonical(value).encode(),hashlib.sha256).hexdigest()
        return value

    def test_deleted_identified_quarantine_resolves_without_downloading_evidence(self):
        self.ready(2)
        asset=self.mismatched_receipt('journal-0')
        self.advance()
        key,entry=next((k,e) for k,e in send_journal.entries(self.h.ledger) if k.startswith('send-journal-quarantine:'))
        del self.remote.assets[asset['name']]
        before=len(self.box.calls);self.advance();self.assertEqual(len(self.box.calls),before)
        value=self.signed_resolution(key,entry)
        with patch.object(self.remote,'download',side_effect=AssertionError('No download for operator resolution')):
            send_journal.resolve(self.h.ledger,value,'fixture-key')
        send_journal.resolve(self.h.ledger,value,'fixture-key')
        self.advance()
        self.assertEqual(self.h.ledger.tasks.get('journal-0')['state'],'held')
        record=next(e for k,e in send_journal.entries(self.h.ledger) if k.startswith('send-journal-resolved:'))
        self.assertEqual(record['asset'],entry['asset'])
        self.assertEqual(record['operator_record'],value)
        self.assertEqual(record['retired_task_ids'],['journal-0'])
        self.assertNotIn(__import__('managed.control',fromlist=['input_identity']).input_identity(entry['asset']),self.h.ledger.ingestion_receipts())

    def test_unidentified_unreadable_resolution_holds_snapshot_and_survives_restore(self):
        self.ready(2)
        asset={'name':'send-journal-unidentified.json'};self.remote.assets[asset['name']]=b'{'
        self.advance()
        key,entry=next((k,e) for k,e in send_journal.entries(self.h.ledger) if k.startswith('send-journal-quarantine:'))
        packet=self.h.ledger.tasks.get('journal-0')['data']['result']['packet']
        self.queue().add('journal-orphan',packet)
        with patch.object(self.remote,'download',side_effect=OSError('Permanently unreadable')):
            self.advance()
            with self.assertRaisesRegex(Exception,'every possibly affected'):
                send_journal.resolve(self.h.ledger,self.signed_resolution(key,entry,['journal-0']),'fixture-key')
            value=self.signed_resolution(key,entry)
            with self.assertRaisesRegex(Exception,'signature'):
                send_journal.resolve(self.h.ledger,value,'wrong-key')
            stale={**entry,'reason':'Changed investigation'}
            self.h.ledger.tasks.db.execute('UPDATE pipeline_state SET payload=? WHERE key=?',(json.dumps(stale),key))
            with self.assertRaisesRegex(Exception,'changed'):send_journal.resolve(self.h.ledger,value,'fixture-key')
            self.h.ledger.tasks.db.execute('UPDATE pipeline_state SET payload=? WHERE key=?',(json.dumps(entry),key))
            send_journal.resolve(self.h.ledger,value,'fixture-key')
        self.h.ledger.save(force=True);self.restore()
        self.assertTrue(all(r['state']=='held' for r in self.h.ledger.tasks.all()))
        self.assertFalse(self.box.calls)
        self.assertIn(asset['name'],self.remote.assets)
        # Re-routing cannot release the permanent per-identity barrier.
        row=self.h.ledger.tasks.get('journal-0')
        self.h.ledger.tasks.db.execute("UPDATE tasks SET state='awaiting-mailbox' WHERE id=?",(row['id'],))
        self.advance();self.assertFalse(self.box.calls)
        policy=send_journal.native('barrier',entries=[e for _,e in send_journal.entries(self.h.ledger)])
        self.assertFalse(policy['block_all']);self.assertEqual(policy['blocked_tasks'],['journal-0','journal-1','journal-orphan'])
        self.h.ready_firstcontact('journal-new','fresh@example.invalid')
        self.advance()
        self.assertEqual(len(self.box.calls),1)
        self.assertEqual(self.box.calls[0][0]['to'],['fresh@example.invalid'])

    def test_journal_deletion_runs_after_all_delivery_preflights_and_sends(self):
        self.ready(2);events=[];preflight=self.box.preflight
        self.box.preflight=lambda *args:(events.append('preflight') or preflight(*args))
        self.remote.prune_journal=lambda receipts:(events.append('prune') or 0)
        self.advance()
        self.assertEqual(len(self.box.calls),2)
        self.assertEqual(events,['preflight','preflight','prune'])


class NativeJournalTransportTests(unittest.TestCase):
    def invoke(self, mode='', operation='checkpoint'):
        # Exercise the actual Rust provider boundary with a hermetic gh process;
        # the child receives no live credential or configured network command.
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name);program=root/'gh'
        program.write_text('#!'+sys.executable+'\n'+'''import json,os,pathlib,sys
root=pathlib.Path(os.environ['SYNTHETIC_JOURNAL_DIR']);args=sys.argv[1:]
with (root/'calls.jsonl').open('a') as log:log.write(json.dumps(args)+'\\n')
mode=os.environ.get('SYNTHETIC_JOURNAL_MODE','')
if mode=='hang':
    import time
    time.sleep(60)
if '.private' in args:
    print('false' if mode=='public' else 'true')
elif '--slurp' in args:
    print(json.dumps([[{'id':1,'name':'send-journal-first.json','state':'uploaded','size':800}],
                      [{'id':2,'name':'send-journal-second.json','state':'uploaded','size':800}]]))
elif '--method' in args:
    if mode=='upload-failure':sys.exit(1)
    raw=pathlib.Path(args[args.index('--input')+1]).read_text();(root/'receipt.json').write_text(raw)
    name=next(a.split('name=')[1] for a in args if 'uploads.github.com/' in a)
    print(json.dumps({'id':7,'name':name,'state':'uploaded','size':len(raw.encode())}))
else:
    print('mismatch' if mode=='readback-mismatch' else (root/'receipt.json').read_text(),end='')
''')
        program.chmod(0o700)
        receipt={'schema':'outreach.send-journal.v1','attempt_key':'a'*64,'task_id':'synthetic-task',
                 'task_revision':4,'review_hash':'b'*64,'packet_hash':'c'*64,'workflow_hash':'d'*64,
                 'packet_version':1,'calls':1,'phase':'send-call','at':2000000000.0,'reservations':[]}
        from managed.location import ENGINE_ROOT
        result=subprocess.run([str(ENGINE_ROOT/'rust/target/release/outreach-creation-recovery')],
            input=json.dumps({'schema':'outreach.send-journal-io.v1','operation':operation,
                              'repository':'synthetic/private','release_id':3,'receipt':receipt}),
            capture_output=True,text=True,env={'PATH':str(root)+':/usr/bin:/bin',
                'SYNTHETIC_JOURNAL_DIR':str(root),'SYNTHETIC_JOURNAL_MODE':mode})
        calls=[json.loads(line) for line in (root/'calls.jsonl').read_text().splitlines()]
        return result,calls,receipt
    def test_receipt_io_has_one_bounded_deadline(self):
        started=time.monotonic()
        result,_,_=self.invoke('hang')
        self.assertNotEqual(result.returncode,0)
        self.assertLess(time.monotonic()-started,8)
    def test_constant_size_upload_readback_and_original_asset_id(self):
        result,calls,receipt=self.invoke()
        self.assertEqual(result.returncode,0,result.stderr)
        observed=json.loads(result.stdout)
        self.assertEqual(json.loads(observed['readback']),receipt)
        self.assertEqual(observed['asset']['id'],7)
        self.assertEqual(len(calls),3)
        self.assertIn('repos/synthetic/private/releases/assets/7',calls[-1])
        self.assertFalse(any('--paginate' in call or 'release' in call for call in calls))
    def test_provider_failures_never_acknowledge_a_barrier(self):
        for mode in ('public','upload-failure','readback-mismatch'):
            with self.subTest(mode=mode):
                result,calls,_=self.invoke(mode)
                self.assertNotEqual(result.returncode,0)
                self.assertEqual(result.stdout,'')
                self.assertEqual(sum('--method' in call for call in calls),0 if mode=='public' else 1)
    def test_restore_inventory_includes_later_pages(self):
        result,calls,_=self.invoke(operation='inventory')
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual([a['id'] for a in json.loads(result.stdout)],[1,2])
        self.assertIn('--paginate',calls[0]);self.assertIn('--slurp',calls[0])
