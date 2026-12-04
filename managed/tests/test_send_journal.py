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
    def send_checkpoint(self, receipt):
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
    def submit_tracked(self,packet,key,before_send):
        phases=[json.loads(v)['phase'] for n,v in self.remote.assets.items() if n.startswith('send-journal-')]
        assert 'intent' in phases
        self.drafts[key]=copy.deepcopy(packet)
        before_send('draft-'+key)
        phases=[json.loads(v)['phase'] for n,v in self.remote.assets.items() if n.startswith('send-journal-')]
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
    def advance(self):delivery.advance(self.h.ledger,self.h.cfg,self.h.root,self.box)
    def restore(self):
        self.h.ledger.tasks.close()
        folder=self.h.root/'restored';folder.mkdir(exist_ok=True)
        self.h.ledger=Ledger(self.remote,folder)
    def queue(self):
        from managed.control import workflow
        q=Queue(self.h.ledger.tasks.path,{k:workflow(k) for k in ('firstcontact','reply')})
        self.addCleanup(q.close);return q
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
        self.ready();now=[time.time()];checkpoint=self.remote.send_checkpoint
        preflight=self.box.preflight
        self.box.preflight=lambda *args:{**preflight(*args),'checked_at':now[0],'expires_at':now[0]+60}
        def delayed(receipt):
            observed=checkpoint(receipt)
            if receipt['phase']=='send-call':now[0]+=120
            return observed
        self.remote.send_checkpoint=delayed
        with patch('managed.delivery.Queue',side_effect=lambda *args,**kwargs:Queue(
                *args,clock=lambda:now[0],**kwargs)):
            self.advance()
        self.assertFalse(self.box.calls);self.assertEqual(len(self.box.drafts),1)
        self.assertEqual(self.queue().get('journal-0')['state'],'send-unknown')
    def test_readback_mismatch_cannot_create_or_send(self):
        self.ready();self.remote.mismatch=True;self.advance()
        self.assertFalse(self.box.drafts);self.assertFalse(self.box.calls)
    def test_restore_mismatch_stops_before_delivery(self):
        self.ready();self.advance();self.remote.mismatch=True
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(Exception):Ledger(self.remote,folder)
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
        for index in range(2):
            self.h.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('fixture',str(index)))
            self.h.ledger.save(force=True)
        self.h.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key='fixture'")
        with self.assertRaisesRegex(Exception,'budget exhausted'):self.h.ledger.save(force=True)
        self.h.ledger._delivery_journal_active=False
        self.h.ledger.save(force=True)  # Final tick flush retains its authority.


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
