"""Synthetic crash boundaries against the native SQLite replay path."""
import hashlib
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from managed import cma_journal, control, run_log
from managed.cma import CMA
from managed.control import Ledger, Releases as ControlReleases, advance
from managed.sandbox_pool import SandboxPool
from managed.queue import GateError, Queue, canonical, require
from managed.send_journal import native as send_native
from managed.tick import Tick
from test_tasks import request, use_fixture_workflow_revisions
from test_sandbox_pool import PoolCMA
from test_snapshot_prune import RetentionReleases


class Death(BaseException):
    pass


class JournalAssetTests(unittest.TestCase):
    def test_journal_receipt_io_window_scales_by_started_mib(self):
        from managed.send_journal import journal_receipt_io_seconds
        mib = 1024 * 1024
        for size, seconds in ((0, 5), (mib, 6), (mib + 1, 7), (8 * mib, 13)):
            with self.subTest(size=size):
                self.assertEqual(journal_receipt_io_seconds(size), seconds)

    def test_journal_checkpoint_uses_canonical_byte_size(self):
        remote = ControlReleases('example/synthetic')
        remote._journal_release_id = 7
        receipt = {'payload':'é' * (1024 * 1024 // 2)}
        self.assertGreater(len(canonical(receipt).encode()), 1024 * 1024)
        with patch('managed.note_chain.call_native', return_value={}) as upload:
            remote.cma_checkpoint(receipt)
        self.assertEqual(upload.call_args.kwargs['timeout'], 7)

    def test_send_receipt_io_window_stays_five_seconds(self):
        remote = ControlReleases('example/synthetic')
        remote._journal_release_id = 7
        for timeout in (None, 13):
            with self.subTest(timeout=timeout), \
                    patch('managed.note_chain.call_native', return_value={}) as upload:
                remote.send_checkpoint({}, timeout=timeout)
                self.assertEqual(upload.call_args.kwargs['timeout'], 5)

    def test_exact_bound_release_size_readback_download_and_restore(self):
        pointer = {'schema_version':1, 'generation':1, 'snapshot':{'sha256':'0'*64}}
        delta = {'rows':[{'table':'pipeline_state','old':None,'new':['boundary','']}]}
        receipt = cma_journal.native('prepare-generic', pointer, start=[0,1,1], end=[2,1,1], delta=delta)
        payload = 'x' * (8 * 1024 * 1024 - len(canonical(receipt).encode()))
        delta['rows'][0]['new'][1] = payload
        receipt = cma_journal.native('prepare-generic', pointer, start=[0,1,1], end=[2,1,1], delta=delta)
        raw = canonical(receipt).encode()
        self.assertEqual(len(raw), 8388608)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root/'receipt').write_bytes(raw)
            gh = root/'gh'
            gh.write_text(f'#!{sys.executable}\n' + """
import hashlib,json,sys
from pathlib import Path
root=Path(__file__).parent
raw=(root/'receipt').read_bytes()
name='cma-journal-'+hashlib.sha256(raw).hexdigest()+'.json'
args=sys.argv[1:]
with (root/'calls').open('a') as log:
    print(args[0],file=log)
if args[:2]==['api','--method']:
    assert args[2]=='POST'
    assert Path(args[args.index('--input')+1]).read_bytes()==raw
    print(json.dumps(dict(id=1,name=name,state='uploaded',size=len(raw),digest='sha256:'+hashlib.sha256(raw).hexdigest())))
elif args[0]=='api' and args[1].endswith('/releases/assets/1'):
    sys.stdout.buffer.write(raw)
elif args[0]=='api':
    assert args[-2:]==['--jq','.private']
    print('true')
else:
    assert args[:2]==['release','download']
    assert args[args.index('--pattern')+1]==name
    (Path(args[args.index('--dir')+1])/name).write_bytes(raw)
""")
            gh.chmod(0o700)
            remote = ControlReleases('example/synthetic')
            remote._journal_release_id = 7
            # The entire real adapter runs against this synthetic executable,
            # with no network tool or credential environment available.
            with patch.dict(os.environ, {'PATH':str(root)}, clear=True):
                observed = remote.cma_checkpoint(receipt)
                self.assertEqual(observed['readback'].encode(), raw)
                pointer = cma_journal.native('commit', pointer, receipt=receipt, **observed)
                remote.download_chain(pointer, root)
            self.assertEqual((root/observed['asset']['name']).read_bytes(), raw)
            self.assertEqual((root/'calls').read_text().splitlines(), ['api','api','api','release'])
            with sqlite3.connect(root/'state.sqlite3') as db:
                db.executescript('CREATE TABLE pipeline_state(key PRIMARY KEY,payload);'
                                 'CREATE TABLE input_asset_receipts(identity PRIMARY KEY,generation);')
            self.assertTrue(cma_journal.native('restore', pointer, str(root)))
            with sqlite3.connect(root/'state.sqlite3') as db:
                self.assertEqual(db.execute('SELECT payload FROM pipeline_state').fetchone()[0].encode(),
                                 payload.encode())
            # Local restore must reject excess bytes before replay, too.
            (root/observed['asset']['name']).write_bytes(raw + b' ')
            with self.assertRaises(subprocess.CalledProcessError):
                cma_journal.native('restore', pointer, str(root))

    def test_capacity_preserves_young_uncommitted_upload(self):
        remote = RetentionReleases()
        young, old = ['cma-journal-'+c*64+'.json' for c in 'ab']
        remote.assets = {young:b'pending',old:b'abandoned'}
        remote.body['snapshot'] = {'name':'state-current.sqlite3'}
        remote.clock = lambda:datetime(2026,11,23,0,30,tzinfo=timezone.utc).timestamp()
        original = remote.release
        def listing():
            rel = original()
            rel['assets'][0]['created_at'] = '2026-11-23T00:00:01Z'
            return rel
        remote.release = listing
        remote.evict_oldest_log = lambda protect:0
        with patch.object(remote,'upload',side_effect=[RuntimeError('file_count limited'),None]) as upload:
            remote.upload_retained(Path(run_log.log_name()))
        self.assertEqual(upload.call_count,2)
        self.assertEqual(remote.deleted,[old])
        self.assertIn(young, remote.assets)
        self.assertEqual(ControlReleases.prune_journal(remote,{}),0)

    def test_unreferenced_names_pruned_without_receipts(self):
        for sweep in (ControlReleases.prune_journal,ControlReleases.prune_ingested):
            with self.subTest(sweep=sweep.__name__):
                remote = RetentionReleases()
                remote.clock = lambda:datetime(2026,11,24,tzinfo=timezone.utc).timestamp()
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


class Remote(RetentionReleases):
    repo = 'example/synthetic'
    prune_absorbed = ControlReleases.prune_absorbed

    def __init__(self):
        super().__init__()
        self.full = 0
        self.fail = None
        self.records = []

    def download_chain(self, pointer, folder):
        for asset in pointer['cma_journal']:
            self.download(asset['name'],folder)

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
        return {'asset':{'id':self.ids.setdefault(name,len(self.ids)+1), 'name':name, 'digest':'sha256:' + sha},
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

    def sized_payload(self, size):
        # Measure the real native receipt envelope without mutating the ledger.
        pointer = self.ledger._cma_journal.pointer
        receipt = cma_journal.native('prepare-generic', pointer, start=[0,1,1], end=[2,1,1],
                                     delta={'rows':[{'table':'pipeline_state', 'old':None,
                                                     'new':['boundary', '']} ]})
        return 'x' * (size - len(canonical(receipt).encode()))

    def test_exact_bound_and_old_bound_prepare_commit_verify_and_restore(self):
        for size in (4 * 1024 * 1024, 6 * 1024 * 1024, 6 * 1024 * 1024 + 1,
                     8 * 1024 * 1024):
            with self.subTest(size=size):
                self.remote = Remote()
                self.open()
                self.seed()
                lines = []
                token = run_log.OUTPUT.set(lines.append)
                try:
                    payload = self.sized_payload(size)
                    self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                                 ('boundary', payload))
                    self.assertTrue(self.ledger.save(force=True))
                finally:
                    run_log.OUTPUT.reset(token)
                receipt, = self.remote.records
                raw = canonical(receipt).encode()
                self.assertEqual(len(raw), size)
                asset, = self.remote.body['cma_journal']
                self.assertEqual(asset['name'], 'cma-journal-' + hashlib.sha256(raw).hexdigest() + '.json')
                self.assertEqual(self.remote.assets[asset['name']], raw)
                warnings = [line for line in lines if line.startswith('journal-receipt-large ')]
                self.assertEqual(warnings, [] if size <= 6 * 1024 * 1024 else [
                    f'journal-receipt-large bytes={size} bound=8388608 largest_table=pipeline_state'])
                # open() downloads the unchanged base snapshot and replays the receipt.
                restored = self.open().db
                self.assertEqual(restored.execute(
                    "SELECT payload FROM pipeline_state WHERE key='boundary'").fetchone()[0].encode(),
                    payload.encode())
                cma_journal.restore(self.ledger, self.remote.body)
                self.assertEqual(restored.execute(
                    "SELECT payload FROM pipeline_state WHERE key='boundary'").fetchone()[0].encode(),
                    payload.encode())
                self.assertEqual(self.remote.full, 1)

    def test_one_byte_over_bound_uses_existing_full_snapshot_fallback(self):
        self.seed()
        payload = self.sized_payload(8 * 1024 * 1024 + 1)
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('boundary', payload))
        self.assertEqual(self.ledger._cma_journal.prepare(self.ledger, self.ledger.version(), None),
                         'oversized bytes=8388609')
        self.assertTrue(self.ledger.save(force=True))
        self.assertEqual(self.remote.full, 2)
        self.assertFalse(self.remote.records)
        self.assertEqual(self.remote.body['schema_version'], 1)
        self.assertEqual(self.open().db.execute(
            "SELECT payload FROM pipeline_state WHERE key='boundary'").fetchone()[0].encode(),
            payload.encode())

    def test_diagnostic_relay_rejects_content_and_does_not_change_receipt(self):
        line = 'journal-receipt-large bytes=6291457 bound=8388608 largest_table=pipeline_state'
        with patch.object(run_log, 'journal_diagnostic') as emit:
            for rejected in ('synthetic row content', line + ' payload=synthetic',
                             line.replace('pipeline_state', 'synthetic-content'),
                             line.replace('6291457', 'synthetic')):
                cma_journal.prepared_diagnostic(rejected)
            emit.assert_not_called()
            cma_journal.prepared_diagnostic(line)
            emit.assert_called_once_with(line)

    def batch_fixture(self, count, permanent=False):
        self.seed()
        for i in range(count):
            self.ledger.tasks.db.execute("INSERT OR REPLACE INTO pipeline_state VALUES('batch',?)", (str(i),))
            self.ledger.save(force=True)
        names = [a['name'] for a in self.remote.body['cma_journal']]
        self.assertEqual(len(names),count)
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for name in names:
            (root/name).write_bytes(self.remote.assets[name])
        gh = root/'gh'
        gh.write_text(f'#!{sys.executable}\n' + """
import sys
from pathlib import Path
root = Path(__file__).parent
dest = Path(sys.argv[sys.argv.index('--dir')+1])
assert sys.argv[1:3] == ['release','download']
names = [sys.argv[i+1] for i,arg in enumerate(sys.argv) if arg == '--pattern']
log = root/'calls'
first = not log.exists()
with log.open('a') as out:
    print(*names,file=out)
for name in names:
    if name == (root/'fail').read_text():
        if (root/'missing').exists():
            continue
        if first:
            (dest/name).write_bytes(b'partial')
            continue
    assert not (dest/name).exists()
    (dest/name).write_bytes((root/name).read_bytes())
sys.exit(int(first))
""")
        gh.chmod(0o700)
        (root/'fail').write_text(names[1])
        if permanent:
            (root/'missing').touch()
        self.enterContext(patch.dict(os.environ,PATH=str(root)))
        self.remote.download_chain = ControlReleases(self.remote.repo).download_chain
        return names,root/'calls'

    def test_long_chain_retries_only_partial_asset(self):
        names,log = self.batch_fixture(192)
        lines = []
        token = run_log.OUTPUT.set(lines.append)
        try:
            tasks = self.open()
        finally:
            run_log.OUTPUT.reset(token)
        self.assertEqual([row.split() for row in log.read_text().splitlines()],[names,[names[1]]])
        self.assertEqual(tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='batch'").fetchone()[0],'191')
        self.assertRegex(lines[0],r'^tick-phase journal-restore [0-9.]+s units=192$')

    def test_missing_batch_asset_fails_closed(self):
        names,log = self.batch_fixture(3,permanent=True)
        with self.assertRaises(subprocess.CalledProcessError):
            self.open()
        self.assertEqual([row.split() for row in log.read_text().splitlines()],[names,[names[1]],[names[1]]])
        self.assertEqual(self.remote.body['schema_version'],2)

    def test_final_cleanup_failure_leaves_snapshot_durable(self):
        self.seed()
        self.advance()
        chain = self.remote.body['cma_journal']
        original = self.remote.run
        def fail_first(*args):
            if args[:3] == ('api','-X','DELETE'):
                self.assertEqual(self.remote.body['schema_version'],1)
                if args[-1].endswith('/'+str(chain[0]['id'])):
                    raise RuntimeError('synthetic')
            return original(*args)
        with patch.object(self.remote,'run',side_effect=fail_first):
            self.assertTrue(self.ledger.save(final=True))
        self.assertIn(chain[0]['name'], self.remote.assets)
        self.assertNotIn(chain[1]['name'], self.remote.assets)
        self.assertEqual(self.open().get('job-0')['state'],'running')

    def test_failed_final_pointer_keeps_live_assets(self):
        self.seed()
        self.advance()
        self.remote.fail_pointer = True
        with self.assertRaises(TimeoutError):
            self.ledger.save(final=True)
        self.assertEqual(self.remote.body['schema_version'],2)
        self.assertFalse(self.remote.deleted)
        restored = self.open().get('job-0')
        self.assertEqual(restored['state'],'admitting')
        self.assertIn(restored['data']['command_key'],self.cma.commands)

    def test_absorption_cannot_delete_reused_name_or_retained_handle(self):
        self.seed()
        self.advance()
        first,second = self.remote.body['cma_journal']
        self.remote.ids[first['name']] = 999
        self.ledger.run_history = [dict(name='state-old.sqlite3',cma_journal=[second])]
        self.assertTrue(self.ledger.save(final=True))
        self.assertIn(first['name'],self.remote.assets)
        self.assertIn(second['name'],self.remote.assets)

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
        self.ledger.save(force=True, final=True)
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

    def test_debounce_extends_chain_and_prune_requires_oldest_coverage(self):
        self.seed()
        self.advance()
        assets = [{**a, 'id':str(a['id'])} for a in self.remote.body['cma_journal']]
        self.assertFalse(self.ledger.save())
        self.now += 46
        self.assertTrue(self.ledger.save())
        self.assertEqual(self.remote.records[-1]['kind'],'generic')
        self.assertNotIn('intent', self.remote.records[-1])
        rows = self.ledger.tasks.all()
        tasks = self.open()
        self.assertEqual(tasks.all(), rows)
        cma_journal.restore(self.ledger, self.remote.body)
        self.assertEqual(tasks.all(), rows)
        self.assertEqual(len(self.ledger.ingestion_receipts()), len(assets)+1)
        self.ledger.save(final=True)
        self.assertNotIn('cma_journal',self.remote.body)
        receipts = self.ledger.ingestion_receipts()
        self.assertEqual(send_native('prune',assets=assets,covered=receipts,retained={}), [])
        self.assertEqual(send_native('prune',assets=assets,covered=receipts,retained=receipts), assets)

    def test_tick_only_final_uploads_snapshot(self):
        self.seed()
        tasks = self.open()
        self.remote.full = 0
        tick = Tick(clock=lambda:self.now)
        tick.bind(self.ledger)
        for n in range(5):
            self.now += 45
            tasks.db.execute("INSERT OR REPLACE INTO pipeline_state VALUES('progress',?)", (str(n),))
            self.assertTrue(self.ledger.save())
            for m in range(3):
                tasks.db.execute("INSERT OR REPLACE INTO pipeline_state VALUES('intent',?)", (str(m),))
                self.assertFalse(self.ledger.save())
                self.assertTrue(self.ledger.save(force=True))
                self.assertFalse(self.ledger.save(force=True))
        self.assertEqual(self.remote.full, 0)
        self.assertEqual(len(self.remote.records), 20)
        self.assertEqual(self.remote.body['schema_version'], 2)
        tick.finish()
        lines = []
        token = run_log.OUTPUT.set(lines.append)
        try:
            self.assertTrue(self.ledger.save(final=True))
        finally:
            run_log.OUTPUT.reset(token)
        self.assertIn('journal-assets created=20 deleted=20 remaining=0',lines)
        self.assertFalse(any(n.startswith('cma-journal-') for n in self.remote.assets))
        self.assertEqual(tick.timings, {'snapshot-journal':(0,20), 'snapshot-full':(0,1)})
        self.assertEqual(self.remote.full, 1)
        self.assertEqual(self.remote.body['schema_version'], 1)
        self.assertNotIn('cma_journal', self.remote.body)

    def test_save_only_tick_compacts_restored_journal_before_status(self):
        self.seed()
        self.open()
        self.ledger.tasks.add(request('invented-journal-progress', 'invented-owner'))
        self.ledger.save(force=True)
        self.assertIn('cma_journal', self.remote.body)
        self.remote.full = 0
        with patch.dict(os.environ, {'OUTREACH_COORDINATOR_JOB_STARTED_AT': '1000'}), \
                patch('managed.tick.time.time', return_value=1710):
            tick = Tick(clock=lambda: self.now)
        self.open()
        self.now += 11

        def status(*args):
            self.assertEqual(self.remote.full, 1)
            self.assertNotIn('cma_journal', self.remote.body)
            return {}

        with patch.object(control, '_work_phases') as phases, \
                patch.object(control, 'status_summary', side_effect=status) as summary:
            control._tick_result(self.ledger, self.cfg, self.ledger.folder, tick)
        phases.assert_not_called()
        summary.assert_called_once()
        self.assertEqual(self.open().get('invented-journal-progress')['state'], 'queued')

    def test_chain_full_resets_and_resumes(self):
        self.seed()
        for i in range(194):
            self.ledger.tasks.db.execute("INSERT OR REPLACE INTO pipeline_state VALUES('k',?)", (str(i),))
            self.ledger.save(force=True)
            if i == 191:
                self.assertEqual(len(self.remote.body['cma_journal']), 192)
            if i == 192:
                self.assertEqual(self.remote.body['schema_version'], 1)
        self.assertEqual(self.remote.full, 2)
        self.assertEqual(len(self.remote.body['cma_journal']), 1)
        self.assertEqual(self.open().db.execute("SELECT payload FROM pipeline_state WHERE key='k'").fetchone()[0], '193')

    def test_schema_untracked_and_oversized_writes_force_full(self):
        lines = []
        self.addCleanup(run_log.OUTPUT.reset, run_log.OUTPUT.set(lines.append))
        self.seed()
        db = self.ledger.tasks.db
        for sql in ("CREATE TABLE extra(value)", "INSERT INTO extra VALUES(1)",
                    "INSERT INTO pipeline_state VALUES('big',hex(zeroblob(4194304)))"):
            db.execute(sql)
            self.assertTrue(self.ledger.save(force=True))
            self.assertEqual(self.remote.body['schema_version'], 1)
        self.assertEqual(self.remote.full, 4)
        self.assertFalse(self.remote.records)
        self.assertEqual([line.split()[1] for line in lines if line.startswith('snapshot-full-reason ')],
                         ['missing-base','schema-change','untracked-table:extra','oversized'])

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

    def test_full_save_rejects_write_after_backup(self):
        self.seed()
        tasks = self.ledger.tasks
        saved = self.ledger.saved_version
        snapshot = tasks.snapshot
        def late_write(path):
            snapshot(path)
            tasks.db.execute("INSERT INTO control_events VALUES('late','{}')")
        tasks.db.execute("INSERT INTO control_events VALUES('early','{}')")
        with patch.object(tasks, 'snapshot', side_effect=late_write):
            with self.assertRaisesRegex(GateError, 'Ledger changed during publication'):
                self.ledger.save(final=True)
        self.assertEqual(self.ledger.saved_version, saved)
        self.assertEqual(tasks.db.execute('SELECT count(*) FROM temp.cma_changes').fetchone()[0], 2)
        self.assertTrue(self.ledger.save(force=True))
        self.assertEqual([r[0] for r in self.open().db.execute('SELECT id FROM control_events ORDER BY id')],
                         ['early','late'])

    def test_unknown_column_stays_untracked_after_schema_snapshot(self):
        self.seed()
        lines = []
        self.addCleanup(run_log.OUTPUT.reset, run_log.OUTPUT.set(lines.append))
        db = self.ledger.tasks.db
        db.execute('ALTER TABLE control_events ADD COLUMN extra TEXT')
        self.ledger.save(force=True)
        db.execute("INSERT INTO control_events VALUES('event','{}','extra')")
        self.ledger.save(force=True)
        self.assertEqual(self.remote.full, 3)
        self.assertFalse(self.remote.records)
        self.assertIn('snapshot-full-reason untracked-table:control_events write', lines)
        lines.clear()
        db = self.open().db
        self.assertEqual(db.execute('SELECT extra FROM control_events').fetchone()[0], 'extra')
        diagnostic = 'journal-untracked-table control_events incompatible-columns'
        self.assertIn(diagnostic, lines)
        db.execute('CREATE TABLE extra(value)')
        self.ledger.save(force=True)
        db.execute("UPDATE control_events SET extra='changed'")
        self.ledger.save(force=True)
        self.assertEqual(lines.count(diagnostic), 1)
        self.assertIn('snapshot-full-reason untracked-table:control_events write', lines)

    def test_unserializable_rows_only_force_snapshot_for_affected_interval(self):
        self.seed()
        lines = []
        self.addCleanup(run_log.OUTPUT.reset, run_log.OUTPUT.set(lines.append))
        db = self.ledger.tasks.db
        db.execute("INSERT INTO control_events VALUES('blob',?)", (b'\x00\xff',))
        self.ledger.save(force=True)
        db.execute("UPDATE tasks SET updated=?", (float('inf'),))
        cma_journal.checkpoint(self.ledger, 'history-retire', 'synthetic', self.ledger.tasks.get('job-0'))
        self.assertEqual([line for line in lines if line.startswith('snapshot-full-reason ')],
                         ['snapshot-full-reason unserializable control_events',
                          'snapshot-full-reason unserializable tasks'])
        self.assertEqual(self.remote.full, 3)
        self.assertFalse(self.remote.records)
        db.execute("INSERT INTO control_events VALUES('next','{}')")
        self.ledger.save(force=True)
        self.assertEqual(len(self.remote.records), 1)
        restored = self.open().db
        self.assertEqual(dict(restored.execute('SELECT * FROM control_events')),
                         {'blob':b'\x00\xff', 'next':'{}'})
        self.assertEqual(restored.execute('SELECT updated FROM tasks').fetchone()[0], float('inf'))

    def test_repeated_task_edits_keep_first_guard_and_last_image(self):
        self.seed()
        db = self.ledger.tasks.db
        db.execute("UPDATE tasks SET revision=2,data=hex(zeroblob(4194304))")
        db.execute("UPDATE tasks SET revision=3,data='{}'")
        self.ledger.save(force=True)
        self.assertEqual(self.remote.full, 1)
        change, = self.remote.records[0]['rows']
        self.assertEqual(change['old'][1], 1)
        self.assertEqual(self.open().get('job-0')['revision'], 3)

    def test_migration_rollback_and_other_connection_require_snapshot(self):
        self.seed()
        lines = []
        self.addCleanup(run_log.OUTPUT.reset, run_log.OUTPUT.set(lines.append))
        tasks = self.ledger.tasks
        tasks.db.execute("INSERT INTO task_migrations VALUES('synthetic','done')")
        self.ledger.save(force=True)
        with self.assertRaises(Death), tasks.tx():
            tasks.db.execute("INSERT INTO control_events VALUES('rollback','{}')")
            raise Death()
        self.ledger.save(force=True)
        other = sqlite3.connect(tasks.path, isolation_level=None)
        self.addCleanup(other.close)
        other.execute("INSERT INTO control_events VALUES('outside','{}')")
        tasks.db.execute("INSERT INTO control_events VALUES('inside','{}')")
        self.ledger.save(force=True)
        self.assertEqual([line.split()[1] for line in lines if line.startswith('snapshot-full-reason ')],
                         ['migration','untracked-write','external-write'])
        self.assertFalse(self.remote.records)
        # The rolled-back database matches the current snapshot byte-for-byte.
        self.assertEqual(self.remote.full, 3)

    def test_ingest_and_queue_tick_replays_exactly_before_single_final_snapshot(self):
        def queue(tasks):
            return Queue(tasks.path, {'reply':'a'*64}, connection=tasks.db)
        queue(self.ledger.tasks).close()  # Include the Queue schema in the restored base.
        self.seed()
        tasks = self.open()
        tick = Tick(clock=lambda:self.now)
        tick.bind(self.ledger)
        self.remote.full = 0
        row = tasks.update('job-0', 1, 'failed', {'error_class':'request-too-large'})
        envelope = {'task_id':row['id'], 'request_hash':row['request_hash']}
        self.remote.assets['prompt-requeue-test.json'] = canonical(envelope).encode()
        self.remote.assets['request-test.json'] = canonical(request('new-job','new-owner')).encode()
        self.assertEqual(self.ledger.ingest(), [])
        self.assertEqual(tasks.get('job-0')['state'], 'queued')
        self.assertEqual(tasks.get('new-job')['state'], 'queued')
        db = tasks.db
        db.execute("INSERT INTO pipeline_sources VALUES('result','source','{}',0,NULL)")
        self.ledger.save(force=True)
        db.execute("UPDATE pipeline_sources SET task_id='job-0',baseline=1")
        del self.remote.assets['prompt-requeue-test.json']
        self.assertEqual(self.ledger.ingest(), [])
        q = queue(tasks)
        q.db.executescript("""
            INSERT INTO items VALUES('item','drafted',1,'reply','');
            INSERT INTO versions VALUES('item',1,'hash','workflow','{}');
            INSERT INTO research VALUES('item',1,'{}');
            INSERT INTO reviews VALUES('item',1,'{}');
            INSERT INTO policies VALUES('reply',1,'{}');
            INSERT INTO attempts VALUES('item','key','transport','sending',1,1,'{}','','');
            INSERT INTO reservations VALUES('token','item');
            INSERT INTO events(at,item,action,data) VALUES(123.45678901234567,'item','send-intent','{}');
        """)
        self.ledger.save(force=True)
        q.db.executescript("""
            UPDATE attempts SET calls=2;
            UPDATE items SET state='sending';
            INSERT OR REPLACE INTO policies VALUES('reply',2,'{}');
            DELETE FROM reservations;
            DELETE FROM research;
            INSERT INTO versions VALUES('item',2,'other','workflow','{}');
            INSERT INTO reviews VALUES('item',2,'{}');
            UPDATE reviews SET envelope='changed' WHERE version=2;
        """)
        q.close()
        self.ledger.save(force=True)
        self.assertEqual(self.remote.full, 0)
        self.assertEqual(len(self.remote.records), 5)
        self.assertTrue(any(r['table']=='input_asset_receipts' and r['new'] is None
                            for entry in self.remote.records for r in entry['rows']))

        def snapshot(db):
            return {name:[tuple(row) for row in db.execute(f'SELECT rowid,* FROM {name} ORDER BY rowid')]
                    for name, in db.execute("SELECT name FROM main.sqlite_schema WHERE type='table'")}
        expected = snapshot(db)
        writer = self.ledger
        restored = self.open()
        self.assertEqual(snapshot(restored.db), expected)
        cma_journal.restore(self.ledger, self.remote.body)
        self.assertEqual(snapshot(restored.db), expected)
        tick.finish()
        writer.save(final=True)
        self.assertEqual(self.remote.full, 1)
        self.assertEqual(snapshot(self.open().db), expected)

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
