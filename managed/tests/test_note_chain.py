"""Synthetic exact-byte direct collection through the actual native bridge."""
import base64
import copy
import json
import subprocess
from pathlib import Path
from unittest.mock import patch
import unittest

from managed import control, location, note_chain as n
from managed.queue import digest, GateError
import test_publication as f


class NoteChainTests(unittest.TestCase):
    setUp = f.PublicationTests.setUp
    artifact = f.PublicationTests.artifact
    prepared = f.PublicationTests.prepared
    write_decisions = f.PublicationTests.write_decisions
    review_artifacts = f.PublicationTests.review_artifacts

    def setup_chain(self, name='note-1', metadata=None, **kwargs):
        if '/blob/' not in self.metadata['evidence_url']:
            self.metadata['evidence_url'] = 'https://github.com/example/proof/blob/' + 'ab' * 20 + '/Note.lean'
        self.config['note_chain'] = {'enabled': True, 'mathesis': True, 'firstcontact': False}
        self.config['identity'] = location.example_config()['identity']
        for name_, value in [('results', {'results': []}), ('contacts', {'contacts': []}),
                             ('threads', {'lines': []}), ('refusals', {'refusals': []})]:
            (self.root / 'tables' / (name_ + '.json')).write_text(json.dumps(value))
        self.ledger.connector_errors = []
        return self.prepared(name, kind='shortnote', handoff=False, metadata=metadata, **kwargs)

    def run_chain(self):
        n.advance(self.ledger, self.config, self.root, self.folder, self.client, 'secret')

    def claim(self, task='note-1'):
        return self.ledger.tasks.get(task)['data'].get('note_chain', {})

    def request(self, row, validated=False):
        state = n.snapshot(self.ledger, self.config, self.root)
        resources = {digest(a): base64.b64encode(self.remote.files[a['release_tag'], a['name']]).decode()
                     for a in row['data']['result']['artifacts']}
        request = dict(schema=n.SCHEMA, task_id=row['id'], snapshot=state,
                       resources=resources, observation={}, secret='secret')
        if validated:
            response = n.native(request)
            self.assertEqual(response['effect']['kind'], 'validate-package', response)
            request['observation']['validated_package'] = digest(response['effect']['payload'])
        return request

    def resign(self, row, change):
        data = copy.deepcopy(row['data'])
        change(data)
        data['review']['binding']['result_hash'] = digest(data['result'])
        data['review'].pop('signature')
        data['review'] = control.sign_review(data['review'], 'secret')
        return self.ledger.tasks.update(row['id'], row['revision'], row['state'], data)

    def test_exact_delivery_and_repeated_ticks(self):
        revision = 'ab' * 20
        self.metadata['evidence_url'] = f'https://github.com/example/proof/blob/{revision}/Note.lean#L4'
        row = self.setup_chain()
        before = {a['role']: self.remote.files[a['release_tag'], a['name']]
                  for a in row['data']['result']['artifacts']}
        def persisted():
            self.assertEqual(self.ledger.saved_version, self.ledger.version())
            self.assertEqual(self.claim()['phase'], 'reserved')
            self.assertTrue(self.ledger.tasks.db.execute("SELECT 1 FROM pipeline_state WHERE key LIKE 'mathesis-collection:%'").fetchone())
        self.client.before_post = persisted
        self.run_chain()
        self.assertEqual(self.claim().get('phase'), 'delivered', self.ledger.connector_errors)
        metadata, files, _ = self.client.versions['alpha', 1]
        self.assertEqual(files, {'pdf': before['note-pdf'], 'source': before['source-archive']})
        self.assertEqual(metadata['paper']['lean']['revision'], revision)
        self.assertEqual(metadata['review']['record']['signed_pass'], row['data']['review'])
        self.assertEqual(metadata['review']['record']['prior_work_check']['verdict'], 'first-known')
        self.assertEqual(len(self.ledger.tasks.all()), 1)
        self.run_chain()
        self.assertEqual(self.client.posts, 1)

    def test_lost_post_and_readback_replay_original_selection(self):
        self.setup_chain()
        self.client.lose_response = True
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'reserved', self.ledger.connector_errors)
        original = copy.deepcopy(self.ledger.tasks.get('note-1')['data']['mathesis_delivery']['envelope'])
        self.client.lose_response = False
        self.client.fail_status = True
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'readback', self.ledger.connector_errors)
        self.assertEqual(self.client.posts, 2)
        self.client.fail_status = False
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered', self.ledger.connector_errors)
        self.assertEqual(self.client.posts, 2)
        self.assertEqual(self.ledger.tasks.get('note-1')['data']['mathesis_delivery']['envelope'], original)
        self.assertEqual(len(self.client.versions), 1)

    def test_bad_public_bytes_retain_receipt_without_another_post(self):
        self.setup_chain(); self.client.corrupt = 'source'; self.run_chain()
        self.assertEqual(self.claim()['phase'], 'readback')
        self.assertIn('Public bytes differ', self.ledger.connector_errors[-1]['reason'])
        self.client.corrupt = None; self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered')
        self.assertEqual(self.client.posts, 1)

    def test_conflict_is_durable_and_never_reposted(self):
        from urllib.error import HTTPError
        self.setup_chain()
        with patch.object(self.client, 'deliver_pre_reviewed', side_effect=HTTPError('fixture', 409, 'conflict', {}, None)) as post:
            self.run_chain(); self.run_chain()
            self.assertEqual(post.call_count, 1)
        self.assertEqual(self.claim()['phase'], 'conflict')

    def test_failed_save_prevents_post(self):
        self.setup_chain()
        with patch.object(self.ledger, 'save', side_effect=TimeoutError('save failed')):
            self.run_chain()
        self.assertEqual(self.client.posts, 0)
        self.run_chain()
        # The next invocation cannot acknowledge the unsaved reservation. It
        # remains safe until the coordinator completes its normal final-save.
        self.assertEqual(self.client.posts, 0)
        self.ledger.save(force=True); self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered', self.ledger.connector_errors)

    def test_switches_off_do_not_call_native_or_touch_ledger(self):
        self.setup_chain()
        for switches in ({}, {'enabled': False, 'mathesis': True}, {'enabled': True, 'mathesis': False}):
            self.config['note_chain'] = switches
            before = self.ledger.tasks.db.iterdump()
            before = '\n'.join(before)
            with patch.object(n, 'native', side_effect=AssertionError('disabled')):
                self.run_chain()
            self.assertEqual('\n'.join(self.ledger.tasks.db.iterdump()), before)
        self.assertEqual(self.client.posts, 0)

    def test_each_gate_holds_before_claim(self):
        row = self.setup_chain()
        base = self.request(row, validated=True)
        cases = []
        def changed(name, modify):
            request = copy.deepcopy(base); modify(request); cases.append((name, request))
        changed('binding', lambda r: r['snapshot']['rows'][0]['data']['review']['binding'].update(workflow_hash='0'*64))
        changed('signature', lambda r: r['snapshot']['rows'][0]['data']['review'].update(signature='0'*64))
        changed('draft', lambda r: r['snapshot']['rows'][0]['request']['inputs'].update(note_round='draft'))
        changed('archive-only', lambda r: r['snapshot']['rows'][0]['data'].update(hold_kind='archive-only'))
        changed('mode', lambda r: r['snapshot']['config']['mathesis'].update(mode='prepare'))
        changed('paused', lambda r: r['snapshot']['config'].update(paused=True))
        changed('authorship', lambda r: r['snapshot']['tables']['decisions']['short_note_publication'].update(independent_authors=['Other Author']))
        changed('consent', lambda r: r['snapshot']['tables']['decisions']['short_note_publication'].update(processing_consent=False))
        changed('standing', lambda r: r['snapshot']['tables']['decisions']['short_note_publication'].update(enabled=False))
        changed('family-hold', lambda r: r['snapshot']['tables']['decisions']['holds'].append({'problem_ids':['problem-alpha'],'decision':'HOLD'}))
        for name, request in cases:
            with self.subTest(name=name):
                response = n.native(request)
                self.assertFalse(response['edits'], response)
                self.assertIsNone(response['effect'], response)
                self.assertTrue(response['reason'])
        for key, value in [('value_assessment', {'verdict':'trivial','reasons':'No added result'}), ('formalization_gaps',None)]:
            current = self.ledger.tasks.get(row['id'])
            row = self.resign(current, lambda d: d['result'].update({key: value}))
            response = n.native(self.request(row))
            self.assertIsNone(response['effect'], response)
            self.assertFalse(response['edits'])

    def test_prior_work_missing_or_unclear_never_claimed(self):
        self.setup_chain(prior_text=None); self.run_chain()
        self.assertFalse(self.claim()); self.assertEqual(self.client.posts, 0)
        self.assertIn('prior-work evidence required', self.ledger.connector_errors[-1]['reason'])

    def test_unpinned_lean_reference_is_held(self):
        metadata = {**self.metadata, 'evidence_url': 'https://github.com/example/proof/blob/main/Note.lean'}
        self.setup_chain(metadata=metadata); self.run_chain()
        self.assertFalse(self.claim()); self.assertEqual(self.client.posts, 0)
        self.assertIn('pinned public GitHub source', self.ledger.connector_errors[-1]['reason'])

    def test_tampered_bytes_never_claimed(self):
        row = self.setup_chain()
        a = row['data']['result']['artifacts'][0]
        self.remote.files[a['release_tag'],a['name']] += b'changed'
        self.run_chain()
        self.assertFalse(self.claim()); self.assertEqual(self.client.posts, 0)

    def test_stale_snapshot_rolls_back_all_edits(self):
        row = self.setup_chain(); request = self.request(row, validated=True)
        result = n.native(request)
        self.assertEqual(result['reason'], 'reserved', result)
        self.ledger.tasks.update(row['id'],row['revision'],row['state'],{**row['data'],'changed':True})
        with self.assertRaises(GateError): n.apply(self.ledger,self.config,self.root,request,result)
        self.assertFalse(self.claim())
        self.assertFalse(self.ledger.tasks.db.execute("SELECT 1 FROM pipeline_state WHERE key LIKE 'mathesis-collection:%'").fetchone())

    def test_legacy_queued_superseded_uncertain_keeps_handles(self):
        row = self.setup_chain()
        request = f.request('legacy',kind='mathesis')
        request['inputs']['note_sources'] = [{'task_id':row['id'],'result_hash':digest(row['data']['result'])}]
        child = self.ledger.tasks.add(request)
        uncertain = self.ledger.tasks.update(child['id'], child['revision'], 'queued', {'create_key':'original-key'})
        self.run_chain(); self.assertFalse(self.claim()); self.assertEqual(self.client.posts,0)
        child = self.ledger.tasks.update(uncertain['id'],uncertain['revision'],'queued',{})
        self.run_chain()
        self.assertEqual(self.claim()['phase'],'delivered', self.ledger.connector_errors)
        self.assertEqual(self.ledger.tasks.get(child['id'])['state'],'superseded')

    def test_actual_collected_predecessor_and_pending_finish_first(self):
        self.setup_chain(); self.client.fail_status=True; self.run_chain()
        metadata={**self.metadata,'revision':3}
        self.setup_chain('note-3',metadata=metadata)
        self.run_chain()
        self.assertFalse(self.claim('note-3')); self.assertEqual(self.client.posts,1)
        self.client.fail_status=False; self.run_chain()
        self.assertEqual(self.claim('note-3')['phase'],'delivered',self.ledger.connector_errors)
        self.assertEqual(self.client.versions['alpha',3][0]['previous_version'],1)

    def test_historical_same_work_version_never_redelivered(self):
        self.setup_chain(); self.run_chain(); self.setup_chain('note-copy'); self.run_chain()
        self.assertFalse(self.claim('note-copy')); self.assertEqual(self.client.posts,1)

    def test_source_zip_privacy_validator_holds_exact_reviewed_bytes(self):
        import io, zipfile
        row = self.setup_chain()
        with io.BytesIO() as output:
            with zipfile.ZipFile(output, 'w') as archive:
                archive.writestr('mail/internal.txt', 'synthetic private content')
            raw = output.getvalue()
        source = next(a for a in row['data']['result']['artifacts'] if a['role'] == 'source-archive')
        replacement = self.artifact(row, source['name'], raw, 'source-archive')
        manifest = next(a for a in row['data']['result']['artifacts'] if a['name'] == 'note-v1.json')
        value = json.loads(self.remote.files[manifest['release_tag'], manifest['name']])
        value['files'][source['name']] = replacement['sha256']
        changed_manifest = self.artifact(row, manifest['name'], json.dumps(value).encode(), manifest['role'])
        artifacts = [replacement if a == source else changed_manifest if a == manifest else a
                     for a in row['data']['result']['artifacts']]
        self.resign(row, lambda data: data['result'].update(artifacts=artifacts))
        self.run_chain()
        self.assertFalse(self.claim()); self.assertEqual(self.client.posts, 0)
        self.assertEqual(self.ledger.connector_errors[-1]['error'], 'ValueError')

    def test_chain_and_zenodo_progress_independently(self):
        self.setup_chain(); self.run_chain()
        from managed import publication
        note = self.ledger.tasks.get('note-1')
        child = f.request('late-child', kind='mathesis')
        child['inputs']['note_sources'] = [{'task_id': note['id'], 'result_hash': digest(note['data']['result'])}]
        self.ledger.tasks.add(child)
        before = copy.deepcopy(self.ledger.tasks.get('note-1')['data']['mathesis_delivery'])
        publication.advance(self.ledger, self.config, self.root, self.folder, self.gh, 'secret')
        row = self.ledger.tasks.get('note-1')
        self.assertEqual(row['data']['publication_loop']['phase'], 'queued')
        self.assertEqual(row['data']['mathesis_delivery'], before)
        self.assertEqual(self.client.posts, 1)

    def test_config_validation_at_load(self):
        path=self.root/'config.json'
        for bad in (None, [], False, {'enabled':1}, {'mathesis':'yes'}, {'firstcontact':None}):
            path.write_text(json.dumps({'note_chain':bad}))
            with self.subTest(bad=bad), self.assertRaises(ValueError): location.load_config(self.root)
        for value in ({}, {'note_chain':{}}, {'note_chain':{'enabled':False,'mathesis':False,'firstcontact':False}}):
            path.write_text(json.dumps(value)); self.assertEqual(location.load_config(self.root),value)

    def test_invalid_native_output_and_unknown_effect_fail_closed(self):
        self.setup_chain()
        with patch.object(n.subprocess, 'run', return_value=subprocess.CompletedProcess([],0,stdout='[]')):
            self.run_chain()
        self.assertEqual(self.client.posts,0); self.assertFalse(self.claim())
        with self.assertRaises(ValueError): n.execute({'kind':'unknown','payload':{}}, self.ledger,{}, {},self.folder,self.client)


def setUpModule():
    from unittest import addModuleCleanup
    mocked = patch('managed.location.settings', side_effect=lambda key: location.example_config()[key])
    mocked.start(); addModuleCleanup(mocked.stop)

