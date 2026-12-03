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
        self.gh.register_note(metadata or self.metadata)
        (self.root / 'tables/publications.json').write_text(json.dumps(self.gh.catalog))
        row = self.prepared(name, kind='shortnote', handoff=False, metadata=metadata, **kwargs)
        from managed.publication import notes
        notes.w.stage(self.root / name / 'prepared', self.gh)
        return row

    def run_chain(self):
        n.advance(self.ledger, self.config, self.root, self.folder, self.client, 'secret', self.gh)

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
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['mathesis_delivery']['public_link']['phase'], 'queued')
        self.run_chain()
        self.assertEqual(self.client.posts, 1)

    def test_lost_post_and_readback_replay_original_selection(self):
        self.setup_chain()
        self.client.lose_response = True
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'reserved', self.ledger.connector_errors)
        original = copy.deepcopy(self.ledger.tasks.get('note-1')['data']['mathesis_delivery']['envelope'])
        self.client.lose_response = False
        # Restore a new process, then mutate the ledger before retrying. Neither
        # the previous process's acknowledgement nor a final-save is available.
        self.ledger.tasks.close()
        self.folder = self.root / 'restored'; self.folder.mkdir()
        self.ledger = control.Ledger(self.remote, self.folder)
        self.ledger.connector_errors = []
        self.ledger.tasks.add(f.request('unrelated-unsaved', kind='daily'))
        self.assertIsNone(self.ledger.saved_version)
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
        delivery = self.ledger.tasks.get('note-1')['data']['mathesis_delivery']
        self.assertEqual(delivery['public_link']['phase'], 'queued')
        link = json.loads(self.gh.releases['short-note-alpha'][delivery['public_link']['request']])
        self.assertEqual(link['action'], 'link-mathesis')
        self.assertEqual(link['receipt'], delivery['receipt'])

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
        self.assertEqual(self.ledger.connector_errors, [])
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
        self.assertIn('privacy validation', self.ledger.connector_errors[-1]['reason'])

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
        for value in ({}, {'note_chain':{}}, {'note_chain':{'enabled':True,'mathesis':'shadow'}}, {'note_chain':{'enabled':False,'mathesis':False,'firstcontact':False}}):
            path.write_text(json.dumps(value)); self.assertEqual(location.load_config(self.root),value)

    def reserve(self, row):
        request = self.request(row, validated=True)
        response = n.native(request)
        self.assertEqual(response['reason'], 'reserved', response)
        n.apply(self.ledger, self.config, self.root, request, response)
        return self.ledger.tasks.get(row['id'])

    def test_late_legacy_child_is_superseded_before_replay_and_after_delivery(self):
        row = self.reserve(self.setup_chain())
        for name in ('after-claim', 'after-delivery'):
            value = f.request(name, kind='mathesis')
            value['inputs']['note_sources'] = [{'task_id': row['id'], 'result_hash': digest(row['data']['result'])}]
            child = self.ledger.tasks.add(value)
            from managed import note_closure
            with self.assertRaisesRegex(GateError, 'Direct note chain owns'):
                note_closure.source_gate(value, self.ledger.tasks)
            self.run_chain()
            self.assertEqual(self.ledger.tasks.get(child['id'])['state'], 'superseded')
            self.assertEqual(self.claim()['phase'], 'delivered', self.ledger.connector_errors)
        self.assertEqual(self.client.posts, 1)

    def test_sent_revision_after_claim_blocks_every_post_attempt(self):
        row = self.reserve(self.setup_chain())
        reply = self.ledger.tasks.add(f.request('sent-revision', kind='reply'))
        packet = {'problem_ids': ['problem-alpha'], 'attachments': [
            {'name': 'note.pdf', 'content_b64': base64.b64encode(b'%PDF-sent-new-result').decode()}]}
        self.ledger.tasks.update(reply['id'], reply['revision'], 'verified', {
            'packet_override': packet, 'sent_receipt': {'remote_id': 'synthetic-sent',
            'evidence_ref': 'test:sent', 'content_hash': digest(packet), 'at': '2026-12-03T00:00:00Z'}})
        self.run_chain(); self.run_chain()
        self.assertEqual(self.client.posts, 0)
        self.assertEqual(self.claim()['phase'], 'reserved')
        self.assertTrue(any('sent revision' in e.get('reason', '').lower() or 'sent note revision' in e.get('reason', '').lower()
                            for e in self.ledger.connector_errors),
                        self.ledger.connector_errors)
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['mathesis_delivery']['phase'], 'pending')

    def test_changed_claim_has_one_durable_reason_and_releases_current_version(self):
        row = self.reserve(self.setup_chain())
        row = self.resign(row, lambda d: d['result'].update(report='Changed scientific result'))
        self.assertFalse(n.owns(row))
        self.run_chain()
        held = self.ledger.tasks.get(row['id'])
        self.assertIn('normal path', held['data']['note_chain']['hold_reason'])
        self.ledger.connector_errors.clear()
        self.run_chain()
        self.assertEqual(self.ledger.tasks.get(row['id']), held)
        self.assertEqual(self.ledger.connector_errors, [])
        self.assertEqual(self.client.posts, 0)
        child = f.request('current-normal-path', kind='mathesis')
        child['inputs']['note_sources'] = [{'task_id': row['id'], 'result_hash': digest(row['data']['result'])}]
        from managed import note_closure
        note_closure.source_gate(child, self.ledger.tasks)

    def test_multiple_rows_use_scoped_snapshots_and_skip_inert_rows_without_noise(self):
        first = self.setup_chain()
        second = self.setup_chain('note-beta', metadata={**self.metadata, 'id': 'beta', 'problem_ids': ['problem-beta']})
        for index in range(30):
            self.ledger.tasks.add(f.request('queued-' + str(index), kind='shortnote'))
            self.ledger.tasks.add(f.request('mail-' + str(index), kind='reply'))
        seen = []
        native = n.native
        def inspect(request):
            seen.append([r['id'] for r in request['snapshot']['rows']])
            self.assertNotIn('threads', request['snapshot']['tables'])
            return native(request)
        with patch.object(n, 'native', side_effect=inspect), patch.object(n, 'call_native', wraps=n.call_native) as calls:
            self.run_chain()
            self.assertEqual(sum(len(c.args) > 1 and c.args[1] == '--plan' for c in calls.call_args_list), 1)
        self.assertTrue(all(len(ids) <= 2 for ids in seen), seen)
        self.assertEqual(self.client.posts, 2)
        self.assertEqual(self.claim(first['id'])['phase'], 'delivered')
        self.assertEqual(self.claim(second['id'])['phase'], 'delivered')
        self.assertEqual(self.ledger.connector_errors, [])
        with patch.object(n, 'native', side_effect=AssertionError('inert row')):
            self.run_chain()
        self.assertEqual(self.ledger.connector_errors, [])

    def metadata_family_gate(self, joint=False):
        row = self.setup_chain()
        request = copy.deepcopy(row['request'])
        request['id'] = 'metadata-family'
        request['inputs']['result_id'] = 'problem-alpha'
        family = self.ledger.tasks.add(request)
        data = copy.deepcopy(row['data'])
        if joint:
            data['joint_work'] = True
        else:
            data['review']['verdict'] = 'HOLD'
        self.ledger.tasks.update(family['id'], family['revision'], 'held', data)
        self.assertEqual(row['request']['inputs'], {})
        self.assertIsNone(self.ledger.tasks.db.execute(
            "SELECT payload FROM pipeline_state WHERE key=?", ('note-coverage:' + row['id'],)).fetchone())
        return row

    def assert_metadata_family_held(self, joint=False):
        row = self.metadata_family_gate(joint)
        reason = 'joint work needs its own publication decision' if joint else 'task or source note is held'
        self.assertEqual(n.native(self.request(row))['reason'], reason)
        self.run_chain()
        self.assertFalse(self.claim())
        self.assertEqual(self.client.posts, 0)
        self.assertFalse(self.ledger.tasks.db.execute(
            "SELECT 1 FROM pipeline_state WHERE key LIKE 'mathesis-collection:%'").fetchone())
        self.assertEqual(self.ledger.connector_errors[-1]['reason'], reason)

    def test_metadata_only_held_family_is_rescoped_before_claim(self):
        self.assert_metadata_family_held()

    def test_metadata_only_joint_family_is_rescoped_before_claim(self):
        self.assert_metadata_family_held(joint=True)

    def test_failed_metadata_rescope_never_claims_or_posts(self):
        self.metadata_family_gate()
        native = n.call_native
        def fail(request, *args):
            if args == ('--rescope',):
                raise TimeoutError('Synthetic unavailable scope')
            return native(request, *args)
        with patch.object(n, 'call_native', side_effect=fail):
            self.run_chain()
        self.assertFalse(self.claim())
        self.assertEqual(self.client.posts, 0)
        self.assertEqual(self.ledger.connector_errors[-1]['error'], 'TimeoutError')

    def test_same_tick_versions_wait_for_the_actual_predecessor(self):
        self.setup_chain()
        self.setup_chain('note-3', metadata={**self.metadata, 'revision': 3})
        self.run_chain()
        self.assertEqual(self.client.posts, 2, self.ledger.connector_errors)
        self.assertEqual(self.client.versions['alpha', 3][0]['previous_version'], 1)

    def test_cutover_waits_for_legacy_packaging_before_it_has_a_selection(self):
        old = self.setup_chain()
        self.ledger.tasks.update(old['id'], old['revision'], old['state'], {
            **old['data'], 'publication_loop': {'note_id': 'alpha', 'problem_ids': ['problem-alpha']}})
        value = f.request('legacy-previous-version', kind='mathesis')
        value['inputs']['note_sources'] = [{'task_id': old['id'], 'result_hash': digest(old['data']['result'])}]
        child = self.ledger.tasks.add(value)
        self.ledger.tasks.update(child['id'], child['revision'], 'queued', {'create_key': 'original-uncertain-handle'})
        self.setup_chain('note-3', metadata={**self.metadata, 'revision': 3})
        self.run_chain()
        self.assertFalse(self.claim('note-3'))
        self.assertEqual(self.client.posts, 0)
        self.assertIn('Pending legacy predecessor', self.ledger.connector_errors[-1]['reason'])

    def test_link_queue_lost_response_retries_without_post_or_readback(self):
        self.setup_chain()
        upload = self.gh.upload
        def lost(*args, **kwargs):
            upload(*args, **kwargs)
            raise TimeoutError('Synthetic lost queue response')
        with patch.object(self.gh, 'upload', side_effect=lost):
            self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered')
        self.assertNotIn('public_link', self.ledger.tasks.get('note-1')['data']['mathesis_delivery'])
        with patch.object(self.client, 'collected', side_effect=AssertionError('already read back')):
            self.run_chain()
        self.assertEqual(self.ledger.tasks.get('note-1')['data']['mathesis_delivery']['public_link']['phase'], 'queued')
        self.assertEqual(self.client.posts, 1)

    def test_disabled_build_does_not_invoke_cargo_enabled_failure_is_closed(self):
        with patch.object(n.subprocess, 'run', side_effect=AssertionError('disabled build')):
            n.build_if_enabled({})
            n.build_if_enabled({'note_chain': {'enabled': False, 'mathesis': True}})
            n.build_if_enabled({'note_chain': {'enabled': True, 'mathesis': False}})
        self.setup_chain()
        import io
        from contextlib import redirect_stderr
        for error in (FileNotFoundError('missing helper'), subprocess.CalledProcessError(1, ['helper'])):
            self.ledger.connector_errors = []
            log = io.StringIO()
            with patch.object(n, 'call_native', side_effect=error), redirect_stderr(log):
                self.run_chain()
            self.assertEqual(log.getvalue().splitlines(), ['note-chain-unavailable ' + type(error).__name__])
            self.assertEqual(self.ledger.connector_errors, [{'connector': 'note-chain', 'error': type(error).__name__}])
        self.assertFalse(self.claim())
        self.assertEqual(self.client.posts, 0)

    def test_envelope_matches_legacy_scientific_projection_and_signed_record(self):
        # Legacy sends the complete signed review, including its reason. Keep
        # that authenticated record identical; arbitrary result/manifest fields
        # must never become public paper metadata through this new path.
        row = self.setup_chain()
        row = self.resign(row, lambda d: d['result'].update(report='synthetic internal narrative'))
        self.run_chain()
        from managed import pre_reviewed
        current = self.ledger.tasks.get(row['id'])
        expected = pre_reviewed.select({**row, 'kind': 'mathesis'}, self.folder,
            {**self.table['short_note_publication'], 'source_file': 'source-v1.zip', 'collection_previous_version': None},
            'secret', metadata=self.metadata,
            prior_work=current['data']['mathesis_delivery']['envelope']['metadata']['review']['record']['prior_work_check'])
        self.assertEqual(current['data']['mathesis_delivery']['envelope'], expected)
        self.assertNotIn('synthetic internal narrative', json.dumps(self.client.versions['alpha', 1][0]))

    def test_invalid_native_output_and_unknown_effect_fail_closed(self):
        self.setup_chain()
        with patch.object(n.subprocess, 'run', return_value=subprocess.CompletedProcess([],0,stdout='[]')):
            self.run_chain()
        self.assertEqual(self.client.posts,0); self.assertFalse(self.claim())
        with self.assertRaises(ValueError): n.execute({'kind':'unknown','payload':{}}, self.ledger,{}, {},self.folder,self.client)


    def test_blocked_cache_skips_download_rescope_and_duplicate_errors(self):
        row = self.setup_chain(prior_text=None)
        before = copy.deepcopy(row)
        self.run_chain()
        self.assertEqual(self.ledger.tasks.get(row['id']), before)
        errors = copy.deepcopy(self.ledger.connector_errors)
        cached = self.ledger.tasks.db.execute("SELECT payload FROM pipeline_state WHERE key=?",
            ('note-chain-blocked:' + row['id'],)).fetchone()[0]
        with patch.object(n, 'execute', side_effect=AssertionError('unchanged blocked candidate performed I/O')):
            self.run_chain()
        self.assertEqual(self.ledger.connector_errors, errors)
        self.assertEqual(self.ledger.tasks.db.execute("SELECT payload FROM pipeline_state WHERE key=?",
            ('note-chain-blocked:' + row['id'],)).fetchone()[0], cached)
        self.assertFalse(self.claim())
        # A corrected, newly reviewed evidence artifact releases the old refusal.
        evidence = self.artifact(row, 'prior-fixed.md',
            b'## Prior-work check\nVerdict: first-known\nOracle GPT Pro response reference: synthetic:fixed\n', 'evidence')
        self.resign(row, lambda d: d['result']['artifacts'].append(evidence))
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered', self.ledger.connector_errors)

    def test_metadata_only_refusal_cache_retains_scope_until_hold_changes(self):
        self.setup_chain(metadata={**self.metadata, 'problem_ids': ['metadata-only'],
            'evidence_url': 'https://github.com/example/proof/blob/' + 'ab' * 20 + '/Note.lean'})
        self.table['holds'].append({'problem_ids': ['metadata-only'], 'decision': 'HOLD'})
        self.write_decisions()
        self.run_chain()
        self.assertFalse(self.claim())
        errors = copy.deepcopy(self.ledger.connector_errors)
        with patch.object(n, 'execute', side_effect=AssertionError('unchanged metadata refusal downloaded again')):
            self.run_chain()
        self.assertEqual(self.ledger.connector_errors, errors)
        self.table['holds'].clear(); self.write_decisions()
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered', self.ledger.connector_errors)

    def test_privacy_refusal_is_cached_and_shadow_has_one_safe_line(self):
        import io
        from contextlib import redirect_stderr
        self.setup_chain()
        self.config['note_chain']['mathesis'] = 'shadow'
        records = []
        with patch('scripts.short_notes.workflow.prepare', side_effect=ValueError('private phrase never public')), \
             patch('managed.run_log._upload', side_effect=lambda p, tick: records.append(json.loads(p.read_text()))):
            for _ in range(2):
                log = io.StringIO()
                with redirect_stderr(log):
                    self.run_chain()
                lines = [line for line in log.getvalue().splitlines() if line.startswith('note-chain-shadow ')]
                self.assertEqual(len(lines), 1, lines)
                self.assertEqual(json.loads(lines[0].split(' ', 1)[1])['refused']['privacy'], 1)
                self.assertNotIn('private phrase', lines[0])
        self.assertFalse(self.claim())
        self.assertEqual(len(records), 2)
        self.assertEqual(self.client.posts, 0)

    def test_shadow_has_no_effects_or_task_edits_and_enable_claims_normally(self):
        import io
        from contextlib import redirect_stderr
        row = self.setup_chain()
        child_request = f.request('legacy-shadow-child', kind='mathesis')
        child_request['inputs']['note_sources'] = [{'task_id': row['id'], 'result_hash': digest(row['data']['result'])}]
        self.ledger.tasks.add(child_request)
        self.config['note_chain']['mathesis'] = 'shadow'
        before = self.ledger.tasks.all()
        records, lines, effects = [], [], []
        execute = n.execute
        def observe(effect, *args, **kwargs):
            effects.append(effect['kind'])
            return execute(effect, *args, **kwargs)
        with patch('managed.run_log._upload', side_effect=lambda p, tick: records.append(json.loads(p.read_text()))), \
             patch('managed.run_log.OUTPUT') as output, patch.object(n, 'execute', side_effect=observe), \
             patch.object(self.client, 'verify_owner', side_effect=AssertionError('shadow owner I/O')):
            output.get.return_value = lines.append
            with redirect_stderr(io.StringIO()):
                self.run_chain()
        self.assertEqual(self.ledger.tasks.all(), before)
        self.assertEqual(self.client.posts, 0)
        self.assertEqual(effects, ['download', 'validate-package'])
        self.assertFalse(self.ledger.tasks.db.execute("SELECT 1 FROM pipeline_state WHERE key LIKE 'mathesis-collection:%'").fetchone())
        lines = [line for line in lines if line.startswith('note-chain-shadow ')]
        self.assertEqual(len(lines), 1)
        self.assertEqual(json.loads(lines[0].split(' ', 1)[1])['would-deliver'], 1)
        self.assertNotIn(row['id'], lines[0])
        self.assertNotIn('alpha', lines[0])
        envelope = records[0]['candidates'][0]['envelope']
        self.assertEqual(envelope['metadata']['work_id'], 'alpha')
        self.assertEqual(envelope['metadata']['version'], 1)
        self.assertNotIn('content_b64', json.dumps(records))
        self.assertFalse(n.owns(self.ledger.tasks.get(row['id'])))
        self.config['note_chain']['mathesis'] = True
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered', self.ledger.connector_errors)
        self.assertEqual(self.client.posts, 1)
        self.assertEqual(self.ledger.tasks.get(child_request['id'])['state'], 'superseded')
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['mathesis_delivery']['envelope'], envelope)

    def test_shadow_observation_failure_logs_once_and_retries(self):
        import io
        from contextlib import redirect_stderr
        self.setup_chain()
        self.config['note_chain']['mathesis'] = 'shadow'
        before = self.ledger.tasks.all()
        records = []
        with patch('managed.run_log._upload', side_effect=lambda p, tick: records.append(json.loads(p.read_text()))), \
             patch.object(n, 'execute', side_effect=TimeoutError('synthetic private transport detail')):
            log = io.StringIO()
            with redirect_stderr(log):
                self.run_chain()
        self.assertEqual(len([line for line in log.getvalue().splitlines() if line.startswith('note-chain-shadow ')]), 1)
        self.assertIn('observation-unavailable', log.getvalue())
        self.assertNotIn('transport detail', log.getvalue())
        self.assertEqual(self.ledger.tasks.all(), before)
        self.assertFalse(self.ledger.tasks.db.execute("SELECT 1 FROM pipeline_state WHERE key LIKE 'note-chain-blocked:%'").fetchone())
        self.assertEqual(records[0]['candidates'][0]['outcome'], 'refused')
        self.assertEqual(self.client.posts, 0)

    def test_cache_records_wait_for_end_of_tick_save_and_status_retains_refusals(self):
        row = self.setup_chain(prior_text=None)
        with patch.object(self.ledger, 'save', side_effect=AssertionError('cache forced a save')):
            self.run_chain()
        self.assertFalse(self.claim())
        self.ledger.connector_errors.clear()
        with patch.object(n, 'execute', side_effect=AssertionError('cached refusal did I/O')):
            self.run_chain()
        counts = n.refusal_counts(self.ledger.tasks)
        self.assertEqual(counts['prior-work'], 1)
        with patch.object(control, 'ROOT', self.root):
            self.assertEqual(control.status_summary(self.ledger.tasks, self.config)['note_chain_refusals'], counts)
        # The ordinary final save, rather than the refusal path, closes the cache.
        self.ledger.save()
        self.ledger.tasks.close()
        restored = self.root / 'cache-restored'; restored.mkdir()
        self.ledger = control.Ledger(self.remote, restored)
        self.assertEqual(n.refusal_counts(self.ledger.tasks), counts)
        row = self.ledger.tasks.get(row['id'])
        self.resign(row, lambda d: d['result'].update(report='Changed synthetic result'))
        self.assertEqual(n.refusal_counts(self.ledger.tasks)['prior-work'], 0)

    def test_shadow_cache_skips_downloads_and_unrelated_rows_and_config(self):
        self.setup_chain()
        self.config['note_chain']['mathesis'] = 'shadow'
        artifacts, public = [], []
        from managed import run_log
        token = run_log.OUTPUT.set(public.append)
        self.addCleanup(run_log.OUTPUT.reset, token)
        with patch('managed.run_log._upload', side_effect=lambda p, tick: artifacts.append(json.loads(p.read_text()))), \
             patch.object(self.ledger, 'save', side_effect=AssertionError('shadow cache forced a save')):
            self.run_chain()
            for kind in ('mathesis', 'reply'):
                value = f.request('unrelated-' + kind, kind=kind)
                other = self.ledger.tasks.add(value)
                self.ledger.tasks.update(other['id'], other['revision'], 'verified', {
                    'sent_receipt': {'remote_id': 'synthetic-other'},
                    'mathesis_delivery': {'envelope': {'metadata': {'work_id': 'other-work'}}}})
            self.config['sandbox_pool'] = {'unrelated_capacity': 99}
            self.config['mathesis']['max_publications_per_tick'] = 97
            self.config['note_chain']['firstcontact'] = True
            self.config['identity']['firstcontact_signature'] = 'Unrelated synthetic mail signature'
            with patch.object(n, 'execute', side_effect=AssertionError('unchanged shadow candidate did I/O')):
                self.run_chain()
        self.assertEqual(len(artifacts), 2)
        self.assertEqual(artifacts[0]['candidates'], artifacts[1]['candidates'])
        lines = [line for line in public if line.startswith('note-chain-shadow ')]
        self.assertEqual(len(lines), 2)
        for line in lines:
            self.assertEqual(json.loads(line.split(' ', 1)[1])['would-deliver'], 1)
            for private in ('note-1', 'alpha', 'work_id', 'version', 'envelope', 'note_id'):
                self.assertNotIn(private, line)
        self.assertEqual(self.client.posts, 0)

    def test_code_revision_invalidates_refusal_and_shadow_success_caches(self):
        from managed import location
        self.setup_chain(prior_text=None)
        self.setup_chain('note-ready', metadata={**self.metadata, 'id': 'beta', 'problem_ids': ['problem-beta']})
        self.config['note_chain']['mathesis'] = 'shadow'
        artifacts = []
        with patch('managed.run_log._upload', side_effect=lambda p, tick: artifacts.append(json.loads(p.read_text()))):
            with patch.object(location, 'source_head', return_value='a' * 40):
                self.run_chain()
                with patch.object(n, 'execute', side_effect=AssertionError('unchanged revision did I/O')):
                    self.run_chain()
            with patch.object(location, 'source_head', return_value='b' * 40), \
                 patch.object(n, 'execute', wraps=n.execute) as effects:
                self.run_chain()
        self.assertEqual(sum(call.args[0]['kind'] == 'download' for call in effects.call_args_list), 2)
        for artifact in artifacts:
            self.assertEqual(artifact['counts']['would-deliver'], 1)
            self.assertEqual(artifact['counts']['refused']['prior-work'], 1)

    def test_true_to_shadow_reports_in_flight_handles_and_only_counts_completed_rows(self):
        row = self.reserve(self.setup_chain())
        self.config['note_chain']['mathesis'] = 'shadow'
        artifacts = []
        with patch('managed.run_log._upload', side_effect=lambda p, tick: artifacts.append(json.loads(p.read_text()))), \
             patch.object(n, 'execute', side_effect=AssertionError('claimed shadow performed I/O')):
            before = self.ledger.tasks.all()
            self.run_chain()
            self.assertEqual(self.ledger.tasks.all(), before)
        self.assertEqual(artifacts[-1]['candidates'][0]['outcome'], 'claimed')
        self.assertEqual(artifacts[-1]['counts']['claimed'], 1)
        self.assertEqual(self.claim()['phase'], 'reserved')
        self.config['note_chain']['mathesis'] = True
        self.run_chain()
        self.config['note_chain']['mathesis'] = 'shadow'
        with patch('managed.run_log._upload', side_effect=lambda p, tick: artifacts.append(json.loads(p.read_text()))), \
             patch.object(n, 'execute', side_effect=AssertionError('delivered shadow performed I/O')), \
             patch.object(n, 'snapshot', wraps=n.snapshot) as snapshots:
            before = self.ledger.tasks.all()
            for _ in range(3):
                self.run_chain()
            self.assertEqual(self.ledger.tasks.all(), before)
        self.assertEqual(snapshots.call_count, 3)
        for artifact in artifacts[-3:]:
            self.assertEqual(artifact['candidates'], [])
            self.assertEqual(artifact['counts']['completed'], 1)
            self.assertEqual(artifact['counts']['claimed'], 0)
        self.assertEqual(self.client.posts, 1)
        self.assertEqual(self.ledger.tasks.get(row['id'])['data']['mathesis_delivery']['phase'], 'delivered')

    def test_shadow_budget_defers_every_unfinished_candidate_and_reconcile_gets_its_slice(self):
        from managed.tick import Tick, unit, artifact_io_timeout
        self.setup_chain()
        self.setup_chain('note-beta', metadata={**self.metadata, 'id': 'beta', 'problem_ids': ['problem-beta']})
        self.config['note_chain']['mathesis'] = 'shadow'
        now = [100.0]
        tick = Tick(seconds=5, clock=lambda: now[0])
        tick.resume = 'advance'
        tick.order(['advance', 'delivery', 'maintenance'])
        tick.current = 'reply-holding'
        self.ledger.tick = tick
        tick.reserve('pipeline', 5, dedicated=True, hold=False)
        artifacts, public = [], []
        execute = n.execute
        def slow(effect, *args, **kwargs):
            self.assertGreater(artifact_io_timeout(), 0)
            self.assertLessEqual(artifact_io_timeout(), 10)
            execute(effect, *args, **kwargs)
            now[0] += 11
        def upload(path, tick):
            self.assertGreater(artifact_io_timeout(), 0)
            self.assertLessEqual(artifact_io_timeout(), 10)
            artifacts.append(json.loads(path.read_text()))
        from managed import run_log
        token = run_log.OUTPUT.set(public.append)
        self.addCleanup(run_log.OUTPUT.reset, token)
        with patch.object(n, 'execute', side_effect=slow) as effects, \
             patch('managed.run_log._upload', side_effect=upload):
            self.run_chain()
        self.assertEqual(effects.call_count, 1)
        self.assertEqual(tick.current, 'reply-holding')
        self.assertFalse(tick.exhausted)
        self.assertEqual(tick.resume, 'advance')
        self.assertEqual(tick.pending['note-chain'], ['note-1', 'note-beta'])
        self.assertEqual(artifacts[0]['counts']['deferred'], 2)
        self.assertEqual([c['outcome'] for c in artifacts[0]['candidates']], ['deferred', 'deferred'])
        self.assertTrue(any(json.loads(line.split(' ', 1)[1])['deferred'] == 2
                            for line in public if line.startswith('note-chain-shadow ')))
        # This is the same stage boundary used by control.run_tick. Even with
        # the shared tick expired, legacy derivation receives its whole slice.
        with control.finished(tick, 'pipeline'), unit(self.ledger, 'pipeline', 'reconcile') as ready:
            self.assertTrue(ready)
            self.assertEqual(tick.limit() - now[0], 5)
        # A listed legacy stage now exhausts the shared tick and must still
        # advance rotation. Note-chain's own exhaustion cannot consume it.
        with control.finished(tick, 'delivery'), unit(self.ledger, 'delivery', 'legacy') as ready:
            self.assertFalse(ready)
        self.assertTrue(tick.exhausted)
        self.assertEqual(tick.resume, 'maintenance')
        self.assertFalse(self.claim())
        self.assertEqual(self.client.posts, 0)

    def test_native_and_artifact_timeouts_use_remaining_allowance(self):
        from managed.tick import Tick, artifact_io_timeout
        self.setup_chain()
        self.config['note_chain']['mathesis'] = 'shadow'
        now = [100.0]
        self.ledger.tick = Tick(seconds=5, clock=lambda: now[0])
        transport = self.remote.run
        observed = []
        def download(*args, **kwargs):
            remaining = artifact_io_timeout()
            self.assertGreater(remaining, 0)
            self.assertLessEqual(remaining, 10)
            observed.append(remaining)
            now[0] += 0.1
            return transport(*args, **kwargs)
        with patch.object(self.remote, 'run', side_effect=download), \
             patch.object(n.subprocess, 'run', wraps=n.subprocess.run) as calls, \
             patch('managed.run_log._upload'):
            self.run_chain()
        self.assertTrue(observed)
        native_calls = [call for call in calls.call_args_list if str(call.args[0][0]).endswith('outreach-note-chain')]
        self.assertTrue(any(call.args[0][-1] == '--policy' for call in native_calls))
        for call in native_calls:
            self.assertGreater(call.kwargs['timeout'], 0)
            self.assertLessEqual(call.kwargs['timeout'], 10)

    def test_policy_latency_consumes_allowance_and_timeout_restores_tick(self):
        from managed.tick import Tick, artifact_io_timeout
        self.setup_chain()
        now = [100.0]
        self.ledger.tick = tick = Tick(seconds=100, clock=lambda: now[0])
        tick.current = 'reply-holding'
        tick.resume = 'delivery'
        native = n.call_native
        remaining = []
        def slow(request, *args):
            remaining.append((args, artifact_io_timeout()))
            if args == ('--policy',):
                now[0] += 3
            return native(request, *args)
        with patch.object(n, 'call_native', side_effect=slow):
            self.run_chain()
        self.assertEqual(remaining[0], (('--policy',), 10))
        self.assertEqual(remaining[1], (('--plan',), 7))
        self.assertEqual(self.claim()['phase'], 'delivered')
        for exhausted in (False, True):
            with self.subTest(exhausted=exhausted):
                tick.exhausted = exhausted
                with patch.object(n.subprocess, 'run', side_effect=subprocess.TimeoutExpired('helper', 10)) as calls:
                    self.run_chain()
                self.assertEqual(calls.call_args.kwargs['timeout'], 10)
                self.assertEqual(tick.current, 'reply-holding')
                self.assertEqual(tick.exhausted, exhausted)
                self.assertEqual(tick.resume, 'delivery')
                self.assertEqual(self.ledger.connector_errors[-1]['error'], 'TimeoutExpired')
                self.assertIsNone(artifact_io_timeout())

    def test_shadow_mixed_task_ids_remain_distinct_on_refusal_failure_and_deferral(self):
        import hashlib
        from managed.tick import Tick
        ids = ['note-ascii', '笔记甲', '笔记乙', '-note-leading', '_note-leading', '.note-leading']
        expected = [ids[0]] + ['sha256:' + hashlib.sha256(task_id.encode()).hexdigest() for task_id in ids[1:]]
        for index, task_id in enumerate(ids):
            self.setup_chain(task_id, metadata={**self.metadata, 'id': 'work-' + str(index),
                                                'problem_ids': ['problem-' + str(index)]}, prior_text=None)
        self.config['note_chain']['mathesis'] = 'shadow'
        artifacts = []
        with patch('managed.run_log._upload', side_effect=lambda p, tick: artifacts.append(json.loads(p.read_text()))):
            self.run_chain()
            self.run_chain()
            # Exercise the adapter's raw-ID observation-failure summaries too.
            with patch.object(n, 'native', side_effect=RuntimeError('synthetic failure')):
                self.run_chain()
            now = [100.0]
            self.ledger.tick = Tick(seconds=100, clock=lambda: now[0])
            native = n.call_native
            def expire_after_plan(request, *args):
                value = native(request, *args)
                if args == ('--plan',):
                    now[0] += 11
                return value
            with patch.object(n, 'call_native', side_effect=expire_after_plan):
                self.run_chain()
        self.assertEqual(len(artifacts), 4)
        for artifact in artifacts:
            self.assertEqual([candidate['note_id'] for candidate in artifact['candidates']], expected)
            self.assertEqual(len(artifact['candidates']), len(ids))
        for artifact in artifacts[:2]:
            self.assertEqual(artifact['counts']['refused']['prior-work'], len(ids))
            self.assertEqual(artifact['counts']['deferred'], 0)
        self.assertEqual(artifacts[2]['counts']['refused']['observation-unavailable'], len(ids))
        self.assertEqual(artifacts[3]['counts']['deferred'], len(ids))
        self.assertEqual(self.client.posts, 0)
        self.assertFalse(any(error.get('error') == 'CalledProcessError' for error in self.ledger.connector_errors))

    def test_private_artifact_is_capped_valid_json_and_counts_omissions(self):
        record = {'note_id': 'synthetic-large', 'outcome': 'would-deliver', 'reason': '',
                  'work_id': 'synthetic-work', 'version': 1, 'predecessor': None,
                  'envelope': {'synthetic': 'x' * (2 * 1024 * 1024)}}
        report = n.call_native({'planned': ['synthetic-large', 'synthetic-deferred'], 'candidates': [record]}, '--report')
        raw = json.dumps(report['artifact'], separators=(',', ':')).encode()
        self.assertLessEqual(len(raw), 2 * 1024 * 1024)
        self.assertEqual(report['artifact']['omitted_candidates'], 1)
        self.assertEqual(report['counts']['would-deliver'], 1)
        self.assertEqual(report['counts']['deferred'], 1)
        self.assertEqual(report['artifact']['candidates'][0]['outcome'], 'deferred')


def setUpModule():
    from unittest import addModuleCleanup
    mocked = patch('managed.location.settings', side_effect=lambda key: location.example_config()[key])
    mocked.start(); addModuleCleanup(mocked.stop)
