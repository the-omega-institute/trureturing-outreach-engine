"""Synthetic exact-byte direct collection through the actual native bridge."""
import base64
import copy
import json
import subprocess
import time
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

    def test_apply_refuses_changes_to_every_read_only_projected_or_omitted_key(self):
        row = self.setup_chain()
        extra = {key: {'synthetic_payload': 'retained'} for key in (
            'thread_inputs', 'publication_loop', 'sent_receipt', 'packet_override',
            'prompt', 'response_text', 'agent_id', 'operation_id', 'response_id',
            'create_body', 'create_key', 'command_key', 'owned_sandbox_id', 'unrelated')}
        row = self.ledger.tasks.update(row['id'], row['revision'], row['state'], {**row['data'], **extra})
        request = self.request(row, validated=True)
        valid = n.native(request)
        self.assertEqual(valid['reason'], 'reserved')
        before = request['snapshot']['rows'][0]['data']
        for key in set(row['data']) - n.EDITABLE_DATA_KEYS | {'synthetic_new_key'}:
            for operation in ('replace', 'remove') if key in before else ('insert',):
                with self.subTest(key=key, operation=operation):
                    response = copy.deepcopy(valid)
                    data = response['edits'][0]['data']
                    if operation == 'remove':
                        del data[key]
                    else:
                        data[key] = {'synthetic_corruption': True}
                    with self.assertRaisesRegex(GateError, 'read-only projected data'):
                        n.apply(self.ledger, self.config, self.root, request, response)
                    self.assertEqual(self.ledger.tasks.get(row['id']), row)
                    self.assertFalse(self.ledger.tasks.db.execute(
                        "SELECT 1 FROM pipeline_state WHERE key LIKE 'mathesis-collection:%'").fetchone())
        n.apply(self.ledger, self.config, self.root, request, valid)
        current = self.ledger.tasks.get(row['id'])
        for key in set(row['data']) - n.EDITABLE_DATA_KEYS:
            self.assertEqual(current['data'][key], row['data'][key])

    def test_large_ledger_projection_stays_well_below_input_bound(self):
        row = self.setup_chain()
        # Production counts, with payloads in the measured hot paths rather
        # than padding only in fields the first projection already omitted.
        report = 'Synthetic mathematical report. ' + 'r' * (16 * 1024)
        audit = 'Synthetic audit and contact evidence. ' + 'a' * (4 * 1024)
        encoded = base64.b64encode(b'%PDF-synthetic-' + b'p' * (2 * 1024 * 1024)).decode()
        descriptors = [{'role': role, 'release_tag': 'outreach-task-synthetic',
                        'name': name, 'sha256': str(index) * 64, 'bytes': 1000}
                       for index, (role, name) in enumerate([
                           ('note-pdf', 'note-v1.pdf'), ('source-archive', 'source-v1.zip'),
                           ('evidence', 'evidence.md')])]
        rows = [row]
        for kind, count in [('shortnote', 6706), ('mathesis', 543), ('reply', 1494)]:
            for index in range(count):
                result = {'outcome': 'completed', 'report': report, 'artifacts': descriptors,
                          'self_audit': audit, 'author_contacts': [{'evidence': audit}],
                          'formalization_gaps': [],
                          'value_assessment': {'verdict': 'substantial', 'reasons': 'Synthetic reason'}}
                if kind == 'reply':
                    result['packet'] = {'body': report, 'attachments': [
                        {'name': 'note-v2.pdf', 'content_b64': encoded}] if index < 24 else []}
                template = {'id': f'synthetic-{kind}-{index}', 'kind': kind,
                            'state': 'verified' if kind == 'reply' else 'queued',
                            'revision': 1, 'owner': 'synthetic-owner',
                            'request': {'kind': kind, 'inputs': {'previous_result': result}},
                            'data': {'result': result, 'prompt': audit, 'response_text': audit,
                                     'thread_inputs': {'context': audit, 'selected_inputs': []}}}
                if kind == 'reply' and index < 2:
                    template['data']['packet_override'] = result['packet']
                rows.append(template)
        # Measure serialized bytes, without materializing a second huge ledger
        # string or writing public fixtures containing hundreds of MiB.
        raw_bytes = sum(len(n.canonical(r).encode()) for r in rows)
        self.assertGreater(raw_bytes, 300 * 1024 * 1024)
        started = time.perf_counter()
        with patch.object(self.ledger.tasks, 'of_kinds', return_value=rows):
            state = n.snapshot(self.ledger, self.config, self.root)
        snapshot_seconds = time.perf_counter() - started
        request = {'snapshot': state, 'secret': 'secret'}
        serialized = n.canonical(request)
        self.assertEqual(len(state['rows']), 6707 + 543 + 1494)
        self.assertLess(len(serialized.encode()), n.MAX_JSON // 10)
        for omitted in (report, audit, encoded):
            self.assertNotIn(omitted, serialized)
        started = time.perf_counter()
        plan = n.call_native(request, '--plan')
        elapsed = snapshot_seconds + time.perf_counter() - started
        self.assertLess(elapsed, 5.0, f'8,744-row snapshot + native plan took {elapsed:.3f}s')
        self.assertEqual([scope['id'] for scope in plan['plans']], [row['id']])

    def test_unreferenced_queued_results_and_receiptless_packets_are_not_hashed(self):
        for kind, state in (('shortnote', 'queued'), ('mathesis', 'queued'), ('reply', 'verified')):
            with self.subTest(kind=kind):
                row = {'id': 'synthetic-inert', 'kind': kind, 'state': state,
                       'request': {'inputs': {'previous_result': {'report': 'Synthetic previous report'}}},
                       'data': {'result': {'report': 'Synthetic unused result', 'packet': {'body': 'Synthetic unused body'}}}}
                with patch.object(n, 'digest', side_effect=AssertionError('unused payload was hashed')):
                    projected = n.project_row(row)
                self.assertEqual(projected['_note_chain_projection'], {})
                self.assertEqual(projected['request']['_note_chain_projection'], {})
                self.assertEqual(projected['data']['result']['packet'], {'_note_chain_nonempty': True})

    def test_snapshot_preserves_null_results_and_malformed_source_links_for_rust(self):
        row = self.setup_chain()
        other = {'id': 'synthetic-null-result', 'kind': 'mathesis', 'owner': 'synthetic',
                 'revision': 1, 'state': 'queued', 'data': {'result': None},
                 'request': {'inputs': {'automation_parent': None, 'note_sources': [None, {'task_id': []}],
                                        'pipeline': {'note_task_id': []}}}}
        with patch.object(self.ledger.tasks, 'of_kinds', return_value=[row, other]):
            projected = n.snapshot(self.ledger, self.config, self.root)
            with patch.object(n, 'project_row', side_effect=lambda r: r):
                raw = n.snapshot(self.ledger, self.config, self.root)
        self.assertIsNone(projected['rows'][-1]['data']['result'])
        plans = [n.call_native({'snapshot': state, 'secret': 'secret'}, '--plan') for state in (raw, projected)]
        self.assertEqual(plans[0], plans[1])
        self.assertEqual([plan['id'] for plan in plans[0]['plans']], [row['id']])

    def test_projection_matches_raw_plans_rescopes_and_preserves_edited_data(self):
        row = self.setup_chain()
        extra = {'prompt': 'synthetic execution context', 'response_text': 'synthetic provider output',
                 'thread_inputs': {'context': 'synthetic thread history'},
                 'publication_loop': {'note_id': 'alpha', 'unused': 'synthetic publication context'},
                 'unrelated': {'nested': 'synthetic retained data'}}
        row = self.ledger.tasks.update(row['id'], row['revision'], row['state'], {**row['data'], **extra})
        child_request = f.request('synthetic-child', kind='mathesis')
        child_request['inputs']['note_sources'] = [{'task_id': row['id'], 'result_hash': digest(row['data']['result'])}]
        child = self.ledger.tasks.add(child_request)
        child_extra = {'unrelated': {'synthetic': 'child data'},
                       'publication_loop': {'unused': 'child publication context'}}
        self.ledger.tasks.update(child['id'], child['revision'], child['state'], child_extra)
        with patch.object(n, 'project_row', side_effect=lambda row: row):
            raw = n.snapshot(self.ledger, self.config, self.root)
        projected = n.snapshot(self.ledger, self.config, self.root)
        self.assertNotIn('prompt', projected['rows'][0]['data'])
        self.assertEqual(projected['rows'][0]['data']['publication_loop'], {'note_id': 'alpha'})
        plans = [n.call_native({'snapshot': state, 'secret': 'secret'}, '--plan') for state in (raw, projected)]
        self.assertEqual(plans[0], plans[1])
        requested = {'id': row['id'], 'identifiers': ['problem-alpha'], 'work_id': 'alpha'}
        rescopes = [n.call_native({'snapshot': state, 'secret': 'secret', 'scope': requested}, '--rescope')
                    for state in (raw, projected)]
        self.assertEqual(rescopes[0], rescopes[1])
        scope = {**rescopes[1]['plans'][0], 'table_hashes': n.table_hashes(self.root)}
        scoped = n.snapshot(self.ledger, self.config, self.root, scope)
        self.assertEqual(scoped['rows'], [r for r in projected['rows'] if r['id'] in scope['rows']])
        raw_request = self.request(row, validated=True)
        raw_request['snapshot'] = raw
        response = n.native(raw_request)
        projected_request = {**raw_request, 'snapshot': projected}
        compact_response = n.native(projected_request)
        self.assertEqual(compact_response['snapshot_hash'], digest(projected))
        # Rehydrate the native data delta, exactly as apply does, to compare the
        # original reducer's full edit to the projected reducer's edit.
        for change in compact_response['edits']:
            before = next(r['data'] for r in projected['rows'] if r['id'] == change['id'])
            current = self.ledger.tasks.get(change['id'])['data']
            change['data'] = {**current, **{k: v for k, v in change['data'].items() if k not in before or v != before[k]}}
        compact_response['snapshot_hash'] = response['snapshot_hash']
        self.assertEqual(compact_response, response)
        self.run_chain()
        self.assertEqual(self.claim()['phase'], 'delivered', self.ledger.connector_errors)
        for key, value in extra.items():
            self.assertEqual(self.ledger.tasks.get(row['id'])['data'][key], value)
        retired = self.ledger.tasks.get(child['id'])
        self.assertEqual(retired['state'], 'superseded')
        for key, value in child_extra.items():
            self.assertEqual(retired['data'][key], value)

    def test_reply_projection_preserves_sent_revision_hash_checks_and_filters_unverified(self):
        row = self.reserve(self.setup_chain())
        packet = {'problem_ids': ['problem-alpha'], 'body': 'synthetic signed body', 'attachments': [
            {'name': 'note.pdf', 'content_b64': base64.b64encode(b'%PDF-synthetic-revision').decode()}]}
        for state in ('queued', 'approved', 'verified'):
            reply = self.ledger.tasks.add(f.request('synthetic-reply-' + state, kind='reply'))
            result = {'packet': packet, 'report': 'synthetic full result hash dependency'}
            data = {'result': result, 'prompt': 'synthetic dropped prompt',
                    'thread_inputs': {'context': 'synthetic dropped history', 'selected_inputs': []},
                    'sent_receipt': {'remote_id': 'synthetic-sent', 'evidence_ref': 'test:sent',
                                     'content_hash': digest(packet), 'at': '2026-12-03T00:00:00Z'}}
            self.ledger.tasks.update(reply['id'], reply['revision'], state, data)
        state = n.snapshot(self.ledger, self.config, self.root)
        replies = [r for r in state['rows'] if r['kind'] == 'reply']
        self.assertEqual([r['id'] for r in replies], ['synthetic-reply-verified'])
        projected_packet = replies[0]['data']['result']['packet']
        self.assertEqual(projected_packet['_note_chain_sha256'], digest(packet))
        self.assertNotIn('body', projected_packet)
        self.assertNotIn('report', replies[0]['data']['result'])
        self.assertNotIn('content_b64', projected_packet['attachments'][0])
        self.assertEqual(replies[0]['_note_chain_projection']['result_hash'], digest(result))
        self.assertEqual(replies[0]['data']['thread_inputs'], {'selected_inputs': []})
        response = n.native({**self.request(row), 'snapshot': state})
        self.assertIn('revision', response['reason'].lower())
        self.assertIsNone(response['effect'])
        # The digest still binds the original packet body and attachment bytes.
        # A genuinely mismatched receipt must still remove sent evidence.
        replies[0]['data']['sent_receipt']['content_hash'] = '0' * 64
        response = n.native({**self.request(row), 'snapshot': state})
        self.assertNotIn('revision', response['reason'].lower())

    def test_projected_executor_key_presence_still_blocks_legacy_cutover(self):
        row = self.setup_chain()
        request = f.request('synthetic-started-child', kind='mathesis')
        request['inputs']['note_sources'] = [{'task_id': row['id'], 'result_hash': digest(row['data']['result'])}]
        child = self.ledger.tasks.add(request)
        for key in ('agent_id', 'operation_id', 'response_id', 'create_body', 'create_key',
                    'command_key', 'owned_sandbox_id', 'response_text', 'prompt'):
            with self.subTest(key=key):
                child = self.ledger.tasks.update(child['id'], child['revision'], 'queued', {key: 'synthetic handle'})
                state = n.snapshot(self.ledger, self.config, self.root)
                self.assertIsNone(state['rows'][1]['data'][key])
                projected = n.call_native({'snapshot': state, 'secret': 'secret'}, '--plan')
                with patch.object(n, 'project_row', side_effect=lambda row: row):
                    raw = n.snapshot(self.ledger, self.config, self.root)
                self.assertEqual(n.call_native({'snapshot': raw, 'secret': 'secret'}, '--plan'), projected)
                self.assertEqual(projected['plans'], [])

    def test_attachment_digests_match_raw_plans_and_python_sent_revision_evidence(self):
        from managed.note_revisions import Revisions
        row = self.setup_chain(inputs={'problem_ids': ['problem-alpha']})
        pdf = next(a for a in row['data']['result']['artifacts'] if a['role'] == 'note-pdf')
        original = self.remote.files[pdf['release_tag'], pdf['name']]
        reply = self.ledger.tasks.add(f.request('synthetic-sent-digests', kind='reply'))
        for override in (False, True):
            for raw_bytes in (original, b'%PDF-synthetic-new-sent-revision'):
                with self.subTest(override=override, bytes=raw_bytes):
                    packet = {'body': 'Synthetic receipt-bound body', 'problem_ids': ['problem-alpha'],
                              'attachments': [{'name': 'note-v2.pdf', 'content_b64': base64.b64encode(raw_bytes).decode()}]}
                    # An override must win even over another valid packet.
                    data = {'result': {'packet': {'body': 'unused'} if override else packet,
                                       'report': 'Synthetic result bound by its original hash'},
                            'sent_receipt': {'remote_id': 'synthetic-sent', 'evidence_ref': 'test:sent',
                                             'content_hash': digest(packet), 'at': '2026-12-03T00:00:00Z'}}
                    if override:
                        data['packet_override'] = packet
                    reply = self.ledger.tasks.update(reply['id'], reply['revision'], 'verified', data)
                    with patch.object(n, 'project_row', side_effect=lambda r: r):
                        raw = n.snapshot(self.ledger, self.config, self.root)
                    projected = n.snapshot(self.ledger, self.config, self.root)
                    plans = [n.call_native({'snapshot': state, 'secret': 'secret'}, '--plan') for state in (raw, projected)]
                    self.assertEqual(plans[0], plans[1])
                    self.assertIn(reply['id'], plans[1]['plans'][0]['rows'])
                    references = [Revisions(self.ledger.tasks, state['rows']) for state in (raw, projected)]
                    self.assertEqual(references[0].sent, references[1].sent)
                    self.assertEqual(references[0].files, references[1].files)
                    reasons = [r.reason(state['rows'][0]) for r, state in zip(references, (raw, projected))]
                    responses = [n.native({**self.request(row), 'snapshot': state}) for state in (raw, projected)]
                    self.assertEqual(responses[0]['reason'], responses[1]['reason'])
                    self.assertEqual(responses[0]['effect'], responses[1]['effect'])
                    if raw_bytes != original:
                        self.assertIn('revision', reasons[1].lower())
                        self.assertIn('revision', responses[1]['reason'].lower())
                    else:
                        self.assertIsNone(reasons[1])
                        self.assertEqual(responses[1]['effect']['kind'], 'validate-package')
                    # Digest-only and matching dual encodings preserve evidence.
                    compact_data = projected['rows'][-1]['data']
                    compact_packet = compact_data['packet_override'] if override else compact_data['result']['packet']
                    item = compact_packet['attachments'][0]
                    item.pop('content_bytes')
                    self.assertEqual(Revisions(self.ledger.tasks, projected['rows']).reason(projected['rows'][0]), reasons[1])
                    item['content_b64'] = base64.b64encode(raw_bytes).decode()
                    self.assertEqual(Revisions(self.ledger.tasks, projected['rows']).reason(projected['rows'][0]), reasons[1])
                    response = n.native({**self.request(row), 'snapshot': projected})
                    self.assertEqual(response['reason'], responses[1]['reason'])
                    self.assertEqual(response['effect'], responses[1]['effect'])
                    for encoded in ('a', base64.b64encode(b'Synthetic conflicting bytes').decode()):
                        item['content_b64'] = encoded
                        with self.assertRaises(GateError):
                            Revisions(self.ledger.tasks, projected['rows'])
                        response = n.native({**self.request(row), 'snapshot': projected})
                        self.assertIsNone(response['effect'])
                        self.assertFalse(response['edits'])
                        self.assertIn('attachment', response['reason'].lower())
                        with self.assertRaises(subprocess.CalledProcessError):
                            n.call_native({'snapshot': projected, 'secret': 'secret'}, '--plan')

    def test_strict_base64_valid_vectors_agree_with_projected_and_raw_rust(self):
        from managed.note_revisions import Revisions, strict_base64
        row = self.setup_chain(inputs={'problem_ids': ['problem-alpha']})
        reply = self.ledger.tasks.add(f.request('synthetic-valid-base64', kind='reply'))
        for encoded, raw_bytes in (('', b''), ('YQ==', b'a'), ('YR==', b'a'), ('YWI=', b'ab'), ('YWJ=', b'ab'), ('YWJj', b'abc')):
            with self.subTest(encoded=encoded):
                self.assertEqual(strict_base64(encoded), raw_bytes)
                packet = {'problem_ids': ['problem-alpha'], 'attachments': [{'name': 'note.pdf', 'content_b64': encoded}]}
                reply = self.ledger.tasks.update(reply['id'], reply['revision'], 'verified', {
                    'result': {'packet': packet}, 'sent_receipt': {'remote_id': 'sent', 'evidence_ref': 'test:sent',
                        'content_hash': digest(packet), 'at': '2026-12-03T00:00:00Z'}})
                with patch.object(n, 'project_row', side_effect=lambda r: r):
                    raw = n.snapshot(self.ledger, self.config, self.root)
                projected = n.snapshot(self.ledger, self.config, self.root)
                references = [Revisions(self.ledger.tasks, state['rows']) for state in (raw, projected)]
                self.assertEqual(references[0].sent, references[1].sent)
                responses = [n.native({**self.request(row), 'snapshot': state}) for state in (raw, projected)]
                self.assertEqual(responses[0]['reason'], responses[1]['reason'])
                self.assertIn('revision', responses[0]['reason'].lower())

    def test_malformed_attachment_is_strict_in_python_rust_and_projection(self):
        from managed.note_revisions import Revisions
        row = self.setup_chain(inputs={'problem_ids': ['problem-alpha']})
        reply = self.ledger.tasks.add(f.request('synthetic-malformed-sent', kind='reply'))
        for encoded in ('YQ', 'a', '\N{SNOWMAN}', None, 'Y Q==', 'YQ==extra',
                        'YQ===', 'YQ=', 'YWJj=', '====', '=YQ=', 'YQ==\n', 'YQ==$'):
            with self.subTest(encoded=encoded):
                packet = {'problem_ids': ['problem-alpha'], 'attachments': [{'name': 'note.pdf', 'content_b64': encoded}]}
                reply = self.ledger.tasks.update(reply['id'], reply['revision'], 'verified', {
                    'result': {'packet': packet}, 'sent_receipt': {'remote_id': 'synthetic-sent',
                    'evidence_ref': 'test:sent', 'content_hash': digest(packet), 'at': '2026-12-03T00:00:00Z'}})
                with patch.object(n, 'project_row', side_effect=lambda r: r):
                    raw = n.snapshot(self.ledger, self.config, self.root)
                projected = n.snapshot(self.ledger, self.config, self.root)
                item = projected['rows'][-1]['data']['result']['packet']['attachments'][0]
                self.assertEqual(item['content_b64'], encoded)
                self.assertNotIn('content_sha256', item)
                for state in (raw, projected):
                    with self.assertRaisesRegex(GateError, 'Invalid attachment base64'):
                        Revisions(self.ledger.tasks, state['rows'])
                    response = n.native({**self.request(row), 'snapshot': state})
                    self.assertEqual(response['reason'], 'Invalid attachment base64')
                    self.assertIsNone(response['effect'])
                    with self.assertRaises(subprocess.CalledProcessError):
                        n.call_native({'snapshot': state, 'secret': 'secret'}, '--plan')

    def test_dual_attachment_digest_cannot_hide_conflicting_raw_bytes(self):
        from managed.note_revisions import Revisions
        row = self.setup_chain(inputs={'problem_ids': ['problem-alpha']})
        for encoded in (base64.b64encode(b'Synthetic different PDF').decode(), 'YQ==extra'):
            for override in (False, True):
                with self.subTest(encoded=encoded, override=override):
                    packet = {'problem_ids': ['problem-alpha'], 'attachments': [{
                        'name': 'note.pdf', 'content_b64': encoded, 'content_sha256': '0' * 64}]}
                    reply = self.ledger.tasks.add(f.request(f'synthetic-dual-{int(override)}-{len(encoded)}', kind='reply'))
                    data = {'result': {'packet': packet}, 'sent_receipt': {
                        'remote_id': 'sent', 'evidence_ref': 'test:sent', 'content_hash': digest(packet),
                        'at': '2026-12-03T00:00:00Z'}}
                    if override:
                        data['packet_override'] = packet
                    self.ledger.tasks.update(reply['id'], reply['revision'], 'verified', data)
                    with patch.object(n, 'project_row', side_effect=lambda r: r):
                        raw = n.snapshot(self.ledger, self.config, self.root)
                    projected = n.snapshot(self.ledger, self.config, self.root)
                    projected_packet = projected['rows'][-1]['data']['result']['packet']
                    self.assertEqual(projected_packet['attachments'], packet['attachments'])
                    for state in (raw, projected):
                        with self.assertRaises(GateError):
                            Revisions(self.ledger.tasks, state['rows'])
                        response = n.native({**self.request(row), 'snapshot': state})
                        self.assertFalse(response['edits'])
                        self.assertIsNone(response['effect'])
                    self.ledger.tasks.db.execute('DELETE FROM tasks WHERE id=?', (reply['id'],))

    def test_previous_result_fingerprint_preserves_parent_equality_and_rejects_payload_changes(self):
        parent_request = f.request('synthetic-draft-parent', kind='shortnote')
        parent_request['inputs']['note_round'] = 'draft'
        parent = self.ledger.tasks.add(parent_request)
        result = {'outcome': 'completed', 'report': 'Synthetic long draft report ' * 1000,
                  'self_audit': {'numeric': [True, 0, 2**60, 0.125]}, 'artifacts': []}
        parent = self.ledger.tasks.update(parent['id'], parent['revision'], 'round-complete', {'result': result})
        row = self.setup_chain(inputs={'note_round': 'uplift', 'previous_result': result,
            'automation_parent': {'task_id': parent['id'], 'result_hash': digest(result), 'purpose': 'shortnote-uplift'}})
        request = self.request(row)
        with patch.object(n, 'project_row', side_effect=lambda r: r):
            raw = n.snapshot(self.ledger, self.config, self.root)
        for change, equal in [(lambda r: None, True),
                              (lambda r: r['self_audit'].update(numeric=[1.0, -0.0, float(2**60), 0.125]), True),
                              (lambda r: r.update(report='Changed omitted report'), False),
                              (lambda r: r['self_audit'].update(numeric=[1, 0, 2**60+1, 0.125]), False),
                              (lambda r: r.update(author_contacts=['Changed omitted contact']), False)]:
            state = copy.deepcopy(raw)
            previous = next(r for r in state['rows'] if r['id'] == row['id'])['request']['inputs']['previous_result']
            change(previous)
            with patch.object(self.ledger.tasks, 'of_kinds', return_value=state['rows']):
                compact = n.snapshot(self.ledger, self.config, self.root, engine_revision=state['engine_revision'])
            self.assertNotIn('previous_result', compact['rows'][-1]['request']['inputs'])
            responses = [n.native({**request, 'snapshot': value}) for value in (state, compact)]
            self.assertEqual(responses[0]['reason'], responses[1]['reason'])
            self.assertEqual(responses[0]['effect'], responses[1]['effect'])
            if equal:
                self.assertEqual(responses[1]['effect']['kind'], 'validate-package')
            else:
                self.assertEqual(responses[1]['reason'], 'Shortnote uplift must carry the exact previous result')
                self.assertIsNone(responses[1]['effect'])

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
        for error, reason in ((FileNotFoundError('missing helper'), 'missing-file'),
                              (subprocess.CalledProcessError(1, ['helper']), 'native-failure')):
            self.ledger.connector_errors = []
            log = io.StringIO()
            with patch.object(n, 'call_native', side_effect=error), redirect_stderr(log):
                self.run_chain()
            expected = {'error': type(error).__name__, 'reason': reason}
            self.assertEqual(log.getvalue().splitlines(), ['note-chain-unavailable ' + n.canonical(expected)])
            self.assertEqual(self.ledger.connector_errors, [{'connector': 'note-chain', **expected}])
        self.assertFalse(self.claim())
        self.assertEqual(self.client.posts, 0)

    def test_shadow_planner_unavailable_logs_only_fixed_reason_categories(self):
        import io
        from contextlib import redirect_stderr
        self.setup_chain()
        self.config['note_chain']['mathesis'] = 'shadow'
        before = self.ledger.tasks.all()
        native = n.call_native
        cases = [
            (None, 'input-bound', 'GateError'),
            (GateError('Note-chain response exceeds bound'), 'response-bound', 'GateError'),
            (GateError('synthetic-private-id secret detail'), 'validation', 'GateError'),
            (subprocess.TimeoutExpired('synthetic-private-id', 1), 'timeout', 'TimeoutExpired'),
            (subprocess.CalledProcessError(1, ['synthetic-private-id']), 'native-failure', 'CalledProcessError'),
            (json.JSONDecodeError('synthetic-private-id', 'private body', 0), 'invalid-response', 'JSONDecodeError'),
        ]
        for error, reason, name in cases:
            with self.subTest(reason=reason):
                def fail_plan(request, *args):
                    if args == ('--plan',) and error is not None:
                        raise error
                    return native(request, *args)
                self.ledger.connector_errors.clear()
                public, log = [], io.StringIO()
                with patch.object(n, 'call_native', side_effect=fail_plan), \
                     patch.object(n, 'MAX_JSON', 1024 if error is None else n.MAX_JSON), \
                     patch('managed.run_log.OUTPUT') as output, redirect_stderr(log):
                    output.get.return_value = public.append
                    self.run_chain()
                expected = {'error': name, 'reason': reason}
                public = [line for line in public if line.startswith('note-chain-unavailable ')]
                self.assertEqual(public, ['note-chain-unavailable ' + n.canonical(expected)])
                lines = [line for line in log.getvalue().splitlines() if line.startswith('note-chain-unavailable ')]
                self.assertEqual(lines, public)
                self.assertEqual(self.ledger.connector_errors, [{'connector': 'note-chain', **expected}])
                self.assertEqual(self.ledger.tasks.all(), before)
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
        row = self.ledger.tasks.get(row['id'])
        data = {key: value for key, value in row['data'].items() if key != 'review'}
        self.ledger.tasks.update(row['id'], row['revision'], 'queued', data)
        self.assertEqual(n.refusal_counts(self.ledger.tasks)['prior-work'], 0)

    def test_refusal_status_projects_production_count_of_large_cached_results(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        row = self.setup_chain(prior_text=None)
        self.run_chain()
        cache = json.loads(self.ledger.tasks.db.execute(
            "SELECT payload FROM pipeline_state WHERE key=?", ('note-chain-blocked:' + row['id'],)).fetchone()[0])
        row = self.ledger.tasks.get(row['id'])
        row['data']['result']['report'] = 'Synthetic large cached report ' + 'r' * (64 * 1024)
        row['data']['thread_inputs'] = {'context': 'Synthetic thread ' + 't' * (16 * 1024)}
        cache['result_hash'] = digest(row['data']['result'])
        records = [{'id': f'synthetic-refusal-{i}', 'payload': n.canonical(cache)} for i in range(6707)]
        tasks = SimpleNamespace(db=Mock(), get=lambda task_id: {**row, 'id': task_id})
        tasks.db.execute.return_value = records
        native = n.call_native
        def checked(request, *args, **kwargs):
            self.assertLess(len(n.canonical(request).encode()), 16 * 1024 * 1024)
            self.assertNotIn(row['data']['result']['report'], n.canonical(request))
            return native(request, *args, **kwargs)
        with patch.object(n, 'call_native', side_effect=checked):
            self.assertEqual(n.refusal_counts(tasks)['prior-work'], 6707)
        row['data']['result']['report'] += ' changed'
        self.assertEqual(n.refusal_counts(tasks)['prior-work'], 0)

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
