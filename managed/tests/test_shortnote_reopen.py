"""Run with python3.12 -m unittest discover -s managed/tests -p test_shortnote_reopen.py."""

import base64
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from managed import control, delivery, shortnote_reopen
from managed.queue import Queue, canonical, digest
from test_tasks import Releases, request


KEY = 'invented-review-key'
NOTE = 'shortnote-invented'
REASON = 'Credit the invented lemma and revise the abstract.'
ATTACHMENT = {'name': 'invented.pdf', 'content_b64': base64.b64encode(b'invented note').decode()}


def envelope(note, **changes):
    return control.sign_review({
        'schema_version': 1, 'action': 'shortnote-reopen', 'task_id': note['id'],
        'revision': note['revision'], 'request_hash': note['request_hash'],
        'result_hash': digest(note['data']['result']), 'reason': REASON, **changes,
    }, KEY)


class ShortnoteReopenTests(unittest.TestCase):
    def fixture(self, kind='shortnote', state='handoff-ready', verdict='PASS', inputs=None, **data):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        ledger = control.Ledger(Releases(), folder)
        ledger.releases.send_journal_assets = lambda: []
        self.addCleanup(ledger.tasks.close)
        note = ledger.tasks.add({**request(NOTE, kind=kind), 'inputs': inputs or {}})
        artifact = {'name': 'note.pdf', 'role': 'note-pdf',
                    'sha256': hashlib.sha256(b'invented note').hexdigest()}
        note = ledger.tasks.update(NOTE, note['revision'], state, {
            'review': {'verdict': verdict}, 'result': {'task_id': NOTE, 'artifacts': [artifact]}, **data})
        return ledger, note

    def add_linked(self, ledger, note, kind, state, link='pipeline', **data):
        value = request(kind + '-invented', kind=kind)
        result = note['data']['result']
        links = {
            'pipeline': {'pipeline': {'note_task_id': NOTE, 'note_result_hash': digest(result)}},
            'note': {'note': result},
            'note_sources': {'note_sources': [{'task_id': NOTE, 'result_hash': digest(result)}]},
            'attachment': {},
            'selected_inputs': {'selected_inputs': [{**result['artifacts'][0], 'release_tag': 'outreach-task-' + NOTE}]},
            'thread_inputs': {},
            'malformed': {},
        }
        if link == 'thread_inputs':
            data['thread_inputs'] = links['selected_inputs']
        row = ledger.tasks.add({**value, 'inputs': links[link]})
        return ledger.tasks.update(row['id'], row['revision'], state, data)

    def refused(self, ledger, value, message):
        before = list(ledger.tasks.db.iterdump())
        with self.assertRaisesRegex(ValueError, message):
            shortnote_reopen.ingest(ledger, value, KEY)
        self.assertEqual(list(ledger.tasks.db.iterdump()), before)

    def test_refuses_ineligible_note_and_stale_or_invalid_envelope(self):
        for changes in ({'kind': 'research'}, {'state': 'approved'}, {'verdict': 'HOLD'}):
            with self.subTest(changes=changes):
                ledger, note = self.fixture(**changes)
                self.refused(ledger, envelope(note), 'handoff-ready short note with PASS')
        ledger, note = self.fixture()
        for reason in (' ', '\u001c\u001d\u001e\u001f', 'é' * 301):
            self.refused(ledger, envelope(note, reason=reason), 'reason of 1 to 300')
        for change in ({'revision': 0}, {'result_hash': '0' * 64}, {'request_hash': '0' * 64}):
            self.refused(ledger, envelope(note, **change), 'request, revision or result changed')
        self.refused(ledger, {**envelope(note), 'reason': 'Edited after signing'}, 'signature')

    def test_refuses_successor(self):
        for data in ({'continuation_id': 'shortnote-invented-later'}, {}):
            ledger, note = self.fixture(**data)
            if not data:
                successor = request('shortnote-invented-later', kind='shortnote')
                successor['inputs'] = {'automation_parent': {
                    'task_id': NOTE, 'result_hash': digest(note['data']['result']), 'purpose': 'revision'}}
                ledger.tasks.add(successor)
            self.refused(ledger, envelope(note), 'no longer the head')

    def test_refuses_verified_or_started_mathesis_and_publication_evidence(self):
        for state, data in (
            ('verified', {}), ('handoff-ready', {'mathesis_delivery': {'phase': 'pending'}}),
            ('handoff-ready', {'mathesis_delivery': {'phase': 'conflict'}}),
            ('handoff-ready', {'mathesis_delivery': {'phase': 'delivered'}}),
        ):
            with self.subTest(state=state, data=data):
                ledger, note = self.fixture()
                self.add_linked(ledger, note, 'mathesis', state, **data)
                self.refused(ledger, envelope(note), 'Mathesis delivery has already started')
        for data in ({'doi': '10.5555/invented'}, {'publication_receipt': {'id': 'invented'}},
                     {'publication_loop': {'phase': 'queued'}}):
            ledger, note = self.fixture(**data)
            self.refused(ledger, envelope(note), 'public record or DOI|publication has already been queued')

    def test_checks_publication_release_for_exact_revision_at_ingest(self):
        raw = canonical({'id': 'invented-note', 'revision': 2}).encode()
        result = {'artifacts': [{'name': 'metadata.json', 'release_tag': 'outreach-task-' + NOTE,
                                  'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}]}
        ledger, note = self.fixture(result=result)
        release = {'assets': [], 'body': canonical({
            'schema_version': 'short-note-state.v1', 'id': 'invented-note',
            'versions': {'2': {'publication': {'id': 'invented'}, 'doi': '10.5555/invented'}}})}
        ledger.releases.repo = 'invented/fixture'
        def download(_row, name, folder, _remote):
            path = Path(folder) / name
            path.write_bytes(raw)
            return path
        with patch('managed.publication.download', side_effect=download), \
             patch('managed.publication.Publications') as gh:
            gh.return_value.release.return_value = release
            self.refused(ledger, envelope(note), 'public record or DOI')
            gh.return_value.release.assert_called_once_with('short-note-invented-note')
            from managed.publication import notes
            release['body'] = notes.w.INITIAL_NOTES
            release['assets'] = [{'name': notes.request_name({
                'schema_version': 'short-note-request.v1', 'id': 'invented-note',
                'action': 'publish', 'revision': 2})}]
            self.refused(ledger, envelope(note), 'publication has already been queued')

    def test_refuses_mail_delivery_journal_newer_than_the_snapshot(self):
        ledger, note = self.fixture()
        self.add_linked(ledger, note, 'reply', 'awaiting-mailbox')
        ledger.releases.send_journal_assets = lambda: [
            {'name': 'send-journal-invented.json', 'digest': 'sha256:' + 'a' * 64}]
        self.refused(ledger, envelope(note), 'Mail delivery journal needs reconciliation')

    def test_refuses_sent_reply_and_firstcontact_with_exact_reference_or_attachment(self):
        for kind, link in (('firstcontact', 'note_sources'), ('reply', 'attachment')):
            ledger, note = self.fixture()
            attachment = {'name': 'invented.pdf', 'content_b64': base64.b64encode(b'invented note').decode()}
            self.add_linked(ledger, note, kind, 'verified', link, sent_receipt={'remote_id': 'invented'},
                            result={'packet': {'attachments': [attachment]}})
            self.refused(ledger, envelope(note), 'Mail already sent')

    def test_closes_all_three_mathesis_link_shapes(self):
        for link, state in (('pipeline', 'queued'), ('note', 'revising'), ('note_sources', 'awaiting-review')):
            ledger, note = self.fixture()
            data = {} if state == 'queued' else {'cleanup': {'deleted': True}}
            row = self.add_linked(ledger, note, 'mathesis', state, link, **data)
            value = envelope(note)
            shortnote_reopen.ingest(ledger, value, KEY)
            later = ledger.tasks.get(row['id'])
            self.assertEqual(later['state'], 'superseded')
            self.assertEqual(later['data']['reason'], REASON)
            before = list(ledger.tasks.db.iterdump())
            shortnote_reopen.ingest(ledger, value, KEY)
            self.assertEqual(list(ledger.tasks.db.iterdump()), before)

    def test_delivery_sends_no_pending_letter_with_reopened_note(self):
        # Exercise the normal delivery entry point with a reviewed reply.
        from test_automation import AutomationTests, Mailbox

        harness = AutomationTests()
        harness.setUp()
        self.addCleanup(harness.doCleanups)
        self.addCleanup(harness.tearDown)
        ledger = harness.ledger
        tasks = ledger.tasks
        note = tasks.add(request(NOTE, kind='shortnote'))
        result = {'task_id': NOTE, 'outcome': 'completed', 'artifacts': [],
                  'formalization_gaps': [], 'value_assessment': {'verdict': 'incremental', 'reasons': 'Invented example.'}}
        note = tasks.update(NOTE, note['revision'], 'awaiting-review', {'result': result})
        review = control.sign_review({'binding': tasks.review_binding(note), 'reviewer': 'local-claude-loop',
                                       'verdict': 'PASS', 'reason': 'Invented check.', 'evidence_ref': 'invented:review'}, KEY)
        note = tasks.verdict(review, KEY)
        note = tasks.update(NOTE, note['revision'], 'handoff-ready', note['data'])
        reply = harness.add('reply-invented')
        reply_result = harness.result(reply)
        reply_result['note_sources'] = [{'task_id': NOTE, 'result_hash': digest(result)}]
        reply = harness.review(reply, reply_result)
        tasks.update(reply['id'], reply['revision'], 'awaiting-mailbox', reply['data'])
        ledger.releases.send_journal_assets = lambda: []
        shortnote_reopen.ingest(ledger, envelope(note), KEY)
        del ledger.releases.send_journal_assets
        mailbox = Mailbox()
        with patch('managed.control.workflow', return_value=reply['request']['workflow_hash']):
            delivery.advance(ledger, harness.cfg, harness.root, mailbox)
        self.assertEqual(mailbox.calls, [])
        self.assertFalse(tasks.delivery_attempted(reply['id']))
        self.assertIn('exact PASS', tasks.get(reply['id'])['data']['last_error'])

    def test_shared_reopen_cases(self):
        cases = json.loads((Path(__file__).resolve().parents[2] / 'rust/parity/shortnote_reopen.json').read_text())
        for case in cases:
            with self.subTest(case=case['name']):
                inputs = {'problem_id': 'invented-problem'} if case.get('later_problem') else {}
                ledger, note = self.fixture(inputs=inputs, **case.get('note', {}))
                tasks = ledger.tasks
                if inputs:
                    tasks.add({**request(NOTE + '-later', kind='shortnote'), 'inputs': inputs})
                if state := case.get('mathesis_state'):
                    child = self.add_linked(ledger, note, 'mathesis', state, **case.get('mathesis', {}))
                if state := case.get('mail_state'):
                    data = case.get('mail', {}).copy()
                    if case['link'] == 'attachment':
                        data['result'] = {'packet': {'attachments': [ATTACHMENT]}}
                    elif case['link'] == 'malformed':
                        data['result'] = {'packet': {'attachments': [{'content_b64': '?'}]}}
                    mail = self.add_linked(ledger, note, 'reply', state, case['link'], **data)
                    if 'item' in case or 'attempt' in case:
                        Queue(tasks.path, {'reply': mail['request']['workflow_hash']}, connection=tasks.db)
                        tasks.db.execute('INSERT INTO items VALUES(?,?,1,?,?)',
                                         (mail['id'], case.get('item', 'sending'), 'reply', ''))
                    if 'attempt' in case:
                        tasks.db.execute("INSERT INTO attempts VALUES(?,'invented','mail',?,1,1,'','','')",
                                         (mail['id'], case['attempt']))
                if case.get('barrier'):
                    tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('send-journal-quarantine:invented', '{}'))
                if case.get('selection'):
                    tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('publication-selection:invented',
                        canonical({'package_id': note['data']['result']['artifacts'][0]['sha256'],
                                   'decisions': {'doi': '10.5555/invented'}})))
                value = envelope(note)
                if 'error' in case:
                    self.refused(ledger, value, case['error'])
                    if case.get('retryable'):
                        with self.assertRaises(shortnote_reopen.Retryable):
                            shortnote_reopen.ingest(ledger, value, KEY)
                    continue
                plan = shortnote_reopen.preflight(ledger, value, KEY)
                if 'mail_state' in case:
                    self.assertEqual(plan['mail_linked'], case['link'] != 'malformed')
                shortnote_reopen.ingest(ledger, value, KEY)
                self.assertEqual(tasks.get(NOTE)['state'], 'bounced')
                if 'mathesis_after' in case:
                    self.assertEqual(tasks.get(child['id'])['state'], case['mathesis_after'])
                if 'mail_after' in case:
                    self.assertEqual(tasks.get(mail['id'])['state'], case['mail_after'])
                    if case['link'] == 'attachment':
                        with self.assertRaisesRegex(ValueError, 'needs a fresh PASS'):
                            shortnote_reopen.attachment_gate(tasks, data['result']['packet'])

    def test_waits_for_journal_without_consuming_control(self):
        ledger, note = self.fixture()
        self.add_linked(ledger, note, 'reply', 'awaiting-mailbox')
        journal = {'id': 77, 'name': 'send-journal-invented.json', 'digest': 'sha256:' + 'a' * 64}
        value = envelope(note)
        name = 'shortnote-reopen-' + digest(value) + '.json'
        ledger.releases.assets[name] = canonical(value).encode()
        del ledger.releases.send_journal_assets
        for _ in range(3):
            self.assertIn('journal is unavailable', ledger.ingest(KEY)[0]['error'])
        ledger.releases.send_journal_assets = Mock(side_effect=RuntimeError('invented read failure'))
        for _ in range(3):
            self.assertIn('journal is unavailable', ledger.ingest(KEY)[0]['error'])
        ledger.releases.send_journal_assets = lambda: [journal]
        for _ in range(3):
            self.assertIn('needs reconciliation', ledger.ingest(KEY)[0]['error'])
        self.assertEqual(control.ingest_rejections(ledger.tasks), {})
        self.assertEqual(ledger.tasks.get(NOTE)['state'], 'handoff-ready')
        ledger.receipt_input(journal)
        cma = {**journal, 'id': 78, 'name': 'cma-journal-invented.json'}
        ledger.receipt_input(cma)
        self.assertEqual(ledger.ingest(KEY), [])
        self.assertEqual(ledger.tasks.get(NOTE)['state'], 'bounced')
        self.assertIn(control.input_identity(journal), ledger.ingestion_receipts())
        self.assertIn(control.input_identity(cma), ledger.ingestion_receipts())

    def test_inherited_attachment_blocks_send_and_draft_save(self):
        from test_automation import AutomationTests, Mailbox

        for state, route in (('awaiting-mailbox', 'auto'), ('owner-draft', 'owner')):
            with self.subTest(state=state):
                harness = AutomationTests()
                harness.setUp()
                self.addCleanup(harness.doCleanups)
                self.addCleanup(harness.tearDown)
                ledger = harness.ledger
                tasks = ledger.tasks
                note = tasks.add(request(NOTE, kind='shortnote'))
                note = tasks.update(NOTE, note['revision'], 'handoff-ready', {
                    'review': {'verdict': 'PASS'}, 'result': {
                        'artifacts': [{'name': 'note.pdf', 'sha256': hashlib.sha256(b'invented note').hexdigest()}],
                    },
                })
                shortnote_reopen.ingest(ledger, envelope(note), KEY)
                # The new reply did not exist when the note was reopened.
                reply = harness.add('reply-invented', user_decision_ever=route == 'owner')
                result = harness.result(reply, route=route)
                result['packet']['attachments'] = [{**ATTACHMENT, 'media_type': 'application/pdf'}]
                reply = harness.review(reply, result)
                tasks.update(reply['id'], reply['revision'], state, reply['data'])
                mailbox = Mailbox()
                with patch('managed.control.workflow', return_value=reply['request']['workflow_hash']):
                    delivery.advance(ledger, harness.cfg, harness.root, mailbox)
                self.assertEqual((mailbox.calls, mailbox.saved), ([], []))
                self.assertFalse(tasks.delivery_attempted(reply['id']))
                self.assertIn('needs a fresh PASS', tasks.get(reply['id'])['data']['last_error'])

    def test_inherited_attachment_blocks_replacement_draft(self):
        from test_draft_revision import DraftRevisionTests

        harness = DraftRevisionTests()
        harness.setUp()
        self.addCleanup(harness.doCleanups)
        ledger = harness.ledger
        tasks = ledger.tasks
        note = tasks.add(request(NOTE, kind='shortnote'))
        note = tasks.update(NOTE, note['revision'], 'handoff-ready', {
            'review': {'verdict': 'PASS'}, 'result': {'artifacts': [
                {'name': 'note.pdf', 'sha256': hashlib.sha256(b'invented note').hexdigest()},
            ]},
        })
        shortnote_reopen.ingest(ledger, envelope(note), KEY)
        replacement = {**harness.new_packet, 'attachments': [{**ATTACHMENT, 'media_type': 'application/pdf'}]}
        harness.stage(harness.envelope(replacement))
        harness.tick()
        harness.assert_no_writes()
        self.assertIn('needs a fresh PASS', harness.row()['data']['last_error'])

    def test_shared_artifacts_require_a_current_pass(self):
        def artifact(name, raw):
            return {'name': name, 'sha256': hashlib.sha256(raw).hexdigest()}

        lean = b'theorem invented : True := trivial\n'
        pdf = b'invented note'
        obsolete = b'obsolete invented file'
        files = [artifact('note.pdf', pdf), artifact('proof.lean', lean),
                 artifact('obsolete.pdf', obsolete)]
        for relationship, state, shared in (
            ('revision', 'handoff-ready', [artifact('proof.lean', lean), artifact('new.pdf', b'revised')]),
            ('revision', 'approved', [artifact('note.pdf', pdf)]),
            ('other', 'verified', [artifact('shared.pdf', pdf)]),
        ):
            with self.subTest(relationship=relationship, state=state):
                ledger, note = self.fixture(result={'task_id': NOTE, 'artifacts': files})
                shortnote_reopen.ingest(ledger, envelope(note), KEY)
                tasks = ledger.tasks
                inputs = {}
                if relationship == 'revision':
                    inputs['automation_parent'] = {'task_id': NOTE, 'purpose': 'revision',
                                                   'result_hash': digest(note['data']['result'])}
                successor = tasks.add({**request(NOTE + '-later', kind='shortnote'), 'inputs': inputs})
                result = {'task_id': successor['id'], 'outcome': 'completed', 'artifacts': shared,
                          'formalization_gaps': [], 'value_assessment': {'verdict': 'incremental',
                                                                       'reasons': 'Invented check.'}}
                successor = tasks.update(successor['id'], successor['revision'], 'awaiting-review',
                                         {'result': result})
                review = control.sign_review({'binding': tasks.review_binding(successor),
                                              'reviewer': 'local-claude-loop', 'verdict': 'PASS',
                                              'reason': 'Invented check.', 'evidence_ref': 'invented:review'}, KEY)
                successor = tasks.verdict(review, KEY)
                successor = tasks.update(successor['id'], successor['revision'], state, successor['data'])
                raw = lean if shared[0]['name'] == 'proof.lean' else pdf
                packet = {'attachments': [{'name': 'attachment', 'content_b64': base64.b64encode(raw).decode()}]}
                shortnote_reopen.attachment_gate(tasks, packet)
                with self.assertRaisesRegex(ValueError, 'needs a fresh PASS'):
                    shortnote_reopen.attachment_gate(tasks, {'attachments': [
                        {'name': 'obsolete.pdf', 'content_b64': base64.b64encode(obsolete).decode()}]})
                tasks.update(successor['id'], successor['revision'], state,
                             {**successor['data'], 'result': {**result, 'report': 'Changed after review'}})
                with self.assertRaisesRegex(ValueError, 'needs a fresh PASS'):
                    shortnote_reopen.attachment_gate(tasks, packet)

    def test_attachment_gate_skips_native_for_unrelated_hashes(self):
        ledger, note = self.fixture()
        with patch.object(shortnote_reopen, 'native') as native, \
             patch.object(shortnote_reopen, '_attachment') as attachment:
            shortnote_reopen.attachment_gate(ledger.tasks, {'attachments': [ATTACHMENT]})
            native.assert_not_called()
            attachment.assert_not_called()
        shortnote_reopen.ingest(ledger, envelope(note), KEY)
        with patch.object(shortnote_reopen, 'native') as native:
            shortnote_reopen.attachment_gate(ledger.tasks, {'attachments': [
                {'name': 'unrelated.pdf', 'content_b64': base64.b64encode(b'unrelated').decode()}]})
            native.assert_not_called()

    def test_pending_execution_refuses_before_fingerprinting_attachments(self):
        ledger, note = self.fixture()
        self.add_linked(ledger, note, 'reply', 'awaiting-mailbox', 'attachment',
                        result={'packet': {'attachments': [ATTACHMENT]}})
        self.add_linked(ledger, note, 'firstcontact', 'awaiting-mailbox', 'attachment',
                        result={'packet': {'attachments': [ATTACHMENT]}})
        self.add_linked(ledger, note, 'mathesis', 'running', agent_id='invented-agent')
        with patch('managed.note_chain._attachment') as attachment:
            with self.assertRaisesRegex(shortnote_reopen.Retryable, 'execution needs reconciliation'):
                shortnote_reopen.ingest(ledger, envelope(note), KEY)
            attachment.assert_not_called()

    def test_publication_checkpoint_fences_requests_and_drafts(self):
        from managed.publication import notes

        for kind, phase in (('shortnote', 'preparing'), ('mathesis', 'pending')):
            with self.subTest(kind=kind):
                checkpoint = {'publication_loop': {'note_id': 'invented-checkpoint', 'revision': 2, 'phase': phase}}
                ledger, note = self.fixture(**(checkpoint if kind == 'shortnote' else {}))
                if kind == 'mathesis':
                    self.add_linked(ledger, note, kind, 'handoff-ready', cleanup={'deleted': True}, **checkpoint)
                ledger.releases.repo = 'invented/fixture'
                value = envelope(note)
                name = 'shortnote-reopen-' + digest(value) + '.json'
                ledger.releases.assets[name] = canonical(value).encode()
                with patch('managed.publication.Publications') as gh:
                    read = gh.return_value.release
                    read.side_effect = RuntimeError('invented release failure')
                    for _ in range(3):
                        self.assertIn('publication evidence is unavailable', ledger.ingest(KEY)[0]['error'])
                    self.assertEqual(control.ingest_rejections(ledger.tasks), {})
                    read.side_effect = None
                    read.return_value = {'assets': [], 'body': canonical({
                        'schema_version': 'short-note-state.v1', 'id': 'invented-checkpoint',
                        'versions': {'2': {'record_id': 77}}})}
                    self.refused(ledger, value, 'public record or DOI')
                    read.assert_called_with('short-note-invented-checkpoint')
                    read.return_value = {'id': 77, 'body': notes.w.INITIAL_NOTES, 'assets': []}
                    gh.return_value.run.return_value = canonical([[], [{'name': notes.request_name({
                        'schema_version': 'short-note-request.v1', 'id': 'invented-checkpoint',
                        'action': 'publish', 'revision': 2})}]]).encode()
                    self.refused(ledger, value, 'publication has already been queued')
                    read.return_value = None
                    self.assertEqual(ledger.ingest(KEY), [])
