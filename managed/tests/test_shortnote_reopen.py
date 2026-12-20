import base64
import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from managed import control, delivery, shortnote_reopen
from managed.queue import canonical, digest
from test_tasks import Releases, request


KEY = 'invented-review-key'
NOTE = 'shortnote-invented'
REASON = 'Credit the invented lemma and revise the abstract.'


def envelope(note, **changes):
    return control.sign_review({
        'schema_version': 1, 'action': 'shortnote-reopen', 'task_id': note['id'],
        'revision': note['revision'], 'request_hash': note['request_hash'],
        'result_hash': digest(note['data']['result']), 'reason': REASON, **changes,
    }, KEY)


class ShortnoteReopenTests(unittest.TestCase):
    def fixture(self, kind='shortnote', state='handoff-ready', verdict='PASS', **data):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        ledger = control.Ledger(Releases(), folder)
        self.addCleanup(ledger.tasks.close)
        note = ledger.tasks.add(request(NOTE, kind=kind))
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
        }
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
        for reason in (' ', 'é' * 301):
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
            row = self.add_linked(ledger, note, 'mathesis', state, link)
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
        shortnote_reopen.ingest(ledger, envelope(note), KEY)
        mailbox = Mailbox()
        with patch('managed.control.workflow', return_value=reply['request']['workflow_hash']):
            delivery.advance(ledger, harness.cfg, harness.root, mailbox)
        self.assertEqual(mailbox.calls, [])
        self.assertFalse(tasks.delivery_attempted(reply['id']))
        self.assertIn('exact PASS', tasks.get(reply['id'])['data']['last_error'])
