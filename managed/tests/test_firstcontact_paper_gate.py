"""Synthetic paper-level admission and legacy delivery regression cases."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from fixture_config import use_example_config
from managed import control, delivery, firstcontact_history, local_run, mailbox, pipeline
from managed.queue import GateError, Queue
from test_firstcontact_history import HistoryGraph, addr
from test_tasks import CMA, Releases, request, use_fixture_workflow_revisions


VECTORS = Path(__file__).resolve().parents[2] / 'rust/vectors/firstcontact_paper_gate.json'


class ReadOnlyGraph(HistoryGraph):
    def request(self, path, method='GET', **kwargs):
        if method != 'GET':
            raise AssertionError('The paper gate must precede mailbox writes')
        if path.startswith('/me/messages/'):
            return super().request(path)
        return {'mail': 'sender@example.org'}


class PaperContactGateTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / 'tables').mkdir()
        self.vectors = json.loads(VECTORS.read_text())
        self.contacts = copy.deepcopy(self.vectors['tables']['contacts']['contacts'])
        self.refusals = []
        self.write_tables()
        self.folder = self.root / 'ledger'
        self.folder.mkdir()
        self.ledger = control.Ledger(Releases(), self.folder)
        self.addCleanup(self.ledger.tasks.close)
        self.cma = CMA()
        self.graph = ReadOnlyGraph()
        self.box = mailbox.GraphMailbox(self.graph, {'account': 'sender@example.org', 'reconciled': True})
        self.box.verify_owner = Mock(wraps=self.box.verify_owner)
        self.box.submit = Mock(side_effect=AssertionError('Unexpected send'))
        self.box.save_draft = Mock(side_effect=AssertionError('Unexpected draft'))
        self.cfg = {'paused': False, 'kinds': {'firstcontact': True}, 'max_active': 4, 'agent_template': {}}
        self.enterContext(patch.object(control, 'ROOT', self.root))

    def write_tables(self):
        for name, rows in [('contacts', self.contacts), ('refusals', self.refusals)]:
            (self.root / 'tables' / (name + '.json')).write_text(json.dumps({name: rows}))

    def stage_group(self, missing_address=False):
        authors = [{'emails': [{'email': p['email']}]} for p in self.contacts]
        if missing_address:
            authors.append({'name': 'Dara Rowan', 'emails': [], 'email_omission_reason': 'No verified address'})
        note = {'request': {'inputs': {'pipeline': {'result_id': 'invented-paper'}}},
                'data': {'result': {'author_contacts': authors}}}
        recipients, excluded = pipeline.outreach_recipients(note, self.contacts, self.root)
        req = request('invented-group', recipients[0]['contact_id'], 'firstcontact')
        addresses = [p['email'] for p in recipients]
        req['inputs'] = {'automation_contract': 1, 'recipient_emails': addresses,
                         'owner_ids': [p['contact_id'] for p in recipients],
                         'to': addresses[:1], 'cc': addresses[1:], 'excluded_recipients': excluded}
        return self.ledger.tasks.add(req)

    def tick(self, row):
        control.advance(self.ledger, self.cma, self.cfg, self.folder, mailbox=self.box)
        delivery.advance(self.ledger, self.cfg, self.root, self.box)
        return self.ledger.tasks.get(row['id'])

    def assert_held(self, row, ids=('invented-alden',)):
        self.assertEqual(row['state'], 'held')
        self.assertEqual(row['data']['reason'], 'paper-author-already-contacted')
        self.assertEqual(row['data']['excluded_contact_ids'], list(ids))
        self.assertFalse(self.cma.creates)
        self.box.submit.assert_not_called()
        self.box.save_draft.assert_not_called()

    def history_message(self, folder='inbox'):
        return {'id': 'invented-message', 'internetMessageId': '<invented-message@example.org>',
                'conversationId': 'invented-thread', 'subject': 'Invented paper',
                'from': addr('alden-alias@example.org' if folder == 'inbox' else 'sender@example.org'),
                'toRecipients': [addr('sender@example.org' if folder == 'inbox' else 'alden-alias@example.org')],
                'ccRecipients': [], 'isDraft': folder == 'drafts',
                'receivedDateTime': '2026-12-01T00:00:00Z', 'bodyPreview': 'Invented correspondence'}

    def test_shared_rust_python_policy_cases(self):
        for case in self.vectors['cases']:
            with self.subTest(case=case['name']):
                tables = case.get('tables', self.vectors['tables'])
                self.contacts = tables['contacts']['contacts']
                self.refusals = tables['refusals']['refusals']
                self.write_tables()
                (self.root / 'tables/threads.json').write_text(json.dumps(tables.get('threads', {'lines': []})))
                self.assertEqual(firstcontact_history.paper_contact_hold(case['row'], self.root), case['expected'])

    def test_three_cold_authors_keep_original_to_cc_and_start(self):
        original = self.stage_group()
        row = self.tick(original)
        self.assertEqual(row['state'], 'running')
        self.assertEqual(row['request'], original['request'])
        self.assertEqual(row['request']['inputs']['to'], ['alden@example.org'])
        self.assertEqual(row['request']['inputs']['cc'], ['briar@example.org', 'celyn@example.org'])
        self.assertEqual(len(self.cma.creates), 1)
        self.assertTrue(row['data']['mailbox_history']['complete'])

    def test_malformed_queued_recipient_still_uses_the_existing_gate_hold(self):
        req = request('invented-malformed', 'invented-briar', 'firstcontact')
        req['inputs'] = {'recipient_emails': ['invalid-address']}
        row = self.tick(self.ledger.tasks.add(req))
        self.assertEqual(row['state'], 'held')
        self.assertEqual(row['data']['reason'], 'Use a bare email address')
        self.assertFalse(self.cma.creates)
        self.box.verify_owner.assert_not_called()

    def test_registry_exclusion_holds_before_mailbox_reads_and_stays_held(self):
        self.contacts[0]['relationship'].update(last_sent='2026-12-01', last_sent_message_id='invented-prior')
        self.write_tables()
        original = self.stage_group()
        self.assertEqual(original['request']['inputs']['to'], ['briar@example.org'])
        row = self.tick(original)
        self.assert_held(row)
        self.assertEqual(row['request'], original['request'])
        self.assertEqual(self.graph.paths, [])
        self.box.verify_owner.assert_not_called()
        self.assertEqual(self.tick(row), row)

    def test_active_thread_exclusion_also_holds_the_paper(self):
        (self.root / 'tables/threads.json').write_text(json.dumps({'lines': [
            {'id': 'invented-thread', 'stage': 'exchange',
             'correspondent': {'email': 'alden-alias@example.org'}}]}))
        row = self.tick(self.stage_group())
        self.assert_held(row)
        self.assertEqual(row['request']['inputs']['excluded_recipients'][0]['thread_ids'], ['invented-thread'])

    def test_registry_correspondence_recorded_after_queueing_also_holds(self):
        original = self.stage_group()
        self.assertEqual(original['request']['inputs']['excluded_recipients'], [])
        self.contacts[0]['relationship'].update(last_sent='2026-12-01', last_sent_message_id='invented-prior')
        self.write_tables()
        self.assert_held(self.tick(original))
        self.assertEqual(self.graph.paths, [])

    def test_active_thread_recorded_after_queueing_also_holds(self):
        original = self.stage_group()
        (self.root / 'tables/threads.json').write_text(json.dumps({'lines': [
            {'id': 'invented-thread', 'stage': 'exchange',
             'co_correspondents': [{'email': 'alden-alias@example.org'}]}]}))
        self.assert_held(self.tick(original))
        self.assertEqual(self.graph.paths, [])

    def test_mailbox_message_or_draft_holds_before_claim(self):
        for folder in ('inbox', 'sentitems', 'drafts'):
            with self.subTest(folder=folder):
                row = self.stage_group()
                self.graph.rows[folder] = [self.history_message(folder)]
                row = self.tick(row)
                self.assert_held(row)
                self.assertTrue(row['data']['mailbox_history']['complete'])
                self.assertEqual(row['data']['mailbox_history']['messages'][0]['conversationId'], 'invented-thread')
                self.ledger.tasks.db.execute('DELETE FROM tasks')
                self.graph.rows[folder] = []

    def test_delivery_attempt_holds_even_without_a_mailbox_message(self):
        row = self.stage_group()
        packet = self.packet(['alden-alias@example.org'])
        queue = Queue(self.ledger.tasks.path, {'firstcontact': row['request']['workflow_hash']})
        try:
            queue.add('invented-prior-letter', packet)
            queue.db.execute('INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?)',
                ('invented-prior-letter', 'invented-attempt', 'microsoft-graph', 'send-unknown', 1, 1, 'invented-authority', '', ''))
            queue._event('invented-prior-letter', 'send-intent', {})
        finally:
            queue.close()
        # Admission reads prior attempts; delivery reconciliation remains separate.
        control.advance(self.ledger, self.cma, self.cfg, self.folder, mailbox=self.box)
        row = self.ledger.tasks.get(row['id'])
        self.assert_held(row)
        self.assertEqual(row['data']['mailbox_history']['attempts'][0]['key'], 'invented-attempt')

    def test_missing_verified_address_keeps_existing_eligible_author_behavior(self):
        row = self.tick(self.stage_group(missing_address=True))
        self.assertEqual(row['state'], 'running')
        self.assertEqual(row['request']['inputs']['recipient_emails'],
                         ['alden@example.org', 'briar@example.org', 'celyn@example.org'])

    def test_table_three_refusal_only_keeps_remaining_coauthors(self):
        self.refusals = [{'id': 'invented-refusal', 'name': 'Alden Rowan', 'active': True,
                          'emails': ['alden@example.org']}]
        self.write_tables()
        row = self.tick(self.stage_group())
        self.assertEqual(row['state'], 'running')
        self.assertEqual(row['request']['inputs']['to'], ['briar@example.org'])
        self.assertEqual(row['request']['inputs']['cc'], ['celyn@example.org'])

    def packet(self, recipients):
        packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        packet.update(sender='sender@example.org', to=recipients[:1], cc=recipients[1:])
        return packet

    def test_legacy_result_and_local_preparation_cannot_bypass_hold(self):
        case = next(c for c in self.vectors['cases'] if c['name'] == 'mailbox-inbox')
        row = self.stage_group()
        row = self.ledger.tasks.update(row['id'], row['revision'], 'running', case['row']['data'])
        result = {'schema_version': 1, 'task_id': row['id'], 'outcome': 'completed',
                  'report': 'Invented legacy cold letter', 'artifacts': [],
                  'packet': self.packet(['briar@example.org', 'celyn@example.org']),
                  'routing': {'mail': 'auto', 'questions': [], 'independent_submission': None}}
        with self.assertRaisesRegex(GateError, 'paper-author-already-contacted'):
            control.validate_result(result, row)
        result['packet'] = {'artifact': 'invented-letter.json'}
        result['artifacts'] = [{'name': 'invented-letter.json', 'role': 'mail-packet', 'bytes': 1,
                               'release_tag': 'outreach-task-' + row['id'], 'sha256': 'c' * 64}]
        with self.assertRaisesRegex(GateError, 'paper-author-already-contacted'):
            control.validate_result(result, row)
        with self.assertRaisesRegex(GateError, 'paper-author-already-contacted'):
            local_run.gates(row, self.ledger.tasks)

    def test_legacy_reviewed_row_stops_before_mailbox_adapter(self):
        # A restored review must not authorize the old coauthor-only behavior.
        case = next(c for c in self.vectors['cases'] if c['name'] == 'mailbox-inbox')
        row = self.stage_group()
        row = self.ledger.tasks.update(row['id'], row['revision'], 'awaiting-mailbox', {
            **case['row']['data'], 'result': {'packet': self.packet(['briar@example.org', 'celyn@example.org'])}})
        delivery.advance(self.ledger, self.cfg, self.root, self.box)
        self.assert_held(self.ledger.tasks.get(row['id']))

    def test_legacy_saved_draft_keeps_its_handle_for_read_only_reconciliation(self):
        case = next(c for c in self.vectors['cases'] if c['name'] == 'mailbox-inbox')
        row = self.stage_group()
        receipt = {'remote_id': 'invented-original-draft', 'saved_at': '2026-12-01T00:00:00Z'}
        row = self.ledger.tasks.update(row['id'], row['revision'], 'owner-draft', {
            **case['row']['data'], 'draft_receipt': receipt,
            'result': {'packet': self.packet(['briar@example.org', 'celyn@example.org'])}})
        self.box.message = Mock(return_value={'id': receipt['remote_id'], 'isDraft': True})
        delivery.advance(self.ledger, self.cfg, self.root, self.box)
        current = self.ledger.tasks.get(row['id'])
        self.assertEqual(current['state'], 'owner-draft')
        self.assertEqual(current['data']['reason'], 'paper-author-already-contacted')
        self.assertEqual(current['data']['draft_receipt'], receipt)
        self.box.message.assert_called_once_with(receipt['remote_id'])
        self.box.submit.assert_not_called()
        self.box.save_draft.assert_not_called()
        delivery.advance(self.ledger, self.cfg, self.root, self.box)
        self.assertEqual(self.ledger.tasks.get(row['id']), current)


def setUpModule():
    use_example_config()
