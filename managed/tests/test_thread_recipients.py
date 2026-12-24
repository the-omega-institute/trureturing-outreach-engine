"""Mailbox evidence permits only the documented reply recipient exceptions."""
import copy
import hmac
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from fixture_config import use_example_config
from managed import automation, control, delivery, mailbox, owner_drafts, registry, thread_staging
from managed.queue import canonical, digest
from managed.tasks import newer_reply
from managed.transports import Readback, Submission
import test_automation as scenarios
from test_review_binding import sign


def participant(address, name=''):
    return {'emailAddress': {'address': address, 'name': name}}


def incoming(text='', cc=()):
    return {'id': 'graph-in', 'internetMessageId': '<inbound-1>',
            'conversationId': 'thread-1', 'isDraft': False,
            'receivedDateTime': '2026-11-02T01:00:00Z',
            'from': participant('author@example.invalid', 'Author Example'),
            'toRecipients': [participant('sender@example.invalid')],
            'ccRecipients': [participant(a, 'Colleague Example') for a in cc],
            'body': {'contentType': 'text', 'content': text}}


class ReplyRecipientTests(unittest.TestCase):
    def setUp(self):
        self.graph = Mock()
        self.graph.request.return_value = {'mail': 'sender@example.invalid'}
        self.box = mailbox.GraphMailbox(self.graph, {'account': 'sender@example.invalid', 'reconciled': True})
        self.packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        self.packet.update(kind='reply', thread_id='thread-1', latest_inbound_message_id='<inbound-1>')

    def check(self, latest, to=None, cc=None, older=(), latest_sent=None):
        self.graph.pages.return_value = [*older, latest]
        packet = {**self.packet, 'to': to or self.packet['to'], 'cc': cc or []}
        inputs = {'latest_sent_message_id': latest_sent} if latest_sent else {}
        return self.box.preflight(packet, {'inputs': inputs})

    def test_body_address_can_be_added_with_evidence(self):
        policy = self.check(incoming('Please include Student Example <student@example.invalid>.'),
                            cc=['student@example.invalid'])
        exception = policy['recipient_exception']
        self.assertEqual(exception['added'], ['student@example.invalid'])
        self.assertEqual(exception['replaced'], [])
        self.assertEqual(exception['internet_message_id'], '<inbound-1>')

    def test_explicit_sender_redirect_preserves_every_other_recipient(self):
        for text in ('Please forward the archive to me at alternate@example.invalid.',
                     'Please reply to alternate@example.invalid instead.',
                     'Please use alternate@example.invalid instead.',
                     'Could you send future replies to alternate@example.invalid?',
                     'Please reply at alternate@example.invalid.'):
            with self.subTest(text=text):
                policy = self.check(incoming(text, ['colleague@example.invalid']),
                                    to=['alternate@example.invalid'], cc=['colleague@example.invalid'])
                self.assertEqual(policy['recipient_exception']['replaced'], ['author@example.invalid'])

    def test_arbitrary_extra_historical_address_and_substring_are_rejected(self):
        older = {**incoming(), 'id': 'older', 'internetMessageId': '<older>',
                 'receivedDateTime': '2026-11-01T01:00:00Z',
                 'ccRecipients': [participant('extra@example.invalid')]}
        for text in ('No additional recipients.', 'Use notextra@example.invalid.',
                     'Use extra@evil.other.example.invalid.'):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, 'Reply-all'):
                self.check(incoming(text), cc=['extra@example.invalid'], older=[older])

    def test_person_we_addressed_earlier_in_thread_may_be_readded(self):
        ours = {**incoming(), 'id': 'ours', 'internetMessageId': '<ours>',
                'receivedDateTime': '2026-10-31T01:00:00Z', 'sentDateTime': '2026-10-31T01:00:00Z',
                'from': participant('sender@example.invalid'),
                'toRecipients': [participant('author@example.invalid')],
                'ccRecipients': [participant('coauthor@example.invalid')]}
        policy = self.check(incoming('Thanks.'), cc=['coauthor@example.invalid'], older=[ours], latest_sent='<ours>')
        self.assertEqual(policy['recipient_exception']['added'], ['coauthor@example.invalid'])
        self.assertEqual(policy['recipient_exception']['basis'], 'earlier-sent-in-thread')
        with self.assertRaisesRegex(ValueError, 'Reply-all'):
            self.check(incoming('Thanks.'), cc=['coauthor@example.invalid', 'stranger@example.invalid'],
                       older=[ours], latest_sent='<ours>')

    def test_team_address_may_be_copied(self):
        self.box.settings['team_addresses'] = ['coauthor@team.example.invalid']
        policy = self.check(incoming('Thanks.'), cc=['coauthor@team.example.invalid'])
        self.assertEqual(policy['recipient_exception']['added'], ['coauthor@team.example.invalid'])
        with self.assertRaisesRegex(ValueError, 'Reply-all'):
            self.check(incoming('Thanks.'), cc=['coauthor@team.example.invalid', 'stranger@example.invalid'])

    def test_body_mention_does_not_authorize_dropping_sender_or_corecipient(self):
        for to, cc in [(['alternate@example.invalid'], ['colleague@example.invalid']),
                       (['author@example.invalid'], ['alternate@example.invalid'])]:
            with self.subTest(to=to), self.assertRaisesRegex(ValueError, 'Reply-all'):
                self.check(incoming('An address: alternate@example.invalid.', ['colleague@example.invalid']), to, cc)

    def test_negative_request_or_address_prefix_does_not_redirect_sender(self):
        for text in ('Do not reply to alternate@example.invalid.',
                     'Please do not reply to alternate@example.invalid.',
                     'Please reply to alternate@evil.other.example.invalid. Also alternate@example.invalid.'):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, 'Reply-all'):
                self.check(incoming(text), to=['alternate@example.invalid'])

    def test_body_of_an_older_message_cannot_authorize_addition(self):
        older = {**incoming('Please include extra@example.invalid.'), 'id': 'older',
                 'internetMessageId': '<older>', 'receivedDateTime': '2026-11-01T01:00:00Z'}
        with self.assertRaisesRegex(ValueError, 'Reply-all'):
            self.check(incoming(), cc=['extra@example.invalid'], older=[older])


class DeliveryThreadRecipientTests(unittest.TestCase):
    tearDown = scenarios.AutomationTests.tearDown
    tables = scenarios.AutomationTests.tables
    add = scenarios.AutomationTests.add
    result = scenarios.AutomationTests.result
    review = scenarios.AutomationTests.review
    route = scenarios.AutomationTests.route

    def setUp(self):
        scenarios.AutomationTests.setUp(self)
        self.tables('positive', {'entries': []})
        self.tables('submissions', {'schema_version': 1, 'updated_on': '2026-11-02',
                                  'scope': 'independent-team',
                                  'verification': {'mailbox_check': 'saved-evidence-only'}, 'papers': []})

    def run_delivery(self, route='owner', refused=False, tampered=False):
        row = self.add()
        result = self.result(row, route=route)
        result['packet']['cc'] = ['student@example.invalid']
        reviewed = self.review(row, result)
        self.route()
        latest = incoming('Please include Student Example <student@example.invalid>.')
        graph = Mock()
        graph.request.return_value = {'mail': result['packet']['sender']}
        graph.pages.return_value = [latest]
        box = mailbox.GraphMailbox(graph, {'account': result['packet']['sender'], 'reconciled': True})
        box.save_draft = Mock(return_value={'remote_id': 'draft', 'content_hash': digest(result['packet'])})
        box.submit = Mock(return_value=Submission('accepted'))
        # Exercise the ordinary queue transport with the real mailbox preflight.
        box.submit_tracked = None
        box.drafts_for = Mock(return_value=[])
        if refused:
            self.tables('refusals', {'refusals': [{'id': 'stop', 'active': True, 'name': 'Student Example',
                                                 'emails': ['student@example.invalid']}]})
        if tampered:
            current = self.ledger.tasks.get(row['id'])
            data = copy.deepcopy(current['data'])
            data['result']['packet']['body'] += '\nChanged after PASS.'
            self.ledger.tasks.update(row['id'], current['revision'], current['state'], data)
        delivery.advance(self.ledger, self.cfg, self.root, box)
        return self.ledger.tasks.get(row['id']), reviewed, box

    def check_delivery(self, route):
        row, reviewed, box = self.run_delivery(route)
        self.assertNotIn('last_error', row['data'])
        self.assertEqual(row['data']['result'], reviewed['data']['result'])
        self.assertEqual(row['data']['review'], reviewed['data']['review'])
        self.assertEqual(row['data']['recipient_exception']['added'], ['student@example.invalid'])
        self.assertEqual(box.save_draft.call_count if route == 'owner' else box.submit.call_count, 1)
        contact = next(r for r in registry.read(self.root, 'contacts')['contacts']
                       if r['email'] == 'student@example.invalid')
        self.assertEqual(contact['name'], 'Student Example')
        self.assertEqual(contact['identity_evidence'], 'mail-thread')
        self.assertFalse(contact['salutation']['verified'])

    def test_owner_draft_registers_and_records_without_changing_pass(self):
        self.check_delivery('owner')

    def test_automatic_send_registers_and_records_without_changing_pass(self):
        self.check_delivery('auto')

    def test_refusal_and_changed_packet_still_block_mail(self):
        row, _, box = self.run_delivery(refused=True)
        self.assertEqual(row['data']['last_error'], 'Recipient has an active table-3 boundary')
        self.assertIn('delivery_blocker', row['data'])
        box.save_draft.assert_not_called()
        box.submit.assert_not_called()

    def test_refusal_still_blocks_automatic_send(self):
        row, _, box = self.run_delivery(route='auto', refused=True)
        self.assertEqual(row['data']['last_error'], 'Recipient has an active table-3 boundary')
        self.assertIn('delivery_blocker', row['data'])
        box.submit.assert_not_called()

    def test_changed_packet_cannot_use_exact_pass(self):
        row, _, box = self.run_delivery(tampered=True)
        self.assertIn('review', row['data']['last_error'])
        box.save_draft.assert_not_called()
        box.submit.assert_not_called()


class ReconcileThreadRecipientTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'tables').mkdir()
        registry.write(self.root, 'contacts', {'contacts': []})
        registry.write(self.root, 'refusals', {'refusals': []})
        registry.write(self.root, 'positive', {'entries': []})
        registry.write(self.root, 'submissions', {
            'schema_version': 1, 'updated_on': '2026-11-02', 'scope': 'independent-team',
            'verification': {'mailbox_check': 'saved-evidence-only'}, 'papers': []})

    def work(self):
        latest = incoming('Please include Student Example <student@example.invalid>.', ['copied@example.invalid'])
        sent = {**latest, 'id': 'graph-sent', 'internetMessageId': '<sent>',
                'from': participant('sender@example.invalid'), 'body': {'contentType': 'text', 'content': ''},
                'toRecipients': [participant('former@example.invalid', 'Former Example')], 'ccRecipients': []}
        other = {**sent, 'conversationId': 'other-thread',
                 'toRecipients': [participant('unrelated@example.invalid')]}
        packet = {'kind': 'reply', 'sender': 'sender@example.invalid', 'to': ['author@example.invalid'],
                  'cc': ['copied@example.invalid', 'former@example.invalid', 'student@example.invalid',
                         'unrelated@example.invalid'], 'thread_id': 'thread-1',
                  'latest_inbound_message_id': '<inbound-1>'}
        task = {'id': 'reply-test', 'kind': 'reply',
                'request': {'inputs': {'thread': [sent, other, latest]}}, 'result': {'packet': packet}}
        update = {'task_id': 'reply-test', 'incoming': {
            'email': 'author@example.invalid', 'at': latest['receivedDateTime'],
            'message_id': '<inbound-1>', 'evidence_ref': 'graph:inbox:graph-in'},
            'subject': 'Synthetic incoming message', 'registry_patch': None}
        return {'affairs_tasks': [task], 'registry_updates': [update]}

    def test_reconcile_uses_from_to_cc_sent_and_body_with_no_public_url(self):
        work = self.work()
        before = (self.root / 'tables/contacts.json').read_bytes()
        registry.reconcile(work, root=self.root)
        self.assertEqual((self.root / 'tables/contacts.json').read_bytes(), before)
        report = registry.reconcile(work, apply=True, root=self.root)
        self.assertEqual(report['applied']['contacts'], 4)
        self.assertEqual(report['applied']['events'], 1)
        contacts = registry.read(self.root, 'contacts')['contacts']
        self.assertEqual({r['email'] for r in contacts}, {'author@example.invalid', 'copied@example.invalid',
                                                       'former@example.invalid', 'student@example.invalid'})
        for row in contacts:
            self.assertEqual(row['identity_evidence'], 'mail-thread')
            self.assertIn(row['mail_thread_evidence']['message_id'], {'graph-in', 'graph-sent'})
            self.assertIsNone(row['salutation']['title'])
        registry.reconcile(work, apply=True, root=self.root)
        self.assertEqual(registry.read(self.root, 'contacts')['contacts'], contacts)

    def test_public_identity_evidence_retains_its_verified_title(self):
        work = self.work()
        work['registry_updates'][0]['registry_patch'] = {
            'incoming_summary': 'They asked to include a student.', 'praise': [], 'refusal': None,
            'new_contact': {'name': 'Author Example', 'title': 'Professor', 'affiliation': 'Example University',
                            'title_evidence_url': 'https://example.invalid/profile',
                            'evidence_url': 'https://example.invalid/profile'}}
        registry.reconcile(work, apply=True, root=self.root)
        author = next(r for r in registry.read(self.root, 'contacts')['contacts']
                      if r['email'] == 'author@example.invalid')
        self.assertEqual(author['salutation']['title'], 'Professor')
        self.assertTrue(author['salutation']['verified'])

    def test_hydrated_evidence_survives_inventory_without_duplicate_thread_bodies(self):
        work = self.work()
        task = work['affairs_tasks'][0]
        hydrated = task['request']['inputs']
        row = {**task, 'request': {'inputs': {}}, 'data': {'thread_inputs': hydrated, 'result': task['result']}}
        contacts = registry.reply_mail_thread_contacts(row)
        work['registry_updates'][0]['mail_thread_contacts'] = contacts
        task['request']['inputs'] = {}
        report = registry.reconcile(work, apply=True, root=self.root)
        self.assertEqual(report['applied']['contacts'], 4)
        self.assertEqual(report['applied']['events'], 1)
        self.assertFalse(any('body' in c for c in contacts))


def setUpModule():
    use_example_config()


if __name__ == '__main__':
    unittest.main()


class NewerElsewhereTests(unittest.TestCase):
    """A reply is blocked when the recipient wrote again in another conversation."""

    def setUp(self):
        self.graph = Mock()
        self.graph.request.return_value = {'mail': 'sender@example.invalid'}
        self.box = mailbox.GraphMailbox(self.graph, {'account': 'sender@example.invalid', 'reconciled': True,
                                                     'cross_conversation_guard': True})
        self.packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        self.packet.update(kind='reply', thread_id='thread-1', latest_inbound_message_id='<inbound-1>',
                           to=['author@example.invalid'], cc=[])

    def run_preflight(self, elsewhere):
        latest = incoming('Thanks.')
        def pages(url):
            if '/mailFolders/inbox/' in url:
                return [latest, *[r for r in elsewhere if r.get('_folder') == 'inbox']]
            if '/mailFolders/sentitems/' in url:
                return [r for r in elsewhere if r.get('_folder') == 'sentitems']
            if '/mailFolders/' in url:
                return []
            return [latest]
        self.graph.pages.side_effect = pages
        return self.box.preflight(self.packet, {'inputs': {}})

    def newer(self, at='2026-11-03T01:00:00Z'):
        return {**incoming('New questions.'), 'id': 'graph-new', 'internetMessageId': '<new>',
                'conversationId': 'thread-2', 'receivedDateTime': at, '_folder': 'inbox'}

    def test_unanswered_newer_message_in_other_conversation_blocks(self):
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.run_preflight([self.newer()])

    def test_older_message_elsewhere_is_ignored(self):
        self.assertTrue(self.run_preflight([self.newer('2026-11-01T01:00:00Z')])['complete'])

    def test_answered_newer_message_elsewhere_is_ignored(self):
        sent = {'id': 'graph-sent', 'internetMessageId': '<sent>', 'conversationId': 'thread-2',
                'isDraft': False, 'sentDateTime': '2026-11-03T02:00:00Z',
                'receivedDateTime': '2026-11-03T02:00:00Z',
                'from': participant('sender@example.invalid'),
                'toRecipients': [participant('author@example.invalid')], 'ccRecipients': [],
                '_folder': 'sentitems'}
        self.assertTrue(self.run_preflight([self.newer(), sent])['complete'])

    def test_sent_elsewhere_after_latest_blocks_stale_reply(self):
        # Trevor Jack 2026-11-07: Avery answered from another conversation.
        sent = {'id': 'graph-sent', 'internetMessageId': '<sent>', 'conversationId': 'thread-3',
                'isDraft': False, 'sentDateTime': '2026-11-02T08:00:00Z',
                'receivedDateTime': '2026-11-02T08:00:00Z',
                'from': participant('sender@example.invalid'),
                'toRecipients': [participant('author@example.invalid')], 'ccRecipients': [],
                '_folder': 'sentitems'}
        with self.assertRaisesRegex(ValueError, 'Actual Sent to author@example.invalid'):
            self.run_preflight([sent])
        self.assertTrue(self.run_preflight([{**sent, 'sentDateTime': '2026-11-01T08:00:00Z'}])['complete'])


class OwnerDraftCrossConversationTests(unittest.TestCase):
    setUp = DeliveryThreadRecipientTests.setUp
    tearDown = DeliveryThreadRecipientTests.tearDown
    tables = DeliveryThreadRecipientTests.tables
    add = DeliveryThreadRecipientTests.add
    result = DeliveryThreadRecipientTests.result
    review = DeliveryThreadRecipientTests.review
    route = DeliveryThreadRecipientTests.route

    def prepare(self, route='owner'):
        row = self.add()
        reviewed = self.review(row, self.result(row, route=route))
        self.route()
        graph = Mock()
        graph.request.return_value = {'mail': 'sender@example.invalid'}
        graph.pages.return_value = [incoming('Synthetic original request.')]
        box = mailbox.GraphMailbox(graph, {'account': 'sender@example.invalid', 'reconciled': True,
                                          'cross_conversation_guard': True})
        self.newer = {**incoming('Synthetic separate request.'), 'id': 'other-incoming',
                      'internetMessageId': '<other-incoming@example.invalid>', 'conversationId': 'thread-2',
                      'receivedDateTime': '2026-11-03T01:00:00Z', 'folder': 'inbox'}
        self.history = [self.newer]
        box.recipient_history = Mock(side_effect=lambda recipient: self.history)
        box.message = Mock(side_effect=lambda identity: next(
            ({**m, 'parentFolderId': 'drafts-folder'} for m in self.history if m.get('id') == identity), {}))
        box.drafts_folder_id = Mock(return_value='drafts-folder')
        box.save_draft = Mock(return_value={'remote_id': 'saved-original',
            'content_hash': digest(reviewed['data']['result']['packet']), 'conversationId': 'thread-1',
            'saved_at': '2026-11-03T03:00:00Z'})
        box.submit = Mock(return_value=Submission('accepted'))
        box.submit_tracked = None
        box.drafts_for = Mock(return_value=[])
        return row, reviewed, box

    def covering_draft(self):
        return {'id': 'saved-other', 'conversationId': 'thread-2', 'isDraft': True,
                'folder': 'drafts', 'createdDateTime': '2026-11-03T02:00:00Z',
                'internetMessageHeaders': [{'name': 'X-Outreach-Attempt', 'value': 'synthetic-attempt'}],
                'from': participant('sender@example.invalid'),
                'toRecipients': [participant('author@example.invalid')], 'ccRecipients': []}

    def deliver(self, row, box):
        delivery.advance(self.ledger, self.cfg, self.root, box)
        return self.ledger.tasks.get(row['id'])

    def assert_held(self, row, box):
        self.assertEqual(row['state'], 'held')
        self.assertEqual(row['data']['hold_kind'], 'delivery-terminal')
        self.assertIn('in another conversation', row['data']['hold_reason'])
        self.assertNotIn('draft_intent', row['data'])
        self.assertNotIn('draft_receipt', row['data'])
        self.assertIsNone(self.ledger.tasks.db.execute('SELECT 1 FROM attempts').fetchone())
        box.save_draft.assert_not_called()
        box.submit.assert_not_called()

    def assert_claim(self, row, box, claimant):
        self.assert_held(row, box)
        reason = row['data']['hold_reason']
        self.assertIn('task ' + claimant['id'], reason)
        self.assertNotIn('@', reason)
        self.assertEqual(row['data']['last_error'], reason)
        self.assertIn(row['id'], [r['id'] for r in owner_drafts.held_rows(self.ledger.tasks)])

    def assert_saved(self, row, reviewed, box):
        self.assertEqual(row['state'], 'owner-draft')
        self.assertEqual(row['data']['draft_receipt']['remote_id'], 'saved-original')
        self.assertEqual(row['data']['result'], reviewed['data']['result'])
        self.assertEqual(row['data']['review'], reviewed['data']['review'])
        self.assertNotIn('hold_kind', row['data'])
        self.assertNotIn('hold_reason', row['data'])
        self.assertNotIn('last_error', row['data'])
        box.save_draft.assert_called_once()
        box.submit.assert_not_called()

    def test_owner_cross_conversation_without_coverage_stays_held_on_next_pass(self):
        row, _, box = self.prepare()
        held = self.deliver(row, box)
        self.assert_held(held, box)
        reads = (box.graph.request.call_count, box.graph.pages.call_count, box.recipient_history.call_count)
        again = self.deliver(row, box)
        self.assert_held(again, box)
        self.assertEqual(again, held)
        self.assertEqual(reads, (box.graph.request.call_count, box.graph.pages.call_count,
                                box.recipient_history.call_count))

    def test_owner_cross_conversation_saved_draft_covers_newer_message(self):
        row, reviewed, box = self.prepare()
        self.history.append(self.covering_draft())
        self.assert_saved(self.deliver(row, box), reviewed, box)

    def test_owner_cross_conversation_saved_receipt_covers_without_drafts_listing(self):
        row, reviewed, box = self.prepare()
        other = self.add('other-reply')
        result = self.result(other, route='owner')
        result['packet'].update(thread_id='thread-2', latest_inbound_message_id=self.newer['internetMessageId'])
        self.review(other, result)
        self.route()
        other = self.ledger.tasks.get(other['id'])
        self.ledger.tasks.update(other['id'], other['revision'], 'owner-draft',
            {**other['data'], 'draft_receipt': {'remote_id': 'saved-other', 'conversationId': 'thread-2',
                'content_hash': digest(result['packet']), 'saved_at': '2026-11-03T02:00:00Z'}})
        box.message = Mock(return_value={**self.covering_draft(), 'parentFolderId': 'drafts-folder',
                                         'internetMessageHeaders': []})
        box.drafts_folder_id = Mock(return_value='drafts-folder')
        # Keep this saved row on its independent owner-observation schedule.
        self.assert_saved(self.deliver(row, box), reviewed, box)
        # One coverage read plus the independent saved-owner observation.
        self.assertEqual(box.message.call_count, 2)
        box.message.assert_called_with('saved-other')

    def test_owner_cross_conversation_automatic_send_ignores_saved_draft(self):
        row, _, box = self.prepare(route='auto')
        self.history.append(self.covering_draft())
        self.assert_held(self.deliver(row, box), box)
        reads = box.recipient_history.call_count
        self.assert_held(self.deliver(row, box), box)
        self.assertEqual(box.recipient_history.call_count, reads)

    def add_inbound(self, message, thread=None):
        request = scenarios.request('reply-' + message['id'], 'contact-a', 'reply')
        request['inputs'] = {'automation_contract': 1, 'thread_id': message['conversationId'],
                             'latest_inbound_message_id': message['internetMessageId']}
        if thread is not None:
            request['inputs']['thread'] = thread
        return self.ledger.tasks.add(request)

    def stage_inbound(self, identity):
        request = thread_staging.build_inbound_request(identity, 'contact-a', 'Reconsider.', self.root, 'b' * 40)
        thread_staging.require_uncovered_inbound(request, self.ledger.tasks)
        return self.ledger.tasks.add(request)

    def stage_thread(self, **fields):
        record = {'id': 'history', 'correspondent': {'email': ' Author@Example.Invalid '},
                  'last_in': {'ROWID': 42}, **fields}
        self.tables('threads', {'lines': [record]})
        request = thread_staging.build_request('history', 'reply', 'Reconsider.', self.root, 'b' * 40)
        return self.ledger.tasks.add(request)

    def preflight_auto(self, reviewed, box):
        tasks = self.ledger.tasks
        request = delivery._mailbox_request(tasks.get(reviewed['id']), tasks)
        return box.preflight(reviewed['data']['result']['packet'], request)

    def routed_no_reply(self, message, thread=None):
        remark = self.add_inbound(message, thread)
        self.review(remark, self.result(remark, outcome='no-reply', route='none'))
        self.route()
        routed = self.ledger.tasks.get(remark['id'])
        self.assertEqual(routed['state'], 'no-reply')
        return routed

    def test_no_reply_requires_exact_current_review_and_message_in_its_conversation(self):
        _, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        remark = self.add_inbound(self.newer)
        approved = self.review(remark, self.result(remark, outcome='no-reply', route='none'))
        self.assertEqual(approved['state'], 'approved')
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.preflight_auto(reviewed, box)
        self.route()
        routed = tasks.get(remark['id'])
        self.assertEqual(routed['state'], 'no-reply')
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        for change in ({'conversationId': 'elsewhere'}, {'internetMessageId': '<different@example.invalid>'},
                       {'internetMessageId': 'graph-object-id'}, {'internetMessageId': None}):
            self.history[:] = [{**self.newer, **change}]
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'another conversation'):
                self.preflight_auto(reviewed, box)
        self.history[:] = [{**self.newer, 'internetMessageId': ' other-incoming@example.invalid '}]
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        self.history[:] = [self.newer]
        changed = copy.deepcopy(routed['data'])
        changed['result']['report'] += ' Edited after review.'
        stale = tasks.update(routed['id'], routed['revision'], 'no-reply', changed)
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.preflight_auto(reviewed, box)
        tasks.update(stale['id'], stale['revision'], 'no-reply', routed['data'])
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])

    def test_later_task_replaces_the_decision_even_in_a_different_conversation(self):
        _, reviewed, box = self.prepare(route='auto')
        self.routed_no_reply(self.newer)
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        later = self.add_inbound({**self.newer, 'id': 'restaged'})
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.preflight_auto(reviewed, box)
        self.review(later, self.result(later, outcome='no-reply', route='none'))
        self.route()
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        self.add_inbound({**self.newer, 'id': 'elsewhere', 'conversationId': 'unrelated',
                          'internetMessageId': ' other-incoming@example.invalid '})
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.preflight_auto(reviewed, box)

    def check_stage_inbound_restage(self, state):
        row, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        held = self.deliver(row, box)
        self.assert_held(held, box)
        self.routed_no_reply(self.newer)
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        restaged = self.stage_inbound(self.newer['internetMessageId'])
        if state != 'queued':
            restaged = tasks.update(restaged['id'], restaged['revision'], state,
                                    {'reason': 'Synthetic admission ' + state + '.'})
        self.assertEqual(restaged['state'], state)
        self.assertNotIn('thread_inputs', restaged['data'])
        self.assertNotIn('thread_id', restaged['request']['inputs'])
        self.assertNotIn('latest_inbound_message_id', restaged['request']['inputs'])
        with self.assertRaisesRegex(ValueError, 'task ' + restaged['id']):
            self.preflight_auto(reviewed, box)
        tasks.clock = lambda: held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        named = self.deliver(row, box)
        self.assert_claim(named, box, restaged)
        self.assertEqual(self.deliver(row, box), named)
        self.assertEqual(tasks.get(restaged['id']), restaged)

    def test_queued_stage_inbound_restage_blocks_recovery_and_send(self):
        self.check_stage_inbound_restage('queued')

    def test_held_stage_inbound_restage_blocks_recovery_and_send(self):
        self.check_stage_inbound_restage('held')

    def test_failed_stage_inbound_restage_blocks_until_a_new_decision(self):
        self.check_stage_inbound_restage('failed')
        self.routed_no_reply({**self.newer, 'id': 'replacement'})
        self.assertEqual(owner_drafts.handled_inbound(self.ledger.tasks),
                         {'thread-2': {self.newer['internetMessageId']: True}})

    def test_stage_thread_stale_selection_blocks_recovery_and_send(self):
        row, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        held = self.deliver(row, box)
        self.assert_held(held, box)
        self.routed_no_reply(self.newer)
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        staged = self.stage_thread(last_in={'message_id': 'older@example.invalid'})
        self.assertEqual(staged['request']['inputs']['thread_ref']['internetMessageIds'], ['<older@example.invalid>'])
        tasks.clock = lambda: held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        named = self.deliver(row, box)
        self.assert_claim(named, box, staged)
        self.assertEqual(self.deliver(row, box), named)
        self.assertEqual(tasks.get(staged['id']), staged)
        # Actual later Sent evidence remains independent of the reviewed decision.
        self.history.append({'folder': 'sentitems', 'conversationId': 'thread-2',
                             'sentDateTime': '2026-11-03T02:00:00Z'})
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])

    def test_stage_thread_rowid_only_blocks_until_resolved(self):
        row, reviewed, box = self.prepare(route='auto')
        self.routed_no_reply(self.newer)
        staged = self.stage_thread()
        self.assertEqual(staged['request']['inputs']['thread_ref']['internetMessageIds'], [])
        tasks = self.ledger.tasks
        waiting = tasks.update(staged['id'], staged['revision'], 'credit-wait', {})
        self.assert_claim(self.deliver(row, box), box, staged)
        tasks.update(staged['id'], waiting['revision'], 'held', {
            'thread_inputs': {'thread_id': 'resolved-elsewhere', 'latest_inbound_message_id': 'older@example.invalid'}})
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])

    def test_failed_stage_thread_blocks_until_same_owner_and_record_are_replaced(self):
        row, reviewed, box = self.prepare(route='auto')
        self.routed_no_reply(self.newer)
        staged = self.stage_thread()
        tasks = self.ledger.tasks
        tasks.update(staged['id'], staged['revision'], 'failed', {'reason': 'Synthetic resolution failure'})
        held = self.deliver(row, box)
        self.assert_claim(held, box, staged)
        for owner, record in [('contact-b', 'history'), ('contact-a', 'unrelated'), ('contact-a', 'history')]:
            request = scenarios.request(owner + '-' + record, owner, 'reply')
            request['inputs'] = {'thread_ref': {'thread_id': record}, 'thread_id': 'resolved'}
            replacement = tasks.add(request)
            tasks.update(replacement['id'], replacement['revision'], 'verified', {})
            with self.subTest(owner=owner, record=record), patch.object(owner_drafts, 'INPUT_BOUND', 2400):
                if owner == 'contact-a' and record == 'history':
                    self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
                else:
                    with self.assertRaisesRegex(ValueError, 'task ' + staged['id']):
                        self.preflight_auto(reviewed, box)
        tasks.clock = lambda: held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        self.assertEqual(self.deliver(row, box)['state'], 'awaiting-mailbox')
        box.submit.assert_not_called()

    def test_stage_thread_recipient_scope_and_compact_projection_across_batches(self):
        _, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        self.routed_no_reply(self.newer)
        # Only the co-correspondent or match address can link this selection
        # to our recipient. A different record with the same owner cannot.
        for key, extra in [('other', {}),
                           ('co', {'co_correspondents': [{'email': ' AUTHOR@example.invalid ', 'name': 'x' * 8000}]}),
                           ('match', {'mail_match': {'emails': ['Author@example.invalid']}})]:
            request = scenarios.request('history-' + key, 'contact-a', 'reply')
            request['inputs'] = {'thread_record': {'id': key, 'topic': 'x' * 8000,
                                  'correspondent': {'email': 'other@example.invalid'}, **extra},
                                 'thread_ref': {'thread_id': key, 'internetMessageIds': ['older@example.invalid']}}
            staged = tasks.add(request)
            # A newer exact claim must not hide an older record's participants.
            self.add_inbound({**self.newer, 'id': 'covered-' + key, 'internetMessageId': '<older@example.invalid>'})
            with (self.subTest(key=key), patch.object(owner_drafts, 'INPUT_BOUND', 2400),
                  patch.object(owner_drafts, 'native', wraps=owner_drafts.native) as native):
                context = delivery._mailbox_request(tasks.get(reviewed['id']), tasks)
                packet = reviewed['data']['result']['packet']
                if extra:
                    self.assertEqual(context['unresolved_reply_recipients'], {'author@example.invalid': staged['id']})
                    with self.assertRaisesRegex(ValueError, 'task ' + staged['id']):
                        box.preflight(packet, context)
                else:
                    self.assertNotIn('unresolved_reply_recipients', context)
                    self.assertTrue(box.preflight(packet, context)['complete'])
                self.assertGreater(native.call_count, 1)
                self.assertNotIn('x' * 8000, str(native.call_args_list))
            tasks.update(staged['id'], staged['revision'], 'superseded', {})
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])

    def test_stage_thread_missing_addresses_falls_back_to_matching_owner_only(self):
        _, reviewed, box = self.prepare(route='auto')
        self.routed_no_reply(self.newer)
        for owner in ('contact-b', 'contact-a'):
            request = scenarios.request('history-' + owner, owner, 'reply')
            request['inputs'] = {'thread_record': {'id': 'history'},
                                 'thread_ref': {'thread_id': 'history', 'internetMessageIds': ['older@example.invalid']}}
            self.ledger.tasks.add(request)
            if owner == 'contact-a':
                with self.assertRaisesRegex(ValueError, 'task ' + request['id']):
                    self.preflight_auto(reviewed, box)
            else:
                self.assertTrue(self.preflight_auto(reviewed, box)['complete'])

    def test_auto_reply_recovers_after_newer_no_reply_covers_held_inbound(self):
        row, reviewed, box = self.prepare(route='auto')
        earlier = {**self.newer, 'id': 'earlier', 'internetMessageId': '<earlier@example.invalid>',
                   'receivedDateTime': '2026-11-03T00:30:00Z'}
        first = self.add_inbound(earlier, [earlier])
        result = self.result(first)
        result['packet'].update(thread_id='thread-2', latest_inbound_message_id=earlier['internetMessageId'])
        self.review(first, result)
        self.route()
        self.history[:] = [earlier, self.newer]
        box.thread = Mock(side_effect=lambda thread: self.history if thread == 'thread-2' else [incoming()])
        held = self.deliver(row, box)
        self.assert_held(held, box)
        tasks = self.ledger.tasks
        previous = tasks.get(first['id'])
        self.assertEqual(previous['state'], 'held')
        self.assertEqual(previous['data']['hold_kind'], 'delivery-terminal')
        self.assertEqual(previous['data']['hold_reason'], 'A newer incoming message requires a new reply/review')

        routed = self.routed_no_reply(self.newer, self.history)
        self.assertTrue(newer_reply(routed, previous))
        expected = owner_drafts.native('handled-inbound', rows=tasks.all(), workflow=routed['request']['workflow_hash'])
        self.assertIn(earlier['internetMessageId'], expected['thread-2'])
        with patch.object(owner_drafts, 'INPUT_BOUND', 3000):
            self.assertEqual(owner_drafts.handled_inbound(tasks), expected)
            self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        tasks.clock = lambda: held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        self.assertEqual(self.deliver(row, box)['state'], 'awaiting-mailbox')
        box.submit.assert_not_called()
        self.deliver(row, box)
        box.submit.assert_called_once()
        self.assertEqual(box.submit.call_args.args[0]['thread_id'], 'thread-1')
        self.assertEqual(tasks.get(first['id']), previous)

    def late_owner_question(self):
        row, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        earlier = {**self.newer, 'id': 'earlier', 'internetMessageId': '<earlier@example.invalid>',
                   'receivedDateTime': '2026-11-03T00:30:00Z',
                   'body': {'contentType': 'text', 'content': 'Can we meet?'}}
        self.history[:] = [earlier, self.newer]
        first = self.add_inbound(earlier, [earlier])
        routed = self.routed_no_reply(self.newer, self.history)
        self.assertEqual(tasks.get(first['id'])['state'], 'queued')
        self.assertTrue(newer_reply(routed, first))
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        first = tasks.update(first['id'], first['revision'], 'running', {})
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])

        # The newer task already closed before the earlier task asked the owner.
        questions = [{'id': 'meeting', 'question': 'Accept the meeting?', 'source_quote': 'Can we meet?',
                      'evidence_ref': 'fixture:complete-latest-message'}]
        self.review(first, self.result(first, 'needs-decision', 'owner', questions))
        self.route()
        waiting = tasks.get(first['id'])
        self.assertEqual(waiting['state'], 'awaiting-user')
        self.assertTrue(newer_reply(routed, waiting))
        return row, reviewed, box, waiting, routed

    def test_late_owner_question_blocks_newer_no_reply_snapshot(self):
        row, _, box, waiting, routed = self.late_owner_question()
        tasks = self.ledger.tasks
        self.assert_claim(self.deliver(row, box), box, waiting)
        self.assertEqual(tasks.get(waiting['id']), waiting)
        self.assertEqual(tasks.get(routed['id']), routed)

    def test_stage_inbound_carries_held_answer_to_latest_message(self):
        row, reviewed, box, waiting, routed = self.late_owner_question()
        tasks = self.ledger.tasks
        answer = {'schema_version': 1, 'task_id': waiting['id'], 'result_hash': digest(waiting['data']['result']),
                  'answers': {'meeting': 'Decline.'}, 'evidence_ref': 'fixture:late-answer',
                  'reviewer': 'local-claude-loop'}
        answer['signature'] = hmac.digest(b'secret', canonical(answer).encode(), 'sha256').hex()
        tasks.decision(answer, 'secret')
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
        child = tasks.get(tasks.get(waiting['id'])['data']['continuation_id'])
        self.assertEqual(child['request']['inputs']['automation_parent']['purpose'], 'user-answer')
        self.assertEqual(child['request']['inputs']['user_answers'], [answer])
        with self.assertRaisesRegex(ValueError, 'task ' + child['id']):
            self.preflight_auto(reviewed, box)

        # The answer targets the older inbound. Its reply fails same-conversation freshness.
        result = self.result(child)
        result['packet'].update(thread_id='thread-2', latest_inbound_message_id=self.history[0]['internetMessageId'])
        self.review(child, result)
        self.route()
        box.thread = Mock(side_effect=lambda thread: self.history if thread == 'thread-2' else [incoming()])
        held = self.deliver(row, box)
        self.assert_claim(held, box, child)
        child = tasks.get(child['id'])
        self.assertEqual(child['state'], 'held')
        self.assertEqual(child['data']['hold_kind'], 'delivery-terminal')
        self.assertEqual(child['data']['hold_reason'], 'A newer incoming message requires a new reply/review')
        with self.assertRaisesRegex(ValueError, 'task ' + child['id']):
            self.preflight_auto(reviewed, box)

        # Stage a new request. Only coordinator hydration can establish strict supersession.
        latest = self.newer['internetMessageId']
        with (patch('managed.thread_staging.source_head', return_value='b' * 40),
              patch.object(self.remote, 'ensure', create=True)):
            staged = thread_staging.stage_inbound(latest, 'contact-a', 'Consider the recorded owner answer.',
                                                  self.root, self.remote, self.folder)
        self.assertEqual(self.ledger.ingest(), [])
        task_id = json.loads(self.remote.assets[staged['asset']])['id']
        self.assertNotIn('user_answers', tasks.get(task_id)['request']['inputs'])
        self.assertEqual(tasks.get(child['id']), child)
        box.conversation_for_message = Mock(return_value='thread-2')
        box.research_thread = Mock(return_value=copy.deepcopy(self.history))
        box.reply_drafts = Mock(return_value=[])
        box.recipient_history = Mock(return_value=self.history)
        cma = scenarios.CMA()
        with patch.object(control, 'ROOT', self.root):
            control.advance(self.ledger, cma, self.cfg, self.folder, revision='b' * 40, mailbox=box)
        old = tasks.get(child['id'])
        self.assertEqual(old['state'], 'superseded')
        self.assertEqual(old['data']['superseded_by'], task_id)
        successor = tasks.get(task_id)
        self.assertEqual(successor['state'], 'running')
        self.assertEqual(successor['data']['thread_inputs']['latest_inbound_message_id'], latest)
        self.assertEqual(successor['request']['inputs']['user_answers'], [answer])
        self.assertTrue(successor['request']['inputs']['user_decision_ever'])
        self.assertIn(answer['evidence_ref'], next(iter(cma.commands.values()))['prompt'])
        self.assertEqual(tasks.get(routed['id']), routed)
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.preflight_auto(reviewed, box)

        # Keep the hydrated snapshot with the result for a fresh, independent review.
        result = self.result(successor, outcome='no-reply', route='none')
        control.validate_result(result, successor)
        pending = tasks.update(task_id, successor['revision'], 'awaiting-review',
                               {**successor['data'], 'result': result})
        tasks.verdict(sign(tasks.review_binding(pending)), 'secret')
        self.route()
        self.assertEqual(tasks.get(task_id)['state'], 'no-reply')
        tasks.clock = lambda: held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        self.assertEqual(self.deliver(row, box)['state'], 'awaiting-mailbox')
        box.submit.assert_not_called()
        self.deliver(row, box)
        box.submit.assert_called_once()
        self.assertEqual(box.submit.call_args.args[0]['thread_id'], 'thread-1')

    def test_older_open_reply_blocks_snapshot_extension_across_batches(self):
        row, reviewed, box = self.prepare(route='auto')
        # Earlier task, tied receipt times. The snapshot alone would cover
        # both, but newer_reply cannot establish strict supersession.
        earlier = {**self.newer, 'id': 'earlier', 'internetMessageId': '<earlier@example.invalid>'}
        self.history[:] = [earlier, self.newer]
        tasks = self.ledger.tasks
        first = self.add_inbound(earlier)
        first = tasks.update(first['id'], first['revision'], 'held', {'reason': 'Synthetic hold.'})
        routed = self.routed_no_reply(self.newer, self.history)
        self.assertFalse(newer_reply(routed, first))
        self.assert_claim(self.deliver(row, box), box, first)
        for state in ('held', 'awaiting-mailbox', 'superseded'):
            first = tasks.update(first['id'], first['revision'], state, first['data'])
            expected = owner_drafts.native('handled-inbound', rows=tasks.all(),
                                           workflow=routed['request']['workflow_hash'])
            self.assertIs(expected['thread-2'][self.newer['internetMessageId']], True)
            self.assertEqual(earlier['internetMessageId'] in expected['thread-2'], state == 'superseded')
            with (self.subTest(state=state), patch.object(owner_drafts, 'INPUT_BOUND', 2400),
                  patch.object(owner_drafts, 'native', wraps=owner_drafts.native) as native):
                self.assertEqual(owner_drafts.handled_inbound(tasks), expected)
                self.assertGreater(native.call_count, 1)
                if state == 'superseded':
                    self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
                else:
                    with self.assertRaisesRegex(ValueError, 'task ' + first['id']):
                        self.preflight_auto(reviewed, box)

    def test_snapshot_checks_all_open_claimants_and_retains_their_own_dated_evidence(self):
        _, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        earlier = {**self.newer, 'id': 'earlier', 'internetMessageId': '<earlier@example.invalid>',
                   'receivedDateTime': '2026-11-03T00:30:00Z'}
        self.history[:] = [earlier, self.newer]
        # An older hydrated selection also owns the referenced ID. Its
        # selected message is dated only in its own, potentially large thread.
        selected = {**earlier, 'internetMessageId': '<selected@example.invalid>',
                    'body': {'content': 'x' * 8000}}
        request = scenarios.request('selected', 'contact-a', 'reply')
        request['inputs'] = {'thread_ref': {'internetMessageIds': [' earlier@example.invalid ']}}
        staged = tasks.add(request)
        hydrated = {'thread_id': 'thread-2', 'latest_inbound_message_id': selected['internetMessageId'],
                    'thread': [selected]}
        staged = tasks.update(staged['id'], staged['revision'], 'held', {'thread_inputs': hydrated})
        for i in range(10):
            self.add_inbound({**earlier, 'id': f'duplicate-{i}'})
        routed = self.routed_no_reply(self.newer, self.history)
        for state, thread, covered in [('held', 'other', False), ('held', 'thread-2', True),
                                       ('awaiting-user', 'thread-2', False),
                                       ('decision-recorded', 'thread-2', False),
                                       ('owner-draft', 'thread-2', False)]:
            staged = tasks.update(staged['id'], staged['revision'], state,
                                  {'thread_inputs': {**hydrated, 'thread_id': thread}})
            self.assertEqual(newer_reply(routed, staged), thread == 'thread-2')
            expected = owner_drafts.native('handled-inbound', rows=tasks.all(),
                                           workflow=routed['request']['workflow_hash'])
            with (self.subTest(state=state, thread=thread), patch.object(owner_drafts, 'INPUT_BOUND', 2500),
                  patch.object(owner_drafts, 'native', wraps=owner_drafts.native) as native):
                self.assertIs(expected['thread-2'][self.newer['internetMessageId']], True)
                self.assertEqual(earlier['internetMessageId'] in expected['thread-2'], covered)
                self.assertEqual(owner_drafts.handled_inbound(tasks), expected)
                self.assertGreater(sum(bool(call.kwargs['open']) for call in native.call_args_list), 1)
                self.assertNotIn('x' * 8000, str(native.call_args_list))
                if covered:
                    self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
                else:
                    with self.assertRaisesRegex(ValueError, 'task selected'):
                        self.preflight_auto(reviewed, box)
        # Reopening the selected message also withholds the extension when
        # the live Inbox happens to return the earlier message first.
        later = self.stage_inbound(self.newer['internetMessageId'])
        with self.assertRaisesRegex(ValueError, 'task ' + later['id']):
            self.preflight_auto(reviewed, box)

    def test_snapshot_supersession_preserves_the_reviewed_message_observation(self):
        _, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        earlier = {**self.newer, 'id': 'earlier', 'internetMessageId': '<earlier@example.invalid>',
                   'receivedDateTime': '2026-11-03T00:30:00Z'}
        self.history[:] = [earlier, self.newer]
        first = self.add_inbound(earlier)
        # The normalized ID matches the snapshot. newer_reply also needs
        # the observation when the raw forms differ.
        raw = self.newer['internetMessageId'].strip('<>')
        routed = self.routed_no_reply({**self.newer, 'internetMessageId': raw}, self.history)
        self.assertFalse(newer_reply(routed, first))
        with self.assertRaisesRegex(ValueError, 'task ' + first['id']):
            self.preflight_auto(reviewed, box)
        observed = {'message_id': raw, 'at': self.newer['receivedDateTime'], 'evidence_ref': 'x' * 8000}
        routed = tasks.update(routed['id'], routed['revision'], 'no-reply',
                              {**routed['data'], 'thread_inputs': {'mailbox_observation': observed}})
        self.assertTrue(newer_reply(routed, first))
        expected = owner_drafts.native('handled-inbound', rows=tasks.all(),
                                       workflow=routed['request']['workflow_hash'])
        self.assertIn(earlier['internetMessageId'], expected['thread-2'])
        with patch.object(owner_drafts, 'INPUT_BOUND', 2500):
            self.assertEqual(owner_drafts.handled_inbound(tasks), expected)
            self.assertTrue(self.preflight_auto(reviewed, box)['complete'])

    def test_no_reply_covers_only_earlier_inbox_messages_in_its_thread_snapshot(self):
        _, reviewed, box = self.prepare(route='auto')
        earlier = {**self.newer, 'id': 'earlier', 'internetMessageId': '<earlier@example.invalid>',
                   'receivedDateTime': '2026-11-03T00:30:00Z'}
        self.history[:] = [earlier, self.newer]
        routed = self.routed_no_reply(self.newer, self.history)
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        tasks = self.ledger.tasks
        for snapshot in (None, [self.newer], [earlier],
                         [self.newer, {**earlier, 'conversationId': 'unrelated'}],
                         [self.newer, {**earlier, 'isDraft': True}],
                         [self.newer, {**earlier, 'folder': 'sentitems'}],
                         [self.newer, {**earlier, 'folder': 'drafts'}],
                         [self.newer, {**earlier, 'folder': None, 'from': participant('sender@example.invalid')}],
                         [self.newer, {**earlier, 'receivedDateTime': '2026-11-03T00:30:01Z'}],
                         [{**self.newer, 'receivedDateTime': None}, earlier]):
            data = {**routed['data'], 'thread_inputs': {'thread': snapshot}}
            routed = tasks.update(routed['id'], routed['revision'], 'no-reply', data)
            with self.subTest(snapshot=snapshot), self.assertRaisesRegex(ValueError, 'another conversation'):
                self.preflight_auto(reviewed, box)
        self.history[0] = {**earlier, 'receivedDateTime': '2026-11-03T01:00:01Z'}
        routed = tasks.update(routed['id'], routed['revision'], 'no-reply',
                              {**routed['data'], 'thread_inputs': {'thread': self.history}})
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.preflight_auto(reviewed, box)
        # Hydration overrides the request. Equal instants with different offsets count.
        tied = {**earlier, 'receivedDateTime': '2026-11-03T09:00:00+08:00'}
        self.history[0] = {**earlier, 'receivedDateTime': self.newer['receivedDateTime']}
        tasks.update(routed['id'], routed['revision'], 'no-reply',
                     {**routed['data'], 'thread_inputs': {'thread': [self.newer, tied]}})
        self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        self.stage_inbound(earlier['internetMessageId'])
        with self.assertRaisesRegex(ValueError, 'another conversation'):
            self.preflight_auto(reviewed, box)

    def test_no_reply_projection_skips_large_obsolete_reviews_and_thread_bodies(self):
        _, reviewed, box = self.prepare(route='auto')
        tasks = self.ledger.tasks
        snapshot = [{**self.newer, 'body': {'content': 'synthetic body ' * 1000}}]
        remark = self.add_inbound(self.newer, snapshot)
        result = self.result(remark, outcome='no-reply', route='none')
        result['report'] *= 1000
        self.review(remark, result)
        self.route()
        # Negative rowids put obsolete reviews before the current decision.
        inputs = {'latest_inbound_message_id': ' other-incoming@example.invalid ', 'thread_id': 'elsewhere'}
        request = canonical({'inputs': inputs})
        data = canonical({'result': {'outcome': 'no-reply', 'report': 'x' * (1024 * 1024)}})
        self.assertGreater(32 * len(data), owner_drafts.INPUT_BOUND)
        with tasks.tx():
            tasks.db.executemany('INSERT INTO tasks(rowid,id,request,request_hash,owner,kind,state,revision,data,updated) '
                                 'VALUES(?,?,?,?,?,?,?,?,?,?)',
                                 ((-i, f'older-{i}', request, 'unused', 'contact-a', 'reply', 'no-reply', 1, data, 0)
                                  for i in range(1, 33)))
        with (patch.object(tasks, 'all', side_effect=AssertionError('Full ledger read')),
              patch.object(owner_drafts, 'native', wraps=owner_drafts.native) as native):
            self.assertTrue(self.preflight_auto(reviewed, box)['complete'])
        native.assert_called_once()
        rows = native.call_args.kwargs['rows']
        self.assertEqual([r['id'] for r in rows if r['data']], [remark['id']])
        self.assertLess(len(canonical(rows).encode()), 4096)

    def test_batched_no_reply_projection_matches_full_rust_ledger_with_a_reopened_predecessor(self):
        _, reviewed, box = self.prepare(route='auto')
        earlier = {**self.newer, 'id': 'earlier', 'internetMessageId': '<earlier@example.invalid>',
                   'receivedDateTime': '2026-11-03T00:30:00Z'}
        self.history[:] = [earlier, self.newer]
        routed = self.routed_no_reply(self.newer, self.history)
        for i in range(6):
            self.routed_no_reply({**self.newer, 'id': f'unrelated-{i}',
                                  'internetMessageId': f'<unrelated-{i}@example.invalid>'})
        self.stage_inbound(earlier['internetMessageId'])
        tasks = self.ledger.tasks
        expected = owner_drafts.native('handled-inbound', rows=tasks.all(),
                                       workflow=routed['request']['workflow_hash'])
        self.assertEqual(len(expected['thread-2']), 7)
        self.assertNotIn(earlier['internetMessageId'], expected['thread-2'])
        with (patch.object(owner_drafts, 'INPUT_BOUND', 4096),
              patch.object(owner_drafts, 'native', wraps=owner_drafts.native) as native):
            self.assertEqual(owner_drafts.handled_inbound(tasks), expected)
            self.assertGreater(native.call_count, 1)
            with self.assertRaisesRegex(ValueError, 'another conversation'):
                self.preflight_auto(reviewed, box)

    def test_no_reply_does_not_change_owner_draft_coverage(self):
        row, _, box = self.prepare()
        remark = self.add_inbound(self.newer)
        self.review(remark, self.result(remark, outcome='no-reply', route='none'))
        self.route()
        self.assert_held(self.deliver(row, box), box)

    def test_auto_replies_recover_in_order_after_separate_no_reply_pass(self):
        first, _, box = self.prepare(route='auto')
        second = self.add_inbound(self.newer)
        result = self.result(second)
        result['packet'].update(thread_id=self.newer['conversationId'],
                                latest_inbound_message_id=self.newer['internetMessageId'])
        self.review(second, result)
        self.route()
        remark = {**self.newer, 'id': 'remark', 'conversationId': 'thread-3',
                  'internetMessageId': '<remark@example.invalid>', 'receivedDateTime': '2026-11-03T08:00:00Z'}
        self.history.append(remark)
        box.thread = Mock(side_effect=lambda thread: [self.newer if thread == 'thread-2' else incoming()])
        tasks = self.ledger.tasks
        third = self.add_inbound(remark)
        judgment = self.result(third, outcome='no-reply', route='none')
        third = tasks.update(third['id'], third['revision'], 'awaiting-review', {'result': judgment})
        self.assert_held(self.deliver(first, box), box)
        held = tasks.get(second['id'])
        self.assert_held(held, box)

        self.review(third, judgment)
        self.route()
        self.assertEqual(tasks.get(third['id'])['state'], 'no-reply')
        reads = box.recipient_history.call_count
        self.assertEqual(self.deliver(second, box), held)
        self.assertEqual(box.recipient_history.call_count, reads)
        now = held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        tasks.clock = lambda: now
        self.assertEqual(self.deliver(second, box)['state'], 'awaiting-mailbox')
        self.assert_held(tasks.get(first['id']), box)
        # Only the next ordinary pass can submit. The first reply still needs
        # Sent evidence for the second request, even though the remark is closed.
        self.deliver(second, box)
        box.submit.assert_called_once()
        self.assertEqual(box.submit.call_args.args[0]['thread_id'], 'thread-2')
        self.history.append({'folder': 'sentitems', 'conversationId': 'thread-2',
                             'sentDateTime': '2026-11-03T09:00:00Z'})
        box.lookup = Mock(side_effect=lambda packet, key: Readback(key, digest(packet), 'sent', 'fixture:sent'))
        now += 2 * delivery.OWNER_DRAFT_RECHECK_SECONDS - 1
        self.assertEqual(self.deliver(first, box)['state'], 'held')
        now += 1
        self.assertEqual(self.deliver(first, box)['state'], 'awaiting-mailbox')
        box.submit.assert_called_once()
        self.deliver(first, box)
        self.assertEqual([c.args[0]['thread_id'] for c in box.submit.call_args_list], ['thread-2', 'thread-1'])
        box.save_draft.assert_not_called()

    def test_owner_cross_conversation_held_draft_retries_once_covered(self):
        row, reviewed, box = self.prepare()
        held = self.deliver(row, box)
        self.assert_held(held, box)
        self.history.append(self.covering_draft())
        self.ledger.tasks.clock = lambda: held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        recovered = self.deliver(row, box)
        self.assertEqual(recovered['state'], 'owner-draft')
        box.save_draft.assert_not_called()
        self.assert_saved(self.deliver(row, box), reviewed, box)

    def test_owner_cross_conversation_recovery_read_failure_preserves_hold(self):
        row, _, box = self.prepare()
        held = self.deliver(row, box)
        self.ledger.tasks.clock = lambda: held['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        self.history.append(self.covering_draft())
        box.recipient_history.side_effect = TimeoutError('Synthetic unavailable history')
        self.assertEqual(self.deliver(row, box), held)
        box.save_draft.assert_not_called()

    def test_owner_cross_conversation_invalid_draft_evidence_does_not_cover(self):
        row, _, box = self.prepare()
        for change in ({'createdDateTime': '2026-11-03T00:59:00Z'},
                       {'createdDateTime': self.newer['receivedDateTime']},
                       {'createdDateTime': None}, {'conversationId': 'unrelated-thread'},
                       {'from': participant('other@example.invalid')},
                       {'toRecipients': [participant('other@example.invalid')]},
                       {'isDraft': False}, {'id': None}):
            with self.subTest(change=change):
                current = self.ledger.tasks.get(row['id'])
                self.ledger.tasks.update(current['id'], current['revision'], 'owner-draft',
                    {k: v for k, v in current['data'].items()
                     if k not in {'hold_kind', 'hold_reason', 'last_error'}})
                self.history[:] = [self.newer, {**self.covering_draft(), **change}]
                self.assert_held(self.deliver(row, box), box)

    def test_owner_cross_conversation_changed_pass_does_not_release_hold(self):
        row, _, box = self.prepare()
        held = self.deliver(row, box)
        data = copy.deepcopy(held['data'])
        data['result']['packet']['body'] += '\nSynthetic change after review.'
        self.ledger.tasks.update(held['id'], held['revision'], 'held', data)
        self.history.append(self.covering_draft())
        self.assert_held(self.deliver(row, box), box)

    def test_owner_cross_conversation_other_terminal_holds_do_not_retry(self):
        row, _, box = self.prepare()
        held = self.deliver(row, box)
        self.history.append(self.covering_draft())
        reads = box.recipient_history.call_count
        for reason in ('A newer incoming message requires a new reply/review',
                       'Reply-all recipients differ from the latest incoming message',
                       'Current conversation has an active table-3 refusal: synthetic-boundary'):
            current = self.ledger.tasks.get(held['id'])
            self.ledger.tasks.update(current['id'], current['revision'], 'held',
                                     {**current['data'], 'hold_reason': reason})
            self.assertEqual(self.deliver(row, box)['state'], 'held')
        self.assertEqual(box.recipient_history.call_count, reads)
        box.save_draft.assert_not_called()

    def test_owner_cross_conversation_existing_effects_and_pause_prevent_recovery(self):
        row, _, box = self.prepare()
        held = self.deliver(row, box)
        self.history.append(self.covering_draft())
        reads = box.recipient_history.call_count
        for key in ('draft_receipt', 'draft_intent', 'draft_revision_intent',
                    'stale_draft_conflict', 'sent_receipt'):
            with self.subTest(key=key):
                current = self.ledger.tasks.get(held['id'])
                self.ledger.tasks.update(current['id'], current['revision'], 'held',
                                         {**held['data'], key: {'synthetic': True}})
                self.assertEqual(self.deliver(row, box)['state'], 'held')
        current = self.ledger.tasks.get(held['id'])
        self.ledger.tasks.update(current['id'], current['revision'], 'held', held['data'])
        self.cfg['paused'] = True
        self.assertEqual(self.deliver(row, box)['state'], 'held')
        self.cfg['paused'] = False
        self.cfg['kinds']['reply'] = False
        self.assertEqual(self.deliver(row, box)['state'], 'held')
        self.assertEqual(box.recipient_history.call_count, reads)
        box.save_draft.assert_not_called()

    def test_owner_cross_conversation_coverage_keeps_same_thread_and_reply_all_checks(self):
        row, _, box = self.prepare()
        self.history.append(self.covering_draft())
        source = incoming('Synthetic updated request.')
        for latest, reason in (({**source, 'internetMessageId': '<changed-in-thread>'},
                                'A newer incoming message requires a new reply/review'),
                               ({**source, 'ccRecipients': [participant('cc@example.invalid')]},
                                'Reply-all recipients differ from the latest incoming message')):
            with self.subTest(reason=reason):
                current = self.ledger.tasks.get(row['id'])
                self.ledger.tasks.update(current['id'], current['revision'], 'owner-draft',
                                         {k: v for k, v in current['data'].items()
                                          if k not in {'hold_kind', 'hold_reason', 'last_error'}})
                box.graph.pages.return_value = [latest]
                held = self.deliver(row, box)
                self.assertEqual(held['state'], 'held')
                self.assertEqual(held['data']['hold_reason'], reason)
        box.save_draft.assert_not_called()
        box.submit.assert_not_called()
