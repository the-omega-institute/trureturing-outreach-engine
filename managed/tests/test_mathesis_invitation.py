"""Synthetic Mathesis invitation/citation regressions shared with Rust."""
import copy
import json
from pathlib import Path
import unittest
from unittest.mock import Mock

from managed import delivery, mailbox
from managed.queue import GateError


ROOT = 'https://mathesis.example.org/'
CITATION = ROOT + 'papers/invented-note?version=3'
INVITATION = ("We recently launched Mathesis (" + ROOT + "). "
              "You may submit a short note or a conjecture bothering you.")
ACCOUNT = 'owner@example.org'
AUTHOR = 'author@example.org'


def sent(text, html=False):
    return {'id': 'earlier', 'isDraft': False, 'conversationId': 'thread',
            'from': {'emailAddress': {'address': ACCOUNT}},
            'toRecipients': [{'emailAddress': {'address': AUTHOR}}],
            'sentDateTime': '2026-12-01T01:00:00Z',
            'internetMessageId': '<earlier@example.org>',
            'body': {'contentType': 'html' if html else 'text', 'content': text}}


class MathesisInvitationTests(unittest.TestCase):
    def box(self, history):
        box = mailbox.GraphMailbox(Mock(), {
            'account': ACCOUNT, 'reconciled': True, 'mathesis_base_url': ROOT}, clock=lambda: 100.)
        box.verify_owner = Mock(return_value=ACCOUNT)
        incoming = {'id': 'incoming', 'isDraft': False, 'conversationId': 'thread',
                    'from': {'emailAddress': {'address': AUTHOR}},
                    'toRecipients': [{'emailAddress': {'address': ACCOUNT}}],
                    'receivedDateTime': '2026-12-02T01:00:00Z',
                    'internetMessageId': '<incoming@example.org>',
                    'body': {'contentType': 'text', 'content': 'Please check the proof.'}}
        box.thread = Mock(return_value=[incoming, *history])
        box.recipient_history = Mock(return_value=[])
        return box

    def packet(self, body):
        return {'kind': 'reply', 'sender': ACCOUNT, 'to': [AUTHOR], 'cc': [],
                'thread_id': 'thread', 'latest_inbound_message_id': '<incoming@example.org>',
                'attachments': [], 'body': body}

    def test_shared_predicate_vectors(self):
        path = Path(__file__).resolve().parents[2] / 'rust/parity/mathesis_invitation.json'
        for case in json.loads(path.read_text()):
            with self.subTest(case=case['name']):
                self.assertEqual(mailbox.contains_mathesis_invitation(case['text'], case['base_url']),
                                 case['expected'])

    def test_citation_after_sent_invitation_passes_preflight(self):
        box = self.box([sent(INVITATION)])
        request = {'inputs': {'latest_sent_message_id': '<earlier@example.org>'}}
        self.assertTrue(box.preflight(self.packet('The argument is at ' + CITATION), request)['complete'])
        box.recipient_history.assert_not_called()

    def test_root_or_sentence_after_sent_invitation_keeps_existing_refusal(self):
        request = {'inputs': {'latest_sent_message_id': '<earlier@example.org>'}}
        for text in (ROOT, ROOT.rstrip('/'), 'You may submit a short note or a conjecture bothering you.'):
            with self.subTest(text=text), self.assertRaises(GateError) as caught:
                self.box([sent(INVITATION)]).preflight(self.packet(text), request)
            self.assertEqual(str(caught.exception),
                             'Mathesis was already introduced to this correspondent in '
                             '<earlier@example.org> at 2026-12-01T01:00:00Z; '
                             'revise the letter without the Mathesis paragraph')

    def test_citation_history_does_not_introduce_and_allows_invitation(self):
        for html in (False, True):
            earlier = sent('<p>' + CITATION + '</p>' if html else CITATION, html)
            with self.subTest(html=html):
                self.assertIsNone(mailbox.mathesis_introduced([earlier], ACCOUNT, ROOT))
                box = self.box([earlier])
                request = {'inputs': {'latest_sent_message_id': '<earlier@example.org>'}}
                self.assertTrue(box.preflight(self.packet(INVITATION), request)['complete'])

    def test_other_conversation_citation_does_not_introduce(self):
        box = self.box([])
        box.recipient_history.return_value = [
            {'id': 'earlier', 'folder': 'sentitems', 'conversationId': 'other'}]
        box.message = Mock(return_value=sent(CITATION))
        self.assertTrue(box.preflight(self.packet(INVITATION), {'inputs': {}})['complete'])
        box.message.return_value = sent(INVITATION)
        with self.assertRaisesRegex(GateError, 'Mathesis was already introduced'):
            box.preflight(self.packet(INVITATION), {'inputs': {}})

    def test_saved_draft_citation_and_outgoing_citation_do_not_block(self):
        box = self.box([])
        draft = {**sent(CITATION), 'isDraft': True, 'id': 'saved-draft',
                 'createdDateTime': '2026-12-01T01:00:00Z'}
        box._owner_receipt_messages = Mock(return_value=[draft])
        context = {'introduction_drafts': [{'remote_id': 'saved-draft'}]}
        request = {'inputs': {}, 'owner_draft': context}
        self.assertTrue(box.preflight(self.packet(INVITATION), request)['complete'])
        draft['body']['content'] = INVITATION
        with self.assertRaisesRegex(GateError, 'Another saved owner draft contains the Mathesis paragraph'):
            box.preflight(self.packet(INVITATION), request)
        box._owner_receipt_messages.reset_mock()
        self.assertTrue(box.preflight(self.packet(CITATION), request)['complete'])
        box._owner_receipt_messages.assert_not_called()

    def test_refusal_boundary_allows_citation_but_refuses_invitation(self):
        checks = [{'refusal_ids': ['synthetic-refusal'], 'reply_refusal_ids': []}]
        for text in (CITATION, 'The proof is attached.\nFrom: Owner\n' + INVITATION):
            delivery._refusal_invitation_guard(self.packet(text), checks, 'reply', ROOT)
        for text in (INVITATION, ROOT, ROOT.rstrip('/'), 'You may submit a short note or a conjecture.'):
            with self.subTest(text=text), self.assertRaises(GateError) as caught:
                delivery._refusal_invitation_guard(self.packet(text), checks, 'reply', ROOT)
            self.assertEqual(str(caught.exception), delivery.REFUSAL_INVITATION_BLOCKER)

    def test_html_quote_and_unsent_or_incoming_messages_do_not_introduce(self):
        quote = '<div id="divRplyFwdMsg">History</div><p>' + INVITATION + '</p>'
        citation = sent('<p>' + CITATION + '</p>' + quote, html=True)
        incoming = copy.deepcopy(sent(INVITATION))
        incoming['from']['emailAddress']['address'] = AUTHOR
        draft = {**sent(INVITATION), 'isDraft': True}
        self.assertIsNone(mailbox.mathesis_introduced([citation, incoming, draft], ACCOUNT, ROOT))
        citation['body']['content'] = '<p>' + INVITATION + '</p>' + quote
        self.assertIsNotNone(mailbox.mathesis_introduced([citation], ACCOUNT, ROOT))
