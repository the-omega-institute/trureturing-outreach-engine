"""Synthetic coordinator conversion and Graph follow-up checks."""
import base64
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from fixture_config import use_example_config
from managed import control, mailbox, thread_staging
from managed.queue import GateError
from test_tasks import CMA, Releases, request, use_fixture_workflow_revisions

FIXTURE = json.loads((Path(__file__).resolve().parents[2] /
                      'rust/parity/paper_held_conversion.json').read_text())


def addr(address):
    return {'emailAddress': {'address': address}}


class PaperHeldConversionTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        use_example_config()

    def test_shared_cases_through_two_coordinator_ticks(self):
        for case in FIXTURE['cases']:
            with self.subTest(case=case['name']), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / 'tables').mkdir()
                tables = copy.deepcopy(FIXTURE['tables'])
                if case.get('administrative_only'):
                    tables['threads']['lines'] = [FIXTURE['administrative']]
                if case.get('refused'):
                    tables['refusals']['refusals'] = [{'id': 'invented-refusal', 'active': True,
                                                       'emails': [case['refused']]}]
                for name, table in tables.items():
                    (root / 'tables' / f'{name}.json').write_text(json.dumps(table))
                ledger = control.Ledger(Releases(), root)
                self.addCleanup(ledger.tasks.close)
                cfg = {**copy.deepcopy(FIXTURE['config']), 'paused': False, 'max_active': 0,
                       'kinds': {'firstcontact': True, 'reply': True}, 'agent_template': {}}
                if not (case.get('thread') or case.get('outcome')):
                    cfg['firstcontact']['paper_held'] = {'mode': case['mode']} if 'mode' in case else {}
                inputs = copy.deepcopy(FIXTURE['inputs'])
                reason = 'paper-author-already-contacted'
                ids = ['invented-alden']
                if case.get('index'):
                    inputs.update(excluded_recipients=[])
                    inputs['recipient_emails'].append('alden@example.org')
                    reason = ('First-contact index gate refused alden@example.org: '
                              'already-contacted-use-the-existing-thread')
                    ids = []
                value = {**request('invented-held', 'invented-briar', 'firstcontact'), 'inputs': inputs}
                old = ledger.tasks.add(value)
                old = ledger.tasks.update(old['id'], old['revision'], 'held',
                                          {'reason': reason, 'excluded_contact_ids': ids})
                cma = CMA()
                with patch.object(control, 'ROOT', root):
                    control.advance(ledger, cma, cfg, root, revision='b' * 40)
                    rows = ledger.tasks.all()
                    events = ledger.tasks.db.execute('SELECT * FROM task_events').fetchall()
                    control.advance(ledger, cma, cfg, root, revision='b' * 40)
                self.assertEqual(ledger.tasks.all(), rows)
                self.assertEqual(ledger.tasks.db.execute('SELECT * FROM task_events').fetchall(), events)
                self.assertFalse(cma.creates)
                if case.get('thread'):
                    first, reply = rows
                    self.assertEqual(first['state'], 'superseded')
                    self.assertEqual(reply['state'], 'queued')
                    self.assertEqual(first['data']['successor'], reply['id'])
                    self.assertEqual(reply['request']['inputs']['thread_ref']['thread_id'], case['thread'])
                    self.assertEqual(reply['request']['inputs']['converted_firstcontact'],
                                     {'task_id': old['id'], 'pipeline': inputs['pipeline'], 'result': inputs['result'],
                                      'to': ['alden@example.org'], 'cc': case['cc']})
                elif case.get('outcome'):
                    self.assertEqual(len(rows), 1)
                    self.assertEqual(rows[0]['state'], 'held')
                    self.assertEqual(rows[0]['data']['paper_held_conversion'], case['outcome'])
                else:
                    self.assertEqual(rows, [old])

    def test_local_queue_keeps_mailbox_discovery_as_a_structured_hold(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'tables').mkdir()
            for name in ('contacts', 'refusals'):
                (root / 'tables' / f'{name}.json').write_text(json.dumps(FIXTURE['tables'][name]))
            ledger = control.Ledger(Releases(), root)
            self.addCleanup(ledger.tasks.close)
            cfg = {**copy.deepcopy(FIXTURE['config']), 'paused': False, 'max_active': 2,
                   'kinds': {'firstcontact': True, 'reply': True}, 'agent_template': {},
                   'sandbox_pool': {'max_sandboxes': 1, 'agents_per_sandbox': 1,
                                    'local_kinds': ['firstcontact'],
                                    'groups': [{'name': 'mail', 'kinds': ['reply'], 'max_sandboxes': 1}]}}
            addresses = ['alden@example.org', 'briar@example.org']
            value = {**request('invented-queued', 'invented-alden', 'firstcontact'),
                     'inputs': {'recipient_emails': addresses}}
            old = ledger.tasks.add(value)
            box = Mock()
            box.settings = {'reconciled': True}
            box.verify_owner.return_value = 'sender@example.org'
            box.recipient_history.side_effect = lambda address: [{
                'id': 'invented-notice', 'conversationId': 'invented-admin',
                'internetMessageId': '<invented-notice@example.org>',
                'from': addr(address), 'toRecipients': [addr('sender@example.org')],
                'receivedDateTime': '2026-12-18T00:00:00Z',
            }] if address == addresses[0] else []
            cma = CMA()
            with patch.object(control, 'ROOT', root):
                control.advance(ledger, cma, cfg, root, revision='b' * 40, mailbox=box)
                held = ledger.tasks.get(old['id'])
                self.assertEqual(held['state'], 'held')
                self.assertEqual(held['data']['reason'], 'paper-author-already-contacted')
                self.assertEqual(held['data']['excluded_contact_ids'], ['invented-alden'])
                control.advance(ledger, cma, cfg, root, revision='b' * 40, mailbox=box)
            self.assertEqual(ledger.tasks.get(old['id'])['data']['paper_held_conversion'], 'no-research-thread')
            self.assertFalse(cma.creates)

    def test_outgoing_only_hydration_and_fresh_delivery_preflight(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'tables').mkdir()
            for name, table in FIXTURE['tables'].items():
                (root / 'tables' / f'{name}.json').write_text(json.dumps(table))
            converted = {'to': ['alden@example.org'], 'cc': ['briar@example.org']}
            value = thread_staging.build_request('invented-older', 'reply', 'Deliver the proof.', root, 'b' * 40)
            value['inputs']['converted_firstcontact'] = converted
            sent = {'id': 'invented-sent', 'conversationId': 'invented-graph',
                    'internetMessageId': '<invented-older@example.org>', 'sentDateTime': '2026-12-01T00:00:00Z',
                    'from': addr('sender@example.org'), 'toRecipients': [addr('alden@example.org')],
                    'ccRecipients': [], 'body': {'contentType': 'text', 'content': 'Earlier letter'}}
            graph = Mock()
            box = mailbox.GraphMailbox(graph, {'account': 'sender@example.org', 'reconciled': True})
            box.verify_owner = Mock(return_value='sender@example.org')
            box.conversation_for_message = Mock(return_value='invented-graph')
            box.research_thread = Mock(return_value=[sent])
            box.thread = Mock(return_value=[sent])
            row = {'request': value, 'kind': 'reply'}
            resolved = thread_staging.resolve(row, box, Mock(), root)
            self.assertEqual(resolved['reply_source_direction'], 'outgoing')
            self.assertEqual(resolved['latest_inbound_message_id'], sent['internetMessageId'])
            self.assertNotIn('mailbox_observation', resolved)
            req = {**value, 'inputs': {**value['inputs'], **resolved}}
            packet = {'kind': 'reply', 'thread_id': sent['conversationId'], 'sender': 'sender@example.org',
                      'latest_inbound_message_id': sent['internetMessageId'], **converted,
                      'attachments': [], 'body': 'An invented proof.', 'subject': 'An invented identity'}
            policy = box.preflight(packet, req)
            self.assertEqual(policy['recipient_exception']['added'], ['briar@example.org'])
            for cc in ([], ['briar@example.org', 'celyn@example.org']):
                with self.assertRaisesRegex(GateError, 'Reply-all recipients differ'):
                    box.preflight({**packet, 'cc': cc}, req)
            with self.assertRaisesRegex(GateError, 'has no incoming message'):
                box.preflight(packet, {'inputs': resolved})
            box.preflight(packet, req)
            # Draft creation reads the exact Sent anchor and its threading headers.
            box.message = Mock(side_effect=[sent, GateError('Synthetic draft readback stopped')])
            graph.mime.side_effect = GateError('Synthetic transport stopped')
            with self.assertRaisesRegex(GateError, 'Synthetic transport stopped'):
                box.create_draft(packet, 'invented-attempt', quote_source=True)
            box.message.assert_called_once_with('invented-sent', html_body=False)
            raw = base64.b64decode(graph.mime.call_args.args[1])
            self.assertIn(b'In-Reply-To: <invented-older@example.org>', raw)
            self.assertNotIn(b'Earlier letter', raw)
            incoming = {**sent, 'id': 'invented-in', 'internetMessageId': '<invented-in@example.org>',
                        'from': addr('alden@example.org'), 'toRecipients': [addr('sender@example.org')],
                        'receivedDateTime': '2026-12-02T00:00:00Z'}
            box.thread.return_value = [sent, incoming]
            with self.assertRaisesRegex(GateError, 'A newer incoming message'):
                box.preflight(packet, req)
            latest = {**packet, 'latest_inbound_message_id': incoming['internetMessageId']}
            self.assertEqual(box.preflight(latest, req)['recipient_exception']['basis'], 'converted-firstcontact')
