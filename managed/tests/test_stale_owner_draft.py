"""New inbound replies replace only unchanged receipt-owned drafts, offline."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlsplit

from managed import automation, control, delivery, mailbox, recheck
from managed.queue import digest
from managed.tasks import owner_draft_rebindable
from test_reply_threading import DraftGraph
from test_tasks import Releases, request


class StaleDraftGraph(DraftGraph):
    def __init__(self, packet):
        super().__init__(packet)
        self.deleted = {}
        self.previous = None
        self.lose_move = False

    def message(self, identity, key, wrong=False):
        return {**super().message(identity, key, wrong), 'parentFolderId': 'drafts-folder',
                'createdDateTime': '2026-11-01T06:00:00Z',
                'lastModifiedDateTime': '2026-11-01T06:00:00Z'}

    def request(self, path, method='GET', body=None, **kwargs):
        if path == '/me/mailFolders/deleteditems?$select=id':
            self.calls.append((path, method, body))
            return {'id': 'deleted-folder'}
        if path == '/me/mailFolders/drafts?$select=id':
            self.calls.append((path, method, body))
            return {'id': 'drafts-folder'}
        identity = unquote(urlsplit(path).path.split('/')[3]) if path.startswith('/me/messages/') else None
        if path.endswith('/move'):
            self.calls.append((path, method, body))
            assert method == 'POST' and body == {'destinationId': 'deleteditems'}
            draft = self.drafts.pop(identity)
            self.deleted[identity] = {**draft, 'parentFolderId': 'deleted-folder'}
            if self.lose_move:
                self.lose_move = False
                raise TimeoutError('Move accepted; response lost')
            return copy.deepcopy(self.deleted[identity])
        if identity in self.deleted:
            self.calls.append((path, method, body))
            return copy.deepcopy(self.deleted[identity])
        return super().request(path, method, body, **kwargs)

    def pages(self, path):
        rows = super().pages(path)
        if path.startswith('/me/messages?'):
            rows.extend(copy.deepcopy(list(self.deleted.values())))
            if self.previous:
                rows.append(copy.deepcopy(self.previous))
        return rows


class StaleOwnerDraftTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        (self.root / 'tables').mkdir()
        self.folder = self.root / 'ledger'
        self.folder.mkdir()
        self.remote = Releases()
        self.ledger = control.Ledger(self.remote, self.folder)
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(lambda: self.ledger.tasks.close())
        self.config = {'paused': False, 'kinds': {'reply': True}}
        self.old_packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        self.old_packet.update(kind='reply', thread_id='conversation',
                               latest_inbound_message_id='<old-inbound>', user_decision_ever=True)
        contacts = [{'id': 'contact-' + str(i), 'name': 'Professor Example', 'email': address}
                    for i, address in enumerate(self.old_packet['to'] + self.old_packet['cc'])]
        for name, value in [('contacts', {'contacts': contacts}), ('refusals', {'refusals': []}),
                            ('submissions', {'papers': []})]:
            (self.root / 'tables' / (name + '.json')).write_text(json.dumps(value))
        self.graph = StaleDraftGraph(self.old_packet)
        self.box = mailbox.GraphMailbox(self.graph, {'account': self.old_packet['sender'], 'reconciled': True})
        self.receipt = self.box.save_draft(self.old_packet, 'old-attempt')
        self.old_id = self.receipt['remote_id']
        req = request('reply-old', 'contact-0', 'reply')
        req['inputs'] = self.inputs(self.graph.inbound)
        old = self.ledger.tasks.add(req)
        self.ledger.tasks.update(old['id'], old['revision'], 'owner-draft', {
            'result': {'packet': self.old_packet}, 'draft_receipt': self.receipt})
        self.graph.previous = {**copy.deepcopy(self.graph.inbound), 'id': 'old-inbound'}
        self.graph.inbound.update(internetMessageId='<new-inbound>', receivedDateTime='2026-11-02T05:00:00Z')
        self.packet = {**self.old_packet, 'latest_inbound_message_id': '<new-inbound>',
                       'body': 'Dear Professor Example,\n\nThe updated synthetic result is 7.\n'}
        self.graph.packet = self.packet
        self.graph.calls.clear()

    def inputs(self, incoming):
        return {'thread_id': incoming['conversationId'],
                'latest_inbound_message_id': incoming['internetMessageId'],
                'thread': [copy.deepcopy(incoming)], 'user_decision_ever': True}

    def stage(self):
        req = request('reply-new', 'contact-0', 'reply')
        req['inputs'] = self.inputs(self.graph.inbound)
        return self.ledger.tasks.add(req)

    def approve(self):
        row = self.stage()
        result = {'schema_version': 1, 'task_id': row['id'], 'outcome': 'completed',
                  'report': 'Synthetic checked update.', 'artifacts': [], 'packet': self.packet,
                  'routing': {'mail': 'owner', 'questions': [], 'independent_submission': None}}
        row = self.ledger.tasks.update(row['id'], row['revision'], 'awaiting-review', {'result': result})
        review = control.sign_review({'binding': self.ledger.tasks.review_binding(row),
            'reviewer': 'local-claude-loop', 'verdict': 'PASS', 'reason': 'Synthetic independent review.',
            'evidence_ref': 'fixture:review'}, 'stale-draft-secret')
        row = self.ledger.tasks.verdict(review, 'stale-draft-secret')
        return self.ledger.tasks.update(row['id'], row['revision'], 'owner-draft', row['data'])

    def tick(self, config=None):
        delivery.advance(self.ledger, config or self.config, self.root, self.box)

    def conflict(self):
        self.approve()
        self.graph.drafts[self.old_id]['body']['content'] = 'Owner edited the older draft.'
        self.tick()
        row = self.ledger.tasks.get('reply-new')
        self.assertEqual(row['data']['stale_draft_conflict']['remote_id'], self.old_id)
        self.graph.calls.clear()
        return row

    def work(self):
        with patch('managed.daily_local.status', return_value={}):
            return automation.work(self.ledger.tasks, self.root)

    def test_conflict_in_drafts_is_rechecked_each_tick_before_workflow_gate(self):
        original = self.conflict()
        events = self.ledger.tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0]
        with patch.object(self.ledger, 'save', wraps=self.ledger.save) as save, \
                patch('managed.control.workflow', return_value='c' * 64):
            for _ in range(2):
                self.graph.calls.clear()
                self.tick()
                row = self.ledger.tasks.get('reply-new')
                self.assertEqual(row['data']['stale_draft_conflict'], original['data']['stale_draft_conflict'])
                self.assertNotIn('stale_draft_conflict_resolved', row['data'])
                self.assertEqual(row['revision'], original['revision'])
                self.assertEqual(self.ledger.tasks.db.execute(
                    'SELECT COUNT(*) FROM task_events').fetchone()[0], events)
                save.assert_not_called()
                self.assertFalse(owner_draft_rebindable(row, 'c' * 64))
                self.assertEqual(self.work()['owner_draft_exceptions'][0]['blocker'], 'stale-user-draft')
                self.assertTrue(any(path.startswith('/me/messages/' + self.old_id + '?')
                                    for path, _, _ in self.graph.calls))
                self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
        self.assertEqual(len(self.graph.mimes), 1)

    def test_due_conflict_with_changed_conversation_cannot_save_another_draft(self):
        original = self.conflict()
        self.graph.drafts[self.old_id]['conversationId'] = 'changed-conversation'
        edited = copy.deepcopy(self.graph.drafts[self.old_id])
        retry_at = recheck.next_at(self.ledger.tasks, 'owner-draft', 'reply-new',
                                  delivery._owner_draft_recheck_binding(original))
        self.assertIsNotNone(retry_at)
        with patch.object(self.ledger.tasks, 'clock', return_value=retry_at + 1):
            self.tick()
        self.assertEqual(len(self.graph.mimes), 1)
        row = self.ledger.tasks.get('reply-new')
        self.assertEqual(row['data']['stale_draft_conflict'], original['data']['stale_draft_conflict'])
        self.assertNotIn('stale_draft_conflict_resolved', row['data'])
        self.assertIn('Stale user draft remains unresolved', row['data']['last_error'])
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
        self.assertEqual(self.graph.drafts[self.old_id], edited)
        self.assertNotIn('draft_receipt', self.ledger.tasks.get('reply-new')['data'])

    def test_alternating_read_failures_preserve_reason_and_backoff_without_writes(self):
        original = self.conflict()
        events = self.ledger.tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0]
        with patch.object(self.ledger, 'save', wraps=self.ledger.save) as save:
            for fails in (True, False, True, False):
                with self.subTest(fails=fails), patch.object(
                        self.box, 'message', side_effect=HTTPError(
                            'fixture:message', 503, 'Read failed', {}, None) if fails else None,
                        return_value=copy.deepcopy(self.graph.drafts[self.old_id])):
                    self.tick()
                    row = self.assert_conflict(original)
                    self.assertEqual(row, original)
                    self.assertEqual(self.ledger.tasks.db.execute(
                        'SELECT COUNT(*) FROM task_events').fetchone()[0], events)
                    save.assert_not_called()
        self.assertEqual(len(self.graph.mimes), 1)

    def test_resolution_save_failure_preserves_original_error_and_does_not_recreate_conflict(self):
        self.conflict()
        self.graph.drafts.pop(self.old_id)
        with patch.object(self.ledger, 'save', side_effect=RuntimeError('Synthetic resolution save failed')):
            with self.assertRaisesRegex(RuntimeError, '^Synthetic resolution save failed$'):
                self.tick({'paused': True, 'kinds': self.config['kinds']})
        row = self.ledger.tasks.get('reply-new')
        self.assertNotIn('stale_draft_conflict', row['data'])
        self.assertEqual(row['data']['stale_draft_conflict_resolved'][-1]['reason'], 'hard-deleted')
        self.tick({'paused': True, 'kinds': self.config['kinds']})
        self.assertEqual(self.ledger.tasks.get('reply-new'), row)
        self.assertEqual(len(self.graph.mimes), 1)
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])

    def recover_after_workflow_change(self, destination):
        original = self.conflict()
        draft = self.graph.drafts.pop(self.old_id)
        if destination == 'deleteditems':
            self.graph.deleted[self.old_id] = {**draft, 'parentFolderId': 'deleted-folder'}
        elif destination == 'sentitems':
            self.graph.sent[self.old_id] = {**draft, 'isDraft': False, 'parentFolderId': 'sent-folder',
                                            'sentDateTime': '2026-11-02T07:00:00Z'}
        with patch('managed.control.workflow', return_value='c' * 64):
            self.tick()
            row = self.ledger.tasks.get('reply-new')
            self.assertNotIn('stale_draft_conflict', row['data'])
            evidence = row['data']['stale_draft_conflict_resolved'][-1]
            self.assertEqual(evidence['remote_id'], self.old_id)
            self.assertEqual(evidence['task_ids'], ['reply-old', 'reply-new'])
            self.assertIsInstance(evidence['at'], (int, float))
            self.assertNotIn('blocked_reason', evidence)
            self.assertEqual(evidence['observation'], {
                'absent': 'hard-deleted', 'deleteditems': 'outside-drafts', 'sentitems': 'not-draft'}[destination])
            self.assertEqual(evidence['parentFolderId'], {
                'absent': None, 'deleteditems': 'deleted-folder', 'sentitems': 'sent-folder'}[destination])
            self.assertNotIn('Stale user draft', row['data'].get('last_error', ''))
            if destination == 'deleteditems':
                self.assertEqual(evidence['folder'], 'deleteditems')
            elif destination == 'sentitems':
                self.assertEqual(evidence['internetMessageId'], '<' + self.old_id + '>')
            self.assertTrue(owner_draft_rebindable(row, 'c' * 64))
            snapshot = self.work()
            self.assertEqual(snapshot['owner_drafts'][0]['blocker'], 'workflow-changed')
            self.assertIsNone(snapshot['owner_drafts'][0]['stale_draft_conflict'])
            self.assertEqual(snapshot['owner_drafts'][0]['stale_draft_conflict_resolved'], [evidence])
            self.assertEqual(len(snapshot['owner_draft_rebind']), 1)
            self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
            self.assertEqual(len(self.graph.mimes), 1, 'Recovery cannot bypass workflow re-review')
            item = snapshot['owner_draft_rebind'][0]
            review = control.sign_review({
                'binding': item['binding'], 'rebind_workflow_hash': item['rebind_workflow_hash'],
                'reviewer': 'local-claude-loop', 'verdict': 'PASS',
                'reason': 'Checked the exact synthetic packet against the current workflow.',
                'evidence_ref': 'fixture:rebind'}, 'stale-draft-secret', kind='reply')
            self.ledger.tasks.verdict(review, 'stale-draft-secret')
            self.tick()
        row = self.ledger.tasks.get('reply-new')
        self.assertEqual(row['request'], original['request'])
        self.assertEqual(row['data']['result'], original['data']['result'])
        self.assertEqual(row['data']['stale_draft_conflict_resolved'], [evidence])
        if destination == 'sentitems':
            self.assertNotIn('draft_receipt', row['data'])
            self.assertIn('Actual Sent changed', row['data']['last_error'])
            self.assertEqual(len(self.graph.mimes), 1)
        else:
            self.assertEqual(row['data']['draft_receipt']['content_hash'], digest(self.packet))
            self.assertEqual(len(self.graph.mimes), 2)
        self.assertFalse([call for call in self.graph.calls
                          if call[1] == 'DELETE' or call[0].endswith(('/move', '/send'))])

    def test_absent_conflict_allows_workflow_rebind_and_save(self):
        self.recover_after_workflow_change('absent')

    def test_deleted_items_conflict_allows_workflow_rebind_and_save(self):
        self.recover_after_workflow_change('deleteditems')

    def test_sent_conflict_allows_rebind_but_new_sent_still_blocks_save(self):
        self.recover_after_workflow_change('sentitems')

    def assert_conflict(self, original):
        row = self.ledger.tasks.get('reply-new')
        conflict = row['data']['stale_draft_conflict']
        self.assertEqual(conflict['remote_id'], original['data']['stale_draft_conflict']['remote_id'])
        self.assertEqual(conflict['task_ids'], original['data']['stale_draft_conflict']['task_ids'])
        self.assertTrue(conflict['blocked_reason'])
        self.assertNotIn('stale_draft_conflict_resolved', row['data'])
        self.assertFalse(owner_draft_rebindable(row, 'c' * 64))
        self.assertEqual(row['data']['last_error'], original['data']['last_error'])
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
        return row

    def test_conflict_read_errors_never_clear_the_hold(self):
        original = self.conflict()
        # For 403, the complete all-folder read must also succeed before
        # absence can be established.
        for method, error in [
            ('message', HTTPError('fixture:message', status, 'Read failed', {}, None))
            for status in (403, 429, 500)
        ] + [('message', TimeoutError('Synthetic read timeout')),
             ('conversation_messages', HTTPError('fixture:thread', 503, 'Read failed', {}, None))]:
            with self.subTest(method=method, error=str(error)), \
                    patch('managed.control.workflow', return_value='c' * 64), \
                    patch.object(self.box, 'conversation_messages', side_effect=TimeoutError('Incomplete listing')), \
                    patch.object(self.box, method, side_effect=error):
                self.tick()
                row = self.assert_conflict(original)
                events = self.ledger.tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0]
                with patch.object(self.ledger, 'save', wraps=self.ledger.save) as save:
                    self.tick()
                    self.assertEqual(self.ledger.tasks.get(row['id'])['revision'], row['revision'])
                    self.assertEqual(self.ledger.tasks.db.execute(
                        'SELECT COUNT(*) FROM task_events').fetchone()[0], events)
                    save.assert_not_called()
        self.assertEqual(len(self.graph.mimes), 1)

    def test_by_id_draft_keeps_hold_when_conversation_lacks_it(self):
        original = self.conflict()
        with patch.object(self.box, 'thread', return_value=[]), \
                patch.object(self.box, 'conversation_messages', return_value=[]), \
                patch.object(self.box, 'message', wraps=self.box.message) as message:
            self.tick()
            message.assert_called_once_with(self.old_id)
        row = self.assert_conflict(original)
        self.assertEqual(row['revision'], original['revision'])

    def test_by_id_retryable_errors_keep_hold_with_complete_empty_conversation(self):
        original = self.conflict()
        for error in [HTTPError('fixture:message', status, 'Read failed', {}, None)
                      for status in (429, 500)] + [TimeoutError('Synthetic read timeout'),
                                                 URLError('Synthetic connection failed')]:
            with self.subTest(error=str(error)), \
                    patch.object(self.box, 'conversation_messages', return_value=[]), \
                    patch.object(self.box, 'message', side_effect=error):
                self.tick()
                self.assert_conflict(original)

    def test_forbidden_id_rechecks_drafts_once_when_conversation_changed(self):
        original = self.conflict()
        self.graph.drafts[self.old_id]['conversationId'] = 'changed-conversation'
        with patch.object(self.box, 'message', side_effect=HTTPError(
                'fixture:message', 403, 'Forbidden', {}, None)), \
                patch.object(self.box, 'messages', wraps=self.box.messages) as messages:
            self.tick()
            messages.assert_called_once_with('drafts')
        self.assert_conflict(original)
        self.assertEqual(len(self.graph.mimes), 1)

    def test_forbidden_id_needs_complete_available_drafts_recheck(self):
        original = self.conflict()
        with patch.object(self.box, 'message', side_effect=HTTPError(
                'fixture:message', 403, 'Forbidden', {}, None)), \
                patch.object(self.box, 'conversation_messages', return_value=[]):
            for result in (None, [{'isDraft': True}], TimeoutError('Synthetic Drafts read timeout')):
                with self.subTest(result=result), patch.object(
                        self.box, 'messages', return_value=result,
                        side_effect=result if isinstance(result, Exception) else None):
                    self.tick()
                    self.assert_conflict(original)
            with patch.object(self.box, 'messages', None):
                self.tick()
                self.assert_conflict(original)
        self.assertEqual(len(self.graph.mimes), 1)

    def test_conflict_folder_read_error_does_not_establish_absence(self):
        original = self.conflict()
        draft = self.graph.drafts.pop(self.old_id)
        self.graph.deleted[self.old_id] = {**draft, 'parentFolderId': 'deleted-folder'}
        with patch.object(self.box, 'conversation_messages', return_value=[]), \
                patch.object(self.box, 'drafts_folder_id', side_effect=TimeoutError('Folder read failed')):
            self.tick()
        self.assert_conflict(original)
        self.assertEqual(len(self.graph.mimes), 1)

    def test_disagreeing_reads_in_either_direction_preserve_draft(self):
        original = self.conflict()
        draft = copy.deepcopy(self.graph.drafts[self.old_id])
        outside = {**draft, 'parentFolderId': 'deleted-folder'}
        sent = {**draft, 'isDraft': False, 'parentFolderId': 'sent-folder'}
        for by_id, listed in [(draft, outside), (draft, sent), (outside, draft), (sent, draft)]:
            with self.subTest(by_id=by_id['parentFolderId'], listed=listed['parentFolderId']), \
                    patch.object(self.box, 'message', return_value=by_id), \
                    patch.object(self.box, 'conversation_messages', return_value=[listed]):
                self.tick()
                self.assert_conflict(original)

    def test_missing_id_read_does_not_override_conversation_draft(self):
        original = self.conflict()
        draft = copy.deepcopy(self.graph.drafts[self.old_id])
        for status in (403, 404):
            for listed in [draft, {**draft, 'parentFolderId': 'deleted-folder'}, {**draft, 'isDraft': False}]:
                with self.subTest(status=status, listed=listed), \
                        patch.object(self.box, 'message', side_effect=HTTPError(
                            'fixture:message', status, 'Not found', {}, None)), \
                        patch.object(self.box, 'conversation_messages', return_value=[listed]):
                    self.tick({**self.config, 'paused': True})
                    self.assert_conflict(original)

    def paginated_conflict(self, status, tail):
        original = self.conflict()
        self.graph.drafts.pop(self.old_id)
        # Run the real pagination implementation against offline Graph pages.
        def page(path, method='GET', body=None):
            self.graph.calls.append((path, method, body))
            if path.startswith('/me/mailFolders/drafts/messages?'):
                return {'value': []}
            if path == '/synthetic-next':
                if isinstance(tail, Exception):
                    raise tail
                return {'value': tail}
            self.assertTrue(path.startswith('/me/messages?'))
            return {'value': [self.graph.inbound],
                    '@odata.nextLink': mailbox.Graph.BASE + '/synthetic-next'}
        with patch.object(self.box, 'message', side_effect=HTTPError(
                'fixture:message', status, 'Not found', {}, None)), \
                patch.object(self.graph, 'BASE', mailbox.Graph.BASE, create=True), \
                patch.object(self.graph, 'request', side_effect=page), \
                patch.object(self.graph, 'pages', side_effect=lambda path: mailbox.Graph.pages(self.graph, path)):
            self.tick({**self.config, 'paused': True})
        self.assertEqual(sum(path == '/synthetic-next' for path, _, _ in self.graph.calls), 1)
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
        return original, self.ledger.tasks.get('reply-new')

    def test_hard_deleted_403_requires_complete_paginated_absence(self):
        original, row = self.paginated_conflict(403, [])
        self.assertNotIn('stale_draft_conflict', row['data'])
        evidence = row['data']['stale_draft_conflict_resolved'][-1]
        self.assertEqual(evidence['reason'], 'hard-deleted')
        self.assertEqual(evidence['by_id_status'], 403)
        self.assertEqual(evidence['remote_id'], self.old_id)
        self.assertIsInstance(evidence['at'], (int, float))
        self.assertNotIn('last_error', row['data'])
        self.assertEqual(row['data']['review'], original['data']['review'])

    def test_hard_deleted_404_requires_complete_paginated_absence(self):
        _, row = self.paginated_conflict(404, [])
        self.assertEqual(row['data']['stale_draft_conflict_resolved'][-1]['by_id_status'], 404)

    def test_id_on_later_page_in_any_folder_prevents_hard_deleted_clear(self):
        # Even an isDraft=true row excluded by thread() vetoes hard deletion.
        original, _ = self.paginated_conflict(403, [{'id': self.old_id, 'isDraft': True,
                                                    'parentFolderId': 'deleted-folder'}])
        self.assert_conflict(original)

    def test_failed_later_page_prevents_hard_deleted_clear(self):
        original, _ = self.paginated_conflict(403, HTTPError('fixture:next', 500, 'Read failed', {}, None))
        self.assert_conflict(original)

    def test_incomplete_or_unavailable_inventory_keeps_forbidden_id_blocked(self):
        original = self.conflict()
        for inventory in (None, {}, [None], [{'isDraft': False}]):
            with self.subTest(inventory=inventory), \
                    patch.object(self.box, 'message', side_effect=HTTPError(
                        'fixture:message', 403, 'Forbidden', {}, None)), \
                    patch.object(self.box, 'conversation_messages', return_value=inventory):
                self.tick()
                self.assert_conflict(original)
        with patch.object(self.box, 'conversation_messages', None):
            self.tick()
            self.assert_conflict(original)

    def test_outside_drafts_records_other_folder_and_resolution_history(self):
        original = self.conflict()
        draft = self.graph.drafts.pop(self.old_id)
        legacy = {'remote_id': 'earlier-draft', 'observation': 'outside-drafts', 'at': 1}
        row = self.ledger.tasks.get('reply-new')
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], {
            **row['data'], 'stale_draft_conflict_resolved': legacy})
        self.graph.deleted[self.old_id] = {**draft, 'parentFolderId': 'archive-folder'}
        for index in range(6):
            self.tick({**self.config, 'paused': True})
            row = self.ledger.tasks.get('reply-new')
            history = row['data']['stale_draft_conflict_resolved']
            self.assertEqual(history[-1]['folder'], 'other')
            self.assertNotIn('blocked_reason', history[-1])
            self.assertEqual(history[-1]['lastModifiedDateTime'], draft['lastModifiedDateTime'])
            if len(history) == 2:
                self.assertEqual(history[0], legacy)
            self.assertLessEqual(len(history), 5)
            if index < 5:
                self.ledger.tasks.update(row['id'], row['revision'], row['state'], {
                    **row['data'], 'stale_draft_conflict': original['data']['stale_draft_conflict']})
        self.assertEqual(len(history), 5)

    def test_resolution_during_pause_is_read_only_and_preserves_stale_review(self):
        original = self.conflict()
        self.graph.drafts.pop(self.old_id)
        with patch('managed.control.workflow', return_value='c' * 64):
            self.tick({**self.config, 'paused': True})
            row = self.ledger.tasks.get('reply-new')
            self.assertNotIn('stale_draft_conflict', row['data'])
            self.assertTrue(owner_draft_rebindable(row, 'c' * 64))
        self.assertEqual(row['data']['review'], original['data']['review'])
        self.assertEqual(row['data']['result'], original['data']['result'])
        self.assertEqual(len(self.graph.mimes), 1)
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])

    def test_conflict_can_still_use_unchanged_draft_retirement_with_evidence(self):
        self.conflict()
        self.graph.drafts[self.old_id]['body']['content'] = self.old_packet['body']
        # Retirement remains gated by the ordinary delivery retry deadline.
        retry_at = recheck.next_at(self.ledger.tasks, 'owner-draft', 'reply-new',
                                  delivery._owner_draft_recheck_binding(self.ledger.tasks.get('reply-new')))
        with patch.object(self.ledger.tasks, 'clock', return_value=retry_at + 1):
            self.tick()
        self.assert_replaced()
        row = self.ledger.tasks.get('reply-new')
        self.assertNotIn('stale_draft_conflict', row['data'])
        self.assertEqual(row['data']['stale_draft_conflict_resolved'][-1]['observation'], 'outside-drafts')

    def assert_replaced(self):
        old, new = (self.ledger.tasks.get(name) for name in ('reply-old', 'reply-new'))
        self.assertEqual(old['state'], 'superseded')
        self.assertEqual(old['data']['superseded_by'], new['id'])
        self.assertEqual(old['data']['draft_receipt']['remote_id'], self.old_id)
        self.assertIn(self.old_id, self.graph.deleted)
        self.assertNotIn(self.old_id, self.graph.drafts)
        receipt = new['data']['draft_receipt']
        self.assertEqual(receipt['content_hash'], digest(self.packet))
        self.assertTrue(self.box.matches(self.graph.drafts[receipt['remote_id']], self.packet))
        self.assertEqual(new['data']['stale_draft_replacement']['remote_id'], self.old_id)
        self.assertEqual(new['data']['stale_draft_replacement']['phase'], 'moved')
        self.assertTrue(new['data']['stale_draft_replacement']['verified_absent'])
        self.assertEqual(new['data']['stale_draft_replacement']['unchanged']['content_hash'], digest(self.old_packet))
        self.assertFalse(any(method == 'DELETE' or path.endswith('/send') for path, method, _ in self.graph.calls))

    def test_unchanged_stale_draft_is_moved_then_latest_draft_saved(self):
        self.approve()
        self.tick()
        self.assert_replaced()
        moves = [call for call in self.graph.calls if call[0].endswith('/move')]
        self.assertEqual(moves, [('/me/messages/' + self.old_id + '/move', 'POST',
                                 {'destinationId': 'deleteditems'})])

    def test_edited_or_uncertain_stale_draft_is_preserved_with_both_tasks_in_exception(self):
        changes = [
            {'lastModifiedDateTime': '2026-11-02T06:00:00Z'},
            {'body': {'contentType': 'text', 'content': 'Owner edits, even with unchanged timestamps.'}},
            {'createdDateTime': 'unknown', 'lastModifiedDateTime': 'unknown'},
        ]
        self.approve()
        original = copy.deepcopy(self.graph.drafts[self.old_id])
        for change in changes:
            with self.subTest(change=change):
                edited = {**copy.deepcopy(original), **change}
                self.graph.drafts[self.old_id] = edited
                self.tick()
                self.assertEqual(self.graph.drafts[self.old_id], edited)
                self.assertEqual(len(self.graph.mimes), 1)
                self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
                with patch('managed.daily_local.status', return_value={}):
                    exceptions = automation.work(self.ledger.tasks, self.root)['owner_draft_exceptions']
                self.assertEqual(len(exceptions), 1)
                self.assertEqual(exceptions[0]['blocker'], 'stale-user-draft')
                self.assertEqual(exceptions[0]['task_ids'], ['reply-old', 'reply-new'])
                self.assertEqual(exceptions[0]['remote_id'], self.old_id)

    def test_missing_timestamps_use_exact_saved_content_hash(self):
        self.approve()
        draft = self.graph.drafts[self.old_id]
        draft.pop('createdDateTime'); draft.pop('lastModifiedDateTime')
        self.tick()
        self.assert_replaced()

    def test_missing_timestamps_and_content_hash_preserve_uncertain_draft(self):
        self.approve()
        draft = self.graph.drafts[self.old_id]
        draft.pop('createdDateTime'); draft.pop('lastModifiedDateTime')
        old = self.ledger.tasks.get('reply-old')
        receipt = {k: v for k, v in self.receipt.items() if k != 'content_hash'}
        self.ledger.tasks.update(old['id'], old['revision'], old['state'],
                                 {**old['data'], 'draft_receipt': receipt})
        self.tick()
        self.assertIn(self.old_id, self.graph.drafts)
        self.assertEqual(self.ledger.tasks.get('reply-new')['data']['stale_draft_conflict']['remote_id'], self.old_id)
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])

    def test_edit_during_preflight_is_preserved_before_move(self):
        self.approve()
        preflight = self.box.preflight
        def edited(*args, **kwargs):
            result = preflight(*args, **kwargs)
            self.graph.drafts[self.old_id]['body']['content'] = 'Owner edited during preflight.'
            return result
        with patch.object(self.box, 'preflight', side_effect=edited):
            self.tick()
        self.assertEqual(self.graph.drafts[self.old_id]['body']['content'], 'Owner edited during preflight.')
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
        self.assertIn('stale_draft_conflict', self.ledger.tasks.get('reply-new')['data'])

    def test_pause_and_stale_review_prevent_moves(self):
        self.approve()
        self.tick({**self.config, 'paused': True})
        new = self.ledger.tasks.get('reply-new')
        result = {**new['data']['result'], 'report': 'Changed after PASS.'}
        self.ledger.tasks.update(new['id'], new['revision'], new['state'], {**new['data'], 'result': result})
        self.tick()
        self.assertIn(self.old_id, self.graph.drafts)
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])

    def test_unknown_draft_is_preserved(self):
        self.approve()
        old = self.ledger.tasks.get('reply-old')
        self.ledger.tasks.update(old['id'], old['revision'], old['state'],
                                 {**old['data'], 'draft_receipt': {'remote_id': 'another-id'}})
        self.tick()
        self.assertIn(self.old_id, self.graph.drafts)
        self.assertFalse([call for call in self.graph.calls if call[1] != 'GET'])
        self.assertIn('A server draft already exists', self.ledger.tasks.get('reply-new')['data']['last_error'])

    def test_lost_move_response_restores_intent_and_does_not_move_or_create_twice(self):
        self.approve()
        self.graph.lose_move = True
        self.tick()
        self.assertEqual(len(self.graph.mimes), 1)
        self.assertIn(self.old_id, self.graph.deleted)
        self.ledger.tasks.close()
        self.folder = Path(tempfile.mkdtemp(dir=self.root))
        self.ledger = control.Ledger(self.remote, self.folder)
        self.assertEqual(self.ledger.tasks.get('reply-new')['data']['stale_draft_replacement']['phase'], 'move-intent')
        self.tick()
        self.assert_replaced()
        self.tick()
        self.assertEqual(len(self.graph.mimes), 2)
        self.assertEqual(len([call for call in self.graph.calls if call[0].endswith('/move')]), 1)

    def test_new_inbound_supersedes_unsent_owner_draft_and_revising_tasks(self):
        old = self.ledger.tasks.get('reply-old')
        req = request('reply-revising', 'contact-0', 'reply')
        req['inputs'] = copy.deepcopy(old['request']['inputs'])
        revising = self.ledger.tasks.add(req)
        self.ledger.tasks.update(revising['id'], revising['revision'], 'revising', {'reason': 'Improve reply'})
        new = self.stage()
        for name in ('reply-old', 'reply-revising'):
            row = self.ledger.tasks.get(name)
            self.assertEqual(row['state'], 'superseded')
            self.assertEqual(row['data']['superseded_by'], new['id'])
        self.assertIn(self.old_id, self.graph.drafts, 'Staging alone must not change Drafts')

    def test_same_or_older_inbound_other_conversation_and_sent_tasks_are_not_superseded(self):
        original = self.ledger.tasks.get('reply-old')
        for name, changes in [
            ('same-inbound', {'internetMessageId': '<old-inbound>'}),
            ('older-inbound', {'receivedDateTime': '2026-10-31T05:00:00Z'}),
            ('other-conversation', {'conversationId': 'another-conversation'}),
        ]:
            with self.subTest(name=name):
                req = request(name, 'contact-0', 'reply')
                req['inputs'] = self.inputs({**self.graph.inbound, **changes})
                self.ledger.tasks.add(req)
                self.assertEqual(self.ledger.tasks.get('reply-old'), original)
        self.ledger.tasks.update(original['id'], original['revision'], 'owner-draft',
                                 {**original['data'], 'sent_receipt': {'remote_id': 'sent-copy'}})
        self.stage()
        self.assertEqual(self.ledger.tasks.get('reply-old')['state'], 'owner-draft')


if __name__ == '__main__':
    unittest.main()
