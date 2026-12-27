"""Synthetic bounds, fault isolation and read-only recovery acceptance."""
import copy
import io
import json
import unittest
from urllib.error import HTTPError
from contextlib import redirect_stderr
from unittest.mock import Mock, patch

from managed import delivery, owner_drafts, recheck
from managed.queue import GateError, canonical, digest
import test_thread_recipients as thread_fixtures

# These exercise local injection/serialization boundaries rather than replayable
# provider observations. All other delivery invocations can be extracted.
SCENARIO_NATIVE_ONLY = {
    'test_native_selection_failure_does_not_stop_ordinary_save',
    'test_stale_recovery_writer_does_not_abort_other_rows',
    'test_projection_bound_with_ten_thousand_large_unrelated_rows',
    'test_revision_preflight_uses_same_context_adapter',
    'test_native_adapter_uses_owner_label_and_explicit_bound',
}


class OwnerDraftRound2Tests(unittest.TestCase):
    setUp = thread_fixtures.OwnerDraftCrossConversationTests.setUp
    tearDown = thread_fixtures.OwnerDraftCrossConversationTests.tearDown
    tables = thread_fixtures.OwnerDraftCrossConversationTests.tables
    add = thread_fixtures.OwnerDraftCrossConversationTests.add
    result = thread_fixtures.OwnerDraftCrossConversationTests.result
    review = thread_fixtures.OwnerDraftCrossConversationTests.review
    route = thread_fixtures.OwnerDraftCrossConversationTests.route
    prepare = thread_fixtures.OwnerDraftCrossConversationTests.prepare
    covering_draft = thread_fixtures.OwnerDraftCrossConversationTests.covering_draft
    deliver = thread_fixtures.OwnerDraftCrossConversationTests.deliver
    assert_held = thread_fixtures.OwnerDraftCrossConversationTests.assert_held
    assert_saved = thread_fixtures.OwnerDraftCrossConversationTests.assert_saved

    def held(self):
        row, reviewed, box = self.prepare()
        held = self.deliver(row, box)
        self.assert_held(held, box)
        return held, reviewed, box

    def make_due(self, row):
        self.ledger.tasks.clock = lambda: row['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1

    def held_continuation(self, purpose, earlier_state=None):
        parent, reviewed_parent, box = self.prepare()
        link = {'task_id': parent['id'], 'purpose': purpose,
                'result_hash': digest(reviewed_parent['data']['result'])}
        if earlier_state:
            earlier = self.add('earlier-continuation')
            request = copy.deepcopy(earlier['request'])
            request['inputs'].update(thread_id='thread-1', automation_parent=link)
            self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                        (canonical(request), earlier['id']))
            self.ledger.tasks.update(earlier['id'], earlier['revision'], earlier_state,
                                    {'result': self.result(earlier, route='owner')})
        continuation = self.add('held-continuation')
        request = copy.deepcopy(continuation['request'])
        request['inputs'].update(thread_id='thread-1', automation_parent=link)
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                    (canonical(request), continuation['id']))
        continuation = self.ledger.tasks.get(continuation['id'])
        reviewed = self.review(continuation, self.result(continuation, route='owner'))
        parent = self.ledger.tasks.get(parent['id'])
        parent = self.ledger.tasks.update(parent['id'], parent['revision'], 'revising',
                                         {**parent['data'], 'continuation_id': continuation['id']})
        self.route()
        held = self.deliver(continuation, box)
        self.assert_held(held, box)
        self.make_due(held)
        self.history.append(self.covering_draft())
        return parent, held, reviewed, box

    def assert_continuation_recovers(self, purpose):
        parent, held, reviewed, box = self.held_continuation(purpose)
        inventory = owner_drafts.recovery_listing(self.ledger.tasks, self.cfg)
        self.assertEqual([(r['task_id'], r['eligible']) for r in inventory['rows']],
                         [(held['id'], True)])
        recovered = self.deliver(held, box)
        self.assertEqual(recovered['state'], 'owner-draft')
        self.assertEqual(recovered['data']['result'], reviewed['data']['result'])
        self.assertEqual(recovered['data']['review'], reviewed['data']['review'])
        self.assertNotIn('hold_kind', recovered['data'])
        self.assertNotIn('hold_reason', recovered['data'])
        box.save_draft.assert_not_called()
        self.assert_saved(self.deliver(recovered, box), reviewed, box)
        self.assertEqual(self.ledger.tasks.get(parent['id']), parent)

    def test_revision_continuation_recovers_past_revising_parent(self):
        self.assert_continuation_recovers('revision')

    def test_guard_continuation_recovers_past_revising_parent(self):
        self.assert_continuation_recovers('guard-continuation')

    def test_earlier_active_continuation_still_excludes_recovery(self):
        parent, held, _, box = self.held_continuation('revision', 'awaiting-review')
        reads = box.recipient_history.call_count
        inventory = owner_drafts.recovery_listing(self.ledger.tasks, self.cfg)
        self.assertFalse(inventory['rows'][0]['eligible'])
        self.assertEqual(self.deliver(held, box), held)
        self.assertEqual(box.recipient_history.call_count, reads)
        self.assert_held(held, box)
        self.assertEqual(self.ledger.tasks.get(parent['id']), parent)

    def test_later_terminal_continuation_still_excludes_recovery(self):
        parent, held, _, box = self.held_continuation('guard-continuation')
        later = self.add('later-reply')
        request = copy.deepcopy(later['request'])
        request['inputs'].update(thread_id='thread-1', automation_parent={
            'task_id': parent['id'], 'purpose': 'guard-continuation',
            'result_hash': digest(parent['data']['result'])})
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                    (canonical(request), later['id']))
        self.ledger.tasks.update(later['id'], later['revision'], 'verified',
                                {'result': self.result(later, route='owner')})
        reads = box.recipient_history.call_count
        inventory = owner_drafts.recovery_listing(self.ledger.tasks, self.cfg)
        self.assertFalse(inventory['rows'][0]['eligible'])
        self.assertEqual(self.deliver(held, box), held)
        self.assertEqual(box.recipient_history.call_count, reads)
        self.assert_held(held, box)
        self.assertEqual(self.ledger.tasks.get(parent['id']), parent)

    def test_projection_bound_with_ten_thousand_large_unrelated_rows(self):
        row, _, _ = self.prepare()
        saved = copy.deepcopy(self.ledger.tasks.get(row['id']))
        row = saved
        packet = saved['data']['result']['packet']
        saved['data']['draft_receipt'] = {'remote_id': 'ours', 'conversationId': 'other-thread',
            'content_hash': digest(packet), 'saved_at': '2026-11-03T02:00:00Z'}
        self.ledger.tasks.update(saved['id'], saved['revision'], 'owner-draft', saved['data'])
        payload = canonical({'irrelevant': 'synthetic ledger padding ' * 1100})
        self.assertGreater(10000 * len(payload.encode()), 224 * 1024 * 1024)
        self.ledger.tasks.db.executemany(
            'INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?,?)',
            ((f'synthetic-{i}', '{}', 'unused', 'fixture', 'research', 'verified', 1, payload, 0)
             for i in range(10000)))
        native = owner_drafts.native
        calls = []
        def bounded(operation, **evidence):
            calls.append((operation, len(canonical(evidence).encode())))
            return native(operation, **evidence)
        with (patch.object(self.ledger.tasks, 'all', side_effect=AssertionError('Full ledger read')),
              patch.object(owner_drafts, 'native', side_effect=bounded)):
            request = delivery._mailbox_request(row, self.ledger.tasks)
        self.assertEqual(len(request['owner_draft']['saved_replies']), 1)
        self.assertEqual(calls[0][0], 'context')
        self.assertLess(calls[0][1], 4096)

    def test_native_adapter_uses_owner_label_and_explicit_bound(self):
        with patch.object(owner_drafts, 'call_native', return_value={}) as call:
            owner_drafts.native('context', rows=[])
        self.assertEqual(call.call_args.kwargs['label'], 'Owner-draft')
        self.assertGreater(call.call_args.kwargs['input_bound'], 0)

    def test_no_graph_reads_until_due_and_recheck_survives_restore(self):
        held, _, box = self.held()
        reads = (box.graph.request.call_count, box.graph.pages.call_count, box.recipient_history.call_count)
        self.assertEqual(self.deliver(held, box), held)
        self.assertEqual(reads, (box.graph.request.call_count, box.graph.pages.call_count,
                                box.recipient_history.call_count))
        self.make_due(held)
        self.assertEqual(self.deliver(held, box), held)
        reads = box.recipient_history.call_count
        self.assertEqual(self.deliver(held, box), held)
        self.assertEqual(reads, box.recipient_history.call_count)
        # Reload the saved ledger rather than relying only on this connection.
        from managed.control import Ledger
        checked_at=self.ledger.tasks.clock()
        self.ledger.save(force=True)  # The coordinator's ordinary end-of-tick barrier.
        self.ledger.tasks.close()
        restored=self.root/'restored'
        restored.mkdir()
        self.ledger=Ledger(self.remote,restored)
        self.ledger.tasks.clock=lambda: checked_at
        self.assertFalse(recheck.due(self.ledger.tasks, 'held-owner-draft', held['id'],
                                    owner_drafts.recovery_binding(held)))
        self.assertEqual(self.deliver(held,box),held)
        self.assertEqual(reads,box.recipient_history.call_count)

    def test_native_selection_failure_does_not_stop_ordinary_save(self):
        held, _, box = self.held()
        self.make_due(held)
        row = self.add('ordinary-owner')
        self.review(row, self.result(row, route='owner'))
        self.route()
        native = owner_drafts.native
        events = []
        def select(operation, **evidence):
            if operation == 'recover':
                events.append('recover')
                raise RuntimeError('private synthetic fault detail')
            return native(operation, **evidence)
        ordinary = Mock()
        ordinary.preflight.side_effect = lambda *a, **kw: events.append('preflight') or {}
        ordinary.save_draft.return_value = {'remote_id': 'saved', 'content_hash': 'synthetic'}
        ordinary.drafts_for = None
        ordinary.recipient_history = None
        ordinary.submit_tracked = None
        err = io.StringIO()
        with patch.object(owner_drafts, 'native', side_effect=select), redirect_stderr(err):
            delivery.advance(self.ledger, self.cfg, self.root, ordinary)
        ordinary.save_draft.assert_called_once()
        self.assertLess(events.index('preflight'), events.index('recover'))
        self.assertEqual(self.ledger.tasks.get(held['id']), held)
        self.assertNotIn('private synthetic', err.getvalue())
        self.assertIn('RuntimeError', err.getvalue())

    def test_no_selection_subprocess_for_unrelated_holds(self):
        held, _, box = self.held()
        self.ledger.tasks.update(held['id'], held['revision'], 'held',
                                {**held['data'], 'hold_reason': 'Unrelated synthetic hold'})
        with patch.object(owner_drafts, 'native', side_effect=AssertionError('Unexpected native selection')):
            self.deliver(held, box)

    def test_recovery_conflicts_with_same_thread_and_any_automation_child(self):
        held, _, box = self.held()
        self.make_due(held)
        self.history.append(self.covering_draft())
        reads = box.recipient_history.call_count
        child = self.add('continuation')
        child_req = copy.deepcopy(child['request'])
        child_req['inputs'].update(thread_id='thread-1')
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                    (canonical(child_req), child['id']))
        self.assertEqual(self.deliver(held, box), held)
        # Production restages name the triage task, not the held reply.
        child_req['inputs'] = {'thread_id': 'thread-1',
                              'automation_parent': {'task_id': 'triage-task',
                                                    'purpose': 'holding-restage'}}
        for state in ('no-reply', 'owner-discarded', 'question-closed', 'verified', 'held'):
            recheck.clear(self.ledger.tasks, owner_drafts.RECOVERY_LANE, held['id'])
            self.ledger.tasks.db.execute('UPDATE tasks SET request=?,state=? WHERE id=?',
                                        (canonical(child_req), state, child['id']))
            self.assertEqual(self.deliver(held, box), held)
        self.assertEqual(reads, box.recipient_history.call_count)

        # Effective inputs may explicitly clear a request field. SQL must then
        # use the packet conversation, just as the Rust relationship projection.
        self.ledger.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?',
            (canonical({'thread_inputs':{'thread_id':None,'automation_parent':None},
                        'result':{'packet':{'thread_id':'packet-thread'}}}),child['id']))
        peer=next(p for p in owner_drafts.peers(self.ledger.tasks) if p['id']==child['id'])
        self.assertEqual(peer['thread_id'],'packet-thread')
        self.assertIsNone(peer['automation_parent'])

    def test_recovery_dry_run_is_read_only_and_lists_historical_eligible_rows(self):
        held, _, box = self.held()
        before = self.ledger.tasks.db.total_changes
        inventory = owner_drafts.recovery_listing(self.ledger.tasks, self.cfg)
        self.assertFalse(inventory['paused'])
        self.assertTrue(inventory['reply_enabled'])
        rows = inventory['rows']
        self.assertEqual([r['task_id'] for r in rows], [held['id']])
        self.assertFalse(rows[0]['due'])
        self.assertEqual(self.ledger.tasks.db.total_changes, before)
        self.assertEqual(self.ledger.tasks.get(held['id']), held)
        box.save_draft.assert_not_called()

    def test_revision_preflight_uses_same_context_adapter(self):
        row, _, box = self.prepare()
        packet = self.ledger.tasks.get(row['id'])['data']['result']['packet']
        box.preflight = Mock(return_value={})
        with patch.object(delivery, '_mailbox_request', return_value={'owner_draft': {}}) as request:
            delivery._revision_preflight(box, row, packet, self.cfg, self.root, 'old', self.ledger.tasks)
        request.assert_called_once_with(row, self.ledger.tasks, self.root)
        self.assertEqual(box.preflight.call_args.args[1], {'owner_draft': {}})

    def test_recovery_caps_preflights_and_isolates_row_faults(self):
        held, _, box = self.held()
        self.make_due(held)
        for i in range(7):
            row = self.add(f'held-{i}')
            result=self.result(row,route='owner')
            result['packet']['thread_id']=f'held-thread-{i}'
            self.review(row,result)
        self.route()
        for row in self.ledger.tasks.all():
            if row['state'] == 'owner-draft':
                self.ledger.tasks.update(row['id'], row['revision'], 'held',
                    {**row['data'], 'hold_kind': 'delivery-terminal',
                     'hold_reason': held['data']['hold_reason']})
        # A timeout is reported without exception text; a gate is silent.
        box.preflight = Mock(side_effect=[TimeoutError('private message text'),
                                          GateError('normal uncovered row'), {}, {}])
        err = io.StringIO()
        with redirect_stderr(err):
            self.deliver(held, box)
        self.assertEqual(box.preflight.call_count, owner_drafts.RECOVERY_LIMIT)
        self.assertEqual(err.getvalue().count('TimeoutError'), 1)
        self.assertNotIn('private message text', err.getvalue())
        self.assertNotIn('GateError', err.getvalue())
        states = [r['state'] for r in self.ledger.tasks.all()]
        self.assertEqual(states.count('owner-draft'), 2)
        box.save_draft.assert_not_called()

    def test_stale_recovery_writer_does_not_abort_other_rows(self):
        held, _, box = self.held()
        self.make_due(held)
        row = self.add('second-held')
        result=self.result(row,route='owner')
        result['packet']['thread_id']='second-thread'
        self.review(row,result)
        self.route()
        row = self.ledger.tasks.get(row['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'held',
            {**row['data'], 'hold_kind': 'delivery-terminal', 'hold_reason': held['data']['hold_reason']})
        update = self.ledger.tasks.update
        def stale(task_id, *args):
            if task_id == held['id']:
                raise GateError('Stale task writer')
            return update(task_id, *args)
        box.preflight = Mock(return_value={})
        with patch.object(self.ledger.tasks, 'update', side_effect=stale):
            self.deliver(held, box)
        self.assertEqual(self.ledger.tasks.get(held['id']), held)
        self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'owner-draft')

    def test_malformed_held_row_does_not_abort_other_candidates(self):
        held, _, box = self.held()
        self.make_due(held)
        row = self.add('malformed-held')
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {
            'hold_kind': 'delivery-terminal', 'hold_reason': held['data']['hold_reason'],
            'result': {'packet': []}, 'review': {'verdict': 'PASS'}})
        box.preflight = Mock(return_value={})
        self.deliver(held, box)
        self.assertEqual(self.ledger.tasks.get(held['id'])['state'], 'owner-draft')
        self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'held')

    def saved_reply(self, box, receipt=None):
        row = self.add('saved-reply')
        result = self.result(row, route='owner')
        result['packet'].update(thread_id='thread-2', latest_inbound_message_id='<other-incoming>')
        self.review(row, result)
        self.route()
        row = self.ledger.tasks.get(row['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'owner-draft',
            {**row['data'], 'draft_receipt': receipt or {'remote_id':'saved-other',
             'conversationId':'thread-2','content_hash':digest(result['packet']),
             'saved_at':'2026-11-03T02:00:00Z'}})
        box.message = Mock(return_value={**self.covering_draft(), 'parentFolderId':'drafts-folder',
                                         'internetMessageHeaders':[]})
        box.drafts_folder_id = Mock(return_value='drafts-folder')
        return self.ledger.tasks.get(row['id'])

    def test_deleted_sent_or_moved_receipt_draft_never_covers(self):
        row, _, box = self.prepare()
        self.saved_reply(box)
        row = self.ledger.tasks.get(row['id'])
        packet = row['data']['result']['packet']
        request = delivery._mailbox_request(row, self.ledger.tasks)
        original = box.message.return_value
        for change in ('deleted', {'isDraft':False}, {'parentFolderId':'deleted-folder'}):
            with self.subTest(change=change):
                box.message.side_effect = (HTTPError('https://graph.example.invalid/message',404,'synthetic',{},None)
                                           if change=='deleted' else None)
                box.message.return_value = original if change=='deleted' else {**original,**change}
                box.message.reset_mock()
                with self.assertRaisesRegex(GateError, 'in another conversation'):
                    box.preflight(packet, request)
                box.message.assert_called_once_with('saved-other')

    def test_manual_metadata_is_excluded_but_attempt_header_identifies_ours(self):
        row, _, box = self.prepare()
        row = self.ledger.tasks.get(row['id'])
        self.history.append({**self.covering_draft(),'internetMessageHeaders':[]})
        request = delivery._mailbox_request(row, self.ledger.tasks)
        with self.assertRaisesRegex(GateError,'in another conversation'):
            box.preflight(row['data']['result']['packet'],request)
        self.history[-1] = self.covering_draft()
        self.assertTrue(box.preflight(row['data']['result']['packet'],request)['complete'])

    def test_saved_owner_reply_blocks_second_mathesis_paragraph(self):
        row, _, box = self.prepare()
        saved=self.saved_reply(box)
        row = self.ledger.tasks.get(row['id'])
        packet = {**row['data']['result']['packet'],
                  'body':row['data']['result']['packet']['body']+'\nYou may submit a short note or a conjecture'}
        box.message.return_value['body'] = {'contentType':'text','content':'Our You may submit a short note or a conjecture introduction.'}
        with self.assertRaisesRegex(GateError,'Another saved owner draft contains the Mathesis paragraph'):
            box.preflight(packet,delivery._mailbox_request(row,self.ledger.tasks))
        # Coverage and the Mathesis check share one point read within preflight.
        box.message.assert_called_once_with('saved-other')
        # A first-contact receipt suppresses the introduction, but cannot cover
        # a newer incoming reply in a separate conversation.
        data=copy.deepcopy(saved['data'])
        first_packet=data['result']['packet']
        first_packet['kind']='firstcontact'
        for key in ('thread_id','latest_inbound_message_id','user_decision_ever'):first_packet.pop(key,None)
        data['draft_receipt']['content_hash']=digest(first_packet)
        self.ledger.tasks.db.execute("UPDATE tasks SET kind='firstcontact',data=? WHERE id=?",(canonical(data),saved['id']))
        request=delivery._mailbox_request(row,self.ledger.tasks)
        self.assertEqual(request['owner_draft']['saved_replies'],[])
        self.assertEqual(len(request['owner_draft']['introduction_drafts']),1)
        with self.assertRaisesRegex(GateError,'in another conversation'):
            box.preflight(packet,request)
        self.history.clear()
        with self.assertRaisesRegex(GateError,'Another saved owner draft contains the Mathesis paragraph'):
            box.preflight(packet,request)

    def test_observation_time_and_intent_time_never_establish_coverage(self):
        row, _, box = self.prepare()
        saved = self.saved_reply(box)
        receipt = {k:v for k,v in saved['data']['draft_receipt'].items() if k!='saved_at'}
        receipt['at'] = '2026-11-03T02:00:00Z'
        self.ledger.tasks.update(saved['id'],saved['revision'],'owner-draft',
            {**saved['data'],'draft_receipt':receipt,'draft_intent':{'at':'2026-11-03T02:00:00Z'}})
        box.message.return_value.pop('createdDateTime')
        row = self.ledger.tasks.get(row['id'])
        with self.assertRaisesRegex(GateError,'in another conversation'):
            box.preflight(row['data']['result']['packet'],delivery._mailbox_request(row,self.ledger.tasks))

    def test_receipt_point_reads_have_an_explicit_per_preflight_bound(self):
        row, _, box = self.prepare()
        row = self.ledger.tasks.get(row['id'])
        entries = [{'remote_id':f'draft-{i}','conversationId':'thread-2',
                    'sender':'sender@example.invalid','recipients':['author@example.invalid']}
                   for i in range(owner_drafts.RECEIPT_READ_LIMIT+1)]
        def live(identity):
            return {**self.covering_draft(),'id':identity,'parentFolderId':'drafts-folder',
                    'createdDateTime':'2026-11-03T00:59:00Z'}
        box.message = Mock(side_effect=live)
        box.drafts_folder_id = Mock(return_value='drafts-folder')
        with self.assertRaisesRegex(GateError,'receipt read bound'):
            box.preflight(row['data']['result']['packet'],
                          {'inputs':{},'owner_draft':{'saved_replies':entries}})
        self.assertEqual(box.message.call_count,owner_drafts.RECEIPT_READ_LIMIT)

    def mathesis_blocked(self):
        row, _, box = self.prepare()
        row = self.ledger.tasks.get(row['id'])
        result = copy.deepcopy(row['data']['result'])
        result['packet']['body'] += '\nYou may submit a short note or a conjecture'
        reviewed = self.review(row, result)
        self.route()
        box.save_draft.return_value['content_hash'] = digest(result['packet'])
        saved = self.saved_reply(box)
        # Keep the saved row's independent observation away from delivery.
        recheck.defer(self.ledger.tasks, 'owner-sent', saved['id'],
                      [saved['data']['draft_receipt'], saved['data']['result']['packet'], None, None],
                      seconds=86400)
        box.message.return_value['body'] = {
            'contentType': 'text', 'content': 'Our You may submit a short note or a conjecture introduction.'}
        blocked = self.deliver(row, box)
        self.assertEqual(blocked['state'], 'owner-draft')
        self.assertIn('Another saved owner draft contains the Mathesis paragraph in saved-other',
                      blocked['data']['last_error'])
        self.assertNotIn('hold_kind', blocked['data'])
        self.assertNotIn('draft_intent', blocked['data'])
        self.assertIsNone(self.ledger.tasks.db.execute('SELECT 1 FROM attempts').fetchone())
        box.save_draft.assert_not_called()
        box.submit.assert_not_called()
        reads = box.recipient_history.call_count
        self.assertEqual(self.deliver(blocked, box), blocked)
        self.assertEqual(reads, box.recipient_history.call_count)
        self.ledger.tasks.clock = lambda: blocked['updated'] + delivery.OWNER_DRAFT_RECHECK_SECONDS + 1
        return blocked, reviewed, box

    def test_mathesis_draft_blocker_retries_after_paragraph_removed(self):
        blocked, reviewed, box = self.mathesis_blocked()
        box.message.return_value['body']['content'] = 'The checked mathematical answer.'
        self.assert_saved(self.deliver(blocked, box), reviewed, box)

    def test_mathesis_draft_blocker_retries_after_draft_deleted(self):
        blocked, reviewed, box = self.mathesis_blocked()
        # This exchange is already covered by Sent; deletion only removes the
        # unsent introduction. Otherwise freshness would independently block it.
        sent = {**self.covering_draft(), 'id': 'earlier-sent', 'isDraft': False,
                'folder': 'sentitems', 'sentDateTime': '2026-11-03T02:00:00Z',
                'body': {'contentType': 'text', 'content': 'The earlier answer.'}}
        self.history.append(sent)
        def message(identity):
            if identity == 'saved-other':
                raise HTTPError('https://graph.example.invalid/message', 404, 'synthetic', {}, None)
            return sent
        box.message.side_effect = message
        self.assert_saved(self.deliver(blocked, box), reviewed, box)

    def test_mathesis_draft_blocker_becomes_terminal_after_sent(self):
        blocked, _, box = self.mathesis_blocked()
        sent = {**box.message.return_value, 'isDraft': False, 'folder': 'sentitems',
                'sentDateTime': '2026-11-03T02:00:00Z', 'internetMessageId': '<sent-other>'}
        box.message.return_value = sent
        self.history.append(sent)
        held = self.deliver(blocked, box)
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['data']['hold_kind'], 'delivery-terminal')
        self.assertIn('Mathesis was already introduced to this correspondent in <sent-other>',
                      held['data']['hold_reason'])
        box.save_draft.assert_not_called()
        box.submit.assert_not_called()

    def test_header_only_coverage_requires_live_draft(self):
        row, _, box = self.prepare()
        row = self.ledger.tasks.get(row['id'])
        self.history.append(self.covering_draft())
        original = {**self.covering_draft(), 'parentFolderId': 'drafts-folder'}
        box.message = Mock(return_value=original)
        box.drafts_folder_id = Mock(return_value='drafts-folder')
        request = delivery._mailbox_request(row, self.ledger.tasks)
        for change in ('deleted', {'isDraft': False}, {'parentFolderId': 'deleted-folder'},
                       {'internetMessageHeaders': []}, {'id': 'different-id'}):
            with self.subTest(change=change):
                box.message.side_effect = (HTTPError('https://graph.example.invalid/message', 404,
                                                      'synthetic', {}, None) if change == 'deleted' else None)
                box.message.return_value = original if change == 'deleted' else {**original, **change}
                box.message.reset_mock()
                with self.assertRaisesRegex(GateError, 'in another conversation'):
                    box.preflight(row['data']['result']['packet'], request)
                box.message.assert_called_once_with('saved-other')
        box.message.return_value = original
        self.assertTrue(box.preflight(row['data']['result']['packet'], request)['complete'])

    def test_header_and_receipt_reads_share_one_bound(self):
        row, _, box = self.prepare()
        row = self.ledger.tasks.get(row['id'])
        self.history.extend({**self.covering_draft(), 'id': f'header-{i}'}
                            for i in range(owner_drafts.RECEIPT_READ_LIMIT + 1))
        box.message = Mock(side_effect=lambda identity: {
            **self.covering_draft(), 'id': identity, 'parentFolderId': 'drafts-folder'})
        box.drafts_folder_id = Mock(return_value='drafts-folder')
        with self.assertRaisesRegex(GateError, 'receipt read bound'):
            box.preflight(row['data']['result']['packet'], delivery._mailbox_request(row, self.ledger.tasks))
        self.assertEqual(box.message.call_count, owner_drafts.RECEIPT_READ_LIMIT)

    def test_recorded_restage_continuation_is_eligible_without_later_reply(self):
        parent, _, box = self.held()
        continuation = self.add('restaged-continuation')
        request = copy.deepcopy(continuation['request'])
        request['inputs'].update(thread_id='thread-1', holding_entry_id='synthetic-entry',
            automation_parent={'task_id': 'triage-task', 'purpose': 'holding-restage'})
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                    (canonical(request), continuation['id']))
        continuation = self.ledger.tasks.get(continuation['id'])
        reviewed = self.review(continuation, self.result(continuation, route='owner'))
        continuation = self.ledger.tasks.update(reviewed['id'], reviewed['revision'], 'held',
            {**reviewed['data'], 'hold_kind': parent['data']['hold_kind'],
             'hold_reason': parent['data']['hold_reason']})
        self.make_due(continuation)
        self.history.append(self.covering_draft())
        # Production records the new continuation, not the held parent.
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
            ('reply_holding_action:synthetic-entry', canonical({
                'action': 'restage', 'task_id': continuation['id'], 'triage_task_id': 'triage-task',
                'conversation': 'thread-1'})))
        inventory = owner_drafts.recovery_listing(self.ledger.tasks, self.cfg)
        self.assertEqual({row['task_id']: row['eligible'] for row in inventory['rows']},
                         {parent['id']: False, continuation['id']: True})
        box.preflight = Mock(return_value={})
        recovered = self.deliver(continuation, box)
        self.assertEqual(recovered['state'], 'owner-draft')
        self.assertEqual(recovered['data']['result'], reviewed['data']['result'])
        self.assertEqual(recovered['data']['review'], reviewed['data']['review'])
        self.assertNotIn('hold_kind', recovered['data'])
        self.assertNotIn('hold_reason', recovered['data'])
        # The later reply excludes the parent even though the decision names
        # only the continuation and its automation_parent names the triage task.
        self.assertEqual(self.ledger.tasks.get(parent['id']), parent)
        box.preflight.assert_called_once()
        box.save_draft.assert_not_called()
        box.submit.assert_not_called()

    def test_held_recheck_grows_to_one_day_and_cleans_up_after_exit(self):
        held, _, box = self.held()
        key = 'recheck:held-owner-draft:' + held['id']
        intervals = []
        for _ in range(9):
            saved = json.loads(self.ledger.tasks.db.execute(
                'SELECT payload FROM pipeline_state WHERE key=?', (key,)).fetchone()[0])
            intervals.append(saved['next_at'] - saved['checked_at'])
            self.ledger.tasks.clock = lambda at=saved['next_at']: at
            self.assertEqual(self.deliver(held, box), held)
        self.assertEqual(intervals, [1800, 3600, 7200, 14400, 28800, 57600, 86400, 86400, 86400])
        self.ledger.tasks.update(held['id'], held['revision'], 'owner-discarded', held['data'])
        self.cfg['paused'] = True
        self.deliver(held, box)
        self.assertIsNone(self.ledger.tasks.db.execute(
            'SELECT 1 FROM pipeline_state WHERE key=?', (key,)).fetchone())
        # Journal barriers defer writes, but must not retain departed schedules.
        recheck.defer(self.ledger.tasks, owner_drafts.RECOVERY_LANE, held['id'],
                      owner_drafts.recovery_binding(held))
        self.cfg['paused'] = False
        from managed import send_journal
        native = send_journal.native
        def barrier(operation, **evidence):
            return ({'block_all': True, 'allow_not_sent': False, 'blocked_tasks': []}
                    if operation == 'barrier' else native(operation, **evidence))
        with patch.object(send_journal, 'native', side_effect=barrier):
            delivery._advance(self.ledger, self.cfg, self.root, box, journal=True)
        self.assertIsNone(self.ledger.tasks.db.execute(
            'SELECT 1 FROM pipeline_state WHERE key=?', (key,)).fetchone())

    def test_recovery_save_failure_propagates(self):
        held, _, box = self.held()
        self.make_due(held)
        box.preflight = Mock(return_value={})
        save = self.ledger.save
        def fail_after_release(*args, **kwargs):
            if self.ledger.tasks.get(held['id'])['state'] == 'owner-draft':
                raise OSError('synthetic persistence failure')
            return save(*args, **kwargs)
        with patch.object(self.ledger, 'save', side_effect=fail_after_release):
            with self.assertRaisesRegex(OSError, 'synthetic persistence failure'):
                self.deliver(held, box)

    def test_recovery_inventory_reports_pause_disabled_and_quarantines(self):
        held, _, box = self.held()
        before = self.ledger.tasks.db.total_changes
        for paused, enabled in ((True, True), (False, False)):
            self.cfg['paused'], self.cfg['kinds']['reply'] = paused, enabled
            inventory = owner_drafts.recovery_listing(self.ledger.tasks, self.cfg)
            self.assertEqual(inventory['paused'], paused)
            self.assertEqual(inventory['reply_enabled'], enabled)
            self.assertEqual(inventory['rows'][0]['task_id'], held['id'])
            self.assertFalse(inventory['rows'][0]['recoverable_now'])
        self.assertEqual(self.ledger.tasks.db.total_changes, before)
        self.cfg['paused'], self.cfg['kinds']['reply'] = False, True
        # Both row flags and a journal quarantine without a row flag count.
        for row_flag in (False, True):
            current = self.ledger.tasks.get(held['id'])
            if row_flag:
                self.ledger.tasks.update(held['id'], current['revision'], 'held',
                    {**held['data'], 'send_journal_quarantine': {'synthetic': True}})
                self.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key LIKE 'send-journal-quarantine:%'")
            else:
                self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                    ('send-journal-quarantine:synthetic', canonical({'task_id': held['id']})))
            before = self.ledger.tasks.db.total_changes
            inventory = owner_drafts.recovery_listing(self.ledger.tasks, self.cfg)
            self.assertEqual(len(inventory['rows']), 1)
            self.assertTrue(inventory['rows'][0]['quarantined'])
            self.assertFalse(inventory['rows'][0]['eligible'])
            self.assertFalse(inventory['rows'][0]['recoverable_now'])
            self.assertEqual(self.ledger.tasks.db.total_changes, before)
        box.save_draft.assert_not_called()
