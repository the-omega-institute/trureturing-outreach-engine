"""Bounded held-reply recovery and conversation-scoped evidence regressions."""
from datetime import timedelta
import json
import unittest
from unittest.mock import patch

from managed import automation
from managed.owner_todo import owner_todo
from test_reply_holding import HoldingTests, NOW, incoming, addr


class RecoveryTests(HoldingTests):

    def kids(self):
        return [r for r in self.ledger.tasks.all() if r['request']['inputs'].get('holding_entry_id')]

    def restage_all(self, triage):
        entries = triage['request']['inputs']['holding_entries']
        return self.finish(triage, [{'entry_id': e['entry_id'], 'action': 'restage', 'instructions': 'Use checked work.', 'artifacts': e['artifacts']} for e in entries])

    def test_restaged_child_held_before_hydration_becomes_owner_visible(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.restage_all(triage)
        self.tick(now=NOW + timedelta(minutes=1))
        child, = self.kids()
        self.assertEqual(child['state'], 'queued')
        self.assertNotIn('thread', child['request']['inputs'])
        self.ledger.tasks.update(child['id'], child['revision'], 'held', {'reason': 'Thread resolution failed: synthetic lookup error'})
        for day in range(1, 8):
            self.tick(now=NOW + timedelta(days=day))
        esc = self.holding.owner_escalations(self.ledger.tasks)
        self.tick(now=NOW + timedelta(days=8))
        self.assertEqual(len(esc), 1, 'held unhydrated restage child is not owner-visible')

    def test_restaged_child_failed_before_hydration_becomes_owner_visible(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.restage_all(triage)
        self.tick(now=NOW + timedelta(minutes=1))
        child, = self.kids()
        self.ledger.tasks.update(child['id'], child['revision'], 'failed', {'reason': 'Recovery exhausted'})
        for day in range(1, 4):
            self.tick(now=NOW + timedelta(days=day))
        esc = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(len(esc), 1)

    def test_permanently_failing_triage_is_bounded_and_owner_visible(self):
        self.add()
        for day in range(7):
            now = NOW + timedelta(days=day)
            self.tick(now=now)
            for t in self.triages():
                if t['state'] == 'queued':
                    self.ledger.tasks.update(t['id'], t['revision'], 'held', {'reason': 'Synthetic triage agent hold'})
            self.tick(now=now + timedelta(minutes=1))
        esc = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(sum(len(t['request']['inputs']['holding_entries']) for t in self.triages()), 2)
        self.assertLessEqual(len(self.triages()), 2, 'daily loop: a failing triage is re-staged every day')
        self.assertEqual(len(esc), 1)

    def test_triage_failed_every_day(self):
        self.add()
        for day in range(7):
            now = NOW + timedelta(days=day)
            self.tick(now=now)
            for t in self.triages():
                if t['state'] == 'queued':
                    self.ledger.tasks.update(t['id'], t['revision'], 'failed', {'reason': 'Synthetic failure'})
        self.assertLessEqual(len(self.triages()), 2)
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)

    def test_escalation_age_is_current(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [{**self.action(triage, 'keep'), 'action': 'escalate', 'reason': 'Owner review.'}])
        self.tick()
        later = NOW + timedelta(days=10)
        todo = owner_todo(automation.work(self.ledger.tasks, self.root), self.root, now=later)
        row, = todo['escalations']
        self.assertEqual(row['age_seconds'], 13 * 24 * 3600)

    def test_malformed_legacy_decision_is_isolated(self):
        self.add()
        self.holding._write(self.ledger.tasks, self.holding.ACTION + 'legacy-broken', {'action': 'ask_owner', 'inbound_at': NOW.timestamp() - 3600})
        for day in range(3):
            self.assertIsNotNone(self.holding.isolate(self.ledger, self.tick, now=NOW + timedelta(days=day)))
        self.assertEqual(self.ledger.connector_errors, [{'connector': 'reply-holding', 'error': 'KeyError'}])
        self.assertTrue(self.triages(), 'one malformed legacy row stops all daily triage')

    def test_legacy_new_key_payload_preserved(self):
        self.add()
        self.tick()
        triage, = self.triages()
        entry = triage['request']['inputs']['holding_entries'][0]
        action = {'entry_id': entry['entry_id'], 'action': 'ask_owner', 'question': {'id': 'q', 'question': 'Q?', 'source_quote': 'S', 'evidence_ref': 'E'}, 'brief': 'B'}
        self.ledger.tasks.update(triage['id'], triage['revision'], 'decision-recorded', {'result': {'triage_actions': [action], 'routing': {'questions': [action['question']]}}, 'user_decision': {'answers': {'q': 'LEGACY-ANSWER'}}})
        self.holding._write(self.ledger.tasks, self.holding.ACTION + entry['entry_id'], {'action': 'ask_owner', 'triage_task_id': triage['id'], 'conversation': 'conversation', 'inbound_at': NOW.timestamp() - 72 * 3600, 'user_answers': [{'answers': {'q': 'LEGACY-ANSWER'}}]})
        self.holding._write(self.ledger.tasks, self.holding.KEY, {})
        self.tick()
        after = self.holding._read(self.ledger.tasks, self.holding.ACTION + entry['entry_id'])
        self.assertEqual(after['user_answers'], [{'answers': {'q': 'LEGACY-ANSWER'}}])
        self.assertEqual(after['action'], 'escalate')
        self.assertFalse(after.get('resolved', False))

    def test_child_reference_asset_is_conversation_scoped(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b', age=80))
        self.tick()
        triage, = self.triages()
        entries = triage['request']['inputs']['holding_entries']
        actions = [{'entry_id': e['entry_id'], 'action': 'restage', 'instructions': 'Use checked work.', 'artifacts': e['artifacts']} if e['conversation'] == 'conv-a' else {'entry_id': e['entry_id'], 'action': 'keep', 'reason': 'Decline.'} for e in entries]
        self.finish(triage, actions)
        self.tick(now=NOW + timedelta(minutes=1))
        kid, = self.kids()
        ref = kid['request']['inputs']['previous_result']
        self.assertTrue(ref.get('offloaded'))
        self.assertEqual(len({e['previous_result']['asset'] for e in entries}), 2)
        for entry in entries:
            self.assertEqual({m['conversationId'] for m in self.evidence(entry['thread'])}, {entry['conversation']})
        self.assertTrue(all(name.startswith(kid['request']['inputs']['holding_entry_id'] + '.')
                            for name in json.loads(self.remote.assets[ref['asset']])['fields']))
        fields = json.loads(self.remote.assets[ref['asset']])['fields']
        conversations = set()
        for name, value in fields.items():
            if name.endswith('.thread'):
                conversations.update((m.get('conversationId') for m in value))
        self.assertEqual(conversations, {'conv-a'})

    def test_failed_triages_release_entries_beyond_daily_limit(self):
        self.cfg['triage']['max_items'] = 1
        for i in range(3):
            self.add(str(i), incoming(str(i), 'conv-' + str(i)))
        for day in range(7):
            self.tick(now=NOW + timedelta(days=day))
            for row in self.triages():
                if row['state'] == 'queued':
                    self.ledger.tasks.update(row['id'], row['revision'], 'failed', {'reason': 'Synthetic terminal failure'})
            self.tick(now=NOW + timedelta(days=day, minutes=1))
        self.assertEqual({e['conversation'] for e in self.holding.owner_escalations(self.ledger.tasks)},
                         {'conv-0', 'conv-1', 'conv-2'})
        self.assertEqual(len(self.triages()), 6)
        self.assertEqual(self.tick(now=NOW + timedelta(days=8))['pool_entries'], 0)

    def test_child_continuation_escalates_without_hydration_and_keeps_observation(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.restage_all(triage)
        self.tick()
        child, = self.kids()
        decision = self.holding._read(self.ledger.tasks, self.holding.ACTION + child['request']['inputs']['holding_entry_id'])
        self.assertEqual(decision['message_id'], self.message['internetMessageId'])
        self.assertEqual(decision['received_at'], self.message['receivedDateTime'])
        self.assertEqual(decision['mailbox_observation']['email'], 'author@example.invalid')
        successor = {**child['request'], 'id': 'synthetic-successor'}
        row = self.ledger.tasks.add(successor)
        self.ledger.tasks.update(row['id'], row['revision'], 'failed', {'reason': 'Synthetic continuation failure'})
        self.ledger.tasks.update(child['id'], child['revision'], 'superseded', {'successor': row['id']})
        self.tick(now=NOW + timedelta(days=1))
        item, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(item['task_id'], row['id'])
        self.assertEqual(item['mailbox_observation'], decision['mailbox_observation'])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['escalations_staged'], 1)

    def test_older_restage_recovers_evidence_from_immutable_parent(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.restage_all(triage)
        self.tick()
        child, = self.kids()
        key = self.holding.ACTION + child['request']['inputs']['holding_entry_id']
        decision = self.holding._read(self.ledger.tasks, key)
        for field in ('message_id', 'mailbox_observation', 'received_at'):
            decision.pop(field)
        self.holding._write(self.ledger.tasks, key, decision)
        self.ledger.tasks.update(child['id'], child['revision'], 'held', {'reason': 'Synthetic unhydrated hold'})
        self.tick()
        item, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(item['message_id'], self.message['internetMessageId'])
        self.assertEqual(item['received_at'], self.message['receivedDateTime'])

    def test_carried_source_answers_reach_only_their_child(self):
        row = self.add('a', incoming('a', 'conv-a'))
        answer = {'answers': {'q': 'Synthetic decided choice'}}
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], {
            **row['data'], 'carried_user_answers': [answer]})
        self.add('b', incoming('b', 'conv-b'))
        self.tick()
        triage, = self.triages()
        self.restage_all(triage)
        self.tick()
        children = {r['request']['inputs']['thread_id']: r['request']['inputs'] for r in self.kids()}
        self.assertEqual(children['conv-a']['user_answers'], [answer])
        self.assertTrue(children['conv-a']['user_decision_ever'])
        self.assertNotIn('user_answers', children['conv-b'])

    def test_disabled_observation_does_not_create_holding_state(self):
        for field in ('triage', 'paused', 'automation'):
            with self.subTest(field=field):
                cfg = {**self.cfg, field: True if field == 'paused' else {'enabled': False}}
                self.holding.observe(self.ledger, [{**incoming('sent', age=0), 'from': addr('owner@example.invalid')}], cfg, now=NOW)
                self.assertIsNone(self.holding._read(self.ledger.tasks, self.holding.KEY))

    def test_failed_validation_of_keep_actions_is_bounded(self):
        self.add()
        for day in range(4):
            now = NOW + timedelta(days=day)
            self.tick(now=now)
            for row in self.triages():
                if row['state'] == 'queued':
                    self.finish(row, [self.action(row, 'keep')])
            with patch.object(self.holding, 'validate_actions', side_effect=ValueError('Synthetic invalid action')):
                self.tick(now=now + timedelta(minutes=1))
        self.assertEqual(len(self.triages()), 2)
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)

    def test_existing_conversation_decision_and_legacy_evidence_survive_migration(self):
        self.add()
        self.tick()
        triage, = self.triages()
        entry, = triage['request']['inputs']['holding_entries']
        action = self.action(triage, 'ask_owner')
        self.ledger.tasks.update(triage['id'], triage['revision'], 'awaiting-user', {
            'result': {'triage_actions': [action], 'routing': {'questions': [action['question']]}}})
        decision = {'action': 'keep', 'conversation': 'conversation', 'reason': 'Synthetic checked decline'}
        self.holding._write(self.ledger.tasks, self.holding.ACTION + entry['entry_id'], decision)
        old_key = self.holding.ACTION + 'synthetic-message-only-key'
        self.holding._write(self.ledger.tasks, old_key, {
            'action': 'ask_owner', 'triage_task_id': triage['id'], 'conversation': 'conversation',
            'user_answers': [{'answers': {'q': 'Synthetic legacy answer'}}]})
        self.holding._write(self.ledger.tasks, self.holding.KEY, {})
        self.tick()
        self.assertEqual(self.holding._read(self.ledger.tasks, self.holding.ACTION + entry['entry_id']), decision)
        self.assertTrue(self.holding._read(self.ledger.tasks, old_key)['resolved'])
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])

    def test_malformed_legacy_task_does_not_roll_back_healthy_migration(self):
        import copy
        from managed.queue import canonical
        self.add()
        self.tick()
        healthy, = self.triages()
        action = self.action(healthy, 'ask_owner')
        data = {'result': {'triage_actions': [action], 'routing': {'questions': [action['question']]}}}
        self.ledger.tasks.update(healthy['id'], healthy['revision'], 'awaiting-user', data)
        malformed = copy.deepcopy(healthy['request'])
        malformed['id'] = 'synthetic-malformed-triage'
        row = self.ledger.tasks.add(malformed)
        self.ledger.tasks.update(row['id'], row['revision'], 'awaiting-user', data)
        malformed['inputs']['holding_entries'][0].pop('conversation')
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?', (canonical(malformed), row['id']))
        self.holding._write(self.ledger.tasks, self.holding.KEY, {})
        self.tick()
        self.assertTrue(self.ledger.tasks.get(healthy['id'])['data']['legacy_questions_escalated'])
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)
        self.assertEqual(self.ledger.connector_errors, [{'connector': 'reply-holding', 'error': 'KeyError'}])

    def test_older_escalation_age_uses_saved_observation(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [{**self.action(triage, 'keep'), 'action': 'escalate'}])
        self.tick()
        item, = self.holding.owner_escalations(self.ledger.tasks)
        item.pop('received_at')
        item['age_hours'] = 72
        row, = owner_todo({'holding_escalations': [item]}, self.root, now=NOW + timedelta(days=10))['escalations']
        self.assertEqual(row['age_seconds'], 13 * 24 * 3600)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(RecoveryTests(name) for name in loader.getTestCaseNames(RecoveryTests)
                              if name in RecoveryTests.__dict__)
