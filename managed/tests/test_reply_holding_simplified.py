"""Three-action triage, ordinary reply decisions, and bounded seven-day operation."""
import copy
from datetime import timedelta
import hashlib
import hmac
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from managed import automation, control, delivery
from managed.owner_todo import owner_todo, render_markdown
from managed.queue import canonical, digest
from test_automation import AutomationTests, Mailbox
from test_tasks import CMA
from test_reply_holding import HoldingTests, NOW, incoming, addr


class SimplifiedTests(HoldingTests):
    def children(self):
        return [r for r in self.ledger.tasks.all() if r['request']['inputs'].get('holding_entry_id')]

    def test_three_actions_reject_ask_owner_and_all_triage_questions(self):
        self.add()
        self.tick()
        row, = self.triages()
        with self.assertRaises(ValueError):
            self.finish(row, [self.action(row, 'ask_owner')])
        for verdict in ('keep', 'escalate'):
            action = {**self.action(row, 'keep'), 'action': verdict}
            result = {'triage_actions': [action], 'packet': None, 'outcome': 'completed',
                      'routing': {'mail': 'none', 'questions': [], 'independent_submission': None}}
            self.holding.validate_actions(result, row)
            for questions, outcome in (([{'id': 'q'}], 'completed'), ([], 'needs-decision')):
                with self.assertRaises(ValueError):
                    self.holding.validate_actions({**result, 'outcome': outcome,
                        'routing': {**result['routing'], 'questions': questions}}, row)

    def test_escalate_todo_persists_until_newer_sent_in_its_conversation(self):
        self.add()
        self.tick()
        triage, = self.triages()
        action = {**self.action(triage, 'keep'), 'action': 'escalate', 'reason': 'Owner must review access.'}
        self.finish(triage, [action])
        self.tick()
        item, = self.holding.owner_escalations(self.ledger.tasks)
        todo = owner_todo(automation.work(self.ledger.tasks, self.root), self.root, now=NOW)
        row, = todo['operator_check']['rows']
        self.assertEqual(row['email'], 'author@example.invalid')
        self.assertEqual(row['incoming_date'], self.message['receivedDateTime'][:10])
        self.assertEqual((row['conversation'], row['message_id']), ('conversation', '<in@example.invalid>'))
        self.assertEqual(row['content'], action['reason'])
        self.assertEqual(todo['escalations'], [row])
        rendered = render_markdown(todo)
        for text in ('搁置来信需要你处理', action['reason'], 'author@example.invalid',
                     self.message['receivedDateTime'][:10], 'conversation', '<in@example.invalid>'):
            self.assertIn(text, rendered)
        source = self.ledger.tasks.get('held-reply')
        self.ledger.tasks.update(source['id'], source['revision'], 'held', {
            **source['data'], 'result': {**source['data']['result'], 'report': 'New checked evidence'}})
        self.observe([incoming('new', age=1),
                      {**incoming('other-sent', 'other', age=1), 'from': addr('owner@example.invalid')},
                      {**incoming('older-sent', age=80), 'from': addr('owner@example.invalid')}])
        self.tick(now=NOW + timedelta(days=2))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [item])
        self.assertEqual(len(self.triages()), 1)
        self.observe([{**incoming('sent', age=0), 'from': addr('owner@example.invalid')}])
        self.tick(now=NOW + timedelta(days=2))
        self.tick(now=NOW + timedelta(days=3))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])

    def test_disabled_sent_preserves_escalation_until_observed_after_reenable(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [{**self.action(triage, 'keep'), 'action': 'escalate'}])
        self.tick()
        item, = self.holding.owner_escalations(self.ledger.tasks)
        before = self.holding._read(self.ledger.tasks, self.holding.KEY)
        self.cfg['triage']['enabled'] = False
        sent = {**incoming('sent', age=0), 'from': addr('owner@example.invalid')}
        self.observe([sent])
        self.assertEqual(self.holding._read(self.ledger.tasks, self.holding.KEY), before)
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [item])
        self.cfg['triage']['enabled'] = True
        self.observe([sent])
        self.tick(now=NOW + timedelta(days=2))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])
        self.assertEqual(len(self.triages()), 1)

    def test_any_existing_reply_question_protects_new_inbound(self):
        for state in ('awaiting-user', 'decision-recorded'):
            with self.subTest(state=state):
                message = incoming(state, state)
                self.add('old-' + state, message)
                self.add('question-' + state, message, state=state)
                self.observe([incoming('new-' + state, state, age=60)])
                self.assertIn(state, self.holding._open_owner_conversations(self.ledger.tasks))
        self.add('healthy', incoming('healthy', 'healthy'))
        self.tick()
        triage, = self.triages()
        self.assertEqual([e['conversation'] for e in triage['request']['inputs']['holding_entries']], ['healthy'])

    def test_restaged_reply_uses_existing_needs_decision_answer_and_delivery(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        child, = self.children()
        self.cfg.pop('sandbox_pool', None)
        # Hydrate through the real inbound path, using only a fake mailbox and CMA.
        box = Mock()
        box.settings = {'reconciled': True}
        box.verify_owner.return_value = 'owner@example.invalid'
        box.conversation_for_message.return_value = 'conversation'
        sent = {**incoming('prior-sent', age=100), 'from': addr('owner@example.invalid'),
                'toRecipients': [addr('author@example.invalid')],
                'sentDateTime': (NOW - timedelta(hours=100)).isoformat()}
        box.research_thread.side_effect = lambda _: copy.deepcopy([sent, self.message])
        with patch('managed.control.ROOT', self.root):
            control.advance(self.ledger, CMA(), self.cfg, self.root / 'ledger', revision='b' * 40, mailbox=box)
        child = self.ledger.tasks.get(child['id'])
        self.assertEqual(child['state'], 'running', child['data'])
        self.assertEqual(child['data']['thread_inputs']['thread_id'], 'conversation')
        questions = [{'id': 'access', 'question': '是否提供权限？',
                      'source_quote': 'Please check the lemma.', 'evidence_ref': '<in@example.invalid>'}]
        result = {'schema_version': 1, 'task_id': child['id'], 'outcome': 'needs-decision',
                  'report': 'Owner access decision required.', 'packet': None, 'artifacts': [],
                  'routing': {'mail': 'owner', 'questions': questions, 'independent_submission': None},
                  'owner_brief': {'summary_zh': '需要权限决定。', 'decisions_zh': ['请确认。'], 'cautions_zh': []}}
        AutomationTests.review(self, child, result)
        with patch('managed.control.ROOT', self.root):
            control.advance(self.ledger, CMA(), {**self.cfg, 'paused': True}, self.root / 'ledger')
        child = self.ledger.tasks.get(child['id'])
        self.assertEqual(child['state'], 'awaiting-user')
        pending, = automation.work(self.ledger.tasks, self.root)['user_questions']
        self.assertEqual(pending['task_id'], child['id'])
        self.assertEqual(pending['questions'], questions)
        env = {'schema_version': 1, 'task_id': child['id'], 'result_hash': pending['result_hash'],
               'answers': {'access': 'Use the checked excerpt.'}, 'evidence_ref': 'fixture:owner-decision',
               'reviewer': 'local-claude-loop'}
        env['signature'] = hmac.new(b'secret', canonical(env).encode(), hashlib.sha256).hexdigest()
        self.ledger.tasks.decision(env, 'secret')
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 1)
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
        answered, = [r for r in self.ledger.tasks.all() if
                      r['request']['inputs'].get('automation_parent', {}).get('purpose') == 'user-answer']
        self.assertEqual(answered['kind'], 'reply')
        self.assertEqual(answered['request']['inputs']['user_answers'], [env])
        automation.parent_gate(answered['request'], self.ledger.tasks)
        packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        packet.update(kind='reply', thread_id='conversation', latest_inbound_message_id='<in@example.invalid>',
                      user_decision_ever=True)
        result = {**result, 'task_id': answered['id'], 'outcome': 'completed', 'packet': packet,
                  'routing': {'mail': 'auto', 'questions': [], 'independent_submission': None}}
        AutomationTests.review(self, answered, result)
        with patch('managed.control.ROOT', self.root):
            control.advance(self.ledger, CMA(), {**self.cfg, 'paused': True}, self.root / 'ledger')
        delivery_box = Mailbox()
        for _ in range(2):
            delivery.advance(self.ledger, self.cfg, self.root, delivery_box)
        self.assertEqual(len(delivery_box.calls), 1)
        self.assertEqual(self.ledger.tasks.get(answered['id'])['state'], 'verified')
        self.assertEqual(len(self.triages()), 1)

    def simulate(self, permanent):
        from collections import Counter
        from contextlib import nullcontext
        for identity in ('reply', 'decline', 'owner'):
            self.add(identity, incoming(identity, identity))
        seen = Counter()
        context = patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic permanent')) if permanent else nullcontext()
        with context:
            for day in range(7):
                now = NOW + timedelta(days=day)
                self.tick(now=now)
                for triage in self.triages():
                    if triage['state'] != 'queued':
                        continue
                    actions = []
                    for entry in triage['request']['inputs']['holding_entries']:
                        seen[entry['entry_id']] += 1
                        action = {'entry_id': entry['entry_id']}
                        if entry['conversation'] == 'reply':
                            action.update(action='restage', instructions='Use checked work.', artifacts=entry['artifacts'])
                        else:
                            action.update(action='keep' if entry['conversation'] == 'decline' else 'escalate',
                                          reason='Decline needs no reply.' if entry['conversation'] == 'decline' else 'Owner review required.')
                        actions.append(action)
                    self.finish(triage, actions)
                for minute in range(1, 5):
                    self.tick(now=now + timedelta(minutes=minute))
                # A normally staged reply that stalls becomes a visible todo too.
                for child in self.children():
                    if child['state'] == 'queued':
                        self.ledger.tasks.update(child['id'], child['revision'], 'held', {
                            'reason': 'Synthetic missing access', 'thread_inputs': {'thread': [incoming('reply', 'reply')]}})
                self.tick(now=now + timedelta(minutes=5))
        decisions = [json.loads(p) for p, in self.ledger.tasks.db.execute(
            'SELECT payload FROM pipeline_state WHERE key LIKE ?', (self.holding.ACTION + '%',))]
        self.assertEqual({d['conversation'] for d in decisions}, {'reply', 'decline', 'owner'})
        self.assertEqual(len(self.triages()), 2 if permanent else 1)
        self.assertLessEqual(max(seen.values()), 2 if permanent else 1)
        for decision in decisions:
            self.assertIn(decision['action'], {'restage', 'keep', 'escalate'})
            self.assertTrue(decision['reason'])
        self.assertEqual({i['conversation'] for i in self.holding.owner_escalations(self.ledger.tasks)}, {'owner', 'reply'})
        self.assertEqual(len(self.children()), 0 if permanent else 1)

    def test_seven_days_normal_has_no_daily_loop(self):
        self.simulate(False)

    def test_seven_days_permanent_failure_has_no_daily_loop(self):
        self.simulate(True)

    def test_legacy_questions_migrate_once_without_rewriting_evidence(self):
        self.add()
        self.tick()
        triage, = self.triages()
        action = self.action(triage, 'ask_owner')
        result = {'triage_actions': [action], 'routing': {'questions': [action['question']]}}
        # Legacy fixtures bypass the deliberately stricter result validator.
        self.ledger.tasks.update(triage['id'], triage['revision'], 'decision-recorded', {
            'result': result, 'user_decision': {'answers': {'access-choice': 'Legacy owner answer'}}})
        old_key = digest('<in@example.invalid>')
        self.holding._write(self.ledger.tasks, self.holding.ACTION + old_key, {
            'action': 'ask_owner', 'triage_task_id': triage['id'], 'task_id': 'held-reply',
            'conversation': 'conversation', 'inbound_at': NOW.timestamp() - 72 * 3600,
            'user_answers': [{'answers': {'access-choice': 'Legacy owner answer'}}]})
        self.holding._write(self.ledger.tasks, self.holding.KEY, {})
        self.tick()
        migrated = self.ledger.tasks.get(triage['id'])
        self.assertEqual(migrated['request'], triage['request'])
        self.assertEqual(migrated['data']['result'], result)
        self.assertEqual(migrated['data']['user_decision']['answers'], {'access-choice': 'Legacy owner answer'})
        self.assertTrue(migrated['data']['legacy_questions_escalated'])
        old = self.holding._read(self.ledger.tasks, self.holding.ACTION + old_key)
        self.assertTrue(old['resolved'])
        self.assertEqual(old['user_answers'], [{'answers': {'access-choice': 'Legacy owner answer'}}])
        item, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertIn(triage['id'], item['reason'])
        self.assertEqual(item['conversation'], 'conversation')
        self.assertEqual(item['message_id'], '<in@example.invalid>')
        self.assertEqual(item['mailbox_observation']['email'], 'author@example.invalid')
        for day in (1, 2):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [item])
        self.assertEqual(len(self.triages()), 1)

    def test_malformed_request_isolated_without_stopping_healthy_daily_triage(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'))
        self.tick()
        triage, = self.triages()
        entries = triage['request']['inputs']['holding_entries']
        self.finish(triage, [{'entry_id': e['entry_id'], 'action': 'keep', 'reason': 'A decline needs no reply.'} for e in entries])
        request = copy.deepcopy(triage['request'])
        request['inputs']['holding_entries'][1]['entry_id'] = entries[0]['entry_id']
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?', (canonical(request), triage['id']))
        self.add('healthy', incoming('healthy', 'healthy'))
        self.assertEqual(self.tick()['phase_incomplete'], 1)
        malformed = self.ledger.tasks.get(triage['id'])
        self.assertEqual(malformed['state'], 'held')
        self.assertIn('Duplicate holding entry ID', malformed['data']['reason'])
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 2)
        self.assertIn('healthy', {e['conversation'] for e in self.triages()[-1]['request']['inputs']['holding_entries']})

    def test_legacy_duplicate_ids_escalate_each_conversation_and_allow_healthy_work(self):
        self.add('a', incoming('m', 'conv-a'))
        self.add('b', incoming('m', 'conv-b', age=80))
        self.tick()
        triage, = self.triages()
        request = copy.deepcopy(triage['request'])
        for entry in request['inputs']['holding_entries']:
            entry['entry_id'] = digest('<m@example.invalid>')
        action = {**self.action(triage, 'ask_owner'), 'entry_id': digest('<m@example.invalid>')}
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?', (canonical(request), triage['id']))
        self.ledger.tasks.update(triage['id'], triage['revision'], 'awaiting-user', {
            'result': {'triage_actions': [action], 'routing': {'questions': [action['question']]}}})
        self.holding._write(self.ledger.tasks, self.holding.KEY, {})
        self.add('healthy', incoming('healthy', 'healthy'))
        self.tick(now=NOW + timedelta(days=1))
        escalations = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual({i['conversation'] for i in escalations}, {'conv-a', 'conv-b'})
        self.assertEqual(len({i['entry_id'] for i in escalations}), 2)
        self.assertEqual([e['conversation'] for e in self.triages()[-1]['request']['inputs']['holding_entries']], ['healthy'])
        self.assertEqual(list(self.ledger.tasks.owner_questions()), [])

    def test_legacy_standalone_decision_migrates_to_an_identifiable_todo(self):
        key = digest({'conversation': 'legacy', 'message_id': '<legacy@example.invalid>'})
        decision = {'action': 'ask_owner', 'conversation': 'legacy', 'message_id': '<legacy@example.invalid>',
                    'task_id': None, 'inbound_at': NOW.timestamp() - 72 * 3600,
                    'mailbox_observation': {'email': 'author@example.invalid', 'at': self.message['receivedDateTime']}}
        self.holding._write(self.ledger.tasks, self.holding.ACTION + key, decision)
        self.tick()
        item, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual((item['conversation'], item['message_id']), ('legacy', '<legacy@example.invalid>'))
        row, = owner_todo({'holding_escalations': [item]}, self.root, now=NOW)['operator_check']['rows']
        self.assertEqual(row['email'], 'author@example.invalid')
        self.assertEqual(row['incoming_date'], self.message['receivedDateTime'][:10])
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [item])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(SimplifiedTests(name) for name in loader.getTestCaseNames(SimplifiedTests)
                              if name in SimplifiedTests.__dict__)
