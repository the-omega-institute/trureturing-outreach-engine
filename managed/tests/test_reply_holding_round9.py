"""Owner answers survive competing restages and bounded application failures."""
from datetime import timedelta
import unittest
from unittest.mock import patch

from managed import automation
from managed.owner_todo import owner_todo
from test_reply_holding_round8 import Round8Tests, NOW, incoming, ask, restage, keep


FAIL = 'managed.thread_staging.build_inbound_request'


class Round9Tests(Round8Tests):
    def decision(self, entry):
        return self.holding._read(self.ledger.tasks, self.holding.ACTION + entry['entry_id'])

    def test_n2a_competing_restage_keeps_missing_answers_owner_visible(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b', age=80), owner='contact-b')
        self.tick()
        original, = self.triages()
        entries = self.entries(original)
        self.finish(original, [ask(entries['a'], 'qa'), ask(entries['b'], 'qb')])
        row = self.ledger.tasks.get(original['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'decision-recorded', {
            **row['data'], 'user_decision': {'answers': {'qa': 'Answer A', 'qb': 'Answer B'}}})
        with patch.object(self.holding, '_open_owner_conversations', return_value=set()):
            self.tick(now=NOW + timedelta(days=1))
        competing = self.triages()[-1]
        answered = self.answer_triage(original, {'qa': 'Answer A', 'qb': 'Answer B'})
        self.finish(competing, [keep(self.entries(competing)['a']), restage(self.entries(competing)['b'])])
        self.finish(answered, [restage(e) for e in answered['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        decision = self.decision(entries['b'])
        self.assertEqual(decision['action'], 'restage', 'The deterministic child ID is already owned')
        kid, = self.kids()
        self.assertEqual(decision['task_id'], kid['id'])
        self.assertEqual(self.answers_of(kid), [])
        escalation = decision['owner_escalation']
        self.assertEqual([a['answers'] for a in escalation['user_answers']], [{'qb': 'Answer B'}])
        self.assertEqual(escalation['conversation'], 'conv-b')
        view = owner_todo({'holding_escalations': [escalation]}, self.root, now=NOW)
        self.assertIn('Answer B', view['operator_check']['rows'][0]['content'])
        self.ledger.tasks.update(kid['id'], kid['revision'], 'held', {
            'reason': 'Synthetic child hold', 'result': {'outcome': 'hold', 'report': 'Synthetic'},
            'thread_inputs': {'thread': [incoming('b', 'conv-b', age=80)]}})
        for day in (2, 3, 4):
            self.tick(now=NOW + timedelta(days=day))
            latest = self.triages()[-1]
            if latest['state'] == 'queued':
                self.assertEqual(set(self.entries(latest)), {'a'})
                self.finish(latest, [restage(e) for e in latest['request']['inputs']['holding_entries']])
                self.tick(now=NOW + timedelta(days=day, minutes=1))
        self.assertIn([('qa', 'Answer A')], [self.answers_of(k) for k in self.kids()])
        self.assertEqual(self.decision(entries['b'])['action'], 'restage')
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)
        for kid in self.kids():
            self.assertNotIn(('qb', 'Answer B'), self.answers_of(kid))
            automation.parent_gate(kid['request'], self.ledger.tasks)

    def test_n4_answered_permanent_failure_stops_daily_triage_and_keeps_answers(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        original, = self.triages()
        entry = self.entries(original)['a']
        self.finish(original, [ask(entry, 'q1')])
        self.tick(now=NOW + timedelta(minutes=1))
        answered = self.answer_triage(original, {'q1': 'Answer N4'})
        self.finish(answered, [restage(entry)])
        with patch(FAIL, side_effect=ValueError('synthetic permanent')):
            self.tick(now=NOW + timedelta(minutes=2))
            for day in range(1, 7):
                self.tick(now=NOW + timedelta(days=day))
                latest = self.triages()[-1]
                if latest['state'] == 'queued':
                    self.finish(latest, [restage(e) for e in latest['request']['inputs']['holding_entries']])
                    self.tick(now=NOW + timedelta(days=day, minutes=1))
        self.assertEqual(len(self.triages()), 3)
        decision = self.decision(entry)
        self.assertEqual(decision['action'], 'retry')
        self.assertEqual(decision['application_holds'], self.holding.TRIAGE_CONSECUTIVE_HOLDS)
        self.assertEqual([a['answers'] for a in decision['user_answers']], [{'q1': 'Answer N4'}])
        self.assertEqual([a['answers'] for a in decision['owner_escalation']['user_answers']],
                         [{'q1': 'Answer N4'}])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['pool_entries'], 0)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 1)
        # A new message retains the answer through _pool's prior_answers path.
        self.observe([incoming('new-a', 'conv-a', age=30)])
        self.tick(now=NOW + timedelta(days=7))
        latest = self.triages()[-1]
        new_entry, = latest['request']['inputs']['holding_entries']
        self.assertEqual(new_entry['message_id'], '<new-a@example.invalid>')
        self.assertEqual([a['answers'] for a in self.evidence(new_entry['source_inputs'])['user_answers']],
                         [{'q1': 'Answer N4'}])

    def test_n6_uncovered_escalation_identifies_sender_and_date(self):
        message = incoming('u', 'conv-u', age=30)
        self.observe([message])
        with patch(FAIL, side_effect=ValueError('synthetic permanent')):
            for day in range(4):
                self.tick(now=NOW + timedelta(days=day))
                latest = self.triages()[-1]
                if latest['state'] == 'queued':
                    self.finish(latest, [restage(e) for e in latest['request']['inputs']['holding_entries']])
                    self.tick(now=NOW + timedelta(days=day, minutes=1))
        escalation, = self.holding.owner_escalations(self.ledger.tasks)
        view = owner_todo({'holding_escalations': [escalation]}, self.root, now=NOW)
        row, = view['operator_check']['rows']
        self.assertEqual(row['email'], 'author@example.invalid')
        self.assertEqual(row['person'], 'Professor Synthetic')
        self.assertEqual(row['incoming_date'], message['receivedDateTime'][:10])
        self.assertIsNone(escalation['task_id'])
        self.assertEqual(escalation['conversation'], 'conv-u')
        self.assertEqual(escalation['message_id'], '<u@example.invalid>')
        self.assertEqual(len(self.triages()), 2)

    def test_n7_transient_overlap_preserves_competing_child_and_stops_loop(self):
        self.add('x', incoming('x', 'conv-x', age=90), owner='contact-b')
        self.add('y', incoming('y', 'conv-y'), user_answers=[{'answers': {'old-y': 'Answer Y'}}])
        self.tick()
        original, = self.triages()
        entries = self.entries(original)
        self.finish(original, [ask(entries['x'], 'qx'), restage(entries['y'])])
        with patch(FAIL, side_effect=OSError('synthetic transient')):
            self.tick(now=NOW + timedelta(minutes=1))
            self.tick(now=NOW + timedelta(days=1))
        competing = self.triages()[-1]
        self.assertNotEqual(competing['id'], original['id'])
        self.assertEqual(set(self.entries(competing)), {'y'})
        self.finish(competing, [restage(e) for e in competing['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        self.assertEqual(self.decision(entries['y'])['action'], 'restage')
        kid, = self.kids()
        self.assertEqual(self.answers_of(kid), [('old-y', 'Answer Y')])
        self.assertNotIn('owner_escalation', self.decision(entries['y']))
        self.ledger.tasks.update(kid['id'], kid['revision'], 'held', {
            'reason': 'Synthetic child hold', 'result': {'outcome': 'hold', 'report': 'Synthetic'},
            'thread_inputs': {'thread': [incoming('y', 'conv-y')]}})
        for day in (2, 3, 4, 5):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(len(self.triages()), 2)
        self.assertEqual(self.decision(entries['y'])['action'], 'restage')
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)
        automation.parent_gate(kid['request'], self.ledger.tasks)

    def test_legacy_duplicate_questions_stay_protected_and_counted_once_per_tick(self):
        original, request = self.legacy_duplicate()
        for day in (1, 2):
            with patch.object(self.holding, '_open_owner_conversations',
                              wraps=self.holding._open_owner_conversations) as opened:
                counts = self.tick(now=NOW + timedelta(days=day))
            self.assertEqual(opened.call_count, 1)
            self.assertEqual(len(self.triages()), 1)
            self.assertEqual(counts['owner_visible_escalations'], 1)
            self.assertEqual(sum(q[2] for q in self.ledger.tasks.owner_questions()), 1)
            self.assertEqual(self.holding._open_owner_conversations(self.ledger.tasks), {'conv-a', 'conv-b'})
            self.assertEqual(self.ledger.tasks.get(original['id'])['request'], request)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(Round9Tests(name) for name in loader.getTestCaseNames(Round9Tests)
                              if name in Round9Tests.__dict__)
