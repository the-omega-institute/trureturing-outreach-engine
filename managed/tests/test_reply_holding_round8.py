"""Regressions for early owner answers and legacy or repeatedly held triages."""
import copy
from datetime import timedelta
import unittest
from unittest.mock import patch

from managed import automation
from managed.queue import canonical, digest
from test_reply_holding_escalation import EscalationTests, NOW, incoming, ask, restage


def keep(entry):
    return {'entry_id': entry['entry_id'], 'action': 'keep', 'reason': 'A decline needs no reply.'}


class Round8Tests(EscalationTests):
    def early_answer(self, competing_action):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        original, = self.triages()
        entry = self.entries(original)['a']
        self.finish(original, [ask(entry, 'q1')])
        row = self.ledger.tasks.get(original['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'decision-recorded', {
            **row['data'], 'user_decision': {'answers': {'q1': 'Answer A'}}})
        counts = self.tick(now=NOW + timedelta(days=1))
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
        answered = next(r for r in self.triages() if
                        r['request']['inputs'].get('automation_parent', {}).get('purpose') == 'user-answer')
        competing = [r for r in self.triages() if r['state'] == 'queued' and r['id'] != answered['id']]
        for row in competing:
            self.finish(row, [competing_action(self.entries(row)['a'])])
        self.finish(answered, [restage(entry)])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        for day in (2, 3):
            self.tick(now=NOW + timedelta(days=day))
        self.assertIn([('q1', 'Answer A')], [self.answers_of(kid) for kid in self.kids()],
                      'Owner answer silently dropped before its continuation was created')
        self.assertEqual(competing, [])
        self.assertEqual(counts['owner_visible_escalations'], 0)
        self.assertEqual(len(self.triages()), 2)
        for kid in self.kids():
            automation.parent_gate(kid['request'], self.ledger.tasks)

    def test_ad6a_early_answer_cannot_be_overtaken_by_restage(self):
        self.early_answer(restage)

    def test_ad6b_early_answer_cannot_be_overtaken_by_keep(self):
        self.early_answer(keep)

    def legacy_duplicate(self):
        self.add('a', incoming('m', 'conv-a'))
        self.add('b', incoming('m', 'conv-b', age=80), owner='contact-b')
        self.tick()
        original, = self.triages()
        request = copy.deepcopy(original['request'])
        for entry in request['inputs']['holding_entries']:
            entry['entry_id'] = digest('<m@example.invalid>')
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                     (canonical(request), original['id']))
        row = self.ledger.tasks.get(original['id'])
        action = ask(request['inputs']['holding_entries'][0], 'q1')
        result = {'schema_version': 1, 'task_id': row['id'], 'outcome': 'needs-decision',
                  'report': 'Synthetic legacy request', 'artifacts': [], 'packet': None,
                  'triage_actions': [action], 'routing': {'mail': 'none',
                  'questions': [action['question']], 'independent_submission': None},
                  'owner_brief': {'summary_zh': '需要确认。', 'decisions_zh': ['请确认。'], 'cautions_zh': []}}
        self.ledger.tasks.update(row['id'], row['revision'], 'awaiting-user', {
            'result': result, 'review': {'verdict': 'PASS', 'binding': {'task_id': row['id'],
            'workflow_hash': request['workflow_hash'], 'result_hash': digest(result)}}})
        return original, request

    def test_legacy_duplicate_request_does_not_wedge_healthy_conversations(self):
        original, request = self.legacy_duplicate()
        self.add('c', incoming('c', 'conv-c', age=60))
        for day in (1, 2):
            self.ledger.connector_errors.clear()
            self.holding.isolate(self.ledger, self.holding.reconcile, self.ledger, self.cfg,
                                 self.root, revision='b' * 40, now=NOW + timedelta(days=day))
            healthy = [r for r in self.triages() if r['id'] != original['id'] and
                       'c' in self.entries(r)]
            self.assertTrue(healthy, 'A malformed legacy request wedged unrelated daily judgment')
            broken = self.ledger.tasks.get(original['id'])
            self.assertIn('Duplicate holding entry ID', broken['data'].get('triage_application_error', ''))
            self.assertEqual(broken['request'], request)
            if day == 2:
                self.assertEqual(self.ledger.connector_errors, [])
                self.assertEqual(self.holding.counts(self.ledger.tasks)['phase_incomplete'], 0)

    def test_open_owner_protection_quarantines_duplicate_request_directly(self):
        original, request = self.legacy_duplicate()
        self.assertEqual(self.holding._open_owner_conversations(self.ledger.tasks), {'conv-a', 'conv-b'})
        broken = self.ledger.tasks.get(original['id'])
        self.assertIn('Duplicate holding entry ID', broken['data'].get('triage_application_error', ''))
        self.assertEqual(broken['request'], request)
        revision = broken['revision']
        self.assertEqual(self.holding._open_owner_conversations(self.ledger.tasks), {'conv-a', 'conv-b'})
        self.assertEqual(self.ledger.tasks.get(original['id'])['revision'], revision)

    def test_competing_nonancestor_decision_releases_only_each_conversations_answers(self):
        self.add('a', incoming('m', 'conv-a'))
        self.add('b', incoming('m', 'conv-b', age=80), owner='contact-b')
        self.tick()
        original, = self.triages()
        entries = self.entries(original)
        self.finish(original, [ask(entries['a'], 'qa'), ask(entries['b'], 'qb')])
        row = self.ledger.tasks.get(original['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'decision-recorded', {
            **row['data'], 'user_decision': {'answers': {'qa': 'Answer A', 'qb': 'Answer B'}}})
        # Reproduce a competitor already queued by an older coordinator. The
        # retry defense must work independently of the scheduling protection.
        with patch.object(self.holding, '_open_owner_conversations', return_value=set()):
            self.tick(now=NOW + timedelta(days=1))
        competing = self.triages()[-1]
        answered = self.answer_triage(original, {'qa': 'Answer A', 'qb': 'Answer B'})
        self.finish(competing, [keep(e) for e in competing['request']['inputs']['holding_entries']])
        self.finish(answered, [restage(e) for e in answered['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        for owner, question, text in [('a', 'qa', 'Answer A'), ('b', 'qb', 'Answer B')]:
            decision = self.holding._read(self.ledger.tasks, self.holding.ACTION + entries[owner]['entry_id'])
            self.assertEqual(decision['action'], 'retry')
            self.assertEqual([a['answers'] for a in decision['user_answers']], [{question: text}])
        self.tick(now=NOW + timedelta(days=2))
        retry = self.triages()[-1]
        self.finish(retry, [restage(e) for e in retry['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(days=2, minutes=1))
        self.assertEqual({kid['request']['inputs']['thread_id']: self.answers_of(kid) for kid in self.kids()},
                         {'conv-a': [('qa', 'Answer A')], 'conv-b': [('qb', 'Answer B')]})
        self.tick(now=NOW + timedelta(days=3))
        self.assertEqual(len(self.kids()), 2)

    def test_permanent_restage_failure_without_answers_has_bounded_holds(self):
        self.add('a', incoming('a', 'conv-a'))
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic permanent')):
            for day in range(5):
                self.tick(now=NOW + timedelta(days=day))
                row = self.triages()[-1]
                if row['state'] == 'queued':
                    self.finish(row, [restage(e) for e in row['request']['inputs']['holding_entries']])
                    for minute in range(1, 5):
                        self.tick(now=NOW + timedelta(days=day, minutes=minute))
        self.assertEqual(len(self.triages()), 2)
        escalation, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(escalation['task_id'], 'a')
        self.assertTrue(escalation['reason'])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 1)
        self.assertEqual(self.kids(), [])
        # The owner-visible suppression is tied to this exact source hash.
        source = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', source['revision'], source['state'], {
            **source['data'], 'result': {**source['data']['result'], 'report': 'New checked evidence'}})
        self.tick(now=NOW + timedelta(days=5))
        retry = self.triages()[-1]
        self.assertEqual(len(self.triages()), 3)
        self.finish(retry, [restage(self.entries(retry)['a'])])
        self.tick(now=NOW + timedelta(days=5, minutes=1))
        self.assertEqual(len(self.kids()), 1)
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])


def load_tests(loader, tests, pattern):
    # Reuse fixture helpers without rerunning the inherited regression suites.
    return unittest.TestSuite(Round8Tests(name) for name in loader.getTestCaseNames(Round8Tests)
                              if name in Round8Tests.__dict__)
