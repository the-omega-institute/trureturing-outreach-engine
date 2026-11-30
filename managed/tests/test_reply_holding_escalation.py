"""Offline regression fixtures for bounded restaging and historical probes."""
import copy
from datetime import timedelta
import sqlite3
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from managed import automation, control
from managed.owner_todo import owner_todo
import test_reply_holding as base

NOW, incoming = base.NOW, base.incoming


def ask(entry, qid, text='是否提供权限？'):
    return {'entry_id': entry['entry_id'], 'action': 'ask_owner', 'brief': '请确认。',
            'question': {'id': qid, 'question': text, 'source_quote': 'Please check the lemma.',
                         'evidence_ref': entry['message_id']}}


def restage(entry):
    return {'entry_id': entry['entry_id'], 'action': 'restage',
            'instructions': 'Use checked work.', 'artifacts': entry['artifacts']}


class EscalationTests(base.HoldingTests):

    def entries(self, row):
        return {e['task_id']: e for e in row['request']['inputs']['holding_entries']}

    def corrupt(self, identity):
        row = self.ledger.tasks.get(identity)
        saved = row['data']
        self.ledger.tasks.update(identity, row['revision'], row['state'], {**saved, 'mailbox_history': {'messages': ['not-a-dict']}})
        return saved

    def heal(self, identity, saved):
        row = self.ledger.tasks.get(identity)
        self.ledger.tasks.update(identity, row['revision'], row['state'], saved)

    def kids(self):
        return [r for r in self.ledger.tasks.all() if r['request']['inputs'].get('holding_entry_id')]

    def staged_child(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [restage(e) for e in triage['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(minutes=1))
        child, = self.kids()
        return child

    def test_counted_failure_revives_applies_and_releases_daily_triage(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b', age=80))
        self.tick()
        triage, = self.triages()
        self.ledger.tasks.update(triage['id'], triage['revision'], 'failed', {
            'response_id': 'resp-synthetic', 'agent_id': 'agent-synthetic',
            'response_error': None, 'last_error': 'HTTPError: 503 synthetic',
            'reason': 'HTTPError: 503 synthetic'})
        for minute in (5, 6):
            self.tick(now=NOW + timedelta(minutes=minute))
        row = self.ledger.tasks.get(triage['id'])
        for entry in triage['request']['inputs']['holding_entries']:
            decision = self.holding._read(self.ledger.tasks, self.holding.ACTION + entry['entry_id'])
            self.assertEqual(decision['application_holds'], 1)
        cma = SimpleNamespace(response=lambda response_id: {'status': 'in_progress'})
        control.recover_execution_failures(self.ledger, cma, self.cfg, rows=[row])
        row = self.ledger.tasks.get(triage['id'])
        self.assertEqual(row['state'], 'running')
        approved = self.finish(row, [restage(e) for e in row['request']['inputs']['holding_entries']])
        self.ledger.tasks.update(approved['id'], approved['revision'], approved['state'], {**row['data'], **approved['data']})
        self.tick(now=NOW + timedelta(minutes=7))
        self.assertEqual(len(self.kids()), 2)
        applied = self.ledger.tasks.get(approved['id'])
        self.assertTrue(applied['data']['triage_application_finished'])
        self.assertTrue(applied['data']['triage_applied'])
        self.add('c', incoming('c', 'conv-c'))
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 2)
        self.assertEqual([e['conversation'] for e in self.triages()[-1]['request']['inputs']['holding_entries']], ['conv-c'])

    def test_triage_in_recovery_does_not_consume_failure_budget(self):
        self.add()
        self.tick()
        triage, = self.triages()
        for status in ('retry-scheduled', 'retrying', 'lookup-pending'):
            with self.subTest(status=status):
                triage = self.ledger.tasks.get(triage['id'])
                triage = self.ledger.tasks.update(triage['id'], triage['revision'], 'failed', {
                    'reason': 'Synthetic transient failure', 'recovery': {'status': status}})
                self.tick(now=NOW + timedelta(minutes=1))
                self.assertEqual(self.ledger.tasks.db.execute(
                    'SELECT count(*) FROM pipeline_state WHERE key LIKE ?', (self.holding.ACTION + '%',)).fetchone()[0], 0)
                self.assertNotIn('triage_failure_counted', self.ledger.tasks.get(triage['id'])['data'])

    def test_finished_approved_application_releases_daily_slot(self):
        self.add()
        self.tick()
        triage, = self.triages()
        approved = self.finish(triage, [self.action(triage, 'keep')])
        self.ledger.tasks.update(approved['id'], approved['revision'], 'approved', {
            **approved['data'], 'triage_application_finished': True})
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 2)

    def test_failed_child_in_recovery_waits_before_escalating(self):
        child = self.staged_child()
        for status in ('retry-scheduled', 'retrying', 'lookup-pending'):
            with self.subTest(status=status):
                child = self.ledger.tasks.update(child['id'], child['revision'], 'failed', {
                    'reason': 'Synthetic transient failure', 'recovery': {'status': status}})
                self.tick(now=NOW + timedelta(minutes=2))
                self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])
        self.ledger.tasks.update(child['id'], child['revision'], 'failed', {
            'reason': 'Synthetic recovery exhausted', 'recovery': {'status': 'needs-operator'}})
        self.tick(now=NOW + timedelta(minutes=3))
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)

    def test_escalation_clears_when_revived_child_closes_without_reply(self):
        child = self.staged_child()
        child = self.ledger.tasks.update(child['id'], child['revision'], 'failed', {'reason': 'Synthetic failure'})
        self.tick(now=NOW + timedelta(minutes=2))
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)
        self.ledger.tasks.update(child['id'], child['revision'], 'no-reply', {
            'result': {'outcome': 'no-reply', 'report': 'Decline needs no reply'}})
        for day in (1, 7):
            counts = self.tick(now=NOW + timedelta(days=day))
            self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])
            self.assertEqual(counts['pool_entries'], 0)
        self.assertEqual(len(self.kids()), 1)
        self.assertEqual(len(self.triages()), 1)

    def test_escalated_conversation_todo_tracks_latest_inbound(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [{**self.action(triage, 'keep'), 'action': 'escalate', 'reason': 'Owner review.'}])
        self.tick()
        later = incoming('later', age=-48)
        later['receivedDateTime'] = (NOW + timedelta(days=1)).isoformat()
        self.add('held-later', later)
        for day in (4, 5):
            self.tick(now=NOW + timedelta(days=day))
            todo = owner_todo(automation.work(self.ledger.tasks, self.root), self.root, now=NOW + timedelta(days=day))
            item, = todo['escalations']
            self.assertEqual(item['message_id'], later['internetMessageId'])
            self.assertEqual(item['incoming_date'], later['receivedDateTime'][:10])
            self.assertEqual(item['age_seconds'], (day - 1) * 24 * 3600)
        self.assertEqual(len(self.triages()), 1)

    def test_closed_child_keeps_escalation_for_newer_inbound_until_answered(self):
        child = self.staged_child()
        child = self.ledger.tasks.update(child['id'], child['revision'], 'failed', {'reason': 'Synthetic failure'})
        self.tick(now=NOW + timedelta(minutes=2))
        later = incoming('later', age=-48)
        self.observe([later])
        self.tick(now=NOW + timedelta(days=3))
        self.ledger.tasks.update(child['id'], child['revision'], 'no-reply', {
            'result': {'outcome': 'no-reply', 'report': 'Original inbound needs no reply'}})
        self.holding.observe(self.ledger,
            [{**incoming('older-sent', age=-24), 'from': base.addr('owner@example.invalid')}],
            self.cfg, now=NOW + timedelta(days=3))
        self.tick(now=NOW + timedelta(days=3))
        item, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(item['message_id'], later['internetMessageId'])
        self.holding.observe(self.ledger,
            [{**incoming('newer-sent', age=-72), 'from': base.addr('owner@example.invalid')}],
            self.cfg, now=NOW + timedelta(days=3))
        self.tick(now=NOW + timedelta(days=3))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])

    def test_closed_continuation_clears_child_escalation(self):
        child = self.staged_child()
        child = self.ledger.tasks.update(child['id'], child['revision'], 'failed', {'reason': 'Synthetic failure'})
        self.tick(now=NOW + timedelta(minutes=2))
        successor = self.ledger.tasks.add({**child['request'], 'id': 'synthetic-successor'})
        self.ledger.tasks.update(child['id'], child['revision'], 'superseded', {'successor': successor['id']})
        self.ledger.tasks.update(successor['id'], successor['revision'], 'verified', {})
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])

    def answers_of(self, kid):
        out = []
        for a in kid['request']['inputs'].get('user_answers', []):
            v = a['answers']
            out += sorted(v.items()) if isinstance(v, dict) else sorted(((i['id'], i['answer']) for i in v))
        return out

    def test_transient_sibling_failure_preserves_successful_restage(self):
        from managed.thread_staging import build_inbound_request
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        t, = self.triages()
        e = self.entries(t)
        self.finish(t, [restage(e['a']), restage(e['b'])])

        def fail_a(message_id, *a, **k):
            if message_id == '<a@example.invalid>':
                raise OSError('synthetic transient')
            return build_inbound_request(message_id, *a, **k)
        with patch('managed.thread_staging.build_inbound_request', side_effect=fail_a):
            for minute in range(4):
                self.tick(now=NOW + timedelta(minutes=minute))
        for kid in self.kids():
            automation.parent_gate(kid['request'], self.ledger.tasks)
        self.assertEqual(len(self.kids()), 1)
        row = self.ledger.tasks.get(t['id'])
        self.assertEqual(row['state'], 'held')
        self.assertTrue(row['data'].get('reason'))
        self.tick(now=NOW + timedelta(days=1))
        later = self.triages()[1:]
        self.assertEqual([[x['task_id'] for x in r['request']['inputs']['holding_entries']] for r in later], [['a']])
        nt = later[0]
        self.finish(nt, [restage(self.entries(nt)['a'])])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        self.assertEqual(sorted((k['request']['inputs']['thread_id'] for k in self.kids())), ['conv-a', 'conv-b'])
        for day in (2, 3, 4):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(len(self.triages()), 2)
        self.assertEqual(len(self.kids()), 2)


    def test_exhausted_review_revisions_release_daily_slot(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        row = t0
        for _ in range(self.cfg['automation'].get('max_revisions', 3) + 2):
            self.finish(row, [self.action(row)], passed=False)
            cur = self.ledger.tasks.get(row['id'])
            self.ledger.tasks.update(cur['id'], cur['revision'], 'bounced', {**cur['data'], 'review': {'verdict': 'BOUNCE', 'reason': 'x'}})
            before = len(self.ledger.tasks.all())
            automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
            if len(self.ledger.tasks.all()) == before:
                break
            row = self.ledger.tasks.all()[-1]
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        exhausted_id = row['id']
        for day in (1, 2, 3):
            self.tick(now=NOW + timedelta(days=day))
        later = [r for r in self.triages() if r['request']['inputs']['triage_day'] != t0['request']['inputs']['triage_day']]
        self.assertEqual(len(later), 1, 'exhausted triage must release the daily slot')
        self.assertEqual(sorted(self.entries(later[0])), ['a', 'b'])
        self.assertEqual(self.ledger.tasks.get(exhausted_id)['state'], 'bounced')


def load_tests(loader, tests, pattern):
    # Reuse the holding fixture without rerunning its inherited regression suite.
    return unittest.TestSuite(EscalationTests(name) for name in loader.getTestCaseNames(EscalationTests)
                              if name in EscalationTests.__dict__)
