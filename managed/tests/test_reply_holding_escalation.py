"""Offline regression fixtures for bounded restaging and historical probes."""
import copy
from datetime import timedelta
import sqlite3
import unittest
from unittest.mock import patch

from managed import automation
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

    def answers_of(self, kid):
        out = []
        for a in kid['request']['inputs'].get('user_answers', []):
            v = a['answers']
            out += sorted(v.items()) if isinstance(v, dict) else sorted(((i['id'], i['answer']) for i in v))
        return out

    def test_r1_transient_sibling_failure(self):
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


    def test_r7_bounced_over_limit_blocks_daily_slot(self):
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
