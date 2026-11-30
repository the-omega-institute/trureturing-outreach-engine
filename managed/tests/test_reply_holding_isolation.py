"""Conversation isolation and exact reviewed-entry validation; synthetic identifiers."""
import copy
from datetime import timedelta
import unittest
from unittest.mock import patch

from managed import automation
from managed.queue import GateError, digest
import test_reply_holding as base
import test_reply_holding_escalation as esc

NOW, incoming = base.NOW, base.incoming
ask, restage = esc.ask, esc.restage


def keep(entry):
    return {'entry_id': entry['entry_id'], 'action': 'keep', 'reason': 'A decline needs no reply.'}


class IsolationTests(esc.EscalationTests):
    def all_answer_text(self, value):
        """Every answer string reachable from a user_answers list."""
        out = []
        for a in value or []:
            v = a.get('answers')
            if isinstance(v, dict):
                out += list(v.values())
            elif isinstance(v, list):
                out += [i.get('answer') for i in v]
        return out

    def entry_answers(self, triage):
        out = []
        for e in triage['request']['inputs']['holding_entries']:
            src = self.evidence(e['source_inputs'])
            out.append((e['conversation'], e['task_id'], sorted(self.all_answer_text(src.get('user_answers')))))
        return out

    def kid_map(self):
        return {k['request']['inputs']['thread_id']: sorted(self.all_answer_text(k['request']['inputs'].get('user_answers')))
                for k in self.kids()}

    def test_entry_id_collision_isolated_between_conversations(self):
        self.add('b', incoming('m', 'conv-b', age=72), owner='contact-b', user_answers=[{'answers': {'old-b': 'PRIVATE-B-SRC'}}])
        self.add('a', incoming('m', 'conv-a', age=80))
        self.tick()
        t0, = self.triages()
        threads = [(e['conversation'], sorted({m['conversationId'] for m in self.evidence(e['thread'])}))
                   for e in t0['request']['inputs']['holding_entries']]
        e = t0['request']['inputs']['holding_entries']
        self.assertEqual(len({x['entry_id'] for x in e}), 2)
        self.assertEqual(threads, [('conv-a', ['conv-a']), ('conv-b', ['conv-b'])])
        self.finish(t0, [restage(x) for x in e])
        self.tick(now=NOW + timedelta(minutes=1))
        for day in (1, 2, 3):
            self.tick(now=NOW + timedelta(days=day))
        self.assertNotIn('PRIVATE-B-SRC', [a for x in self.entry_answers(t0) if x[0] == 'conv-a' for a in x[2]])
        self.assertEqual(self.kid_map(), {'conv-a': [], 'conv-b': ['PRIVATE-B-SRC']})
        self.assertEqual(len(self.triages()), 1)

    def test_duplicate_request_entry_ids_rejected(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        row, = self.triages()
        row = copy.deepcopy(row)
        entry = row['request']['inputs']['holding_entries'][0]
        row['request']['inputs']['holding_entries'].append({**entry, 'conversation': 'conv-b'})
        with self.assertRaises(GateError):
            self.finish(row, [restage(entry)])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(IsolationTests(name) for name in loader.getTestCaseNames(IsolationTests) if name in IsolationTests.__dict__)


if __name__ == '__main__':
    unittest.main()
