"""Round-7 regressions copied from the round-6 reviewer probes. Synthetic identifiers."""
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


class Round7(esc.EscalationTests):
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

    def bounce_until_exhausted(self, row):
        for _ in range(self.cfg['automation'].get('max_revisions', 3) + 2):
            self.finish(row, [restage(e) for e in row['request']['inputs']['holding_entries']], passed=False)
            cur = self.ledger.tasks.get(row['id'])
            self.ledger.tasks.update(cur['id'], cur['revision'], 'bounced',
                                     {**cur['data'], 'review': {'verdict': 'BOUNCE', 'reason': 'x'}})
            before = len(self.ledger.tasks.all())
            automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
            if len(self.ledger.tasks.all()) == before:
                return row
            row = self.ledger.tasks.all()[-1]
        return row

    # X1. Two conversations whose entries share one entry_id (same Message-ID copy in two conversations).
    def test_x1_entry_id_collision_across_conversations(self):
        self.add('b', incoming('m', 'conv-b', age=72), owner='contact-b')
        self.tick()
        t0, = self.triages()
        eb = self.entries(t0)['b']
        self.finish(t0, [ask(eb, 'q-b')])
        self.tick()
        t1 = self.answer_triage(t0, {'q-b': 'PRIVATE-B'})
        self.finish(t1, [restage(eb)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic permanent')):
            self.tick(now=NOW + timedelta(minutes=1))
        # Same Message-ID now also present in a different conversation (e.g. list copy).
        self.add('a', incoming('m', 'conv-a', age=80))
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        threads = [(e['conversation'], sorted({m['conversationId'] for m in self.evidence(e['thread'])}))
                   for e in t2['request']['inputs']['holding_entries']]
        leak = [x for x in self.entry_answers(t2) if x[0] == 'conv-a' and 'PRIVATE-B' in x[2]]
        self.assertFalse(leak, 'conversation A entry carries B answer text')
        self.assertEqual(len({e['entry_id'] for e in t2['request']['inputs']['holding_entries']}), 2)
        self.assertEqual(threads, [('conv-a', ['conv-a']), ('conv-b', ['conv-b'])])
        self.finish(t2, [restage(e) for e in t2['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        for day in (2, 3, 4):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(self.kid_map(), {'conv-a': [], 'conv-b': ['PRIVATE-B']})
        self.assertEqual(len(self.triages()), 3)

    # X1b. Collision where both conversations are pooled together from the start.
    def test_x1b_entry_id_collision_fresh(self):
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

    # X1c. Collision where the colliding newcomer sorts last: does the pool loop daily?
    def test_x1c_entry_id_collision_newcomer_last(self):
        self.add('b', incoming('m', 'conv-b', age=80), owner='contact-b')
        self.tick()
        t0, = self.triages()
        eb = self.entries(t0)['b']
        self.finish(t0, [ask(eb, 'q-b')])
        self.tick()
        t1 = self.answer_triage(t0, {'q-b': 'PRIVATE-B'})
        self.finish(t1, [restage(eb)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic permanent')):
            self.tick(now=NOW + timedelta(minutes=1))
        self.add('a', incoming('m', 'conv-a', age=72))
        for day in (1, 2, 3, 4):
            self.tick(now=NOW + timedelta(days=day))
            t = self.triages()[-1]
            if t['state'] == 'queued':
                hs = t['request']['inputs']['holding_entries']
                self.finish(t, [restage(x) for x in {x['entry_id']: x for x in hs}.values()])
                self.tick(now=NOW + timedelta(days=day, minutes=1))
        self.assertLessEqual(len(self.triages()), 3, 'collision makes a daily triage loop')
        self.assertEqual(self.kid_map(), {'conv-a': [], 'conv-b': ['PRIVATE-B']})

    def test_duplicate_request_entry_ids_rejected(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        row, = self.triages()
        row = copy.deepcopy(row)
        entry = row['request']['inputs']['holding_entries'][0]
        row['request']['inputs']['holding_entries'].append({**entry, 'conversation': 'conv-b'})
        with self.assertRaises(GateError):
            self.finish(row, [restage(entry)])

    def test_pool_ignores_decision_from_another_conversation(self):
        self.add('a', incoming('m', 'conv-a'))
        key = digest({'conversation': 'conv-a', 'message_id': '<m@example.invalid>'})
        self.holding._write(self.ledger.tasks, self.holding.ACTION + key, {
            'action': 'retry', 'conversation': 'conv-b', 'inbound_at': 0,
            'user_answers': [{'answers': {'q-b': 'PRIVATE-B'}}]})
        self.tick()
        row, = self.triages()
        self.assertEqual(self.entry_answers(row), [('conv-a', 'a', [])])

    def test_pool_merges_all_unresolved_conversation_decisions(self):
        self.add('a3', incoming('a3', 'conv-a'))
        for name, conversation, action, resolved, answer in (
                ('a1', 'conv-a', 'retry', False, 'A1'),
                ('a2', 'conv-a', 'ask_owner', False, 'A2'),
                ('a3', 'conv-a', 'retry', False, 'A3'),
                ('b', 'conv-b', 'retry', False, 'PRIVATE-B'),
                ('closed', 'conv-a', 'retry', True, 'CLOSED'),
                ('kept', 'conv-a', 'keep', False, 'KEPT')):
            key = digest({'conversation': conversation, 'message_id': f'<{name}@example.invalid>'})
            self.holding._write(self.ledger.tasks, self.holding.ACTION + key, {
                'action': action, 'conversation': conversation, 'inbound_at': 0,
                'resolved': resolved, 'user_answers': [{'answers': {name: answer}}]})
        self.tick()
        row, = self.triages()
        self.assertEqual(self.entry_answers(row), [('conv-a', 'a3', ['A1', 'A2', 'A3'])])

    def test_held_release_reads_source_answers_behind_frozen_stub(self):
        self.add('a', incoming('a', 'conv-a'), user_answers=[{'answers': {'base': 'BASE'}}])
        self.tick()
        row, = self.triages()
        entry = self.entries(row)['a']
        self.assertTrue(entry['source_inputs']['offloaded'])
        self.finish(row, [ask(entry, 'q1')])
        # Answer before the asking action has been applied to its decision key.
        answered = self.answer_triage(row, {'q1': 'A1'})
        self.ledger.tasks.update(answered['id'], answered['revision'], 'held', {'reason': 'Synthetic hold'})
        self.add('a2', incoming('a2', 'conv-a', age=60), state='queued')
        self.tick(now=NOW + timedelta(minutes=1))
        current = self.ledger.tasks.get('a2')
        self.ledger.tasks.update('a2', current['revision'], 'held', current['data'])
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(self.entry_answers(self.triages()[-1]), [('conv-a', 'a2', ['A1', 'BASE'])])

    # X2. Same question id for two entries in one triage.
    def test_x2_same_qid_two_entries_one_triage(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)
        with self.assertRaises(GateError) as ctx:
            self.finish(t0, [ask(e['a'], 'q1'), ask(e['b'], 'q1')])

    # X3. Answer dict carries keys for questions asked of other entries (three entries).
    def test_x3_answers_for_other_entries(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.add('c', incoming('c', 'conv-c'), owner='contact-b')
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)
        self.finish(t0, [ask(e['a'], 'qa'), ask(e['b'], 'qb'), keep(e['c'])])
        self.tick()
        t1 = self.answer_triage(t0, {'qa': 'ANS-A', 'qb': 'ANS-B', 'qc': 'STRAY-C'})
        self.finish(t1, [restage(e['a']), restage(e['b']), restage(e['c'])])
        self.tick(now=NOW + timedelta(minutes=1))
        self.assertEqual(self.kid_map(), {'conv-a': ['ANS-A'], 'conv-b': ['ANS-B']})

    # X4. Two conversations each get a new inbound in the same sweep; carry-over must stay scoped.
    def test_x4_two_carryovers_same_sweep(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)
        self.finish(t0, [ask(e['a'], 'q1'), ask(e['b'], 'q2')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'ANS-A', 'q2': 'ANS-B'})
        self.finish(t1, [restage(e['a']), restage(e['b'])])
        # Both correspondents write again before application; both newer replies already held.
        self.add('a2', incoming('a2', 'conv-a', age=60))
        self.add('b2', incoming('b2', 'conv-b', age=60), owner='contact-b')
        self.tick(now=NOW + timedelta(minutes=1))
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        got = {x[1]: x[2] for x in self.entry_answers(t2)}
        self.assertEqual(got, {'a2': ['ANS-A'], 'b2': ['ANS-B']})
        self.finish(t2, [restage(x) for x in t2['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        self.assertEqual(self.kid_map(), {'conv-a': ['ANS-A'], 'conv-b': ['ANS-B']})

    # X4b. Same, but the newer replies are in flight at application, then held.
    def test_x4b_two_carryovers_inflight(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)
        self.finish(t0, [ask(e['a'], 'q1'), ask(e['b'], 'q2')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'ANS-A', 'q2': 'ANS-B'})
        self.finish(t1, [restage(e['a']), restage(e['b'])])
        self.add('a2', incoming('a2', 'conv-a', age=60), state='queued')
        self.add('b2', incoming('b2', 'conv-b', age=60), owner='contact-b', state='queued')
        self.tick(now=NOW + timedelta(minutes=1))
        for t in ('a2', 'b2'):
            s = self.ledger.tasks.get(t)
            self.ledger.tasks.update(t, s['revision'], 'held', s['data'])
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        got = {x[1]: x[2] for x in self.entry_answers(t2)}
        self.assertEqual(got, {'a2': ['ANS-A'], 'b2': ['ANS-B']})

    # X5a. Released answer re-enters a triage that asks a NEW question reusing the same id for the same entry.
    def test_x5a_released_answer_reused_id_same_entry(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        ea = self.entries(t0)['a']
        self.finish(t0, [ask(ea, 'q1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'A-FIRST'})
        self.finish(t1, [restage(ea)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic')):
            self.tick(now=NOW + timedelta(minutes=1))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        e = self.entries(t2)
        self.finish(t2, [ask(e['a'], 'q1', text='新问题？'), ask(e['b'], 'q2')])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        t3 = self.answer_triage(t2, {'q1': 'A-SECOND', 'q2': 'B-ONLY'})
        self.finish(t3, [restage(e['a']), restage(e['b'])])
        self.tick(now=NOW + timedelta(days=1, minutes=2))
        self.assertEqual(self.kid_map(), {'conv-a': ['A-FIRST', 'A-SECOND'], 'conv-b': ['B-ONLY']})

    # X5b. Released answer for A; next triage asks B a NEW question reusing A's old id, and asks A another.
    def test_x5b_released_answer_reused_id_other_entry(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        ea = self.entries(t0)['a']
        self.finish(t0, [ask(ea, 'q1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'A-FIRST'})
        self.finish(t1, [restage(ea)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic')):
            self.tick(now=NOW + timedelta(minutes=1))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        e = self.entries(t2)
        self.finish(t2, [ask(e['b'], 'q1'), ask(e['a'], 'q2')])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        t3 = self.answer_triage(t2, {'q1': 'B-SECRET', 'q2': 'A-SECOND'})
        # Round 3: A asked again, reusing q1 a third time; B restaged.
        self.finish(t3, [ask(e['a'], 'q1'), restage(e['b'])])
        self.tick(now=NOW + timedelta(days=1, minutes=2))
        t4 = self.answer_triage(t3, {'q1': 'A-THIRD'})
        self.finish(t4, [restage(e['a']), keep(e['b'])])
        self.tick(now=NOW + timedelta(days=1, minutes=3))
        self.assertEqual(self.kid_map(), {'conv-a': ['A-FIRST', 'A-SECOND', 'A-THIRD'], 'conv-b': ['B-SECRET']})

    # X6. An answered continuation that bounces past its revision limit: does A's answer survive?
    def test_x6_answer_continuation_bounced_exhausted(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        ea = self.entries(t0)['a']
        self.finish(t0, [ask(ea, 'q1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'A-ANSWER'})
        last = self.bounce_until_exhausted(t1)
        for day in (1, 2, 3, 4):
            c = self.tick(now=NOW + timedelta(days=day))
        later = [r for r in self.triages() if r['request']['inputs']['triage_day'] != t0['request']['inputs']['triage_day']]
        carried = [x for r in later for x in self.entry_answers(r)]
        self.assertTrue(any('A-ANSWER' in x[2] for x in carried), 'answered entry locked out after exhausted bounce')

    # X6b. Same for a first-round asking triage whose owner closed the question (control path).
    def test_x6b_answer_continuation_failed(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        ea = self.entries(t0)['a']
        self.finish(t0, [ask(ea, 'q1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'A-ANSWER'})
        cur = self.ledger.tasks.get(t1['id'])
        self.ledger.tasks.update(cur['id'], cur['revision'], 'failed', {**cur['data'], 'reason': 'Synthetic worker failure'})
        for day in (1, 2):
            self.tick(now=NOW + timedelta(days=day))
        later = [r for r in self.triages() if r['request']['inputs']['triage_day'] != t0['request']['inputs']['triage_day']]
        self.assertTrue(any('A-ANSWER' in x[2] for r in later for x in self.entry_answers(r)))

    # X7. Broken chain is recorded once and other held triages still release.
    def test_x7_broken_chain_recorded_once(self):
        answered = self.answered_batch()
        row = self.ledger.tasks.get(answered['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'reason': 'Synthetic worker hold'})
        errors = []
        with patch.object(automation, 'parent_gate', side_effect=GateError('synthetic broken')):
            for minute in range(3):
                self.ledger.connector_errors.clear()
                c = self.tick(now=NOW + timedelta(minutes=minute))
                errors.append((len(self.ledger.connector_errors), c['phase_incomplete']))
        self.assertEqual([e[0] for e in errors], [1, 0, 0])
        row = self.ledger.tasks.get(answered['id'])
        follow = automation.work(self.ledger.tasks, self.root, self.cfg)['follow_up']
        item = next(item for item in follow if item['id'] == row['id'])
        self.assertEqual(item['reason'], row['data']['triage_answer_release_error'])

    # X8. Owner answers an older message's question after a newer message in the same conversation was restaged.
    def test_x8_answer_arrives_after_newer_message_restaged(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        ea = self.entries(t0)['a']
        self.finish(t0, [ask(ea, 'q1')])
        self.tick()
        self.add('a2', incoming('a2', 'conv-a', age=60))
        self.tick(now=NOW + timedelta(days=1))
        # The conversation's question protects newer inbound from racing it.
        self.assertEqual(len(self.triages()), 1)
        self.assertEqual(self.kids(), [])
        t1 = self.answer_triage(t0, {'q1': 'A-LATE-ANSWER'})
        self.finish(t1, [restage(ea)])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        t2 = self.triages()[-1]
        self.assertEqual(self.entry_answers(t2), [('conv-a', 'a2', ['A-LATE-ANSWER'])])
        self.finish(t2, [restage(x) for x in t2['request']['inputs']['holding_entries']])
        self.tick(now=NOW + timedelta(days=1, minutes=2))
        self.assertEqual(self.kid_map(), {'conv-a': ['A-LATE-ANSWER']})
        for day in (2, 3, 4):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(len(self.kids()), 1)

    # X9. Carried answers survive a second answered round that is held while the conversation is busy.
    def test_x9_carried_answers_survive_held_release_then_new_inbound(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        ea = self.entries(t0)['a']
        self.finish(t0, [ask(ea, 'q1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'A1'})
        self.finish(t1, [restage(ea)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic')):
            self.tick(now=NOW + timedelta(minutes=1))
        self.add('a2', incoming('a2', 'conv-a', age=60))
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        e2 = t2['request']['inputs']['holding_entries'][0]
        self.finish(t2, [ask(e2, 'q2')])
        t3 = self.answer_triage(t2, {'q2': 'A2'})  # answered before the coordinator applies t2
        cur = self.ledger.tasks.get(t3['id'])
        self.ledger.tasks.update(cur['id'], cur['revision'], 'held', {'reason': 'Synthetic worker hold'})
        self.add('a3', incoming('a3', 'conv-a', age=50), state='queued')
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        s = self.ledger.tasks.get('a3')
        self.ledger.tasks.update('a3', s['revision'], 'held', s['data'])
        self.tick(now=NOW + timedelta(days=2))
        t4 = self.triages()[-1]
        self.assertEqual([x[2] for x in self.entry_answers(t4)], [['A1', 'A2']])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(Round7(name) for name in loader.getTestCaseNames(Round7) if name in Round7.__dict__)


if __name__ == '__main__':
    unittest.main()
