"""Offline held-reply probes; answer identities are local to the asking task and entry."""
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
            'instructions': 'Use the answers.', 'artifacts': entry['artifacts']}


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

    def test_r2_three_rounds_middle_deferral(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)['a']
        self.finish(t0, [ask(e, 'q-1')])
        self.tick()
        self.assertEqual(self.holding._read(self.ledger.tasks, self.holding.ACTION + e['entry_id'])['question_id'], 'q-1')
        t1 = self.answer_triage(t0, {'q-1': 'Answer 1', 'other': 'leak-1'})
        self.finish(t1, [ask(e, 'q-2')])
        saved = self.corrupt('a')
        self.tick(now=NOW + timedelta(minutes=1))
        self.assertNotIn('triage_applied', self.ledger.tasks.get(t1['id'])['data'])
        self.assertEqual(self.ledger.tasks.get(t1['id'])['state'], 'awaiting-user')
        t2 = self.answer_triage(t1, {'q-2': 'Answer 2', 'other2': 'leak-2'})
        self.heal('a', saved)
        self.finish(t2, [ask(e, 'q-3')])
        self.tick(now=NOW + timedelta(minutes=2))
        t3 = self.answer_triage(t2, {'q-3': 'Answer 3'})
        self.finish(t3, [restage(e)])
        self.tick(now=NOW + timedelta(minutes=3))
        kid, = self.kids()
        self.assertEqual(self.answers_of(kid), [('q-1', 'Answer 1'), ('q-2', 'Answer 2'), ('q-3', 'Answer 3')])
        automation.parent_gate(kid['request'], self.ledger.tasks)
        for day in (1, 2):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(len(self.kids()), 1)
        self.assertEqual(len(self.triages()), 4)

    def test_r3_held_item_returns_and_is_answered_again(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)['a']
        self.finish(t0, [ask(e, 'q-1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q-1': 'Answer 1'})
        self.finish(t1, [restage(e)])

        def fail_a(message_id, *a, **k):
            raise ValueError('synthetic permanent')
        with patch('managed.thread_staging.build_inbound_request', side_effect=fail_a):
            self.tick(now=NOW + timedelta(minutes=1))
        self.assertEqual(self.ledger.tasks.get(t1['id'])['state'], 'held')
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        e2 = self.entries(t2)['a']
        self.finish(t2, [ask(e2, 'q-2')])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        self.tick(now=NOW + timedelta(days=2))
        self.assertEqual(len(self.triages()), 3)
        t3 = self.answer_triage(t2, {'q-2': 'Answer 2'})
        self.finish(t3, [restage(e2)])
        self.tick(now=NOW + timedelta(days=2, minutes=1))
        kid, = self.kids()
        self.assertEqual(self.answers_of(kid), [('q-1', 'Answer 1'), ('q-2', 'Answer 2')])
        automation.parent_gate(kid['request'], self.ledger.tasks)

    def test_r4_refusal_between_rounds(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)['a']
        self.finish(t0, [ask(e, 'q-1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q-1': 'Answer 1'})
        self.write('refusals', {'refusals': [{'id': 'refusal', 'active': True,
            'emails': ['author@example.invalid'], 'name': 'Professor Synthetic',
            'scope': 'all', 'source': 'synthetic'}]})
        self.finish(t1, [restage(e)])
        self.tick(now=NOW + timedelta(minutes=1))
        self.assertEqual(self.kids(), [])
        for day in (1, 2):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(len(self.triages()), 2)

    def test_r4b_refusal_while_awaiting_user(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)['a']
        self.finish(t0, [ask(e, 'q-1')])
        self.write('refusals', {'refusals': [{'id': 'refusal', 'active': True,
            'emails': ['author@example.invalid'], 'name': 'Professor Synthetic',
            'scope': 'all', 'source': 'synthetic'}]})
        self.tick()
        row = self.ledger.tasks.get(t0['id'])
        self.assertEqual(row['state'], 'awaiting-user')
        self.assertEqual(self.kids(), [])
        self.assertEqual(sum(q[2] for q in self.ledger.tasks.owner_questions()), 1)

    def test_r5_disabled_mid_chain(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)
        self.finish(t0, [ask(e['a'], 'q-a'), ask(e['b'], 'q-b')])
        self.tick()
        self.cfg['triage']['enabled'] = False
        self.tick(now=NOW + timedelta(minutes=1))
        t1 = self.answer_triage(t0, {'q-a': 'Answer A', 'q-b': 'Answer B'})
        self.finish(t1, [restage(e['a']), restage(e['b'])])
        for day in (1, 2, 3):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(self.kids(), [])
        self.cfg['triage']['enabled'] = True
        self.tick(now=NOW + timedelta(days=3, minutes=1))
        self.assertEqual(sorted((k['request']['inputs']['thread_id'], tuple(self.answers_of(k))) for k in self.kids()),
                         [('conv-a', (('q-a', 'Answer A'),)), ('conv-b', (('q-b', 'Answer B'),))])
        for day in (4, 5):
            self.tick(now=NOW + timedelta(days=day))
        self.assertEqual(len(self.triages()), 2)
        self.assertEqual(len(self.kids()), 2)

    def test_r6a_reused_question_id_in_chain(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)
        self.finish(t0, [ask(e['a'], 'q1'), ask(e['b'], 'q2')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'PRIVATE-ANSWER-ABOUT-A', 'q2': 'PRIVATE-ANSWER-ABOUT-B'})
        self.finish(t1, [ask(e['a'], 'q2'), restage(e['b'])])
        self.tick(now=NOW + timedelta(minutes=1))
        t2 = self.answer_triage(t1, {'q2': 'SECOND-ANSWER-ABOUT-A'})
        self.finish(t2, [restage(e['a']), restage(e['b'])])
        self.tick(now=NOW + timedelta(minutes=2))
        kids = {k['request']['inputs']['thread_id']: self.answers_of(k) for k in self.kids()}
        self.assertEqual(kids, {
            'conv-a': [('q1', 'PRIVATE-ANSWER-ABOUT-A'), ('q2', 'SECOND-ANSWER-ABOUT-A')],
            'conv-b': [('q2', 'PRIVATE-ANSWER-ABOUT-B')]})

    def test_r6b_retry_question_ids_cross_chain(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        ea = self.entries(t0)['a']
        self.finish(t0, [ask(ea, 'q1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q1': 'PRIVATE-ANSWER-ABOUT-A'})
        self.finish(t1, [restage(ea)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic')):
            self.tick(now=NOW + timedelta(minutes=1))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        e = self.entries(t2)
        self.finish(t2, [ask(e['a'], 'q9'), ask(e['b'], 'q1')])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        t3 = self.answer_triage(t2, {'q9': 'SECOND-ANSWER-ABOUT-A', 'q1': 'PRIVATE-ANSWER-ABOUT-B'})
        self.finish(t3, [restage(e['a']), restage(e['b'])])
        self.tick(now=NOW + timedelta(days=1, minutes=2))
        kids = {k['request']['inputs']['thread_id']: self.answers_of(k) for k in self.kids()}
        self.assertNotIn(('q1', 'PRIVATE-ANSWER-ABOUT-B'), kids['conv-a'])
        self.assertNotIn(('q1', 'PRIVATE-ANSWER-ABOUT-A'), kids['conv-b'])
        self.assertEqual(kids['conv-a'], [('q1', 'PRIVATE-ANSWER-ABOUT-A'), ('q9', 'SECOND-ANSWER-ABOUT-A')])
        self.assertEqual(kids['conv-b'], [('q1', 'PRIVATE-ANSWER-ABOUT-B')])

    def test_r6c_same_question_id_in_independent_tasks_in_one_round(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        batch, = self.triages()
        self.ledger.tasks.update(batch['id'], batch['revision'], 'held', {'reason': 'Synthetic split batch'})
        asking = []
        for name, entry in self.entries(batch).items():
            request = copy.deepcopy(batch['request'])
            request['id'] = 'synthetic-triage-' + name
            request['inputs']['holding_entries'] = [entry]
            row = self.ledger.tasks.add(request)
            self.finish(row, [ask(entry, 'reused')])
            asking.append(row)
        self.tick()
        for name, row in zip(('a', 'b'), asking):
            # Exercise both supported owner-answer envelope representations.
            values = {'reused': 'Answer A'} if name == 'a' else [{'id': 'reused', 'answer': 'Answer B'}]
            answered = self.answer_triage(row, values)
            entry, = answered['request']['inputs']['holding_entries']
            self.finish(answered, [restage(entry)])
        self.tick()
        self.assertEqual({c['request']['inputs']['thread_id']: self.answers_of(c) for c in self.kids()}, {
            'conv-a': [('reused', 'Answer A')], 'conv-b': [('reused', 'Answer B')]})

    def test_r6d_reused_question_id_is_scoped_when_released_after_hold(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        first, = self.triages()
        entries = self.entries(first)
        self.finish(first, [ask(entries['a'], 'q1'), ask(entries['b'], 'q2')])
        self.tick()
        second = self.answer_triage(first, {'q1': 'Answer A', 'q2': 'Answer B'})
        self.finish(second, [ask(entries['a'], 'q2'), restage(entries['b'])])
        self.tick()
        third = self.answer_triage(second, {'q2': 'Second answer A'})
        third = self.ledger.tasks.get(third['id'])
        self.ledger.tasks.update(third['id'], third['revision'], 'held', {'reason': 'Synthetic worker hold'})
        self.tick(now=NOW + timedelta(days=1))
        retry = self.triages()[-1]
        entry, = retry['request']['inputs']['holding_entries']
        self.assertEqual(entry['conversation'], 'conv-a')
        self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [
            {'answers': {'q1': 'Answer A'}}, {'answers': {'q2': 'Second answer A'}}])
        self.finish(retry, [restage(entry)])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        self.assertEqual({c['request']['inputs']['thread_id']: self.answers_of(c) for c in self.kids()}, {
            'conv-a': [('q1', 'Answer A'), ('q2', 'Second answer A')], 'conv-b': [('q2', 'Answer B')]})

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

    def test_r8_visible_count_matches_owner_questions(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)
        self.finish(t0, [ask(e['a'], 'q-a'), restage(e['b'])])
        saved = self.corrupt('a')
        c = self.tick()
        oq = sum((q[2] for q in self.ledger.tasks.owner_questions()))
        self.heal('a', saved)
        c = self.tick(now=NOW + timedelta(minutes=1))
        oq = sum((q[2] for q in self.ledger.tasks.owner_questions()))
        self.assertEqual(c['owner_visible_escalations'], oq)

    def test_r9_answered_item_skipped_on_source_change_is_locked_out(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)['a']
        self.finish(t0, [ask(e, 'q-1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q-1': 'Answer 1'})
        self.finish(t1, [restage(e)])
        src = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', src['revision'], 'held', {
            **src['data'], 'result': {**src['data']['result'], 'report': 'Synthetic second hold'}})
        self.tick(now=NOW + timedelta(minutes=1))
        for day in (1, 2, 3):
            self.tick(now=NOW + timedelta(days=day))
        self.assertGreater(len(self.triages()), 2, 'answered stalled conversation never returns to judgment')
        retry = self.triages()[-1]
        entry, = retry['request']['inputs']['holding_entries']
        self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [{'answers': {'q-1': 'Answer 1'}}])
        self.finish(retry, [restage(entry)])
        self.tick(now=NOW + timedelta(days=3, minutes=1))
        child, = self.kids()
        self.assertEqual(self.answers_of(child), [('q-1', 'Answer 1')])
        automation.parent_gate(child['request'], self.ledger.tasks)

    def test_r10_new_message_after_answer_drops_answers(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        t0, = self.triages()
        e = self.entries(t0)['a']
        self.finish(t0, [ask(e, 'q-1')])
        self.tick()
        t1 = self.answer_triage(t0, {'q-1': 'Answer 1'})
        self.finish(t1, [restage(e)])
        newer = incoming('a2', 'conv-a', age=60)
        self.add('a2', newer, state='queued')
        self.tick(now=NOW + timedelta(minutes=1))
        src = self.ledger.tasks.get('a2')
        self.ledger.tasks.update('a2', src['revision'], 'held', src['data'])
        self.tick(now=NOW + timedelta(days=1))
        t2 = self.triages()[-1]
        entry = t2['request']['inputs']['holding_entries'][0]
        self.assertNotEqual(t2['id'], t1['id'])
        self.assertNotEqual(entry['entry_id'], e['entry_id'])
        self.assertEqual(entry['task_id'], 'a2')
        self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [{'answers': {'q-1': 'Answer 1'}}])
        self.finish(t2, [restage(entry)])
        self.tick(now=NOW + timedelta(days=1, minutes=1))
        child, = self.kids()
        self.assertEqual(self.answers_of(child), [('q-1', 'Answer 1')])
        automation.parent_gate(child['request'], self.ledger.tasks)

    def test_r9b_inflight_source_retries_with_its_answer_when_held_again(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        first, = self.triages()
        entry = self.entries(first)['a']
        self.finish(first, [ask(entry, 'q1')])
        self.tick()
        answered = self.answer_triage(first, {'q1': 'Answer A'})
        self.finish(answered, [restage(entry)])
        source = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', source['revision'], 'queued', source['data'])
        self.tick()
        status = self.ledger.tasks.get(answered['id'])['data']['triage_items'][entry['entry_id']]
        self.assertEqual(status['state'], 'skipped')
        source = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', source['revision'], 'held', source['data'])
        self.tick(now=NOW + timedelta(days=1))
        retry = self.triages()[-1]
        self.assertNotEqual(retry['id'], answered['id'])
        entry, = retry['request']['inputs']['holding_entries']
        self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [{'answers': {'q1': 'Answer A'}}])

    def test_r10b_new_entry_gets_released_answers_in_the_same_sweep(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        first, = self.triages()
        entry = self.entries(first)['a']
        self.finish(first, [ask(entry, 'q1')])
        self.tick()
        answered = self.answer_triage(first, {'q1': 'Answer A'})
        self.finish(answered, [restage(entry)])
        self.add('a2', incoming('a2', 'conv-a', age=60))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick(now=NOW + timedelta(days=1))
        retry = self.triages()[-1]
        entries = self.entries(retry)
        self.assertEqual(self.evidence(entries['a2']['source_inputs'])['user_answers'], [{'answers': {'q1': 'Answer A'}}])
        self.assertEqual(self.evidence(entries['b']['source_inputs'])['user_answers'], [])

    def test_held_answer_chain_transient_read_failure_retries_original_handle(self):
        answered = self.answered_batch()
        row = self.ledger.tasks.get(answered['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'reason': 'Synthetic worker hold'})
        with patch.object(automation, 'parent_gate', side_effect=sqlite3.OperationalError('synthetic lock')):
            self.tick()
        row = self.ledger.tasks.get(answered['id'])
        self.assertNotIn('triage_answer_release_error', row['data'])
        self.assertNotIn('triage_answers_released', row['data'])
        self.tick(now=NOW + timedelta(days=1))
        self.assertTrue(self.ledger.tasks.get(answered['id'])['data']['triage_answers_released'])
        self.assertNotEqual(self.triages()[-1]['id'], answered['id'])

    def test_held_deferred_question_keeps_source_answers_while_conversation_is_busy(self):
        source_answers = [{'answers': {'earlier': 'Earlier answer A'}}]
        self.add('a', incoming('a', 'conv-a'), user_answers=source_answers)
        self.tick()
        first, = self.triages()
        entry = self.entries(first)['a']
        self.finish(first, [ask(entry, 'q1')])
        # The owner answers before the coordinator records this ask_owner item.
        answered = self.answer_triage(first, {'q1': 'Answer A'})
        self.ledger.tasks.update(answered['id'], answered['revision'], 'held', {'reason': 'Synthetic worker hold'})
        self.add('a2', incoming('a2', 'conv-a', age=60), state='queued')
        self.tick()
        source = self.ledger.tasks.get('a2')
        self.ledger.tasks.update('a2', source['revision'], 'held', source['data'])
        self.tick(now=NOW + timedelta(days=1))
        retry = self.triages()[-1]
        entry, = retry['request']['inputs']['holding_entries']
        self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [
            *source_answers, {'answers': {'q1': 'Answer A'}}])


def load_tests(loader, tests, pattern):
    # Reuse the holding fixture without rerunning its inherited regression suite.
    return unittest.TestSuite(EscalationTests(name) for name in loader.getTestCaseNames(EscalationTests)
                              if name in EscalationTests.__dict__)
