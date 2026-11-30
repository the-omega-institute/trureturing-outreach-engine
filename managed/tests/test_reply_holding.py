"""Offline regressions for the daily holding-pool judgment pass; synthetic mail only."""
import copy
from contextlib import ExitStack
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from fixture_config import test_config, use_example_config
from managed import automation, control, lanes, mailbox
from managed.owner_todo import owner_todo
from managed.queue import canonical, digest
from test_tasks import Releases, use_fixture_workflow_revisions


NOW = datetime(2026, 11, 20, 2, tzinfo=timezone.utc)


def addr(value):
    return {'emailAddress': {'address': value}}


def incoming(identity='in', conversation='conversation', age=72, sender='author@example.invalid'):
    return {'id': 'remote-' + identity, 'internetMessageId': '<' + identity + '@example.invalid>',
            'conversationId': conversation, 'from': addr(sender),
            'toRecipients': [addr('owner@example.invalid')], 'ccRecipients': [],
            'receivedDateTime': (NOW - timedelta(hours=age)).isoformat(),
            'subject': 'Synthetic question', 'body': {'contentType': 'text', 'content': 'Please check the lemma.'}}


class HoldingReleases(Releases):
    def preserve_task(self, path, tag):
        self.upload(path)


class HoldingTests(unittest.TestCase):
    def setUp(self):
        self.holding = importlib.import_module('managed.reply_holding')
        use_fixture_workflow_revisions(self)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'tables').mkdir()
        self.write('contacts', {'contacts': [
            {'id': 'contact-a', 'name': 'Professor Synthetic', 'email': 'author@example.invalid',
             'hub': {'events': [{'kind': 'sent', 'at': '2026-10-01T00:00:00Z'}]}},
            {'id': 'contact-b', 'name': 'Dr. Example', 'email': 'other@example.invalid'}]})
        for name, value in [('refusals', {'refusals': []}), ('threads', {'lines': []}),
                            ('decisions', {}), ('submissions', {'papers': []}),
                            ('results', {'results': []}), ('positive', {'entries': []})]:
            self.write(name, value)
        self.remote = HoldingReleases()
        (self.root / 'ledger').mkdir()
        self.ledger = control.Ledger(self.remote, self.root / 'ledger')
        self.addCleanup(self.ledger.tasks.close)
        self.ledger.tasks.clock = lambda: NOW.timestamp()
        self.cfg = test_config()
        self.cfg['triage'] = {'enabled': True, 'hour_utc': 1, 'max_items': 15}
        self.message = incoming()

    def write(self, name, value):
        (self.root / 'tables' / (name + '.json')).write_text(json.dumps(value))

    def observe(self, messages, **kwargs):
        """Persist the metadata intake owns, then observe Sent watermarks only."""
        tasks = self.ledger.tasks
        mailbox_state = self.holding._read(tasks, 'mailbox', {'unmapped': [], 'no_task': {}})
        known = {m['internetMessageId']: m for m in mailbox_state['unmapped']}
        for message in messages:
            if message.get('isDraft'):
                self.holding._write(tasks, 'owner-draft-observations', {'synthetic-draft': {
                    'draft_conversation': message['conversationId'], 'draft_status': 'present',
                    'has_placeholder': True}})
            elif mailbox.address(message.get('from', {})) != 'owner@example.invalid':
                known[message['internetMessageId']] = {k: v for k, v in message.items() if k != 'body'}
        mailbox_state['unmapped'] = list(known.values())
        self.holding._write(tasks, 'mailbox', mailbox_state)
        self.holding.observe(self.ledger, messages, self.cfg, now=NOW, **kwargs)

    def add(self, identity='held-reply', message=None, state='held', outcome='hold', reason='Missing source file', owner='contact-a', **inputs):
        message = message or self.message
        request = {'schema_version': 1, 'id': identity, 'kind': 'reply', 'owner': owner,
                   'source_revision': 'b' * 40, 'workflow_hash': control.workflow('reply'),
                   'inputs': {'thread_id': message['conversationId'],
                              'latest_inbound_message_id': message['internetMessageId'],
                              'thread': [copy.deepcopy(message)], 'owner_ids': ['contact-a'], **inputs}}
        row = self.ledger.tasks.add(request)
        artifact = {'release_tag': 'outreach-task-' + identity, 'name': 'checkpoint.txt',
                    'sha256': 'c' * 64, 'bytes': 10, 'role': 'checkpoint'}
        result = {'schema_version': 1, 'task_id': identity, 'outcome': outcome,
                  'report': reason, 'packet': None, 'artifacts': [artifact],
                  'routing': {'mail': 'none', 'questions': [], 'independent_submission': None}}
        return self.ledger.tasks.update(identity, row['revision'], state, {'result': result, 'reason': reason})

    def tick(self, now=NOW):
        return self.holding.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40, now=now)

    def evidence(self, value):
        if not isinstance(value, dict) or not value.get('offloaded'):
            return value
        raw = self.remote.assets[value['asset']]
        import hashlib
        self.assertEqual(len(raw), value['bytes'])
        self.assertEqual(hashlib.sha256(raw).hexdigest(), value['sha256'])
        return json.loads(raw)['fields'][value['field']]

    def triages(self):
        return [r for r in self.ledger.tasks.all() if r['request']['inputs'].get('kind_tag') == 'triage']

    def finish(self, row, actions, passed=True):
        questions = [a['question'] for a in actions if a['action'] == 'ask_owner']
        result = {'schema_version': 1, 'task_id': row['id'],
                  'outcome': 'needs-decision' if questions else 'completed',
                  'report': 'Checked each synthetic conversation.', 'artifacts': [], 'packet': None,
                  'triage_actions': actions,
                  'routing': {'mail': 'none', 'questions': questions, 'independent_submission': None}}
        if questions:
            result['owner_brief'] = {'summary_zh': '需要确认下一步。', 'decisions_zh': ['请确认。'], 'cautions_zh': []}
        control.validate_result(result, row)
        data = {'result': result}
        if passed:
            data['review'] = {'verdict': 'PASS', 'binding': {
                'task_id': row['id'], 'workflow_hash': row['request']['workflow_hash'], 'result_hash': digest(result)}}
        return self.ledger.tasks.update(row['id'], row['revision'],
                                        'awaiting-user' if questions and passed else 'approved' if passed else 'awaiting-review', data)

    def action(self, row, action='restage'):
        entry = row['request']['inputs']['holding_entries'][0]
        value = {'entry_id': entry['entry_id'], 'action': action}
        if action == 'restage':
            value.update(instructions='Finish the checked lemma and answer the actual question.', artifacts=entry['artifacts'])
        elif action == 'keep':
            value['reason'] = 'A decline needs no reply.'
        else:
            value.update(question={'id': 'access-choice', 'question': '是否提供所需权限？',
                                    'source_quote': 'Please check the lemma.', 'evidence_ref': self.message['internetMessageId']},
                         brief='需要所有者决定访问权限。')
        return value

    def test_agent_hold_is_pooled_and_daily_task_preserves_context(self):
        old = self.add()
        counts = self.tick()
        triage, = self.triages()
        self.assertEqual(counts['stalled_conversations'], 1)
        self.assertEqual(counts['triage_tasks_staged'], 1)
        self.assertEqual(lanes.lane(triage, self.cfg), 'reply')
        entry, = triage['request']['inputs']['holding_entries']
        self.assertEqual(entry['task_id'], old['id'])
        self.assertEqual(entry['artifacts'], old['data']['result']['artifacts'])
        self.assertEqual(self.evidence(entry['previous_result']), old['data']['result'])
        self.assertEqual(entry['age_hours'], 72)
        self.assertIn('never promise unfinished work', triage['request']['inputs']['instructions'].lower())
        self.tick()
        self.assertEqual(len(self.triages()), 1)

    def test_reviewed_restage_once_reuses_artifacts_and_instruction(self):
        old = self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)], passed=False)
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 2)
        self.finish(self.ledger.tasks.get(triage['id']), [self.action(triage)])
        self.tick()
        continuation = self.ledger.tasks.all()[-1]
        self.assertEqual(continuation['kind'], 'reply')
        inputs = continuation['request']['inputs']
        self.assertEqual(self.evidence(inputs['previous_result']), old['data']['result'])
        self.assertEqual(inputs['checkpoint_artifacts'], old['data']['result']['artifacts'])
        self.assertIn('waited 3', inputs['instructions'])
        self.assertIn('missing file', inputs['instructions'])
        self.tick(now=NOW + timedelta(days=2))
        self.assertEqual(len(self.ledger.tasks.all()), 3)

    def test_application_reuses_inventory_without_decoding_all_tasks(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        with patch.object(self.ledger.tasks, 'all', side_effect=AssertionError('Second ledger scan')):
            self.tick()
        self.assertEqual(self.ledger.tasks.all()[-1]['kind'], 'reply')

    def test_restage_held_again_has_one_owner_entry_and_no_third_stage(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        child = self.ledger.tasks.all()[-1]
        self.ledger.tasks.update(child['id'], child['revision'], 'held', {
            'result': {**child['data'].get('result', {}), 'outcome': 'hold', 'report': 'Account access requires a person'},
            'reason': 'Account access requires a person', 'thread_inputs': {'thread': [self.message]}})
        self.tick(now=NOW + timedelta(days=2))
        self.tick(now=NOW + timedelta(days=3))
        items = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]['task_id'], child['id'])
        self.assertGreaterEqual(items[0]['age_hours'], 72)
        view = owner_todo({'holding_escalations': items}, self.root, now=NOW)
        self.assertIn('Account access', view['operator_check']['rows'][0]['content'])
        self.assertEqual(len(self.ledger.tasks.all()), 3)

    def test_keep_suppresses_until_a_new_message(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage, 'keep')])
        self.tick()
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 1)
        newer = incoming('newer', age=50)
        self.observe([newer])
        self.tick(now=NOW + timedelta(days=2))
        self.assertEqual(len(self.triages()), 2)

    def test_ask_owner_uses_the_existing_reviewed_question_surface(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage, 'ask_owner')])
        self.tick()
        self.assertEqual(len(self.ledger.tasks.owner_questions()), 1)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 1)
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 1)

    def test_pool_membership_and_suppressions(self):
        cases = [('held', 'hold', 72, True), ('held', 'completed', 72, True),
                 ('failed', 'hold', 72, True), ('no-reply', 'no-reply', 72, False),
                 ('held', 'hold', 47, False), ('queued', 'hold', 72, False)]
        for index, (state, outcome, age, expected) in enumerate(cases):
            with self.subTest(state=state, outcome=outcome, age=age):
                message = incoming('case-' + str(index), 'case-' + str(index), age)
                self.add('task-' + str(index), message, state, outcome)
        self.tick()
        self.assertEqual(self.holding.counts(self.ledger.tasks)['stalled_conversations'], 3)

    def test_new_message_after_no_reply_is_pooled_but_sent_answer_is_not(self):
        self.add(state='no-reply', outcome='no-reply', message=incoming('old', age=120))
        self.observe([self.message])
        self.tick()
        self.assertEqual(len(self.triages()), 1)
        sent = {**incoming('sent', age=24), 'from': addr('owner@example.invalid'),
                'sentDateTime': (NOW - timedelta(hours=24)).isoformat()}
        self.observe([sent])
        self.tick()
        self.assertEqual(self.holding.counts(self.ledger.tasks)['stalled_conversations'], 0)

    def test_inflight_unhydrated_message_reference_suppresses(self):
        self.add()
        from managed.thread_staging import build_inbound_request
        value = build_inbound_request(self.message['internetMessageId'], 'contact-a', 'Read the inbound', self.root, 'b'*40)
        self.ledger.tasks.add(value)
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_no_task_current_inbound_does_not_reopen_held_task(self):
        self.add()
        self.holding._write(self.ledger.tasks, 'mailbox', {'unmapped': [], 'no_task': {'synthetic': {
            'internetMessageId': self.message['internetMessageId'], 'reason': 'answered by a later Sent Items message in this conversation'}}})
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_inflight_in_same_conversation_suppresses(self):
        self.add()
        for state in ('queued', 'provisioning', 'running', 'revising', 'bounced', 'awaiting-review',
                      'awaiting-mailbox', 'owner-draft', 'awaiting-user'):
            other = self.add('live', state=state) if state == 'queued' else self.ledger.tasks.get('live')
            self.ledger.tasks.update(other['id'], other['revision'], state, other['data'])
            self.tick()
            self.assertEqual(len(self.triages()), 0, state)

    def test_refusals_and_paused_holds_are_pooled_for_judgment(self):
        self.add(reason='Current conversation has an active table-3 refusal')
        self.write('refusals', {'refusals': [{'id': 'refusal', 'active': True,
                    'emails': ['author@example.invalid'], 'name': 'Professor Synthetic', 'scope': 'contact'}]})
        self.tick()
        triage, = self.triages()
        self.assertIn('refusal', triage['request']['inputs']['holding_entries'][0]['gate'].lower())
        self.finish(triage, [self.action(triage)])
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 2)

    def test_owner_controlled_participant_and_placeholder_never_pooled(self):
        self.message['ccRecipients'] = [addr('other@example.invalid')]
        self.add()
        self.write('decisions', {'owner_controlled_threads': ['Dr. Example']})
        self.tick()
        self.assertEqual(len(self.triages()), 0)
        self.write('decisions', {})
        row = self.ledger.tasks.get('held-reply')
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'has_placeholder': True})
        self.tick()
        self.assertEqual(len(self.triages()), 0)

    def test_uncovered_safety_net_uses_observed_listing_and_runs_once_after_review(self):
        self.observe([incoming(age=13)])
        self.tick()
        triage, = self.triages()
        self.assertIsNone(triage['request']['inputs']['holding_entries'][0]['task_id'])
        self.finish(triage, [self.action(triage)])
        self.tick()
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.ledger.tasks.all()), 2)

    def test_uncovered_gated_covered_automated_and_too_young_are_not_pooled(self):
        self.add(state='no-reply', outcome='no-reply')
        gated = incoming('gated', 'gated', sender='other@example.invalid')
        self.write('decisions', {'owner_controlled_threads': ['Dr. Example']})
        self.observe([gated, self.message, incoming('auto', 'auto', sender='no-reply@example.invalid'),
                                          incoming('young', 'young', age=11), incoming('old', 'old', age=22*24)])
        self.tick()
        self.assertEqual(len(self.triages()), 0)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['uncovered_gated_messages'], 0)

    def test_daily_hour_empty_skip_and_oldest_first_bounded_input(self):
        self.tick()
        self.assertEqual(self.triages(), [])
        self.cfg['triage']['max_items'] = 2
        for index in range(4):
            self.add('task-' + str(index), incoming(str(index), str(index), age=72+24*index))
        self.tick(now=NOW.replace(hour=0))
        self.assertEqual(self.triages(), [])
        self.tick()
        triage, = self.triages()
        self.assertEqual([e['age_hours'] for e in triage['request']['inputs']['holding_entries']], [144, 120])
        self.finish(triage, [{**self.action(triage, 'keep')},
                    {'entry_id': triage['request']['inputs']['holding_entries'][1]['entry_id'], 'action': 'keep', 'reason': 'Decline'}])
        self.tick()
        self.assertEqual(len(self.triages()), 1)
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 2)

    def test_counts_only_in_public_summary_and_status(self):
        self.add()
        self.tick()
        with patch('managed.control.ROOT', self.root):
            summary = control.status_summary(self.ledger.tasks, self.cfg)
        counts = summary['reply_holding']
        self.assertEqual(counts['stalled_conversations'], 1)
        self.assertIn('escalations_staged', counts)
        self.assertIn('owner_visible_escalations', counts)
        self.assertTrue(all(type(value) is int for value in counts.values()))
        self.assertNotIn('example.invalid', json.dumps(counts))
        self.assertNotIn('Missing source file', json.dumps(counts))

    def test_no_reply_result_held_on_a_gate_does_not_reopen_same_message(self):
        self.add(outcome='no-reply')
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_sent_and_inbound_from_mailbox_history_supply_detection(self):
        row = self.add(thread=[])
        history = {'messages': [{'id': 'remote-in', 'internetMessageId': self.message['internetMessageId'],
                   'conversationId': 'conversation', 'date': self.message['receivedDateTime'], 'direction': 'incoming',
                   'participants': ['author@example.invalid', 'owner@example.invalid'], 'recipients': ['owner@example.invalid']}],
                   'latest_sent': {}, 'drafts': [], 'drafts_complete': True}
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'mailbox_history': history})
        self.tick()
        self.assertEqual(len(self.triages()), 1)

    def test_placeholder_in_existing_draft_observation_excludes_whole_conversation(self):
        other = self.add('draft', state='owner-draft')
        self.ledger.tasks.update(other['id'], other['revision'], 'owner-discarded', other['data'])
        self.add()
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (
            'owner-draft-observations', json.dumps({'draft': {'draft_conversation': 'conversation',
                'draft_status': 'present', 'has_placeholder': True}})))
        self.tick()
        self.assertEqual(self.triages(), [])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['pool_entries'], 0)

    def test_pending_recovery_is_not_a_terminal_failure(self):
        row = self.add(state='failed')
        self.ledger.tasks.update(row['id'], row['revision'], 'failed', {
            **row['data'], 'recovery': {'status': 'retry-scheduled', 'next_at': NOW.timestamp() + 3600}})
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_unbracketed_message_id_is_covered(self):
        message = {**self.message, 'internetMessageId': 'in@example.invalid'}
        self.add(message=message, state='no-reply', outcome='no-reply')
        self.observe([self.message])
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_newer_inbound_arriving_before_pass_invalidates_old_action(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.observe([incoming('newer', age=1)])
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 2)

    def test_changed_result_or_review_binding_cannot_apply_actions(self):
        self.add()
        self.tick()
        triage, = self.triages()
        reviewed = self.finish(triage, [self.action(triage)])
        data = copy.deepcopy(reviewed['data'])
        data['result']['triage_actions'][0]['instructions'] = 'Tampered instructions'
        self.ledger.tasks.update(triage['id'], reviewed['revision'], 'approved', data)
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 2)

    def test_invalid_duplicate_actions_and_fabricated_artifacts_are_rejected(self):
        self.add()
        self.tick()
        triage, = self.triages()
        action = self.action(triage)
        with self.assertRaisesRegex(ValueError, 'exactly one'):
            self.finish(triage, [action, action])
        action['artifacts'] = [{**action['artifacts'][0], 'sha256': 'e' * 64}]
        with self.assertRaisesRegex(ValueError, 'exact preserved'):
            self.finish(triage, [action])

    def test_snapshot_write_loss_replays_stable_continuation(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        with patch.object(self.ledger, 'save', side_effect=TimeoutError('Synthetic snapshot loss')):
            with self.assertRaises(TimeoutError):
                self.tick()
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 3)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['escalations_staged'], 1)

    def test_one_pass_keeps_old_held_evidence_beyond_lookback(self):
        for index in range(3):
            self.add('old-' + str(index), incoming(str(index), str(index), age=30*24+index))
        self.tick()
        self.assertEqual(self.holding.counts(self.ledger.tasks)['stalled_conversations'], 3)

    def test_owner_route_context_survives_restage(self):
        row = self.add(user_decision_ever=True, user_answers=[{'answer': 'Synthetic owner choice'}])
        result = {**row['data']['result'], 'routing': {'mail': 'owner', 'questions': [], 'independent_submission': None}}
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'result': result})
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        inputs = self.ledger.tasks.all()[-1]['request']['inputs']
        self.assertTrue(inputs['user_decision_ever'])
        self.assertEqual(inputs['user_answers'], [{'answer': 'Synthetic owner choice'}])

    def test_ask_owner_answer_can_be_reviewed_into_a_restage(self):
        self.add()
        self.tick()
        triage, = self.triages()
        reviewed = self.finish(triage, [self.action(triage, 'ask_owner')])
        self.tick()
        current = self.ledger.tasks.get(reviewed['id'])
        answer = {'answers': [{'id': 'access-choice', 'answer': 'Use the existing verified input'}]}
        self.ledger.tasks.update(current['id'], current['revision'], 'decision-recorded', {
            **current['data'], 'user_decision': answer})
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
        child = self.ledger.tasks.all()[-1]
        self.finish(child, [self.action(child)])
        self.tick()
        self.assertEqual(self.ledger.tasks.all()[-1]['kind'], 'reply')

    def test_pause_or_disabled_triage_does_not_apply_or_schedule(self):
        self.add()
        self.cfg['paused'] = True
        self.tick()
        self.assertEqual(self.triages(), [])
        self.cfg['paused'] = False
        self.cfg['triage']['enabled'] = False
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_owner_control_flags_apply_without_a_decisions_file(self):
        (self.root / 'tables/decisions.json').unlink()
        self.write('contacts', {'contacts': [{'id': 'contact-a', 'name': 'Professor Synthetic',
                    'email': 'author@example.invalid', 'hub': {'owner_controlled': True}}]})
        self.add()
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_repeat_hold_follows_the_original_continuation_through_a_repin(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        original = self.ledger.tasks.all()[-1]
        successor = copy.deepcopy(original['request'])
        successor['id'] += '-repin'
        held = self.ledger.tasks.add(successor)
        self.ledger.tasks.update(held['id'], held['revision'], 'held', {'reason': 'Owner decision required', 'thread_inputs': {'thread': [self.message]}})
        self.ledger.tasks.update(original['id'], original['revision'], 'superseded', {'successor': held['id']})
        self.tick()
        entry, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(entry['task_id'], held['id'])

    def test_gated_uncovered_count_includes_each_message_in_one_conversation(self):
        self.write('decisions', {'owner_controlled_threads': ['Professor Synthetic']})
        self.observe([self.message, incoming('older', age=90)])
        self.tick()
        self.assertEqual(self.holding.counts(self.ledger.tasks)['uncovered_gated_messages'], 2)

    def test_triage_uses_reply_capacity_when_research_has_a_different_group(self):
        self.add()
        self.tick()
        triage, = self.triages()
        from managed.sandbox_pool import task_group
        self.assertEqual(task_group(triage, {'research': 'science', 'reply': 'mail'}, ()), 'mail')
        projected = next(row for row in self.ledger.tasks.lane_rows() if row['id'] == triage['id'])
        self.assertEqual(lanes.lane(projected, self.cfg), 'reply')

    def test_judgment_prompt_and_reviewer_both_receive_the_triage_contract(self):
        from managed.independent_review import context
        self.add()
        self.tick()
        triage, = self.triages()
        self.assertIn('HOLDING-POOL TRIAGE', control.task_prompt(triage))
        rubric = context(triage, self.cfg)['holding_triage']
        self.assertIn('BOUNCE', rubric['review'])
        self.assertIn('no mail', rubric['judgment'].lower())

    def test_paused_historical_line_is_pooled_but_cannot_restage(self):
        record = {'id': 'historical', 'stage': 'paused', 'correspondent': {'email': 'author@example.invalid'}}
        self.write('threads', {'lines': [record]})
        self.add(thread_record=record)
        self.tick()
        triage, = self.triages()
        self.assertIn('paused', triage['request']['inputs']['holding_entries'][0]['gate'])
        self.finish(triage, [self.action(triage)])
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 2)

    def test_owner_question_todo_includes_source_task_age_reason_and_brief(self):
        self.add()
        self.tick()
        triage, = self.triages()
        reviewed = self.finish(triage, [self.action(triage, 'ask_owner')])
        self.tick()
        item = {'task_id': triage['id'], 'request': triage['request'], 'result': reviewed['data']['result'],
                'questions': reviewed['data']['result']['routing']['questions'], 'opened_at': NOW.isoformat()}
        row, = owner_todo({'user_questions': [item]}, self.root, now=NOW)['questions']
        self.assertEqual(row['task_id'], triage['id'])
        self.assertEqual(row['source_task_id'], 'held-reply')
        self.assertEqual(row['correspondent_age_seconds'], 72*3600)
        self.assertIn('Missing source file', row['notes'])
        self.assertIn('访问权限', row['notes'])

    def test_owner_todo_uses_actual_sender_and_date_beside_source_reference(self):
        self.add(message=incoming(sender='alias@example.invalid'))
        self.tick()
        triage, = self.triages()
        reviewed = self.finish(triage, [self.action(triage, 'ask_owner')])
        entry, = triage['request']['inputs']['holding_entries']
        self.assertTrue(entry['source_inputs']['offloaded'])
        self.assertEqual(entry['thread_id'], 'conversation')
        item = {'task_id': triage['id'], 'request': triage['request'], 'result': reviewed['data']['result'],
                'questions': reviewed['data']['result']['routing']['questions'], 'opened_at': NOW.isoformat()}
        row, = owner_todo({'user_questions': [item]}, self.root, now=NOW)['questions']
        self.assertEqual(row['email'], 'alias@example.invalid')
        self.assertEqual(row['incoming_date'], (NOW - timedelta(hours=72)).date().isoformat())
        self.assertNotIn('incoming_date_source', row)

    def test_uncovered_owner_placeholder_from_existing_thread_readback_is_excluded(self):
        draft = {**incoming('draft'), 'isDraft': True, 'from': addr('owner@example.invalid'),
                 'body': {'contentType': 'text', 'content': '[placeholder: owner choice]'}}
        self.observe([self.message, draft])
        self.tick()
        self.assertEqual(self.triages(), [])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['uncovered_gated_messages'], 1)

    def test_latest_task_participants_are_rechecked_in_same_pass(self):
        self.add('first')
        self.tick(now=NOW.replace(hour=0))
        message = {**self.message, 'ccRecipients': [addr('other@example.invalid')]}
        self.add('newer', message)
        self.write('decisions', {'owner_controlled_threads': ['Dr. Example']})
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_large_triage_entries_use_verified_private_references_before_prompting(self):
        message = {**self.message, 'body': {'contentType': 'text', 'content': 'Synthetic evidence. ' * 15000}}
        self.add(message=message)
        self.tick()
        triage, = self.triages()
        self.cfg['prompt_max_characters'] = 50000
        self.remote.preserve_task = lambda path, tag: self.remote.assets.update({path.name: path.read_bytes()})
        prompt = control.prepare_task_prompt(triage, self.remote, self.root, self.cfg)
        self.assertLessEqual(len(prompt), 50000)
        self.assertIn(self.holding.REFERENCE_INSTRUCTION, prompt)
        entry, = triage['request']['inputs']['holding_entries']
        self.assertEqual(self.evidence(entry['thread']), [message])
        self.assertNotIn('prompt_offload', triage['data'])

    def test_partial_pool_due_to_tick_budget_defers_action_application(self):
        self.add()
        self.tick()
        triage, = self.triages()
        reviewed = self.finish(triage, [self.action(triage)])
        with patch.object(self.holding, '_pool', return_value=None):
            self.tick()
        self.assertNotIn('triage_applied', self.ledger.tasks.get(reviewed['id'])['data'])
        self.assertEqual(len(self.ledger.tasks.all()), 2)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['phase_incomplete'], 1)

    def test_intake_observer_failures_are_type_only_and_intake_continues(self):
        test = self
        class Box:
            settings = {'reconciled': True, 'live_since': '2026-10-01T00:00:00Z'}
            def verify_owner(self): return 'owner@example.invalid'
            def messages(self, folder, query): return [copy.deepcopy(test.message)]
            def research_thread(self, conversation): return [copy.deepcopy(test.message)]
        with patch.object(self.holding, 'observe', side_effect=LookupError('<sensitive@example.invalid>')) as observe:
            mailbox.intake(self.ledger, self.cfg, self.root, Box(), revision='b'*40, now=NOW,
                observe=lambda messages, **kwargs: self.holding.observe(self.ledger, messages, self.cfg, **kwargs))
        self.assertEqual(observe.call_count, 2)
        self.assertEqual(len(self.ledger.tasks.all()), 1)
        self.assertEqual(self.ledger.connector_errors, [
            {'connector': 'reply-holding', 'error': 'LookupError'},
            {'connector': 'reply-holding', 'error': 'LookupError'}])
        self.assertNotIn('sensitive', json.dumps(self.ledger.connector_errors))

    def run_coordinator_tick(self):
        from managed.tick import Tick
        tick = Tick(seconds=600)
        tick.bind(self.ledger)
        with ExitStack() as stack:
            stack.enter_context(patch('managed.control.ROOT', self.root))
            stack.enter_context(patch('managed.control.CMA', return_value=SimpleNamespace()))
            stack.enter_context(patch.object(self.ledger, 'ingest', return_value=[]))
            stack.enter_context(patch.object(self.remote, 'prune_snapshots', create=True))
            stack.enter_context(patch.object(self.remote, 'prune_ingested', create=True))
            for target in ('managed.control.migrate_workflows', 'managed.control.refresh_oracle_capacity',
                           'managed.mailbox.configured', 'managed.pipeline.reconcile',
                           'managed.control.advance', 'managed.automation.reconcile', 'managed.delivery.advance',
                           'managed.mathesis_delivery.advance', 'managed.publication.advance',
                           'managed.formalization_requests.advance', 'managed.prior_work_issues.advance',
                           'managed.draft_status.refresh'):
                stack.enter_context(patch(target, return_value=None))
            stack.enter_context(patch('managed.sent_events.advance', return_value={}))
            stack.enter_context(patch('managed.control.source_head', return_value='b'*40))
            self.cfg['triage']['hour_utc'] = 0
            return control.run_tick(self.ledger, self.cfg, self.root, tick)

    def test_run_tick_stages_and_applies_reviewed_triage(self):
        self.add()
        self.run_coordinator_tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.run_coordinator_tick()
        self.assertEqual(self.ledger.tasks.all()[-1]['kind'], 'reply')
        self.assertTrue(self.ledger.tasks.get(triage['id'])['data']['triage_applied'])

    def test_run_tick_holding_error_is_isolated_and_type_only(self):
        with patch.object(self.holding, 'reconcile', side_effect=RuntimeError('<sensitive@example.invalid>')):
            _, errors = self.run_coordinator_tick()
        self.assertIn({'connector': 'reply-holding', 'error': 'RuntimeError'}, errors)
        self.assertNotIn('sensitive', json.dumps(errors))
        self.assertIsNotNone(self.holding._read(self.ledger.tasks, 'connector_errors'))

    def test_existing_intake_reads_are_observed_without_additional_mailbox_calls(self):
        self.add()
        test = self
        class Box:
            settings = {'reconciled': True, 'live_since': '2026-10-01T00:00:00Z'}
            def __init__(self):
                self.reads = []
            def verify_owner(self):
                return 'owner@example.invalid'
            def messages(self, folder, query):
                self.reads.append(folder)
                return [copy.deepcopy(test.message)]
            def research_thread(self, conversation):
                self.reads.append(conversation)
                return [copy.deepcopy(test.message)]
        box = Box()
        mailbox.intake(self.ledger, self.cfg, self.root, box, revision='b'*40, now=NOW,
                       observe=lambda messages, **evidence: self.holding.observe(self.ledger, messages, self.cfg, now=NOW, **evidence))
        self.tick()
        self.assertEqual(box.reads, ['inbox', 'conversation'])
        self.assertEqual(len(self.triages()), 1)

    def test_continuation_is_gated_if_its_triage_pass_is_revoked(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        child = self.ledger.tasks.all()[-1]
        automation.parent_gate(child['request'], self.ledger.tasks)
        parent = self.ledger.tasks.get(triage['id'])
        data = {**parent['data'], 'review': {**parent['data']['review'], 'verdict': 'HOLD'}}
        self.ledger.tasks.update(parent['id'], parent['revision'], 'held', data)
        with self.assertRaisesRegex(ValueError, 'exact triage PASS'):
            automation.parent_gate(child['request'], self.ledger.tasks)

    def test_synthetic_inbound_owner_can_restage_through_normal_classification(self):
        self.add(owner='inbound-synthetic')
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        self.assertEqual(self.ledger.tasks.all()[-1]['kind'], 'reply')


    def test_default_triage_is_opt_in(self):
        self.assertFalse(self.holding.settings({})[1]['enabled'])
        self.cfg.pop('triage', None)
        self.add()
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_first_observation_migrates_cached_sent_before_discarding_old_archive(self):
        self.add()
        sent = {**incoming('sent', age=24), 'from': addr('owner@example.invalid')}
        self.holding._write(self.ledger.tasks, self.holding.KEY, {'messages': {'synthetic': sent},
            'pool': [{'task_id': 'held-reply', 'message_id': self.message['internetMessageId'], 'thread': [self.message]}]})
        self.holding.observe(self.ledger, [], self.cfg, now=NOW)
        self.tick(now=NOW + timedelta(days=30))
        self.assertEqual(self.triages(), [])
        state = self.holding._read(self.ledger.tasks, self.holding.KEY)
        self.assertNotIn('messages', state)
        self.assertNotIn('body', json.dumps(state))

    def test_no_second_message_archive_and_sent_watermark_never_expires(self):
        self.add()
        sent = {**incoming('sent', age=24), 'from': addr('owner@example.invalid')}
        self.observe([self.message, sent])
        self.tick(now=NOW + timedelta(days=30))
        state = self.holding._read(self.ledger.tasks, self.holding.KEY)
        self.assertNotIn('messages', state)
        self.assertNotIn('body', json.dumps(state))
        self.assertEqual(self.triages(), [])

    def test_production_participants_history_and_latest_sent_conversation(self):
        row = self.add(thread=[])
        history = {'messages': [{'id': 'remote-in', 'internetMessageId': self.message['internetMessageId'],
                    'conversationId': 'conversation', 'date': self.message['receivedDateTime'],
                    'direction': 'incoming', 'participants': ['author@example.invalid', 'owner@example.invalid'],
                    'recipients': ['owner@example.invalid'], 'body_excerpt': 'Please check the lemma.'}],
                   'latest_sent': {}, 'drafts': []}
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'mailbox_history': history})
        self.tick()
        self.assertEqual(len(self.triages()), 1)

    def test_production_latest_sent_only_answers_its_own_conversation(self):
        row = self.add()
        sent = {'internetMessageId': '<sent@example.invalid>', 'date': (NOW - timedelta(hours=1)).isoformat(),
                'conversationId': 'other-conversation', 'to': ['author@example.invalid'], 'cc': []}
        history = {'messages': [], 'drafts': [], 'latest_sent': {'author@example.invalid': sent}}
        row = self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'mailbox_history': history})
        self.tick()
        self.assertEqual(len(self.triages()), 1)
        sent['conversationId'] = 'conversation'
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'mailbox_history': history})
        self.tick(now=NOW + timedelta(days=30))
        self.assertEqual(self.holding.counts(self.ledger.tasks)['stalled_conversations'], 0)

    def test_legacy_daily_task_id_without_day_field_survives_state_loss(self):
        self.add()
        self.tick()
        triage, = self.triages()
        request = copy.deepcopy(triage['request'])
        request['inputs'].pop('triage_day')
        self.ledger.tasks.db.execute('UPDATE tasks SET request=?, request_hash=? WHERE id=?',
            (json.dumps(request), digest(request), triage['id']))
        self.finish(self.ledger.tasks.get(triage['id']), [self.action(triage, 'keep')])
        self.tick()
        self.ledger.tasks.db.execute('DELETE FROM pipeline_state WHERE key=?', (self.holding.KEY,))
        self.add('another', incoming('another', 'another'))
        self.tick()
        self.assertEqual(len(self.triages()), 1)

    def test_clearing_pool_state_cannot_restage_daily_task(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage, 'keep')])
        self.tick()
        self.ledger.tasks.db.execute('DELETE FROM pipeline_state WHERE key=?', (self.holding.KEY,))
        self.add('another', incoming('another', 'another'))
        self.tick()
        self.assertEqual(len(self.triages()), 1)

    def test_held_parent_authority_survives_research_workflow_change(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        with patch('managed.control.workflow', return_value='f' * 64):
            self.tick()
            child = self.ledger.tasks.all()[-1]
            self.assertEqual(child['kind'], 'reply')
            automation.parent_gate(child['request'], self.ledger.tasks)

    def test_blocked_restage_records_keep_and_second_day_is_quiet(self):
        self.add()
        self.write('refusals', {'refusals': [{'id': 'refusal', 'active': True,
                    'emails': ['author@example.invalid'], 'name': 'Professor Synthetic', 'scope': 'contact'}]})
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 1)
        decision = self.holding._read(self.ledger.tasks, self.holding.ACTION + self.action(triage)['entry_id'])
        self.assertEqual(decision['action'], 'keep')

    def test_slice_incomplete_preserves_counts_and_rotation(self):
        from managed.tick import Tick
        self.add()
        self.tick(now=NOW.replace(hour=0))
        tick = Tick(seconds=60, clock=lambda: 100)
        tick.bind(self.ledger)
        tick.current = 'reply-holding'
        tick.reserve('reply-holding', 0, dedicated=True, hold=False)
        tick.resume = 'delivery'
        self.tick()
        self.assertEqual(self.holding.counts(self.ledger.tasks)['stalled_conversations'], 1)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['phase_incomplete'], 1)
        self.assertFalse(tick.exhausted)
        self.assertEqual(tick.resume, 'delivery')

    def test_first_incomplete_inventory_reports_unknown_instead_of_zero(self):
        from managed.tick import Tick
        self.add()
        tick = Tick(seconds=60, clock=lambda: 100)
        tick.bind(self.ledger)
        tick.current = 'reply-holding'
        tick.reserve('reply-holding', 0, dedicated=True, hold=False)
        self.tick()
        counts = self.holding.counts(self.ledger.tasks)
        self.assertEqual(counts['phase_incomplete'], 1)
        self.assertIsNone(counts['stalled_conversations'])

    def test_pool_is_single_pass_and_2000_tasks_fit_slice(self):
        base = self.add()
        self.ledger.tasks.db.execute('DELETE FROM tasks')
        with self.ledger.tasks.tx():
            for index in range(2000):
                req = copy.deepcopy(base['request'])
                req['id'] = 'scale-' + str(index)
                message = incoming('scale-' + str(index // 4), 'c-' + str(index // 4))
                req['inputs'].update(thread_id=message['conversationId'],
                    latest_inbound_message_id=message['internetMessageId'], thread=[message])
                self.ledger.tasks.db.execute('INSERT INTO tasks VALUES(?,?,?,?,?,?,1,?,?)',
                    (req['id'], json.dumps(req), digest(req), req['owner'], 'reply', 'held',
                     json.dumps(base['data']), NOW.timestamp()))
        start = time.monotonic()
        with patch.object(self.holding, '_pool', wraps=self.holding._pool) as pool:
            self.tick()
            self.assertEqual(pool.call_count, 1)
        self.assertLess(time.monotonic() - start, 5)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['stalled_conversations'], 500)

    def test_missing_mailbox_account_is_not_human_evidence(self):
        self.add()
        self.cfg['mailbox'].pop('account', None)
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_add_validates_even_inside_transaction(self):
        with self.ledger.tasks.tx():
            with self.assertRaisesRegex(ValueError, 'Pin the workflow source commit'):
                self.ledger.tasks._add({'schema_version': 1, 'id': 'invalid-request', 'owner': 'contact-a',
                    'kind': 'reply', 'source_revision': 'bad', 'workflow_hash': 'c'*64, 'inputs': {}})

    def test_newer_sent_clears_owner_escalation(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        child = self.ledger.tasks.all()[-1]
        self.ledger.tasks.update(child['id'], child['revision'], 'held', {'reason': 'Need access', 'thread_inputs': {'thread': [self.message]}})
        self.tick()
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)
        sent = {**incoming('sent', age=1), 'from': addr('owner@example.invalid')}
        self.observe([sent])
        self.tick()
        self.assertEqual(self.holding.owner_escalations(self.ledger.tasks), [])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 0)

    def test_sent_before_review_application_clears_its_owner_question(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage, 'ask_owner')])
        self.observe([{**incoming('sent', age=1), 'from': addr('owner@example.invalid')}])
        self.tick()
        self.assertEqual(list(self.ledger.tasks.owner_questions()), [])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 0)

    def test_sent_closes_only_its_own_question_then_clears_all_questions(self):
        self.add('a')
        self.add('b', incoming('b', 'conversation-b'))
        self.tick()
        triage, = self.triages()
        actions = []
        for index, entry in enumerate(triage['request']['inputs']['holding_entries']):
            actions.append({'entry_id': entry['entry_id'], 'action': 'ask_owner', 'brief': '请确认。',
                'question': {'id': 'q-' + str(index), 'question': '是否提供权限？',
                    'source_quote': 'Please check.', 'evidence_ref': entry['message_id']}})
        self.finish(triage, actions)
        self.tick()
        entries = triage['request']['inputs']['holding_entries']
        for index, entry in enumerate(entries):
            sent = {**incoming('sent-' + str(index), entry['conversation'], age=1), 'from': addr('owner@example.invalid')}
            self.observe([sent])
            self.tick()
            row = self.ledger.tasks.get(triage['id'])
            self.assertEqual(row['data'].get('resolved_holding_questions'), ['q-' + str(i) for i in range(index + 1)])
            self.assertEqual(len(self.ledger.tasks.owner_questions()), 1 - index)
            view = automation.work(self.ledger.tasks, self.root, self.cfg)
            questions = [q for item in view['user_questions'] for q in item['questions']]
            self.assertEqual([q['id'] for q in questions], ['q-1'] if index == 0 else [])
        self.assertEqual(row['state'], 'answered-by-mail')
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 0)

    def test_local_reviewer_receives_judgment_rubric(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)], passed=False)
        review = next(item for item in self.ledger.tasks.reviews() if item['binding']['task_id'] == triage['id'])
        self.assertEqual(review['holding_triage']['review'], self.holding.REVIEW_INSTRUCTION)



    def test_answered_triage_revision_and_guard_keep_applying_actions(self):
        for purpose in ('revision', 'guard-continuation'):
            with self.subTest(purpose=purpose):
                message = incoming(purpose, purpose)
                self.add(purpose, message)
                self.tick(now=NOW + timedelta(days=len(self.triages())))
                triage = self.triages()[-1]
                question = self.action(triage, 'ask_owner')
                self.finish(triage, [question])
                self.tick()
                row = self.ledger.tasks.get(triage['id'])
                self.ledger.tasks.update(row['id'], row['revision'], 'decision-recorded', {
                    **row['data'], 'user_decision': {'answers': [{'id': 'access-choice', 'answer': 'Use the input'}]}})
                automation.reconcile(self.ledger, self.cfg, self.root, revision='b'*40)
                answered = self.ledger.tasks.all()[-1]
                continuation = copy.deepcopy(answered['request'])
                continuation['id'] += '-continued'
                continuation['inputs']['automation_parent'] = {'task_id': answered['id'],
                    'result_hash': digest(answered['data'].get('result')), 'purpose': purpose}
                self.ledger.tasks.add(continuation)
                self.ledger.tasks.update(answered['id'], answered['revision'], 'revising', {
                    **answered['data'], 'continuation_id': continuation['id']})
                child = self.ledger.tasks.get(continuation['id'])
                self.finish(child, [self.action(child)])
                self.tick()
                self.assertEqual(self.ledger.tasks.all()[-1]['kind'], 'reply')

    def test_each_restage_only_inherits_its_own_owner_answer(self):
        self.add('a')
        self.add('b', incoming('b', 'conversation-b'), owner='contact-b')
        self.tick()
        triage, = self.triages()
        actions = []
        for index, entry in enumerate(triage['request']['inputs']['holding_entries']):
            actions.append({'entry_id': entry['entry_id'], 'action': 'ask_owner', 'brief': '请确认。',
                'question': {'id': 'q-' + str(index), 'question': '是否提供权限？',
                    'source_quote': 'Please check the lemma.', 'evidence_ref': entry['message_id']}})
        self.finish(triage, actions)
        self.tick()
        parent = self.ledger.tasks.get(triage['id'])
        self.ledger.tasks.update(parent['id'], parent['revision'], 'decision-recorded', {
            **parent['data'], 'user_decision': {'answers': [
                {'id': 'q-0', 'answer': 'Only for the first conversation'},
                {'id': 'q-1', 'answer': 'Only for the second conversation'}]}})
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b'*40)
        answered = self.ledger.tasks.all()[-1]
        restages = [{'entry_id': entry['entry_id'], 'action': 'restage',
            'instructions': 'Use the completed argument.', 'artifacts': entry['artifacts']}
            for entry in answered['request']['inputs']['holding_entries']]
        self.finish(answered, restages)
        self.tick()
        children = [row for row in self.ledger.tasks.all() if row['request']['inputs'].get('holding_entry_id')]
        self.assertEqual(len(children), 2)
        for child in children:
            index = next(i for i, action in enumerate(actions) if action['entry_id'] == child['request']['inputs']['holding_entry_id'])
            self.assertEqual(child['request']['inputs']['user_answers'][0]['answers'],
                [{'id': 'q-' + str(index), 'answer': 'Only for the ' + ('first' if index == 0 else 'second') + ' conversation'}])

    def test_safety_net_obeys_persisted_intake_decisions_and_all_task_coverage(self):
        messages = [incoming('unregistered', 'unregistered', sender='stranger@example.invalid'),
                    incoming('attachments', 'attachments'), incoming('no-task', 'no-task'),
                    incoming('research-covered', 'research-covered'), incoming('auto-reply', 'auto-reply'),
                    incoming('editorial', 'editorial', sender='support@journal.example.invalid'),
                    incoming('service', 'service', sender='support@service.example.invalid')]
        self.cfg['mailbox'].update(editorial_domains=['journal.example.invalid'],
                                   service_attention_domains=['service.example.invalid'])
        messages[0]['intake_reason'] = mailbox.UNREGISTERED
        messages[1]['intake_reason'] = mailbox.UNSUPPORTED_ATTACHMENTS
        messages[4]['internetMessageHeaders'] = [{'name': 'Auto-Submitted', 'value': 'auto-replied'}]
        messages[5]['subject'] = 'Confirm authorship for the submission'
        self.observe(messages)
        state = self.holding._read(self.ledger.tasks, 'mailbox')
        state['no_task'] = {'synthetic': {'internetMessageId': messages[2]['internetMessageId']}}
        self.holding._write(self.ledger.tasks, 'mailbox', state)
        req = {'schema_version': 1, 'id': 'covering-research', 'kind': 'research', 'owner': 'contact-a',
            'source_revision': 'b'*40, 'workflow_hash': control.workflow('research'),
            'inputs': {'thread_ref': {'internetMessageIds': [messages[3]['internetMessageId']]}}}
        self.ledger.tasks.add(req)
        self.tick()
        self.assertEqual(self.triages(), [])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['uncovered_messages'], 0)

    def test_auto_submitted_on_registered_held_task_stays_excluded(self):
        message = {**self.message, 'internetMessageHeaders': [{'name': 'Auto-Submitted', 'value': 'auto-replied'}]}
        self.add(message=message)
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_paused_restage_is_recorded_through_second_day(self):
        record = {'id': 'historical-line', 'stage': 'paused', 'correspondent': {'email': 'author@example.invalid'}}
        self.write('threads', {'lines': [record]})
        self.add(thread_record=record)
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 1)
        decision = self.holding._read(self.ledger.tasks, self.holding.ACTION + self.action(triage)['entry_id'])
        self.assertEqual(decision['action'], 'keep')

    def chain(self, purpose, *, terminal='held'):
        parent = self.add('chain-parent')
        child = self.add('chain-child', state=terminal,
                         outcome='no-reply' if terminal == 'no-reply' else 'hold',
                         automation_parent={'task_id': parent['id'],
                             'result_hash': digest(parent['data']['result']), 'purpose': purpose})
        self.ledger.tasks.update(parent['id'], parent['revision'], 'revising',
                                 {**parent['data'], 'continuation_id': child['id']})
        return child

    def test_revision_parent_does_not_hide_held_leaf(self):
        leaf = self.chain('revision')
        self.assertEqual(self.tick()['stalled_conversations'], 1)
        self.assertEqual(self.triages()[0]['request']['inputs']['holding_entries'][0]['task_id'], leaf['id'])

    def test_revising_without_a_continuation_and_active_leaf_still_suppress(self):
        parent = self.add(state='revising')
        self.assertEqual(self.tick()['pool_entries'], 0)
        leaf = self.add('live-leaf', state='running')
        self.ledger.tasks.update(parent['id'], parent['revision'], 'revising',
                                 {**parent['data'], 'continuation_id': leaf['id']})
        self.assertEqual(self.tick()['pool_entries'], 0)

    def test_guard_parent_does_not_hide_new_inbound_after_no_reply(self):
        self.chain('guard-continuation', terminal='no-reply')
        self.observe([incoming('new-question', age=50)])
        self.assertEqual(self.tick()['pool_entries'], 1)

    def test_answer_parent_does_not_hide_revised_repeat_hold(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        parent = self.ledger.tasks.all()[-1]
        leaf = self.add('answer-leaf', automation_parent={'task_id': parent['id'],
            'result_hash': digest(parent['data'].get('result')), 'purpose': 'user-answer'})
        self.ledger.tasks.update(parent['id'], parent['revision'], 'revising',
                                 {**parent['data'], 'continuation_id': leaf['id']})
        self.tick()
        self.assertEqual([e['task_id'] for e in self.holding.owner_escalations(self.ledger.tasks)], [leaf['id']])

    def test_missing_historical_record_is_gated_without_poisoning_inventory(self):
        self.add(thread_record={'id': 'missing-record'})
        self.add('healthy', incoming('healthy', 'healthy'))
        self.assertEqual(self.tick()['stalled_conversations'], 2)
        entries = self.triages()[0]['request']['inputs']['holding_entries']
        self.assertTrue(next(e for e in entries if e['task_id'] == 'held-reply')['gate'])

    def test_conversation_exception_is_isolated_and_private(self):
        self.add()
        self.add('healthy', incoming('healthy', 'healthy'))
        original = self.holding._boundaries
        def fail_one(row, *args):
            if row and row['id'] == 'held-reply':
                raise RuntimeError('private material must never be recorded')
            return original(row, *args)
        with patch.object(self.holding, '_boundaries', side_effect=fail_one):
            result = self.tick()
        self.assertEqual(result['phase_incomplete'], 1)
        self.assertEqual(result['stalled_conversations'], 1)
        self.assertEqual(self.ledger.connector_errors, [{'connector': 'reply-holding', 'error': 'RuntimeError'}])
        self.assertEqual(len(self.triages()), 1)

    def test_triage_exception_rolls_back_only_that_task_and_releases_daily_slot(self):
        self.add()
        self.tick()
        broken, = self.triages()
        self.finish(broken, [self.action(broken)])
        original = self.holding._write
        def fail_decision(tasks, key, value):
            if key.startswith(self.holding.ACTION):
                raise RuntimeError('private failure detail')
            return original(tasks, key, value)
        with patch.object(self.holding, '_write', side_effect=fail_decision):
            result = self.tick()
        self.assertEqual(result['phase_incomplete'], 1)
        self.assertEqual(len(self.ledger.tasks.all()), 2)
        self.assertEqual(self.holding._read(self.ledger.tasks, self.holding.ACTION + self.action(broken)['entry_id']), None)
        failed = self.ledger.tasks.get(broken['id'])
        self.assertEqual(failed['state'], 'held')
        self.assertEqual(failed['data']['triage_application_error'], 'RuntimeError')
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.triages()), 2)

    def test_failed_conversation_observation_cannot_close_an_owner_question(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage, 'ask_owner')])
        with patch.object(self.holding, '_boundaries', side_effect=RuntimeError('private detail')):
            self.assertEqual(self.tick()['phase_incomplete'], 1)
        row = self.ledger.tasks.get(triage['id'])
        self.assertEqual(row['state'], 'awaiting-user')
        self.assertNotIn('triage_applied', row['data'])
        self.assertEqual(len(self.ledger.tasks.owner_questions()), 1)
        self.tick()
        self.assertTrue(self.ledger.tasks.get(triage['id'])['data']['triage_applied'])

    def test_observation_failure_streak_releases_an_unapplied_triage_slot(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.add('healthy', incoming('healthy', 'healthy'))
        original = self.holding._boundaries
        def fail_first(row, *args):
            if row and row['id'] == 'held-reply':
                raise RuntimeError('synthetic observation failure')
            return original(row, *args)
        with patch.object(self.holding, '_boundaries', side_effect=fail_first):
            for day in range(3):
                self.tick(now=NOW + timedelta(days=day))
            self.assertEqual(len(self.triages()), 2)
            self.assertEqual([e['task_id'] for e in self.triages()[-1]['request']['inputs']['holding_entries']], ['healthy'])
        self.assertEqual(self.ledger.tasks.get(triage['id'])['state'], 'held')
        self.assertEqual(self.ledger.tasks.get(triage['id'])['data']['triage_observation_deferrals'],
                         3)

    def test_deferred_owner_answer_uses_parent_triage_question_id(self):
        self.add()
        self.tick()
        triage, = self.triages()
        reviewed = self.finish(triage, [self.action(triage, 'ask_owner')])
        with patch.object(self.holding, '_boundaries', side_effect=RuntimeError('synthetic observation failure')):
            self.tick()
        self.assertEqual(self.ledger.tasks.get(triage['id'])['state'], 'awaiting-user')
        current = self.ledger.tasks.get(reviewed['id'])
        self.ledger.tasks.update(current['id'], current['revision'], 'decision-recorded', {
            **current['data'], 'user_decision': {'answers': [
                {'id': 'access-choice', 'answer': 'Use the existing verified input'}]}})
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
        answered = self.ledger.tasks.all()[-1]
        self.finish(answered, [self.action(answered)])
        self.tick()
        child = self.ledger.tasks.all()[-1]
        self.assertEqual(child['kind'], 'reply')
        self.assertEqual(child['request']['inputs']['user_answers'], [{
            'answers': [{'id': 'access-choice', 'answer': 'Use the existing verified input'}]}])

    def test_transient_triage_application_retries_before_holding(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        original = self.holding._write
        def fail_decision(tasks, key, value):
            if key.startswith(self.holding.ACTION):
                raise OSError('temporary database transport')
            return original(tasks, key, value)
        with patch.object(self.holding, '_write', side_effect=fail_decision):
            for attempt in range(1, 4):
                self.tick(now=NOW + timedelta(hours=attempt))
                row = self.ledger.tasks.get(triage['id'])
                if attempt < 3:
                    self.assertEqual(row['state'], 'approved')
                else:
                    self.assertEqual(row['state'], 'held')
        self.assertFalse(self.ledger.tasks.owner_questions())

    def test_deferred_parent_answers_remain_scoped_to_their_own_conversations(self):
        self.add('a')
        self.add('b', incoming('b', 'conversation-b'), owner='contact-b')
        self.tick()
        triage, = self.triages()
        entries = triage['request']['inputs']['holding_entries']
        actions = [{'entry_id': entry['entry_id'], 'action': 'ask_owner', 'brief': '请确认。',
            'question': {'id': 'q-' + str(index), 'question': '是否提供权限？',
                'source_quote': 'Please check the lemma.', 'evidence_ref': entry['message_id']}}
            for index, entry in enumerate(entries)]
        self.finish(triage, actions)
        with patch.object(self.holding, '_boundaries', side_effect=OSError('synthetic observation failure')):
            self.tick()
        parent = self.ledger.tasks.get(triage['id'])
        self.ledger.tasks.update(parent['id'], parent['revision'], 'decision-recorded', {
            **parent['data'], 'user_decision': {'answers': [
                {'id': 'q-0', 'answer': 'First conversation only'},
                {'id': 'q-1', 'answer': 'Second conversation only'}]}})
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b'*40)
        answered = self.ledger.tasks.all()[-1]
        self.finish(answered, [{'entry_id': e['entry_id'], 'action': 'restage',
            'instructions': 'Use checked work.', 'artifacts': e['artifacts']} for e in entries])
        self.tick()
        children = [r for r in self.ledger.tasks.all() if r['request']['inputs'].get('holding_entry_id')]
        self.assertEqual(len(children), 2)
        for child in children:
            index = next(i for i, e in enumerate(entries) if e['entry_id'] == child['request']['inputs']['holding_entry_id'])
            self.assertEqual(child['request']['inputs']['user_answers'], [{'answers': [{
                'id': 'q-' + str(index), 'answer': ('First' if index == 0 else 'Second') + ' conversation only'}]}])

    def test_disabled_counts_are_marked_stale(self):
        self.add()
        self.tick()
        self.cfg['triage']['enabled'] = False
        self.tick()
        state = self.holding._read(self.ledger.tasks, self.holding.KEY)
        self.assertTrue(state['counts']['stale'])
        self.assertIsNone(self.holding.counts(self.ledger.tasks)['stalled_conversations'])

    def test_transient_application_failure_recovers_with_same_reviewed_handle(self):
        from managed.thread_staging import build_inbound_request
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=OSError('synthetic transient')):
            self.tick()
        self.assertEqual(self.ledger.tasks.get(triage['id'])['state'], 'approved')
        with patch('managed.thread_staging.build_inbound_request', wraps=build_inbound_request) as build:
            self.tick()
        self.assertEqual(build.call_count, 1)
        child = self.ledger.tasks.all()[-1]
        self.assertEqual(child['request']['inputs']['automation_parent']['task_id'], triage['id'])
        self.assertTrue(self.ledger.tasks.get(triage['id'])['data']['triage_applied'])
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 3)

    def test_application_errors_preserve_open_owner_question_and_free_daily_slot(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage, 'ask_owner')])
        self.add('other', incoming('other', 'other'))
        original = self.holding._write
        def fail_action(tasks, key, value):
            if key.startswith(self.holding.ACTION):
                raise OSError('synthetic transient')
            return original(tasks, key, value)
        with patch.object(self.holding, '_write', side_effect=fail_action):
            for _ in range(4):
                self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(self.ledger.tasks.get(triage['id'])['state'], 'awaiting-user')
        self.assertEqual(len(self.ledger.tasks.owner_questions()), 1)
        self.assertEqual(len(self.triages()), 2)
        self.tick()
        self.assertTrue(self.ledger.tasks.get(triage['id'])['data']['triage_applied'])

    def test_application_registry_is_read_once_for_multiple_replies(self):
        from managed.registry import people
        self.add()
        self.add('other', incoming('other', 'other'))
        self.tick()
        triage, = self.triages()
        self.finish(triage, [{'entry_id': e['entry_id'], 'action': 'restage',
                            'instructions': 'Use checked work.', 'artifacts': e['artifacts']}
                            for e in triage['request']['inputs']['holding_entries']])
        state = self.holding._read(self.ledger.tasks, self.holding.KEY)
        entries = self.holding._pool(self.ledger, state, self.cfg, self.root, NOW)
        with patch('managed.registry.people', wraps=people) as read:
            self.assertTrue(self.holding._apply(self.ledger, entries, self.cfg, self.root, 'b'*40, NOW))
        self.assertEqual(read.call_count, 1)
        self.assertEqual(len([r for r in self.ledger.tasks.all() if r['request']['inputs'].get('holding_entry_id')]), 2)

    def test_application_checks_slice_between_actions_and_rolls_back_before_retry(self):
        from managed.thread_staging import build_inbound_request
        from managed.tick import Tick
        self.add()
        self.add('other', incoming('other', 'other'))
        self.tick()
        triage, = self.triages()
        self.finish(triage, [{'entry_id': e['entry_id'], 'action': 'restage',
                            'instructions': 'Use checked work.', 'artifacts': e['artifacts']}
                            for e in triage['request']['inputs']['holding_entries']])
        state = self.holding._read(self.ledger.tasks, self.holding.KEY)
        entries = self.holding._pool(self.ledger, state, self.cfg, self.root, NOW)
        clock = [0]
        tick = Tick(seconds=60, clock=lambda: clock[0])
        tick.bind(self.ledger)
        tick.current = 'reply-holding'
        tick.reserve('reply-holding', 10, dedicated=True, hold=False)
        def build(*args, **kwargs):
            clock[0] = 11
            return build_inbound_request(*args, **kwargs)
        with patch('managed.thread_staging.build_inbound_request', side_effect=build) as calls:
            self.assertFalse(self.holding._apply(self.ledger, entries, self.cfg, self.root, 'b'*40, NOW))
        self.assertEqual(calls.call_count, 1)
        self.assertEqual(len(self.ledger.tasks.all()), 3)
        self.assertNotIn('triage_application_error', self.ledger.tasks.get(triage['id'])['data'])
        self.assertFalse(tick.exhausted)
        clock[0] = 0
        self.tick()
        self.assertEqual(len(self.ledger.tasks.all()), 5)

    def test_isolate_contains_diagnostic_database_failures(self):
        for target in ('_read', '_write'):
            with self.subTest(target=target), patch.object(self.holding, target, side_effect=OSError('private detail')):
                result = self.holding.isolate(self.ledger, lambda: 1/0)
            self.assertIsNone(result)
        self.assertEqual(self.ledger.connector_errors, [
            {'connector': 'reply-holding', 'error': 'ZeroDivisionError'}] * 2)

    def test_disabled_reply_defers_approved_restage_until_reenabled(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        for change in ({'kinds': {**self.cfg['kinds'], 'reply': False}}, {'paused': True}):
            original = copy.deepcopy(self.cfg)
            self.cfg.update(change)
            self.tick()
            self.assertIsNone(self.holding._read(self.ledger.tasks, self.holding.ACTION + self.action(triage)['entry_id']))
            self.assertFalse(self.ledger.tasks.get(triage['id'])['data'].get('triage_applied'))
            self.cfg = original
        self.tick()
        self.assertEqual(self.ledger.tasks.all()[-1]['kind'], 'reply')

    def test_disabled_feature_never_scans_tasks(self):
        self.cfg['triage']['enabled'] = False
        with patch.object(self.holding, '_pool', side_effect=AssertionError('pool scanned')):
            self.tick()

    def test_queued_triage_ignores_stale_pool_group(self):
        from managed.sandbox_pool import task_group
        row = {'kind': 'research', 'id': 'triage', 'state': 'queued',
               'request': {'inputs': {'kind_tag': 'triage'}}, 'data': {'pool_group': 'notes'}}
        self.assertEqual(task_group(row, {'reply': 'letters', 'research': 'notes'}, ()), 'letters')

    def test_sent_snapshot_is_passed_to_the_same_classifier_as_intake(self):
        from managed.mailbox_triage import Triage
        self.add()
        sent = [{**incoming('sent', 'earlier', age=100), 'from': addr('owner@example.invalid'),
                 'sentDateTime': (NOW - timedelta(hours=100)).isoformat()}]
        with patch('managed.mailbox_triage.Triage', wraps=Triage) as classify:
            self.holding.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40, now=NOW, sent=sent)
        self.assertEqual(classify.call_args.args[4], sent)

    def test_large_evidence_is_referenced_and_not_copied_when_triage_is_held(self):
        message = copy.deepcopy(self.message)
        message['body']['content'] = 'Synthetic complete conversation. ' * 20000
        source = self.add(message=message, reason='Synthetic complete previous result. ' * 15000)
        self.tick()
        triage, = self.triages()
        entry, = triage['request']['inputs']['holding_entries']
        self.assertLess(len(canonical(triage['request']).encode()), 16000)
        self.assertEqual(self.evidence(entry['thread']), [message])
        self.assertEqual(self.evidence(entry['previous_result']), source['data']['result'])
        assets_before = {n for n in self.remote.assets if n.startswith('holding-inputs-')}
        self.assertEqual(len(assets_before), 1)
        self.ledger.tasks.update(triage['id'], triage['revision'], 'held', {'reason': 'Synthetic triage hold'})
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual({n for n in self.remote.assets if n.startswith('holding-inputs-')}, assets_before)
        for row in self.triages():
            self.assertNotIn(message['body']['content'], canonical(row))
        self.assertNotIn(message['body']['content'], canonical(self.holding._read(self.ledger.tasks, self.holding.KEY)))

    def test_a_failing_triage_does_not_rollback_an_independent_triage(self):
        self.add()
        self.add('other', incoming('other', 'other'))
        self.tick()
        broken, = self.triages()
        entries = broken['request']['inputs']['holding_entries']
        request = copy.deepcopy(broken['request'])
        request['id'] += '-independent'
        request['inputs']['holding_entries'] = [entries[1]]
        healthy = self.ledger.tasks.add(request)
        self.finish(broken, [{'entry_id': e['entry_id'], 'action': 'restage',
                             'instructions': 'Use the checked argument.', 'artifacts': e['artifacts']} for e in entries])
        self.finish(healthy, [self.action(healthy)])
        write = self.holding._write
        def fail_first(tasks, key, value):
            if key == self.holding.ACTION + entries[0]['entry_id']:
                raise RuntimeError('private synthetic failure')
            return write(tasks, key, value)
        with patch.object(self.holding, '_write', side_effect=fail_first):
            self.assertEqual(self.tick()['phase_incomplete'], 1)
        children = [r for r in self.ledger.tasks.all() if r['request']['inputs'].get('holding_entry_id')]
        self.assertEqual([r['request']['inputs']['holding_entry_id'] for r in children], [entries[1]['entry_id']])
        self.assertTrue(self.ledger.tasks.get(healthy['id'])['data']['triage_applied'])

    def test_history_sender_self_cc_is_human(self):
        message = {k: v for k, v in self.message.items() if k not in {'from', 'receivedDateTime'}}
        message.update(direction='incoming', date=self.message['receivedDateTime'],
                       participants=['owner@example.invalid', 'author@example.invalid'],
                       recipients=['owner@example.invalid', 'author@example.invalid'])
        row = self.add(thread=[])
        self.ledger.tasks.update(row['id'], row['revision'], 'held',
                                 {**row['data'], 'mailbox_history': {'messages': [message]}})
        self.assertEqual(self.tick()['stalled_conversations'], 1)

    def test_history_sender_with_other_cc_recipients_stays_unambiguous(self):
        history = {'direction': 'incoming', 'participants': [
            'owner@example.invalid', 'author@example.invalid', 'cc@example.invalid'],
            'recipients': ['owner@example.invalid', 'cc@example.invalid']}
        message = self.holding._history_message(history, 'owner@example.invalid')
        self.assertEqual(mailbox.address(message['from']), 'author@example.invalid')

    def test_selected_answer_does_not_retain_invalid_signature(self):
        envelope = {'answers': [{'id': 'q1', 'answer': 'first'}, {'id': 'q2', 'answer': 'second'}],
                    'signature': 'a' * 64}
        selected, = self.holding._own_answers([envelope], 'q1')
        self.assertNotIn('signature', selected)
        self.assertEqual(selected['answers'], [{'id': 'q1', 'answer': 'first'}])
        self.assertIn('signature', envelope)

    def test_second_owner_question_preserves_first_answer(self):
        self.add()
        self.tick()
        row, = self.triages()
        for number in (1, 2):
            action = self.action(row, 'ask_owner')
            action['question']['id'] = 'q' + str(number)
            self.finish(row, [action])
            self.tick()
            parent = self.ledger.tasks.get(row['id'])
            self.ledger.tasks.update(parent['id'], parent['revision'], 'decision-recorded', {
                **parent['data'], 'user_decision': {'answers': [{'id': 'q' + str(number), 'answer': str(number)}]}})
            automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
            row = self.ledger.tasks.all()[-1]
        self.finish(row, [self.action(row)])
        self.tick()
        answers = self.ledger.tasks.all()[-1]['request']['inputs']['user_answers']
        self.assertEqual([a['id'] for e in answers for a in e['answers']], ['q1', 'q2'])

    def answer_triage(self, row, answers):
        current = self.ledger.tasks.get(row['id'])
        self.ledger.tasks.update(current['id'], current['revision'], 'decision-recorded', {
            **current['data'], 'user_decision': {'answers': answers}})
        automation.reconcile(self.ledger, self.cfg, self.root, revision='b' * 40)
        return self.ledger.tasks.all()[-1]

    def batch_actions(self, row, verdict):
        actions = []
        for entry in row['request']['inputs']['holding_entries']:
            action = {'entry_id': entry['entry_id'], 'action': verdict}
            if verdict == 'ask_owner':
                action.update(brief='请确认。', question={
                    'id': 'q-' + entry['task_id'], 'question': '是否提供权限？',
                    'source_quote': 'Please check the lemma.', 'evidence_ref': entry['message_id']})
            else:
                action.update(instructions='Use the checked answer.', artifacts=entry['artifacts'])
            actions.append(action)
        return actions

    def answered_batch(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        triage, = self.triages()
        self.finish(triage, self.batch_actions(triage, 'ask_owner'))
        self.tick()
        answered = self.answer_triage(triage, {'q-a': 'Answer A', 'q-b': 'Answer B'})
        self.finish(answered, self.batch_actions(answered, 'restage'))
        return answered

    def holding_children(self):
        return [row for row in self.ledger.tasks.all()
                if row['request']['inputs'].get('holding_entry_id')]

    def test_p4_deferred_second_owner_round_preserves_all_scoped_answers(self):
        self.add('a', incoming('a', 'conv-a'))
        self.tick()
        row, = self.triages()
        for number in (1, 2, 3):
            action = self.action(row, 'ask_owner')
            action['question']['id'] = 'q-' + str(number)
            self.finish(row, [action])
            if number == 1:
                self.tick()
            else:
                with patch.object(self.holding, '_boundaries', side_effect=RuntimeError('synthetic failure')):
                    self.tick()
                self.assertNotIn('triage_applied', self.ledger.tasks.get(row['id'])['data'])
            row = self.answer_triage(row, {'q-' + str(number): 'Answer ' + str(number),
                                          'unrelated': 'Must not leak'})
        self.finish(row, [self.action(row)])
        self.tick()
        self.assertEqual(len(self.holding_children()), 1)
        child, = self.holding_children()
        self.assertEqual(child['request']['inputs']['user_answers'], [
            {'answers': {'q-' + str(number): 'Answer ' + str(number)}} for number in (1, 2, 3)])
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.holding_children()), 1)

    def test_p2b_observation_failure_defers_only_its_answered_item(self):
        answered = self.answered_batch()
        source = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', source['revision'], source['state'], {
            **source['data'], 'mailbox_history': {'messages': ['synthetic malformed history']}})
        self.tick()
        self.assertEqual(len(self.holding_children()), 1)
        child, = self.holding_children()
        self.assertEqual(child['request']['inputs']['thread_id'], 'conv-b')
        self.assertEqual(child['request']['inputs']['user_answers'], [{'answers': {'q-b': 'Answer B'}}])
        automation.parent_gate(child['request'], self.ledger.tasks)
        for minute in (10, 20, 30):
            self.tick(now=NOW + timedelta(minutes=minute))
        held = self.ledger.tasks.get(answered['id'])
        self.assertEqual(held['state'], 'held')
        self.assertTrue(held['data'].get('reason'))
        self.assertNotIn('triage_applied', held['data'])
        automation.parent_gate(child['request'], self.ledger.tasks)
        source = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', source['revision'], source['state'], {
            k: v for k, v in source['data'].items() if k != 'mailbox_history'})
        self.tick(now=NOW + timedelta(days=1))
        retry = self.triages()[-1]
        entry, = retry['request']['inputs']['holding_entries']
        self.assertEqual(entry['task_id'], 'a')
        self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [{'answers': {'q-a': 'Answer A'}}])
        self.finish(retry, [self.action(retry)])
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.holding_children()), 2)
        child = next(c for c in self.holding_children() if c['request']['inputs']['thread_id'] == 'conv-a')
        self.assertEqual(child['request']['inputs']['user_answers'], [{'answers': {'q-a': 'Answer A'}}])

    def test_p3_application_error_releases_only_failed_answered_item(self):
        from managed.thread_staging import build_inbound_request
        answered = self.answered_batch()
        def fail_a(message_id, *args, **kwargs):
            if message_id == '<a@example.invalid>':
                raise ValueError('synthetic gate failure')
            return build_inbound_request(message_id, *args, **kwargs)
        with patch('managed.thread_staging.build_inbound_request', side_effect=fail_a):
            self.tick()
        held = self.ledger.tasks.get(answered['id'])
        self.assertEqual(held['state'], 'held')
        self.assertTrue(held['data'].get('reason'))
        child, = self.holding_children()
        self.assertEqual(child['request']['inputs']['thread_id'], 'conv-b')
        self.assertEqual(child['request']['inputs']['user_answers'], [{'answers': {'q-b': 'Answer B'}}])
        self.assertFalse(self.ledger.tasks.owner_questions(correspondence_only=False))
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 0)
        self.tick(now=NOW + timedelta(days=1))
        retry = self.triages()[-1]
        entry, = retry['request']['inputs']['holding_entries']
        self.assertEqual(entry['task_id'], 'a')
        self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [{'answers': {'q-a': 'Answer A'}}])
        self.finish(retry, [self.action(retry)])
        self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(len(self.holding_children()), 2)

    def test_p1b_deferred_open_questions_are_excluded_from_daily_triage(self):
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'), owner='contact-b')
        self.tick()
        triage, = self.triages()
        self.finish(triage, self.batch_actions(triage, 'ask_owner'))
        source = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', source['revision'], source['state'], {
            **source['data'], 'mailbox_history': {'messages': ['synthetic malformed history']}})
        self.add('c', incoming('c', 'conv-c'))
        for day in (1, 2):
            self.tick(now=NOW + timedelta(days=day))
        later, = self.triages()[1:]
        self.assertEqual([e['task_id'] for e in later['request']['inputs']['holding_entries']], ['c'])
        self.assertEqual(sum(q[2] for q in self.ledger.tasks.owner_questions(correspondence_only=False)), 2)

    def test_held_answer_continuation_returns_answers_without_application(self):
        answered = self.answered_batch()
        row = self.ledger.tasks.get(answered['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {
            **row['data'], 'reason': 'Synthetic worker hold'})
        self.tick(now=NOW + timedelta(days=1))
        retry = self.triages()[-1]
        self.assertNotEqual(retry['id'], answered['id'])
        self.assertEqual(len(retry['request']['inputs']['holding_entries']), 2)
        for entry in retry['request']['inputs']['holding_entries']:
            self.assertEqual(self.evidence(entry['source_inputs'])['user_answers'], [
                {'answers': {'q-' + entry['task_id']: 'Answer ' + entry['task_id'].upper()}}])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 0)

    def test_sqlite_operational_errors_retry_three_times(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        with patch('managed.thread_staging.build_inbound_request', side_effect=sqlite3.OperationalError('synthetic lock')):
            for attempt in (1, 2, 3):
                self.tick()
                row = self.ledger.tasks.get(triage['id'])
                self.assertEqual(row['state'], 'approved' if attempt < 3 else 'held')
                self.assertEqual(row['data']['triage_application_attempts'], attempt)
        self.assertTrue(row['data']['reason'])

    def test_skipped_restage_has_no_per_item_parent_authority(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        source = self.ledger.tasks.get('held-reply')
        self.ledger.tasks.update(source['id'], source['revision'], 'held', {
            **source['data'], 'result': {**source['data']['result'], 'report': 'Synthetic changed source'}})
        self.tick()
        parent = self.ledger.tasks.get(triage['id'])
        self.assertTrue(parent['data']['triage_applied'])
        entry, = parent['request']['inputs']['holding_entries']
        child = {'kind': 'reply', 'inputs': {'holding_entry_id': entry['entry_id'],
            'checkpoint_artifacts': entry['artifacts'], 'previous_result': entry['previous_result']}}
        with self.assertRaisesRegex(ValueError, 'exact triage PASS'):
            self.holding.parent_gate(child, parent)

    def test_held_answer_recovery_error_does_not_block_healthy_triage(self):
        answered = self.answered_batch()
        row = self.ledger.tasks.get(answered['id'])
        self.ledger.tasks.update(row['id'], row['revision'], 'held', {
            **row['data'], 'reason': 'Synthetic worker hold'})
        broken = copy.deepcopy(answered['request'])
        broken['id'] = 'synthetic-broken-answer'
        broken['inputs']['automation_parent']['task_id'] = 'synthetic-missing-parent'
        queued = self.ledger.tasks.add(broken)
        self.ledger.tasks.update(queued['id'], queued['revision'], 'held', {'reason': 'Synthetic invalid parent'})
        result = self.tick(now=NOW + timedelta(days=1))
        self.assertEqual(result['phase_incomplete'], 1)
        broken_row = self.ledger.tasks.get(broken['id'])
        self.assertIn('Invalid holding answer chain', broken_row['data']['triage_answer_release_error'])
        errors = len(self.ledger.connector_errors)
        for minute in (1, 2):
            result = self.tick(now=NOW + timedelta(days=1, minutes=minute))
            self.assertEqual(result['phase_incomplete'], 0)
            self.assertEqual(len(self.ledger.connector_errors), errors)
            self.assertEqual(self.ledger.tasks.get(broken['id'])['revision'], broken_row['revision'])
        retry = self.triages()[-1]
        self.assertEqual(retry['state'], 'queued')
        self.assertEqual(len(retry['request']['inputs']['holding_entries']), 2)
        for entry in retry['request']['inputs']['holding_entries']:
            self.assertTrue(self.evidence(entry['source_inputs'])['user_answers'])

    def test_handoff_ready_and_verified_triages_are_never_held(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        reviewed = self.ledger.tasks.get(triage['id'])['data']
        for state in ('handoff-ready', 'verified'):
            with self.subTest(state=state):
                row = self.ledger.tasks.get(triage['id'])
                self.ledger.tasks.update(row['id'], row['revision'], state, reviewed)
                with patch.object(self.holding, '_boundaries', side_effect=RuntimeError('synthetic failure')):
                    for _ in range(4): self.tick()
                row = self.ledger.tasks.get(triage['id'])
                self.assertEqual(row['state'], state)
                item, = row['data']['triage_items'].values()
                self.assertEqual(item['state'], 'held')
                self.assertTrue(item['reason'])

    def test_slice_rollbacks_are_bounded_and_preserve_committed_siblings(self):
        from managed.thread_staging import build_inbound_request
        from managed.tick import Tick
        self.add('a', incoming('a', 'conv-a'))
        self.add('b', incoming('b', 'conv-b'))
        self.tick()
        triage, = self.triages()
        self.finish(triage, self.batch_actions(triage, 'restage'))
        state = self.holding._read(self.ledger.tasks, self.holding.KEY)
        entries = self.holding._pool(self.ledger, state, self.cfg, self.root, NOW)
        failing = triage['request']['inputs']['holding_entries'][1]['message_id']
        clock = [0]
        tick = Tick(seconds=60, clock=lambda: clock[0])
        tick.bind(self.ledger)
        tick.current = 'reply-holding'
        tick.reserve('reply-holding', 10, dedicated=True, hold=False)
        def build(message_id, *args, **kwargs):
            if message_id == failing: clock[0] = 11
            return build_inbound_request(message_id, *args, **kwargs)
        with patch('managed.thread_staging.build_inbound_request', side_effect=build) as calls:
            for attempt in (1, 2, 3):
                clock[0] = 0
                self.assertFalse(self.holding._apply(self.ledger, entries, self.cfg, self.root, 'b'*40, NOW))
                self.assertEqual(len(self.holding_children()), 1)
                row = self.ledger.tasks.get(triage['id'])
                self.assertEqual(row['data']['triage_slice_rollbacks'], attempt)
                automation.parent_gate(self.holding_children()[0]['request'], self.ledger.tasks)
            self.assertEqual(calls.call_count, 4)
        self.assertEqual(row['state'], 'held')
        self.assertTrue(row['data']['reason'])
        self.assertNotIn('triage_application_error', row['data'])
        self.assertFalse(tick.exhausted)

    def test_disabled_staging_counters_are_unknown_with_retained_escalations(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        child = self.holding_children()[0]
        self.ledger.tasks.update(child['id'], child['revision'], 'held', {'reason': 'Synthetic repeat hold'})
        self.observe([self.message])
        self.tick()
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)
        self.cfg['triage']['enabled'] = False
        counts = self.tick()
        self.assertEqual(counts['phase_incomplete'], 0)
        self.assertTrue(all(value is None for key, value in counts.items() if key != 'phase_incomplete'))
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)

    def test_allowed_reply_refusal_restages_and_delivery_removes_invitation(self):
        self.write('refusals', {'refusals': [{'id': 'refusal', 'active': True,
            'emails': ['author@example.invalid'], 'name': 'Professor Synthetic',
            'scope': 'collaboration-invitations', 'allows_replies': True}]})
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        child = self.ledger.tasks.all()[-1]
        self.assertEqual(child['kind'], 'reply')
        # Delivery's existing #43 gate strips the introduction permission from
        # the fresh thread evidence; a proposed invitation is rejected.
        from managed.delivery import _revision_recipient_preflight, REFUSAL_INVITATION_BLOCKER
        packet = {'to': ['author@example.invalid'], 'cc': [],
                  'body': 'The checked argument is attached. Try https://mathesis-omega-research.apps.chrono-ai.fun/ .'}
        with self.assertRaisesRegex(ValueError, REFUSAL_INVITATION_BLOCKER):
            _revision_recipient_preflight(packet, self.root, 'reply')
        packet['body'] = 'The checked argument is attached.'
        _revision_recipient_preflight(packet, self.root, 'reply')


use_example_config()
