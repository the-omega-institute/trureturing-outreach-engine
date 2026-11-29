"""Offline regressions for the daily holding-pool judgment pass; synthetic mail only."""
import copy
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fixture_config import test_config, use_example_config
from managed import automation, control, lanes, mailbox
from managed.owner_todo import owner_todo
from managed.queue import digest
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


class HoldingTests(unittest.TestCase):
    def setUp(self):
        self.holding = importlib.import_module('managed.reply_holding')
        use_fixture_workflow_revisions(self)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'tables').mkdir()
        self.write('contacts', {'contacts': [
            {'id': 'contact-a', 'name': 'Professor Synthetic', 'email': 'author@example.invalid'},
            {'id': 'contact-b', 'name': 'Dr. Example', 'email': 'other@example.invalid'}]})
        for name, value in [('refusals', {'refusals': []}), ('threads', {'lines': []}),
                            ('decisions', {}), ('submissions', {'papers': []}),
                            ('results', {'results': []}), ('positive', {'entries': []})]:
            self.write(name, value)
        self.remote = Releases()
        (self.root / 'ledger').mkdir()
        self.ledger = control.Ledger(self.remote, self.root / 'ledger')
        self.addCleanup(self.ledger.tasks.close)
        self.ledger.tasks.clock = lambda: NOW.timestamp()
        self.cfg = test_config()
        self.cfg['triage'] = {'hour_utc': 1, 'max_items': 15}
        self.message = incoming()

    def write(self, name, value):
        (self.root / 'tables' / (name + '.json')).write_text(json.dumps(value))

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
        self.assertEqual(entry['previous_result'], old['data']['result'])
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
        self.assertEqual(inputs['previous_result'], old['data']['result'])
        self.assertEqual(inputs['checkpoint_artifacts'], old['data']['result']['artifacts'])
        self.assertIn('waited 3', inputs['instructions'])
        self.assertIn('missing file', inputs['instructions'])
        self.tick(now=NOW + timedelta(days=2))
        self.assertEqual(len(self.ledger.tasks.all()), 3)

    def test_restage_held_again_has_one_owner_entry_and_no_third_stage(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        child = self.ledger.tasks.all()[-1]
        self.ledger.tasks.update(child['id'], child['revision'], 'held', {
            'result': {**child['data'].get('result', {}), 'outcome': 'hold', 'report': 'Account access requires a person'},
            'reason': 'Account access requires a person'})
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
        self.holding.observe(self.ledger, [newer], self.cfg, now=NOW)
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
        self.holding.observe(self.ledger, [self.message], self.cfg, now=NOW)
        self.tick()
        self.assertEqual(len(self.triages()), 1)
        sent = {**incoming('sent', age=24), 'from': addr('owner@example.invalid'),
                'sentDateTime': (NOW - timedelta(hours=24)).isoformat()}
        self.holding.observe(self.ledger, [sent], self.cfg, now=NOW)
        self.tick()
        self.assertEqual(self.holding.counts(self.ledger.tasks)['stalled_conversations'], 0)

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
        self.holding.observe(self.ledger, [incoming(age=13)], self.cfg, now=NOW)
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
        self.holding.observe(self.ledger, [gated, self.message, incoming('auto', 'auto', sender='no-reply@example.invalid'),
                                          incoming('young', 'young', age=11), incoming('old', 'old', age=22*24)], self.cfg, now=NOW)
        self.tick()
        self.assertEqual(len(self.triages()), 0)
        self.assertEqual(self.holding.counts(self.ledger.tasks)['uncovered_gated_messages'], 1)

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
        history = {'messages': [{**self.message, 'date': self.message['receivedDateTime'], 'direction': 'incoming'}],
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
        self.holding.observe(self.ledger, [self.message], self.cfg, now=NOW)
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_newer_inbound_arriving_before_pass_invalidates_old_action(self):
        self.add()
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.holding.observe(self.ledger, [incoming('newer', age=1)], self.cfg, now=NOW)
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

    def test_task_scan_rotates_and_holds_old_evidence_beyond_lookback(self):
        self.cfg['holding_pool'] = {'max_tasks_per_tick': 1}
        for index in range(3):
            self.add('old-' + str(index), incoming(str(index), str(index), age=30*24+index))
        for _ in range(4):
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
        self.ledger.tasks.update(held['id'], held['revision'], 'held', {'reason': 'Owner decision required'})
        self.ledger.tasks.update(original['id'], original['revision'], 'superseded', {'successor': held['id']})
        self.tick()
        entry, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(entry['task_id'], held['id'])

    def test_gated_uncovered_count_includes_each_message_in_one_conversation(self):
        self.write('decisions', {'owner_controlled_threads': ['Professor Synthetic']})
        self.holding.observe(self.ledger, [self.message, incoming('older', age=90)], self.cfg, now=NOW)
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

    def test_uncovered_owner_placeholder_from_existing_thread_readback_is_excluded(self):
        draft = {**incoming('draft'), 'isDraft': True, 'from': addr('owner@example.invalid'),
                 'body': {'contentType': 'text', 'content': '[placeholder: owner choice]'}}
        self.holding.observe(self.ledger, [self.message, draft], self.cfg, now=NOW)
        self.tick()
        self.assertEqual(self.triages(), [])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['uncovered_gated_messages'], 1)

    def test_latest_task_participants_are_rechecked_without_waiting_for_scan_rotation(self):
        self.cfg['holding_pool']['max_tasks_per_tick'] = 1
        self.add('first')
        self.tick(now=NOW.replace(hour=0))
        message = {**self.message, 'ccRecipients': [addr('other@example.invalid')]}
        self.add('newer', message)
        self.write('decisions', {'owner_controlled_threads': ['Dr. Example']})
        # Keep the bounded history scan on the older task for this tick.
        saved = self.holding._read(self.ledger.tasks, self.holding.KEY)
        saved['scan_cursor'] = 0
        self.holding._write(self.ledger.tasks, self.holding.KEY, saved)
        self.tick()
        self.assertEqual(self.triages(), [])

    def test_large_triage_entries_use_verified_private_prompt_offload(self):
        message = {**self.message, 'body': {'contentType': 'text', 'content': 'Synthetic evidence. ' * 15000}}
        self.add(message=message)
        self.tick()
        triage, = self.triages()
        self.cfg['prompt_max_characters'] = 50000
        self.remote.preserve_task = lambda path, tag: self.remote.assets.update({path.name: path.read_bytes()})
        prompt = control.prepare_task_prompt(triage, self.remote, self.root, self.cfg)
        self.assertLessEqual(len(prompt), 50000)
        self.assertIn('OFFLOADED INPUTS', prompt)
        self.assertEqual(triage['data']['prompt_offload']['fields'], ['request.inputs.holding_entries'])

    def test_partial_pool_due_to_tick_budget_defers_action_application(self):
        self.add()
        self.tick()
        triage, = self.triages()
        reviewed = self.finish(triage, [self.action(triage)])
        saved = self.holding._read(self.ledger.tasks, self.holding.KEY)
        pool = self.holding._pool
        def partial(*args, **kwargs):
            pool(*args, **kwargs)
            return False
        with patch.object(self.holding, '_pool', side_effect=partial):
            self.holding._apply(self.ledger, saved, self.cfg, self.root, 'b' * 40, NOW)
        self.assertNotIn('triage_applied', self.ledger.tasks.get(reviewed['id'])['data'])
        self.assertEqual(len(self.ledger.tasks.all()), 2)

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
        with self.assertRaisesRegex(ValueError, 'exact current triage PASS'):
            automation.parent_gate(child['request'], self.ledger.tasks)

    def test_synthetic_inbound_owner_can_restage_through_normal_classification(self):
        self.add(owner='inbound-synthetic')
        self.tick()
        triage, = self.triages()
        self.finish(triage, [self.action(triage)])
        self.tick()
        self.assertEqual(self.ledger.tasks.all()[-1]['kind'], 'reply')


use_example_config()
