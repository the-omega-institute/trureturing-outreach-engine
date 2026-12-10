"""Synthetic register, native-policy and coordinator integration acceptance."""
import copy
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from managed import automation, automation_order, control, engagements as e, exceptions, maintenance, registry
from managed.queue import GateError
from managed.tasks import Tasks
from automation_fixtures import completed, guard, row, seed
from test_tasks import use_fixture_workflow_revisions

NOW = datetime(2026, 12, 10, 12, tzinfo=timezone.utc)


def citation(identity='cite-a', **fields):
    return {'id': identity, 'kind': 'request', 'contact_ids': ['contact-a'],
            'citing_party': 'Synthetic correspondent', 'citing_work': 'Synthetic work',
            'cited_item': 'result-synthetic', 'status': 'requested', 'ball': 'us',
            'waiting_since': '2026-12-07', 'deadline': None, 'deadline_evidence': None,
            'evidence': ['synthetic:inbound'], 'next_action': 'Provide the citable address',
            'updated_at': '2026-12-10T00:00:00Z', **fields}


def collaboration(identity='collab-a', **fields):
    common = citation(identity)
    for key in ('kind', 'citing_party', 'citing_work', 'cited_item'):
        del common[key]
    return {**common, 'title': 'Synthetic joint note', 'our_part': 'Check lemma',
            'their_part': 'Check examples', 'authorship': 'Undecided', 'shared_location': '',
            'status': 'active', 'last_inbound_at': None, 'last_outbound_at': None, **fields}


class EngagementTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'tables').mkdir()
        self.write('contacts', {'contacts': [
            {'id': 'contact-a', 'email': 'a@example.invalid', 'name': 'Synthetic A'},
            {'id': 'contact-b', 'email': 'b@example.invalid', 'name': 'Synthetic B'}]})
        self.write('refusals', {'refusals': []})
        self.write('positive', {'entries': []})
        self.write('decisions', {})
        self.write('threads', {'lines': []})
        self.write('submissions', {'schema_version': 1, 'updated_on': '2026-12-10',
                   'scope': 'independent-team', 'verification': {'mailbox_check': 'saved-evidence-only'}, 'papers': []})

    def write(self, name, data):
        (self.root / 'tables' / (name + '.json')).write_text(json.dumps(data))

    def table(self, name, rows):
        self.write(name, {'schema_version': 1, name: rows})

    def task(self, identity, owner='contact-a', **inputs):
        return {'id': identity, 'kind': 'reply', 'owner': owner, 'state': 'queued',
                'request': {'inputs': inputs}, 'data': {}}

    def test_absent_tables_are_empty_without_writes(self):
        before = set((self.root / 'tables').iterdir())
        self.assertEqual(e.validate(self.root), {'citations': 0, 'collaborations': 0})
        self.assertEqual(e.health(self.root, NOW)['items'], [])
        self.assertEqual(e.ordered([self.task('old'), self.task('new')], self.root, NOW),
                         [self.task('old'), self.task('new')])
        self.assertEqual(set((self.root / 'tables').iterdir()), before)

    def test_valid_tables_and_published_citation_without_contacts(self):
        self.table('citations', [citation(), citation('cite-public', kind='published', contact_ids=[], ball='none')])
        self.table('collaborations', [collaboration()])
        self.assertEqual(e.validate(self.root), {'citations': 2, 'collaborations': 1})

    def test_bad_shapes_enums_dates_references_and_missing_fields(self):
        for fields in ({'kind': 'other'}, {'status': 'sent'}, {'ball': 'owner'},
                       {'deadline': '2026-12-11'}, {'waiting_since': '2026-02-29'},
                       {'waiting_since': None}, {'updated_at': 'yesterday'},
                       {'updated_at': '2026-12-10T00:00:00+01:99'},
                       {'contact_ids': ['missing']}, {'contact_ids': 'contact-a'},
                       {'evidence': []}):
            with self.subTest(fields=fields):
                self.table('citations', [citation(**fields)])
                with self.assertRaises(GateError): e.validate(self.root)
        for key in citation():
            value = citation(); del value[key]
            self.table('citations', [value])
            with self.subTest(missing=key), self.assertRaises(GateError): e.validate(self.root)

    def test_duplicate_id_and_version_rejected(self):
        self.table('citations', [citation(), citation()])
        with self.assertRaises(GateError): e.validate(self.root)
        self.write('citations', {'schema_version': True, 'citations': []})
        with self.assertRaises(GateError): e.validate(self.root)

    def test_collaboration_fields_and_timestamps_are_validated(self):
        for fields in ({'status': 'accepted'}, {'last_inbound_at': 'bad'}, {'authorship': []}):
            self.table('collaborations', [collaboration(**fields)])
            with self.assertRaises(GateError): e.validate(self.root)

    def test_urgency_tiers_dates_kind_and_waiting_tiebreaks(self):
        rows = [collaboration(), citation('fresh', waiting_since='2026-12-09'),
                citation('older'), citation('near', deadline='2026-12-17'),
                collaboration('late', deadline='2026-12-09'), citation('theirs', ball='them')]
        order = sorted(rows, key=lambda r: e.urgency(r, NOW))
        self.assertEqual([r['id'] for r in order], ['late', 'near', 'older', 'fresh', 'collab-a', 'theirs'])
        self.assertEqual(e.urgency(citation(deadline='2026-12-18'), NOW)[0], 1)

    def test_owner_and_thread_scope_and_effective_inputs(self):
        self.table('citations', [citation(thread_id='thread-a', conversation_id='thread-a')])
        tasks = [self.task('matching', thread_id='thread-a'), self.task('other', thread_id='thread-b'),
                 self.task('copied', owner='contact-b', thread_id='thread-a', owner_ids=['contact-a'])]
        tasks[1]['data']['thread_inputs'] = {'thread_id': 'thread-a'}
        keys = e.keys(tasks, self.root, NOW)
        self.assertEqual(keys['matching'][0], 1)
        self.assertEqual(keys['other'][0], 1)
        self.assertEqual(keys['copied'][0], 2)
        tasks[1]['data']['thread_inputs']['thread_id'] = 'thread-b'
        self.assertEqual(e.keys(tasks, self.root, NOW)['other'][0], 2)

    def test_scheduling_projection_excludes_correspondence_and_artifact_content(self):
        task = self.task('reply', thread_id='thread-a', instructions='synthetic private instructions')
        task['data']['result'] = {'report': 'synthetic private report', 'packet': {
            'conversationId': 'thread-a', 'body': 'synthetic private body', 'attachments': ['synthetic bytes']}}
        projected = json.dumps(e._scope(task))
        self.assertNotIn('private', projected)
        self.assertNotIn('attachments', projected)
        self.assertIn('thread-a', projected)

    def test_automation_continuation_hook_keeps_budget_and_priority(self):
        self.table('citations', [citation(contact_ids=['contact-b'], deadline='2026-12-11', deadline_evidence='synthetic:deadline')])
        tasks = Tasks(self.root / 'tasks.sqlite3', clock=lambda: NOW.timestamp())
        self.addCleanup(tasks.close)
        ledger = SimpleNamespace(tasks=tasks, save=Mock())
        rows = [row('ordinary', 'reply', 'bounced', data=completed('ordinary')),
                row('urgent', 'reply', 'bounced', data=completed('urgent'))]
        rows[0]['owner'] = rows[0]['request']['owner'] = 'contact-a'
        rows[1]['owner'] = rows[1]['request']['owner'] = 'contact-b'
        seed(tasks, rows)
        cfg = {'paused': False, 'kinds': {'shortnote': False}, 'automation': {
            'enabled': True, 'max_new_tasks_per_tick': 1, 'max_revisions': 3}}
        automation.reconcile(ledger, cfg, self.root, revision='b' * 40)
        self.assertTrue(tasks.get('urgent')['data'].get('continuation_id'))
        self.assertFalse(tasks.get('ordinary')['data'].get('continuation_id'))

    def test_automation_priority_and_fair_turn_still_precede_hint(self):
        bounce = row('bounce', 'reply', 'bounced', data=completed('bounce'))
        held = guard('held', 'reply')
        held['engagement_urgency'] = [0, 0, 1, 1]
        tasks = Tasks(self.root / 'tasks.sqlite3', clock=lambda: NOW.timestamp())
        self.addCleanup(tasks.close)
        ledger = SimpleNamespace(tasks=tasks)
        schedule = automation_order.plan(ledger, [held, bounce], automation.submission_rounds(), 3)
        self.assertEqual(schedule['order'], ['bounce', 'held'])

    def test_queued_reply_positions_reorder_without_moving_other_lanes(self):
        self.table('citations', [citation(contact_ids=['contact-b'])])
        rows = [self.task('ordinary'), {**self.task('note'), 'kind': 'shortnote'}, self.task('urgent', 'contact-b')]
        ordered = e.reorder_queued(e.annotate(rows, self.root, NOW))
        self.assertEqual([r['id'] for r in ordered], ['urgent', 'note', 'ordinary'])
        dispatched = control.dispatch_order(e.annotate(rows, self.root, NOW))
        self.assertEqual([r['id'] for r in dispatched if r['kind'] == 'reply'], ['urgent', 'ordinary'])
        rows[0]['request']['inputs']['automation_parent'] = {'task_id': 'reviewed-parent'}
        dispatched = control.dispatch_order(e.annotate(rows, self.root, NOW))
        self.assertEqual([r['id'] for r in dispatched if r['kind'] == 'reply'], ['ordinary', 'urgent'])

    def test_holding_order_uses_owner_and_conversation(self):
        self.table('citations', [citation(contact_ids=['contact-b'], conversation_id='thread-b')])
        entries = [{'entry_id': 'old', 'owner': 'contact-a', 'conversation': 'thread-a'},
                   {'entry_id': 'due', 'owner': 'contact-b', 'conversation': 'thread-b'}]
        self.assertEqual([r['entry_id'] for r in e.holding_order(entries, self.root, NOW)], ['due', 'old'])

    def test_held_owner_recovery_applies_urgency_before_the_existing_cap(self):
        from managed import delivery, owner_drafts, recheck
        self.table('citations', [citation(contact_ids=['contact-b'])])
        rows = [self.task('ordinary-' + str(i)) for i in range(5)] + [self.task('due', 'contact-b')]
        for item in rows:
            item.update(revision=0, state='held', data={'hold_reason': 'Synthetic newer inbound'})
        tasks = SimpleNamespace(clock=lambda: NOW.timestamp())
        ledger = SimpleNamespace(tasks=tasks, save=Mock())
        selected = []
        def select(tasks, config, rows):
            selected.extend(row['id'] for row in rows)
            return {'edits': [], 'faults': []}
        with patch.object(owner_drafts, 'held_rows', return_value=rows), \
             patch.object(owner_drafts, 'defer_held'), patch.object(owner_drafts, 'select', side_effect=select), \
             patch.object(recheck, 'due', return_value=True):
            delivery._recover_held_owner_drafts(ledger, {'kinds': {'reply': True}}, self.root,
                                                None, {'block_all': False}, set())
        self.assertEqual(selected, ['due', 'ordinary-0', 'ordinary-1', 'ordinary-2'])
        self.assertEqual(len(selected), owner_drafts.RECOVERY_LIMIT)

    def test_compact_tick_status_includes_overdue_counts_and_ids(self):
        self.table('citations', [citation()])
        tasks = Tasks(self.root / 'status.sqlite3', clock=lambda: NOW.timestamp())
        self.addCleanup(tasks.close)
        with patch.object(control, 'ROOT', self.root), patch('managed.pipeline.status', return_value={}):
            result = control.status_summary(tasks, {'paused': False})
        self.assertEqual(result['overdue_engagements']['counts']['citations'], 1)
        self.assertEqual(result['overdue_engagements']['items'], [{'table': 'citations', 'id': 'cite-a'}])

    def test_render_integrates_views_and_checks_staleness(self):
        self.table('citations', [citation(citing_work='A | B\n<synthetic>')])
        self.table('collaborations', [collaboration()])
        registry.render(self.root)
        registry.render(self.root, check=True)
        text = (self.root / 'tables/CITATIONS.md').read_text()
        self.assertIn('4 ·', text)
        self.assertIn('A &#124; B<br>&lt;synthetic&gt;', text)
        self.assertIn('5 ·', (self.root / 'tables/COLLABORATIONS.md').read_text())
        (self.root / 'tables/CITATIONS.md').write_text('stale')
        with self.assertRaisesRegex(GateError, 'CITATIONS'): registry.render(self.root, check=True)

    def test_legacy_views_remain_valid_before_optional_tables_arrive(self):
        registry.render(self.root)
        for name in ('CITATIONS', 'COLLABORATIONS'):
            (self.root / 'tables' / (name + '.md')).unlink()
        actions = self.root / 'tables/ACTIONS.md'
        actions.write_text(actions.read_text().replace('- [表 4 · 引用与可引用地址](CITATIONS.md)\n'
            '- [表 5 · 合作项目](COLLABORATIONS.md)\n\n', ''))
        with patch.object(e, 'call_native', side_effect=AssertionError('Legacy checks need no new binary')):
            registry.render(self.root, check=True)
            self.assertEqual(e.validate(self.root), {'citations': 0, 'collaborations': 0})
            self.assertEqual(e.health(self.root, NOW)['items'], [])

    def test_health_boundaries_ids_only_and_exception_lines(self):
        self.table('citations', [citation(), citation('fresh', waiting_since='2026-12-08'),
                                citation('near', waiting_since='2026-12-10', deadline='2026-12-17', deadline_evidence='synthetic:deadline')])
        self.table('collaborations', [collaboration(waiting_since='2026-12-06'), collaboration('fresh-joint')])
        health = e.health(self.root, NOW)
        self.assertEqual(health['counts'], {'citations': 2, 'collaborations': 1})
        self.assertNotIn('Synthetic', json.dumps(health))
        inventory = exceptions.inventory({}, self.root, now=NOW)
        text = exceptions.render(inventory, 'text')
        self.assertIn('engagements cite-a:', text)
        self.assertIn('engagements collab-a:', text)
        self.assertNotIn('Synthetic', text)

    def test_evidence_patch_add_update_replay_and_failure_before_writes(self):
        changes = {'citations': [citation()], 'collaborations': [collaboration()]}
        e.patch(changes, self.root, apply=False)
        self.assertFalse((self.root / 'tables/citations.json').exists())
        e.patch(changes, self.root, apply=True)
        before = {p: p.read_bytes() for p in (self.root / 'tables').iterdir()}
        e.patch(changes, self.root, apply=True)
        self.assertEqual(before, {p: p.read_bytes() for p in before})
        invalid = copy.deepcopy(changes); invalid['collaborations'][0]['ball'] = 'invalid'
        with self.assertRaises(GateError): e.patch(invalid, self.root, apply=True)
        self.assertEqual(before, {p: p.read_bytes() for p in before})

    def test_registry_patch_extension_requires_incoming_evidence_and_replays(self):
        proposal = {'incoming_summary': 'Requested a citable address.', 'praise': [], 'refusal': None,
                    'new_contact': None, 'engagements': {'citations': [citation()]}}
        item = {'task_id': 'synthetic-task', 'recorded': True, 'registry_patch': proposal,
                'incoming': {'email': 'a@example.invalid', 'message_id': 'synthetic:inbound',
                             'evidence_ref': 'synthetic:inbound', 'at': '2026-12-10'}}
        registry.reconcile({'registry_updates': [item]}, root=self.root, apply=True)
        registry.reconcile({'registry_updates': [item]}, root=self.root, apply=True)
        self.assertEqual(e.validate(self.root)['citations'], 1)
        item['registry_patch']['engagements']['citations'][0]['evidence'] = ['synthetic:unrelated']
        result = registry.reconcile({'registry_updates': [item]}, root=self.root, apply=True)
        self.assertTrue(result['exceptions'])
        self.assertEqual(registry.read(self.root, 'citations')['citations'][0]['evidence'], ['synthetic:inbound'])

    def test_result_admission_accepts_and_validates_optional_register_proposals(self):
        task = self.task('reply')
        result = {'schema_version': 1, 'task_id': 'reply', 'outcome': 'hold',
                  'report': 'Synthetic checked hold.', 'packet': None, 'artifacts': [],
                  'routing': {'mail': 'none', 'questions': [], 'independent_submission': None},
                  'registry_patch': {'incoming_summary': 'Requested a citable address.',
                      'praise': [], 'refusal': None, 'new_contact': None,
                      'engagements': {'citations': [citation()]}}}
        control.validate_result(result, task)
        result['registry_patch']['engagements']['citations'][0]['deadline'] = '2026-12-11'
        with self.assertRaises(GateError): control.validate_result(result, task)

    def test_maintenance_inventory_allows_optional_absence_but_rejects_unknown(self):
        for name in maintenance.TABLES:
            if not (self.root / 'tables' / (name + '.json')).exists(): self.write(name, {})
        self.write('results', {'source_commit': 'a' * 40, 'results': []})
        self.write('projects', {'projects': []}); self.write('workspaces', {'workspaces': []})
        with patch.object(maintenance, 'ROOT', self.root), patch.object(maintenance, 'load_config', return_value={'paused': False}), \
             patch.object(maintenance, 'check_config'), patch.object(registry, 'validate', return_value={}), \
             patch('managed.submissions.counts', return_value={}):
            self.assertEqual(maintenance.check()['citations'], 0)
            self.table('citations', [citation()])
            self.assertEqual(maintenance.check()['citations'], 1)
            self.write('unknown', {})
            with self.assertRaisesRegex(ValueError, 'inventory'): maintenance.check()
