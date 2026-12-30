import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from fixture_config import test_config
from managed import control, local_run
from managed.queue import digest
from test_tasks import Releases, request


class FirstContactRederiveTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.remote = Releases()
        self.remote.ensure = lambda: None
        self.ledger = control.Ledger(self.remote, self.folder)
        self.tasks = self.ledger.tasks
        self.addCleanup(self.tasks.close)
        value = request('first-contact', kind='firstcontact')
        value['inputs'] = {'pipeline': {'recipient_group': 'posing-authors', 'note_task_id': 'note'}}
        row = self.tasks.add(value)
        self.row = self.tasks.update(row['id'], row['revision'], 'held', {'reason': 'Outdated address'})

    def command(self):
        self.ledger.save(force=True)
        with patch.object(control, 'Releases', return_value=self.remote), \
             patch.object(control, 'load_config', return_value=test_config()), \
             patch.object(control, 'review_key', return_value='synthetic-key'), \
             redirect_stdout(io.StringIO()) as output:
            control.main(['firstcontact-rederive', self.row['id'], '--reason', 'Registry supersession'])
        return json.loads(output.getvalue())

    def test_held_group_is_staged_and_ingested(self):
        other = self.tasks.add(request('other'))
        result = self.command()
        self.assertTrue(result['asset'].startswith('firstcontact-rederive-'))
        self.assertEqual(self.tasks.get(self.row['id'])['state'], 'held')
        self.assertEqual(self.ledger.ingest('synthetic-key'), [])
        current = self.tasks.get(self.row['id'])
        self.assertEqual(current['state'], 'superseded')
        self.assertEqual(current['data']['rederive_reason'], 'Registry supersession')
        self.assertEqual(current['data']['reason'], 'Outdated address')
        self.remote.assets['firstcontact-rederive-replay.json'] = self.remote.assets[result['asset']]
        self.assertEqual(self.ledger.ingest('synthetic-key'), [])
        self.assertEqual(self.tasks.get(self.row['id']), current)
        self.assertEqual(self.tasks.get(other['id']), other)

    def test_mailbox_effects_refused_at_staging_and_ingestion(self):
        envelope = json.loads(self.remote.assets[self.command()['asset']])
        for field in ('draft_intent', 'draft_receipt', 'sent_receipt', 'send_journal_quarantine',
                      'send_journal_retired', 'hold_kind', 'attempt'):
            with self.subTest(field=field):
                data = dict(self.row['data'])
                if field == 'attempt':
                    self.tasks.db.execute('CREATE TABLE attempts(item TEXT PRIMARY KEY)')
                    self.tasks.db.execute('INSERT INTO attempts VALUES(?)', (self.row['id'],))
                elif field == 'hold_kind':
                    data[field] = 'send-journal'
                elif field in ('send_journal_quarantine', 'send_journal_retired'):
                    data[field] = None
                else:
                    data[field] = {'id': 'synthetic'}
                # Keep the signed revision current to isolate each mailbox check.
                self.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?', (json.dumps(data), self.row['id']))
                with self.assertRaisesRegex(ValueError, 'mailbox'):
                    self.command()
                with self.assertRaisesRegex(ValueError, 'mailbox'):
                    control.rederive_firstcontact(self.tasks, envelope, 'synthetic-key')
                self.assertEqual(self.tasks.get(self.row['id']), {**self.row, 'data': data})
                self.assertFalse(self.tasks.db.execute('SELECT 1 FROM control_events').fetchone())

    def assert_journal_refusal(self, key, payload):
        envelope = json.loads(self.remote.assets[self.command()['asset']])
        self.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (key, json.dumps(payload)))
        with self.assertRaisesRegex(ValueError, 'mailbox'):
            self.command()
        with self.assertRaisesRegex(ValueError, 'mailbox'):
            control.rederive_firstcontact(self.tasks, envelope, 'synthetic-key')
        self.assertEqual(self.tasks.get(self.row['id']), self.row)
        self.assertFalse(self.tasks.db.execute('SELECT 1 FROM control_events').fetchone())

    def test_named_quarantine_blocks_rederive(self):
        self.assert_journal_refusal('send-journal-quarantine:synthetic',
                                    {'task_id': self.row['id'], 'validated': True})

    def test_unidentified_quarantine_blocks_rederive(self):
        self.assert_journal_refusal('send-journal-quarantine:synthetic',
                                    {'task_id': None, 'validated': False})

    def test_v1_retirement_without_task_marker_blocks_rederive(self):
        self.assert_journal_refusal('send-journal-resolved:synthetic',
                                    {'task_id': self.row['id'], 'validated': True, 'resolution': 'retired'})

    def test_v2_retirement_without_task_marker_blocks_rederive(self):
        self.assert_journal_refusal('send-journal-resolved:synthetic',
                                    {'task_id': None, 'validated': False, 'resolution': 'retired',
                                     'retired_task_ids': ['other', self.row['id']]})

    def test_replayed_journal_for_another_task_allows_rederive(self):
        payload = {'task_id': 'other', 'validated': True, 'resolution': 'replayed'}
        self.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                              ('send-journal-resolved:other', json.dumps(payload)))
        self.command()
        self.assertEqual(self.ledger.ingest('synthetic-key'), [])
        self.assertEqual(self.tasks.get(self.row['id'])['state'], 'superseded')

    def test_replayed_target_and_unrelated_quarantine_allow_rederive(self):
        self.tasks.db.executemany('INSERT INTO pipeline_state VALUES(?,?)', [
            ('send-journal-resolved:synthetic', json.dumps(
                {'task_id': self.row['id'], 'validated': True, 'resolution': 'replayed'})),
            ('send-journal-quarantine:other', json.dumps({'task_id': 'other', 'validated': True}))])
        self.command()
        self.assertEqual(self.ledger.ingest('synthetic-key'), [])
        self.assertEqual(self.tasks.get(self.row['id'])['state'], 'superseded')

    def test_bad_signature_or_changed_revision_has_no_effect(self):
        envelope = json.loads(self.remote.assets[self.command()['asset']])
        with self.assertRaisesRegex(ValueError, 'signature'):
            control.rederive_firstcontact(self.tasks, envelope, 'wrong-key')
        self.assertEqual(self.tasks.get(self.row['id']), self.row)
        updated = self.tasks.update(self.row['id'], self.row['revision'], 'held', {})
        with self.assertRaisesRegex(ValueError, 'revision'):
            control.rederive_firstcontact(self.tasks, envelope, 'synthetic-key')
        self.assertEqual(self.tasks.get(self.row['id']), updated)

    def test_other_states_are_refused(self):
        envelope = json.loads(self.remote.assets[self.command()['asset']])
        for state in ('awaiting-review', 'verified', 'awaiting-mailbox', 'sent', 'superseded'):
            with self.subTest(state=state):
                # Include a literal sent state even though current ledgers use verified.
                self.tasks.db.execute('UPDATE tasks SET state=? WHERE id=?', (state, self.row['id']))
                with self.assertRaisesRegex(ValueError, 'held'):
                    self.command()
                with self.assertRaisesRegex(ValueError, 'held'):
                    control.rederive_firstcontact(self.tasks, envelope, 'synthetic-key')
                self.assertEqual(self.tasks.get(self.row['id'])['state'], state)

    def test_held_legacy_or_wrong_kind_refused(self):
        for kind in ('reply', 'firstcontact'):
            value = request(kind, kind=kind)
            if kind == 'reply':
                value['inputs']['pipeline'] = {'recipient_group': 'posing-authors'}
            row = self.tasks.add(value)
            self.row = self.tasks.update(row['id'], row['revision'], 'held', {})
            with self.assertRaisesRegex(ValueError, 'grouped'):
                self.command()


class StagingRequeueTests(unittest.TestCase):
    def setUp(self):
        self.remote = Releases()
        self.remote.ensure = lambda: None
        self.ledger = control.Ledger(self.remote, self.enterContext(tempfile.TemporaryDirectory()))
        self.tasks = self.ledger.tasks
        self.addCleanup(self.tasks.close)
        self.key = 'synthetic-key'
        self.reason = 'Pinned sources are available again.'
        config = test_config()
        config['automation']['max_revisions'] = 3
        self.enterContext(patch.object(control, 'Releases', return_value=self.remote))
        self.enterContext(patch.object(control, 'load_config', return_value=config))
        self.enterContext(patch.object(control, 'review_key', return_value=self.key))
        value = request('invented-final', owner='result-invented', kind='shortnote')
        value.update(policy_revision='b' * 40, inputs={'result_id': 'invented', 'note_round': 'uplift',
                                                      'review_revisions': config['automation']['max_revisions']})
        row = self.tasks.add(value)
        self.result = {'schema_version': 1, 'task_id': row['id'], 'outcome': 'hold',
                       'report': 'Source staging incomplete: missing pinned file', 'artifacts': [], 'packet': None}
        self.row = self.tasks.update(row['id'], row['revision'], 'held', {
            'executor': 'local-codex', 'local_session_id': 'invented-session', 'result': self.result,
            'execution_history': [{'agent_id': 'agt_invented'}]})

    def command(self, reason=None):
        self.ledger.save(force=True)
        with redirect_stdout(io.StringIO()) as output:
            control.main(['requeue-held-staging', '--task', self.row['id'],
                          '--reason', self.reason if reason is None else reason])
        receipt = json.loads(output.getvalue())
        value = json.loads(self.remote.assets[receipt['asset']])
        self.assertEqual(receipt['asset'], 'staging-requeue-' + digest(value) + '.json')
        return value

    def envelope(self, **changes):
        return control.sign_review({
            'schema_version': 1, 'action': 'requeue-held-staging', 'task_id': self.row['id'],
            'revision': self.row['revision'], 'request_hash': self.row['request_hash'],
            'result_hash': digest(self.row['data']['result']), 'reason': self.reason, **changes,
        }, self.key)

    def test_signed_retry_preserves_final_round_and_archives_execution_once(self):
        value = self.command()
        self.assertEqual(value, self.envelope())
        self.assertEqual(self.tasks.get(self.row['id']), self.row)
        self.assertEqual(self.ledger.ingest(self.key), [])
        queued, = self.tasks.all()
        self.assertEqual(queued['state'], 'queued')
        self.assertEqual(queued['id'], self.row['id'])
        self.assertEqual(queued['request'], self.row['request'])
        self.assertEqual(queued['request_hash'], self.row['request_hash'])
        self.assertEqual(queued['revision'], self.row['revision'] + 1)
        self.assertEqual(queued['data'], {
            'execution_history': [*self.row['data']['execution_history'], self.row['data']],
            'execution_restart': 'operator-staging-' + digest(value)[:16]})
        # The local pool must be able to reconcile the old staged receipt.
        _, bindings = local_run._pool_selection(self.tasks, {'shortnote'},
                                               {'sandbox_pool': {'local_kinds': ['shortnote']}})
        self.assertEqual(bindings[queued['id']]['restart_sessions'], ['invented-session'])
        self.remote.assets['staging-requeue-copy.json'] = self.remote.assets[
            'staging-requeue-' + digest(value) + '.json']
        self.assertEqual(self.ledger.ingest(self.key), [])
        self.assertEqual(self.tasks.all(), [queued])
        event, = self.tasks.db.execute('SELECT id,payload FROM control_events')
        self.assertEqual((event[0], json.loads(event[1])), (digest(value), value))

    def test_replay_cannot_release_a_later_identical_staging_hold(self):
        first = self.command()
        self.assertEqual(self.ledger.ingest(self.key), [])
        queued = self.tasks.get(self.row['id'])
        held = self.tasks.update(queued['id'], queued['revision'], 'held',
                                 {**queued['data'], 'result': self.result})
        control.requeue_held_staging_task(self.ledger, first, self.key)
        self.assertEqual(self.tasks.get(held['id']), held)
        second = self.command()
        self.assertNotEqual(digest(second), digest(first))
        self.assertEqual(self.ledger.ingest(self.key), [])
        retry = self.tasks.get(held['id'])
        self.assertEqual(retry['request'], self.row['request'])
        self.assertEqual(retry['data']['execution_history'][-1], held['data'])
        self.assertEqual(retry['data']['execution_restart'], 'operator-staging-' + digest(second)[:16])

    def test_headline_identifies_a_remote_staging_hold(self):
        row = self.tasks.add(request('invented-remote', kind='research'))
        self.row = self.tasks.update(row['id'], row['revision'], 'held', {
            'agent_id': 'agt_synthetic', 'result': dict(self.result, task_id=row['id'],
                report='A pinned file could not be read.', headline='Source staging incomplete')})
        self.command()
        self.assertEqual(self.ledger.ingest(self.key), [])
        self.assertEqual(self.tasks.get(row['id'])['state'], 'queued')

    def test_rejects_other_holds_and_nonheld_states_at_both_boundaries(self):
        for state, result, data in [
            ('held', {'report': 'Proof needs another argument.'}, {}),
            ('held', {'report': 'Earlier: Source staging incomplete'}, {}),
            ('held', {'report': 'source staging incomplete'}, {}),
            ('held', {'report': 'Source staging unavailable: retry later'}, {}),
            ('held', {'outcome': 'completed'}, {}),
            ('held', {}, {'review': {'verdict': 'HOLD'}}),
            ('held', {}, {'hold_kind': 'family-hold'}),
            ('held', {}, {'note_chain': {'hold_reason': 'family-hold'}}),
            ('held', {}, {'draft_receipt': {'remote_id': 'invented-draft'}}),
            ('held', {}, {'delivery_attempt': {'id': 'invented-attempt'}}),
            ('failed', {}, {}),
        ]:
            with self.subTest(state=state, result=result, data=data):
                self.row = self.tasks.update(self.row['id'], self.row['revision'], state,
                                             {'result': {**self.result, **result}, **data})
                with self.assertRaises(ValueError):
                    self.command()
                with self.assertRaises(ValueError):
                    control.requeue_held_staging_task(self.ledger, self.envelope(), self.key)
                self.assertEqual(self.tasks.get(self.row['id']), self.row)
        self.assertFalse(self.tasks.db.execute('SELECT 1 FROM control_events').fetchone())
        self.assertFalse(any(name.startswith('staging-requeue-') for name in self.remote.assets))

    def test_revalidates_signed_binding_and_reason_before_any_write(self):
        with self.assertRaisesRegex(ValueError, 'reason'):
            self.command('  ')
        for value, message in [
            (self.envelope(request_hash='f' * 64), 'hash changed'),
            (self.envelope(revision=self.row['revision'] - 1), 'revision'),
            (self.envelope(result_hash='0' * 64), 'result'),
            (self.envelope(reason=' '), 'reason'),
            ({**self.envelope(), 'reason': 'Edited after signing'}, 'signature'),
            (self.envelope(action='shortnote-reopen'), 'signature'),
        ]:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                control.requeue_held_staging_task(self.ledger, value, self.key)
        self.assertEqual(self.tasks.get(self.row['id']), self.row)
        self.assertFalse(self.tasks.db.execute('SELECT 1 FROM control_events').fetchone())

    def test_newer_line_head_arriving_after_staging_blocks_ingest(self):
        self.command()
        successor = request('invented-later', owner='invented-other', kind='shortnote')
        successor['inputs'] = {'pipeline': {'result_id': 'invented'}}
        self.tasks.add(successor)
        errors = self.ledger.ingest(self.key)
        self.assertIn('head', errors[0]['error'])
        with self.assertRaisesRegex(ValueError, 'head'):
            self.command()
        self.assertEqual(self.tasks.get(self.row['id']), self.row)
        self.assertFalse(self.tasks.db.execute('SELECT 1 FROM control_events').fetchone())

    def test_explicit_continuation_needs_no_shared_result_id(self):
        child = request('invented-child', kind='shortnote')
        child['inputs'] = {'automation_parent': {'task_id': self.row['id'], 'purpose': 'revision'}}
        self.tasks.add(child)
        with self.assertRaisesRegex(ValueError, 'head'):
            self.command()

    def test_older_peers_and_unrelated_newer_notes_do_not_block_the_current_head(self):
        peer = request('invented-head', owner='invented-owner', kind='shortnote')
        peer['inputs'] = {'result_id': 'invented'}
        new = self.tasks.add(peer)
        self.row = self.tasks.update(new['id'], new['revision'], 'held', {
            'result': dict(self.result, task_id=new['id']), 'queue_order': 1})
        sibling = request('invented-sibling', owner=peer['owner'], kind='shortnote')
        sibling['inputs'] = {'result_id': 'invented-separate'}
        self.tasks.add(sibling)
        self.command()
        self.assertEqual(self.ledger.ingest(self.key), [])
        queued = self.tasks.get(new['id'])
        self.assertEqual((queued['state'], queued['queue_order']), ('queued', 1))

    def test_newer_thread_or_paper_task_supersedes_a_staging_hold(self):
        for kind, inputs in [('reply', {'thread_ref': {'thread_id': 'invented-thread'}}),
                             ('submission', {'paper': {'id': 'invented-paper'}})]:
            with self.subTest(kind=kind):
                original = request('invented-old-' + kind, kind=kind)
                row = self.tasks.add({**original, 'inputs': inputs})
                self.row = self.tasks.update(row['id'], row['revision'], 'held',
                                             {'result': dict(self.result, task_id=row['id'])})
                self.tasks.add({**original, 'id': 'invented-new-' + kind, 'inputs': inputs})
                with self.assertRaisesRegex(ValueError, 'head'):
                    control.requeue_held_staging_task(self.ledger, self.envelope(), self.key)

    def test_later_inbound_selection_covers_a_hydrated_research_hold(self):
        row = self.tasks.add(request('invented-hydrated', kind='research'))
        self.row = self.tasks.update(row['id'], row['revision'], 'held', {
            'thread_inputs': {'latest_inbound_message_id': '<invented@example.invalid>'},
            'result': dict(self.result, task_id=row['id'])})
        self.tasks.add({**request('invented-inbound', kind='research'),
                        'inputs': {'thread_ref': {'internetMessageIds': ['invented@example.invalid']}}})
        with self.assertRaisesRegex(ValueError, 'head'):
            self.command()


if __name__ == '__main__':
    unittest.main()
