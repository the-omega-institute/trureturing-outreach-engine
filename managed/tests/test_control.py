import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from fixture_config import test_config
from managed import control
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


if __name__ == '__main__':
    unittest.main()
