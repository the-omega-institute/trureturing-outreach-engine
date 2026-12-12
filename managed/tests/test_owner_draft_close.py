import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from managed import automation, control, delivery, owner_drafts
from managed.queue import Queue, canonical, digest
from managed.tasks import Tasks
from fixture_config import test_config
from test_tasks import Releases, request

KEY = 'synthetic-close-key'
SENT = '<later@example.invalid>'
PACKET = {'sender': 'owner@example.invalid', 'thread_id': 'thread-a',
          'to': ['peer@example.invalid'], 'cc': []}


class OwnerDraftCloseTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.remote = Releases()
        self.remote.ensure = lambda: None
        self.ledger = control.Ledger(self.remote, self.folder)
        self.tasks = self.ledger.tasks
        self.addCleanup(self.tasks.close)
        self.tasks.clock = lambda: 2_000_000_000
        row = self.tasks.add(request('draft', kind='reply'))
        self.row = self.tasks.update('draft', row['revision'], 'owner-draft', {
            'result': {'packet': PACKET}, 'owner_draft_status': 'draft-missing-not-sent',
            'draft_receipt': {'remote_id': 'saved', 'saved_at': '2026-01-01T12:00:00Z'},
            'carried_user_answers': [{'answer': 'synthetic'}]})
        self.box = Mock(spec=['verify_owner', 'message', 'drafts_folder_id',
                              'sent_message_by_internet_id', 'drafts_for'])
        self.box.verify_owner.return_value = PACKET['sender']
        self.box.drafts_folder_id.return_value = 'drafts'
        self.box.message.side_effect = HTTPError('synthetic', 404, 'missing', {}, None)
        self.sent = {'internetMessageId': SENT, 'isDraft': False, 'conversationId': 'thread-b',
                     'sentDateTime': '2026-01-01T12:01:00Z',
                     'from': {'emailAddress': {'address': PACKET['sender']}},
                     'ccRecipients': [{'emailAddress': {'address': 'PEER@example.invalid'}}]}
        self.box.sent_message_by_internet_id.return_value = self.sent

    def envelope(self, **changes):
        return control.sign_review({'schema_version': 1, 'task_id': 'draft', 'reason': 'Answered later',
                                    'request_hash': self.row['request_hash'], 'revision': self.row['revision'],
                                    'superseded_by': SENT, **changes}, KEY)

    def test_cli_and_replay(self):
        self.ledger.save(force=True)
        with patch.object(control, 'Releases', return_value=self.remote), \
             patch.object(control, 'load_config', return_value=test_config()), \
             patch.object(control, 'review_key', return_value=KEY), redirect_stdout(io.StringIO()) as output:
            control.main(['owner-draft-close', '--task', 'draft', '--superseded-by', SENT,
                          '--reason', 'Answered later'])
        asset = json.loads(output.getvalue())['asset']
        value = self.envelope()
        self.assertEqual(asset, 'owner-draft-close-' + digest(value) + '.json')
        self.assertEqual(json.loads(self.remote.assets[asset]), value)
        self.assertEqual(self.tasks.get('draft'), self.row)
        self.assertEqual(self.ledger.ingest(KEY, self.box), [])
        row = self.tasks.get('draft')
        self.assertEqual(row['state'], 'superseded')
        self.assertEqual(row['revision'], self.row['revision'] + 1)
        self.assertEqual(row['data'], {**self.row['data'],
            'superseded_by': {'evidence_ref': 'graph:sent:' + SENT, 'at': self.sent['sentDateTime']},
            'owner_draft_close': {'event_id': digest(value), 'observed_at': self.tasks.clock(),
                                  'reason': value['reason']}})
        self.remote.assets['owner-draft-close-replay.json'] = self.remote.assets[asset]
        self.assertEqual(self.ledger.ingest(KEY, self.box), [])
        self.assertEqual(self.tasks.get('draft'), row)
        self.assertEqual([tuple(r) for r in self.tasks.db.execute('SELECT * FROM control_events')],
                         [(digest(value), canonical(value))])
        self.box.message.assert_called_once_with('saved')
        self.box.sent_message_by_internet_id.assert_called_once_with(SENT)

    def test_invalid_controls_never_read_mailbox(self):
        for value in [{**self.envelope(), 'reason': 'tampered'}, self.envelope(reason=' '),
                      self.envelope(request_hash='f'*64), self.envelope(revision=0),
                      self.envelope(revision=True), self.envelope(superseded_by=''),
                      self.envelope(observed={'receipt_at': 1})]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                owner_drafts.close(self.tasks, value, KEY, self.box)
        for state, data in [('held', {}), ('owner-draft', {'owner_draft_status': 'present'}),
                            ('owner-draft', {'sent_receipt': {'remote_id': 'already-sent'}})]:
            row = self.tasks.get('draft')
            row = self.tasks.update('draft', row['revision'], state, {**self.row['data'], **data})
            with self.subTest(state=state, data=data), self.assertRaises(ValueError):
                owner_drafts.close(self.tasks, self.envelope(revision=row['revision']), KEY, self.box)
            self.assertEqual(self.tasks.get('draft'), row)
        self.assertFalse(self.box.mock_calls)

    def test_requires_fresh_matching_sent_and_absent_draft(self):
        for changes in [None, {'from': 'other@example.invalid'}, {'ccRecipients': []},
                        {'internetMessageId': 'different'}, {'isDraft': True},
                        {'sentDateTime': '2026-01-01T11:59:00Z'},
                        {'sentDateTime': '2026-01-01T13:00:00+01:00'}]:
            self.box.sent_message_by_internet_id.return_value = None if changes is None else {**self.sent, **changes}
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                owner_drafts.close(self.tasks, self.envelope(), KEY, self.box)
        self.box.sent_message_by_internet_id.return_value = self.sent
        self.box.message.side_effect = None
        self.box.message.return_value = {'id': 'saved', 'parentFolderId': 'drafts', 'isDraft': True}
        with self.assertRaisesRegex(ValueError, 'still present'):
            owner_drafts.close(self.tasks, self.envelope(), KEY, self.box)
        self.assertEqual(self.tasks.get('draft'), self.row)
        self.assertFalse(self.tasks.db.execute('SELECT 1 FROM control_events').fetchone())

    def test_ledger_receipt_times(self):
        cases = json.loads((Path(__file__).resolve().parents[2] / 'rust/parity/owner_draft_close.json').read_text())
        self.sent['sentDateTime'] = cases['sent']
        for index, case in enumerate(cases['cases']):
            with self.subTest(case=case['name']):
                path = self.folder / f'legacy-{index}.sqlite3'
                tasks = Tasks(path, clock=lambda: 1_767_225_000)
                self.addCleanup(tasks.close)
                task = 'legacy'
                row = tasks.add(request(task, kind='reply'))
                data = {**self.row['data'], 'draft_receipt': case['receipt']}
                row = tasks.update(task, row['revision'], 'owner-draft',
                                   {**data, 'draft_receipt': {'remote_id': 'replaced'}})
                for at in case['revisions']:
                    tasks.clock = lambda: at
                    row = tasks.update(task, row['revision'], 'owner-draft', data)
                if not case['revisions']:
                    # A legacy compacted history can lack the current receipt ID entirely.
                    tasks.db.execute('UPDATE tasks SET data=? WHERE id=?', (canonical(data), task))
                    row = tasks.get(task)
                if observations := case.get('observations'):
                    tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('owner-draft-observations', canonical(observations)))
                if event := case.get('event'):
                    queue = Queue(path, {'reply': control.workflow('reply')}, clock=lambda: event['at'])
                    self.addCleanup(queue.close)
                    queue.db.execute("INSERT INTO items VALUES(?,'sending',1,'reply','')", (task,))
                    queue.db.execute("""INSERT INTO attempts(item,key,transport,status,calls,policy_revision,authority)
                                        VALUES(?,'original','graph','sending',1,1,'{}')""", (task,))
                    queue._event(task, event['action'], event['data'])
                tasks.clock = lambda: 2_000_000_000
                value = self.envelope(task_id=task, revision=row['revision'], request_hash=row['request_hash'])
                if case['closes']:
                    owner_drafts.close(tasks, value, KEY, self.box)
                    closed = tasks.get(task)
                    self.assertEqual(closed['state'], 'superseded')
                    self.assertEqual(closed['data']['draft_receipt'], case['receipt'])
                else:
                    with self.assertRaisesRegex(ValueError, 'later than the draft receipt'):
                        owner_drafts.close(tasks, value, KEY, self.box)
                    self.assertEqual(tasks.get(task), row)
                    self.assertIsNone(tasks.db.execute('SELECT 1 FROM control_events').fetchone())

    def test_unreadable_mailbox_stays_retryable(self):
        control.stage(self.envelope(), 'owner-draft-close', self.remote, self.folder)
        missing = self.box.message.side_effect
        for failure in [TimeoutError(), KeyError(), HTTPError('synthetic', 403, 'forbidden', {}, None), OSError()]:
            self.box.message.side_effect = failure
            self.assertIn('mailbox read failed', self.ledger.ingest(KEY, self.box)[0]['error'])
            self.assertEqual(self.tasks.get('draft'), self.row)
            self.assertFalse(self.ledger.ingestion_receipts())
            self.assertFalse(control.ingest_rejections(self.tasks))
        self.box.message.side_effect = missing
        self.assertEqual(self.ledger.ingest(KEY, self.box), [])
        self.assertEqual(self.tasks.get('draft')['state'], 'superseded')

    def test_revision_changes_during_mailbox_read(self):
        def changed(_):
            self.tasks.update('draft', self.row['revision'], 'owner-draft', self.row['data'])
            return self.sent
        self.box.sent_message_by_internet_id.side_effect = changed
        with self.assertRaisesRegex(ValueError, 'revision changed'):
            owner_drafts.close(self.tasks, self.envelope(), KEY, self.box)
        self.assertEqual(self.tasks.get('draft')['state'], 'owner-draft')
        self.assertFalse(self.tasks.db.execute('SELECT 1 FROM control_events').fetchone())

    def test_ambiguous_close_by_conversation_removes_task_from_guard_and_listings(self):
        self.row = self.tasks.update('draft', self.row['revision'], 'owner-draft',
            {**self.row['data'], 'owner_draft_status': 'sent-ambiguous'})
        self.sent.update(conversationId='thread-a', ccRecipients=[])
        queue = Queue(self.folder / 'state.sqlite3', {'reply': control.workflow('reply')})
        self.addCleanup(queue.close)
        def conflicts():
            return delivery._send_conflicts(self.tasks, self.box, {'id': 'new', 'data': {}}, PACKET, queue)
        drafts = [{'id': 'saved', 'isDraft': True, 'toRecipients': PACKET['to']}]
        self.box.drafts_for.return_value = drafts
        self.assertEqual(conflicts()['task_ids'], ['draft'])
        self.box.drafts_for.return_value = []
        owner_drafts.close(self.tasks, self.envelope(), KEY, self.box)
        self.assertEqual(conflicts(), {'draft_ids': [], 'task_ids': []})
        self.box.drafts_for.return_value = drafts
        self.assertEqual(conflicts(), {'draft_ids': ['saved'], 'task_ids': []})
        work = automation.work(self.tasks, control.ROOT, test_config())
        for field in ('owner_drafts', 'owner_draft_exceptions', 'superseded_answer_continuations'):
            self.assertEqual(work[field], [])
