"""Read-only inventory of historical reply selections on a synthetic snapshot."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from managed.tasks import Tasks
from test_tasks import request


class NoReplyRestageTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.snapshot = self.root / 'synthetic ?snapshot.sqlite3'
        self.tasks = Tasks(self.root / 'source.sqlite3')
        self.addCleanup(self.tasks.close)

    def add(self, state, record, *, owner='contact-a', kind='reply', data=None, **inputs):
        if record:
            inputs['thread_record'] = {'id': record, 'last_in': {'ROWID': 42},
                                       'correspondent': {'email': 'author@example.invalid'}}
        value = request('selection-' + str(len(self.tasks.all())), owner, kind)
        value['inputs'] = inputs
        row = self.tasks.add(value)
        return self.tasks.update(row['id'], row['revision'], state, data or {})

    def inspect(self):
        return subprocess.run([sys.executable, '-m', 'managed.control', 'no-reply-restages',
                               '--ledger', str(self.snapshot)], capture_output=True, text=True,
                              env={**os.environ, 'OUTREACH_PUBLIC_LOG': '1'})

    def test_counts_latest_failures_and_all_unresolved_holds_without_writing(self):
        self.add('held', 'history')
        self.add('held', 'history', thread_id='frozen', data={'thread_inputs': {'thread_id': None}})
        self.add('failed', 'history')
        self.add('failed', 'older-id', thread_ref={'thread_id': 'history'})
        self.add('failed', 'history', owner='contact-b')
        self.add('verified', 'history', kind='research')
        self.add('held', None, thread_ref={'inbound': True, 'internetMessageIds': ['<m@example.invalid>']})
        self.add('verified', None, thread_id='history')

        # A later terminal reply with just a registry reference retires the
        # failed selection, even if the old row was updated more recently.
        old = self.add('failed', 'replaced')
        self.add('verified', None, thread_ref={'thread_id': 'replaced'}, thread_id='resolved')
        self.tasks.update(old['id'], old['revision'], 'failed', {'reason': 'Synthetic retry'})
        self.add('failed', 'another')
        self.add('held', 'another')
        self.add('held', 'another', data={'thread_inputs': {'thread_id': 'resolved'}})
        self.add('failed', 'resolved', thread_id='graph-id')
        self.add('queued', 'pending')
        self.tasks.snapshot(self.snapshot)
        before = self.snapshot.read_bytes(), self.snapshot.stat().st_mtime_ns, set(self.root.iterdir())
        result = self.inspect()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, '')
        self.assertEqual(json.loads(result.stdout), {
            'read_only': True, 'coverage_checked': False, 'rows': [
                {'owner': 'contact-a', 'registry_thread': 'another', 'newest_failed': 0, 'held': 1},
                {'owner': 'contact-a', 'registry_thread': 'history', 'newest_failed': 1, 'held': 2},
                {'owner': 'contact-b', 'registry_thread': 'history', 'newest_failed': 1, 'held': 0},
            ]})
        self.assertEqual((self.snapshot.read_bytes(), self.snapshot.stat().st_mtime_ns,
                          set(self.root.iterdir())), before)

    def test_missing_or_uncheckpointed_snapshot_fails_without_disclosing_its_path(self):
        result = self.inspect()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.snapshot.exists())
        self.assertNotIn(self.snapshot.name, result.stderr)
        self.tasks.snapshot(self.snapshot)
        self.assertEqual(json.loads(self.inspect().stdout)['rows'], [])
        for suffix in ('-wal', '-journal'):
            sidecar = Path(str(self.snapshot) + suffix)
            sidecar.write_bytes(b'synthetic')
            result = self.inspect()
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, '')
            self.assertNotIn(self.snapshot.name, result.stderr)
            self.assertEqual(sidecar.read_bytes(), b'synthetic')
            sidecar.unlink()
