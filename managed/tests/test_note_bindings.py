"""Synthetic dispatch context binds note citations without reading snapshots."""
from contextlib import redirect_stderr
from io import StringIO
import json
from pathlib import Path
import sqlite3
import subprocess
import unittest
from unittest.mock import patch

from managed import control, local_run, source_notes
from managed.queue import canonical, digest
from test_sandbox_groups import GroupFixture
from test_tasks import request

UNAVAILABLE = {'scope': 'unavailable', 'entries': [], 'omitted': 0}
SOURCE_SENTENCE = ('using only entries from the supplied note_bindings field for note_sources. Use only\n'
                   'a completed note with an exact independent PASS and eligible final round.')
MISSING_SENTENCE = ('If a note\nthe letter or handoff needs is absent from note_bindings, do not read any control\n'
                    'snapshot or ledger asset; hold with a report that names the missing note.')


class NoteBindingsTests(GroupFixture, unittest.TestCase):
    def passed(self, name='note-fixture', owner='contact-fixture'):
        row = self.ledger.tasks.add(request(name, owner, 'shortnote'))
        result = {'outcome': 'completed', 'headline': 'A synthetic checked result', 'private_body': 'not projected'}
        binding = dict(task_id=name, workflow_hash=row['request']['workflow_hash'], result_hash=digest(result))
        return self.ledger.tasks.update(name, row['revision'], 'handoff-ready', {
            'result': result, 'review': {'verdict': 'PASS', 'reviewer': 'local-claude-loop', 'binding': binding}})

    def test_reply_local_run_receives_exact_bindings_read_only(self):
        note = self.passed()
        self.passed('unrelated', 'other-contact')
        for kind in ('reply', 'firstcontact', 'mathesis'):
            row = self.ledger.tasks.add(request(kind + '-fixture', note['owner'], kind))
            if kind == 'firstcontact':
                row['request']['inputs'].update(recipient_emails=[], to=[], cc=[], excluded_recipients=[])
            row['data']['mailbox_history'] = {'fixture': True}
            changes = self.ledger.tasks.db.total_changes
            self.ledger.tasks.db.execute('PRAGMA query_only=ON')
            with patch.object(local_run, 'gates'), patch('managed.pipeline.cache_note_coverage', side_effect=AssertionError):
                prepared = local_run.prepare(row, self.ledger, {})
            self.ledger.tasks.db.execute('PRAGMA query_only=OFF')
            self.assertEqual(self.ledger.tasks.db.total_changes, changes)
            entries = prepared['data']['note_bindings']['entries']
            self.assertEqual([(e['task_id'], e['result_hash']) for e in entries],
                             [(note['id'], digest(note['data']['result']))])
            self.assertEqual(prepared['request'], row['request'])
            self.assertNotIn('note_bindings', row['data'])
            for prompt in (local_run.prompt(prepared, {}, None),
                           control.prepare_task_prompt(prepared, None, None, {})):
                self.assertIn(canonical(prepared['data']['note_bindings']), prompt)
                self.assertIn(SOURCE_SENTENCE, prompt)
                self.assertIn(MISSING_SENTENCE, prompt)

    def test_reply_dispatch_persists_and_binds_prompt_context(self):
        self.cfg['kinds']['reply'] = True
        row = self.queue('reply-fixture', 'reply')
        note = self.passed(owner=row['owner'])
        self.tick()
        row = self.ledger.tasks.get(row['id'])
        self.assertEqual(row['state'], 'running', row['data'].get('reason'))
        self.assertEqual(row['data']['note_bindings']['entries'][0]['task_id'], note['id'])
        self.assertIn(canonical(row['data']['note_bindings']), row['data']['prompt'])
        self.assertIn(SOURCE_SENTENCE, row['data']['prompt'])
        self.assertIn(MISSING_SENTENCE, row['data']['prompt'])
        self.assertEqual(self.cma.admissions[0][1], row['data']['prompt'])

    def test_projection_omits_bodies_and_uses_existing_digest(self):
        note = self.passed()
        row = self.ledger.tasks.add(request('reply-fixture', note['owner'], 'reply'))
        captured = []
        native = source_notes.call_native

        def inspect(value, **kwargs):
            captured.append(value)
            return native(value, **kwargs)

        with patch.object(source_notes, 'call_native', side_effect=inspect):
            inventory = source_notes.note_bindings(self.ledger.tasks, row['id'])
        projected = captured[0]['tasks'][0]
        self.assertNotIn('not projected', canonical(captured))
        self.assertEqual(projected['_note_chain_projection']['result_hash'], digest(note['data']['result']))
        self.assertEqual(inventory['entries'][0]['result_hash'], digest(note['data']['result']))
        self.assertNotIn('replaceable', inventory['entries'][0])

    def test_delivery_metadata_projects_only_the_exact_note_version(self):
        note = self.passed()
        reply = self.ledger.tasks.add(request('reply-fixture', note['owner'], 'reply'))
        data = note['data']
        data['mathesis_delivery'] = {
            'phase': 'delivered', 'collection_envelope': {
                'result_hash': digest(data['result']),
                'metadata': {'paper': {'title': 'Synthetic title', 'doi': '10.9999/synthetic-note',
                                       'abstract': 'not projected'}}},
            'collected_paper': {'title': 'Synthetic title'}}
        note = self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
        entry = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries'][0]
        self.assertEqual(entry['doi'], '10.9999/synthetic-note')
        self.assertEqual(entry['title'], 'Synthetic title')
        data['mathesis_delivery']['envelope'] = {
            'result_hash': digest(data['result']),
            'metadata': {'paper': {'title': 'Historical title', 'doi': '10.9999/historical'}}}
        del data['mathesis_delivery']['collection_envelope']['metadata']['paper']['doi']
        note = self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
        entry = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries'][0]
        self.assertNotIn('doi', entry)
        self.assertEqual(entry['title'], 'Synthetic title')
        data['mathesis_delivery']['collection_envelope']['result_hash'] = '0' * 64
        self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
        entry = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries'][0]
        self.assertNotIn('doi', entry)
        self.assertNotIn('title', entry)

    def test_errors_are_advisory_count_only_and_canonical(self):
        row = self.queue('reply-fixture', 'reply')
        errors = (OSError(), subprocess.TimeoutExpired('synthetic', 1), ValueError(), TypeError(),
                  KeyError(), AttributeError(), sqlite3.OperationalError(), RecursionError(), OverflowError())
        for error in errors:
            with self.subTest(error=type(error)), redirect_stderr(StringIO()) as log, \
                    patch.object(source_notes, 'call_native', side_effect=error):
                self.assertEqual(source_notes.note_bindings(self.ledger.tasks, row['id']), UNAVAILABLE)
                self.assertEqual(log.getvalue(), 'note-bindings unavailable=1\n')
        with redirect_stderr(StringIO()) as log, patch.object(source_notes, 'call_native', return_value={
                'scope': 'same owner exact PASS', 'entries': [], 'omitted': 0, 'invalid': float('nan')}):
            self.assertEqual(source_notes.note_bindings(self.ledger.tasks, row['id']), UNAVAILABLE)
            self.assertEqual(log.getvalue(), 'note-bindings unavailable=1\n')

    def test_note_bindings_participate_in_prompt_offload(self):
        from test_local_run import LocalReleases
        row = self.ledger.tasks.add(request('reply-fixture', 'contact-fixture', 'reply'))
        row['data']['note_bindings'] = {'scope': 'same owner exact PASS', 'omitted': 0,
                                      'entries': [{'task_id': 'note-fixture', 'result_hash': 'a' * 64,
                                                   'headline': 'Synthetic headline. ' * 3000}]}
        remote = LocalReleases()
        budget = len(control.task_prompt({**row, 'data': {}}, None)) + 4000
        prompt = control.prepare_task_prompt(row, remote, self.folder, {'prompt_max_characters': budget})
        self.assertIn('data.note_bindings', row['data']['prompt_offload']['fields'])
        self.assertIn('OFFLOADED INPUTS', prompt)
        payload = json.loads(next(iter(remote.files.values())))
        self.assertEqual(payload['fields']['data.note_bindings'], row['data']['note_bindings'])


class PromptFixturesTests(unittest.TestCase):
    def test_embedded_note_binding_instructions_are_uniform(self):
        root = Path(__file__).resolve().parents[2]
        count = 0

        def check(value):
            nonlocal count
            if isinstance(value, str) and 'exact reviewed version in top-level note_sources' in value:
                self.assertIn(SOURCE_SENTENCE, value)
                self.assertIn(MISSING_SENTENCE, value)
                count += 1
            elif isinstance(value, dict):
                for item in value.values():
                    check(item)
            elif isinstance(value, list):
                for item in value:
                    check(item)

        for path in (root / 'scenarios').rglob('*.json'):
            check(json.loads(path.read_text()))
        self.assertEqual(count, 25)
