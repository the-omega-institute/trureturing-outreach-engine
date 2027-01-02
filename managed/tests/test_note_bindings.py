"""Synthetic dispatch context binds note citations without reading snapshots."""
from contextlib import closing, redirect_stderr
from io import StringIO
import json
from pathlib import Path
import sqlite3
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from managed import control, local_run, source_notes
from managed.queue import canonical, digest
from test_sandbox_groups import GroupFixture
from test_tasks import request

UNAVAILABLE = {'scope': 'unavailable', 'entries': [], 'omitted': 0}
BINDING_PARAGRAPH = """If
this result uses any Outreach short note in the letter or handoff, identify its
exact reviewed version in top-level note_sources as a list of {task_id, result_hash}
using only eligible entries from the supplied note_bindings field, which includes
this task's own pinned bindings. Use only a completed note with an exact independent
PASS and eligible final round. Entries with a failure reason cannot be used. If a
note the letter or handoff needs is absent from note_bindings, do not read any control
snapshot or ledger asset; hold with a report that names the missing note. If
note_bindings has scope unavailable, hold with a report that says the binding data
was unavailable. If the source cannot be verified, hold.
"""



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
                self.assertIn(BINDING_PARAGRAPH, prompt)

    def test_reply_dispatch_persists_and_binds_prompt_context(self):
        self.cfg['kinds']['reply'] = True
        row = self.queue('reply-fixture', 'reply')
        note = self.passed(owner=row['owner'])
        self.tick()
        row = self.ledger.tasks.get(row['id'])
        self.assertEqual(row['state'], 'running', row['data'].get('reason'))
        self.assertEqual(row['data']['note_bindings']['entries'][0]['task_id'], note['id'])
        self.assertIn(canonical(row['data']['note_bindings']), row['data']['prompt'])
        self.assertIn(BINDING_PARAGRAPH, row['data']['prompt'])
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

    def test_pipeline_firstcontact_projects_and_pins_result_owned_note_first(self):
        # Adapted from the reviewer's owner-filter probe: verify both the native
        # input and actual admission, rather than expecting the original omission.
        note = self.passed('note-x', 'result-rx')
        self.passed('newer-same-owner', 'contact-a')
        fc = request('fc-x', 'contact-a', 'firstcontact')
        fc['inputs'] = {'pipeline': {'scenario': 2, 'note_task_id': note['id'],
                                     'note_result_hash': digest(note['data']['result'])}}
        fc = self.ledger.tasks.add(fc)
        captured = []
        native = source_notes.call_native

        def inspect(value, **kwargs):
            captured.append(value)
            return native(value, **kwargs)

        with patch.object(source_notes, 'call_native', side_effect=inspect):
            inventory = source_notes.note_bindings(self.ledger.tasks, fc['id'])
        self.assertIn(note['id'], [r['id'] for r in captured[0]['tasks']])
        self.assertEqual(captured[0]['task']['sources'],
                         [{'task_id': note['id'], 'result_hash': digest(note['data']['result'])}])
        self.assertEqual(inventory['entries'][0]['task_id'], note['id'])
        self.assertTrue(inventory['entries'][0]['pinned'])
        self.assertNotIn('reason', inventory['entries'][0])

    def firstcontact(self, note, name='firstcontact-fixture', owner='contact-fixture', *, pipeline=True):
        value = request(name, owner, 'firstcontact')
        link = {'task_id': note['id'], 'result_hash': digest(note['data']['result'])}
        value['inputs'] = {'owner_ids': [], 'private_context': 'private-correspondence'}
        if pipeline:
            value['inputs']['pipeline'] = {'note_task_id': link['task_id'],
                                           'note_result_hash': link['result_hash']}
        else:
            value['inputs']['note_sources'] = [link]
        row = self.ledger.tasks.add(value)
        return self.ledger.tasks.update(row['id'], row['revision'], 'verified', {
            'sent_receipt': {'remote_id': 'sent-fixture', 'evidence_ref': 'graph:sent:synthetic-message'},
            'result': {'packet': {'body': 'private-correspondence'}},
            'thread_inputs': {'thread': [{'body': 'private-correspondence'}]},
            'mailbox_history': {'messages': [{'body': 'private-correspondence'}]}})

    def test_reply_and_successor_pin_all_sent_firstcontact_notes_without_contact_owners(self):
        notes = [self.passed('sent-note-' + str(i), 'result-fixture-' + str(i)) for i in range(2)]
        for i, note in enumerate(notes):
            note['request']['inputs']['owner_ids'] = []
            self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                         (canonical(note['request']), note['id']))
            self.firstcontact(note, 'sent-firstcontact-' + str(i), pipeline=bool(i))
        parent = self.ledger.tasks.add(request('reply-original', 'contact-fixture', 'reply'))
        parent = self.ledger.tasks.update(parent['id'], parent['revision'], 'revising',
                                           {'result': {'outcome': 'hold'}})
        successor = request('reply-successor', 'contact-fixture', 'reply')
        successor['inputs']['automation_parent'] = {
            'task_id': parent['id'], 'result_hash': digest(parent['data']['result']), 'purpose': 'revision'}
        successor = self.ledger.tasks.add(successor)
        captured = []
        native = source_notes.call_native

        def inspect(value, **kwargs):
            captured.append(value)
            return native(value, **kwargs)

        changes = self.ledger.tasks.db.total_changes
        self.ledger.tasks.db.execute('PRAGMA query_only=ON')
        try:
            with patch.object(source_notes, 'call_native', side_effect=inspect):
                for row in (parent, successor):
                    entries = source_notes.note_bindings(self.ledger.tasks, row['id'])['entries']
                    self.assertEqual([(e['task_id'], e['result_hash']) for e in entries],
                                     [(n['id'], digest(n['data']['result'])) for n in notes])
                    self.assertTrue(all(e['pinned'] and 'reason' not in e for e in entries))
        finally:
            self.ledger.tasks.db.execute('PRAGMA query_only=OFF')
        self.assertEqual(self.ledger.tasks.db.total_changes, changes)
        self.assertNotIn('private-correspondence', canonical(captured))

    def test_firstcontact_recipient_match_uses_only_reply_correspondent(self):
        note = self.passed(owner='result-fixture')
        fc = self.firstcontact(note)
        reply = self.ledger.tasks.add(request('reply-fixture', 'other-contact', 'reply'))
        for fc_inputs, reply_inputs, reply_data, expected in (
                ({'owner_ids': ['other-contact']}, {}, {}, [note['id']]),
                ({}, {'owner_ids': ['contact-fixture']}, {}, []),
                ({}, {}, {'thread_inputs': {'owner_ids': ['contact-fixture']}}, []),
                ({}, {'thread_id': 'registry-fixture', 'thread_ref': {'thread_id': 'registry-fixture'},
                      'thread_record': {'id': 'registry-fixture'}},
                 {'thread_inputs': {'thread_id': 'registry-fixture'}}, [])):
            with self.subTest(fc_inputs=fc_inputs, reply_inputs=reply_inputs, reply_data=reply_data):
                self.ledger.tasks.db.execute('UPDATE tasks SET request=?,data=? WHERE id=?',
                    (canonical({**fc['request'], 'inputs': {**fc['request']['inputs'], **fc_inputs}}),
                     canonical({**fc['data'], 'draft_receipt': {'conversationId': 'registry-fixture'}}), fc['id']))
                self.ledger.tasks.db.execute('UPDATE tasks SET request=?,data=? WHERE id=?',
                    (canonical({**reply['request'], 'inputs': reply_inputs}), canonical(reply_data), reply['id']))
                entries = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries']
                self.assertEqual([e['task_id'] for e in entries], expected)

    def test_shared_cc_participant_does_not_pin_another_correspondents_note(self):
        notes = [self.passed('note-p1', 'result-p1'), self.passed('note-p2', 'result-p2')]
        for name, owner, owners, note in (
                ('fc-1', 'contact-a', ['contact-a', 'contact-b'], notes[0]),
                ('fc-2', 'contact-c', ['contact-b', 'contact-c'], notes[1])):
            fc = self.firstcontact(note, name, owner)
            self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                (canonical({**fc['request'], 'inputs': {**fc['request']['inputs'], 'owner_ids': owners}}), fc['id']))
        value = request('reply-c', 'contact-c', 'reply')
        value['inputs']['owner_ids'] = ['contact-b', 'contact-c']
        reply = self.ledger.tasks.add(value)
        self.ledger.tasks.update(reply['id'], reply['revision'], reply['state'],
                                  {'thread_inputs': {'owner_ids': ['contact-b', 'contact-c']}})
        entries = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries']
        self.assertEqual([e['task_id'] for e in entries], ['note-p2'])
        self.assertTrue(entries[0]['pinned'])

    def test_sent_firstcontact_keeps_unchanged_pin_and_revised_exact_pass_head(self):
        for owner in ('contact-fixture', 'result-fixture'):
            with self.subTest(owner=owner):
                note = self.passed('note-' + owner, owner)
                self.firstcontact(note, 'fc-' + owner)
                reply = self.ledger.tasks.add(request('reply-' + owner, 'contact-fixture', 'reply'))
                entries = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries']
                entry = next(e for e in entries if e['task_id'] == note['id'])
                self.assertTrue(entry['pinned'])
                self.assertEqual(entry['result_hash'], digest(note['data']['result']))
                data = note['data']
                data['result']['headline'] = 'Revised synthetic checked result'
                data['review']['binding']['result_hash'] = digest(data['result'])
                self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
                entries = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries']
                entries = [e for e in entries if e['task_id'] == note['id']]
                self.assertEqual(len(entries), 1)
                self.assertEqual(entries[0]['result_hash'], digest(data['result']))
                self.assertNotIn('pinned', entries[0])
                self.assertNotIn('reason', entries[0])

    def test_sent_firstcontact_projects_cited_result_sources_and_counts_bad_elements(self):
        note = self.passed(owner='result-fixture')
        fc = self.firstcontact(note)
        value = {**fc['request'], 'inputs': {
            'note_sources': [None, 'private-correspondence'],
            'pipeline': {'note_task_id': note['id'], 'note_result_hash': '0' * 64}}}
        data = {**fc['data'], 'result': {'note_sources': [17, {'task_id': note['id'],
                    'result_hash': digest(note['data']['result'])}], 'packet': {'body': 'private-correspondence'}}}
        self.ledger.tasks.db.execute('UPDATE tasks SET request=?,data=? WHERE id=?',
                                     (canonical(value), canonical(data), fc['id']))
        reply = self.ledger.tasks.add(request('reply-fixture', fc['owner'], 'reply'))
        captured = []
        native = source_notes.call_native

        def inspect(value, **kwargs):
            captured.append(value)
            return native(value, **kwargs)

        with redirect_stderr(StringIO()) as log, patch.object(source_notes, 'call_native', side_effect=inspect):
            inventory = source_notes.note_bindings(self.ledger.tasks, reply['id'])
        self.assertEqual([e['task_id'] for e in inventory['entries']], [note['id']])
        self.assertTrue(inventory['entries'][0]['pinned'])
        self.assertEqual(inventory['omitted'], 3)
        self.assertEqual(log.getvalue(), 'note-bindings skipped=3\n')
        self.assertNotIn('private-correspondence', canonical(captured))

    def test_explicit_malformed_note_sources_make_inventory_unavailable(self):
        note = self.passed()
        value = request('reply-fixture', note['owner'], 'reply')
        reply = self.ledger.tasks.add(value)
        link = {'task_id': note['id'], 'result_hash': digest(note['data']['result'])}
        for malformed in (None, 17, 'synthetic-invalid-link', []):
            with self.subTest(malformed=malformed), redirect_stderr(StringIO()) as log:
                value['inputs']['note_sources'] = [link, malformed]
                self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                             (canonical(value), reply['id']))
                self.assertEqual(source_notes.note_bindings(self.ledger.tasks, reply['id']), UNAVAILABLE)
                self.assertEqual(log.getvalue(), 'note-bindings unavailable=1\n')

    def test_historical_malformed_note_sources_are_skipped_and_counted(self):
        note = self.passed(owner='result-fixture')
        fc = self.firstcontact(note)
        reply = self.ledger.tasks.add(request('reply-fixture', fc['owner'], 'reply'))
        inputs = {'note_sources': [None, 17, 'synthetic-invalid-link',
                                  {'task_id': note['id'], 'result_hash': digest(note['data']['result'])}]}
        for mode in ('firstcontact', 'sent-conversion', 'current-conversion'):
            with self.subTest(mode=mode), redirect_stderr(StringIO()) as log:
                kind = 'firstcontact' if mode == 'firstcontact' else 'reply'
                value = {**fc['request'], 'kind': kind,
                         'inputs': inputs if kind == 'firstcontact' else {'converted_firstcontact': inputs}}
                data = {} if mode == 'current-conversion' else fc['data']
                self.ledger.tasks.db.execute('UPDATE tasks SET kind=?,request=?,data=? WHERE id=?',
                                             (kind, canonical(value), canonical(data), fc['id']))
                task_id = fc['id'] if mode == 'current-conversion' else reply['id']
                inventory = source_notes.note_bindings(self.ledger.tasks, task_id)
                self.assertEqual([e['task_id'] for e in inventory['entries']], [note['id']])
                self.assertTrue(inventory['entries'][0]['pinned'])
                self.assertNotIn('reason', inventory['entries'][0])
                self.assertEqual(inventory['omitted'], 3)
                self.assertEqual(log.getvalue(), 'note-bindings skipped=3\n')

    def test_explicit_stale_pin_prevents_duplicate_historical_exact_link(self):
        note = self.passed(owner='result-fixture')
        fc = self.firstcontact(note)
        value = request('reply-fixture', fc['owner'], 'reply')
        value['inputs'].update(
            note_sources=[{'task_id': note['id'], 'result_hash': '0' * 64}],
            converted_firstcontact=fc['request']['inputs'])
        reply = self.ledger.tasks.add(value)
        inventory = source_notes.note_bindings(self.ledger.tasks, reply['id'])
        self.assertEqual(inventory['entries'], [{'task_id': note['id'], 'result_hash': '0' * 64,
                                                'reason': 'source-changed', 'pinned': True}])
        self.assertEqual(inventory['omitted'], 0)

    def test_sent_converted_firstcontact_and_current_conversion_project_nested_pipeline(self):
        note = self.passed(owner='result-fixture')
        fc = self.firstcontact(note)
        converted = {'to': ['contact-fixture@example.invalid'], 'cc': [],
                     'pipeline': fc['request']['inputs']['pipeline']}
        value = {**fc['request'], 'kind': 'reply',
                 'inputs': {'owner_ids': [fc['owner'], 'other-contact'], 'converted_firstcontact': converted}}
        self.ledger.tasks.db.execute('UPDATE tasks SET kind=?,request=? WHERE id=?',
                                     ('reply', canonical(value), fc['id']))
        # Registered thread participants are not recipients of the conversion.
        for owner, expected in ((fc['owner'], [note['id']]), ('other-contact', [])):
            reply = self.ledger.tasks.add(request('reply-' + owner, owner, 'reply'))
            captured = []
            native = source_notes.call_native

            def inspect(value, **kwargs):
                captured.append(value)
                return native(value, **kwargs)

            with patch.object(source_notes, 'call_native', side_effect=inspect):
                entries = source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries']
            self.assertEqual([e['task_id'] for e in entries], expected)
            if expected:
                self.assertTrue(entries[0]['pinned'])
            else:
                self.assertNotIn(fc['id'], [row['id'] for row in captured[0]['tasks']])
        # The conversion itself has the frozen pipeline before any mail is sent.
        self.ledger.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?', ('{}', fc['id']))
        entries = source_notes.note_bindings(self.ledger.tasks, fc['id'])['entries']
        self.assertEqual([e['task_id'] for e in entries], [note['id']])
        self.assertTrue(entries[0]['pinned'])
        reply = self.ledger.tasks.add(request('reply-unsent', 'other-contact', 'reply'))
        self.assertEqual(source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries'], [])

    def test_current_conversion_keeps_unchanged_pin_and_revised_exact_pass_head(self):
        for owner in ('contact-fixture', 'result-fixture'):
            for link_kind in ('pipeline', 'note_sources'):
                with self.subTest(owner=owner, link_kind=link_kind):
                    name = owner + '-' + link_kind
                    note = self.passed('note-' + name, owner)
                    fc = self.firstcontact(note, 'fc-' + name, pipeline=link_kind == 'pipeline')
                    value = request('converted-' + name, 'contact-fixture', 'reply')
                    value['inputs']['converted_firstcontact'] = fc['request']['inputs']
                    reply = self.ledger.tasks.add(value)

                    def entries():
                        return [e for e in source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries']
                                if e['task_id'] == note['id']]

                    # No sent receipt is needed for the current conversion.
                    self.ledger.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?', ('{}', fc['id']))
                    unchanged = entries()
                    self.assertEqual(len(unchanged), 1)
                    self.assertTrue(unchanged[0]['pinned'])
                    self.assertEqual(unchanged[0]['result_hash'], digest(note['data']['result']))
                    self.assertNotIn('reason', unchanged[0])
                    data = note['data']
                    data['result']['headline'] = 'Revised synthetic checked result'
                    data['review']['binding']['result_hash'] = digest(data['result'])
                    note = self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
                    revised = entries()
                    self.assertEqual(len(revised), 1)
                    self.assertEqual(revised[0]['result_hash'], digest(data['result']))
                    self.assertNotIn('pinned', revised[0])
                    self.assertNotIn('reason', revised[0])
                    # Relevance cannot bypass an exact current PASS.
                    data['review']['binding']['result_hash'] = '0' * 64
                    self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
                    self.assertEqual(entries(), [])

    def test_conversion_sql_projects_only_note_inputs_before_python_decode(self):
        note = self.passed(owner='result-fixture')
        fc = self.firstcontact(note)
        value = {**fc['request'], 'kind': 'reply', 'inputs': {'converted_firstcontact': {
            'to': ['private-recipient@example.invalid'], 'cc': [],
            'excluded_recipients': [{'name': 'private-excluded-fixture'}],
            'pipeline': fc['request']['inputs']['pipeline']}}}
        self.ledger.tasks.db.execute('UPDATE tasks SET kind=?,request=? WHERE id=?',
                                     ('reply', canonical(value), fc['id']))
        reply = self.ledger.tasks.add(request('reply-fixture', fc['owner'], 'reply'))
        statements = []
        db = self.ledger.tasks.db

        def execute(sql, *args):
            cursor = db.execute(sql, *args)
            if 'WITH candidates AS MATERIALIZED' in sql or 'FROM tasks WHERE id=?' in sql:
                rows = cursor.fetchall()
                statements.append(sql)
                for row in rows:
                    for item in row:
                        if isinstance(item, str):
                            self.assertNotIn('private-recipient', item)
                            self.assertNotIn('private-excluded-fixture', item)
                return db.execute(sql, *args)
            return cursor

        tasks = SimpleNamespace(db=SimpleNamespace(execute=execute))
        for task_id in (reply['id'], fc['id']):
            inventory = source_notes.note_bindings(tasks, task_id)
            self.assertEqual([e['task_id'] for e in inventory['entries']], [note['id']])
            self.assertTrue(inventory['entries'][0]['pinned'])
        self.assertTrue(statements)

    def test_unrelated_reply_requests_are_not_json_parsed(self):
        note = self.passed(owner='result-fixture')
        self.firstcontact(note)
        other = self.ledger.tasks.add(request('unrelated-reply', 'other-contact', 'reply'))
        payload = canonical({**other['request'], 'inputs': {'synthetic-large-request': 'x' * 150_000}})
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?', (payload, other['id']))
        reply = self.ledger.tasks.add(request('reply-fixture', 'contact-fixture', 'reply'))
        checked = []
        with closing(sqlite3.connect(':memory:')) as json_db:
            def json_valid(value):
                checked.append(value == payload)
                return json_db.execute('SELECT json_valid(?)', (value,)).fetchone()[0]

            db = self.ledger.tasks.db
            db.create_function('checked_json_valid', 1, json_valid)
            try:
                tasks = SimpleNamespace(db=SimpleNamespace(execute=lambda sql, *args:
                    db.execute(sql.replace('json_valid(', 'checked_json_valid('), *args)))
                inventory = source_notes.note_bindings(tasks, reply['id'])
            finally:
                db.create_function('checked_json_valid', 1, None)
        self.assertEqual([e['task_id'] for e in inventory['entries']], [note['id']])
        self.assertTrue(checked)
        self.assertFalse(any(checked), 'An unrelated reply request reached JSON validation')

    def test_only_reply_projects_firstcontacts_and_filters_before_data_reads(self):
        note = self.passed(owner='result-fixture')
        self.firstcontact(note)
        unmatched = self.firstcontact(note, 'unrelated-fc', 'other-contact')
        # An unrelated payload must never reach JSON extraction or the native port.
        self.ledger.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?',
                                     ('{"result":{"note_sources":["private-correspondence"]}}', unmatched['id']))
        native = source_notes.call_native
        for kind in ('reply', 'firstcontact', 'mathesis'):
            row = self.ledger.tasks.add(request(kind + '-query', 'contact-fixture', kind))
            captured, statements = [], []

            def inspect(value, **kwargs):
                captured.append(value)
                return native(value, **kwargs)

            self.ledger.tasks.db.set_trace_callback(statements.append)
            try:
                with patch.object(source_notes, 'call_native', side_effect=inspect):
                    inventory = source_notes.note_bindings(self.ledger.tasks, row['id'])
            finally:
                self.ledger.tasks.db.set_trace_callback(None)
            self.assertNotEqual(inventory['scope'], 'unavailable')
            projected = [r['id'] for r in captured[0]['tasks'] if r['kind'] == 'firstcontact']
            self.assertEqual(projected, ['firstcontact-fixture'] if kind == 'reply' else [])
            self.assertEqual(any('WITH candidates AS MATERIALIZED' in q for q in statements), kind == 'reply')
            self.assertNotIn('private-correspondence', canonical(captured))

    def test_firstcontact_pins_require_sent_proof_correspondent_and_exact_note_pass(self):
        note = self.passed(owner='result-fixture')
        fc = self.firstcontact(note)
        reply = self.ledger.tasks.add(request('reply-fixture', fc['owner'], 'reply'))
        for state, owner, receipt in (
                ('queued', fc['owner'], None), ('failed', fc['owner'], None),
                ('verified', fc['owner'], None), ('owner-draft', fc['owner'], {}),
                ('failed', fc['owner'], {'remote_id': 'attempt-only'}),
                ('verified', 'other-contact', fc['data']['sent_receipt'])):
            with self.subTest(state=state, owner=owner, receipt=receipt):
                self.ledger.tasks.db.execute('UPDATE tasks SET state=?,owner=?,data=? WHERE id=?',
                    (state, owner, canonical({**fc['data'], 'sent_receipt': receipt}), fc['id']))
                self.assertEqual(source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries'], [])
        self.ledger.tasks.db.execute('UPDATE tasks SET state=?,owner=?,data=? WHERE id=?',
                                     (fc['state'], fc['owner'], canonical(fc['data']), fc['id']))
        data = note['data']
        data['review']['binding']['result_hash'] = '0' * 64
        self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
        self.assertEqual(source_notes.note_bindings(self.ledger.tasks, reply['id'])['entries'], [])

    def test_pins_keep_source_link_order_and_report_stale_missing_and_ineligible(self):
        notes = [self.passed('pin-' + str(i), 'result-r' + str(i)) for i in range(4)]
        row = request('reply-pins', 'contact-a', 'reply')
        row['inputs'].update(
            note_sources=[{'task_id': notes[0]['id'], 'result_hash': '0' * 64},
                          {'task_id': 'missing-note', 'result_hash': '1' * 64}],
            pipeline={'note_task_id': notes[1]['id'], 'note_result_hash': digest(notes[1]['data']['result'])},
            automation_parent={'task_id': notes[2]['id'], 'result_hash': digest(notes[2]['data']['result'])})
        row = self.ledger.tasks.add(row)
        data = row['data']
        data['result'] = {'note_sources': [{'task_id': notes[3]['id'],
                                            'result_hash': digest(notes[3]['data']['result'])}]}
        self.ledger.tasks.update(row['id'], row['revision'], row['state'], data)
        data = notes[2]['data']
        data['review']['binding']['result_hash'] = '0' * 64
        self.ledger.tasks.update(notes[2]['id'], notes[2]['revision'], notes[2]['state'], data)
        entries = source_notes.note_bindings(self.ledger.tasks, row['id'])['entries']
        self.assertEqual([e['task_id'] for e in entries],
                         [notes[0]['id'], 'missing-note', notes[3]['id'], notes[1]['id'], notes[2]['id']])
        self.assertEqual([e.get('reason') for e in entries],
                         ['source-changed', 'source-missing', None, None, 'review-not-current-pass'])
        self.assertTrue(all(e['pinned'] for e in entries))

    def test_reply_admits_result_owned_owner_ids_and_shared_problem_relations(self):
        owned = self.passed('owner-linked', 'result-rx')
        shared = self.passed('problem-linked', 'result-shared-problem')
        nested = self.passed('nested-problem-linked', 'different-contact')
        unrelated = self.passed('unrelated', 'result-other')
        not_result = self.passed('owner-ids-without-result-owner', 'other-contact')
        for note in (owned, not_result):
            note['request']['inputs']['owner_ids'] = ['contact-a']
            self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                         (canonical(note['request']), note['id']))
        nested['request']['inputs']['result'] = {'problem': {'problem_ids': ['nested-problem']}}
        self.ledger.tasks.db.execute('UPDATE tasks SET request=? WHERE id=?',
                                     (canonical(nested['request']), nested['id']))
        row = request('reply-linked', 'contact-a', 'reply')
        row['inputs']['problem_ids'] = ['shared-problem', 'nested-problem']
        row = self.ledger.tasks.add(row)
        entries = source_notes.note_bindings(self.ledger.tasks, row['id'])['entries']
        self.assertEqual({e['task_id'] for e in entries}, {owned['id'], shared['id'], nested['id']})
        self.assertFalse(any(e.get('pinned') for e in entries))
        self.assertNotIn(unrelated['id'], [e['task_id'] for e in entries])

    def test_cap_applies_only_to_non_pinned_entries(self):
        pins = [self.passed('pin-' + str(i), 'result-pin-' + str(i)) for i in range(32)]
        for i in range(32):
            self.passed('candidate-' + str(i), 'contact-a')
        row = request('reply-many-pins', 'contact-a', 'reply')
        row['inputs']['note_sources'] = [{'task_id': n['id'], 'result_hash': digest(n['data']['result'])}
                                        for n in pins]
        row = self.ledger.tasks.add(row)
        inventory = source_notes.note_bindings(self.ledger.tasks, row['id'])
        self.assertEqual([e['task_id'] for e in inventory['entries'][:32]], [n['id'] for n in pins])
        self.assertTrue(all(e['pinned'] for e in inventory['entries'][:32]))
        self.assertEqual(len(inventory['entries']), 62)
        self.assertEqual(inventory['omitted'], 2)

    def test_shared_publication_and_delivery_ids_cross_the_projection(self):
        note = self.passed('published-relation', 'result-unrelated')
        row = request('reply-publication-relation', 'contact-a', 'reply')
        row['inputs']['problem_ids'] = ['shared-problem']
        row = self.ledger.tasks.add(row)
        for evidence in (
                {'publication_loop': {'problem_ids': ['shared-problem']}},
                {'mathesis_delivery': {'envelope': {'metadata': {
                    'origin': {'result_id': 'shared-problem'}}}}},
                {'mathesis_delivery': {'collection_envelope': None, 'envelope': {'metadata': {
                    'review': {'record': {'id': 'shared-problem'}}}}}}):
            with self.subTest(evidence=evidence):
                current = self.ledger.tasks.get(note['id'])
                self.ledger.tasks.update(note['id'], current['revision'], current['state'],
                                         {**note['data'], **evidence})
                entries = source_notes.note_bindings(self.ledger.tasks, row['id'])['entries']
                self.assertEqual([e['task_id'] for e in entries], [note['id']])

    def test_one_malformed_candidate_is_skipped_and_pinned_failure_is_reported(self):
        good = self.passed('good')
        bad = self.passed('bad')
        row = request('reply-malformed', good['owner'], 'reply')
        row['inputs']['note_sources'] = [{'task_id': bad['id'], 'result_hash': digest(bad['data']['result'])}]
        row = self.ledger.tasks.add(row)
        for data in ('{', '[]', '{"result": []}', '{"review": {"reviewer": []}}'):
            with self.subTest(data=data), redirect_stderr(StringIO()) as log:
                self.ledger.tasks.db.execute('UPDATE tasks SET data=? WHERE id=?', (data, bad['id']))
                inventory = source_notes.note_bindings(self.ledger.tasks, row['id'])
                self.assertNotEqual(inventory['scope'], 'unavailable')
                self.assertEqual(inventory['entries'][0]['reason'], 'source-malformed')
                self.assertEqual(inventory['entries'][1]['task_id'], good['id'])
                self.assertEqual(inventory['omitted'], 1)
                self.assertEqual(log.getvalue(), 'note-bindings skipped=1\n')

    def test_null_collection_envelope_falls_back_to_envelope(self):
        note = self.passed()
        row = self.ledger.tasks.add(request('reply-null-envelope', note['owner'], 'reply'))
        data = note['data']
        data['mathesis_delivery'] = {'collection_envelope': None, 'envelope': {
            'result_hash': digest(data['result']),
            'metadata': {'title': 'Fallback title', 'doi': '10.9999/fallback'}}}
        self.ledger.tasks.update(note['id'], note['revision'], note['state'], data)
        entry = source_notes.note_bindings(self.ledger.tasks, row['id'])['entries'][0]
        self.assertEqual(entry['doi'], '10.9999/fallback')
        self.assertEqual(entry['title'], 'Fallback title')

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
                'scope': 'pinned and correspondent exact PASS', 'entries': [], 'omitted': 0, 'invalid': float('nan')}):
            self.assertEqual(source_notes.note_bindings(self.ledger.tasks, row['id']), UNAVAILABLE)
            self.assertEqual(log.getvalue(), 'note-bindings unavailable=1\n')

    def test_note_bindings_participate_in_prompt_offload(self):
        from test_local_run import LocalReleases
        row = self.ledger.tasks.add(request('reply-fixture', 'contact-fixture', 'reply'))
        row['data']['note_bindings'] = {'scope': 'pinned and correspondent exact PASS', 'omitted': 0,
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
        found = set()

        def check(value, path):
            if isinstance(value, str) and 'exact reviewed version in top-level note_sources' in value:
                self.assertEqual(value.count(BINDING_PARAGRAPH),
                                 value.count('exact reviewed version in top-level note_sources'), str(path))
                self.assertNotIn('field for note_sources', value)
                found.add(path)
            elif isinstance(value, dict):
                for item in value.values():
                    check(item, path)
            elif isinstance(value, list):
                for item in value:
                    check(item, path)

        fixtures = set()
        for path in (root / 'scenarios').rglob('*.json'):
            if 'exact reviewed version in top-level note_sources' in path.read_text():
                fixtures.add(path)
            check(json.loads(path.read_text()), path)
        self.assertTrue(fixtures)
        self.assertEqual(found, fixtures)
