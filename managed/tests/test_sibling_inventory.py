from contextlib import redirect_stderr
from io import StringIO
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fixture_config import use_example_config
from test_sandbox_groups import GroupFixture
from managed import control, local_run, note_revisions
from managed.queue import canonical, digest
from managed.source_notes import sibling_inventory
from managed.tasks import Tasks

UNAVAILABLE = {'scope': 'unavailable', 'entries': [], 'omitted': 0}


class ProvisionTests(GroupFixture, unittest.TestCase):
    def test_native_timeout_after_agent_creation_still_prepares_prompt(self):
        self.queue('fixture', 'shortnote')
        error = subprocess.TimeoutExpired('synthetic-command', 1)
        with patch('managed.source_notes.call_native', side_effect=error), redirect_stderr(StringIO()) as log:
            self.tick()
        row = self.ledger.tasks.get('fixture')
        self.assertEqual(len(self.cma.creates), 1)
        self.assertNotEqual(row['state'], 'provision-unknown')
        self.assertIn(canonical(UNAVAILABLE), row['data']['prompt'])
        self.assertEqual(log.getvalue().count('sibling-inventory unavailable=1'), 1)
        self.assertNotIn('synthetic-command', log.getvalue())


class SiblingTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tasks = Tasks(Path(tmp.name) / 'tasks.db')
        self.addCleanup(self.tasks.close)
        self.db = self.tasks.db

    def add(self, name, state='queued', *, rid=None, data=None, kind='shortnote', **inputs):
        rid = rid or name
        request = dict(id=name, kind=kind, owner='result-' + rid, source_revision='a' * 40,
                       workflow_hash='b' * 64, inputs={'result_id': rid, **inputs})
        self.db.execute('INSERT INTO tasks VALUES(?,?,?,?,?,?,1,?,0)',
                        (name, canonical(request), digest(request), request['owner'], kind, state,
                         canonical(data or {})))

    def inventory(self):
        return sibling_inventory(self.tasks, 'current')

    def test_local_native_failure_is_advisory_and_count_only(self):
        self.add('current')
        row = self.tasks.get('current')
        for error in (subprocess.CalledProcessError(1, 'synthetic-command'), OSError(),
                      AttributeError(), ValueError(), TypeError(), KeyError()):
            with self.subTest(error=type(error)), patch.object(local_run, 'gates'), \
                    patch('managed.source_notes.call_native', side_effect=error), redirect_stderr(StringIO()) as log:
                prepared = local_run.prepare(row, SimpleNamespace(tasks=self.tasks), {})
                self.assertEqual(prepared['data']['sibling_inventory'], UNAVAILABLE)
                self.assertIn(canonical(UNAVAILABLE), local_run.prompt(prepared, {}, None))
                self.assertEqual(log.getvalue(), 'sibling-inventory unavailable=1\n')
                self.assertEqual(self.tasks.get('current'), row)

    def test_bad_history_does_not_hide_valid_siblings(self):
        self.add('current', paper_id='fixture')
        self.add('bad-result', result='invalid', paper_id='fixture')
        self.add('bad-envelope', data={'mathesis_delivery': {'envelope': {'metadata': None}}},
                 paper_id='fixture')
        self.add('bad-link', note_sources=[None], paper_id='fixture')
        self.add('bad-review', 'verified', data={'review': 'invalid'}, paper_id='fixture')
        self.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,0,NULL)', ('broken', 'fixture', '[]'))
        self.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,0,NULL)',
                        ('ok', 'synthetic', canonical({'paper_id': 'FIXTURE'})))
        self.add('ok')
        self.passed('ready', ['ok'], paper_id='fixture')
        entries = self.inventory()['entries']
        self.assertEqual([r['result_id'] for r in entries], ['ready', 'ok'])
        self.assertEqual(entries[0]['problem_ids'], ['ok'])

    def test_only_unstarted_queued_non_merge_notes_are_replaceable(self):
        source = {'paper_id': 'fixture'}
        self.add('current', **source)
        self.add('available', data={'queue_order': 1}, **source)
        self.add('merge', sent_revision_result_id='merge', **source)
        self.add('intent', data={'create_key': None}, **source)
        self.add('restart', data={'execution_restart': True, 'prompt': 'cached'}, **source)
        for state in ('running', 'provisioning', 'admitting', 'credit-wait', 'held', 'failed',
                      'provision-unknown', 'admission-unknown', 'awaiting-review', 'revising'):
            self.add(state, state, **source)
        entries = self.inventory()['entries']
        self.assertEqual(len(entries), 14)
        self.assertTrue(all(type(row['replaceable']) is bool for row in entries))
        self.assertEqual([row['result_id'] for row in entries if row['replaceable']], ['available'])

    def test_exact_source_and_lineage(self):
        self.add('current', source_arxiv='2601.00001v1', automation_parent={'task_id': 'parent',
                 'result_hash': 'a' * 64}, note_round='uplift')
        same = {'source': 'https://arxiv.org/pdf/2601.00001v2.pdf'}
        self.add('parent', 'round-complete', **same)
        self.add('child', 'revising', note_sources=[{'task_id': 'current'}], **same)
        self.add('duplicate', 'awaiting-review', rid='current', **same)
        self.add('gone', 'superseded', **same)
        self.add('current-2', 'revising', source_arxiv='2601.00002')
        self.add('pending', 'awaiting-review', result={'problem': same})
        self.add('revising', 'revising', **same)
        self.add('draft', 'round-complete', **same)
        self.add('available', **same)
        self.add('unrelated', recorded_contacts=[same], instructions='arXiv:2601.00001')
        self.assertEqual([(r['result_id'], r['state']) for r in self.inventory()['entries']],
                         [('draft', 'round-complete'), ('pending', 'awaiting-review'),
                          ('revising', 'revising'), ('available', 'queued')])

    def test_source_snapshot_and_delivered_coverage(self):
        self.add('current', problem={'source': {'doi': '10.9999/FIXTURE'}})
        self.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,0,NULL)',
                        ('other', 'synthetic', canonical({'source': 'https://doi.org/10.9999/fixture'})))
        self.add('other')
        for phase in ('pending', 'delivered'):
            self.add(phase, 'verified', kind='mathesis', data={'mathesis_delivery': {
                'phase': phase, 'collection_envelope': {'metadata': {'work_id': 'public-note',
                    'origin': {'problem_ids': ['other', 'unrelated']}}}}})
        self.add('unrelated', 'verified', kind='mathesis', data={'publication_loop': {
            'phase': 'published', 'note_id': 'elsewhere', 'problem_ids': ['elsewhere']}})
        publication, queued = self.inventory()['entries']
        self.assertEqual(queued['result_id'], 'other')
        self.assertTrue(publication['published'])
        self.assertEqual(publication['note_id'], 'public-note')
        self.assertEqual(publication['problem_ids'], ['other'])

    def test_alias_shared_reply_and_publication_lineage(self):
        link = {'task_id': 'shared-reply', 'result_hash': 'c' * 64}
        self.add('current', source_arxiv='2601.00001', automation_parent=link)
        self.add('second', 'revising', automation_parent=link,
                 posing_source_url='https://doi.org/10.48550/arXiv.2601.00001v2')
        data = {'publication_loop': {'phase': 'queued', 'problem_ids': ['second'], 'note_id': 'published'},
                'mathesis_delivery': {'phase': 'delivered'}}
        self.add('mine', 'verified', kind='mathesis', data=data,
                 note_sources=[{'task_id': 'current'}, {'task_id': 'second'}])
        self.add('public', 'verified', kind='mathesis', data=data)
        self.add('pending', 'verified', kind='mathesis', data={'publication_loop': data['publication_loop']})
        publication, sibling = self.inventory()['entries']
        self.assertEqual(publication['task_id_prefix'], 'public')
        self.assertEqual(publication['problem_ids'], ['second'])
        self.assertEqual(sibling['result_id'], 'second')

    def passed(self, name, ids, *, state='handoff-ready', stale=False, cache=True, **inputs):
        result = {'outcome': 'completed'}
        binding = dict(task_id=name, workflow_hash='b' * 64, result_hash=digest(result))
        data = dict(review=dict(verdict='PASS', binding=binding), result=result)
        metadata = dict(result_hash='old' if stale else digest(result), problem_ids=ids)
        if cache:
            self.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('note-coverage:' + name, canonical(metadata)))
        else:
            data['publication_loop'] = metadata
        self.add(name, state, data=data, **inputs)

    def test_passed_coverage_and_stale_cache(self):
        source = {'result': {'upstream': {'source_doi': '10.9999/fixture'}}}
        self.add('current', **source)
        self.passed('ready', ['z', 'a', 'z'], **source)
        self.passed('legacy', ['z'], state='verified', cache=False, **source)
        self.passed('stale', ['wrong'], stale=True, **source)
        self.passed('draft', ['wrong'], note_round='draft', **source)
        self.passed('early', ['wrong'], state='awaiting-review', **source)
        self.passed('removed', ['wrong'], state='superseded', **source)
        rows = {r['result_id']: r.get('problem_ids') for r in self.inventory()['entries']}
        self.assertEqual(rows, dict(ready=['a', 'z'], legacy=['z'], stale=None, draft=None, early=None))

    def test_missing_key_does_not_assign_own_input_ids_to_other_notes(self):
        self.add('current', problem_ids=['extra'], result={'upstream': {'declaration_gids': ['Group.proof']}})
        self.add('current-2', 'revising', result={'upstream': {'declaration_gids': ['Group.proof']}})
        self.add('extra', 'awaiting-review')
        self.passed('cover', ['extra', 'unknown'])
        self.passed('independent', ['unknown'])
        self.assertEqual(self.inventory()['scope'], 'input IDs only')
        self.assertEqual([(r['result_id'], r.get('problem_ids')) for r in self.inventory()['entries']],
                         [('extra', None)])

    def test_merge_keeps_own_problem_even_when_another_note_covers_it(self):
        self.add('current', rid='P', sent_revision_result_id='P', problem_ids=['P'],
                 note_sources=[{'task_id': 'H'}], paper_id='fixture')
        self.add('H', 'handoff-ready', paper_id='fixture')
        self.passed('C', ['P', 'Q'], rid='Q', paper_id='fixture')
        self.assertEqual(self.inventory()['entries'], [
            dict(task_id_prefix='C', result_id='Q', state='handoff-ready', problem_ids=['Q'], replaceable=False)])
        self.assertIn("The problems listed in this task's own request always belong to this task; "
                      "keep them in problem_ids.", note_revisions.INSTRUCTIONS)

    def test_bounded_deterministic_and_queued_last(self):
        self.add('current', paper_id='fixture')
        for n in reversed(range(27)):
            self.add(f'job-{n:02}', paper_id='fixture')
        self.add('z', 'awaiting-review', paper_id='fixture')
        inv = self.inventory()
        self.assertEqual(inv['omitted'], 4)
        self.assertIn('If omitted > 0, treat unlisted same-source sibling problems as owned by another note',
                      note_revisions.SIBLING_INVENTORY_INSTRUCTION)
        self.assertEqual([r['result_id'] for r in inv['entries']], ['z', *(f'job-{n:02}' for n in range(23))])

    def test_prompt_is_fresh_read_only_and_shared(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('other', source_arxiv='2601.00001')
        row = self.tasks.get('current')
        ledger = SimpleNamespace(tasks=self.tasks)
        with patch.object(local_run, 'gates'):
            before = local_run.prepare(row, ledger, {})
            self.db.execute("UPDATE tasks SET state='revising' WHERE id='other'")
            self.db.execute('PRAGMA query_only=ON')
            after = local_run.prepare(row, ledger, {})
        self.assertEqual(row, self.tasks.get('current'))
        self.assertNotEqual(before['data'], after['data'])
        self.assertEqual(row['request'], after['request'])
        self.assertNotIn('sibling_inventory', row['data'])
        for prompt in (local_run.prompt(after, {}, None),
                       local_run.prompt(after, {}, None, {'service': 'fixture'}),
                       control.prepare_task_prompt(after, None, None, {})):
            self.assertEqual(prompt.count(note_revisions.SIBLING_INVENTORY_INSTRUCTION), 1)
            self.assertIn('COORDINATOR-RESOLVED SIBLING INVENTORY', prompt)
            self.assertIn(canonical(after['data']['sibling_inventory']), prompt)
            self.assertIn(canonical(row['request']), prompt)
        self.assertIn(note_revisions.SIBLING_INVENTORY_INSTRUCTION, note_revisions.INSTRUCTIONS)


def setUpModule():
    use_example_config()
