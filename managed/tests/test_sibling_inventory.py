from contextlib import redirect_stderr
from io import StringIO
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fixture_config import use_example_config
from test_sandbox_groups import GroupFixture
from managed import control, local_run, note_revisions, pipeline, source_notes
from managed.queue import canonical, digest
from managed.source_notes import sibling_inventory
from managed.tasks import Tasks
from managed.location import settings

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

    @staticmethod
    def collection_receipt(note_id, version):
        return dict(schema='mathesis.pre-reviewed-receipt.v1', status='collected', work_id=note_id,
                    version=version, public_path=f'/papers/{note_id}?version={version}',
                    pdf_sha256='a' * 64, source_sha256='b' * 64)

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
        self.db.execute("INSERT INTO pipeline_sources VALUES(NULL,'fixture','{}',0,NULL)")
        deep = '[' * 2000 + '0' + ']' * 2000
        self.add('recursive')
        self.db.execute("UPDATE tasks SET request=? WHERE id='recursive'", (deep,))
        self.db.execute("INSERT INTO pipeline_sources VALUES('deep','fixture',?,0,NULL)", (deep,))
        self.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,0,NULL)',
                        ('ok', 'synthetic', canonical({'paper_id': 'FIXTURE'})))
        self.add('ok')
        self.passed('ready', ['ok'], paper_id='fixture')
        with redirect_stderr(StringIO()) as log:
            inv = self.inventory()
        entries = {r['result_id']: r for r in inv['entries']}
        self.assertEqual(set(entries), {'ready', 'ok', 'bad-result', 'bad-envelope', 'bad-link', 'bad-review'})
        self.assertEqual(entries['ready']['problem_ids'], ['ok'])
        self.assertEqual([rid for rid, r in entries.items() if r['replaceable']], ['ok'])
        self.assertEqual(inv['omitted'], 1)
        self.assertEqual(log.getvalue(), 'sibling-inventory skipped=1\n')

    def test_malformed_owners_keep_source_ids_and_registration(self):
        self.add('current', paper_id='fixture')
        self.add('registered', paper_id='fixture')
        for name, inputs in [('pipeline', dict(pipeline=None)), ('parent', dict(automation_parent='legacy')),
                             ('sources', dict(note_sources={'task_id': 'other'})), ('result', dict(result=None))]:
            self.add(name, 'running', paper_id='fixture', **inputs)
        self.add('broken', 'queued', result={'problem': {'paper_id': 'fixture'}},
                 data={'result': None, 'continuation_id': 'registered', 'prompt': 'private-body'})
        with redirect_stderr(StringIO()) as log:
            inv = self.inventory()
        self.assertEqual(inv['omitted'], 0)
        self.assertEqual(log.getvalue(), '')
        self.assertEqual({e['result_id'] for e in inv['entries']},
                         {'pipeline', 'parent', 'sources', 'result', 'broken', 'registered'})
        self.assertFalse(any(e['replaceable'] for e in inv['entries']))
        self.assertNotIn('private-body', canonical(inv))

    def test_unreadable_rows_are_counted_in_addition_to_display_limit(self):
        self.add('current', paper_id='fixture')
        for n in range(25):
            self.add(f'job-{n}', paper_id='fixture')
        self.add('invalid', 'running')
        self.db.execute("UPDATE tasks SET data='invalid-json' WHERE id='invalid'")
        self.add('broken', 'verified', kind='mathesis')
        self.add('partial', 'verified', kind='mathesis', data={'review': 'invalid'})
        self.add('missing', 'running')
        self.add('gone', 'superseded')
        self.db.execute("""UPDATE tasks SET request='{"inputs":null}' WHERE id IN ('broken','gone')""")
        self.db.execute("UPDATE tasks SET request='invalid-json' WHERE id='missing'")
        with redirect_stderr(StringIO()) as log:
            inv = self.inventory()
        self.assertEqual(len(inv['entries']), 24)
        self.assertEqual(inv['omitted'], 5)
        self.assertNotIn('skipped', inv)
        self.assertEqual(log.getvalue(), 'sibling-inventory skipped=4\n')

    def test_running_and_merge_siblings_reserve_all_requested_ids(self):
        self.add('current', paper_id='fixture')
        for name in ('q', 'r', 's', 'free'):
            self.add(name, paper_id='fixture')
        self.add('runner', 'running', paper_id='fixture', problem_ids=['q'], result={'problem_id': 'r'})
        self.add('merge', paper_id='fixture', pipeline={'problem_ids': ['s']}, sent_revision_result_id='merge')
        self.add('gone', 'superseded', paper_id='fixture', problem_ids=['free'])
        entries = {e['result_id']: e for e in self.inventory()['entries']}
        self.assertEqual(entries['runner']['problem_ids'], ['q', 'r'])
        self.assertEqual(entries['merge']['problem_ids'], ['s'])
        self.assertEqual([rid for rid, e in entries.items() if e['replaceable']], ['free'])

    def test_nonfinite_native_output_falls_back_before_rendering(self):
        self.add('current')
        row = self.tasks.get('current')
        for token in ('NaN', 'Infinity', '-Infinity', '1e999'):
            stdout = '{"scope":"input IDs only","omitted":0,"entries":[{"replaceable":false,"extra":' + token + '}]}'
            with self.subTest(token=token), redirect_stderr(StringIO()) as log, \
                    patch('managed.note_chain.subprocess.run', return_value=SimpleNamespace(stdout=stdout)):
                row['data']['sibling_inventory'] = self.inventory()
                self.assertIn(canonical(UNAVAILABLE), control.prepare_task_prompt(row, None, None, {}))
                self.assertEqual(log.getvalue(), 'sibling-inventory unavailable=1\n')

    def test_replaceable_matches_resolved_source_retirement_after_pass(self):
        for rid, name in zip('ABCDE', ('current', 'B-draft', 'C-draft', 'D-uplift', 'E-draft')):
            link = dict(scenario=3, result_id=rid, source_identity='source-' + rid)
            inputs = {'automation_parent': {'task_id': 'D-parent', 'result_hash': 'd' * 64}} if rid == 'D' else {}
            self.add(name, 'provisioning' if rid == 'A' else 'queued', rid=rid, pipeline=link,
                     note_round='uplift' if rid in 'AD' else 'draft', source_arxiv='2601.00001',
                     data={'admission_rejections': 1} if rid == 'E' else {}, **inputs)
            self.db.execute("INSERT INTO pipeline_sources VALUES(?,?,'{}',0,?)", (rid, link['source_identity'], name))
        row = self.tasks.update('B-draft', 1, 'provisioning', {'create_key': 'k', 'operation_id': 'op'})
        self.tasks.update('B-draft', row['revision'], 'queued', control.requeue(row['data']))
        entries = self.inventory()['entries']
        self.assertEqual({e['result_id']: e['replaceable'] for e in entries}, dict(B=False, C=True, D=False, E=False))

        result = {'outcome': 'completed'}
        binding = dict(task_id='current', workflow_hash='b' * 64, result_hash=digest(result))
        self.tasks.update('current', 1, 'handoff-ready', dict(result=result, review=dict(verdict='PASS', binding=binding)))
        metadata = dict(result_hash=digest(result), problem_ids=list('ABCDE'))
        self.db.execute("INSERT INTO pipeline_state VALUES('note-coverage:current',?)", (canonical(metadata),))
        rows = self.tasks.all()
        covered = pipeline.note_coverage(rows, self.tasks)
        self.assertEqual(set(covered), set('ABCDE'))
        sources = self.db.execute('SELECT * FROM pipeline_sources ORDER BY baseline,rowid')
        plan = source_notes.plan(self.db, rows, sources, covered, resolved=covered, covered_tasks={})
        self.assertEqual(plan['counts']['supersede_queued'], 1)
        self.assertEqual(plan['plans']['C']['successor'], 'current')
        self.assertEqual([r['id'] for p in plan['plans'].values() for r in p['retire']],
                         [e['task_id_prefix'] for e in entries if e['replaceable']])

    def test_history_registration_delivery_and_active_result_owner(self):
        self.db.execute('CREATE TABLE items (id TEXT)')
        self.db.execute('CREATE TABLE attempts (item TEXT)')
        self.db.execute("INSERT INTO items VALUES('item')")
        self.db.execute("INSERT INTO attempts VALUES('attempt')")
        for name in ('current', 'history', 'registered', 'item', 'attempt', 'fresh', 'duplicate'):
            self.add(name, posing_source_id='Paper-X')
        self.add('live', 'running', rid='duplicate', posing_source_id=' paper-x ')
        self.add('old', 'superseded', rid='fresh')
        self.add('parent', 'revising', kind='reply', data={'continuation_id': 'registered'})
        self.tasks.update('history', 1, 'provisioning', {})
        self.tasks.update('history', 2, 'queued', {})
        entries = self.inventory()['entries']
        self.assertEqual(len(entries), 6)
        self.assertEqual([e['task_id_prefix'] for e in entries if e['replaceable']], ['fresh'])
        self.assertEqual(next(e for e in entries if e['result_id'] == 'duplicate')['state'], 'running')

    def test_planner_and_prompt_projections_agree_on_disposable_drafts(self):
        self.add('current', paper_id='fixture')
        for name, inputs in [
                ('draft', {'note_round': 'draft'}), ('uplift', {'note_round': 'uplift'}),
                ('parent', {'automation_parent': {'task_id': 'p', 'result_hash': 'a' * 64}}),
                ('merge', {'sent_revision_result_id': 'merge'}), ('previous', {'previous_result': {}}),
                ('linked', {'note_sources': [{'task_id': 'p'}]}),
                ('pipeline', {'pipeline': {'scenario': 3, 'result_id': 'pipeline', 'source_identity': 'x'}})]:
            self.add(name, paper_id='fixture', **inputs)
        for name, data in [('intent', {'create_key': None}), ('retry', {'admission_rejections': 1}),
                           ('queued', {'queue_order': 5}), ('bound', {'workflow_binding': {}})]:
            self.add(name, paper_id='fixture', data=data)
        with patch.object(source_notes, 'call_native', wraps=source_notes.call_native) as native:
            prompt = self.inventory()
        payload = native.call_args.args[0]
        rows = self.tasks.all()
        parents = source_notes._parents(rows)
        projected = []
        for row in rows:
            item = source_notes._row(row, parents)
            item['request']['inputs']['paper_id'] = 'fixture'
            item['replaceable'] = pipeline.replaceable_note(row)
            projected.append(item)
        planner = source_notes.call_native({**payload, 'tasks': projected}, **native.call_args.kwargs)
        decisions = {e['result_id']: e['replaceable'] for e in planner['entries']}
        self.assertEqual(len(decisions), len(rows) - 1)
        self.assertEqual({rid for rid, allowed in decisions.items() if allowed}, {'draft', 'pipeline', 'queued', 'bound'})
        self.assertEqual({e['result_id']: e['replaceable'] for e in prompt['entries']}, decisions)

    def test_corrupt_event_protects_only_its_task(self):
        for name in ('current', 'fresh', 'unknown'):
            self.add(name, paper_id='fixture')
        self.tasks.update('unknown', 1, 'queued', {})
        self.db.execute("UPDATE task_events SET data='invalid' WHERE id='unknown'")
        self.assertEqual({r['result_id']: r['replaceable'] for r in self.inventory()['entries']},
                         {'fresh': True, 'unknown': False})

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
                'phase': phase, 'receipt': {'publication': None, 'submission': 'private-submission'},
                'collection_envelope': {'metadata': {'work_id': 'private-work',
                    'origin': {'problem_ids': ['other', 'unrelated']}}}}})
        self.add('unrelated', 'verified', kind='mathesis', data={'publication_loop': {
            'phase': 'published', 'note_id': 'elsewhere', 'problem_ids': ['elsewhere']}})
        entry, = self.inventory()['entries']
        self.assertEqual(entry, dict(task_id_prefix='other', result_id='other', state='queued',
                                     problem_ids=['other', 'unrelated'], replaceable=False))

    # Forward-looking DOI readback; production currently records no DOI.
    def test_pipeline_previous_round_supplies_source_and_public_citation(self):
        previous = {'headline': 'Synthetic draft on arXiv:2601.00001v2',
                    'report': 'Synthetic argument'}
        self.add('current', note_round='uplift', previous_result=previous,
                 automation_parent={'task_id': 'draft', 'result_hash': digest(previous)},
                 result={'id': 'current', 'upstream': {'commit': 'a' * 40,
                         'declaration_gids': ['Synthetic.result']}})
        self.add('draft', 'round-complete', data={'result': previous})
        self.add('sibling', 'verified', data={
            'result': {'report': 'Synthetic result on arXiv:2601.00001v1'},
            'publication_loop': {'phase': 'published', 'problem_ids': ['sibling'],
                'title': 'Synthetic earlier note', 'revision': 2, 'version_date': '2026-12-01',
                'doi': '10.9999/synthetic-v2', 'concept_doi': '10.9999/synthetic',
                'correspondence': 'private-sentinel', 'reviews': 'private-sentinel'},
            'prompt': 'private-sentinel'})
        before = list(self.db.execute('SELECT request,data FROM tasks ORDER BY id'))
        with patch.object(source_notes, 'call_native', wraps=source_notes.call_native) as native, \
                patch('managed.pipeline.cache_note_coverage', side_effect=AssertionError('no downloads')):
            inv = self.inventory()
        self.assertEqual(inv, {'scope': 'derived source and input IDs', 'omitted': 0, 'entries': [{
            'task_id_prefix': 'sibling', 'result_id': 'sibling', 'state': 'verified',
            'replaceable': False, 'problem_ids': ['sibling'], 'published': True,
            'note_id': 'https://doi.org/10.9999/synthetic-v2', 'title': 'Synthetic earlier note',
            'version': 2, 'version_date': '2026-12-01', 'doi': '10.9999/synthetic-v2'}]})
        self.assertEqual(list(self.db.execute('SELECT request,data FROM tasks ORDER BY id')), before)
        payload = native.call_args.args[0]
        self.assertNotIn('private-sentinel', canonical(payload))

    def test_parent_result_and_continuation_registration_supply_source(self):
        self.add('current')
        self.add('draft', 'round-complete', data={'continuation_id': 'current',
                 'result': {'headline': 'Synthetic question on arXiv:2601.00001v2'}})
        self.add('sibling', 'revising', data={'result': {'report': 'Source arXiv:2601.00001v1'}})
        self.assertEqual(self.inventory()['scope'], 'derived source and input IDs')
        self.assertEqual([e['result_id'] for e in self.inventory()['entries']], ['sibling'])

    def test_oeis_and_doi_result_evidence_and_request_precedence(self):
        self.add('current', previous_result={'report': 'Synthetic source OEIS A000001.'},
                 data={'result': {'headline': 'Different source A000002'}})
        self.add('oeis', 'revising', data={'result': {'report': 'Source https://oeis.org/A000001'}})
        self.add('doi', 'revising', data={'result': {'report': 'Source doi:10.9999/synthetic-source.'}})
        self.assertEqual([e['result_id'] for e in self.inventory()['entries']], ['oeis'])
        self.db.execute("UPDATE tasks SET request=json_set(request,'$.inputs.source_doi',?) WHERE id='current'",
                        ('10.9999/SYNTHETIC-SOURCE',))
        self.assertEqual([e['result_id'] for e in self.inventory()['entries']], ['doi'])

    def test_no_source_is_guessed_from_result_ids_or_private_fields(self):
        self.add('current', rid='question-2601.00001', instructions='Source arXiv:2601.00001',
                 data={'result': {'artifacts': [{
                     'name': '2601.00001.pdf', 'release_tag': 'outreach-task-current',
                     'sha256': 'a' * 64, 'bytes': 1, 'role': 'note-pdf'}]},
                       'prompt': 'Source arXiv:2601.00001'})
        self.add('sibling', source_arxiv='2601.00001')
        self.assertEqual(self.inventory(), {'scope': 'input IDs only', 'entries': [], 'omitted': 0})

    def test_later_references_do_not_make_different_primary_sources_siblings(self):
        self.add('current', previous_result={'report':
                 'Source arXiv:2601.00001v2. We cite arXiv:2601.00002 and OEIS A000001.'})
        self.add('same', 'revising', data={'result': {
            'headline': 'Source arXiv:2601.00001v1; compared with arXiv:2601.00002',
            'report': 'Synthetic report.'}})
        self.add('different', 'revising', data={'result': {
            'headline': 'Source arXiv:2601.00002; compared with 2601.00001',
            'report': 'Source arXiv:2601.00002. We cite arXiv:2601.00001.'}})
        self.add('other', 'revising', data={'result': {
            'headline': 'Revision of 10.5281/zenodo.999999 on arXiv:2601.00003'}})
        self.add('later', 'revising', data={'result': {
            'report': 'Synthetic opening without a source. Later we cite arXiv:2601.00001.'}})
        inv = self.inventory()
        self.assertEqual(inv['scope'], 'derived source and input IDs')
        self.assertEqual([e['result_id'] for e in inv['entries']], ['same'])
        self.assertEqual(inv['omitted'], 0)

    def test_large_reports_and_artifact_references_have_bounded_projection(self):
        report = 'Source arXiv:2601.00001. ' + 'Later reference arXiv:2601.00002. ' * 20000
        self.add('current', previous_result={'report': report})
        self.add('same', 'revising', data={'result': {
            'headline': 'Source arXiv:2601.00001', 'report': {'legacy': [report]},
            'artifacts': [{'name': f'fixture-{n}.pdf', 'release_tag': 'outreach-task-same',
                           'sha256': 'a' * 64, 'bytes': 1, 'role': 'note-pdf'} for n in range(100)]}})
        self.add('long', 'revising', data={'result': {'report': report}})
        with patch.object(source_notes, 'call_native', wraps=source_notes.call_native) as native:
            inv = self.inventory()
        self.assertEqual(inv['scope'], 'derived source and input IDs')
        self.assertEqual({e['result_id'] for e in inv['entries']}, {'long', 'same'})
        payload = native.call_args.args[0]
        self.assertLess(len(canonical(payload).encode()), 32000)
        row = next(row for row in payload['tasks'] if row['id'] == 'long')
        self.assertLessEqual(len(row['data']['result']['report']), 2049)
        same = next(row for row in payload['tasks'] if row['id'] == 'same')
        self.assertNotIn('artifacts', same['data']['result'])
        self.assertNotIn('report', same['data']['result'])

    # Forward-looking DOI fields on otherwise public version evidence.
    def test_delivery_citation_uses_only_recorded_public_fields(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('sibling', source_arxiv='2601.00001')
        metadata = {'version': 3, 'version_date': '2026-12-02',
                    'paper': {'title': 'Synthetic delivered note', 'summary': 'Source 2601.00001'},
                    'origin': {'problem_ids': ['sibling']}, 'work_id': 'private-sentinel',
                    'review': {'record': {'correspondence': 'private-sentinel'}}}
        for name, doi in [('concept', {'concept_doi': '10.9999/synthetic-concept'}),
                          ('version', {'doi': '10.9999/synthetic-v3',
                                       'concept_doi': '10.9999/synthetic-concept'})]:
            self.add('sibling-' + name, source_arxiv='2601.00001')
            self.add(name, 'verified', kind='mathesis', data={'mathesis_delivery': {
                'phase': 'delivered', 'collection_envelope': {'metadata': {**metadata, **doi, 'origin': {'problem_ids': ['sibling-' + name]}}},
                'receipt': {'version': 3, 'publication': {'public': True, 'version': 3, **doi}}}})
        entries = [e for e in self.inventory()['entries'] if e.get('published')]
        self.assertEqual(len(entries), 2)
        for entry, doi in zip(entries, ['10.9999/synthetic-concept', '10.9999/synthetic-v3']):
            self.assertEqual({k: entry[k] for k in ('title', 'version', 'version_date', 'doi')},
                             dict(title='Synthetic delivered note', version=3, version_date='2026-12-02', doi=doi))
        self.assertNotIn('private-sentinel', canonical(entries))

    def test_public_identifiers_come_from_public_readback(self):
        self.add('current', paper_id='fixture')
        self.add('other', paper_id='fixture')
        for name, proof in [('a', {'collected_paper': {'id': 'published-note'}}),
                            ('b', {'receipt': {'version': 2, 'publication': {
                                'public': True, 'version': 2, 'doi': '10.9999/fixture'}}}),
                            ('c', {'receipt': {'version': 1, 'publication': {
                                'public': True, 'version': 1, 'url': 'https://example.org/paper'}}})]:
            self.add('sibling-' + name, paper_id='fixture')
            self.add(name, 'verified', kind='mathesis', data={'mathesis_delivery': {
                'phase': 'delivered', 'envelope': {'metadata': {'work_id': 'private-work',
                    'origin': {'problem_ids': ['sibling-' + name]}}}, **proof}})
        entries = self.inventory()['entries']
        self.assertEqual([e['note_id'] for e in entries if e.get('published')],
                         ['published-note', 'https://doi.org/10.9999/fixture', 'https://example.org/paper'])
        self.assertNotIn('private-work', canonical(entries))

    def test_collected_paper_dates_and_https_reading_link_are_public_citation_fields(self):
        self.add('current', paper_id='fixture')
        self.add('sibling', paper_id='fixture')
        dates = {}
        for name, versions, expected_date in [
                ('top', [], '2026-12-09'),
                ('timestamp', [{'revision': '2', 'published_on': '2026-12-08T00:00:00Z'}], '2026-12-08'),
                ('dated', [{'revision': '2', 'date': '2026-12-07'}], '2026-12-07')]:
            dates[name] = expected_date
            self.add('sibling-' + name, paper_id='fixture')
            self.add(name, 'verified', kind='mathesis', data={'mathesis_delivery': {
                'phase': 'delivered', 'public_link': {'phase': 'queued', 'request': 'private-link-request', 'revision': 2},
                'receipt': self.collection_receipt('public-' + name, 2),
                'collected_paper': {'id': 'public-' + name, 'title': 'Synthetic collected ' + name,
                    'revision': '2', 'published_on': '2026-12-09T23:10:11.123456+08:00',
                    'versions': [{'revision': '1', 'date': '2026-11-01', 'review': 'private-sentinel'}, *versions]},
                'envelope': {'metadata': {'origin': {'problem_ids': ['sibling-' + name]}}}}})
        entries = [e for e in self.inventory()['entries'] if e.get('published')]
        self.assertEqual(len(entries), 3)
        for entry in entries:
            name = entry['note_id'].removeprefix('public-')
            self.assertEqual(entry, dict(task_id_prefix='sibling-' + name, result_id='sibling-' + name,
                state='queued', replaceable=False, problem_ids=['sibling-' + name],
                published=True, note_id='public-' + name, title='Synthetic collected ' + name,
                version=2, version_date=dates[name],
                url=settings('mathesis')['base_url'].rstrip('/') + f'/papers/public-{name}?version=2'))
        self.assertNotIn('private-sentinel', canonical(entries))

    # Forward-looking version DOI must never be borrowed across revisions.
    def test_mixed_version_publication_does_not_supply_old_citation_fields(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('sibling', source_arxiv='2601.00001')
        self.add('public', 'verified', kind='mathesis', data={
            'publication_loop': {'phase': 'published', 'problem_ids': ['sibling'],
                'revision': 1, 'title': 'Synthetic first edition', 'date': '2026-10-01', 'doi': '10.9999/first'},
            'mathesis_delivery': {'phase': 'delivered',
                'collected_paper': {'id': 'synthetic-public-note', 'title': 'Synthetic third edition',
                                    'revision': '3', 'published_on': '2026-12-09T00:00:00Z'},
                'envelope': {'metadata': {'version': 3, 'origin': {'problem_ids': ['sibling']}}}}})
        entry = next(e for e in self.inventory()['entries'] if e.get('published'))
        self.assertEqual({k: entry[k] for k in ('title', 'version', 'version_date')},
                         dict(title='Synthetic third edition', version=3, version_date='2026-12-09'))
        self.assertNotIn('doi', entry)

    def test_unverified_collection_paths_do_not_supply_reading_links(self):
        self.add('current', paper_id='fixture')
        self.add('sibling', paper_id='fixture')
        for n, path in enumerate(('/papers/public-note?version=1', '/papers/public-note?version=2#private',
                                  '/papers/public-note?version=2&extra=true', '/papers/other?version=2')):
            self.add(f'public-{n}', 'verified', kind='mathesis', data={'mathesis_delivery': {
                'phase': 'delivered', 'public_link': {'phase': 'queued', 'request': 'private-link-request', 'revision': 2},
                'collected_paper': {'id': 'public-note', 'title': 'Synthetic collected note', 'revision': '2'},
                'receipt': {**self.collection_receipt('public-note', 2), 'public_path': path},
                'envelope': {'metadata': {'version': 2, 'origin': {'problem_ids': ['sibling']}}}}})
        entries = [entry for entry in self.inventory()['entries'] if entry.get('published')]
        self.assertEqual(len(entries), 1)
        self.assertTrue(all('url' not in entry for entry in entries))

    def test_primary_prose_sources_use_position_and_explicit_arxiv_markers(self):
        for headline, source, expected in [
            ('OEIS A000045: synthetic proof, extending arXiv:2601.00001', 'OEIS A000045', True),
            ('Revision of 10.5281/zenodo.999999 for doi:10.9999/synthetic-source', 'doi:10.9999/synthetic-source', True),
            ('The constant 3141.59265 determines a bound', 'arXiv:3141.59265', False),
            ('Synthetic source arXiv:math/0601001', 'arXiv:math/0601001v2', True),
            ('Synthetic source arXiv:1305.1234', 'arXiv:1305.1234v1', True),
            ('Synthetic source doi.org/10.9999/source', 'doi:10.9999/source', True),
            ('Synthetic source OEIS A000001', 'OEIS A000001', True),
        ]:
            with self.subTest(headline=headline):
                self.db.execute('DELETE FROM tasks')
                self.add('current', previous_result={'headline': headline})
                self.add('sibling', 'revising', data={'result': {'report': 'Source ' + source + '.'}})
                inv = self.inventory()
                self.assertEqual(inv['scope'], 'derived source and input IDs' if expected else 'input IDs only')
                self.assertEqual([e['result_id'] for e in inv['entries']], ['sibling'] if expected else [])
                self.assertEqual(inv['omitted'], 0)

    def test_source_free_long_chain_finishes_well_under_dispatch_timeout(self):
        self.add('current')
        for n in range(2400):
            self.add(f'chain-{n}', 'round-complete', data={'continuation_id': f'chain-{n+1}'})
        self.db.execute("UPDATE tasks SET data=json_set(data,'$.continuation_id','chain-0') WHERE id='current'")
        started = time.monotonic()
        self.assertEqual(self.inventory(), {'scope': 'input IDs only', 'entries': [], 'omitted': 0})
        self.assertLess(time.monotonic() - started, 10.0)

    def test_private_stale_and_historical_publications_are_not_public_evidence(self):
        self.add('current', paper_id='fixture')
        self.add('other', paper_id='fixture')
        for name, phase, host in [('historical', 'delivered', 'example.org'),
                                  ('private', 'published', 'github.com'),
                                  ('alias', 'published', 'WWW.GitHub.COM.:443'),
                                  ('public', 'published', 'example.org')]:
            self.add(name, 'verified', kind='mathesis', data={'publication_loop': {
                'phase': phase, 'problem_ids': ['other'], 'url': f'https://{host}/{name}/note.pdf'}})
        for name, flags in [('unknown', {}), ('private-receipt', {'public': False, 'version': 1}),
                            ('old', {'public': True, 'version': 2}), ('missing', {'public': True}),
                            ('pending', {'public': True, 'version': 1, 'state': 'pending'})]:
            self.add(name, 'verified', kind='mathesis', data={'mathesis_delivery': {
                'phase': 'delivered', 'receipt': {'version': 1, 'publication': {'id': name, **flags}},
                'envelope': {'metadata': {'origin': {'problem_ids': ['other']}}}}})
        entries = self.inventory()['entries']
        self.assertEqual([e.get('note_id') for e in entries if e.get('published')],
                         ['https://example.org/public/note.pdf'])
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]['state'], 'queued')
        self.assertNotIn('github.com', canonical(entries).lower())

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
        sibling, = self.inventory()['entries']
        self.assertNotIn('note_id', sibling)
        self.assertEqual(sibling['problem_ids'], ['second'])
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
        self.assertEqual([(r['result_id'], r.get('problem_ids'), r['own_problem']) for r in self.inventory()['entries']],
                         [('extra', None, True)])

    def test_merge_keeps_own_problem_even_when_another_note_covers_it(self):
        self.add('current', rid='P', sent_revision_result_id='P', problem_ids=['P', 'P2'],
                 note_sources=[{'task_id': 'H'}], paper_id='fixture')
        self.add('H', 'handoff-ready', paper_id='fixture')
        self.add('S', 'running', rid='P2', paper_id='fixture')
        self.passed('C', ['P', 'Q'], rid='Q', paper_id='fixture')
        self.assertEqual(self.inventory()['entries'], [
            dict(task_id_prefix='C', result_id='Q', state='handoff-ready', problem_ids=['Q'], replaceable=False),
            dict(task_id_prefix='S', result_id='P2', state='running', own_problem=True, replaceable=False)])
        self.assertIn("The problems listed in this task's own request always belong to this task",
                      note_revisions.INSTRUCTIONS)

    def test_bounded_deterministic_and_queued_last(self):
        self.add('current', paper_id='fixture')
        for n in reversed(range(27)):
            self.add(f'job-{n:02}', paper_id='fixture')
        self.add('z', 'awaiting-review', paper_id='fixture')
        inv = self.inventory()
        self.assertEqual(inv['omitted'], 4)
        self.assertIn('omitted > 0, treat unlisted same-source problems as owned by another note',
                      note_revisions.SIBLING_INVENTORY_INSTRUCTION)
        self.assertEqual([r['result_id'] for r in inv['entries']], ['z', *(f'job-{n:02}' for n in range(23))])

    def test_rendered_scope_rule_and_merge_instruction(self):
        self.add('current')
        self.add('merge', sent_revision_result_id='P', instructions=note_revisions.INSTRUCTIONS)
        for name in ('current', 'merge'):
            row = self.tasks.get(name)
            for scope in ('same source and input IDs', 'derived source and input IDs', 'input IDs only', 'unavailable'):
                with self.subTest(name=name, scope=scope):
                    snapshot = dict(scope=scope, omitted=0, entries=[])
                    row['data']['sibling_inventory'] = snapshot
                    for prompt in (local_run.prompt(row, {}, None), control.prepare_task_prompt(row, None, None, {})):
                        self.assertEqual(prompt.count(note_revisions.SIBLING_INVENTORY_INSTRUCTION), 1)
                        self.assertIn("If scope is not 'same source and input IDs' or omitted > 0, "
                                      "treat unlisted same-source problems as owned by another note.", prompt)
                        self.assertIn(canonical(snapshot), prompt)
                        self.assertIn(canonical(row['request']), prompt)
                        self.assertEqual(note_revisions.SIBLING_CITATION_INSTRUCTION in prompt,
                                         scope in ('same source and input IDs', 'derived source and input IDs'))

    def test_dispatch_citation_rule_updates_stored_markers_and_matches_rust(self):
        older = note_revisions.SIBLING_INVENTORY_MARKER + ' Immutable older sibling rule.'
        for state in ('queued', 'revising'):
            self.db.execute('DELETE FROM tasks')
            self.add('current', state, instructions=older)
            row = self.tasks.get('current')
            original = canonical(row['request'])
            for scope in ('same source and input IDs', 'derived source and input IDs', 'input IDs only', 'unavailable'):
                snapshot = dict(scope=scope, entries=[], omitted=0)
                row['data']['sibling_inventory'] = snapshot
                rendered = note_revisions.sibling_inventory_prompt(snapshot)
                native = source_notes.call_native({'schema': 'outreach.sibling-inventory-prompt.v1',
                                                   'inventory': snapshot}, program='outreach-creation-recovery')
                self.assertEqual(rendered.encode(), native.encode())
                for prompt in (local_run.prompt(row, {}, None), control.prepare_task_prompt(row, None, None, {})):
                    self.assertIn('CURRENT SIBLING CITATION RULE (replaces only older sibling-citation wording; general attribution requirements still apply)', prompt)
                    self.assertEqual(prompt.count(note_revisions.SIBLING_CITATION_INSTRUCTION),
                                     int(scope in ('same source and input IDs', 'derived source and input IDs')))
                    self.assertNotIn('find the DOI on Zenodo', rendered)
                    self.assertIn(original, prompt)
            self.assertEqual(canonical(self.tasks.get('current')['request']), original)

    def test_report_prefix_projection_matches_native_full_evidence(self):
        import copy
        self.add('sibling', source_arxiv='2601.00001')
        cases = [f'Synthetic {a} arXiv 2601.00001v2. Later arXiv:2601.00002.'
                 for a in ('R.', 'Sec.', 'Fig.', 'Lemma.', 'vs.', 'cf.', 'e.g.', 'i.e.', 'et al.',
                           'Prof.', 'Dr.', 'resp.', 'Thm.', 'Prop.', 'Eq.', 'p.', 'pp.')]
        cases += ['Synthetic opening. Later arXiv:2601.00001.',
                  ' ' * 2037 + 'arXiv:2601.000012',
                  'Synthetic opening! ' + 'Later arXiv:2601.00001. ' * 1000]
        cases += ['Synthetic.' + chr(c) + ' arXiv:2601.00001. Later arXiv:2601.00002.'
                  for c in range(0x1c, 0x20)]
        for n, report in enumerate(cases):
            self.add('current', previous_result={'report': report})
            with patch.object(source_notes, 'call_native', wraps=source_notes.call_native) as native:
                inventory = self.inventory()
            payload = copy.deepcopy(native.call_args.args[0])
            current = next(r for r in payload['tasks'] if r['id'] == 'current')
            projected = current['request']['inputs']['previous_result']['report']
            self.assertLessEqual(len(projected), 2049)
            current['request']['inputs']['previous_result']['report'] = report
            full = source_notes.call_native(payload, program='outreach-creation-recovery')
            self.assertEqual(inventory, full)
            if n < 17:
                self.assertEqual(inventory['scope'], 'derived source and input IDs')
                self.assertEqual(inventory['entries'][0]['result_id'], 'sibling')
                self.assertNotIn('Later arXiv', projected)
            if n >= len(cases) - 4:
                self.assertEqual(inventory['scope'], 'derived source and input IDs')
                self.assertIn(chr(0x1c + n - (len(cases) - 4)), projected)
            self.db.execute("DELETE FROM tasks WHERE id='current'")

    def test_offloaded_inventory_uses_original_scope_and_matches_rust(self):
        from test_prompt_offload import Releases
        self.add('current')
        for scope in ('same source and input IDs', 'derived source and input IDs', 'input IDs only'):
            row = self.tasks.get('current')
            snapshot = dict(scope=scope, omitted=0, entries=[dict(title='Synthetic note ' + 'x' * 140000)])
            row['data']['sibling_inventory'] = snapshot
            request_before = canonical(row['request'])
            releases = Releases()
            with tempfile.TemporaryDirectory() as folder:
                prompt = control.prepare_task_prompt(row, releases, folder, {})
            self.assertLess(len(prompt), control.PROMPT_MAX_CHARACTERS)
            self.assertEqual(row['data']['sibling_inventory'], snapshot)
            self.assertEqual(canonical(row['request']), request_before)
            self.assertEqual(len(releases.uploads), 1)
            payload = __import__('json').loads(releases.uploads[0][2])
            self.assertEqual(payload['fields']['data.sibling_inventory'], snapshot)
            meta = {k: v for k, v in row['data']['prompt_offload'].items() if k != 'fields'}
            rendered = note_revisions.sibling_inventory_prompt(meta, scope)
            native = source_notes.call_native({'schema': 'outreach.sibling-inventory-prompt.v1',
                'inventory': meta, 'original_scope': scope}, program='outreach-creation-recovery')
            self.assertEqual(rendered.encode(), native.encode())
            self.assertIn(rendered, prompt)
            self.assertEqual(note_revisions.SIBLING_CITATION_INSTRUCTION in prompt,
                             scope != 'input IDs only')
            if scope != 'input IDs only':
                self.assertNotIn('This inventory does not establish a shared source', prompt)
            fallback = source_notes.call_native({'schema': 'outreach.sibling-inventory-prompt.v1',
                'inventory': meta}, program='outreach-creation-recovery')
            self.assertEqual(fallback, note_revisions.sibling_inventory_prompt(meta))
            self.assertIn("Read the offloaded inventory's scope", fallback)

    def test_missing_mathesis_base_omits_url_without_losing_inventory(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('sibling', source_arxiv='2601.00001')
        self.add('public', 'verified', kind='mathesis', note_sources=[{'task_id': 'sibling'}], data={
            'mathesis_delivery': {'phase': 'delivered',
                'collected_paper': {'id': 'synthetic-note', 'title': 'Synthetic note', 'revision': '2'},
                'receipt': self.collection_receipt('synthetic-note', 2),
                'envelope': {'metadata': {'version': 2, 'origin': {'problem_ids': ['sibling']}}}}})
        with patch('managed.location.settings', return_value={}):
            inventory = self.inventory()
        self.assertEqual(inventory['scope'], 'same source and input IDs')
        entry, = inventory['entries']
        self.assertTrue(entry['published'])
        self.assertEqual(entry['title'], 'Synthetic note')
        self.assertNotIn('url', entry)

    def test_rounds_and_published_delivery_collapse_to_head_and_union_coverage(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('draft', 'round-complete', rid='line', source_arxiv='2601.00001',
                 problem_ids=['first'], data={'continuation_id': 'head'})
        self.add('head', 'handoff-ready', rid='line', source_arxiv='2601.00001', problem_ids=['second'])
        self.add('public', 'verified', kind='mathesis', note_sources=[{'task_id': 'head'}], data={
            'mathesis_delivery': {'phase': 'delivered',
                'collected_paper': {'id': 'synthetic-note', 'title': 'Synthetic note',
                                    'revision': '2', 'published_on': '2026-12-09T00:00:00Z'},
                'receipt': self.collection_receipt('synthetic-note', 2),
                'envelope': {'metadata': {'version': 2, 'origin': {'problem_ids': ['line', 'covered']}}}}})
        entry, = self.inventory()['entries']
        self.assertEqual(entry['task_id_prefix'], 'head')
        self.assertEqual(entry['result_id'], 'line')
        self.assertEqual(entry['state'], 'handoff-ready')
        self.assertFalse(entry['replaceable'])
        self.assertEqual(entry['problem_ids'], ['covered', 'first', 'line', 'second'])
        self.assertTrue(entry['published'])
        self.assertEqual(entry['version_date'], '2026-12-09')
        self.assertTrue(entry['url'].endswith('/papers/synthetic-note?version=2'))
        self.assertEqual(self.inventory()['omitted'], 0)

    def test_parent_only_round_links_choose_live_head_not_update_counter(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('draft', 'round-complete', rid='line', source_arxiv='2601.00001')
        self.db.execute("UPDATE tasks SET revision=90 WHERE id='draft'")
        self.add('uplift', 'queued', rid='line', source_arxiv='2601.00001', note_round='uplift',
                 automation_parent={'task_id': 'draft', 'result_hash': 'a' * 64})
        entry, = self.inventory()['entries']
        self.assertEqual((entry['task_id_prefix'], entry['state']), ('uplift', 'queued'))
        self.assertFalse(entry['replaceable'])

    def test_live_round_with_superseded_successor_is_retained(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('live', 'revising', rid='line', source_arxiv='2601.00001', data={'continuation_id': 'retired'})
        self.add('retired', 'superseded', rid='line', source_arxiv='2601.00001',
                 automation_parent={'task_id': 'live', 'result_hash': 'a' * 64})
        inventory = self.inventory()
        entry, = inventory['entries']
        self.assertEqual((entry['task_id_prefix'], entry['state']), ('live', 'revising'))
        self.assertEqual(inventory['omitted'], 0)

    def test_superseded_history_does_not_block_queued_head_replaceability(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('old', 'superseded', rid='line', source_arxiv='2601.00001')
        self.add('head', rid='line', source_arxiv='2601.00001')
        entry, = self.inventory()['entries']
        self.assertEqual(entry['task_id_prefix'], 'head')
        self.assertTrue(entry['replaceable'])

    def test_all_superseded_note_rounds_keep_their_public_delivery(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('retired', 'superseded', rid='line', source_arxiv='2601.00001')
        self.add('public', 'verified', kind='mathesis', note_sources=[{'task_id': 'retired'}], data={
            'mathesis_delivery': {'phase': 'delivered',
                'collected_paper': {'id': 'synthetic-note', 'title': 'Synthetic note',
                                    'revision': '2', 'published_on': '2026-12-09T00:00:00Z'},
                'receipt': self.collection_receipt('synthetic-note', 2),
                'envelope': {'metadata': {'version': 2, 'origin': {'problem_ids': ['line']}}}}})
        published, = [entry for entry in self.inventory()['entries'] if entry.get('published')]
        self.assertEqual(published['state'], 'verified')
        self.assertEqual(published['title'], 'Synthetic note')
        self.assertTrue(published['url'].endswith('/papers/synthetic-note?version=2'))

    def test_unlinked_head_ties_use_physical_arrival_not_update_counter(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('older', 'round-complete', rid='line', source_arxiv='2601.00001')
        self.db.execute("UPDATE tasks SET revision=99 WHERE id='older'")
        self.add('later', 'queued', rid='line', source_arxiv='2601.00001')
        entry, = self.inventory()['entries']
        self.assertEqual((entry['task_id_prefix'], entry['state']), ('later', 'queued'))

    def test_coverage_outside_source_is_anonymous_and_overlap_only(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('sibling', 'awaiting-review', source_arxiv='2601.00001')
        self.add('other', 'awaiting-review', problem_ids=['sibling', 'unrelated'])
        inventory = self.inventory()
        anonymous, = [e for e in inventory['entries'] if 'result_id' not in e]
        self.assertEqual(anonymous, dict(state='awaiting-review', replaceable=False, problem_ids=['sibling']))

    def test_skipped_evidence_counts_result_lines_instead_of_rounds(self):
        self.add('current', source_arxiv='2601.00001')
        for name in ('bad-a', 'bad-b'):
            self.add(name, 'running', rid='unreadable-line')
            self.db.execute("UPDATE tasks SET data='invalid-json' WHERE id=?", (name,))
        with redirect_stderr(StringIO()) as log:
            inventory = self.inventory()
        self.assertEqual(inventory['entries'], [])
        self.assertEqual(inventory['omitted'], 1)
        self.assertEqual(log.getvalue(), 'sibling-inventory skipped=1\n')

    def test_cap_and_replaceability_are_counted_in_lines(self):
        self.add('current', source_arxiv='2601.00001')
        for n in range(26):
            self.add(f'draft-{n:02}', 'round-complete', rid=f'line-{n:02}', source_arxiv='2601.00001',
                     data={'continuation_id': f'head-{n:02}'})
            self.add(f'head-{n:02}', rid=f'line-{n:02}', source_arxiv='2601.00001')
        inventory = self.inventory()
        self.assertEqual(len(inventory['entries']), 24)
        self.assertEqual(inventory['omitted'], 2)
        self.assertTrue(all(e['task_id_prefix'].startswith('head-') for e in inventory['entries']))
        self.assertTrue(all(e['state'] == 'queued' and not e['replaceable'] for e in inventory['entries']))

    def test_skipped_publication_rounds_use_recoverable_request_parent(self):
        self.add('current', source_arxiv='2601.00001')
        self.add('head', source_arxiv='2601.00001')
        for name in ('delivery-a', 'delivery-b'):
            self.add(name, 'verified', kind='mathesis', note_sources=[{'task_id': 'head'}])
            self.db.execute("UPDATE tasks SET data='invalid-json' WHERE id=?", (name,))
        with redirect_stderr(StringIO()) as log:
            inventory = self.inventory()
        self.assertEqual(inventory['omitted'], 1)
        self.assertEqual(log.getvalue(), 'sibling-inventory skipped=1\n')
        self.assertEqual(inventory['entries'][0]['task_id_prefix'], 'head')
        self.assertFalse(inventory['entries'][0]['replaceable'])

    def test_older_merge_wording_is_not_duplicated(self):
        older = note_revisions.INSTRUCTIONS.replace('check the sibling inventory. The problems',
                                                    'check the sibling inventory. All problems')
        self.add('current', sent_revision_result_id='P', instructions=older)
        row = self.tasks.get('current')
        for prompt in (local_run.prompt(row, {}, None), control.prepare_task_prompt(row, None, None, {})):
            self.assertEqual(prompt.count('For short notes, check the sibling inventory.'), 1)
            self.assertIn(canonical(row['request']), prompt)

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
