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
from managed import control, local_run, note_revisions, pipeline, source_notes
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
        self.assertEqual(len(entries), 7)
        self.assertEqual([e['task_id_prefix'] for e in entries if e['replaceable']], ['fresh'])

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
        private, queued = self.inventory()['entries']
        self.assertEqual(queued['result_id'], 'other')
        self.assertEqual(private, dict(state='verified', problem_ids=['other'], replaceable=False))

    def test_public_identifiers_come_from_public_readback(self):
        self.add('current', paper_id='fixture')
        self.add('other', paper_id='fixture')
        for name, proof in [('a', {'collected_paper': {'id': 'published-note'}}),
                            ('b', {'receipt': {'version': 2, 'publication': {
                                'public': True, 'version': 2, 'doi': '10.9999/fixture'}}}),
                            ('c', {'receipt': {'version': 1, 'publication': {
                                'public': True, 'version': 1, 'url': 'https://example.org/paper'}}})]:
            self.add(name, 'verified', kind='mathesis', data={'mathesis_delivery': {
                'phase': 'delivered', 'envelope': {'metadata': {'work_id': 'private-work',
                    'origin': {'problem_ids': ['other']}}}, **proof}})
        entries = self.inventory()['entries']
        self.assertEqual([e['note_id'] for e in entries if e.get('published')],
                         ['published-note', 'https://doi.org/10.9999/fixture', 'https://example.org/paper'])
        self.assertNotIn('private-work', canonical(entries))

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
        self.assertEqual(entries.count(dict(state='verified', replaceable=False, problem_ids=['other'])), 7)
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
        publication, sibling = self.inventory()['entries']
        self.assertNotIn('note_id', publication)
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
            for scope in ('same source and input IDs', 'input IDs only', 'unavailable'):
                with self.subTest(name=name, scope=scope):
                    snapshot = dict(scope=scope, omitted=0, entries=[])
                    row['data']['sibling_inventory'] = snapshot
                    for prompt in (local_run.prompt(row, {}, None), control.prepare_task_prompt(row, None, None, {})):
                        self.assertEqual(prompt.count(note_revisions.SIBLING_INVENTORY_INSTRUCTION), 1)
                        self.assertIn("If scope is not 'same source and input IDs' or omitted > 0, "
                                      "treat unlisted same-source problems as owned by another note.", prompt)
                        self.assertIn(canonical(snapshot), prompt)
                        self.assertIn(canonical(row['request']), prompt)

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
