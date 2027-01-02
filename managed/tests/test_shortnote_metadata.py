"""Legacy metadata admission uses preserved bytes and the agent repair flow."""
from contextlib import redirect_stderr
import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from managed import automation, control, local_run, note_revisions, pipeline, publication
from test_packet_artifact import PacketReleases
from test_result_repair import RepairCMA
from test_tasks import request
from test_tasks import use_fixture_workflow_revisions


class MetadataAcceptanceTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.remote = PacketReleases()
        self.ledger = control.Ledger(self.remote, self.root)
        self.addCleanup(self.ledger.tasks.close)
        self.row = self.ledger.tasks.add({**request('note-1', kind='shortnote'), 'inputs': {'result_id': 'alpha'}})
        self.metadata = {'id': 'alpha', 'revision': 1, 'problem_ids': ['alpha'], 'topic': 'Question',
                         'title': '  A theorem: α e\u0301  ', 'creators': [{'name': 'Example Author'}],
                         'abstract': 'Line one.\nLine two.  ', 'summary': 'Checked result.',
                         'license': 'cc-by-4.0', 'evidence_url': 'https://example.invalid/proof'}
        self.raw = {}
        self.cfg = {'paused': False, 'kinds': {'shortnote': True}, 'max_active': 1, 'agent_template': {}}

    def result(self, metadata, tex=b'Synthetic source'):
        artifacts = []
        files = [('metadata.json', metadata if isinstance(metadata, bytes) else publication.notes.w.encode(metadata), 'evidence'),
                 ('note.tex', tex, 'note-tex'), ('note.pdf', b'%PDF-Synthetic', 'note-pdf')]
        for name, raw, role in files:
            sha = hashlib.sha256(raw).hexdigest()
            self.raw[sha] = raw
            artifacts.append({'release_tag': 'outreach-task-note-1', 'name': name, 'role': role,
                              'bytes': len(raw), 'sha256': sha, 'agent_path': 'deliverables/' + name})
        return {'schema_version': 1, 'task_id': 'note-1', 'outcome': 'completed',
                'report': 'Checked synthetic result.', 'packet': None, 'artifacts': artifacts,
                'formalization_gaps': [], 'value_assessment': {
                    'verdict': 'incremental', 'reasons': 'Includes the boundary case.'}}

    def agent(self, initial, corrected=None):
        cma = RepairCMA(self.result(initial))
        cma.corrected = self.result(corrected if corrected is not None else initial)
        cma.artifact = lambda agent, name, size, sha: self.raw[sha]
        return cma

    def tick(self, cma):
        control.advance(self.ledger, cma, self.cfg, self.root)
        return self.ledger.tasks.get('note-1')

    def sibling(self, task_id, result_id, state, *, problem_ids=None, **data):
        tasks = self.ledger.tasks
        inputs = {'pipeline': {'result_id': result_id}, 'problem_ids': problem_ids or []}
        row = tasks.add({**request(task_id, kind='shortnote'), 'inputs': inputs})
        if state != 'queued':
            data.setdefault('result', {'outcome': 'completed', 'artifacts': [], 'packet': None})
            row = tasks.update(row['id'], row['revision'], state, data)
        return row

    def test_sibling_owned_ids_bounce_and_reach_the_revision_request(self):
        self.sibling('sibling-fixture-a', 'beta', 'awaiting-review', result={'headline': 'Beta theorem'})
        self.sibling('sibling-fixture-b', 'gamma', 'verified', result={'headline': 'Gamma theorem'})
        row = self.tick(self.agent({**self.metadata, 'problem_ids': ['gamma', 'alpha', 'beta']}))
        self.assertEqual(row['state'], 'bounced')
        self.assertEqual(row['data']['shortnote_problem_ids'], ['alpha', 'beta', 'gamma'])
        review = row['data']['review']
        self.assertEqual(review['reviewer'], 'shortnote-sibling-ownership')
        self.assertEqual(review['verdict'], 'BOUNCE')
        for problem, headline in (('beta', 'Beta theorem'), ('gamma', 'Gamma theorem')):
            self.assertIn(f'Problem ID `{problem}` is owned by the sibling note line “{headline}”',
                          review['reason'])
            self.assertIn(f'Remove `{problem}` from problem_ids', review['reason'])
        self.assertIn('a credited mention', review['reason'])
        self.assertFalse(any(r['binding']['task_id'] == row['id'] for r in self.ledger.tasks.reviews()))

        self.cfg['automation'] = {'enabled': True}
        automation.reconcile(self.ledger, self.cfg, self.root, 'a' * 40)
        parent = self.ledger.tasks.get(row['id'])
        self.assertEqual(parent['state'], 'revising')
        inputs = self.ledger.tasks.get(parent['data']['continuation_id'])['request']['inputs']
        self.assertEqual(inputs['review_feedback'], review)
        self.assertEqual({entry['result_id'] for entry in inputs['sibling_notes']}, {'beta', 'gamma'})

    def test_own_line_and_queued_or_superseded_siblings_can_enter_review(self):
        self.sibling('earlier-fixture', 'alpha', 'round-complete')
        self.sibling('queued-fixture', 'beta', 'queued')
        self.sibling('superseded-fixture', 'gamma', 'superseded')
        row = self.tick(self.agent({**self.metadata, 'problem_ids': ['alpha', 'beta', 'gamma']}))
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertNotIn('review', row['data'])

    def test_merge_request_keeps_its_own_problem_ids(self):
        ids = ['alpha', 'beta', 'gamma', 'delta', 'epsilon', 'zeta']
        for problem in ids[1:]:
            self.sibling('sibling-' + problem, problem, 'handoff-ready')
        row = {**self.row, 'request': {**self.row['request'], 'inputs': {
            'pipeline': {'result_id': 'alpha'}, 'sent_revision_result_id': 'beta',
            'problem_ids': ['alpha', 'beta', 'gamma'], 'result_ids': ['delta'],
            'result_problem': {'id': 'epsilon'}, 'result': {'problem': {'id': 'zeta'}}}}}
        metadata = {**self.metadata, 'problem_ids': ids}
        data = {'result': self.result(metadata)}
        presentation = {'metadata.json': json.dumps(metadata), 'note.tex': 'Synthetic source'}
        self.assertEqual(control.collected_state(data, presentation, self.ledger.tasks, row), 'awaiting-review')
        self.assertEqual(data['shortnote_problem_ids'], sorted(ids))

    def test_sibling_started_states_use_the_held_result_outcome(self):
        tasks = self.ledger.tasks
        sibling = self.sibling('sibling-fixture', 'beta', 'queued')
        metadata = {**self.metadata, 'problem_ids': ['alpha', 'beta']}
        presentation = {'metadata.json': json.dumps(metadata), 'note.tex': 'Synthetic source'}
        for state, evidence, expected in (
                ('held', {}, 'awaiting-review'),
                ('held', {'result': {'outcome': 'completed'}}, 'bounced'),
                ('approved', {}, 'bounced'),
                ('awaiting-user', {}, 'bounced')):
            with self.subTest(state=state, evidence=evidence):
                sibling = tasks.update(sibling['id'], sibling['revision'], state, evidence)
                data = {'result': self.result(metadata)}
                self.assertEqual(control.collected_state(data, presentation, tasks, self.row), expected)

    def test_collection_enters_review_when_ownership_is_unavailable(self):
        tasks = self.ledger.tasks
        sibling = self.sibling('sibling-fixture', 'beta', 'approved')
        metadata = {**self.metadata, 'problem_ids': ['alpha', 'beta']}
        presentation = {'metadata.json': json.dumps(metadata), 'note.tex': 'Synthetic source'}

        tasks.db.execute("UPDATE tasks SET request='invalid JSON' WHERE id=?", (sibling['id'],))
        data = {'result': self.result(metadata)}
        self.assertEqual(control.collected_state(data, presentation, tasks, self.row), 'awaiting-review')
        self.assertIn('ownership check unavailable (OperationalError)', data['result']['report'])
        self.assertEqual(data['shortnote_problem_ids'], ['alpha', 'beta'])
        self.assertNotIn('review', data)

        data = {'result': self.result(metadata)}
        presentation['note.tex'] = 'EXAMPLE_ROW & ??\n'
        self.assertEqual(control.collected_state(data, presentation, tasks, self.row), 'bounced')
        self.assertEqual(data['review']['reviewer'], 'shortnote-presentation-lint')
        self.assertIn('ownership check unavailable (OperationalError)', data['result']['report'])

    def test_collection_propagates_presentation_failure(self):
        data = {'result': self.result(self.metadata)}
        presentation = {'metadata.json': json.dumps(self.metadata), 'note.tex': 'Synthetic source'}
        with patch.object(control, 'presentation_native', side_effect=OSError('synthetic detail')):
            with self.assertRaisesRegex(OSError, 'synthetic detail'):
                control.collected_state(data, presentation, self.ledger.tasks, self.row)

    def test_request_snapshots_only_matching_siblings_and_keeps_the_newest_thirty(self):
        tasks = self.ledger.tasks
        extra_ids = [f'problem-{i:02}' for i in range(25)]
        for i in range(34):
            sibling = self.sibling(f'sibling-fixture-{i}', f'fixture-{i}', 'awaiting-review',
                                   problem_ids=['alpha', *(extra_ids if i == 33 else [])],
                                   result={'headline': 'é' * 220},
                                   shortnote_problem_ids=['checked-fixture'])
            tasks.db.execute('UPDATE tasks SET updated=? WHERE id=?', (i, sibling['id']))
        self.sibling('same-line-fixture', 'alpha', 'awaiting-review')
        self.sibling('superseded-fixture', 'superseded', 'superseded', problem_ids=['alpha'])
        self.sibling('unrelated-fixture', 'unrelated', 'awaiting-review')
        identity = {'fixture': 'new-note'}
        def build():
            return pipeline.request('shortnote', identity, 'fixture', {'result_id': 'alpha'}, 'a' * 40,
                                    tasks=tasks)

        value = build()
        entries = value['inputs']['sibling_notes']
        self.assertEqual([entry['result_id'] for entry in entries], [f'fixture-{i}' for i in range(33, 3, -1)])
        self.assertEqual(entries[0], {'result_id': 'fixture-33', 'state': 'awaiting-review',
                                      'problem_ids': ['alpha', 'checked-fixture', *extra_ids[:18]],
                                      'headline': 'é' * 200})
        bound = tasks.add(value)
        self.sibling('newer-fixture', 'newer', 'awaiting-review', problem_ids=['alpha'])
        self.assertEqual(tasks.add(build())['request_hash'], bound['request_hash'])

        legacy = pipeline.request('shortnote', 'legacy-fixture', 'fixture', {'result_id': 'alpha'}, 'a' * 40)
        queued = tasks.add(legacy)
        rebuilt = pipeline.request('shortnote', 'legacy-fixture', 'fixture', legacy['inputs'], 'a' * 40, tasks=tasks)
        self.assertEqual(tasks.add(rebuilt), queued)
        self.assertNotIn('sibling_notes', rebuilt['inputs'])

    def test_request_snapshot_failure_omits_context(self):
        tasks = self.ledger.tasks
        def build():
            return pipeline.request('shortnote', 'snapshot-fixture', 'fixture', {'result_id': 'alpha'},
                                    'a' * 40, tasks=tasks)

        with patch('managed.source_notes.call_native', side_effect=OSError('synthetic detail')), \
                redirect_stderr(io.StringIO()) as log:
            self.assertEqual(build()['inputs'], {'result_id': 'alpha'})
        self.assertIn('shortnote-siblings unavailable=1', log.getvalue())
        self.assertNotIn('synthetic detail', log.getvalue())

        sibling = self.sibling('old-fixture', 'beta', 'awaiting-review', result={'headline': 1})
        with redirect_stderr(io.StringIO()):
            self.assertEqual(build()['inputs'], {'result_id': 'alpha'})
        tasks.update(sibling['id'], sibling['revision'], 'awaiting-review', {'result': {'note_sources': {}}})
        with redirect_stderr(io.StringIO()):
            self.assertEqual(build()['inputs'], {'result_id': 'alpha'})

    def test_allowlisted_metadata_enters_review_without_changing_reviewed_bytes(self):
        metadata = {**self.metadata, **{key: ['synthetic evidence']
                                      for key in publication.EVIDENCE_METADATA_FIELDS}}
        cma = self.agent(metadata)
        row = self.tick(cma)
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertEqual(json.loads(self.remote.files['outreach-task-note-1', 'metadata.json']), metadata)
        self.assertNotIn('repair_error', row['data'])

    def test_blockers_go_directly_to_one_bound_revision(self):
        instruction = note_revisions.TEMPLATE_COMMENT_INSTRUCTION
        locator = note_revisions.LOCATOR_INSTRUCTION
        attribution = note_revisions.ATTRIBUTION_INSTRUCTION
        problem_statement = note_revisions.PROBLEM_STATEMENT_INSTRUCTION
        self.assertIn(f'{instruction}\n{locator}\n{attribution}\n{problem_statement}', control.task_prompt(self.row))
        self.assertIn(f'{instruction} {locator} {attribution} {problem_statement}', note_revisions.INSTRUCTIONS)
        tex = b'Title\n% Give checked bibliographic details\nEXAMPLE_ROW & ??\n'
        cma = RepairCMA(self.result({**self.metadata, 'abstract': 'By codex-fixture'}, tex))
        cma.artifact = lambda agent, name, size, sha: self.raw[sha]
        row = self.tick(cma)
        self.assertEqual(row['state'], 'bounced')
        self.assertFalse(self.ledger.tasks.reviews())
        self.assertNotIn('repair_error', row['data'])
        self.assertNotIn('review_history', row['data'])
        review = row['data']['review']
        self.assertEqual(review['reviewer'], 'shortnote-presentation-lint')
        self.assertEqual(review['verdict'], 'BOUNCE')
        self.assertIn(instruction, review['reason'])
        for finding in ('metadata.json:', 'codex-fixture', 'note.tex:2: template instruction % Give',
                        'note.tex:3: code identifier EXAMPLE_ROW', 'note.tex:3: unresolved reference'):
            self.assertIn(finding, review['reason'])
        self.assertEqual(self.remote.files['outreach-task-note-1', 'note.tex'], tex)
        self.cfg['automation'] = {'enabled': True}
        for _ in range(2):
            automation.reconcile(self.ledger, self.cfg, self.root, 'a' * 40)
        parent = self.ledger.tasks.get(row['id'])
        self.assertEqual(parent['state'], 'revising')
        self.assertEqual(len(self.ledger.tasks.all()), 2)
        child = self.ledger.tasks.get(parent['data']['continuation_id'])
        automation.parent_gate(child['request'], self.ledger.tasks)
        inputs = child['request']['inputs']
        self.assertEqual(inputs['review_feedback'], review)
        self.assertEqual(inputs['previous_result'], row['data']['result'])
        self.assertEqual(inputs['review_revisions'], 1)
        self.assertIn(note_revisions.OWN_UPSTREAM_CREDIT_INSTRUCTION, control.task_prompt(child))

    def test_own_upstream_credit_policy_matches_writer_instruction(self):
        instruction = (
            'In a short note, before claiming an answer as new, search the public upstream repository '
            'the-omega-institute/trureturing at a pinned revision (filter its file tree, Lean files and Blueprint '
            "digests locally or read through the GitHub contents API by the source paper's title, problem or "
            "question number and the source author's surname; never put a personal name into an outside search "
            'engine) and our own published notes for an earlier answer to the same question or a special case, '
            'other than the upstream result and pinned Lean files this note presents. When one exists, credit it '
            'where the note uses it and in the prior-work paragraph: a trureturing answer by its pinned public '
            '.lean file link, declaration name and the date it first appeared upstream; a published note of ours '
            'by exact title, version, date and DOI, as for sibling notes. State precisely what this note adds. '
            'Such earlier answers of ours are not third-party prior work: keep them out of the structured '
            'prior_work_check and out of the title.'
        )
        self.assertEqual(note_revisions.OWN_UPSTREAM_CREDIT_INSTRUCTION, instruction)
        policy = json.loads((control.ENGINE_ROOT / 'managed/research/workflow.json').read_text())['short_note']
        self.assertEqual(policy['prior_work_check']['own_upstream_credit'], instruction)
        repairs = ' '.join(policy['uplift_round']['required_repairs'])
        self.assertIn(
            "Never call our own trureturing or Lean development a 'prior proof' in the title or in "
            'prior_work_check; an earlier trureturing answer to the same question is credited in the prior-work '
            'paragraph as prior_work_check.own_upstream_credit says.',
            repairs)
        self.assertIn(
            '; our own trureturing or Mathesis records are not third-party prior work: cite them in the '
            'verification section, and cite an earlier answer of ours to the same question also in the prior-work '
            'paragraph (prior_work_check.own_upstream_credit).',
            repairs)
        self.assertTrue(note_revisions.ATTRIBUTION_INSTRUCTION.endswith(instruction))
        self.assertIn(instruction, note_revisions.INSTRUCTIONS)

    def test_own_upstream_credit_excludes_the_presented_upstream_result(self):
        self.assertIn(
            'other than the upstream result and pinned Lean files this note presents',
            note_revisions.OWN_UPSTREAM_CREDIT_INSTRUCTION)

    def test_review_bounces_uncredited_earlier_answers(self):
        review = (control.ENGINE_ROOT / 'managed/research/review.md').read_text()
        self.assertIn(
            'BOUNCE a note whose title or abstract presents a previously proved result as\n'
            "new, that restates a passed sibling note's results without citing it, or that\n"
            "labels a counterexample 'refuted-and-corrected' without a corrected statement.\n"
            'Also BOUNCE a short note that presents as new an answer the public trureturing\n'
            'repository or one of our published notes gave earlier (other than the upstream\n'
            'result and pinned Lean files the note itself presents), unless it credits that\n'
            'answer with its pinned file, declaration and date (or title, version, date and\n'
            'DOI) and states what the note adds.\n',
            review)

    def test_own_upstream_credit_reaches_every_shortnote_writer_prompt(self):
        instruction = note_revisions.OWN_UPSTREAM_CREDIT_INSTRUCTION
        paths = {
            'draft': {'note_round': 'draft'},
            'standalone': {},
            'initial-uplift': {'note_round': 'uplift'},
            'closure': {'automation_parent': {'purpose': 'shortnote-closure'}},
            'value-uplift': {'automation_parent': {'purpose': 'shortnote-value-uplift'}},
            'review-revision': {'review_feedback': {'verdict': 'BOUNCE', 'reason': '1. Cite the earlier answer.'}},
            'user-answer': {'automation_parent': {'purpose': 'user-answer'}},
            'guard-continuation': {'automation_parent': {'purpose': 'guard-continuation'}},
            'sent-revision-merge': {'sent_revision_result_id': 'alpha',
                                    'instructions': note_revisions.INSTRUCTIONS},
        }
        for path, inputs in paths.items():
            for split in (False, True):
                row = copy.deepcopy(self.row)
                row['request']['inputs'].update(inputs)
                if split:
                    row['request']['policy_revision'] = 'b' * 40
                prompts = {
                    'cma': control.prepare_task_prompt(row, None, None, {}),
                    'local': local_run.prompt(row, {}, None),
                    'remote': local_run.prompt(row, {}, None, {'service': 'fixture'}),
                }
                for lane, prompt in prompts.items():
                    with self.subTest(path=path, split=split, lane=lane):
                        self.assertEqual(prompt.split('TASK:\n', 1)[0].count(instruction), 1)
                        self.assertIn('the one permitted and required process sentence', ' '.join(prompt.split()))
                        self.assertEqual(prompt.count(note_revisions.SIBLING_INVENTORY_INSTRUCTION), 1)

    def test_citation_style_is_in_the_reviewed_report_only(self):
        tex = b'See the proof.\n\\cite{demo}\n'
        cma = RepairCMA(self.result(self.metadata, tex))
        cma.artifact = lambda agent, name, size, sha: self.raw[sha]
        row = self.tick(cma)
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertNotIn('review', row['data'])
        result = row['data']['result']
        self.assertIn('note.tex:2: move citation before the period: \\cite{demo}', result['report'])
        self.assertEqual(len(self.ledger.tasks.reviews()), 1)
        control.validate_result(result, row)

    def test_verified_progress_does_not_skip_presentation(self):
        result = self.result(self.metadata, b'Synthetic\nSAMPLE_TOKEN')
        for a in result['artifacts']:
            self.remote.files[a['release_tag'], a['name']] = self.raw[a['sha256']]
        progress = {control.artifact_key(self.remote, a): 'verified' for a in result['artifacts']}
        presentation = {}
        self.assertTrue(control.verify_artifacts(result, self.remote, self.root, progress=progress,
                                                 shortnote=True, presentation=presentation))
        data = {'result': result}
        self.assertEqual(control.collected_state(data, presentation, self.ledger.tasks, self.row), 'bounced')
        self.assertIn('note.tex:2: code identifier SAMPLE_TOKEN', data['review']['reason'])

    def check_repair(self, metadata, reason):
        cma = self.agent(metadata, self.metadata)
        row = self.tick(cma)
        self.assertEqual(row['state'], 'held')
        self.assertIn(reason, row['data']['repair_error'])
        self.assertFalse(self.ledger.tasks.reviews())
        self.assertNotIn(('outreach-task-note-1', 'metadata.json'), self.remote.files)
        row = self.tick(cma)
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertEqual(row['data']['repair_attempts'], 1)
        self.assertIn(reason, row['data']['repairs'][0]['prompt'])
        self.assertEqual(len(cma.creates), 1)
        self.assertEqual(json.loads(self.remote.files['outreach-task-note-1', 'metadata.json']), self.metadata)

    def test_unknown_metadata_key_returns_to_same_agent_for_revision(self):
        self.check_repair({**self.metadata, 'unknown': True}, "unknown fields ['unknown']")

    def test_missing_metadata_key_returns_to_same_agent_for_revision(self):
        metadata = copy.deepcopy(self.metadata); metadata.pop('title')
        self.check_repair(metadata, "missing fields ['title']")

    def test_duplicate_metadata_key_can_be_repaired_before_preservation(self):
        raw = publication.notes.w.encode(self.metadata).rstrip()[:-1] + b', "revision": 1}'
        self.check_repair(raw, 'Duplicate JSON key: revision')

    def test_nested_duplicate_metadata_key_can_be_repaired(self):
        raw = publication.notes.w.encode(self.metadata).replace(
            b'"Example Author"', b'"Example Author", "name": "Other Author"')
        self.check_repair(raw, 'Duplicate JSON key: name')

    def test_lone_surrogate_metadata_can_be_repaired_before_preservation(self):
        raw = json.dumps({**self.metadata, 'title': '\ud800'}).encode()
        self.check_repair(raw, 'surrogates not allowed')

    def test_nonfinite_evidence_can_be_repaired_before_preservation(self):
        raw = json.dumps(self.metadata).encode()[:-1] + b', "finite_checks": 1e400}'
        self.check_repair(raw, 'Out of range float values')

    def test_manifest_precedence_skips_unused_legacy_metadata(self):
        for name in ('note-v1.json', 'handoff.json'):
            with self.subTest(name=name):
                result = self.result(b'{"unused": true}')
                raw = b'{}'
                self.raw[hashlib.sha256(raw).hexdigest()] = raw
                result['artifacts'].append({**result['artifacts'][0], 'name': name,
                    'agent_path': 'deliverables/' + name, 'bytes': len(raw),
                    'sha256': hashlib.sha256(raw).hexdigest()})
                cma = RepairCMA(result)
                cma.artifact = lambda agent, name, size, sha: self.raw[sha]
                self.assertTrue(control.verify_artifacts(
                    result, self.remote, self.root, cma, 'synthetic-agent', shortnote=True))

    def test_cached_readback_does_not_bypass_metadata_validation(self):
        result = self.result({**self.metadata, 'unknown': True})
        for artifact in result['artifacts']:
            self.remote.files[artifact['release_tag'], artifact['name']] = self.raw[artifact['sha256']]
            artifact.pop('agent_path')
        progress = {control.artifact_key(self.remote, a): 'verified' for a in result['artifacts']}
        with self.assertRaisesRegex(ValueError, 'unknown'):
            control.verify_artifacts(result, self.remote, self.root, progress=progress, shortnote=True)

    def test_projection_keeps_public_validator_strict(self):
        with self.assertRaisesRegex(ValueError, 'Unexpected or missing fields'):
            publication.notes.w.validate_metadata({**self.metadata, 'finite_checks': []})
        with self.assertRaisesRegex(ValueError, 'Revision must be a positive integer'):
            publication.reviewed_metadata({**self.metadata, 'revision': True})


class ReviewedJSONTests(unittest.TestCase):
    def test_nonfinite_numbers_are_invalid_in_public_and_evidence_fields(self):
        for token in (b'NaN', b'Infinity', b'-Infinity', b'1e400', b'-1e400'):
            for field in (b'title', b'finite_checks'):
                with self.subTest(token=token, field=field):
                    with self.assertRaises(publication.InvalidPackage):
                        publication.reviewed_json(b'{"' + field + b'":' + token + b'}')

    def test_lone_surrogates_are_invalid_in_keys_and_nested_values(self):
        for raw in (br'{"title":"\ud800"}', br'{"title":"\udfff"}',
                    br'{"finite_checks":[{"value":"\ud800"}]}', br'{"\ud800":true}'):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(publication.InvalidPackage, 'surrogates not allowed'):
                    publication.reviewed_json(raw)

    def test_valid_surrogate_pair_has_canonical_utf8(self):
        self.assertEqual(publication.reviewed_json(br'{"title":"\ud83d\ude00"}'), {'title': '😀'})

    def test_excessive_nesting_is_invalid(self):
        raw = b'{"finite_checks":' + b'[' * 10000 + b'0' + b']' * 10000 + b'}'
        with self.assertRaises(publication.InvalidPackage):
            publication.reviewed_json(raw)

    def test_non_utf8_and_integer_conversion_limit_are_invalid(self):
        for raw in (b'{"title":"\xff"}', b'{"revision":' + b'1' * 4301 + b'}'):
            with self.subTest(raw=raw[:30]):
                with self.assertRaises(publication.InvalidPackage):
                    publication.reviewed_json(raw)
