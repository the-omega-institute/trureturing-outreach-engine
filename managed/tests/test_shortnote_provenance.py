"""Synthetic final notes exercise the same-agent result repair boundary."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from managed import control, local_run, publication
from test_packet_artifact import PacketReleases
from test_result_repair import RepairCMA
from test_tasks import request, use_fixture_workflow_revisions


LEAN = "The examples' authors supplied the argument and the Lean formalization, then checked the figures."
WRITTEN = "The examples' authors supplied the argument, then checked the figures."
PROVENANCE_RULE = {'short_note': {'uplift_round': {'required_repairs': [
    'Verify all the examples.',
    f"Close the verification section with one plain provenance sentence, adapted to the facts: "
    f"'{LEAN}' (drop the Lean clause when there is none). Keep it out of metadata.",
]}}}
WORKFLOW = copy.deepcopy(PROVENANCE_RULE)
WORKFLOW['short_note']['uplift_round']['required_repairs'].append(
    'Use labels for the sample authors. Never write he, his, she or her in this example.')
HEADER = r'\section*{Verification and scope}'
PROOF = r'The \href{https://example.invalid/Sample.lean#L7}{source} proves the lemma.'
PRONOUN_RULE = {'short_note': {'uplift_round': {'required_repairs': [
    'Do not use gendered third-person pronouns for any person. Name the person or cite the source.',
]}}}
PRONOUN_LABEL = 'Gendered third-person pronouns'


def note(sentence=WRITTEN, scope='The argument is written.', *, title='A sample', abstract='A lemma.'):
    return (rf'\title{{{title}}}\begin{{document}}\begin{{abstract}}{abstract}\end{{abstract}}' + '\n'
            + HEADER + '\n' + scope + '\n' + sentence + '\n' + r'\end{document}')


class PinnedWorkflowTests(unittest.TestCase):
    def test_pinned_research_policy_uses_the_request_checkout_and_revision(self):
        with patch.object(control, 'ROOT', Path('data')), \
             patch.object(control, 'ENGINE_ROOT', Path('engine')), \
             patch.object(control, 'committed_workflow_text', return_value=json.dumps(WORKFLOW)) as read:
            req = {'source_revision': 'a' * 40}
            self.assertEqual(control.shortnote_workflow(req), WORKFLOW)
            read.assert_called_once_with(Path('data'), 'a' * 40, 'managed/research/workflow.json')
            read.reset_mock()
            self.assertEqual(control.shortnote_workflow({**req, 'policy_revision': 'b' * 40}), WORKFLOW)
            read.assert_called_once_with(Path('data'), 'b' * 40, 'policy/managed/research/workflow.json')

    def test_unavailable_pin_requires_the_complete_scoped_digest(self):
        inputs = {'research/workflow.json': json.dumps(WORKFLOW), 'research/review.md': 'Original'}
        req = {'source_revision': 'a' * 40, 'workflow_hash': control.digest(inputs)}
        with patch.object(control, 'committed_workflow_text', side_effect=ValueError('missing commit')), \
             patch.object(control, 'workflow_inputs', return_value=inputs):
            self.assertEqual(control.shortnote_workflow(req), WORKFLOW)
            inputs['research/review.md'] = 'Changed'
            with self.assertRaisesRegex(RuntimeError, 'Pinned short-note workflow unavailable'):
                control.shortnote_workflow(req)
        with patch.object(control, 'committed_workflow_text', side_effect=ValueError('missing commit')), \
             patch.object(control, 'workflow_inputs', side_effect=ValueError('unreadable inputs')):
            with self.assertRaisesRegex(RuntimeError, 'Pinned short-note workflow unavailable'):
                control.shortnote_workflow(req)


class ProvenanceTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.remote = PacketReleases()
        self.ledger = control.Ledger(self.remote, self.folder)
        self.addCleanup(self.ledger.tasks.close)
        self.config = {'paused': False, 'kinds': {'shortnote': True}, 'max_active': 1, 'agent_template': {}}
        self.payloads = {}
        self.metadata = json.loads((control.ENGINE_ROOT / 'scripts/short_notes/metadata.example.json').read_text())
        self.metadata['evidence_url'] = 'https://example.invalid/paper'
        self.live = self.pinned = WORKFLOW
        original = control.workflow_text

        def read(path, revision=None, policy_revision=None):
            if path == 'research/workflow.json':
                return json.dumps(self.pinned if revision else self.live)
            return original(path, revision, policy_revision)

        self.enterContext(patch.object(control, 'workflow_text', side_effect=read))

    def start(self, **inputs):
        req = request('note-1', kind='shortnote')
        req['inputs'].update(inputs)
        self.row = self.ledger.tasks.add(req)

    def result(self, tex, **metadata):
        artifacts = []
        for name, role, raw in [
                ('note.pdf', 'note-pdf', b'%PDF-synthetic:' + tex.encode()),
                ('metadata.json', 'evidence', json.dumps({**self.metadata, **metadata}).encode()),
                ('renamed.tex', 'note-tex', tex.encode())]:
            sha = hashlib.sha256(raw).hexdigest()
            self.payloads[sha] = raw
            artifacts.append(dict(name=name, role=role, release_tag='outreach-task-note-1',
                                  agent_path='deliverables/' + name, sha256=sha, bytes=len(raw)))
        return {'schema_version': 1, 'task_id': 'note-1', 'outcome': 'completed', 'packet': None,
                'report': 'Synthetic result. ' + LEAN, 'artifacts': artifacts, 'formalization_gaps': [],
                'self_audit': [{'check': 'provenance', 'status': 'pass', 'note': WRITTEN}],
                'value_assessment': {'verdict': 'incremental', 'reasons': 'Adds the endpoint.'}}

    def agent(self, result):
        self.cma = RepairCMA(result)
        self.cma.artifact = lambda agent, name, size, sha: self.payloads[sha]

    def tick(self):
        control.advance(self.ledger, self.cma, self.config, self.folder)
        return self.ledger.tasks.get('note-1')

    def check_repair(self, tex, error, *, correct=WRITTEN, excerpts=(), **metadata):
        self.start(note_round='uplift', review_revisions=1)
        self.agent(self.result(tex, **metadata))
        fixed = note(correct, PROOF if correct == LEAN else 'Written proof.')
        self.cma.corrected = self.result(fixed)
        row = self.tick()
        self.assertEqual(row['state'], 'held', row['data'].get('last_error'))
        self.assertIn(error, row['data']['repair_error'])
        message = row['data']['repair_error']
        if error != PRONOUN_LABEL:
            self.assertIn(correct, message)
            self.assertIn(correct, row['data']['reason'])
            self.assertIn('Verification and scope', message)
        if excerpts:
            self.assertIn("person's surname", message)
            self.assertIn('[2, §3, p. 3]', message)
            for excerpt in excerpts:
                self.assertIn(excerpt, message)
        self.assertEqual(message.count('Rebuild the PDF'), 1)
        self.assertNotIn('result', row['data'])
        self.assertNotIn('review', row['data'])
        self.assertFalse(self.ledger.tasks.reviews())
        self.assertFalse(self.remote.files)
        repaired = self.tick()
        self.assertEqual(repaired['state'], 'awaiting-review', repaired['data'].get('repair_error'))
        self.assertEqual(repaired['request'], self.row['request'])
        self.assertEqual(len(self.ledger.tasks.all()), 1)
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual({call['agent'] for call in self.cma.commands.values()}, {'agt_test'})
        self.assertEqual(repaired['data']['repair_attempts'], 1)
        self.assertIn(row['data']['repair_error'], repaired['data']['repairs'][0]['prompt'])
        self.assertNotIn('review', repaired['data'])
        self.assertEqual(self.remote.files['outreach-task-note-1', 'renamed.tex'], fixed.encode())
        self.assertEqual(self.remote.files['outreach-task-note-1', 'note.pdf'], b'%PDF-synthetic:' + fixed.encode())
        return message

    def test_both_pinned_instructions_repair_prose_before_review(self):
        tex = note(scope='First. We use\nhis graph of omitted pairs. Last.\n'
                         r'\caption{She found this case.}\footnote{A result of hers.}',
                   title='His entry A123456', abstract='We extend her proof.')
        message = self.check_repair(tex, PRONOUN_LABEL, excerpts=[
            'renamed.tex:1: His entry A123456',
            'renamed.tex:1: We extend her proof.',
            'renamed.tex:4: We use his graph of omitted pairs.',
            'renamed.tex:5: She found this case.',
            'renamed.tex:5: A result of hers.',
        ])
        self.assertNotIn('First.', message)
        self.assertNotIn('Last.', message)

    def test_provenance_alone_never_enables_pronoun_repairs(self):
        self.live = self.pinned = PROVENANCE_RULE
        self.start()
        self.agent(self.result(note(scope='He proved it.'), abstract='She checked it.'))
        row = self.tick()
        self.assertEqual(row['state'], 'awaiting-review', row['data'].get('repair_error'))
        self.assertNotIn('repair_attempts', row['data'])

    def test_pronoun_only_pin_needs_no_provenance_sentence(self):
        self.live = self.pinned = PRONOUN_RULE
        message = self.check_repair('He proved it.', PRONOUN_LABEL,
                                    excerpts=['renamed.tex:1: He proved it.'], correct='')
        self.assertNotIn('provenance sentence', message)

    def test_footnote_and_link_keep_visible_prose_and_physical_lines(self):
        self.live = self.pinned = {'short_note': {'reader_acceptance': {'checklist': [
            'Never refer to an author with a gendered pronoun.',
        ]}}}
        tex = (r'We use her\footnote{See' + '\n' + r'\href{https://example.invalid/hers}{his proof}.}'
               + '\n' + r'graph of omitted pairs. See \cite{his}.')
        message = self.check_repair(tex, PRONOUN_LABEL, correct='', excerpts=[
            'renamed.tex:1: We use her graph of omitted pairs.',
            'renamed.tex:2: See his proof.',
        ])
        self.assertNotIn('example.invalid', message)
        self.assertNotIn('cite{his}', message)

    def test_one_repair_covers_metadata_prose_and_missing_provenance(self):
        message = self.check_repair(note('', scope='Consider her example.'), 'Missing',
                                    title='His theorem', abstract='We cite him.', summary='She proved it.',
                                    excerpts=['metadata.json:1: title: His theorem',
                                              'metadata.json:1: abstract: We cite him.',
                                              'metadata.json:1: summary: She proved it.',
                                              'renamed.tex:3: Consider her example.'])
        self.assertIn(LEAN, message)
        self.assertIn(WRITTEN, message)

    def test_non_prose_does_not_trigger_a_repair(self):
        self.start()
        tex = note(scope=r"""Hermite and hence the example. $he$ \[her\] \cite{his} \ref{him}
\href{https://example.invalid/hers}{the article} \texttt{HE} HE2 \verb|himself| % she
\begin{thebibliography}{1}\bibitem{he} Her result.\end{thebibliography}""")
        # Keep the closing sentence in the verification section, before the bibliography.
        tex = tex.replace(WRITTEN, '').replace(r'\begin{thebibliography}', WRITTEN + r'\begin{thebibliography}')
        self.agent(self.result(tex, title='Hermite', abstract=r'See $he$ and https://example.invalid/her.'))
        row = self.tick()
        self.assertEqual(row['state'], 'awaiting-review', row['data'].get('repair_error'))
        self.assertNotIn('repair_attempts', row['data'])

    def test_provenance_and_pronouns_share_the_existing_limit(self):
        self.start()
        self.agent(self.result(note('')))
        self.cma.corrected = self.result(note(scope='He restates it.'))
        self.assertIn('Missing provenance', self.tick()['data']['repair_error'])
        for _ in range(control.RESULT_REPAIR_LIMIT + 2):
            row = self.tick()
        self.assertIn('renamed.tex:3: He restates it.', row['data']['repair_error'])
        self.assertIn('automatic repair limit reached', row['data']['reason'])
        self.assertEqual(len(self.cma.commands), 1 + control.RESULT_REPAIR_LIMIT)
        self.assertFalse(self.ledger.tasks.reviews())
        self.assertFalse(self.remote.files)

    def test_wrapped_lean_sentence_passes(self):
        self.start()
        tex = note(LEAN.replace(' ', '\n  '), PROOF)
        self.agent(self.result(tex))
        row = self.tick()
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertNotIn('repair_attempts', row['data'])
        self.assertEqual(len(self.ledger.tasks.reviews()), 1)

    def test_metadata_declaration_requires_lean_with_no_lean_link_in_tex(self):
        message = self.check_repair(note(), 'Wrong', correct=LEAN, formal_declarations=['Sample.bound'])
        self.assertNotIn(WRITTEN, message)

    def test_missing_despite_a_passing_audit_and_comment(self):
        self.check_repair(note('% ' + WRITTEN), 'Missing')

    def test_duplicate_with_different_spacing(self):
        self.check_repair(note(WRITTEN + '\n' + WRITTEN.replace(' ', '\t')), 'Duplicate')

    def test_only_in_abstract(self):
        self.check_repair(note('', abstract=WRITTEN), 'Misplaced')

    def test_title_and_section(self):
        self.check_repair(note(title=WRITTEN), 'Duplicate')

    def test_title_only(self):
        self.check_repair(note('', title=WRITTEN), 'Misplaced')

    def test_metadata_even_with_correct_section(self):
        self.check_repair(note(), 'metadata', summary=WRITTEN.replace(' ', '\n'))

    def test_not_the_final_sentence(self):
        self.check_repair(note(WRITTEN + ' A later sentence.'), 'Misplaced')

    def test_citations_adjectives_and_evidence_urls_cannot_choose_the_variant(self):
        self.start()
        tex = note(WRITTEN, PROOF + r' Example formalized the classical case in Lean~\cite{s}. '
                   'We give a lean proof.')
        self.agent(self.result(tex, evidence_url='https://example.invalid/Example.lean#L2'))
        row = self.tick()
        self.assertEqual(row['state'], 'awaiting-review', row['data'].get('repair_error'))
        self.assertNotIn('repair_attempts', row['data'])

    def test_scope_without_structured_evidence_is_left_to_review(self):
        self.start()
        self.agent(self.result(note(LEAN), formal_declarations=[]))
        row = self.tick()
        self.assertEqual(row['state'], 'awaiting-review', row['data'].get('repair_error'))
        self.assertNotIn('repair_attempts', row['data'])

    def test_repeated_failure_exhausts_only_the_existing_repairs(self):
        self.start()
        self.agent(self.result(note('')))
        self.assertEqual(control.RESULT_REPAIR_LIMIT, 2)
        for attempt in range(3):
            row = self.tick()
            self.assertEqual(row['data']['repair_attempts'], attempt)
            self.assertEqual('automatic repair limit reached' in row['data']['reason'], attempt == 2)
        self.assertEqual(row['state'], 'held')
        self.assertIn('automatic repair limit reached', row['data']['reason'])
        self.assertEqual(len(self.cma.commands), 1 + control.RESULT_REPAIR_LIMIT)
        self.assertEqual(self.cma.retired, ['agt_test'])
        self.assertNotIn('review', row['data'])
        self.assertFalse(self.ledger.tasks.reviews())

    def test_draft_is_preparation(self):
        self.start(note_round='draft')
        self.agent(self.result(note('', scope='He wrote it.'), abstract='She checked it.'))
        row = self.tick()
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertNotIn('repair_error', row['data'])
        self.assertFalse(self.ledger.tasks.reviews())

    def test_no_rule_is_a_noop(self):
        self.live = self.pinned = {'short_note': {'uplift_round': {'required_repairs': [
            'Check scope.', 'Avoid first-person pronouns.', 'Do not replace pronouns in quotations.',
        ]}}}
        self.start()
        self.agent(self.result('His source has no verification section.', title='Her entry'))
        self.assertEqual(self.tick()['state'], 'awaiting-review')

    def test_resumed_result_cannot_inherit_a_new_requirement(self):
        self.live = self.pinned = {}
        self.start()
        self.ledger.tasks.update('note-1', self.row['revision'], 'running',
                                 {'agent_id': 'agt_test', 'response_id': 'resp_original'})
        self.live = WORKFLOW
        self.agent(self.result(note('', scope='His result.')))
        self.assertEqual(self.tick()['state'], 'awaiting-review')

    def test_unavailable_pinned_policy_is_not_an_agent_error(self):
        self.start()
        self.agent(self.result(note('')))
        with patch.object(control, 'shortnote_workflow', side_effect=RuntimeError('Missing pin')):
            row = self.tick()
        self.assertEqual(row['state'], 'running')
        self.assertIn('completed_response', row['data'])
        self.assertNotIn('repair_error', row['data'])
        self.assertNotIn('result', row['data'])
        self.assertFalse(self.remote.files)

    def test_nonremovable_clause_is_an_operator_error_before_upload(self):
        self.live = self.pinned = {'short_note': {'uplift_round': {'required_repairs': [
            "End with one provenance sentence: 'This is a sample.' (drop the Lean clause).",
        ]}}}
        self.start()
        self.agent(self.result(note('')))
        row = self.tick()
        self.assertEqual(row['state'], 'running')
        self.assertRegex(row['data']['last_error'], 'RuntimeError: .*Lean clause')
        self.assertIn('completed_response', row['data'])
        self.assertNotIn('repair_error', row['data'])
        self.assertNotIn('repair_attempts', row['data'])
        self.assertFalse(self.remote.files)

    def test_stale_binary_cannot_spend_repair_attempts(self):
        self.start()
        self.agent(self.result(note('')))
        with patch.object(control, 'presentation_native', return_value={'renamed.tex': None}):
            row = self.tick()
        self.assertEqual(row['state'], 'running')
        self.assertIn('RuntimeError: Invalid short-note repair plan', row['data']['last_error'])
        self.assertIn('completed_response', row['data'])
        self.assertNotIn('repair_error', row['data'])
        self.assertNotIn('repair_attempts', row['data'])
        self.assertFalse(self.remote.calls)

    def test_invalid_native_contract_is_an_operator_error_before_upload(self):
        self.start()
        self.agent(self.result(note()))
        plan = {'files': {'renamed.tex': None}, 'provenance': ['renamed.tex']}
        for responses in [
                [{**plan, 'extra': None}],
                [{'files': {}, 'provenance': ['renamed.tex']}],
                [plan, {'renamed.tex': None}],
                [plan, {'repair': True}]]:
            with self.subTest(responses=responses), \
                 patch.object(control, 'presentation_native', side_effect=responses), \
                 self.assertRaisesRegex(RuntimeError, 'Invalid short-note repair'):
                control.verify_artifacts(copy.deepcopy(self.cma.result), self.remote, self.folder,
                                         self.cma, 'agt_test', shortnote=True, request=self.row['request'])
        self.assertFalse(self.remote.calls)

    def test_local_writer_and_ingest_use_the_same_gate(self):
        self.start()
        result = self.result(note(''))
        (self.folder / 'deliverables').mkdir()
        for a in result['artifacts']:
            (self.folder / a['agent_path']).write_bytes(self.payloads[a['sha256']])
        with self.assertRaisesRegex(publication.InvalidPackage, 'Missing provenance sentence'):
            local_run.preserve(result, self.row, self.remote, self.folder)
        self.assertFalse(self.remote.files)
        for a in result['artifacts']:
            self.remote.files[a['release_tag'], a['name']] = self.payloads[a['sha256']]
            a.pop('agent_path')
        envelope = control.sign_review({'schema_version': 1, 'executor': 'local-codex',
            'task_id': self.row['id'], 'task_revision': self.row['revision'],
            'request_hash': self.row['request_hash'], 'session_id': 'synthetic',
            'result': result, 'context': {}}, 'synthetic')
        with self.assertRaisesRegex(publication.InvalidPackage, 'Missing provenance sentence'):
            local_run.ingest(self.ledger, envelope, 'synthetic')
        self.assertEqual(self.ledger.tasks.get('note-1'), self.row)

    def test_resumed_result_checks_pinned_policy_and_verified_release(self):
        self.start()
        self.live = {}
        result = self.result(note(''))
        progress = {}
        for a in result['artifacts']:
            self.remote.files[a['release_tag'], a['name']] = self.payloads[a['sha256']]
            progress[control.artifact_key(self.remote, a)] = 'verified'
        with self.assertRaisesRegex(publication.InvalidPackage, 'Missing provenance sentence') as failure:
            control.verify_artifacts(copy.deepcopy(result), self.remote, self.folder, shortnote=True,
                                     presentation={}, progress=progress, request=self.row['request'])
        self.assertIn('new versioned file names', str(failure.exception))
        self.assertIn('readback', self.remote.calls)
        self.assertNotIn('preserve', self.remote.calls)
        old = self.remote.files.copy()
        repaired = self.result(note())
        for a in repaired['artifacts']:
            if a['role'] in {'note-pdf', 'note-tex'}:
                a['name'] = 'revised-v2.' + a['name'].split('.')[-1]
                a['agent_path'] = 'deliverables/' + a['name']
        self.agent(repaired)
        self.assertTrue(control.verify_artifacts(repaired, self.remote, self.folder, self.cma, 'agt_test',
                                                shortnote=True, presentation={}, progress=progress,
                                                request=self.row['request']))
        for key, value in old.items():
            self.assertEqual(self.remote.files[key], value)
        self.assertEqual(self.remote.files['outreach-task-note-1', 'revised-v2.tex'], note().encode())
