"""Legacy metadata admission uses preserved bytes and the agent repair flow."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from managed import control, publication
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
        self.row = self.ledger.tasks.add(request('note-1', kind='shortnote'))
        self.metadata = {'id': 'alpha', 'revision': 1, 'problem_ids': ['alpha'], 'topic': 'Question',
                         'title': '  A theorem: α e\u0301  ', 'creators': [{'name': 'Example Author'}],
                         'abstract': 'Line one.\nLine two.  ', 'summary': 'Checked result.',
                         'license': 'cc-by-4.0', 'evidence_url': 'https://example.invalid/proof'}
        self.raw = {}
        self.cfg = {'paused': False, 'kinds': {'shortnote': True}, 'max_active': 1, 'agent_template': {}}

    def result(self, metadata):
        artifacts = []
        files = [('metadata.json', metadata if isinstance(metadata, bytes) else publication.notes.w.encode(metadata), 'evidence'),
                 ('note.tex', b'Synthetic source', 'note-tex'), ('note.pdf', b'%PDF-Synthetic', 'note-pdf')]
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

    def test_allowlisted_metadata_enters_review_without_changing_reviewed_bytes(self):
        metadata = {**self.metadata, **{key: ['synthetic evidence']
                                      for key in publication.EVIDENCE_METADATA_FIELDS}}
        cma = self.agent(metadata)
        row = self.tick(cma)
        self.assertEqual(row['state'], 'awaiting-review')
        self.assertEqual(json.loads(self.remote.files['outreach-task-note-1', 'metadata.json']), metadata)
        self.assertNotIn('repair_error', row['data'])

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
