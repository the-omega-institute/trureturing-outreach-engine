"""Synthetic regressions for durable Zenodo identities and RDM draft recovery."""
import copy
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

import test_workflow as fixtures
import workflow as w


class CreationRecoveryTests(unittest.TestCase):
    setUp = fixtures.WorkflowTests.setUp
    package = fixtures.WorkflowTests.package
    save = fixtures.WorkflowTests.save
    deliver = fixtures.WorkflowTests.deliver
    newversion_500_without_draft = fixtures.WorkflowTests.newversion_500_without_draft

    def test_rdm_retry_adopts_existing_unindexed_draft_through_shared_gate(self):
        for invalid in (False, True):
            with self.subTest(invalid=invalid):
                self.root = self.root / str(invalid)
                self.root.mkdir()
                self.zenodo = fixtures.FakeZenodo()
                self.saved = None
                package, folder, state = self.newversion_500_without_draft()
                # An existing draft is absent from both inventories. RDM's
                # idempotent retry returns it without creating another version.
                draft = self.zenodo.record(2, self.zenodo.records[1]['metadata'])
                draft['conceptrecid'] = '999' if invalid else '1'
                draft['metadata'].pop('version')
                before_ids = set(self.zenodo.records)
                original = self.zenodo.request
                retry_snapshots = []

                def unindexed_rdm(method, path, data=None):
                    if method == 'GET' and '?' in path and 'status=draft' in path:
                        self.zenodo.calls.append((method, path))
                        return []
                    if method == 'POST' and path.endswith('/actions/newversion'):
                        retry_snapshots.append(copy.deepcopy(self.saved['versions']['2']))
                        self.zenodo.calls.append((method, path))
                        return copy.deepcopy(draft)
                    return original(method, path, data)

                with patch.object(self.zenodo, 'request', side_effect=unindexed_rdm):
                    with (patch.object(w, 'now', return_value='2026-02-01T00:00:00Z'),
                          self.assertRaisesRegex(RuntimeError, 'needs_attention')):
                        w.publish(package, folder, state, self.save, self.zenodo, discover=True, reserve_only=True)
                    self.assertEqual(retry_snapshots, [])
                    with patch.object(w, 'now', return_value='2026-02-01T01:00:00Z'):
                        if invalid:
                            with self.assertRaisesRegex(RuntimeError, 'new-version recovery'):
                                w.publish(package, folder, copy.deepcopy(self.saved), self.save,
                                          self.zenodo, discover=True, reserve_only=True)
                            entry = self.saved['versions']['2']
                            self.assertNotIn('record_id', entry)
                            self.assertEqual(entry['discovery']['reason'], 'newversion_draft_rejected')
                            self.assertNotIn(('PUT', '/deposit/depositions/2'), self.zenodo.calls)
                        else:
                            result = w.publish(package, folder, copy.deepcopy(self.saved), self.save,
                                               self.zenodo, discover=True, reserve_only=True)
                            self.assertEqual(result['versions']['2']['record_id'], 2)
                            self.assertEqual(result['versions']['2']['phase'], 'doi-reserved')
                            w.publish(package, folder, result, self.save, self.zenodo,
                                      discover=True, reserve_only=True)
                self.assertEqual(len(retry_snapshots), 1)
                self.assertEqual(retry_snapshots[0]['phase'], 'creating')
                self.assertEqual(retry_snapshots[0]['creation_retry_attempted_at'], '2026-02-01T01:00:00Z')
                self.assertNotIn('record_id', retry_snapshots[0])
                self.assertEqual(set(self.zenodo.records), before_ids)
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 2)

    def stuck(self, latest='self'):
        self.root = self.root / 'case'
        self.root.mkdir()
        state = self.deliver()
        package, folder = self.package(2)
        state['versions']['2'] = {
            'package_id': w.hashlib.sha256(w.encode(package)).hexdigest(),
            'phase': 'needs_attention', 'discovery_pending': True,
            'requested_at': '2026-01-01T00:00:00Z',
            'creation_retry_attempted_at': '2026-01-01T01:00:00Z',
            'discovery': {'reason': 'newversion_no_draft'},
        }
        draft = self.zenodo.record(2, self.zenodo.records[1]['metadata'])
        draft['conceptrecid'] = '1'
        draft['metadata'].pop('version')
        parent = self.zenodo.records[1]
        if latest == 'absent':
            parent['links'].pop('latest_draft')
        else:
            parent['links']['latest_draft'] = self.zenodo.base + '/deposit/depositions/' + {
                'self': '1', 'draft': '2', 'third': '77'}[latest]
        self.zenodo.calls.clear()
        return package, folder, state

    def test_stuck_rdm_inventory_and_explicit_recovery_adopt_without_creation(self):
        for latest in ('absent', 'self', 'draft'):
            for explicit in (False, True):
                with self.subTest(latest=latest, explicit=explicit):
                    self.zenodo = fixtures.FakeZenodo()
                    self.saved = None
                    package, folder, state = self.stuck(latest)
                    result = w.publish(package, folder, state, self.save, self.zenodo,
                                       recover_record=2 if explicit else None,
                                       discover=not explicit, reserve_only=True)
                    self.assertEqual(result['versions']['2']['record_id'], 2)
                    self.assertEqual(result['versions']['2']['phase'], 'doi-reserved')
                    self.assertTrue(all(method != 'POST' for method, _ in self.zenodo.calls))

    def test_multiple_inherited_inventory_drafts_are_ambiguous_and_only_read(self):
        package, folder, state = self.stuck()
        other = copy.deepcopy(self.zenodo.records[2])
        other['id'] = 3
        self.zenodo.records[3] = other
        before = copy.deepcopy(self.zenodo.records)
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['2']
        self.assertEqual(entry['discovery']['reason'], 'ambiguous')
        self.assertEqual(entry['discovery']['draft_candidates'], 2)
        self.assertNotIn('record_id', entry)
        self.assertEqual(self.zenodo.records, before)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_inventory_and_explicit_recovery_reject_unverified_candidates(self):
        for invalid in ('third_link', 'concept', 'conceptdoi', 'keyword', 'owner', 'parent_keyword', 'parent_submitted'):
            for explicit in (False, True):
                with self.subTest(invalid=invalid, explicit=explicit):
                    self.zenodo = fixtures.FakeZenodo()
                    self.saved = None
                    package, folder, state = self.stuck('third' if invalid == 'third_link' else 'self')
                    draft, parent = self.zenodo.records[2], self.zenodo.records[1]
                    if invalid == 'concept':
                        draft['conceptrecid'] = '999'
                    elif invalid == 'conceptdoi':
                        draft['conceptdoi'] = '10.5281/zenodo.999'
                    elif invalid == 'keyword':
                        draft['metadata']['keywords'] = ['trureturing-note:other-note']
                    elif invalid == 'owner':
                        package, folder = self.package(3)
                        state['versions']['3'] = state['versions'].pop('2')
                        state['versions']['3']['package_id'] = w.hashlib.sha256(w.encode(package)).hexdigest()
                        state['versions']['2'] = {'phase': 'superseded', 'record_id': 2}
                    elif invalid == 'parent_keyword':
                        parent['metadata']['keywords'] = ['trureturing-note:other-note']
                    elif invalid == 'parent_submitted':
                        parent['submitted'] = False
                    before = copy.deepcopy(self.zenodo.records)
                    with self.assertRaises((ValueError, RuntimeError, KeyError)):
                        w.publish(package, folder, state, self.save, self.zenodo,
                                  recover_record=2 if explicit else None, discover=not explicit)
                    self.assertNotIn('record_id', state['versions'][str(package['metadata']['revision'])])
                    self.assertEqual(self.zenodo.records, before)
                    self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_reuse_transfers_only_the_selected_revision_with_the_same_rdm_gate(self):
        for latest in ('absent', 'self', 'draft', 'third'):
            with self.subTest(latest=latest):
                self.zenodo = fixtures.FakeZenodo()
                self.saved = None
                _, _, state = self.stuck(latest)
                state['versions']['2']['record_id'] = 2
                package, folder = self.package(3)
                if latest == 'third':
                    with self.assertRaisesRegex(ValueError, 'existing Zenodo concept'):
                        w.publish(package, folder, state, self.save, self.zenodo,
                                  reuse_draft_from=2, reserve_only=True)
                    self.assertEqual(state['versions']['2']['phase'], 'needs_attention')
                else:
                    result = w.publish(package, folder, state, self.save, self.zenodo,
                                       reuse_draft_from=2, reserve_only=True)
                    self.assertEqual(result['versions']['3']['record_id'], 2)
                    self.assertEqual(result['versions']['2']['phase'], 'superseded')
                self.assertTrue(all(method != 'POST' for method, _ in self.zenodo.calls))

    def test_first_save_after_successful_rdm_post_persists_id_without_diagnostics(self):
        _, _, state = self.stuck()
        entry = state['versions']['2']
        previous = state['versions']['1']
        original = self.zenodo.request
        snapshots = []

        def rdm(method, path, data=None):
            if method == 'POST':
                return copy.deepcopy(self.zenodo.records[2])
            return original(method, path, data)

        def save(snapshot):
            snapshots.append(copy.deepcopy(snapshot))
            self.assertEqual(snapshot['versions']['2']['record_id'], 2)

        with (patch.object(self.zenodo, 'request', side_effect=rdm),
              patch.object(w, 'creation_diagnostics', side_effect=AssertionError('diagnostic on critical path'))):
            w.create_deposition({}, state, entry, previous, save, self.zenodo, fixtures.metadata(2))
        self.assertEqual(len(snapshots), 1)
        self.assertNotIn('discovery', entry)

    def test_read_and_policy_process_failures_are_recorded_even_if_diagnostics_fail(self):
        for failure in ('read', 'policy'):
            with self.subTest(failure=failure):
                self.zenodo = fixtures.FakeZenodo()
                self.saved = None
                _, _, state = self.stuck()
                original = w.subprocess.run
                def native(*args, **kwargs):
                    schema = json.loads(kwargs['input'])['schema']
                    if schema == 'outreach.creation-diagnostics.v1' or failure == 'policy':
                        raise subprocess.CalledProcessError(1, 'synthetic-helper')
                    return original(*args, **kwargs)
                def remote(method, path, data=None):
                    if method == 'POST':
                        return copy.deepcopy(self.zenodo.records[2])
                    raise TimeoutError('synthetic read failed')
                entry = state['versions']['2']
                with (patch.object(w.subprocess, 'run', side_effect=native),
                      patch.object(self.zenodo, 'request', side_effect=remote),
                      self.assertRaisesRegex(RuntimeError, 'needs_attention')):
                    w.create_deposition({}, state, entry, state['versions']['1'], self.save,
                                        self.zenodo, fixtures.metadata(2))
                self.assertEqual(entry['discovery']['reason'], 'read_error')
                self.assertTrue(entry['discovery_pending'])
                self.assertNotIn('record_id', entry)

    def test_diagnostic_projection_failures_are_best_effort(self):
        for failure in (OSError('synthetic'), subprocess.TimeoutExpired('synthetic', 30),
                        subprocess.CalledProcessError(1, 'synthetic')):
            with patch.object(w.subprocess, 'run', side_effect=failure):
                self.assertEqual(w.creation_diagnostics({}, source='prior_get', response={}), {})
        for output in ('[]', 'invalid json'):
            with patch.object(w.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, output)):
                self.assertEqual(w.creation_diagnostics({}), {})

    def test_discovery_diagnostic_process_failure_never_adds_a_pre_identity_save(self):
        package, folder, state = self.stuck()
        original = w.subprocess.run
        snapshots = []
        def native(*args, **kwargs):
            if json.loads(kwargs['input'])['schema'] == 'outreach.creation-diagnostics.v1':
                raise subprocess.CalledProcessError(1, 'synthetic-diagnostic')
            return original(*args, **kwargs)
        def save(snapshot):
            snapshots.append(copy.deepcopy(snapshot['versions']['2']))
        with patch.object(w.subprocess, 'run', side_effect=native):
            result = w.publish(package, folder, state, save, self.zenodo,
                               discover=True, reserve_only=True)
        self.assertEqual(result['versions']['2']['record_id'], 2)
        self.assertEqual([row.get('record_id') for row in snapshots], [None, 2, 2])

    def test_unexpected_read_parent_transition_records_a_known_reason(self):
        _, _, state = self.stuck()
        def wrong_parent(method, path, data=None):
            return {} if method == 'POST' else copy.deepcopy(self.zenodo.records[2])
        with patch.object(self.zenodo, 'request', side_effect=wrong_parent), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.create_deposition({}, state, state['versions']['2'], state['versions']['1'],
                                self.save, self.zenodo, fixtures.metadata(2))
        self.assertEqual(state['versions']['2']['discovery']['reason'], 'malformed')
        self.assertNotIn('record_id', state['versions']['2'])

    def test_github_save_trims_only_evidence_at_exact_limit_and_preserves_mathesis(self):
        state = {'id': 'synthetic', 'padding': '', 'versions': {'2': {
            'phase': 'needs_attention', 'discovery_pending': True,
            'creation_retry_attempted_at': None,
            'discovery': {'reason': 'read_error'},
            'mathesis': {'submission_id': 'synthetic-receipt'},
        }}}
        state['padding'] = 'x' * (50000 - len(w.encode(state)))
        expected = copy.deepcopy(state)
        state['versions']['2']['discovery']['responses'] = [
            {'source': 'newversion_post', 'id': '8', 'link_keys': ['k' * 64] * 32} for _ in range(8)]
        github = w.GitHub('example/synthetic')
        def release_edit(*args):
            raw = Path(args[-1]).read_bytes()
            self.assertEqual(len(raw), 50000)
            self.assertEqual(json.loads(raw), expected)
        with patch.object(github, 'run', side_effect=release_edit) as run:
            github.save_state('short-note-synthetic', state)
        self.assertEqual(run.call_count, 1)

    def test_github_save_rejects_stale_or_failed_receipt_helper_before_release_edit(self):
        state = {'schema_version': 'short-note-state.v1', 'id': 'synthetic', 'versions': {}}
        for output in (
                {'schema': 'outreach.creation-recovery.v1', 'eligible': False, 'pending': False},
                state, [], {'schema': 'outreach.receipt-state.v1', 'body': {}}, 'not-json'):
            with self.subTest(output=output):
                result = subprocess.CompletedProcess([], 0, stdout=output if isinstance(output, str) else json.dumps(output), stderr='')
                github = w.GitHub('example/synthetic')
                with (patch.object(w.subprocess, 'run', return_value=result),
                      patch.object(github, 'run') as edit,
                      self.assertRaisesRegex(RuntimeError, 'stale.*cargo build --locked --release --bin outreach-creation-recovery')):
                    github.save_state('short-note-synthetic', state)
                edit.assert_not_called()
        for error in (FileNotFoundError(), subprocess.TimeoutExpired('synthetic-helper', 30),
                      subprocess.CalledProcessError(1, 'synthetic-helper', stderr='scheduling input invalid')):
            with self.subTest(error=error):
                github = w.GitHub('example/synthetic')
                with (patch.object(w.subprocess, 'run', side_effect=error),
                      patch.object(github, 'run') as edit,
                      self.assertRaisesRegex(RuntimeError, 'stale.*rebuild')):
                    github.save_state('short-note-synthetic', state)
                edit.assert_not_called()

    def test_github_save_reports_required_state_over_limit_before_release_edit(self):
        state = {'id': 'synthetic', 'padding': '', 'versions': {}}
        state['padding'] = 'x' * (50001 - len(w.encode(state)))
        github = w.GitHub('example/synthetic')
        with (patch.object(github, 'run') as edit,
              self.assertRaisesRegex(ValueError, 'required fields alone exceed the 50,000-byte') as raised):
            github.save_state('short-note-synthetic', state)
        edit.assert_not_called()
        self.assertNotIn('scheduling input invalid', raised.exception.__cause__.stderr)
        self.assertIn('required fields alone exceed', raised.exception.__cause__.stderr)
