"""Synthetic query canaries and account-sized recovery inventories."""
import copy
from datetime import datetime, timedelta, timezone
import os
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import workflow as w
import test_workflow as fixtures
from test_workflow import FakeGitHub, FakeZenodo, metadata


FORMS = ('keywords:"{}"', 'metadata.keywords:"{}"',
         'metadata.subjects.subject:"{}"', '"{}"')


class DiscoveryQueryTests(unittest.TestCase):
    setUp = fixtures.WorkflowTests.setUp
    package = fixtures.WorkflowTests.package
    save = fixtures.WorkflowTests.save
    fence = fixtures.WorkflowTests.fence
    published_candidate = fixtures.WorkflowTests.published_candidate

    def stage(self, canary=True):
        self.root = self.root / 'case'
        self.root.mkdir()
        self.gh = FakeGitHub()
        if canary:
            package, folder = self.package(id='query-canary')
            w.stage(folder, self.gh)
            state = w.publish(package, folder, None, self.save, self.zenodo)
            self.gh.save_state(w.tag_for('query-canary'), state)
            self.root = self.root / 'target'
            self.root.mkdir()
        self.target, self.folder = self.package()
        w.stage(self.folder, self.gh)
        self.gh.save_state(w.tag_for(self.target['metadata']['id']), self.fence(self.target))
        self.zenodo.calls.clear()

    def run_discovery(self):
        return w.operate('publish', self.target['metadata']['id'], 1, self.gh,
                         self.zenodo, discover=True)

    def receipt(self):
        return w.release_state(self.gh.release(w.tag_for(self.target['metadata']['id'])),
                               self.target['metadata']['id'])['versions']['1']

    def listings(self):
        return [parse_qs(urlsplit(path).query) for method, path in self.zenodo.calls if '?' in path]

    def query_index(self, passed=0, target_rows=(), probe_rows=(), fallback=None):
        original = self.zenodo.request
        def indexed(method, path, data=None):
            if method == 'GET' and '?' in path:
                query = parse_qs(urlsplit(path).query)
                if 'q' in query:
                    self.zenodo.calls.append((method, path))
                    size, page = int(query['size'][0]), int(query['page'][0])
                    canary_query = [form.format('trureturing-note:query-canary') for form in FORMS]
                    if query['q'][0] in canary_query:
                        rows = ([self.zenodo.records[1]] if passed is not None and
                                query['q'][0] == canary_query[passed] else list(probe_rows))
                    else:
                        self.assertIsNotNone(passed, 'target query requires a passing canary')
                        self.assertEqual(query['q'], [FORMS[passed].format(
                            'trureturing-note:' + self.target['metadata']['id'])])
                        self.assertNotIn('status', query, 'query inventory must cover both statuses')
                        rows = list(target_rows)
                    return copy.deepcopy(rows[(page - 1) * size:page * size])
                if fallback is not None:
                    self.zenodo.calls.append((method, path))
                    return fallback(query)
            return original(method, path, data)
        self.zenodo.request = indexed

    def test_each_canary_form_can_validate_an_empty_narrowed_inventory(self):
        for index in range(4):
            with self.subTest(index=index):
                self.zenodo = FakeZenodo()
                self.stage()
                self.query_index(passed=index)
                with self.assertRaisesRegex(RuntimeError, 'needs_attention') as raised:
                    self.run_discovery()
                entry = self.receipt()
                self.assertIn('discovery_empty_at', entry)
                self.assertEqual(entry['discovery']['reason'], 'empty')
                self.assertEqual(entry['discovery']['query_form_index'], index)
                self.assertTrue(all('q' in query for query in self.listings()))
                probes = [query['q'][0] for query in self.listings() if query['page'] == ['1']]
                self.assertEqual(probes, [form.format('trureturing-note:query-canary')
                                          for form in FORMS[:index + 1]] +
                                 [FORMS[index].format('trureturing-note:' + self.target['metadata']['id'])])
                self.assertNotIn('query_form', str(raised.exception))
                self.assertNotIn(self.target['metadata']['id'], str(raised.exception))
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_failing_canary_falls_back_and_cannot_supply_empty_evidence(self):
        self.stage()
        def failed_full(query):
            raise TimeoutError('synthetic read failure')
        self.query_index(passed=None, fallback=failed_full)
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        entry = self.receipt()
        self.assertEqual(entry['discovery']['reason'], 'read_error')
        self.assertTrue(entry['discovery_pending'])
        self.assertNotIn('discovery_empty_at', entry)
        self.assertNotIn('query_form_index', entry['discovery'])
        self.assertEqual(len([q for q in self.listings() if 'q' in q]), 4)
        self.assertEqual(self.listings()[-1]['status'], ['draft'])

    def test_missing_canary_uses_only_full_inventory(self):
        self.stage(canary=False)
        self.query_index(passed=None)
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertIn('discovery_empty_at', self.receipt())
        self.assertTrue(all('q' not in query for query in self.listings()))
        self.assertEqual([q['status'] for q in self.listings()], [['draft'], ['published']])

    def test_canary_requires_published_readback_with_retained_id_and_keyword(self):
        for failure in ('keyword', 'id', 'submitted', 'destination', 'read_error'):
            with self.subTest(failure=failure):
                self.zenodo = FakeZenodo()
                self.stage()
                if failure == 'destination':
                    state = w.release_state(self.gh.release(w.tag_for('query-canary')), 'query-canary')
                    state['zenodo_api'] = 'https://sandbox.zenodo.org/api'
                    self.gh.save_state(w.tag_for('query-canary'), state)
                elif failure == 'read_error':
                    self.zenodo.fail_after = ('GET', '/deposit/depositions/1')
                else:
                    record = self.zenodo.records[1]
                    if failure == 'keyword':
                        record['metadata']['keywords'] = []
                    elif failure == 'id':
                        record['id'] = 9
                    else:
                        record['submitted'] = False
                self.query_index()
                with self.assertRaises(RuntimeError):
                    self.run_discovery()
                self.assertTrue(all('q' not in query for query in self.listings()))
                self.assertNotIn('query_form_index', self.receipt()['discovery'])

    def test_narrowed_matching_draft_or_publication_is_adopted_and_verified(self):
        for submitted in (False, True):
            with self.subTest(submitted=submitted):
                self.zenodo = FakeZenodo()
                self.stage()
                record = (self.published_candidate(self.target, self.folder, 2) if submitted else
                          self.zenodo.record(2, w.zenodo_metadata(self.target['metadata'])))
                self.query_index(target_rows=[record])
                self.run_discovery()
                entry = self.receipt()
                self.assertEqual((entry['phase'], entry['record_id']), ('published', 2))
                self.assertEqual(entry['discovery']['query_form_index'], 0)
                self.assertEqual(entry['discovery']['published_candidates' if submitted else 'draft_candidates'], 1)
                self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)
                if submitted:
                    self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_narrowed_publication_still_requires_immutable_package_verification(self):
        self.stage()
        record = self.published_candidate(self.target, self.folder, 2)
        record['files'][0]['checksum'] = 'invalid'
        self.query_index(target_rows=[record])
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        entry = self.receipt()
        self.assertEqual(entry['discovery']['reason'], 'verification')
        self.assertFalse(entry.get('discovery_pending'))
        self.assertNotIn('record_id', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_narrowed_rows_outside_full_identity_are_counted_and_ignored(self):
        self.stage()
        rows = []
        for number, field in enumerate(('keyword', 'version', 'title', 'creators'), 2):
            meta = w.zenodo_metadata(self.target['metadata'])
            if field == 'keyword':
                meta['keywords'] = ['trureturing-note:another-example']
            elif field == 'creators':
                meta[field] = [{'name': 'Other, B.'}]
            else:
                meta[field] = 'different'
            rows.append(self.zenodo.record(number, meta))
        self.query_index(target_rows=rows)
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        entry = self.receipt()
        self.assertIn('discovery_empty_at', entry)
        self.assertEqual(entry['discovery']['skipped_identity'], 4)
        self.assertEqual(entry['discovery']['draft_candidates'], 0)

    def test_matching_rows_in_failed_canary_probes_still_fence_creation(self):
        self.stage()
        record = self.zenodo.record(2, w.zenodo_metadata(self.target['metadata']))
        self.query_index(passed=None, probe_rows=[record], fallback=lambda query: [])
        self.run_discovery()
        self.assertEqual(self.receipt()['record_id'], 2)
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_canary_is_revalidated_in_each_run_before_an_empty_observation(self):
        self.stage()
        self.query_index()
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertIn('discovery_empty_at', self.receipt())
        self.zenodo.request = FakeZenodo.request.__get__(self.zenodo)
        self.query_index(passed=None, fallback=lambda query: {'malformed': []})
        self.zenodo.calls.clear()
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertNotIn('discovery_empty_at', self.receipt())
        self.assertEqual(self.receipt()['discovery']['reason'], 'malformed')
        self.assertEqual(len([q for q in self.listings() if 'q' in q]), 4)

    def test_full_unfiltered_draft_traversal_covers_both_statuses(self):
        self.stage(canary=False)
        rows = [self.zenodo.record(i, w.zenodo_metadata(metadata(2))) for i in range(1, 4)]
        rows[0]['submitted'] = True
        def unfiltered(query):
            self.assertEqual(query['status'], ['draft'])
            page = int(query['page'][0])
            return [copy.deepcopy(rows[page - 1])] if page <= 3 else []
        self.query_index(passed=None, fallback=unfiltered)
        with patch.object(w, 'MAX_DISCOVERY_PAGES', 4), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery']['reason'], 'empty')
        self.assertEqual(self.receipt()['discovery']['pages'], 4)
        self.assertIn('discovery_empty_at', self.receipt())
        self.assertEqual(len(self.listings()), 4)

    def test_full_fallback_completes_more_than_twenty_pages_per_listing(self):
        self.stage(canary=False)
        def large(query):
            page = int(query['page'][0])
            self.assertEqual(query['size'], ['100'])
            if page == 26:
                return []
            base = 10000 if query['status'] == ['published'] else 0
            return [{'id': base + page * 100 + i, 'metadata': w.zenodo_metadata(metadata(2)),
                     'submitted': query['status'] == ['published']} for i in range(100)]
        self.query_index(passed=None, fallback=large)
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery']['reason'], 'empty')
        self.assertEqual(self.receipt()['discovery']['pages'], 52)
        self.assertIn('discovery_empty_at', self.receipt())

    def test_full_fallback_page_budget_is_configurable(self):
        self.stage(canary=False)
        self.query_index(passed=None, fallback=lambda query: [
            {'id': int(query['page'][0]), 'metadata': {}, 'submitted': False}])
        with patch.dict(os.environ, {'SHORT_NOTE_DISCOVERY_MAX_PAGES': '3'}), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery']['reason'], 'page_cap')
        self.assertEqual(self.receipt()['discovery']['pages'], 3)
        self.assertNotIn('discovery_empty_at', self.receipt())

    def test_duplicate_drift_in_narrowed_inventory_is_retryable(self):
        self.stage()
        row = self.zenodo.record(2, w.zenodo_metadata(self.target['metadata']))
        self.query_index(target_rows=[row, {**row, 'id': '2'}])
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        entry = self.receipt()
        self.assertEqual(entry['discovery']['reason'], 'duplicate')
        self.assertTrue(entry['discovery_pending'])
        self.assertNotIn('discovery_empty_at', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_narrowed_empty_inventories_keep_both_clocks_and_single_retry_fence(self):
        self.stage()
        self.query_index()
        for stamp in ('2026-02-01T00:00:00+00:00', '2026-02-01T00:59:59+00:00'):
            with patch.object(w, 'now', return_value=stamp), self.assertRaises(RuntimeError):
                self.run_discovery()
            self.assertNotIn('creation_retry_attempted_at', self.receipt())
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'), self.assertRaises(TimeoutError):
            self.run_discovery()
        marker = self.receipt()['creation_retry_attempted_at']
        with patch.object(w, 'now', return_value='2026-02-02T01:00:00+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['creation_retry_attempted_at'], marker)
        self.assertEqual(self.receipt()['discovery']['reason'], 'retry_consumed')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_narrowed_mixed_status_matches_remain_terminal_ambiguous(self):
        self.stage()
        draft = self.zenodo.record(2, w.zenodo_metadata(self.target['metadata']))
        published = self.published_candidate(self.target, self.folder, 3)
        self.query_index(target_rows=[draft, published])
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        entry = self.receipt()
        self.assertEqual(entry['discovery']['reason'], 'ambiguous')
        self.assertFalse(entry.get('discovery_pending'))
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_narrowed_short_pages_continue_and_read_errors_are_incomplete(self):
        for failure in (None, 'read_error', 'malformed'):
            with self.subTest(failure=failure):
                self.zenodo = FakeZenodo()
                self.stage()
                draft = self.zenodo.record(2, w.zenodo_metadata(self.target['metadata']))
                self.query_index(target_rows=[draft])
                original = self.zenodo.request
                def final_page(method, path, data=None):
                    query = parse_qs(urlsplit(path).query)
                    if ('q' in query and self.target['metadata']['id'] in query['q'][0]
                            and query['page'] == ['2'] and failure):
                        self.zenodo.calls.append((method, path))
                        if failure == 'read_error':
                            raise TimeoutError('synthetic read failure')
                        return {'malformed': []}
                    return original(method, path, data)
                self.zenodo.request = final_page
                if failure is None:
                    self.run_discovery()
                    self.assertEqual(self.receipt()['record_id'], 2)
                else:
                    with self.assertRaises(RuntimeError):
                        self.run_discovery()
                    self.assertEqual(self.receipt()['discovery']['reason'], failure)
                    self.assertTrue(self.receipt()['discovery_pending'])
                    self.assertNotIn('record_id', self.receipt())
                    self.assertNotIn('discovery_empty_at', self.receipt())
                    self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_invalid_page_budget_rejects_without_reading_or_writing_zenodo(self):
        self.stage(canary=False)
        for value in ('0', '-1', '', '1.5', 'private-value'):
            with self.subTest(value=value), patch.dict(os.environ, {'SHORT_NOTE_DISCOVERY_MAX_PAGES': value}):
                with self.assertRaisesRegex(ValueError, 'positive integer') as raised:
                    self.run_discovery()
                self.assertNotIn(value if value else 'empty', str(raised.exception))
        self.assertEqual(self.zenodo.calls, [])

    def test_scheduled_drain_keeps_validated_query_and_identity_private(self):
        import test_service as service_fixtures
        import service as service
        self.stage()
        note_id = self.target['metadata']['id']
        self.catalog = service_fixtures.catalog(note_id)
        self.catalog['notes'][0]['problem_ids'] = self.target['metadata']['problem_ids']
        service.enqueue(self.catalog, service_fixtures.request(note_id), self.gh)
        state = w.release_state(self.gh.release(w.tag_for(note_id)), note_id)
        state['versions']['1']['requested_at'] = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        self.gh.save_state(w.tag_for(note_id), state)
        self.pages = FakeGitHub()
        self.query_index()
        code, result, public = service_fixtures.ServiceTests.ci(self)
        self.assertEqual(code, 1)
        self.assertEqual(self.receipt()['discovery']['query_form_index'], 0)
        self.assertIn('discovery_empty_at', self.receipt())
        self.assertEqual(public, ['notes processed=0 failed=1 remaining=0 needs_attention=1',
                                  '::warning::notes needs_attention=1'])
        self.assertNotIn(note_id, '\n'.join(public))
        self.assertNotIn('query_form', '\n'.join(public))
        self.assertEqual(len(result['needs_attention']), 1)


if __name__ == '__main__':
    unittest.main()
