"""Synthetic query canaries and account-sized recovery inventories."""
import copy
from datetime import datetime, timedelta, timezone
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

    def run_discovery(self, **options):
        return w.operate('publish', self.target['metadata']['id'], 1, self.gh,
                         self.zenodo, discover=True, **options)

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
                        rows = (list(target_rows.get(query.get('status', [''])[0], []))
                                if isinstance(target_rows, dict) else
                                [row for row in target_rows if 'status' not in query or
                                 row['submitted'] == (query['status'] == ['published'])])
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
                                 [FORMS[index].format('trureturing-note:' + self.target['metadata']['id'])] * 2)
                target_query = FORMS[index].format('trureturing-note:' + self.target['metadata']['id'])
                self.assertEqual([query['status'] for query in self.listings() if query['q'] == [target_query]],
                                 [['draft'], ['published']])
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

    def test_rejected_probe_is_read_error_and_next_form_can_pass(self):
        for code in (400, 422):
            with self.subTest(code=code):
                self.zenodo = FakeZenodo()
                self.stage()
                self.query_index(passed=1)
                original = self.zenodo.request
                rejected = FORMS[0].format('trureturing-note:query-canary')
                def reject(method, path, data=None):
                    query = parse_qs(urlsplit(path).query)
                    if query.get('q') == [rejected]:
                        self.zenodo.calls.append((method, path))
                        raise w.ZenodoHTTPError(method, code)
                    return original(method, path, data)
                self.zenodo.request = reject
                rows, diagnostic = w.deposition_inventory(
                    self.zenodo, 'published', 3, self.target['metadata'], q=rejected)
                self.assertEqual((rows, diagnostic['reason']), ([], 'read_error'))
                self.zenodo.calls.clear()
                with self.assertRaises(RuntimeError):
                    self.run_discovery()
                self.assertEqual(self.receipt()['discovery']['query_form_index'], 1)
                self.assertIn('discovery_empty_at', self.receipt())
                self.assertEqual([q['q'][0] for q in self.listings()[:2]],
                                 [rejected, FORMS[1].format('trureturing-note:query-canary')])
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_probe_page_cap_cannot_validate_an_account_sized_query(self):
        self.stage()
        original = self.zenodo.request
        def broad(method, path, data=None):
            query = parse_qs(urlsplit(path).query)
            if 'q' in query:
                self.zenodo.calls.append((method, path))
                page = int(query['page'][0])
                return ([copy.deepcopy(self.zenodo.records[1])] if page == 4 else
                        [{'id': 100 + page, 'metadata': {}, 'submitted': True}])
            if query:
                self.zenodo.calls.append((method, path))
                return []
            return original(method, path, data)
        self.zenodo.request = broad
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        probes = [q for q in self.listings() if 'q' in q]
        self.assertEqual(len(probes), 4 * 3)
        self.assertEqual(max(int(q['page'][0]) for q in probes), 3)
        self.assertNotIn('query_form_index', self.receipt()['discovery'])
        self.assertEqual(self.receipt()['discovery']['reason'], 'empty')
        self.assertEqual(self.receipt()['discovery']['pages'], 2)
        self.assertEqual([q['status'] for q in self.listings() if 'q' not in q],
                         [['draft'], ['published']])

    def test_canary_on_probe_page_two_is_validated_after_empty_page_three(self):
        self.stage()
        self.query_index()
        original = self.zenodo.request
        canary_query = FORMS[0].format('trureturing-note:query-canary')
        def second_page(method, path, data=None):
            query = parse_qs(urlsplit(path).query)
            if query.get('q') == [canary_query]:
                self.zenodo.calls.append((method, path))
                return {1: [{'id': 9, 'metadata': {}, 'submitted': True}],
                        2: [copy.deepcopy(self.zenodo.records[1])]}.get(int(query['page'][0]), [])
            return original(method, path, data)
        self.zenodo.request = second_page
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery']['query_form_index'], 0)
        self.assertEqual(self.receipt()['discovery']['pages'], 2)
        self.assertEqual([q['page'] for q in self.listings() if q['q'] == [canary_query]],
                         [['1'], ['2'], ['3']])

    def test_canary_readback_is_bounded_across_retained_versions(self):
        self.stage()
        state = w.release_state(self.gh.release(w.tag_for('query-canary')), 'query-canary')
        state['versions'] = {str(i): {'publication': True, 'record_id': i} for i in range(1, 9)}
        self.gh.save_state(w.tag_for('query-canary'), state)
        self.zenodo.records[1]['metadata']['keywords'] = []
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        readbacks = [path for method, path in self.zenodo.calls if '?' not in path]
        self.assertEqual(readbacks, ['/deposit/depositions/1', '/deposit/depositions/2',
                                    '/deposit/depositions/3'])
        self.assertTrue(all('q' not in q for q in self.listings()))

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

    def test_narrowed_skip_counters_count_each_unrelated_row_once(self):
        self.stage()
        self.query_index(target_rows={'draft': [
            {'id': 2, 'metadata': {}, 'submitted': True},
            {'id': 3, 'metadata': {}, 'submitted': False}]})
        with self.assertRaises(RuntimeError):
            self.run_discovery()
        diagnostic = self.receipt()['discovery']
        self.assertEqual((diagnostic['skipped_submitted'], diagnostic['skipped_identity']), (1, 1))
        self.assertIn('discovery_empty_at', self.receipt())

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
        self.stage()
        rows = [self.zenodo.records[1]] + [
            self.zenodo.record(i, w.zenodo_metadata(metadata(2))) for i in range(2, 4)]
        def unfiltered(query):
            page = int(query['page'][0])
            return [copy.deepcopy(rows[page - 1])] if page <= 3 else []
        self.query_index(passed=None, fallback=unfiltered)
        with self.assertRaises(RuntimeError):
            self.run_discovery(discovery_max_pages=4)
        self.assertEqual(self.receipt()['discovery']['reason'], 'empty')
        self.assertEqual(self.receipt()['discovery']['pages'], 4)
        self.assertIn('discovery_empty_at', self.receipt())
        full = [query for query in self.listings() if 'q' not in query]
        self.assertEqual(len(full), 4)
        self.assertTrue(all(query['status'] == ['draft'] for query in full))

    def test_unrelated_publication_with_edits_does_not_hide_draft_in_published_listing(self):
        self.stage()
        unrelated = self.published_candidate(self.target, self.folder, 2)
        unrelated['metadata'] = w.zenodo_metadata(metadata(2))
        draft = self.zenodo.record(3, w.zenodo_metadata(self.target['metadata']))
        def filtered(query):
            if query['page'] != ['1']:
                return []
            return copy.deepcopy([unrelated] if query['status'] == ['draft'] else [draft])
        self.query_index(passed=None, fallback=filtered)
        self.run_discovery()
        entry = self.receipt()
        self.assertEqual((entry['record_id'], entry['phase']), (3, 'published'))
        self.assertNotIn('discovery_empty_at', entry)
        self.assertNotIn('creation_retry_attempted_at', entry)
        self.assertEqual(entry['discovery']['skipped_submitted'], 1)
        self.assertEqual([q['status'] for q in self.listings() if 'q' not in q],
                         [['draft'], ['draft'], ['published'], ['published']])
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_canary_with_pending_edits_never_hides_published_target(self):
        # A published canary opened for editing appears in the filtered draft listing with
        # state 'inprogress'; that observation must not stand in for the published listing.
        first, second = '2026-02-01T00:00:00+00:00', '2026-02-01T01:00:00+00:00'
        for passed in (0, None):
            with self.subTest(passed=passed):
                self.setUp()
                self.stage()
                canary = {**copy.deepcopy(self.zenodo.records[1]), 'state': 'inprogress'}
                target = self.published_candidate(self.target, self.folder, 2)
                def listing(query):
                    if query['page'] != ['1']:
                        return []
                    return copy.deepcopy([canary] if query['status'] == ['draft'] else [canary, target])
                self.query_index(passed=passed, target_rows=[], fallback=listing)
                for stamp in (first, second):
                    with patch.object(w, 'now', return_value=stamp):
                        try:
                            self.run_discovery()
                        except (RuntimeError, TimeoutError):
                            pass
                entry = self.receipt()
                self.assertEqual(entry['record_id'], 2)
                self.assertNotIn('discovery_empty_at', entry)
                self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_full_fallback_completes_more_than_twenty_pages_per_listing(self):
        self.stage(canary=False)
        def large(query):
            page = int(query['page'][0])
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
        self.assertTrue(all(query['size'] == ['100'] for query in self.listings()))

    def test_page_budget_rejects_values_outside_the_ceiling(self):
        self.assertEqual(w.validate_discovery_max_pages(None), w.MAX_DISCOVERY_PAGES)
        self.assertEqual(w.validate_discovery_max_pages(w.MAX_DISCOVERY_PAGES_CEILING),
                         w.MAX_DISCOVERY_PAGES_CEILING)
        for value in (0, -1, w.MAX_DISCOVERY_PAGES_CEILING + 1, 4000, True, '40'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                w.validate_discovery_max_pages(value)

    def test_full_fallback_page_budget_is_configurable(self):
        self.stage(canary=False)
        self.query_index(passed=None, fallback=lambda query: [
            {'id': int(query['page'][0]), 'metadata': {}, 'submitted': False}])
        with self.assertRaises(RuntimeError):
            self.run_discovery(discovery_max_pages=3)
        self.assertEqual(self.receipt()['discovery']['reason'], 'page_cap')
        self.assertEqual(self.receipt()['discovery']['pages'], 3)
        self.assertNotIn('discovery_empty_at', self.receipt())

    def test_duplicate_matching_rows_in_narrowed_inventory_adopt_one_draft(self):
        self.stage()
        row = self.zenodo.record(2, w.zenodo_metadata(self.target['metadata']))
        self.query_index(target_rows=[row, {**row, 'id': '2'}])
        self.run_discovery()
        entry = self.receipt()
        self.assertEqual(entry['phase'], 'published')
        self.assertEqual(entry['record_id'], 2)
        self.assertEqual(entry['discovery']['draft_candidates'], 1)
        self.assertEqual(entry['discovery']['duplicate_rows'], 1)
        self.assertNotIn('discovery_empty_at', entry)
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_overlapping_full_pages_complete_the_second_observation_and_consume_only_one_retry(self):
        self.stage()
        unrelated = [{'id': i, 'metadata': {}, 'submitted': True, 'state': 'done'}
                     for i in range(1000, 1230)]
        def overlapping(query):
            page = int(query['page'][0])
            return copy.deepcopy({1: unrelated[:100], 2: unrelated[99:199],
                                  3: unrelated[198:]}.get(page, []))
        self.query_index(fallback=overlapping)
        first = '2026-02-01T00:00:00+00:00'
        with patch.object(w, 'now', return_value=first), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery_empty_at'], first)
        self.assertEqual(self.receipt()['discovery']['pages'], 2)
        # No full traversal before the second-observation clock matures.
        self.zenodo.calls.clear()
        with patch.object(w, 'now', return_value='2026-02-01T00:59:59+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertTrue(all('q' in q for q in self.listings()))
        self.assertEqual(self.receipt()['discovery_empty_at'], first)
        # Lose the sole replacement response. Its newly created record remains
        # invisible in this synthetic index; the durable marker still fences it.
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'), self.assertRaises(TimeoutError):
            self.run_discovery()
        entry = self.receipt()
        self.assertEqual(entry['discovery']['pages'], 10)
        self.assertEqual(entry['discovery']['skipped_submitted'], 230)
        self.assertEqual(entry['discovery']['duplicate_rows'], 4)
        self.assertEqual(entry['discovery']['draft_candidates'], 0)
        self.assertEqual(entry['discovery']['published_candidates'], 0)
        self.assertIn('creation_retry_attempted_at', entry)
        with patch.object(w, 'now', return_value='2026-02-02T01:00:00+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery']['reason'], 'retry_consumed')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_full_overlap_keeps_a_matching_tail_candidate_after_unrelated_changes(self):
        for changed in (False, True):
            with self.subTest(changed=changed):
                self.zenodo = FakeZenodo()
                self.stage(canary=False)
                row = self.zenodo.record(1, w.zenodo_metadata(self.target['metadata']))
                other = {'id': 900, 'metadata': {}, 'submitted': True}
                def pages(query):
                    if query['status'] == ['published']:
                        return []
                    return copy.deepcopy({1: [other], 2: [
                        {**other, 'submitted': False} if changed else other, row]
                    }.get(int(query['page'][0]), []))
                self.query_index(passed=None, fallback=pages)
                self.run_discovery()
                self.assertEqual(self.receipt()['record_id'], 1)
                self.assertEqual(self.receipt()['phase'], 'published')
                self.assertEqual(self.receipt()['discovery'].get('changed_unrelated_rows', 0), int(changed))
                self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_changed_rows_matching_in_either_or_both_versions_fence_creation(self):
        for identity in ('first', 'second', 'both'):
            with self.subTest(identity=identity):
                self.zenodo = FakeZenodo()
                self.stage(canary=False)
                unrelated = {'id': 700, 'metadata': {}, 'submitted': False}
                matching = {**unrelated, 'metadata': w.zenodo_metadata(self.target['metadata'])}
                first = unrelated if identity == 'second' else matching
                second = unrelated if identity == 'first' else matching
                second = {**second, 'state': 'changed'}
                self.query_index(passed=None, fallback=lambda query: copy.deepcopy(
                    {1: [first], 2: [second]}.get(int(query['page'][0]), [])))
                state = w.release_state(self.gh.release(w.tag_for(self.target['metadata']['id'])),
                                        self.target['metadata']['id'])
                state['versions']['1']['discovery_empty_at'] = '2026-01-01T00:00:00+00:00'
                self.gh.save_state(w.tag_for(self.target['metadata']['id']), state)
                with self.assertRaises(RuntimeError):
                    self.run_discovery()
                entry = self.receipt()
                self.assertEqual(entry['discovery']['reason'], 'duplicate_conflict')
                self.assertEqual(entry['discovery']['draft_candidates'], 1)
                self.assertEqual(entry['discovery']['pages'], 2)
                self.assertNotIn('changed_unrelated_rows', entry['discovery'])
                self.assertNotIn('discovery_empty_at', entry)
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_unrelated_metadata_and_state_changes_complete_full_and_narrowed_inventories(self):
        note = metadata()
        unrelated = {'id': 700, 'metadata': w.zenodo_metadata(metadata(2)),
                     'submitted': True, 'state': 'done'}
        for q in (None, 'keywords:"trureturing-note:example"'):
            for change in ({'metadata': {}}, {'submitted': False}, {'state': 'inprogress'}):
                with self.subTest(q=q, change=change):
                    def pages(method, path, data=None):
                        self.assertEqual(method, 'GET')
                        page = int(parse_qs(urlsplit(path).query)['page'][0])
                        return copy.deepcopy({1: [unrelated], 2: [{**unrelated, **change}]}.get(page, []))
                    self.zenodo.request = pages
                    rows, diagnostic = w.deposition_inventory(self.zenodo, 'draft', 3, note, q=q)
                    self.assertIsNone(diagnostic['reason'])
                    self.assertEqual(diagnostic['pages'], 3)
                    self.assertEqual(diagnostic['changed_unrelated_rows'], 1)
                    self.assertEqual(diagnostic['skipped_submitted'], 1)
                    self.assertEqual(diagnostic['skipped_identity'], 0)
                    self.assertFalse(any(w.remote_note_identity(row['metadata'], note) for row in rows))

    def test_unrelated_churn_preserves_two_empty_observations_and_the_single_retry_fence(self):
        self.stage(canary=False)
        unrelated = {'id': 700, 'metadata': {}, 'submitted': True, 'state': 'done'}
        self.query_index(passed=None, fallback=lambda query: copy.deepcopy({
            1: [unrelated],
            2: [{**unrelated, 'submitted': False, 'metadata': {'title': 'Other example'}}],
        }.get(int(query['page'][0]), [])))
        first = '2026-02-01T00:00:00+00:00'
        for stamp, reason in ((first, 'empty'), ('2026-02-01T00:59:59+00:00', 'too_young')):
            with patch.object(w, 'now', return_value=stamp), self.assertRaises(RuntimeError):
                self.run_discovery()
            entry = self.receipt()
            self.assertEqual(entry['discovery']['reason'], reason)
            self.assertEqual(entry['discovery']['changed_unrelated_rows'], 2)
            self.assertEqual(entry['discovery']['pages'], 6)
            self.assertEqual(entry['discovery_empty_at'], first)
            self.assertNotIn('creation_retry_attempted_at', entry)
            self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'), self.assertRaises(TimeoutError):
            self.run_discovery()
        self.assertIn('creation_retry_attempted_at', self.receipt())
        with patch.object(w, 'now', return_value='2026-02-02T01:00:00+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery']['reason'], 'retry_consumed')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_narrowed_empty_inventories_keep_both_clocks_and_single_retry_fence(self):
        self.stage()
        self.query_index()
        for stamp in ('2026-02-01T00:00:00+00:00', '2026-02-01T00:59:59+00:00'):
            with patch.object(w, 'now', return_value=stamp), self.assertRaises(RuntimeError):
                self.run_discovery()
            self.assertNotIn('creation_retry_attempted_at', self.receipt())
        self.assertTrue(all('q' in q for q in self.listings()))
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'), self.assertRaises(TimeoutError):
            self.run_discovery()
        full = [q for q in self.listings() if 'q' not in q]
        self.assertEqual([q['status'] for q in full], [['draft'], ['published'], ['published']])
        marker = self.receipt()['creation_retry_attempted_at']
        with patch.object(w, 'now', return_value='2026-02-02T01:00:00+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['creation_retry_attempted_at'], marker)
        self.assertEqual(self.receipt()['discovery']['reason'], 'retry_consumed')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertEqual([q for q in self.listings() if 'q' not in q], full)

    def test_second_empty_observation_finds_draft_omitted_by_both_narrowed_queries(self):
        self.stage()
        self.query_index()
        with patch.object(w, 'now', return_value='2026-02-01T00:00:00+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        draft = self.zenodo.record(2, w.zenodo_metadata(self.target['metadata']))
        self.zenodo.calls.clear()
        with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'):
            self.run_discovery()
        self.assertEqual(self.receipt()['record_id'], draft['id'])
        self.assertNotIn('discovery_empty_at', self.receipt())
        self.assertNotIn('creation_retry_attempted_at', self.receipt())
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)
        full = [q for q in self.listings() if 'q' not in q]
        self.assertEqual([q['status'] for q in full],
                         [['draft'], ['draft'], ['published'], ['published']])

    def test_second_empty_observation_requires_complete_full_inventory(self):
        self.stage()
        self.query_index()
        with patch.object(w, 'now', return_value='2026-02-01T00:00:00+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.zenodo.request = FakeZenodo.request.__get__(self.zenodo)
        def broken_full(query):
            return {'malformed': []}
        self.query_index(fallback=broken_full)
        with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'), self.assertRaises(RuntimeError):
            self.run_discovery()
        self.assertEqual(self.receipt()['discovery']['reason'], 'malformed')
        self.assertTrue(self.receipt()['discovery_pending'])
        self.assertNotIn('discovery_empty_at', self.receipt())
        self.assertNotIn('creation_retry_attempted_at', self.receipt())
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def stage_lost_newversion(self):
        self.stage(canary=False)
        state = w.publish(self.target, self.folder, None, self.save, self.zenodo)
        self.target, self.folder = self.package(2)
        w.stage(self.folder, self.gh)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError):
            w.publish(self.target, self.folder, state, self.save, self.zenodo)
        self.gh.save_state(w.tag_for(self.target['metadata']['id']), self.saved)
        self.zenodo.calls.clear()

    def test_narrowed_newversion_reuses_own_canary_probe_and_adopts_direct_draft(self):
        self.stage_lost_newversion()
        w.operate('publish', self.target['metadata']['id'], 2, self.gh, self.zenodo, discover=True)
        entry = w.release_state(self.gh.release(w.tag_for(self.target['metadata']['id'])),
                                self.target['metadata']['id'])['versions']['2']
        self.assertEqual((entry['phase'], entry['record_id']), ('published', 2))
        self.assertEqual(entry['discovery']['query_form_index'], 0)
        self.assertEqual(entry['discovery']['pages'], 4)
        self.assertEqual([(q['status'], q['page']) for q in self.listings()],
                         [(['published'], ['1']), (['published'], ['2']),
                          (['draft'], ['1']), (['draft'], ['2'])])
        self.assertTrue(all('q' in q for q in self.listings()))
        self.assertFalse(any('newversion' in path or path == '/deposit/depositions'
                             for method, path in self.zenodo.calls if method == 'POST'))

    def test_narrowed_newversion_publication_must_retain_prior_concept(self):
        for same_concept in (False, True):
            with self.subTest(same_concept=same_concept):
                self.zenodo = FakeZenodo()
                self.stage_lost_newversion()
                record = self.published_candidate(self.target, self.folder, 2)
                self.zenodo.records[1]['links']['latest_draft'] = '/deposit/depositions/1'
                if not same_concept:
                    record['conceptdoi'] = '10.5281/zenodo.200'
                if same_concept:
                    w.operate('publish', self.target['metadata']['id'], 2, self.gh, self.zenodo, discover=True)
                else:
                    with self.assertRaises(RuntimeError):
                        w.operate('publish', self.target['metadata']['id'], 2, self.gh, self.zenodo, discover=True)
                entry = w.release_state(self.gh.release(w.tag_for(self.target['metadata']['id'])),
                                        self.target['metadata']['id'])['versions']['2']
                self.assertEqual(entry['discovery']['query_form_index'], 0)
                if same_concept:
                    self.assertEqual((entry['record_id'], entry['phase']), (2, 'published'))
                else:
                    self.assertEqual(entry['discovery']['reason'], 'identity_mismatch')
                    self.assertNotIn('record_id', entry)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_narrowed_newversion_waits_for_complete_inventory_without_writes(self):
        self.stage_lost_newversion()
        original = self.zenodo.request
        def incomplete(method, path, data=None):
            query = parse_qs(urlsplit(path).query)
            if query.get('status') == ['draft']:
                self.zenodo.calls.append((method, path))
                raise TimeoutError('synthetic incomplete draft inventory')
            return original(method, path, data)
        self.zenodo.request = incomplete
        with self.assertRaises(RuntimeError):
            w.operate('publish', self.target['metadata']['id'], 2, self.gh, self.zenodo, discover=True)
        entry = w.release_state(self.gh.release(w.tag_for(self.target['metadata']['id'])),
                                self.target['metadata']['id'])['versions']['2']
        self.assertEqual(entry['discovery']['query_form_index'], 0)
        self.assertEqual(entry['discovery']['reason'], 'newversion_waiting_inventory')
        self.assertTrue(entry['discovery_pending'])
        self.assertNotIn('record_id', entry)
        self.assertNotIn('discovery_empty_at', entry)
        self.assertTrue(all('q' in q for q in self.listings()))
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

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
        for value in (0, -1, '', 1.5, 'private-value', True):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, 'positive integer') as raised:
                    self.run_discovery(discovery_max_pages=value)
                self.assertNotIn(str(value) if value else 'empty', str(raised.exception))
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
