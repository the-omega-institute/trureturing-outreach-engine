"""Acceptance checks for the file producer, durable queue and public projection."""
import contextlib
import copy
import hashlib
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
import zipfile

import service as s
import workflow as w
from test_workflow import FakeGitHub, FakeZenodo, metadata, empty_feed


def catalog(*ids):
    return {'schema_version': 'research-publication.v1', 'publications': [], 'collaborations': [],
            'notes': [{'id': note_id, 'problem_ids': [note_id], 'paused': False} for note_id in ids]}


def request(note_id, revision=1):
    return {'schema_version': 'short-note-request.v1', 'id': note_id,
            'action': 'publish', 'revision': revision}


class CatalogLinkTests(unittest.TestCase):
    def test_catalog_accepts_reviewed_next_problem_ids(self):
        for links in (['beta'], ['alpha', 'beta']):
            with self.subTest(links=links):
                value = catalog('alpha')
                value['notes'][0]['next_problem_ids'] = links
                self.assertIs(s.validate_catalog(value), value)

    def test_catalog_rejects_invalid_next_problem_ids(self):
        for links in ([], ['beta', 'beta'], ['alpha'], ['Bad-Slug'], 'beta', None):
            with self.subTest(links=links):
                value = catalog('alpha')
                value['notes'][0]['next_problem_ids'] = links
                with self.assertRaises(ValueError):
                    s.validate_catalog(value)

    def test_catalog_still_rejects_unknown_note_fields(self):
        value = catalog('alpha')
        value['notes'][0].update(next_problem_ids=['beta'], unknown=True)
        with self.assertRaises(ValueError):
            s.validate_catalog(value)

    def test_registration_accepts_current_or_exact_pending_links_without_catalog_changes(self):
        value = catalog('alpha')
        value['notes'][0].update(next_problem_ids=['alpha', 'beta'], paused=True,
                                 project_id='joint-project')
        original = copy.deepcopy(value)
        for links in (['alpha'], ['alpha', 'beta']):
            with self.subTest(links=links):
                meta = {**metadata(2), 'id': 'alpha', 'problem_ids': links}
                result = s.register(value, meta, 'other-project')
                self.assertEqual(result, original)
                self.assertEqual(value, original)
                self.assertIsNot(result, value)

    def test_registration_rejects_unreviewed_or_nonmatching_link_changes(self):
        for pending, links in ((None, ['alpha', 'beta']),
                               (['alpha', 'beta'], ['gamma']),
                               (['alpha', 'beta'], ['beta', 'alpha'])):
            with self.subTest(pending=pending, links=links):
                value = catalog('alpha')
                if pending is not None:
                    value['notes'][0]['next_problem_ids'] = pending
                original = copy.deepcopy(value)
                meta = {**metadata(2), 'id': 'alpha', 'problem_ids': links}
                with self.assertRaisesRegex(ValueError, 'Existing note problem links differ'):
                    s.register(value, meta)
                self.assertEqual(value, original)

    def test_link_checks_accept_current_and_pending_problem_sets(self):
        note = {**catalog('alpha')['notes'][0], 'next_problem_ids': ['alpha', 'beta']}
        for links in (['alpha'], ['alpha', 'beta'], ['beta', 'alpha']):
            with self.subTest(links=links):
                s.check_links(note, {'id': 'alpha', 'problem_ids': links})

    def test_link_checks_reject_third_sets_and_different_note_ids(self):
        note = {**catalog('alpha')['notes'][0], 'next_problem_ids': ['alpha', 'beta']}
        for note_id, links in (('alpha', ['gamma']), ('alpha', ['beta']),
                               ('other-note', ['alpha']), ('other-note', ['alpha', 'beta'])):
            with self.subTest(note_id=note_id, links=links):
                with self.assertRaisesRegex(ValueError, 'same explicit result mapping'):
                    s.check_links(note, {'id': note_id, 'problem_ids': links})

    def test_link_checks_without_pending_links_still_require_current_set(self):
        note = catalog('alpha')['notes'][0]
        s.check_links(note, {'id': 'alpha', 'problem_ids': ['alpha']})
        for links in (['beta'], []):
            with self.subTest(links=links):
                with self.assertRaisesRegex(ValueError, 'same explicit result mapping'):
                    s.check_links(note, {'id': 'alpha', 'problem_ids': links})


class DraftOnlyInventory:
    """Account fixture with no published records."""
    def request(self, method, path):
        assert method == 'GET'
        query = parse_qs(urlsplit(path).query)
        if 'q' in query:
            return []
        if query['status'] == ['published']:
            return []
        assert query['status'] == ['draft']
        return self.drafts(method, path)


class ServiceTests(unittest.TestCase):
    def test_uncertain_creation_inspection_requires_exact_marker_version_and_never_writes(self):
        state = {'versions': {'2': {'phase':'creating','package_id':'preserved'}}}
        original = copy.deepcopy(state)
        class Account(DraftOnlyInventory):
            def drafts(self, method, path):
                self_method = method
                assert self_method == 'GET' and path.startswith('/deposit/depositions?')
                assert 'q=' not in path
                return [{'id':10,'metadata':{'keywords':['trureturing-note:alpha'],'version':'1'}},
                        {'id':11,'metadata':{'keywords':['trureturing-note:other'],'version':'2'}},
                        {'id':12,'submitted':False,'metadata':{'keywords':['trureturing-note:alpha'],'version':'2'}}]
        result = s.inspect_uncertain_creations(state,'alpha',Account())
        self.assertTrue(result['account_scan_complete'])
        self.assertEqual(result['account_records_examined'],3)
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']],[12])
        self.assertEqual(state,original)
        class Invalid:
            def request(self,*args):return {'unexpected':'shape'}
        with self.assertRaisesRegex(ValueError,'Unexpected Zenodo'):
            s.inspect_uncertain_creations(state,'alpha',Invalid())

    def test_uncertain_inspection_enumerates_later_pages_and_rejects_unstable_inventory(self):
        state = {'versions': {'2': {'phase':'creating','package_id':'preserved'}}}
        class Account(DraftOnlyInventory):
            def drafts(self, method, path):
                assert method == 'GET' and 'q=' not in path
                if path.endswith('page=1'):
                    return [{'id':i,'metadata':{}} for i in range(100)]
                assert path.endswith('page=2')
                return [{'id':101,'metadata':{'keywords':['trureturing-note:alpha'],'version':'2'}}]
        result = s.inspect_uncertain_creations(state,'alpha',Account())
        self.assertEqual(result['account_records_examined'],101)
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']],[101])
        class Unstable:
            def request(self,method,path):
                if 'q=' in path:
                    return []
                return [{'id':i,'metadata':{'keywords':['trureturing-note:alpha'],'version':'2'} if i==1 else {}}
                        for i in range(100)]
        result = s.inspect_uncertain_creations(state,'alpha',Unstable())
        self.assertFalse(result['account_scan_complete'])
        self.assertEqual(result['scan_error'],'unstable_pagination')
        self.assertEqual(result['account_records_examined'],100)
        self.assertEqual(result['page_sizes'],[0,100,100])
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']],[1])

    def test_uncertain_inspection_includes_an_older_version_hidden_by_default_listing(self):
        state = {'versions': {'2': {'phase': 'creating', 'package_id': 'preserved'}}}
        calls = []
        class Account(DraftOnlyInventory):
            def drafts(self, method, path):
                calls.append((method, path))
                query = parse_qs(urlsplit(path).query)
                assert method == 'GET' and 'q' not in query
                assert query['sort'] == ['mostrecent']
                versions = [{'id': 42, 'metadata': {'keywords': ['trureturing-note:alpha'], 'version': '3'}}]
                if query.get('all_versions') == ['true']:
                    versions.append({'id': 41, 'metadata': {'keywords': ['trureturing-note:alpha'], 'version': '2'}})
                return versions
        result = s.inspect_uncertain_creations(state, 'alpha', Account())
        self.assertTrue(result['account_scan_complete'])
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']], [41])
        self.assertEqual(len(calls), 1)

    def test_scoped_search_finds_an_exact_older_version_without_claiming_complete_inventory(self):
        state = {'versions': {'2': {'phase': 'creating', 'package_id': 'preserved'}}}
        calls = []
        class Account:
            def request(self, method, path):
                calls.append((method, path))
                query = parse_qs(urlsplit(path).query)
                assert method == 'GET' and query['q'] == ['"trureturing-note:alpha"']
                assert query['all_versions'] == ['true']
                return [{'id': 41, 'metadata': {'keywords': ['trureturing-note:alpha'], 'version': '2'}}]
        result = s.inspect_uncertain_creations(state, 'alpha', Account())
        self.assertEqual(len(calls), 1)
        self.assertFalse(result['account_scan_complete'])
        self.assertTrue(result['candidate_verification_required'])
        self.assertEqual(result['search_records_examined'], 1)
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']], [41])

    def test_scoped_search_wrong_revision_and_marker_do_not_prevent_account_inspection(self):
        state = {'versions': {'2': {'phase': 'creating', 'package_id': 'preserved'}}}
        class Account:
            def request(self, method, path):
                assert method == 'GET'
                query = parse_qs(urlsplit(path).query)
                if 'q' in query:
                    return [{'id': 40, 'metadata': {'keywords': ['trureturing-note:alpha'], 'version': '3'}},
                            {'id': 42, 'metadata': {'keywords': ['trureturing-note:other'], 'version': '2'}}]
                if query['status'] == ['draft']:
                    return [{'id': 41, 'metadata': {'keywords': ['trureturing-note:alpha'], 'version': '2'}}]
                return []
        result = s.inspect_uncertain_creations(state, 'alpha', Account())
        self.assertTrue(result['account_scan_complete'])
        self.assertEqual(result['partition_page_sizes'], {'search': [2], 'draft': [1], 'published': [0]})
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']], [41])

    def test_large_published_history_cannot_hide_draft_candidates_or_exceed_read_budget(self):
        state = {'versions': {'2': {'phase': 'creating', 'package_id': 'preserved'}}}
        calls = []
        class Account:
            def request(self, method, path):
                assert method == 'GET'
                query = parse_qs(urlsplit(path).query)
                calls.append(query.get('status', ['search'])[0])
                if 'q' in query:
                    return []
                if query['status'] == ['draft']:
                    return [{'id': 41, 'metadata': {'keywords': ['trureturing-note:alpha'], 'version': '2'}}]
                page = int(query['page'][0])
                return [{'id': 1000 + page * 100 + i, 'metadata': {}} for i in range(100)]
        result = s.inspect_uncertain_creations(state, 'alpha', Account())
        self.assertEqual(calls[:2], ['search', 'draft'])
        self.assertEqual(len(calls), 20)
        self.assertFalse(result['account_scan_complete'])
        self.assertEqual(result['scan_error'], 'inspection_limit')
        self.assertEqual(result['attempted_status'], 'published')
        self.assertEqual(result['partition_page_sizes']['draft'], [1])
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']], [41])

    def test_account_inspection_also_checks_published_records_after_empty_drafts(self):
        state = {'versions': {'2': {'phase': 'creating', 'package_id': 'preserved'}}}
        class Account:
            def request(self, method, path):
                assert method == 'GET'
                query = parse_qs(urlsplit(path).query)
                if 'q' in query:
                    return []
                if query['status'] == ['draft']:
                    return []
                return [{'id': 42, 'submitted': True,
                         'metadata': {'keywords': ['trureturing-note:alpha'], 'version': '2'}}]
        result = s.inspect_uncertain_creations(state, 'alpha', Account())
        self.assertTrue(result['account_scan_complete'])
        self.assertEqual(result['partition_page_sizes'], {'search': [0], 'draft': [0], 'published': [1]})
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']], [42])

    def test_incomplete_creation_inspection_remains_pending_without_losing_candidates(self):
        self.package()
        state = {'versions':{'1':{'phase':'creating','package_id':'preserved'}}}
        inspection = {'account_scan_complete':False,'candidates_by_revision':{'1':[{'record_id':42}]}}
        with patch.object(w,'release_state',return_value=state), \
                patch.object(s,'queue',return_value=[]), \
                patch.object(s,'inspect_uncertain_creations',return_value=inspection):
            result = s.note_status(catalog('alpha'),'alpha',self.gh,self.zenodo)
        self.assertEqual(result['status'],'verification_pending')
        self.assertEqual(result['creation_inspection'],inspection)
        self.assertEqual(result['versions'],state['versions'])

    def test_overlapping_pages_continue_to_older_candidates_without_asserting_absence(self):
        state = {'versions':{'2':{'phase':'creating','package_id':'preserved'}}}
        class Account(DraftOnlyInventory):
            def drafts(self,method,path):
                assert method=='GET'
                if path.endswith('page=1'):
                    return [{'id':i,'metadata':{}} for i in range(100)]
                if path.endswith('page=2'):
                    return [{'id':i,'metadata':{}} for i in range(99,199)]
                assert path.endswith('page=3')
                return [{'id':199,'metadata':{'keywords':['trureturing-note:alpha'],'version':'2'}}]
        result = s.inspect_uncertain_creations(state,'alpha',Account())
        self.assertFalse(result['account_scan_complete'])
        self.assertEqual(result['scan_error'],'unstable_pagination')
        self.assertEqual(result['account_records_examined'],200)
        self.assertEqual(result['page_sizes'],[0,100,100,1,0])
        self.assertEqual(result['duplicate_record_ids'],[99])
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']],[199])

    def test_failed_account_read_retains_exact_candidates_from_completed_pages(self):
        state={'versions':{'2':{'phase':'creating','package_id':'preserved'}}}
        class Account(DraftOnlyInventory):
            def drafts(self,method,path):
                assert method=='GET'
                if path.endswith('page=1'):
                    return [{'id':i,'metadata':{'keywords':['trureturing-note:alpha'],'version':'2'} if i==17 else {}}
                            for i in range(100)]
                raise w.ZenodoHTTPError('GET',502)
        result=s.inspect_uncertain_creations(state,'alpha',Account())
        self.assertFalse(result['account_scan_complete'])
        self.assertEqual(result['scan_error'],'provider_read_failed')
        self.assertEqual(result['response_code'],502)
        self.assertEqual(result['account_records_examined'],100)
        self.assertEqual([r['record_id'] for r in result['candidates_by_revision']['2']],[17])

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.gh, self.pages, self.zenodo = FakeGitHub(), FakeGitHub(), FakeZenodo()
        self.enterContext(patch.object(s, 'urlopen', side_effect=OSError('offline test')))

    def package(self, note_id='alpha', revision=1):
        folder = self.root / (note_id + '-' + str(revision))
        folder.mkdir()
        meta = {**metadata(revision), 'id': note_id, 'problem_ids': [note_id]}
        (folder / 'metadata.json').write_bytes(w.encode(meta))
        (folder / 'note.pdf').write_bytes(b'%PDF-1.4\nselected compiled note')
        (folder / 'note.tex').write_text('The selected readable proof.')
        prepared = s.intake(folder / 'metadata.json', folder, None, folder / 'prepared')
        w.stage(prepared, self.gh)
        return meta, prepared

    def enqueue(self, note_id='alpha', revision=1):
        self.package(note_id, revision)
        return s.enqueue(self.catalog, request(note_id, revision), self.gh)

    def publish(self, note_id='alpha'):
        self.catalog = catalog(note_id)
        self.enqueue(note_id)
        result = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertEqual(result['failed'], [])
        return self.state(note_id)

    def state(self, note_id='alpha'):
        return w.release_state(self.gh.release(w.tag_for(note_id)), note_id)

    def publish_paper(self):
        state = self.publish()
        paper = {**state['publication'], 'url': 'https://arxiv.org/abs/2611.00992', 'venue': 'arXiv'}
        self.gh.save_state(w.tag_for('alpha'), w.promote(state, paper))
        s.record_mathesis(self.catalog, 'alpha', self.mathesis_receipt(), self.gh)
        s.synchronize(self.catalog, self.gh, self.pages)
        return self.state()

    def cached_feed(self):
        state = self.publish_paper()
        # Real GitHub listings give immutable asset IDs/digests. Model those
        # identities without changing the existing public Release format.
        release = self.gh.release
        def identified(tag):
            value = release(tag)
            if value:
                for asset in value['assets']:
                    asset['digest'] = 'sha256:' + hashlib.sha256(self.gh.releases[tag][asset['name']]).hexdigest()
            return value
        self.enterContext(patch.object(self.gh, 'release', side_effect=identified))
        self.cache = s.FeedCache(self.root / 'private-cache.json')
        index = self.public_index(state)
        s.synchronize_if_changed(self.catalog, self.gh, self.pages, cache=self.cache, fetch=lambda: index)
        return index

    def test_unchanged_deployed_feed_reuses_cache_across_jobs_and_reads_live_site(self):
        index = self.cached_feed()
        restored = s.FeedCache(self.cache.path)
        before = (list(self.pages.dispatches), list(self.pages.uploads), self.cache.path.read_bytes())
        with patch.object(s, 'projection', side_effect=AssertionError('unchanged projection rebuilt')), \
                patch.object(self.gh, 'download', side_effect=AssertionError('manifest redownloaded')), \
                patch.object(self.gh, 'list_releases', wraps=self.gh.list_releases) as listings, \
                patch.object(s, 'urlopen') as served:
            served.return_value.__enter__.return_value.read.return_value = w.encode(index)
            result = s.synchronize_if_changed(self.catalog, self.gh, self.pages, cache=restored)
        self.assertEqual(result['status'], 'deployed')
        self.assertEqual(listings.call_count, 1)
        self.assertEqual(served.call_count, 1)
        self.assertEqual(before, (self.pages.dispatches, self.pages.uploads, self.cache.path.read_bytes()))
        value = w.read(self.cache.path)
        self.assertEqual(value['feed_sha256'], s.feed_digest(value['feed']))
        self.assertNotIn('deployed_sha256', value)

    def test_idle_delivery_uses_one_listing_without_manifest_downloads_or_deploy(self):
        index = self.cached_feed()
        dispatches = len(self.pages.dispatches)
        with patch.object(self.gh, 'list_releases', wraps=self.gh.list_releases) as listings, \
                patch.object(self.gh, 'download', side_effect=AssertionError('idle download')):
            result = s.drain(self.catalog, self.gh, None, self.pages,
                             cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result, {'processed': 0, 'remaining': 0, 'failed': [], 'needs_attention': [], 'status': 'idle'})
        self.assertEqual(listings.call_count, 1)
        self.assertEqual(len(self.pages.dispatches), dispatches)

    def test_catalog_change_reprojects_from_cached_manifests_and_dispatches_once(self):
        index = self.cached_feed()
        self.catalog['publications'] = [{**self.state()['publication'], 'id': 'other',
                                         'url': 'https://arxiv.org/abs/2611.10000'}]
        dispatches = len(self.pages.dispatches)
        with patch.object(self.gh, 'download', side_effect=AssertionError('unchanged manifest downloaded')):
            result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                              cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'dispatch_accepted')
        self.assertEqual(len(self.pages.dispatches), dispatches + 1)
        served = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(len(served['publications']), 2)
        self.assertNotIn('deployed_sha256', w.read(self.cache.path))
        index = {**served, 'schema_version': 'publication-index.v1'}
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                          cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'deployed')
        self.assertEqual(len(self.pages.dispatches), dispatches + 1)

    def test_changed_note_receipt_uses_cached_manifest_and_invalidates_feed(self):
        index = self.cached_feed()
        state = self.state()
        state['publication']['summary'] = 'The checked paper now states the boundary case explicitly.'
        self.gh.save_state(w.tag_for('alpha'), state)
        with patch.object(self.gh, 'download', side_effect=AssertionError('unchanged manifest downloaded')):
            result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                              cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'dispatch_accepted')
        served = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(served['publications'][0]['summary'], state['publication']['summary'])

    def test_new_note_downloads_only_its_own_manifest(self):
        index = self.cached_feed()
        self.package('beta')
        self.catalog['notes'].append(catalog('beta')['notes'][0])
        w.operate('publish', 'beta', 1, self.gh, self.zenodo)
        beta = w.release_state(self.gh.release(w.tag_for('beta')), 'beta')
        beta['publication'] = {**beta['publication'], 'url': 'https://arxiv.org/abs/2611.10001', 'venue': 'arXiv'}
        self.gh.save_state(w.tag_for('beta'), beta)
        with patch.object(self.gh, 'download', wraps=self.gh.download) as downloads:
            result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                              cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'dispatch_accepted')
        self.assertEqual(downloads.call_count, 1)
        self.assertEqual(downloads.call_args.args[:2], ('short-note-beta', 'note-v1.json'))

    def test_delivery_and_pages_receipts_do_not_invalidate_projection_inputs(self):
        index = self.cached_feed()
        state = self.state()
        state['pages'].update(status='deployed', verified_at='2026-11-23T00:00:00Z')
        state['deliveries']['request-synthetic.json'] = {'status': 'dispatched', 'action': 'promote'}
        self.gh.save_state(w.tag_for('alpha'), state)
        with patch.object(s, 'projection', side_effect=AssertionError('receipt-only cache miss')):
            self.assertEqual(s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                             cache=s.FeedCache(self.cache.path), fetch=lambda: index)['status'], 'deployed')

    def test_replaced_manifest_identity_forces_checked_download(self):
        index = self.cached_feed()
        tag = w.tag_for('alpha')
        package = json.loads(self.gh.releases[tag]['note-v1.json'])
        package['metadata']['title'] = 'A substituted unreviewed theorem'
        self.gh.releases[tag]['note-v1.json'] = w.encode(package)
        with patch.object(self.gh, 'download', wraps=self.gh.download) as downloads:
            with self.assertRaisesRegex(ValueError, 'differs from the archived'):
                s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                          cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(downloads.call_count, 1)

    def test_corrupt_cache_is_rebuilt_and_revalidated(self):
        index = self.cached_feed()
        for raw in (b'not json', b'[]', w.encode({'inputs_sha256': self.cache.value['inputs_sha256'],
                                               'feed': [], 'manifests': 'corrupt'})):
            with self.subTest(raw=raw):
                self.cache.path.write_bytes(raw)
                with patch.object(self.gh, 'download', wraps=self.gh.download) as downloads:
                    result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                                      cache=s.FeedCache(self.cache.path), fetch=lambda: index)
                self.assertEqual(result['status'], 'deployed')
                self.assertEqual(downloads.call_count, 1)

    def test_missing_asset_identities_disable_cache_hits(self):
        state = self.publish_paper()
        index = self.public_index(state)
        cache = s.FeedCache(self.root / 'private-cache.json')
        for _ in range(2):
            with patch.object(self.gh, 'download', wraps=self.gh.download) as downloads:
                s.synchronize_if_changed(self.catalog, self.gh, self.pages, cache=cache, fetch=lambda: index)
            self.assertEqual(downloads.call_count, 1)
            self.assertIsNone(w.read(cache.path)['inputs_sha256'])

    def test_cached_feed_does_not_hide_stale_site_or_dispatch_failure(self):
        index = self.cached_feed()
        self.pages.fail_dispatch = True
        stale = {**index, 'notes': []}
        with self.assertRaisesRegex(RuntimeError, 'Dispatch'):
            s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                      cache=s.FeedCache(self.cache.path), fetch=lambda: stale)
        self.pages.fail_dispatch = False
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                          cache=s.FeedCache(self.cache.path), fetch=lambda: stale)
        self.assertEqual(result['status'], 'dispatch_accepted')
        def unavailable():
            raise OSError('site unavailable')
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                          cache=s.FeedCache(self.cache.path), fetch=unavailable)
        self.assertEqual(result['status'], 'dispatch_accepted')

    def test_deployed_cache_still_recovers_a_pending_feed_swap(self):
        index = self.cached_feed()
        assets = self.pages.releases['research-updates']
        assets['research-updates.pending.json'] = assets['research-updates.v1.json']
        dispatches = len(self.pages.dispatches)
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                          cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'dispatch_accepted')
        self.assertEqual(len(self.pages.dispatches), dispatches + 1)
        self.assertNotIn('research-updates.pending.json', assets)

    def test_feed_cache_key_covers_submission_board_and_projection_code(self):
        self.cached_feed()
        releases = s.note_releases(self.catalog, self.gh)
        first = self.cache.key(self.catalog, releases, {'papers': []})
        self.assertNotEqual(first, self.cache.key(self.catalog, releases, {'papers': [{'id': 'new'}]}))
        read_bytes = Path.read_bytes
        def changed_code(path):
            raw = read_bytes(path)
            return raw + b'\n# changed projection' if path == Path(s.__file__) else raw
        with patch.object(Path, 'read_bytes', changed_code):
            self.assertNotEqual(first, self.cache.key(self.catalog, releases, {'papers': []}))

    def test_publication_removal_requires_a_new_deploy(self):
        index = self.cached_feed()
        other = {**index['publications'][0], 'id': 'unrelated-paper',
                 'url': 'https://arxiv.org/abs/2611.10009'}
        self.pages.authored_publications = [copy.deepcopy(index['publications'][0]), other]
        index['publications'].append(other)
        state = self.state()
        state['publication'] = state['versions']['1']['publication']
        self.gh.save_state(w.tag_for('alpha'), state)
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                          cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'dispatch_accepted')
        served = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(served['publications'], [])

        # The dispatch was accepted and the Release changed, but the Pages
        # build failed. Its served index still contains the withdrawn paper.
        for cold in (False, True, False):
            with self.subTest(cold=cold):
                if cold:
                    self.cache.path.unlink(missing_ok=True)
                dispatches = len(self.pages.dispatches)
                result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                        cache=s.FeedCache(self.cache.path), fetch=lambda: index)
                self.assertEqual(result['status'], 'dispatch_accepted')
                self.assertEqual(len(self.pages.dispatches), dispatches + 1)
        deployed = {**served, 'schema_version': 'publication-index.v1', 'publications': [other]}
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                cache=s.FeedCache(self.cache.path), fetch=lambda: deployed)
        self.assertEqual(result['status'], 'deployed')
        self.assertEqual(deployed['publications'], [other])

    def test_authored_catalog_failure_keeps_verification_pending_and_dispatch_retrying(self):
        index = self.cached_feed()
        with patch.object(w, 'pages_authored_publications', side_effect=RuntimeError('catalog unavailable')):
            self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages,
                    fetch=lambda: index)['status'], 'verification_pending')
            result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                    cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'dispatch_accepted')

    def test_feed_cache_preserves_verification_of_sites_with_other_paper_sources(self):
        index = self.cached_feed()
        other = {**index['publications'][0], 'id': 'unrelated-paper',
                 'url': 'https://arxiv.org/abs/2611.10009'}
        self.pages.authored_publications = [other]
        index['publications'].append(other)
        dispatches = len(self.pages.dispatches)
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                                          cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'deployed')
        self.assertEqual(len(self.pages.dispatches), dispatches)

    def test_extra_source_papers_are_pending_without_any_cached_history(self):
        index = self.cached_feed()
        index['publications'].append({**index['publications'][0], 'id': 'removed-catalog-paper',
                                      'url': 'https://arxiv.org/abs/2611.10008'})
        self.cache.path.unlink()
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages, fetch=lambda: index)['status'], 'verification_pending')
        result = s.synchronize_if_changed(self.catalog, self.gh, self.pages,
                cache=s.FeedCache(self.cache.path), fetch=lambda: index)
        self.assertEqual(result['status'], 'dispatch_accepted')

    def test_prefixed_ids_still_match_and_duplicate_source_papers_are_pending(self):
        index = self.cached_feed()
        expected = copy.deepcopy(self.cache.value['feed'])
        expected['publications'][0]['id'] = 'paper-alpha'
        index['publications'][0]['id'] = 'paper-paper-alpha'
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages,
                expected=expected, fetch=lambda: index)['status'], 'deployed')
        index['publications'].append(copy.deepcopy(index['publications'][0]))
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages,
                expected=expected, fetch=lambda: index)['status'], 'verification_pending')

    def test_uncached_idle_worker_retries_a_failed_removal_deploy(self):
        index = self.cached_feed()
        state = self.state()
        state['publication'] = state['versions']['1']['publication']
        self.gh.save_state(w.tag_for('alpha'), state)
        for _ in range(3):
            dispatches = len(self.pages.dispatches)
            result = s.drain(self.catalog, self.gh, None, self.pages, fetch=lambda: index)
            self.assertEqual(result['status'], 'dispatch_accepted')
            self.assertEqual(len(self.pages.dispatches), dispatches + 1)

    def test_intake_archives_only_selected_sources_and_is_reproducible(self):
        meta, prepared = self.package()
        folder = prepared.parent
        (folder / 'outreach-polished.json').write_text('private correspondence')
        (folder / 'note.log').write_text('reproducible compiler log')
        repeat = s.intake(folder / 'metadata.json', folder, None, folder / 'repeat')
        self.assertEqual((repeat / 'source-v1.zip').read_bytes(), (prepared / 'source-v1.zip').read_bytes())
        with zipfile.ZipFile(repeat / 'source-v1.zip') as archive:
            self.assertEqual(archive.namelist(), ['note.tex'])
        (folder / 'references.bib').write_text('@article{checked}')
        selected = s.intake(folder / 'metadata.json', folder, ['note.tex', 'references.bib'], folder / 'selected')
        with zipfile.ZipFile(selected / 'source-v1.zip') as archive:
            self.assertEqual(archive.namelist(), ['note.tex', 'references.bib'])

    def test_intake_rejects_parent_paths_and_external_symlinks(self):
        _, prepared = self.package()
        (self.root / 'outside.tex').write_text('outside')
        (prepared.parent / 'linked.tex').symlink_to(self.root / 'outside.tex')
        for selected in ('../outside.tex', 'linked.tex'):
            with self.assertRaisesRegex(ValueError, 'inside the note directory'):
                s.intake(prepared.parent / 'metadata.json', prepared.parent, [selected], self.root / 'rejected')

    def test_registration_preserves_pauses_and_rejects_ambiguous_ownership(self):
        meta = {**metadata(), 'id': 'alpha', 'problem_ids': ['alpha']}
        result = s.register(catalog(), meta, 'joint-project')
        result['notes'][0]['paused'] = True
        self.assertEqual(s.register(result, meta), result)
        with self.assertRaises(ValueError):
            s.register({**catalog(), 'publications': [{**self.publish()['publication'], 'id': 'alpha'}]}, meta)

    def test_inventory_reports_missing_and_incomplete_notes_without_enqueuing(self):
        items = self.root / 'items'
        (items / 'alpha/polish').mkdir(parents=True)
        (items / 'alpha/polish/note.pdf').write_bytes(b'example')
        (items / 'beta/polish').mkdir(parents=True)
        for name in ('note.pdf', 'note.tex'):
            (items / 'beta/polish' / name).write_text('example')
        result = s.inventory(items, catalog('alpha'), {'results': [{'id': 'alpha'}, {'id': 'beta'}, {'id': 'missing'}]})
        self.assertEqual(result['counts'], {'present': 1, 'incomplete': 1, 'missing': 1})
        self.assertEqual(result['results'][0]['represented_by'], ['alpha'])
        self.assertEqual(self.gh.releases, {})

    def test_enqueuing_is_idempotent_and_does_not_write_the_worker_receipt(self):
        self.catalog = catalog('alpha')
        first = self.enqueue()
        body = self.gh.bodies[w.tag_for('alpha')]
        self.assertEqual(s.enqueue(self.catalog, request('alpha'), self.gh), first)
        self.assertEqual(body, w.INITIAL_NOTES)
        self.assertEqual(body, self.gh.bodies[w.tag_for('alpha')])
        self.assertEqual(len(s.queue(self.catalog, self.gh)), 1)
        self.assertEqual(self.zenodo.calls, [])

    def test_one_wakeup_drains_two_persisted_requests(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.enqueue('beta')
        result = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertEqual((result['processed'], result['remaining'], result['failed']), (2, 0, []))
        feed = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(feed['publications'], [])
        self.assertNotIn('zenodo', json.dumps(feed))
        self.assertEqual(self.state()['pages']['status'], 'not_applicable')
        self.assertTrue(all(row['status'] == 'dispatched' for row in s.queue(self.catalog, self.gh)))

    def test_batch_limit_leaves_durable_work_for_the_next_wakeup(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.enqueue('beta')
        first = s.drain(self.catalog, self.gh, self.zenodo, self.pages, limit=1)
        self.assertEqual((first['processed'], first['remaining']), (1, 1))
        second = s.drain(self.catalog, self.gh, self.zenodo, self.pages, limit=1)
        self.assertEqual((second['processed'], second['remaining']), (1, 0))
        self.assertEqual(len(self.zenodo.records), 2)

    def test_time_budget_leaves_the_request_untouched(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        with patch('service.time.monotonic', side_effect=[0, 1]):
            result = s.drain(self.catalog, self.gh, self.zenodo, self.pages, budget_seconds=0.5)
        self.assertEqual((result['processed'], result['remaining']), (0, 1))
        self.assertEqual(self.zenodo.calls, [])

    def test_setup_time_is_part_of_the_delivery_budget(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        with patch.object(s, 'time', wraps=s.time) as clock, patch.object(w, 'time', clock):
            clock.time.return_value = 1900
            clock.monotonic.return_value = 42
            for start in ('1000', '1059'):
                with self.subTest(start=start), patch.object(self.gh, 'save_state') as save:
                    code, result, public = self.ci(SHORT_NOTE_JOB_STARTED_AT=start)
                    self.assertEqual((code, result['processed'], result['remaining']), (0, 0, 1))
                    self.assertEqual(result['failed'], [])
                    self.assertFalse(any('zenodo_class' in line for line in public))
                    self.assertEqual(self.zenodo.calls, [])
                    save.assert_not_called()

    def test_budget_between_files_defers_and_resumes_the_same_draft(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        original = self.zenodo.request
        with patch.object(w.time, 'monotonic', return_value=0) as clock:
            def slow_upload(method, path, data=None):
                result = original(method, path, data)
                if method == 'PUT' and '/files/' in path:
                    clock.return_value = 899
                return result

            with patch.object(self.zenodo, 'request', side_effect=slow_upload):
                code, result, public = self.ci()
        self.assertEqual((code, result['processed'], result['remaining']), (0, 0, 1))
        self.assertEqual(result['failed'], [])
        self.assertFalse(any('zenodo_class' in line for line in public))
        self.assertEqual(len(self.zenodo.records[1]['files']), 1)
        entry = self.state()['versions']['1']
        self.assertEqual((entry['record_id'], entry['phase']), (1, 'uploading'))
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_budget_refusing_put_readback_records_the_504_and_increments_the_streak(self):
        note = metadata()['id']
        self.catalog = catalog(note)
        job = self.enqueue(note)
        fits = w.publication_fits
        refused = []

        def limit_readback(deadline, operation='request'):
            if w._zenodo_probe.get():
                refused.append(operation)
                return False
            return fits(deadline, operation)

        with patch.object(w, 'publication_fits', side_effect=limit_readback):
            for attempt in (1, 2):
                error = w.ZenodoHTTPError('PUT', 504)
                self.zenodo.fail_metadata = error
                result = s.drain(self.catalog, self.gh, self.zenodo, self.pages, retry_failed=attempt > 1)
                self.assertEqual(refused, ['request'] * attempt)
                self.assertEqual((result['processed'], result['remaining']), (0, 0))
                failure, = result['failed']
                self.assertEqual((failure['request'], failure['error']), (job['request'], str(error)))
                self.assertEqual((failure['zenodo_class'], failure['zenodo_request']), (504, 'deposition-metadata'))
                state = self.state(note)
                entry, = state['versions'].values()
                self.assertEqual(entry['phase'], 'uploading')
                delivery = state['deliveries'][job['request']]
                self.assertEqual((delivery['status'], delivery['attempts']), ('failed', attempt))
                self.assertEqual((delivery['zenodo_class'], delivery['zenodo_request']), (504, 'deposition-metadata'))
                self.assertEqual(delivery['zenodo_record_id'], entry['record_id'])
                self.assertEqual(delivery['zenodo_transient_failures'], attempt)
        self.assertEqual([method for method, _ in self.zenodo.calls], ['POST', 'GET', 'PUT', 'GET', 'PUT'])

    def test_budget_after_adoption_does_not_strand_a_previously_failed_request(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        with patch.object(s, 'time', wraps=s.time) as clock, patch.object(w, 'time', clock):
            clock.monotonic.return_value = 0
            before = copy.deepcopy(self.state())
            with patch.object(self.gh, 'save_state', wraps=self.gh.save_state) as save:
                skipped = s.drain(self.catalog, self.gh, self.zenodo, self.pages, budget_seconds=149)
                save.assert_not_called()
            self.assertEqual(skipped['failed'], [])
            self.assertEqual(self.state(), before)
            deferred = s.drain(self.catalog, self.gh, self.zenodo, self.pages, budget_seconds=150)
        self.assertEqual(deferred['failed'], [])
        entry = self.state()['versions']['1']
        self.assertEqual((entry['record_id'], entry['phase']), (1, 'uploading'))
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_deferred_publishing_after_scheduled_upload_retry_requeues_the_same_request(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        path = '/deposit/depositions/1'
        self.zenodo.fail_metadata = ConnectionResetError()
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(7200)
        state = self.state()
        delivery, = state['deliveries'].values()
        delivery['updated_at'] = state['versions']['1']['requested_at']
        self.gh.save_state(w.tag_for('alpha'), state)
        original = self.gh.save_state

        def slow_save(tag, value):
            original(tag, value)
            if value['versions']['1']['phase'] == 'publishing':
                clock.monotonic.return_value = 91

        with (patch.object(s, 'time', wraps=s.time) as clock, patch.object(w, 'time', clock),
              patch.object(self.gh, 'save_state', side_effect=slow_save)):
            clock.monotonic.return_value = 0
            result = s.drain(self.catalog, self.gh, self.zenodo, self.pages, budget_seconds=180)
        self.assertEqual((result['processed'], result['failed'], result['remaining']), (0, [], 1))
        state = self.state()
        self.assertEqual(state['versions']['1']['phase'], 'publishing')
        delivery, = state['deliveries'].values()
        self.assertEqual((delivery['status'], delivery['attempts']), ('queued', 1))
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertEqual(self.zenodo.calls.count(('POST', path + '/actions/publish')), 1)

    def test_a_failed_note_does_not_prevent_an_independent_note(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.enqueue('beta')
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        result = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertEqual(result['processed'], 1)
        self.assertEqual(result['failed'][0]['id'], 'alpha')
        self.assertEqual(self.state('beta')['publication']['url'], 'https://doi.org/10.5281/zenodo.2')
        self.assertNotIn('publication', self.state('alpha'))

    def test_deferred_manual_retry_does_not_requeue_an_existing_permanent_upload_failure(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_metadata = w.ZenodoHTTPError('PUT', 403)
        self.assertEqual(self.ci()[0], 1)
        before = self.state()
        self.assertEqual(before['versions']['1']['phase'], 'uploading')
        delivery, = before['deliveries'].values()
        self.assertEqual((delivery['zenodo_class'], delivery['zenodo_request']), (403, 'deposition-metadata'))
        result = s.drain(self.catalog, self.gh, self.zenodo, self.pages, retry_failed=True, budget_seconds=80)
        self.assertEqual((result['processed'], result['failed']), (0, []))
        self.assertEqual(self.state(), before)
        self.assertEqual(self.ci()[1]['processed'], 0)

    def test_failure_policy_error_keeps_a_plain_receipt_and_continues_the_drain(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.enqueue('beta')
        policy = w.recovery_policy
        self.zenodo.fail_metadata = w.ZenodoHTTPError('PUT', 504)

        def unavailable(schema, **fields):
            if 'failure' in fields:
                raise RuntimeError('synthetic private policy failure')
            return policy(schema, **fields)

        with patch.object(w, 'recovery_policy', side_effect=unavailable):
            code, result, public = self.ci()
        self.assertEqual((code, result['processed']), (1, 1))
        self.assertEqual([failure['id'] for failure in result['failed']], ['alpha'])
        self.assertNotIn('zenodo_class', result['failed'][0])
        self.assertFalse(any('zenodo_class' in line or 'private' in line for line in public))
        self.assertEqual(self.state('beta')['versions']['1']['phase'], 'published')
        self.age_creation(90000)
        state = self.state()
        failed, = state['deliveries'].values()
        self.assertEqual((failed['status'], failed['attempts']), ('failed', 1))
        self.assertFalse(any(key.startswith('zenodo_') for key in failed))
        # Even a 504 must not be mistaken for a legacy upload after the clock matures.
        failed['updated_at'] = state['versions']['1']['requested_at']
        self.gh.save_state(w.tag_for('alpha'), state)
        self.assertFalse(any(row['eligible'] for row in s.queue(self.catalog, self.gh, recovery_seconds=3600)))

    def test_lost_publish_response_requires_explicit_retry_and_reuses_the_record(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/publish')
        first = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertTrue(first['failed'])
        self.assertEqual(s.drain(self.catalog, self.gh, self.zenodo, self.pages)['processed'], 0)
        retried = s.drain(self.catalog, self.gh, self.zenodo, self.pages, retry_failed=True)
        self.assertEqual(retried['failed'], [])
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/publish')), 1)

    def ci(self, dispatch=None, **environment):
        path = self.root / 'ci-catalog.json'
        path.write_bytes(w.encode(self.catalog))
        if dispatch is not None:
            event = self.root / 'event.json'
            event.write_bytes(w.encode({'inputs': {'action': 'notes', **dispatch}}))
            environment.update(GITHUB_EVENT_NAME='workflow_dispatch', GITHUB_EVENT_PATH=str(event))
        output, public = io.StringIO(), []
        from managed.run_log import OUTPUT
        token = OUTPUT.set(public.append)
        self.addCleanup(OUTPUT.reset, token)
        with patch.dict(os.environ, {'NOTE_ACTION': 'drain', 'GITHUB_ACTIONS': 'true',
                                     'PAGES_TOKEN': 'fake-pages', 'ZENODO_TOKEN': 'fake-zenodo',
                                     **environment}, clear=True), \
                patch.object(w, 'GitHub', side_effect=lambda repo, *args: self.gh if repo == w.OUTREACH else self.pages), \
                patch.object(w, 'Zenodo', return_value=self.zenodo), \
                patch.object(s, 'load_submission_board', return_value=None), \
                contextlib.redirect_stdout(output):
            if dispatch is not None:
                from managed import hosted
                from scripts.short_notes import service as packaged
                with patch.object(hosted, 'restore_credentials'), \
                        patch.object(hosted, 'feed_cache', side_effect=contextlib.nullcontext), \
                        patch.object(packaged, 'main', side_effect=lambda args: s.main(['--catalog', str(path), *args])):
                    code = hosted.command('notes')
            else:
                code = s.main(['--catalog', str(path), 'ci'])
        return code, json.loads(output.getvalue()), public

    def test_recorded_failure_is_visible_but_does_not_fail_every_scheduled_run(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        code, first, public = self.ci()
        self.assertEqual(code, 1)
        self.assertEqual(len(first['needs_attention']), 1)
        self.assertIn('failed=1', public[0])
        self.assertEqual(public[1:], ['notes zenodo_class=timeout', '::warning::notes needs_attention=1'])
        retained = copy.deepcopy(self.state())
        self.enqueue('beta')
        code, next_run, public = self.ci()
        self.assertEqual(code, 0)
        self.assertEqual(next_run['status'], 'needs_attention')
        self.assertEqual(next_run['processed'], 1)
        self.assertEqual(next_run['failed'], [])
        self.assertEqual(next_run['needs_attention'][0]['id'], 'alpha')
        self.assertEqual(self.state(), retained)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 2)
        self.assertIn('needs_attention=1', public[0])
        self.assertEqual(public[1:], ['::warning::notes needs_attention=1'])
        self.assertNotIn('alpha', '\n'.join(public))
        self.assertNotIn(next_run['needs_attention'][0]['request'], '\n'.join(public))
        self.assertNotIn(first['failed'][0]['error'], '\n'.join(public))
        code, idle, public = self.ci()
        self.assertEqual((code, idle['processed'], len(idle['needs_attention'])), (0, 0, 1))
        self.assertEqual(public[1:], ['::warning::notes needs_attention=1'])
        self.assertEqual(s.note_status(self.catalog, 'alpha', self.gh)['requests'][0]['status'], 'failed')

    def rate_state(self):
        assets = self.gh.releases['outreach-control']
        name, = [name for name in assets if name.startswith('zenodo-rate-')]
        return json.loads(assets[name])

    def test_put_readback_checkpoints_get_rate_errors_without_replacing_the_put_failure(self):
        first = metadata()['id']
        later = first + '-later'
        self.catalog = catalog(first, later)
        job = self.enqueue(first)
        self.enqueue(later)
        staged = self.gh
        for status in (429, 503):
            with self.subTest(status=status):
                self.gh, self.pages, self.zenodo = copy.deepcopy(staged), FakeGitHub(), FakeZenodo()
                error = w.ZenodoHTTPError('PUT', 504)
                self.zenodo.fail_metadata = error
                original = self.zenodo.request

                def limited(method, path, data=None):
                    if w._zenodo_probe.get():
                        raise w.ZenodoHTTPError(method, status)
                    return original(method, path, data)

                with (patch.object(self.zenodo, 'request', side_effect=limited) as send,
                      patch.object(s, 'mark_delivery', wraps=s.mark_delivery) as mark):
                    result = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
                self.assertIs(mark.call_args_list[0].args[-1], error)
                failure, = result['failed']
                self.assertEqual((failure['request'], failure['error']), (job['request'], str(error)))
                delivery = self.state(first)['deliveries'][job['request']]
                self.assertEqual((delivery['zenodo_class'], delivery['zenodo_request']), (504, 'deposition-metadata'))
                rate = self.rate_state()
                self.assertEqual(rate['diagnostics'], result['zenodo_diagnostics'])
                diagnostic, = rate['diagnostics']
                self.assertEqual((diagnostic['zenodo_class'], diagnostic['method'], diagnostic['endpoint']),
                                 (status, 'GET', 'deposition-read'))
                if status == 429:
                    self.assertEqual(send.call_count, 4)
                    self.assertEqual(rate['consecutive_429'], 1)
                    self.assertEqual(rate['not_before'], result['zenodo_cooldown_until'])
                    self.assertEqual((result['processed'], result['remaining']), (0, 1))
                    self.assertIsNone(self.state(later))
                else:
                    # A 503 is diagnostic only. Only a 429 stops the account.
                    self.assertIsNone(rate['not_before'])
                    self.assertEqual((result['processed'], result['remaining']), (1, 0))
                    self.assertIn('publication', self.state(later))

    def test_zenodo_outcome_vectors_through_real_transport(self):
        cases = w.read(s.ROOT / 'rust/vectors/zenodo.json')['vectors']
        for index, case in enumerate(cases):
            with self.subTest(case=index):
                self.gh, self.pages = FakeGitHub(), FakeGitHub()
                note = f'case-{index}'
                self.catalog = catalog(note)
                self.enqueue(note)
                self.zenodo = w.Zenodo('synthetic-secret')
                expected = case['expected']
                fake = FakeZenodo()
                if 'state' in case:
                    self.gh.releases['outreach-control'] = {'zenodo-rate-00000000000000000001.json':
                                                           w.encode(case['state'])}
                    if 'status' not in case:
                        with (patch.object(w, 'now', return_value=case['now']),
                              patch.object(self.zenodo, 'request') as send):
                            code, result, _ = self.ci()
                        send.assert_not_called()
                        until = expected['zenodo_cooldown_until']
                        self.assertEqual((code, result['status'], result['zenodo_cooldown_until']),
                                         (0, 'needs_attention', until))
                        self.assertEqual(self.rate_state()['not_before'], until)
                        with patch.object(w, 'now', return_value=until):
                            self.assertFalse(s.ZenodoRun(self.gh, self.zenodo).plan['stop'])
                        continue
                    # Start with a GET so a successful POST cannot reset this streak.
                    w.operate('reserve', note, 1, self.gh, fake)
                    fake.calls.clear()
                error = HTTPError('https://example.invalid/private', case['status'], 'private',
                                  case['headers'], io.BytesIO())
                def send(_, opener, req, **options):
                    method = req.get_method()
                    if method == 'GET' and not getattr(error, 'sent', False):
                        error.sent = True
                        raise error
                    data = req.data
                    if req.get_header('Content-type') == 'application/json':
                        data = json.loads(data)
                    return io.BytesIO(w.encode(fake.request(method, req.full_url, data)))
                with (patch.object(w, 'now', return_value=case['now']),
                      patch.object(w, 'time', wraps=w.time),
                      patch.object(w.time, 'sleep') as sleep,
                      patch.object(w.recording, 'open', side_effect=send)):
                    code, result, lines = self.ci()
                self.assertEqual(code, int(expected['state'] == 'unresolved'))
                self.assertEqual(len(result['failed']), expected['failed'])
                self.assertEqual(len(result['needs_attention']), expected['needs_attention'])
                self.assertEqual(result.get('zenodo_cooldown_until'), expected.get('zenodo_cooldown_until'))
                self.assertEqual([r['zenodo_class'] for r in result['zenodo_diagnostics']], expected['zenodo_classes'])
                self.assertEqual(result['zenodo_diagnostics'], self.rate_state()['diagnostics'])
                self.assertIn('method=GET endpoint=deposition-read', lines[0])
                if case['status'] == 503:
                    sleep.assert_called_once_with(2)
                    self.assertEqual(result['processed'], 1)
                else:
                    sleep.assert_not_called()
                    self.assertEqual(len(fake.calls), 0 if 'state' in case else 1)
                    self.assertEqual(self.rate_state()['not_before'], expected['zenodo_cooldown_until'])
                    self.assertEqual(self.rate_state()['consecutive_429'],
                                     case.get('state', {}).get('consecutive_429', 0) + 1)

    def test_429_stops_all_notes_and_blocks_scheduled_and_manual_recovery(self):
        self.catalog = catalog('alpha', 'beta', 'gamma')
        for name in ('alpha', 'beta', 'gamma'):
            self.enqueue(name)
        self.zenodo = w.Zenodo('synthetic-token')
        stamp = datetime(2026, 12, 18, tzinfo=timezone.utc)
        self.enterContext(patch.object(w, 'now', side_effect=lambda: stamp.isoformat()))
        error = HTTPError('https://example.invalid/private/456', 429, 'private', {
            'retry-after': '1800', 'X-RateLimit-Limit': '133', 'X-RateLimit-Remaining': '0',
            'X-RateLimit-Reset': '1797552060', 'X-Private': 'synthetic-token'}, io.BytesIO())
        with (patch.object(w, 'time', wraps=w.time),
              patch.object(w.recording, 'open', side_effect=error) as opened,
              patch.object(w.time, 'sleep') as pause):
            code, first, public = self.ci()
            self.assertEqual((code, first['processed'], first['remaining']), (1, 0, 2))
            self.assertEqual(len(first['failed']), 1)
            self.assertEqual(public[0], 'notes zenodo_class=429 method=POST endpoint=deposition-create '
                             'retry_after=1800 limit=133 remaining=0 reset=1797552060 '
                             'zenodo_cooldown_until=2026-12-18T00:30:00Z responses=1')
            self.assertEqual(sum('zenodo_class=' in line for line in public), 1)
            self.assertEqual(first['zenodo_diagnostics'], self.rate_state()['diagnostics'])
            self.assertEqual(self.rate_state()['consecutive_429'], 1)
            for secret in ('synthetic-token', 'example.invalid', '456', 'private', 'alpha'):
                self.assertNotIn(secret, '\n'.join(public) + json.dumps(self.rate_state()))
            self.assertIsNone(self.state('beta'))
            self.assertIsNone(self.state('gamma'))
            before = copy.deepcopy((self.gh.bodies, self.gh.releases))
            stamp += timedelta(seconds=1799)
            for dispatch in [None, {'note_action': 'publish', 'note_id': 'beta', 'note_revision': '1'}]:
                code, result, lines = self.ci(dispatch, RETRY_FAILED='true', ZENODO_PROBE='true')
                self.assertEqual((code, result['status'], result['failed']), (0, 'needs_attention', []))
                self.assertEqual(result['needs_attention'], first['needs_attention'])
                self.assertEqual(lines[0], 'notes zenodo_cooldown_until=2026-12-18T00:30:00Z')
                self.assertEqual(before, (self.gh.bodies, self.gh.releases))
            opened.assert_called_once()
            pause.assert_not_called()

    def test_probe_is_a_single_get_even_on_transient_failure_then_success_clears_wait(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo = w.Zenodo('synthetic-token')
        dispatch = {'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1', 'zenodo_probe': 'true'}
        def http(status):
            return HTTPError('https://example.invalid/private', status, 'private', {}, io.BytesIO())
        with (patch.object(w, 'time', wraps=w.time),
              patch.object(w.recording, 'open', side_effect=[http(429), http(503), http(429),
                                                            io.BytesIO(b'[]')]) as opened,
              patch.object(w.time, 'sleep') as sleep):
            for count, streak in enumerate([1, 1, 2, 0], 1):
                code, receipt, lines = self.ci(dispatch, OUTREACH_NOTE_REQUEST='not parsed')
                self.assertEqual(opened.call_count, count)
                self.assertEqual(opened.call_args.args[2].get_method(), 'GET')
                self.assertIsNone(self.state())
                self.assertEqual(self.rate_state()['consecutive_429'], streak)
                self.assertIn('zenodo_probe=', lines[0])
            self.assertEqual((code, receipt['zenodo_probe']), (0, 'success'))
            self.assertNotIn('zenodo_cooldown_until', receipt)
            self.assertEqual(lines, ['notes zenodo_probe=success'])
            self.assertIsNone(self.rate_state()['not_before'])
            sleep.assert_not_called()

    def test_backoff_survives_expiry_and_resets_on_first_success_even_before_a_later_429(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.enqueue('beta')
        stamp = datetime(2026, 12, 18, tzinfo=timezone.utc)
        self.enterContext(patch.object(w, 'now', side_effect=lambda: stamp.isoformat()))
        dispatch = {'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1', 'zenodo_probe': 'true'}
        with patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('GET', 429)) as limited:
            for attempt, minutes in enumerate([15, 30, 60, 120, 240, 360, 360], 1):
                self.ci(dispatch)
                self.assertEqual(limited.call_count, attempt)
                stamp += timedelta(minutes=minutes)
                state = self.rate_state()
                self.assertEqual(state['consecutive_429'], attempt)
                self.assertEqual(state['not_before'], stamp.strftime('%Y-%m-%dT%H:%M:%SZ'))
                stamp -= timedelta(microseconds=1)
                self.assertEqual(self.ci()[1]['status'], 'needs_attention')
                self.assertEqual(limited.call_count, attempt)
                stamp += timedelta(microseconds=1)
        send = self.zenodo.request
        def first_read_limited(method, path, *args):
            if method == 'GET':
                raise w.ZenodoHTTPError(method, 429)
            return send(method, path, *args)
        with patch.object(self.zenodo, 'request', side_effect=first_read_limited) as calls:
            self.assertEqual(self.ci()[0], 1)
            self.assertEqual([call.args[0] for call in calls.call_args_list], ['POST', 'GET'])
        state = self.rate_state()
        self.assertEqual(state['consecutive_429'], 1)
        self.assertEqual(state['not_before'], (stamp + timedelta(minutes=15)).strftime('%Y-%m-%dT%H:%M:%SZ'))
        self.assertIsNone(self.state('beta'))

    def test_recovered_503_and_injected_headers_are_sanitized_before_persistence(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo = w.Zenodo('synthetic-token')
        errors = [HTTPError('https://example.invalid/secret', 503, 'private', {
            'Retry-After': '2\n::notice::secret', 'X-RateLimit-Limit': 'private',
            'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': 'https://example.invalid/secret',
            'Authorization': 'Bearer synthetic-token'}, io.BytesIO()) for _ in range(2)]
        run = s.ZenodoRun(self.gh, self.zenodo)
        lines = []
        from managed.run_log import OUTPUT
        token = OUTPUT.set(lines.append)
        self.addCleanup(OUTPUT.reset, token)
        with (patch.object(w, 'time', wraps=w.time), patch.object(w.time, 'sleep'),
              patch.object(w.recording, 'open', side_effect=[*errors, io.BytesIO(b'[]')])):
            self.assertEqual(run.request('GET', '/deposit/depositions?q=private'), [])
        run.checkpoint()
        receipt = run.receipt({})
        self.assertEqual(lines, ['notes zenodo_class=503 method=GET endpoint=depositions-list remaining=0 responses=2'])
        self.assertEqual(self.rate_state()['diagnostics'], receipt['zenodo_diagnostics'])
        self.assertEqual(len(receipt['zenodo_diagnostics']), 2)
        for private in ('secret', '::notice::', 'private', 'example.invalid', 'synthetic-token'):
            self.assertNotIn(private, json.dumps([receipt, lines, self.rate_state()]))

    def test_429_on_discovery_canary_never_reaches_fallback_or_spends_replacement(self):
        self.publish('known')
        self.catalog = catalog('known', 'alpha', 'beta')
        self.enqueue('alpha')
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(90000)
        self.enqueue('beta')
        with patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('GET', 429)) as send:
            code, first, lines = self.ci()
            self.assertEqual((code, len(first['failed'])), (1, 1))
            self.assertIn('endpoint=deposition-read', lines[0])
            send.assert_called_once_with('GET', '/deposit/depositions/1')
            entry = self.state()['versions']['1']
            self.assertNotIn('creation_retry_attempted_at', entry)
            self.assertEqual(entry['discovery']['error_class'], 429)
            self.assertEqual(entry['discovery_attempts'], 0)
            self.assertIsNone(self.state('beta'))
            before = copy.deepcopy(self.gh.bodies)
            self.ci(RETRY_FAILED='true')
            self.assertEqual(send.call_count, 1)
            self.assertEqual(before, self.gh.bodies)

    def test_unreadable_rate_inventory_defers_only_publish_and_still_syncs_pages(self):
        state = self.publish()
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('beta')
        staged = copy.deepcopy(self.gh.releases[w.tag_for('beta')])
        receipt, responses = self.collection()
        paper = {**state['publication'], 'url': 'https://doi.org/10.1234/new-paper',
                 'venue': 'Journal', 'status': 'published'}
        for operation in [{'action': 'promote', 'publication': paper},
                          {'action': 'link-mathesis', 'revision': 1, 'receipt': receipt}]:
            s.enqueue(self.catalog, {'schema_version': 'short-note-request.v1', 'id': 'alpha', **operation}, self.gh)
        error = HTTPError('https://example.invalid/private', 502, 'private', {}, io.BytesIO())
        with (patch.object(self.gh, 'rate_assets', side_effect=error),
              patch.object(s, 'public_mathesis', side_effect=responses.__getitem__),
              patch.object(self.zenodo, 'request') as send):
            code, result, lines = self.ci()
        send.assert_not_called()
        self.assertEqual((code, result['status'], result['zenodo_checkpoint']), (0, 'needs_attention', 'unreadable'))
        self.assertEqual((result['processed'], result['failed'], result['remaining']), (2, [], 1))
        self.assertEqual(lines[0], 'notes zenodo_checkpoint=unreadable')
        self.assertNotIn('private', json.dumps([lines, result]))
        self.assertEqual(self.gh.releases[w.tag_for('beta')], staged)
        self.assertIsNone(self.state('beta'))
        self.assertEqual(self.state()['publication'], paper)
        self.assertEqual(self.state()['mathesis_publication']['pdf_sha256'], receipt['pdf_sha256'])
        self.assertTrue(all(row['status'] == 'dispatched' for row in s.queue(self.catalog, self.gh)
                            if row['id'] == 'alpha'))
        feed = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(feed['publications'][0]['url'], paper['url'])
        self.assertIn('mathesis_url', feed['notes'][0])

    def test_probe_requires_an_inventory_and_success_to_replace_corrupt_asset(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        dispatch = {'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1', 'zenodo_probe': 'true'}
        original = {'zenodo-rate-00000000000000000001.json': b'not json'}
        self.gh.releases['outreach-control'] = original.copy()
        with patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('GET', 503)) as send:
            with patch.object(self.gh, 'rate_assets', side_effect=subprocess.TimeoutExpired('private', 1)):
                _, result, lines = self.ci(dispatch)
            self.assertEqual(result['zenodo_checkpoint'], 'unreadable')
            self.assertIn('zenodo_checkpoint=unreadable', lines[0])
            self.assertNotIn('private', str(lines))
            _, result, _ = self.ci()
            self.assertEqual(result['zenodo_checkpoint'], 'unreadable')
            send.assert_not_called()
            code, result, _ = self.ci(dispatch)
            self.assertEqual((code, result['zenodo_probe']), (1, 'failed'))
            send.assert_called_once()
        self.assertEqual(self.gh.releases['outreach-control'], original)
        self.assertIsNone(self.state())

    def test_cooldown_without_deferred_publish_does_not_mark_drain_unresolved(self):
        state = self.publish()
        self.gh.releases['outreach-control'] = {'zenodo-rate-00000000000000000001.json': w.encode({
            'schema': s.ZenodoRun.schema, 'consecutive_429': 1, 'not_before': '2026-12-18T00:15:00Z'})}
        with (patch.object(w, 'now', return_value='2026-12-18T00:00:00Z'),
              patch.object(self.zenodo, 'request') as send):
            idle = s.drain(self.catalog, self.gh, self.zenodo, None)
            self.assertEqual(idle['status'], 'idle')
            self.assertNotIn('zenodo_cooldown_until', idle)
            paper = {**state['publication'], 'url': 'https://doi.org/10.1234/new-paper', 'venue': 'Journal'}
            s.enqueue(self.catalog, {'schema_version': 'short-note-request.v1', 'id': 'alpha',
                                     'action': 'promote', 'publication': paper}, self.gh)
            promoted = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
            self.assertEqual((promoted['status'], promoted['processed']), ('dispatch_accepted', 1))
            self.assertNotIn('zenodo_cooldown_until', promoted)
        send.assert_not_called()

    def test_native_rate_failure_preserves_provider_error_and_clears_retry_history(self):
        for status, failure in [(429, FileNotFoundError('private')), (503, subprocess.TimeoutExpired('private', 1))]:
            with self.subTest(status=status):
                client = w.Zenodo('synthetic-token')
                run = s.ZenodoRun(self.gh, client)
                error = w.ZenodoHTTPError('GET', status)
                client.rate_errors.extend([w.ZenodoHTTPError('GET', 503), error])
                with patch.object(client, 'request', side_effect=[error, []]) as send:
                    with (patch.object(w, 'recovery_policy', side_effect=failure),
                          self.assertRaises(w.ZenodoHTTPError) as raised):
                        run.request('GET', '/deposit/depositions')
                    self.assertIs(raised.exception, error)
                    self.assertEqual(client.rate_errors, [])
                    if status == 429:
                        with self.assertRaises(w.ZenodoHTTPError) as repeated:
                            run.request('GET', '/deposit/depositions/1')
                        self.assertIs(repeated.exception, error)
                        send.assert_called_once()
                    else:
                        self.assertEqual(run.request('GET', '/deposit/depositions/1'), [])
                        self.assertEqual(send.call_count, 2)
                self.assertEqual(run.receipt({}), {'status': 'failed', 'zenodo_checkpoint': 'failed'})
                self.assertEqual(self.gh.rate_assets(), [])

    def test_native_rate_failure_on_retry_does_not_discard_a_later_429(self):
        client = w.Zenodo('synthetic-token')
        run = s.ZenodoRun(self.gh, client)
        limited = w.ZenodoHTTPError('GET', 429)
        client.rate_errors.append(w.ZenodoHTTPError('GET', 503))
        policy = w.recovery_policy

        def observe(schema, **fields):
            if fields['response']['status'] == 503:
                raise RuntimeError('private')
            return policy(schema, **fields)

        with (patch.object(w, 'recovery_policy', side_effect=observe),
              patch.object(client, 'request', side_effect=limited),
              self.assertRaises(w.ZenodoHTTPError) as raised):
            run.request('GET', '/deposit/depositions')
        self.assertIs(raised.exception, limited)
        self.assertEqual(client.rate_errors, [])
        self.assertEqual(run.receipt({})['zenodo_checkpoint'], 'failed')
        self.assertEqual(self.rate_state()['consecutive_429'], 1)

    def test_failed_rate_checkpoint_preserves_previous_and_surfaces_uncertain_write(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        dispatch = {'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1', 'zenodo_probe': 'true'}
        with patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('GET', 429)) as send:
            self.ci(dispatch)
            original = self.rate_state()
            with patch.object(self.gh, 'save_rate', side_effect=RuntimeError('private')):
                code, result, lines = self.ci(dispatch)
            self.assertEqual((code, result['zenodo_checkpoint']), (1, 'failed'))
            self.assertEqual(result['zenodo_diagnostics'][0]['zenodo_class'], 429)
            self.assertIn('zenodo_checkpoint=failed', lines[0])
            self.assertNotIn('private', lines[0])
            self.assertEqual(self.rate_state(), original)
            with patch.object(self.gh, 'delete_asset', side_effect=RuntimeError('private')):
                code, result, _ = self.ci(dispatch)
            self.assertEqual(code, 1)
            self.assertEqual(len(self.gh.rate_assets()), 2)
            deadline = result['zenodo_cooldown_until']
            self.assertNotEqual(deadline, original['not_before'])
            self.assertEqual(self.ci()[1]['zenodo_cooldown_until'], deadline)
            self.assertEqual(send.call_count, 3)
            newest = max(self.gh.rate_assets())
            self.gh.releases['outreach-control'][newest] = b'{}'
            code, result, lines = self.ci()
            self.assertEqual((code, result['status'], result['zenodo_checkpoint']), (0, 'needs_attention', 'unreadable'))
            self.assertEqual(lines[0], 'notes zenodo_checkpoint=unreadable')
            self.assertEqual(send.call_count, 3)
            self.assertEqual(self.gh.releases['outreach-control'][newest], b'{}')
        with patch.object(self.zenodo, 'request', return_value=[]) as send:
            code, result, lines = self.ci(dispatch)
            send.assert_called_once_with('GET', '/deposit/depositions?size=1&page=1')
            self.assertEqual((code, result['zenodo_probe']), (0, 'success'))
            self.assertEqual(lines, ['notes zenodo_probe=success'])
            self.assertGreater(max(self.gh.rate_assets()), newest)
            self.assertEqual(self.rate_state()['consecutive_429'], 0)

    def test_status_reserve_and_doctor_respect_account_wait_without_spending_an_attempt(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        with patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('POST', 429)) as send:
            _, initial, _ = self.ci()
            until = initial['zenodo_cooldown_until']
            before = copy.deepcopy(self.gh.bodies)
            for action in ('status', 'reserve', 'doctor'):
                with self.subTest(action=action):
                    _, result, lines = self.ci(NOTE_ACTION=action, NOTE_ID='alpha')
                    self.assertEqual(result['zenodo_cooldown_until'], until)
                    self.assertEqual(lines, [f'notes zenodo_cooldown_until={until}'])
                    self.assertEqual(self.gh.bodies, before)
                    self.assertEqual(send.call_count, 1)
                    if action == 'doctor':
                        self.assertTrue(result['checks']['zenodo_token_configured'])
                        self.assertEqual(result['diagnostics']['zenodo']['status'], 'cooldown')

    def test_rate_report_survives_an_unavailable_note_receipt(self):
        for status in (429, 503):
            with self.subTest(status=status):
                self.gh = FakeGitHub()
                note = f'case-{status}'
                self.catalog = catalog(note)
                self.enqueue(note)
                with (patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('POST', status)),
                      patch.object(s, 'mark_delivery', side_effect=RuntimeError('private'))):
                    code, _, public = self.ci()
                self.assertEqual(code, 1)
                self.assertEqual(len(public), 1)
                self.assertIn(f'zenodo_class={status} method=POST endpoint=deposition-create', public[0])
                self.assertNotIn('private', public[0])
                self.assertEqual(self.rate_state()['consecutive_429'], int(status == 429))
                self.assertEqual(self.rate_state()['diagnostics'][0]['zenodo_class'], status)

    def test_rate_transport_paginates_and_never_edits_the_ledger_or_feed_cache(self):
        from managed.control import TAG
        gh = w.GitHub('synthetic/example')
        with patch('managed.control.Releases') as store:
            remote = store.return_value
            remote.release.return_value = {'id': 42, 'assets': []}
            remote.run.return_value = b'zenodo-rate-00000000000000000003.json\n'
            with patch.object(gh, 'download') as download:
                state = self.root / 'state.json'
                state.write_bytes(w.encode({'schema': s.ZenodoRun.schema, 'consecutive_429': 0,
                                            'not_before': None}))
                download.return_value = state
                run = s.ZenodoRun(gh, self.zenodo)
            self.assertIn('--paginate', remote.run.call_args.args)
            self.assertEqual(download.call_args.args[:2], (TAG, 'zenodo-rate-00000000000000000003.json'))
            with (patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('GET', 429)),
                  patch.object(gh, 'delete_asset') as delete, self.assertRaises(w.ZenodoHTTPError)):
                run.request('GET', '/deposit/depositions/42')
            remote.require_private.assert_called_once()
            remote.upload_retained.assert_called_once()
            self.assertEqual(remote.upload_retained.call_args.args[0].name, 'zenodo-rate-00000000000000000004.json')
            delete.assert_called_once_with(TAG, 'zenodo-rate-00000000000000000003.json')
            remote.pointer.assert_not_called()

    def test_null_remote_title_records_failure_and_scheduled_drain_does_not_reupload(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        original = self.zenodo.request
        def null_title(method, path, data=None):
            result = original(method, path, data)
            if method == 'GET':
                result['metadata']['title'] = None
            return result
        self.zenodo.request = null_title
        code, first, _ = self.ci()
        self.assertEqual(code, 1)
        self.assertIn('metadata differs', first['failed'][0]['error'])
        retained = copy.deepcopy(self.state())
        self.assertEqual(retained['versions']['1']['phase'], 'uploading')
        calls = list(self.zenodo.calls)
        self.assertEqual(sum(method == 'PUT' and path.startswith('/files/') for method, path in calls), 2)
        code, later, public = self.ci()
        self.assertEqual((code, later['processed'], len(later['needs_attention'])), (0, 0, 1))
        self.assertEqual(self.zenodo.calls, calls)
        self.assertEqual(self.state(), retained)
        self.assertEqual(public[1:], ['::warning::notes needs_attention=1'])

    def test_no_attention_emits_counts_without_warning(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        code, result, public = self.ci()
        self.assertEqual((code, result['needs_attention']), (0, []))
        self.assertEqual(public, ['notes processed=1 failed=0 remaining=0 needs_attention=0'])

    def test_ci_recovers_one_request_preserving_collection_package_and_history(self):
        self.catalog = catalog('alpha', 'beta')
        queued = self.enqueue('alpha')
        collection, responses = self.collection()
        with patch.object(s, 'public_mathesis', side_effect=responses.__getitem__):
            s.record_mathesis(self.catalog, 'alpha', collection, self.gh, revision=1)
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        before = copy.deepcopy(self.state())
        assets = copy.deepcopy(self.gh.releases[w.tag_for('alpha')])
        self.enqueue('beta')
        with patch.object(s, 'record_mathesis', side_effect=AssertionError('collected manuscript redelivered')):
            code, result, _ = self.ci(dispatch={'note_action': 'publish', 'note_id': 'alpha',
                                              'note_revision': '1', 'recover_record': '1'},
                                     OUTREACH_NOTE_REQUEST='must never be parsed')
        self.assertEqual(code, 0)
        self.assertEqual((result['processed'], result['remaining'], result['needs_attention']), (1, 1, []))
        after = self.state()
        self.assertEqual(after['versions']['1']['package_id'], before['versions']['1']['package_id'])
        self.assertEqual(after['mathesis_publication'], before['mathesis_publication'])
        self.assertEqual(after['deliveries'][queued['request']], before['deliveries'][queued['request']])
        for name, raw in assets.items():
            self.assertEqual(self.gh.releases[w.tag_for('alpha')][name], raw)
        self.assertEqual(len(self.zenodo.records), 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertEqual(s.queue(self.catalog, self.gh)[0]['status'], 'recovered')
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci(NOTE_ACTION='publish', NOTE_ID='alpha', NOTE_REVISION='1', RECOVER_RECORD='1')[0], 0)
        self.assertEqual(calls, self.zenodo.calls)

    def test_ci_retry_without_recovered_id_discovers_and_publishes_one_draft(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        code, result, _ = self.ci(dispatch={'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1'},
                                  OUTREACH_NOTE_REQUEST='must never be parsed', RECOVER_RECORD='99')
        self.assertEqual((code, result['processed'], result['needs_attention']), (0, 1, []))
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def age_creation(self, seconds):
        from datetime import datetime, timedelta, timezone
        state = self.state()
        state['versions']['1']['requested_at'] = (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
        self.gh.save_state(w.tag_for('alpha'), state)

    def age_creation_for_revision(self, revision, seconds):
        from datetime import datetime, timedelta, timezone
        state = self.state()
        state['versions'][str(revision)]['requested_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
        self.gh.save_state(w.tag_for('alpha'), state)

    def test_queue_grace_starts_at_later_creation_attempt(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(7200)
        state = self.state()
        state['versions']['1']['creation_retry_attempted_at'] = w.now()
        self.gh.save_state(w.tag_for('alpha'), state)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)

    def test_manual_and_retry_failed_empty_discovery_respect_creation_grace(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        # The remote create committed but has not reached the index.
        original = self.zenodo.request
        def unindexed(method, path, data=None):
            if method == 'GET' and '?' in path:
                self.zenodo.calls.append((method, path))
                return []
            return original(method, path, data)
        self.zenodo.request = unindexed
        for dispatch, environment in (({'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1'}, {}),
                                      (None, {'RETRY_FAILED': 'true'})):
            with self.subTest(dispatch=dispatch):
                code, result, _ = self.ci(dispatch=dispatch, **environment)
                self.assertEqual(code, 1)
                self.assertEqual(len(result['needs_attention']), 1)
                self.assertNotIn('record_id', self.state()['versions']['1'])
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertFalse(self.zenodo.records[1]['submitted'])

    def test_invalid_environment_threshold_reports_attention_without_effects(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        for value in ('0', '1799', '1800.5', 'invalid', 'true', ''):
            with self.subTest(value=value):
                code, result, public = self.ci(SHORT_NOTE_CREATION_RECOVERY_SECONDS=value)
                self.assertEqual(code, 0)
                self.assertEqual((result['processed'], result['failed']), (0, []))
                self.assertEqual(self.zenodo.calls, [])
                self.assertEqual(result['needs_attention'], [{'status': 'needs_attention'}])
                self.assertEqual(public[-1], '::warning::notes needs_attention=1')
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_invalid_discovery_page_environment_reports_attention_without_effects(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        for value in ('0', '-1', '1.5', 'invalid', 'true', ''):
            with self.subTest(value=value):
                code, result, public = self.ci(SHORT_NOTE_DISCOVERY_MAX_PAGES=value)
                self.assertEqual(code, 0)
                self.assertEqual((result['processed'], result['failed']), (0, []))
                self.assertEqual(self.zenodo.calls, [])
                self.assertEqual(result['needs_attention'], [{'status': 'needs_attention'}])
                self.assertEqual(public[-1], '::warning::notes needs_attention=1')
                self.assertEqual(public, ['notes processed=0 failed=0 remaining=1 needs_attention=1',
                                          '::warning::notes needs_attention=1'])

    def test_discovery_page_environment_reaches_scheduled_and_manual_discovery(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        original = self.zenodo.request
        def full(method, path, data=None):
            query = parse_qs(urlsplit(path).query)
            if query:
                self.zenodo.calls.append((method, path))
                return [{'id': int(query['page'][0]), 'metadata': {}, 'submitted': False}]
            return original(method, path, data)
        self.zenodo.request = full
        for dispatch in (None, {'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1'}):
            with self.subTest(dispatch=dispatch):
                self.zenodo.calls.clear()
                code, result, public = self.ci(dispatch=dispatch, SHORT_NOTE_DISCOVERY_MAX_PAGES='3')
                entry = self.state()['versions']['1']
                self.assertEqual((code, result['processed']), (1, 0))
                self.assertEqual(entry['discovery']['reason'], 'page_cap')
                self.assertEqual(entry['discovery']['pages'], 3)
                self.assertEqual(len(self.zenodo.calls), 3)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
                self.assertNotIn('discovery_empty_at', entry)

    def test_scheduled_drain_recovers_stale_creation_without_retry_failed(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        code, result, public = self.ci()
        self.assertEqual((code, result['processed'], result['needs_attention']), (0, 1, []))
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertEqual(public, ['notes processed=1 failed=0 remaining=0 needs_attention=0'])

    def test_scheduled_upload_reuses_the_original_handle_after_capped_backoff(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        failures = [w.ZenodoHTTPError('PUT', 429), w.ZenodoHTTPError('PUT', 504),
                    TimeoutError('private'), ConnectionResetError('private')]
        stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

        with (patch.object(s, 'datetime', wraps=datetime) as clock,
              patch.object(w, 'now', side_effect=lambda: stamp.isoformat())):
            for attempt, label in enumerate([429, 504, 'timeout', 'reset'], start=1):
                self.zenodo.fail_upload = failures.pop(0)
                clock.now.return_value = stamp
                code, result, public = self.ci()
                self.assertEqual((code, result['processed']), (1, 0))
                if label == 429:
                    self.assertEqual(public[0], 'notes zenodo_class=429 method=PUT endpoint=files-upload '
                                     'zenodo_cooldown_until=2026-01-01T00:15:00Z responses=1')
                else:
                    self.assertIn(f'notes zenodo_class={label}', public)
                self.assertIn('notes processed=0 failed=1 remaining=0 needs_attention=1', public)
                self.assertEqual(public[-1], '::warning::notes needs_attention=1')
                receipt = self.state()
                entry = receipt['versions']['1']
                self.assertEqual((entry['record_id'], entry['phase']), (1, 'uploading'))
                delivery, = receipt['deliveries'].values()
                self.assertEqual(delivery['zenodo_request'], 'bucket-file')
                self.assertEqual(result['failed'][0]['zenodo_request'], 'bucket-file')
                self.assertFalse(any('zenodo_request' in line for line in public))
                self.assertEqual(delivery['zenodo_record_id'], entry['record_id'])
                self.assertEqual(delivery['zenodo_transient_failures'], attempt)
                calls = list(self.zenodo.calls)
                stamp += timedelta(hours=2 ** (attempt - 1))
                clock.now.return_value = stamp - timedelta(microseconds=1)
                self.assertEqual(self.ci()[1]['processed'], 0)
                self.assertEqual(self.zenodo.calls, calls)
            clock.now.return_value = stamp
            code, result, _ = self.ci()
        self.assertEqual((code, result['processed'], result['needs_attention']), (0, 1, []))
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/publish')), 1)
        self.assertFalse(any('?' in path for _, path in self.zenodo.calls))

    def test_scheduled_legacy_upload_only_accepts_the_original_transient_error_format(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_metadata = ConnectionResetError()
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(7200)
        state = self.state()
        delivery, = state['deliveries'].values()
        for key in list(delivery):
            if key.startswith('zenodo_'):
                del delivery[key]
        delivery['updated_at'] = state['versions']['1']['requested_at']
        before = list(self.zenodo.calls)
        for code in [403, 422, 504]:
            delivery['error'] = f'Zenodo PUT returned HTTP {code}; retained the receipt for recovery'
            self.gh.save_state(w.tag_for('alpha'), state)
            if code == 504:
                self.catalog['notes'][0]['paused'] = True
            self.assertEqual(self.ci()[1]['processed'], 0)
            self.assertEqual(self.zenodo.calls, before)
        self.catalog['notes'][0]['paused'] = False
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_queued_sibling_cannot_bypass_a_failed_upload_clock(self):
        self.catalog = catalog('alpha')
        original = self.enqueue()['request']
        self.zenodo.fail_metadata = ConnectionResetError()
        self.assertEqual(self.ci()[0], 1)
        s.enqueue(self.catalog, {**request('alpha', 1), 'recover_record': 1}, self.gh)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        self.age_creation(7200)
        state = self.state()
        state['deliveries'][original]['updated_at'] = state['versions']['1']['requested_at']
        self.gh.save_state(w.tag_for('alpha'), state)
        queue = s.queue(self.catalog, self.gh, recovery_seconds=3600)
        self.assertEqual([row['request'] for row in queue if row['eligible']], [original])
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_scheduled_upload_refuses_a_changed_record_or_unknown_submission_state(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_metadata = ConnectionResetError()
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(7200)
        state = self.state()
        delivery, = state['deliveries'].values()
        delivery['updated_at'] = state['versions']['1']['requested_at']
        for field, value in [('id', 2), ('submitted', None)]:
            with self.subTest(field=field):
                self.gh.save_state(w.tag_for('alpha'), state)
                self.zenodo.calls.clear()
                with patch.dict(self.zenodo.records[1], {field: value}):
                    self.assertEqual(self.ci()[0], 1)
                self.assertEqual(self.zenodo.calls, [('GET', '/deposit/depositions/1')])
                self.assertEqual(self.state()['versions']['1']['record_id'], 1)
                self.assertEqual(self.ci()[1]['processed'], 0)
                self.assertEqual(len(self.zenodo.calls), 1)

    def test_scheduled_discovery_outlives_six_network_failures_then_adopts(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        original = self.zenodo.request
        failures = [429, 500, 504, 599, 'timeout', 'reset', 'timeout']

        def lost(method, path, data=None):
            result = original(method, path, data)
            if method == 'POST' and path == '/deposit/depositions':
                raise w.ZenodoHTTPError(method, 429)
            if method == 'GET' and '?' in path and failures:
                failure = failures.pop(0)
                if failure == 'timeout':
                    raise TimeoutError('https://example.invalid/private')
                if failure == 'reset':
                    raise ConnectionResetError('private')
                raise w.ZenodoHTTPError(method, failure)
            return result

        self.zenodo.request = lost
        stamp = datetime.now(timezone.utc)
        self.enterContext(patch.object(w, 'now', side_effect=lambda: stamp.isoformat()))
        self.assertEqual(self.ci()[0], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'creating')
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.age_creation(90000)
        stamp += timedelta(hours=1)
        for attempt, label in enumerate(list(failures), start=1):
            code, result, public = self.ci()
            self.assertEqual((code, result['processed']), (1, 0))
            self.assertEqual(result['failed'][0]['zenodo_request'], 'read')
            if label == 429:
                self.assertTrue(public[0].startswith('notes zenodo_class=429 method=GET endpoint=depositions-list '))
                stamp += timedelta(hours=1)
            else:
                self.assertIn(f'notes zenodo_class={label}', public)
            self.assertIn('notes processed=0 failed=1 remaining=0 needs_attention=1', public)
            self.assertEqual(public[-1], '::warning::notes needs_attention=1')
            entry = self.state()['versions']['1']
            self.assertEqual(entry['discovery_transient_failures'], attempt)
            self.assertEqual(entry['discovery_attempts'], 0)
            self.assertEqual(entry['discovery']['reason'], 'read_error')
            self.assertNotIn('discovery_empty_at', entry)
            self.assertNotIn('private', json.dumps(entry))
            before = list(self.zenodo.calls)
            self.age_discovery(min(3600 * 2 ** (attempt - 1), 86400) - 60)
            self.assertEqual(self.ci()[1]['processed'], 0)
            self.assertEqual(self.zenodo.calls, before)
            self.age_discovery()
        code, result, _ = self.ci()
        self.assertEqual((code, result['processed'], result['needs_attention']), (0, 1, []))
        self.assertNotIn('discovery_transient_failures', self.state()['versions']['1'])
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def age_discovery(self, seconds=90000):
        from datetime import datetime, timedelta, timezone
        state = self.state()
        state['versions']['1']['discovery_attempted_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
        self.gh.save_state(w.tag_for('alpha'), state)

    def age_discovery_for_revision(self, revision, seconds=90000):
        from datetime import datetime, timedelta, timezone
        state = self.state()
        state['versions'][str(revision)]['discovery_attempted_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
        self.gh.save_state(w.tag_for('alpha'), state)

    def test_incomplete_discovery_is_pending_and_next_due_drain_adopts(self):
        for reason in ('page_cap', 'duplicate_conflict', 'read_error', 'malformed'):
            with self.subTest(reason=reason):
                self.gh, self.pages, self.zenodo = FakeGitHub(), FakeGitHub(), FakeZenodo()
                self.catalog = catalog('alpha')
                # Reuse the staged synthetic package between subtests.
                folder = self.root / 'alpha-1' / 'prepared'
                if folder.exists():
                    w.stage(folder, self.gh)
                    s.enqueue(self.catalog, request('alpha', 1), self.gh)
                else:
                    self.enqueue()
                self.zenodo.fail_after = ('POST', '/deposit/depositions')
                self.assertEqual(self.ci()[0], 1)
                self.age_creation(3601)
                original = self.zenodo.request
                def incomplete(method, path, data=None):
                    if method == 'GET' and '?' in path:
                        if reason == 'read_error':
                            raise TimeoutError('Synthetic private read failure')
                        if reason == 'malformed':
                            return [{'id': 1, 'metadata': {}, 'submitted': None}]
                        if reason == 'duplicate_conflict':
                            row = self.zenodo.records[1]
                            return [row, {**row, 'state': 'changed'}]
                    return original(method, path, data)
                self.zenodo.request = incomplete
                with patch.object(w, 'MAX_DISCOVERY_PAGES', 1):
                    code, result, public = self.ci()
                self.assertEqual((code, result['processed']), (1, 0))
                entry = self.state()['versions']['1']
                self.assertEqual(entry['discovery']['reason'], reason)
                self.assertTrue(entry['discovery_pending'])
                self.assertNotIn('discovery_empty_at', entry)
                self.assertEqual(public, ['notes processed=0 failed=1 remaining=0 needs_attention=1',
                                          *(['notes zenodo_class=timeout'] if reason == 'read_error' else []),
                                          '::warning::notes needs_attention=1'])
                # Neither a scheduled wake nor an early queued receipt bypasses backoff.
                self.zenodo.request = original
                calls = list(self.zenodo.calls)
                self.assertEqual(self.ci()[1]['processed'], 0)
                self.assertEqual(self.zenodo.calls, calls)
                self.age_discovery()
                self.assertEqual(self.ci()[1]['processed'], 1)
                self.assertEqual(self.state()['versions']['1']['phase'], 'published')
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_legacy_attention_without_reason_is_revisited_on_next_drain(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        state = self.state()
        state['versions']['1'].update(phase='needs_attention', discovery={
            'draft_candidates': 0, 'published_candidates': 0, 'pages': 1})
        self.gh.save_state(w.tag_for('alpha'), state)
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_identity_and_verification_attention_remains_terminal(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        for reason in ('ambiguous', 'prior_lookup', 'identity_mismatch', 'verification', 'running', None):
            with self.subTest(reason=reason):
                state = self.state()
                state['versions']['1'].update(phase='needs_attention', discovery={
                    'draft_candidates': 1, 'published_candidates': 0, 'pages': 2, 'reason': reason})
                self.gh.save_state(w.tag_for('alpha'), state)
                calls = list(self.zenodo.calls)
                self.assertEqual(self.ci()[1]['processed'], 0)
                self.assertEqual(self.zenodo.calls, calls)

    def test_discovery_backoff_age_and_attempt_bound(self):
        from datetime import datetime, timedelta, timezone
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2026, 2, 1, tzinfo=timezone.utc)
        current = Clock.now()
        entry = {'phase': 'needs_attention', 'requested_at': (current - timedelta(days=2)).isoformat(),
                 'discovery': {'reason': 'read_error'}, 'discovery_pending': True}
        with patch.object(s, 'datetime', Clock):
            for attempt, delay in ((1, 3600), (2, 7200), (3, 14400), (4, 28800), (5, 57600)):
                entry['discovery_attempts'] = attempt
                for elapsed, due in ((delay - 1, False), (delay, True)):
                    entry['discovery_attempted_at'] = (current - timedelta(seconds=elapsed)).isoformat()
                    self.assertEqual(s.stale_creation(entry, 3600), due)
            entry['discovery_attempts'] = w.MAX_DISCOVERY_ATTEMPTS
            entry['discovery_attempted_at'] = (current - timedelta(days=2)).isoformat()
            self.assertFalse(s.stale_creation(entry, 3600))
            entry['discovery_attempts'] = 1
            entry['requested_at'] = (current - timedelta(seconds=3599)).isoformat()
            self.assertFalse(s.stale_creation(entry, 3600))

    def test_empty_inventory_clock_resumes_after_exhausted_old_reads_without_duplicate_creation(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        state = self.state()
        entry = state['versions']['1']
        entry.update(phase='needs_attention', discovery_pending=True, discovery_attempts=8,
                     discovery_attempted_at=datetime.now(timezone.utc).isoformat(),
                     discovery_empty_at=datetime.now(timezone.utc).isoformat(),
                     discovery={'reason': 'too_young', 'draft_candidates': 0,
                                'published_candidates': 0, 'pages': 2})
        self.gh.save_state(w.tag_for('alpha'), state)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls, 'grace-period wakes must not query or create')
        state = self.state()
        state['versions']['1']['discovery_empty_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=3601)).isoformat()
        self.gh.save_state(w.tag_for('alpha'), state)
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.ci()
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_exhausted_legacy_duplicate_reads_resume_without_granting_creation_authority(self):
        self.check_exhausted_overlap_reads_resume('duplicate')

    def test_exhausted_duplicate_conflict_reads_resume_without_granting_creation_authority(self):
        self.check_exhausted_overlap_reads_resume('duplicate_conflict')

    def check_exhausted_overlap_reads_resume(self, reason):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(7200)
        state = self.state()
        entry = state['versions']['1']
        entry.update(phase='needs_attention', discovery_pending=True, discovery_attempts=13,
                     discovery_attempted_at=datetime.now(timezone.utc).isoformat(),
                     discovery={'reason': reason, 'draft_candidates': 0,
                                'published_candidates': 0, 'pages': 26})
        self.gh.save_state(w.tag_for('alpha'), state)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        self.age_discovery(3601)
        # The original create did complete. Re-admission must discover/adopt it,
        # even though the old budget is exhausted and there is no empty witness.
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.ci()
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_exhausted_legacy_duplicate_needs_two_new_empty_observations_before_one_retry(self):
        self.check_exhausted_overlap_needs_two_empty_observations('duplicate')

    def test_exhausted_duplicate_conflict_needs_two_new_empty_observations_before_one_retry(self):
        self.check_exhausted_overlap_needs_two_empty_observations('duplicate_conflict')

    def check_exhausted_overlap_needs_two_empty_observations(self, reason):
        self.catalog = catalog('alpha')
        self.enqueue()
        original = self.zenodo.request
        def lost_before_creation(method, path, data=None):
            if method == 'POST' and path == '/deposit/depositions':
                raise TimeoutError('Synthetic request never reached the server')
            return original(method, path, data)
        self.zenodo.request = lost_before_creation
        self.assertEqual(self.ci()[0], 1)
        self.zenodo.request = original
        self.age_creation(7200)
        state = self.state()
        state['versions']['1'].update(
            phase='needs_attention', discovery_pending=True, discovery_attempts=13,
            discovery_attempted_at=(datetime.now(timezone.utc) - timedelta(seconds=3601)).isoformat(),
            discovery={'reason': reason, 'draft_candidates': 0,
                       'published_candidates': 0, 'pages': 26})
        self.gh.save_state(w.tag_for('alpha'), state)
        self.assertEqual(self.ci()[1]['processed'], 0)
        entry = self.state()['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'empty')
        self.assertIn('discovery_empty_at', entry)
        self.assertNotIn('creation_retry_attempted_at', entry)
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        state = self.state()
        state['versions']['1']['discovery_empty_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=3601)).isoformat()
        self.gh.save_state(w.tag_for('alpha'), state)
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertIn('creation_retry_attempted_at', self.state()['versions']['1'])
        self.ci()
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_page_reducer_failure_exposes_only_the_class_and_spends_an_attempt(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        native = w.subprocess.run

        def reject_page(*args, **kwargs):
            if json.loads(kwargs['input'])['schema'] == 'outreach.deposition-page.v1':
                raise w.subprocess.CalledProcessError(1, 'https://example.invalid/private', stderr='private')
            return native(*args, **kwargs)

        with patch.object(w.subprocess, 'run', side_effect=reject_page):
            code, result, public = self.ci()
        self.assertEqual((code, result['processed']), (1, 0))
        self.assertEqual(public, ['notes processed=0 failed=1 remaining=0 needs_attention=1',
                                  'notes zenodo_class=reducer', '::warning::notes needs_attention=1'])
        entry = self.state()['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'read_error')
        self.assertEqual(entry['discovery_attempts'], 1)
        self.assertNotIn('discovery_transient_failures', entry)
        self.assertNotIn('discovery_empty_at', entry)

    def test_scheduled_discovery_stops_reads_at_attempt_bound(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        original = self.zenodo.request
        def unavailable(method, path, data=None):
            if method == 'GET' and '?' in path:
                self.zenodo.calls.append((method, path))
                return [{'id': 1, 'metadata': {}, 'submitted': None}]
            return original(method, path, data)
        self.zenodo.request = unavailable
        for attempt in range(1, w.MAX_DISCOVERY_ATTEMPTS + 1):
            self.assertEqual(self.ci()[0], 1)
            self.assertEqual(self.state()['versions']['1']['discovery_attempts'], attempt)
            self.assertEqual(self.state()['versions']['1']['discovery']['reason'], 'malformed')
            self.age_discovery()
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        self.assertTrue(self.state()['versions']['1']['discovery_pending'])
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_cancelled_discoveries_wait_one_two_and_four_hours_before_resuming(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        stamp = datetime(2026, 2, 1, tzinfo=timezone.utc)
        with (patch.object(s, 'datetime', wraps=datetime) as clock,
              patch.object(w, 'now', side_effect=lambda: stamp.isoformat())):
            clock.now.return_value = stamp
            self.assertEqual(self.ci()[0], 1)
            stamp += timedelta(hours=1)
            with patch.object(self.zenodo, 'request', side_effect=KeyboardInterrupt) as read:
                for count, hours in enumerate([1, 2, 4]):
                    clock.now.return_value = stamp
                    with self.assertRaises(KeyboardInterrupt):
                        self.ci()
                    entry = self.state()['versions']['1']
                    self.assertEqual(entry['discovery']['reason'], 'running')
                    self.assertEqual(entry['discovery_attempts'], 0)
                    self.assertEqual(entry.get('discovery_transient_failures', 0), count)
                    if count:
                        self.assertEqual(entry['discovery']['error_class'], 'timeout')
                    stamp += timedelta(hours=hours)
                    clock.now.return_value = stamp - timedelta(microseconds=1)
                    self.assertEqual(self.ci()[1]['processed'], 0)
                    self.assertEqual(read.call_count, count + 1)
            clock.now.return_value = stamp
            self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertNotIn('discovery_transient_failures', self.state()['versions']['1'])

    def test_interrupted_discovery_is_revisited_by_a_scheduled_drain(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        original = self.zenodo.request
        unindexed = {'active': True}
        interrupted = {'done': False, 'armed': False}

        def kill_once(method, path, data=None):
            if method == 'GET' and '?' in path and interrupted['armed'] and not interrupted['done']:
                interrupted['done'] = True
                raise KeyboardInterrupt()
            if method == 'GET' and '?' in path and unindexed['active']:
                return []
            return original(method, path, data)

        self.zenodo.request = kill_once
        # The first scheduled attempt records an empty inventory and becomes
        # retryable before the next attempt is interrupted.
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.age_discovery()
        state = self.state()
        state['versions']['1']['discovery_empty_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=90000)).isoformat()
        self.gh.save_state(w.tag_for('alpha'), state)
        interrupted['armed'] = True
        with self.assertRaises(KeyboardInterrupt):
            self.ci()
        entry = self.state()['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'running')
        self.assertEqual(entry['discovery']['previous_reason'], 'empty')
        self.assertTrue(entry['discovery_pending'])
        self.zenodo.request = original
        unindexed['active'] = False
        self.age_discovery()
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    @patch.object(s, 'datetime', wraps=datetime)
    def test_legacy_no_draft_prior_lookup_drains_through_two_new_observations(self, clock):
        clock.now.return_value = datetime(2026, 2, 1, 2, tzinfo=timezone.utc)
        self.catalog = catalog('alpha')
        self.publish()
        self.package('alpha', 2)
        s.enqueue(self.catalog, request('alpha', 2), self.gh)
        original = self.zenodo.request
        def no_draft_500(method, path, data=None):
            if method == 'POST' and path.endswith('/actions/newversion'):
                self.zenodo.calls.append((method, path))
                raise w.ZenodoHTTPError(method, 500)
            return original(method, path, data)
        with patch.object(self.zenodo, 'request', side_effect=no_draft_500):
            self.assertEqual(self.ci()[0], 1)
        state = self.state()
        entry = state['versions']['2']
        entry.update(phase='needs_attention', discovery_attempts=8,
                     requested_at='2026-01-01T00:00:00+00:00',
                     discovery_attempted_at='2026-02-01T00:59:59+00:00',
                     discovery={'reason': 'prior_lookup', 'draft_candidates': 0,
                                'published_candidates': 0, 'pages': 4,
                                'skipped_submitted': 1, 'skipped_identity': 1})
        self.gh.save_state(w.tag_for('alpha'), state)
        self.assertEqual(self.ci()[1]['processed'], 0)
        entry = self.state()['versions']['2']
        self.assertEqual(entry['discovery']['reason'], 'newversion_no_draft')
        self.assertEqual(entry['discovery_empty_at'], '2026-02-01T02:00:00+00:00')
        self.assertNotIn('creation_retry_attempted_at', entry)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        clock.now.return_value = datetime(2026, 2, 1, 3, tzinfo=timezone.utc)
        with patch.object(w, 'now', return_value='2026-02-01T03:00:00+00:00'):
            self.assertEqual(self.ci()[1]['processed'], 1)
        entry = self.state()['versions']['2']
        self.assertEqual(entry['phase'], 'published')
        self.assertIn('creation_retry_attempted_at', entry)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 2)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    @patch.object(s, 'datetime', wraps=datetime)
    def test_legacy_no_draft_prior_lookup_adopts_late_draft_before_retry(self, clock):
        clock.now.return_value = datetime(2026, 2, 1, 2, tzinfo=timezone.utc)
        self.catalog = catalog('alpha')
        self.publish()
        self.package('alpha', 2)
        s.enqueue(self.catalog, request('alpha', 2), self.gh)
        original = self.zenodo.request
        def no_draft_500(method, path, data=None):
            if method == 'POST' and path.endswith('/actions/newversion'):
                self.zenodo.calls.append((method, path))
                raise w.ZenodoHTTPError(method, 500)
            return original(method, path, data)
        with patch.object(self.zenodo, 'request', side_effect=no_draft_500):
            self.assertEqual(self.ci()[0], 1)
        state = self.state()
        entry = state['versions']['2']
        entry.update(phase='needs_attention', discovery_attempts=8,
                     requested_at='2026-01-01T00:00:00+00:00',
                     discovery_attempted_at='2026-02-01T00:59:59+00:00',
                     discovery={'reason': 'prior_lookup', 'draft_candidates': 0,
                                'published_candidates': 0, 'pages': 4,
                                'skipped_submitted': 1, 'skipped_identity': 1})
        self.gh.save_state(w.tag_for('alpha'), state)
        self.assertEqual(self.ci()[1]['processed'], 0)
        entry = self.state()['versions']['2']
        self.assertEqual(entry['discovery']['reason'], 'newversion_no_draft')
        self.assertEqual(entry['discovery_empty_at'], '2026-02-01T02:00:00+00:00')
        self.assertNotIn('creation_retry_attempted_at', entry)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        # Even with an exhausted legacy read budget, a late RDM draft can be
        # adopted when the empty-observation clock matures, before any retry.
        draft = self.zenodo.record(2, self.zenodo.records[1]['metadata'])
        draft['conceptrecid'] = self.zenodo.records[1]['conceptrecid']
        clock.now.return_value = datetime(2026, 2, 1, 3, tzinfo=timezone.utc)
        with patch.object(w, 'now', return_value='2026-02-01T03:00:00+00:00'):
            self.assertEqual(self.ci()[1]['processed'], 1)
        entry = self.state()['versions']['2']
        self.assertEqual(entry['phase'], 'published')
        self.assertNotIn('creation_retry_attempted_at', entry)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    def test_newversion_waiting_inventory_survives_attempt_cap_until_reconciled(self):
        self.catalog = catalog('alpha')
        self.publish()
        self.package('alpha', 2)
        s.enqueue(self.catalog, request('alpha', 2), self.gh)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        self.assertEqual(self.ci()[0], 1)
        original = self.zenodo.request

        def duplicate_listing(method, path, data=None):
            if method == 'GET' and '?' in path:
                return [self.zenodo.records[2], self.zenodo.records[2]]
            return original(method, path, data)

        self.zenodo.request = duplicate_listing
        self.age_creation_for_revision(2, 3601)
        for attempt in range(w.MAX_DISCOVERY_ATTEMPTS):
            self.assertEqual(self.ci()[1]['processed'], 0)
            entry = self.state()['versions']['2']
            self.assertEqual(entry['discovery']['reason'], 'newversion_waiting_inventory')
            self.assertEqual(entry['discovery_attempts'], attempt + 1)
            self.age_discovery_for_revision(2)
        entry = self.state()['versions']['2']
        entry['discovery_attempted_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=w.MAX_DISCOVERY_BACKOFF_SECONDS - 1)).isoformat()
        self.assertFalse(s.stale_creation(entry, 3600))
        entry['discovery_attempted_at'] = (
            datetime.now(timezone.utc) - timedelta(seconds=w.MAX_DISCOVERY_BACKOFF_SECONDS)).isoformat()
        self.assertTrue(s.stale_creation(entry, 3600))
        self.assertEqual(s.queue(self.catalog, self.gh, releases={w.tag_for('alpha'): self.gh.release(w.tag_for('alpha'))},
                                 recovery_seconds=3600)[1]['eligible'], True)

        def complete_listing(method, path, data=None):
            if method == 'GET' and '?' in path:
                return []
            return original(method, path, data)

        self.zenodo.request = complete_listing
        self.age_discovery_for_revision(2)
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['2']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    def test_scheduled_recovery_threshold_is_configurable_and_skips_young_creations(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(1801)
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(calls, self.zenodo.calls)
        code, result, _ = self.ci(SHORT_NOTE_CREATION_RECOVERY_SECONDS='1800')
        self.assertEqual((code, result['processed']), (0, 1))
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')

    def test_process_death_without_delivery_failure_still_observes_scheduled_threshold(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with self.assertRaises(TimeoutError):
            w.operate('publish', 'alpha', 1, self.gh, self.zenodo)
        self.assertNotIn('deliveries', self.state())
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        self.age_creation(3601)
        self.assertEqual(self.ci()[1]['processed'], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'published')

    def test_scheduled_empty_discovery_retries_creation_once(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        original = self.zenodo.request
        def rejected_without_record(method, path, data=None):
            if method == 'POST' and path == '/deposit/depositions':
                raise w.ZenodoHTTPError('POST', 500)
            return original(method, path, data)
        self.zenodo.request = rejected_without_record
        self.assertEqual(self.ci()[0], 1)
        self.assertEqual(self.state()['versions']['1']['phase'], 'creating')
        self.zenodo.request = original
        self.age_creation(3601)
        code, result, _ = self.ci()
        self.assertEqual((code, result['processed']), (1, 0))
        self.assertIn('discovery_empty_at', self.state()['versions']['1'])
        self.assertNotIn('creation_retry_attempted_at', self.state()['versions']['1'])
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        state = self.state()
        state['versions']['1']['discovery_empty_at'] = state['versions']['1']['requested_at']
        self.gh.save_state(w.tag_for('alpha'), state)
        self.age_discovery()
        code, result, _ = self.ci()
        self.assertEqual((code, result['processed']), (0, 1))
        self.assertIn('creation_retry_attempted_at', self.state()['versions']['1'])
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_manual_discovery_is_scoped_and_ambiguity_emits_only_counts(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.zenodo.record(2, self.zenodo.records[1]['metadata'])
        self.enqueue('beta')
        self.zenodo.calls.clear()
        code, result, public = self.ci(dispatch={'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1'})
        self.assertEqual((code, result['processed'], result['remaining']), (1, 0, 1))
        self.assertEqual(len(result['needs_attention']), 1)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
        self.assertEqual(self.state()['versions']['1']['phase'], 'needs_attention')
        self.assertEqual(public, ['notes processed=0 failed=1 remaining=1 needs_attention=1',
                                  '::warning::notes needs_attention=1'])

    def test_paused_stale_creation_and_invalid_threshold_do_not_write(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        self.assertEqual(self.ci()[0], 1)
        self.age_creation(3601)
        self.catalog['notes'][0]['paused'] = True
        calls = list(self.zenodo.calls)
        self.assertEqual(self.ci()[1]['processed'], 0)
        self.assertEqual(self.zenodo.calls, calls)
        for value in (-1, 0, 1799, True, 0.5):
            with self.subTest(value=value), self.assertRaises(ValueError):
                s.drain(self.catalog, self.gh, self.zenodo, self.pages, recovery_seconds=value)

    def test_manual_publish_retries_only_the_selected_failed_request(self):
        self.catalog = catalog('alpha', 'beta')
        for note_id in ('alpha', 'beta'):
            queued = self.enqueue(note_id)
            s.mark_delivery(self.gh, {'id': note_id, 'request': queued['request'], 'operation': request(note_id)}, 'failed',
                            ValueError('Synthetic earlier failure'))
        before = copy.deepcopy(self.state('beta'))
        code, result, public = self.ci(dispatch={'note_action': 'publish', 'note_id': 'alpha', 'note_revision': '1'})
        self.assertEqual((code, result['processed']), (0, 1))
        self.assertEqual(result['failed'], [])
        self.assertEqual(result['needs_attention'][0]['id'], 'beta')
        self.assertEqual(self.state('beta'), before)
        self.assertEqual(len(self.zenodo.records), 1)
        self.assertEqual(self.state('alpha')['versions']['1']['phase'], 'published')
        self.assertEqual(public[1:], ['::warning::notes needs_attention=1'])

    def test_workflow_inputs_require_valid_complete_selection(self):
        valid = {'action': 'notes', 'note_action': 'publish',
                 'note_id': 'alpha', 'note_revision': '3',
                 'recover_record': '42', 'reuse_draft_from': '2'}
        self.assertEqual(s.workflow_selection(valid), {**request('alpha', 3), 'recover_record': 42, 'reuse_draft_from': 2})
        for changes in ({'note_id': ''}, {'note_id': '../alpha'},
                        {'note_revision': ''}, {'note_revision': '0'},
                        {'note_revision': 'true'}, {'recover_record': '-1'},
                        {'recover_record': '1.0'}, {'reuse_draft_from': '3'},
                        {'note_action': 'promote'}, {'note_action': 'drain'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                s.workflow_selection({**valid, **changes})
        self.assertIsNone(s.workflow_selection({**valid, 'action': 'tick'}))
        with self.assertRaises(ValueError):
            s.validate_request({**request('alpha'), 'recover_record': True})

    def test_pages_failure_is_automatically_resumable_without_another_doi(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.pages.fail_dispatch = True
        first = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertEqual(first['failed'][0]['id'], 'pages')
        self.assertEqual(s.queue(self.catalog, self.gh)[0]['status'], 'awaiting_pages')
        self.pages.fail_dispatch = False
        retried = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertEqual(retried['remaining'], 0)
        self.assertEqual(len(self.zenodo.records), 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/publish')), 1)

    def test_missing_credentials_do_not_poison_pending_requests(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        before = copy.deepcopy(self.gh.bodies)
        with self.assertRaisesRegex(ValueError, 'ZENODO_TOKEN'):
            s.drain(self.catalog, self.gh, None, self.pages)
        with self.assertRaisesRegex(ValueError, 'PAGES_TOKEN'):
            s.drain(self.catalog, self.gh, self.zenodo, None)
        self.assertEqual(before, self.gh.bodies)

    def test_pause_blocks_delivery_and_keeps_an_already_public_citation(self):
        self.publish()
        self.catalog['notes'][0]['paused'] = True
        self.assertFalse(s.queue(self.catalog, self.gh)[0]['eligible'])
        self.assertEqual(s.projection(self.catalog, self.gh)['publications'][0]['id'], 'alpha')
        with self.assertRaisesRegex(ValueError, 'paused'):
            s.enqueue(self.catalog, request('alpha', 2), self.gh)

    def test_full_replacement_removes_ended_collaborations_and_withdrawn_notes(self):
        state = self.publish()
        collaboration = {'id': 'joint-alpha', 'problem_ids': ['alpha'], 'topic': 'A definite joint project',
                         'status': 'confirmed_active', 'people': [{'name': 'A. Researcher', 'institution': 'Institute'}],
                         'evidence_url': 'https://sample.example.invalid/project'}
        self.catalog['collaborations'] = [collaboration]
        s.synchronize(self.catalog, self.gh, self.pages)
        self.catalog['notes'], self.catalog['collaborations'] = [], []
        s.synchronize(self.catalog, self.gh, self.pages)
        feed = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual((feed['publications'], feed['collaborations']), ([], []))
        self.assertEqual(self.state()['versions'], state['versions'])
        self.assertEqual(len(self.zenodo.records), 1)

    def test_public_catalog_rejects_private_fields_and_unconfirmed_relationships(self):
        c = catalog()
        for changed in ({**c, 'contact_email': 'private@sample.example.invalid'},
                        {**c, 'collaborations': [{'status': 'active_joint_collaboration'}]}):
            with self.assertRaises(ValueError):
                s.validate_catalog(changed)

    def test_changing_catalog_problem_links_cannot_publish_an_old_queued_mapping(self):
        self.catalog = catalog('alpha')
        self.enqueue()
        self.catalog['notes'][0]['problem_ids'] = ['unrelated-problem']
        result = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertTrue(result['failed'])
        self.assertEqual(self.zenodo.calls, [])

    def test_pending_problem_links_preserve_old_public_projection_and_coverage(self):
        self.publish_paper()
        before = s.projection(self.catalog, self.gh)
        results = {'results': [{'id': 'alpha'}, {'id': 'beta'}]}
        covered = s.coverage(self.catalog, self.gh, results)
        self.catalog['notes'][0]['next_problem_ids'] = ['alpha', 'beta']
        feed = s.projection(s.validate_catalog(self.catalog), self.gh)
        self.assertEqual(feed['publications'], before['publications'])
        self.assertEqual(feed['notes'], before['notes'])
        self.assertEqual(feed['notes'][0]['problem_ids'], ['alpha'])
        self.assertEqual(w.project_pages_feed(feed)['notes'][0]['problem_ids'], ['alpha'])
        self.assertEqual(s.coverage(self.catalog, self.gh, results), covered)
        self.assertEqual(covered['result_coverage']['with_registered_note'], 1)
        self.assertEqual(covered['result_coverage']['missing_registered_note'], 1)

    def test_pending_problem_links_do_not_count_as_represented_in_inventory(self):
        items = self.root / 'items'
        items.mkdir()
        value = catalog('alpha')
        value['notes'][0]['next_problem_ids'] = ['alpha', 'beta']
        result = s.inventory(items, value, [{'id': 'alpha'}, {'id': 'beta'}])
        self.assertEqual([row['represented_by'] for row in result['results']], [['alpha'], []])

    def test_latest_promotion_supersedes_an_older_failed_request(self):
        state = self.publish()
        old = {**state['publication'], 'url': 'https://doi.org/10.1234/old-paper', 'venue': 'First Journal'}
        new = {**old, 'url': 'https://doi.org/10.1234/new-paper', 'venue': 'Later Journal'}
        first = {'schema_version': 'short-note-request.v1', 'id': 'alpha', 'action': 'promote', 'publication': old}
        s.enqueue(self.catalog, first, self.gh)
        old_row = next(row for row in s.queue(self.catalog, self.gh) if row['operation']['action'] == 'promote')
        s.mark_delivery(self.gh, old_row, 'failed', 'temporary failure')
        s.enqueue(self.catalog, {**first, 'publication': new}, self.gh)
        result = s.drain(self.catalog, self.gh, self.zenodo, self.pages, retry_failed=True)
        self.assertEqual(result['failed'], [])
        self.assertEqual(self.state()['publication'], new)
        self.assertEqual(len(self.zenodo.records), 1)
        self.assertEqual(next(row['status'] for row in s.queue(self.catalog, self.gh) if row['request'] == old_row['request']), 'superseded')

    def test_revisions_keep_the_concept_and_handoff_contains_only_public_material(self):
        self.publish()
        self.enqueue('alpha', 2)
        s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        state = self.state()
        state['internal_mail_id'] = 'private-correspondence'
        self.gh.save_state(w.tag_for('alpha'), state)
        exported = s.handoff(self.catalog, self.gh)
        self.assertEqual(len(exported['notes'][0]['versions']), 2)
        self.assertNotIn('private-correspondence', json.dumps(exported))
        self.assertTrue(all(url.startswith('https://zenodo.org/records/')
                            for version in exported['notes'][0]['versions'] for url in version['files'].values()))
        self.assertEqual(state['versions']['1']['concept_doi'], state['versions']['2']['concept_doi'])

    def test_sandbox_is_excluded_from_both_feed_and_handoff(self):
        state = self.publish()
        state['zenodo_api'] = 'https://sandbox.zenodo.org/api'
        self.gh.save_state(w.tag_for('alpha'), state)
        for operation in (s.projection, s.handoff):
            with self.assertRaisesRegex(ValueError, 'Sandbox'):
                operation(self.catalog, self.gh)

    def public_index(self, state):
        public = w.project_pages_feed(s.projection(self.catalog, self.gh))
        return {'schema_version': 'publication-index.v1', 'updated_at': state['pages']['feed_updated_at'],
                'publications': [{**p, 'id': 'paper-' + p['id']} for p in public['publications']],
                'notes': public['notes']}

    def test_reservation_never_publishes_or_projects_a_draft_and_publish_reuses_it(self):
        self.catalog = catalog('alpha')
        self.package('alpha')
        state = w.operate('reserve', 'alpha', 1, self.gh, self.zenodo)
        self.assertEqual(state['versions']['1']['reserved_doi'], '10.5281/zenodo.1')
        self.assertFalse(self.zenodo.records[1]['submitted'])
        self.assertEqual(s.projection(self.catalog, self.gh)['publications'], [])
        self.assertNotIn('notes', s.projection(self.catalog, self.gh))
        self.assertEqual(s.coverage(self.catalog, self.gh)['missing_doi'], ['alpha'])
        self.assertEqual(self.pages.calls, [])
        w.operate('reserve', 'alpha', 1, self.gh, self.zenodo)
        w.operate('publish', 'alpha', 1, self.gh, self.zenodo)
        self.assertEqual(len(self.zenodo.records), 1)
        self.assertTrue(self.zenodo.records[1]['submitted'])
        self.assertEqual(s.projection(self.catalog, self.gh)['notes'][0]['doi'], 'https://doi.org/10.5281/zenodo.1')

    def test_reservation_lost_creation_response_never_creates_a_second_deposit(self):
        self.package('alpha')
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with self.assertRaises(TimeoutError):
            w.operate('reserve', 'alpha', 1, self.gh, self.zenodo)
        with self.assertRaisesRegex(RuntimeError, 'Uncertain Zenodo creation'):
            w.operate('reserve', 'alpha', 1, self.gh, self.zenodo)
        w.operate('reserve', 'alpha', 1, self.gh, self.zenodo, recover_record=1)
        self.assertEqual(len(self.zenodo.records), 1)
        self.assertFalse(self.zenodo.records[1]['submitted'])

    def mathesis_receipt(self):
        package = json.loads(self.gh.releases[w.tag_for('alpha')]['note-v1.json'])
        return {'schema': 'mathesis.manuscript-receipt.v1', 'producer': 'trureturing-outreach',
                'work_id': 'alpha', 'upstream_version': '1', 'version': 2,
                'source_sha256': package['files']['source-v1.zip'],
                'publication': {'public': True, 'version': 2, 'record': 'WP-2026-0123'}}

    def test_mathesis_public_source_links_survive_preferred_journal_citation(self):
        state = self.publish()
        s.record_mathesis(self.catalog, 'alpha', self.mathesis_receipt(), self.gh)
        journal = {**state['publication'], 'url': 'https://doi.org/10.1234/journal', 'status': 'published'}
        state = w.promote(self.state(), journal)
        self.gh.save_state(w.tag_for('alpha'), state)
        feed = s.projection(self.catalog, self.gh)
        self.assertEqual(feed['publications'][0]['url'], journal['url'])
        self.assertEqual(feed['notes'][0]['doi'], 'https://doi.org/10.5281/zenodo.1')
        self.assertIn('/papers/', feed['notes'][0]['mathesis_url'])
        self.assertEqual(s.coverage(self.catalog, self.gh)['missing_mathesis'], [])
        self.assertEqual(s.handoff(self.catalog, self.gh)['notes'][0]['versions'][0]['sha256'],
                         json.loads(self.gh.releases[w.tag_for('alpha')]['note-v1.json'])['files'])

    def test_private_wrong_version_and_wrong_source_mathesis_receipts_cannot_export(self):
        self.publish()
        for change in ({'publication': None}, {'producer': 'other'}, {'work_id': 'other'},
                       {'source_sha256': '0' * 64}, {'publication': {'public': False, 'version': 2}},
                       {'publication': {'public': True, 'version': 1}}):
            with self.assertRaises(ValueError):
                s.record_mathesis(self.catalog, 'alpha', {**self.mathesis_receipt(), **change}, self.gh)
        self.assertNotIn('mathesis_publication', self.state())

    def collection(self, version=1):
        files = self.gh.releases[w.tag_for('alpha')]
        package = json.loads(files['note-v1.json'])
        meta = package['metadata']
        endpoint = '/api/v1/collected-papers/alpha'
        receipt = {'schema': 'mathesis.pre-reviewed-receipt.v1', 'status': 'collected',
                   'work_id': 'alpha', 'version': version, 'public_path': f'/papers/alpha?version={version}',
                   'pdf_sha256': package['files']['note-v1.pdf'],
                   'source_sha256': package['files']['source-v1.zip']}
        paper = {'id': 'alpha', 'revision': str(version), 'title': meta['title'],
                 'abstract': meta['abstract'], 'authors': meta['creators'], 'license': 'CC-BY-4.0',
                 **{kind: {'url': endpoint + f'/files/{kind}?version={version}'} for kind in ('pdf', 'source')}}
        responses = {endpoint + f'?version={version}': w.encode(paper),
                     paper['pdf']['url']: files['note-v1.pdf'], paper['source']['url']: files['source-v1.zip']}
        return receipt, responses

    def test_collected_link_queue_exports_only_versioned_mathesis_reading_link(self):
        self.package(); self.catalog = catalog('alpha')
        receipt, responses = self.collection()
        endpoint = '/api/v1/collected-papers/alpha?version=1'
        paper = json.loads(responses[endpoint])
        paper['authors'][0]['name'] = 'A. Example'
        responses[endpoint] = w.encode(paper)
        request = {'schema_version': 'short-note-request.v1', 'id': 'alpha', 'action': 'link-mathesis',
                   'revision': 1, 'receipt': receipt}
        first = s.enqueue(self.catalog, request, self.gh)
        self.assertEqual(first, s.enqueue(self.catalog, request, self.gh))
        with patch.object(s, 'public_mathesis', side_effect=responses.__getitem__):
            result = s.drain(self.catalog, self.gh, None, self.pages)
        self.assertEqual(result['failed'], [])
        self.assertEqual(result['processed'], 1)
        self.assertEqual(s.queue(self.catalog, self.gh)[0]['status'], 'dispatched')
        feed = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(feed['publications'], [])
        self.assertEqual(feed['notes'][0]['mathesis_url'],
                         'https://mathesis.example.invalid/papers/alpha?version=1')
        self.assertNotIn('doi', feed['notes'][0])
        index = {**feed, 'schema_version': 'publication-index.v1'}
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages, fetch=lambda: index)['status'], 'deployed')
        self.assertEqual(self.state()['mathesis_publication']['pdf_sha256'], receipt['pdf_sha256'])
        self.assertEqual(self.zenodo.records, {})

    def test_collection_receipt_requires_both_files_and_public_bibliography(self):
        self.package(); self.catalog = catalog('alpha')
        receipt, responses = self.collection()
        for changes in [{'status': 'pending'}, {'work_id': 'other'}, {'version': True},
                        {'public_path': '/papers/other?version=1'}, {'source_sha256': '0' * 64},
                        {'pdf_sha256': '0' * 64}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                s.record_mathesis(self.catalog, 'alpha', {**receipt, **changes}, self.gh,
                                  fetch=responses.__getitem__)
        endpoint = '/api/v1/collected-papers/alpha?version=1'
        for changes in [{'title': 'Other work'}, {'revision': '2'}, {'authors': [{'name': 'Other author'}]}]:
            changed = {**responses, endpoint: w.encode({**json.loads(responses[endpoint]), **changes})}
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                s.record_mathesis(self.catalog, 'alpha', receipt, self.gh, fetch=changed.__getitem__)
        corrupted = {**responses, '/api/v1/collected-papers/alpha/files/pdf?version=1': b'%PDF-wrong'}
        with self.assertRaisesRegex(ValueError, 'public files'):
            s.record_mathesis(self.catalog, 'alpha', receipt, self.gh, fetch=corrupted.__getitem__)
        self.assertIsNone(self.state())

    def test_collection_versions_do_not_rename_or_downgrade_the_outreach_revision(self):
        self.package(); self.catalog = catalog('alpha')
        receipt, responses = self.collection(3)
        s.record_mathesis(self.catalog, 'alpha', receipt, self.gh, revision=1, fetch=responses.__getitem__)
        public = s.projection(self.catalog, self.gh)['notes'][0]
        self.assertEqual(public['revision'], 1)
        self.assertTrue(public['mathesis_url'].endswith('/papers/alpha?version=3'))
        stale, responses = self.collection(2)
        with self.assertRaisesRegex(ValueError, 'newer Mathesis collection'):
            s.record_mathesis(self.catalog, 'alpha', stale, self.gh, revision=1, fetch=responses.__getitem__)
        self.assertEqual(self.state()['mathesis_publication']['mathesis_version'], 3)

    def test_collection_link_cannot_record_hashes_from_another_staged_revision(self):
        self.package(); self.catalog = catalog('alpha')
        receipt, responses = self.collection(2)
        files = self.gh.releases[w.tag_for('alpha')]
        original = json.loads(files['note-v1.json'])
        for kind, filename, message in [('source', 'source-v2.zip', 'staged note source'),
                                        ('pdf', 'note-v2.pdf', 'staged note PDF')]:
            with self.subTest(kind=kind):
                package = copy.deepcopy(original)
                package['metadata']['revision'] = 2
                package['files'] = {name.replace('v1.', 'v2.'): digest
                                    for name, digest in original['files'].items()}
                package['files'][filename] = hashlib.sha256(b'another reviewed revision').hexdigest()
                files['note-v2.json'] = w.encode(package)
                with patch.object(s, 'public_mathesis', side_effect=AssertionError('hash check must precede public reads')):
                    with self.assertRaisesRegex(ValueError, message):
                        s.record_mathesis(self.catalog, 'alpha', receipt, self.gh, revision=2)
                self.assertIsNone(self.state())

    def test_collected_reading_urls_require_matching_work_and_exact_version(self):
        self.package(); self.catalog = catalog('alpha')
        receipt, responses = self.collection()
        s.record_mathesis(self.catalog, 'alpha', receipt, self.gh, fetch=responses.__getitem__)
        note = s.projection(self.catalog, self.gh)['notes'][0]
        for path in ['/papers/other?version=1', '/papers/alpha', '/papers/alpha?version=0',
                     '/papers/alpha?version=01', '/papers/alpha?version=1&private=true',
                     '/papers/alpha?version=1#other', '/submissions/alpha?version=1']:
            with self.subTest(path=path), self.assertRaises(ValueError):
                w.validate_public_note({**note, 'mathesis_url':
                                       'https://mathesis.example.invalid' + path})

    def test_deployment_requires_the_actual_note_links_as_well_as_paper(self):
        state = self.publish_paper()
        index = self.public_index(state)
        index.pop('notes')
        self.assertEqual(s.verify_deployment(self.catalog, 'alpha', self.gh, fetch=lambda: index)['status'],
                         'verification_pending')

    def test_whole_feed_readback_requires_actual_relationships_and_note_links(self):
        state = self.publish_paper()
        exchange = {'id': 'exchange', 'problem_ids': ['alpha'], 'topic': 'A next question',
                    'status': 'research_exchange', 'people': [{'name': 'A', 'institution': 'University'}],
                    'summary': 'Checking the equality case.', 'evidence_url': 'https://sample.example.invalid/science'}
        self.catalog['collaborations'] = [exchange]
        index = {**self.public_index(state), 'collaborations': [exchange]}
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages, fetch=lambda: index)['status'], 'deployed')
        stale = {**index, 'collaborations': []}
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages, fetch=lambda: stale)['status'], 'verification_pending')

    def test_zenodo_archive_is_retained_for_mathesis_without_pages_display(self):
        state = self.publish()
        self.assertEqual(s.coverage(self.catalog, self.gh)['notes'][0]['pages'], 'not_applicable')
        self.assertEqual(s.verify_deployment(self.catalog, 'alpha', self.gh,
                         fetch=lambda: self.fail('An archive needs no Pages lookup'))['status'], 'not_applicable')
        exported = s.handoff(self.catalog, self.gh)
        self.assertEqual(exported['notes'][0]['public_links']['doi'], 'https://doi.org/10.5281/zenodo.1')
        self.assertTrue(exported['notes'][0]['versions'][0]['files'])
        served = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(served['publications'], [])
        self.assertEqual(served['notes'], [])
        index = {**served, 'schema_version': 'publication-index.v1'}
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages, fetch=lambda: index)['status'], 'deployed')
        index['publications'] = [state['publication']]
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages, fetch=lambda: index)['status'], 'verification_pending')

    def test_mathesis_only_mapping_is_verified_without_a_research_publication(self):
        self.publish()
        s.record_mathesis(self.catalog, 'alpha', self.mathesis_receipt(), self.gh)
        s.synchronize(self.catalog, self.gh, self.pages)
        state = self.state()
        index = self.public_index(state)
        self.assertEqual(index['publications'], [])
        self.assertIn('mathesis_url', index['notes'][0])
        self.assertNotIn('doi', index['notes'][0])
        self.assertEqual(s.verify_deployment(self.catalog, 'alpha', self.gh, fetch=lambda: index)['status'], 'deployed')
        self.assertEqual(s.coverage(self.catalog, self.gh)['notes'][0]['pages'], 'deployed')
        stale = {**index, 'notes': []}
        self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages, fetch=lambda: stale)['status'], 'verification_pending')

    def test_full_result_catalog_can_be_projected_and_delivered(self):
        state = self.publish()
        c = catalog()
        for n in range(1600):
            c['publications'].append({**state['publication'], 'id': f'result-{n}',
                'problem_ids': [f'result-{n}'], 'url': f'https://arxiv.org/abs/2610.{n + 10000}',
                'summary': 'A checked mathematical statement with its precise scope. ' * 6})
        feed = s.projection(c, self.gh)
        self.assertGreater(len(w.encode(feed)), 1024 * 1024)
        replacement = w.replace_publication(feed, {**feed['publications'][0], 'venue': 'Zenodo preprint'})
        w.deliver_feed(replacement, self.pages)
        served = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(served['publications'], replacement['publications'])
        c['publications'][0]['summary'] = 'x' * w.MAX_FEED_BYTES
        uploads = len(self.pages.uploads)
        with self.assertRaisesRegex(ValueError, 'Pages limit'):
            s.projection(c, self.gh)
        with self.assertRaisesRegex(ValueError, '8 MiB'):
            w.deliver_feed({**feed, 'publications': c['publications']}, self.pages)
        self.assertEqual(len(self.pages.uploads), uploads)

    def test_large_public_index_is_read_back_with_a_finite_budget(self):
        state = self.publish_paper()
        index = {**self.public_index(state), 'results': ['unselected result ' * 140000]}
        raw = w.encode(index)
        self.assertGreater(len(raw), 2 * 1024 * 1024)
        with patch('service.urlopen', side_effect=lambda *a, **kw: io.BytesIO(raw)):
            self.assertEqual(s.verify_deployment(self.catalog, 'alpha', self.gh)['status'], 'deployed')
            self.assertEqual(s.verify_feed(self.catalog, self.gh, pages=self.pages)['status'], 'deployed')
        oversized = w.encode({**index, 'results': ['x' * w.MAX_INDEX_BYTES]})
        with patch('service.urlopen', side_effect=lambda *a, **kw: io.BytesIO(oversized)):
            for verify in (lambda: s.verify_deployment(self.catalog, 'alpha', self.gh),
                           lambda: s.verify_feed(self.catalog, self.gh, pages=self.pages)):
                result = verify()
                self.assertEqual(result['status'], 'verification_pending')
                self.assertIn('budget', result['error'])

    def test_idle_worker_syncs_catalog_only_updates_without_another_publication(self):
        state = self.publish()
        self.catalog['notes'] = []
        self.catalog['publications'] = [state['publication']]
        self.catalog['collaborations'] = [{'id': 'exchange', 'problem_ids': ['alpha'], 'topic': 'A next question',
                                          'status': 'research_exchange', 'people': [{'name': 'A', 'institution': 'University'}],
                                          'evidence_url': 'https://sample.example.invalid/research'}]
        calls = len(self.zenodo.calls)
        result = s.drain(self.catalog, self.gh, None, self.pages)
        self.assertEqual(result['status'], 'dispatch_accepted')
        actual = json.loads(self.pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(actual['collaborations'], self.catalog['collaborations'])
        self.assertEqual(actual['notes'], [])
        dispatches = len(self.pages.dispatches)
        index = {**actual, 'schema_version': 'publication-index.v1'}
        self.assertEqual(s.drain(self.catalog, self.gh, None, self.pages, fetch=lambda: index)['status'], 'idle')
        self.assertEqual(len(self.pages.dispatches), dispatches)
        self.assertEqual(len(self.zenodo.calls), calls)

    def test_scientific_handoff_archive_excludes_surrounding_correspondence(self):
        from managed.handoff import prepare, archive
        _, directory = self.package('alpha')
        output = self.root / 'handoff'
        prepare(directory, output)
        (output / 'private-thread.txt').write_text('must stay local')
        first = archive(output, self.root / 'one.zip')
        second = archive(output, self.root / 'two.zip')
        self.assertEqual(first['sha256'], second['sha256'])
        with zipfile.ZipFile(first['archive']) as bundle:
            self.assertEqual(set(bundle.namelist()), {'handoff.json', 'note-v1.pdf', 'source-v1.zip'})
        (output / 'source-v1.zip').write_bytes(b'changed')
        with self.assertRaisesRegex(ValueError, 'immutable'):
            archive(output, self.root / 'reject.zip')

    def test_dispatch_is_distinct_from_verified_deployment(self):
        state = self.publish_paper()
        self.assertEqual(state['pages']['status'], 'dispatch_accepted')
        index = self.public_index(state)
        result = s.verify_deployment(self.catalog, 'alpha', self.gh, fetch=lambda: index)
        self.assertEqual(result['status'], 'deployed')
        self.assertEqual(self.state()['pages']['status'], 'deployed')

    def test_stale_or_unavailable_site_does_not_become_verified(self):
        state = self.publish_paper()
        for change in ('time', 'doi', 'title'):
            index = self.public_index(state)
            if change == 'time':
                index['updated_at'] = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
            elif change == 'doi':
                index['publications'][0]['url'] = 'https://doi.org/10.1234/another-paper'
            else:
                index['publications'][0]['title'] = 'A stale manuscript title'
            result = s.verify_deployment(self.catalog, 'alpha', self.gh, fetch=lambda: index)
            self.assertEqual(result['status'], 'verification_pending')
        def unavailable():
            raise OSError('HTTP 403')
        result = s.verify_deployment(self.catalog, 'alpha', self.gh, fetch=unavailable)
        self.assertEqual(result['status'], 'verification_pending')
        self.assertIn('403', result['error'])

    def test_initial_or_malformed_public_index_remains_pending(self):
        state = self.publish_paper()
        index = self.public_index(state)
        # Pages emits updated_at: null before its first released feed is consumed.
        for served in (None, [], {}, {**index, 'updated_at': None},
                       {**index, 'updated_at': '2026-10-28T00:00:00'}):
            result = s.verify_deployment(self.catalog, 'alpha', self.gh, fetch=lambda: served)
            self.assertEqual(result['status'], 'verification_pending')
            self.assertEqual(self.state()['pages']['status'], 'verification_pending')

    def test_idle_queue_needs_no_publication_credentials(self):
        result = s.drain(catalog(), self.gh, None, None)
        self.assertEqual(result, {'processed': 0, 'failed': [], 'remaining': 0, 'needs_attention': [], 'status': 'idle'})
        self.assertEqual(self.gh.releases, {})

    def test_doctor_missing_configuration_is_reported_without_mutations(self):
        result = s.doctor(catalog(), self.gh, remote=True)
        self.assertFalse(result['ready'])
        self.assertFalse(result['checks']['pages_token_configured'])
        self.assertEqual(self.gh.releases, {})

    def test_doctor_exposes_zenodo_status_without_response_or_credential_text(self):
        with patch.object(self.zenodo, 'request', side_effect=w.ZenodoHTTPError('GET', 403)):
            result = s.doctor(catalog(), self.gh, zenodo=self.zenodo, remote=True)
        self.assertFalse(result['checks']['zenodo_account_accessible'])
        self.assertEqual(result['diagnostics']['zenodo'],
                         {'error_type': 'ZenodoHTTPError', 'http_status': 403})
        self.assertEqual(self.zenodo.records, {})

    def test_fixture_catalog_can_be_projected_without_a_remote_note_release(self):
        actual = s.validate_catalog(catalog())
        feed = s.projection(actual, self.gh)
        w.validate_feed(feed)
        self.assertEqual(len(feed['publications']), len(actual['publications']))
        self.assertEqual(feed['collaborations'], sorted(actual['collaborations'], key=lambda row: row['id']))

    def test_verified_independent_submission_uses_the_same_public_feed(self):
        actual = s.validate_catalog(catalog())
        registered = {
            'id': 'registered-paper', 'problem_ids': ['problem-one'], 'topic': 'Graph theory',
            'title': 'A coloring result', 'authors': 'Blaire Mercer, Avery Reed',
            'date': '2026-10-31', 'url': 'https://arxiv.org/abs/2099.00001',
            'venue': 'arXiv:2099.00001', 'status': 'preprint', 'summary': 'A coloring result.',
            'evidence_url': 'https://arxiv.org/abs/2099.00001',
        }
        board = {
            'schema_version': 1, 'updated_on': '2026-11-04',
            'scope': 'independent-team',
            'papers': [{
                'id': 'coloring-example',
                'title': 'A coloring result',
                'authors': ['Blaire Mercer', 'Avery Reed'],
                'version_date': '2026-11-01', 'stage': 'submitted',
                'target_journal': 'Example Journal',
                'blocker': 'arXiv v1 public.', 'next_step_owner': 'Blaire Mercer',
                'workspace': '../mail/example-contact/submission/coloring-example',
                'arxiv_id': '2099.00001', 'arxiv_url': 'https://arxiv.org/abs/2099.00001',
                'arxiv_version': 'v1', 'arxiv_status': 'public',
                'arxiv_title': 'A coloring result',
                'arxiv_date': '2026-10-31', 'arxiv_evidence': 'https://arxiv.org/abs/2099.00001',
            }],
        }
        feed = s.projection(actual, self.gh, board)
        paper = next(row for row in feed['publications'] if row['id'] == 'coloring-example')
        self.assertEqual(paper['url'], 'https://arxiv.org/abs/2099.00001')
        self.assertEqual(paper['status'], 'preprint')
        self.assertEqual(paper['title'], board['papers'][0]['arxiv_title'])
        self.assertNotIn('workspace', json.dumps(feed))

        # Once the catalog registers the same arXiv paper, its entry wins.
        actual['publications'].append(registered)
        feed = s.projection(actual, self.gh, board)
        rows = [row for row in feed['publications'] if 'arxiv.org/abs/2099.00001' in row['url']]
        self.assertEqual([row['id'] for row in rows], [registered['id']])
        self.assertEqual(rows[0]['summary'], registered['summary'])

    def test_unpublished_submission_does_not_enter_public_feed(self):
        actual = s.validate_catalog(catalog())
        board = {'schema_version': 1, 'updated_on': '2026-11-04',
                 'scope': 'independent-team', 'papers': []}
        feed = s.projection(actual, self.gh, board)
        self.assertEqual(len(feed['publications']), len(actual['publications']))

    def test_cli_validation_and_offline_projection_emit_machine_readable_reports(self):
        path = self.root / 'catalog.json'
        path.write_bytes(w.encode(catalog()))
        for command in ('validate', 'project'):
            output = io.StringIO()
            with contextlib.redirect_stdout(output), patch.object(s, 'load_submission_board', return_value=None):
                self.assertEqual(s.main(['--catalog', str(path), command]), 0, output.getvalue())
            self.assertIsInstance(json.loads(output.getvalue()), dict)

    def test_idle_worker_does_not_download_completed_request_assets(self):
        self.publish()
        with patch.object(self.gh, 'download', side_effect=AssertionError('Completed request was downloaded again')):
            self.assertEqual(s.drain(self.catalog, self.gh, None, None)['status'], 'idle')

    def test_a_request_arriving_during_publication_is_preserved(self):
        self.catalog = catalog('alpha', 'beta')
        self.enqueue('alpha')
        self.package('beta')
        original = self.zenodo.request
        arrived = False
        def during_publish(method, path, data=None):
            nonlocal arrived
            result = original(method, path, data)
            if path == '/deposit/depositions' and method == 'POST' and not arrived:
                arrived = True
                s.enqueue(self.catalog, request('beta'), self.gh)
            return result
        self.zenodo.request = during_publish
        first = s.drain(self.catalog, self.gh, self.zenodo, self.pages)
        self.assertEqual((first['processed'], first['remaining']), (1, 1))
        self.assertEqual(s.drain(self.catalog, self.gh, self.zenodo, self.pages)['remaining'], 0)

    def test_status_distinguishes_archive_from_pages_display(self):
        state = self.publish()
        result = s.note_status(self.catalog, 'alpha', self.gh)
        self.assertEqual(result['preferred_publication']['url'], state['publication']['url'])
        self.assertEqual(result['pages']['status'], 'not_applicable')
        self.assertEqual(result['requests'][0]['status'], 'dispatched')

    def test_cli_failure_still_saves_a_structured_diagnostic_report(self):
        missing, report = self.root / 'missing.json', self.root / 'diagnostic.json'
        with contextlib.redirect_stdout(io.StringIO()):
            result = s.main(['--catalog', str(missing), '--output', str(report), 'validate'])
        self.assertEqual(result, 1)
        self.assertEqual(w.read(report)['status'], 'failed')


if __name__ == '__main__':
    unittest.main()


def setUpModule():
    from managed.location import example_config
    fixture = example_config()
    mocked = patch('managed.location.load_config', return_value=fixture)
    mocked.start()
    unittest.addModuleCleanup(mocked.stop)
