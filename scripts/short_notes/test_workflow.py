"""Exercise delivery/recovery boundaries without creating remote publications."""
import base64
import copy
from datetime import date
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
import unicodedata
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, unquote, parse_qs
import zipfile

import service
import workflow as w


def metadata(revision=1):
    return {'id': 'example-conjecture', 'revision': revision,
            'problem_ids': ['example-problem'], 'topic': 'An exact example',
            'title': 'An example theorem', 'creators': [{'name': 'Example, A.'}],
            'abstract': 'We prove the stated example.', 'summary': 'The stated example is proved.',
            'license': 'cc-by-4.0', 'evidence_url': 'https://sample.example.invalid/proof.lean'}


class FakeZenodo:
    base = 'https://zenodo.org/api'

    def __init__(self):
        self.records, self.calls = {}, []
        self.fail_after = None
        self.fail_metadata = None
        self.fail_upload = None

    def record(self, number, meta):
        number = int(number)
        meta = copy.deepcopy(meta)
        meta['prereserve_doi'] = {'doi': f'10.5281/zenodo.{number}', 'recid': number}
        self.records[number] = {'id': number, 'conceptrecid': str(number),
                                'metadata': copy.deepcopy(meta), 'submitted': False,
                                'files': [], 'links': {'bucket': f'{self.base}/files/{number}',
                                'latest_draft': f'{self.base}/deposit/depositions/{number}'}}
        return self.records[number]

    def request(self, method, path, data=None):
        parsed = urlsplit(path)
        path = parsed.path.removeprefix('/api')
        self.calls.append((method, path + ('?' + parsed.query if parsed.query else '')))
        parts = path.strip('/').split('/')
        if path == '/deposit/depositions' and method == 'POST':
            result = self.record(len(self.records) + 1, data['metadata'])
        elif path == '/deposit/depositions' and method == 'GET':
            query = parse_qs(parsed.query)
            size, page = int(query['size'][0]), int(query['page'][0])
            rows = [row for row in self.records.values()
                    if 'status' not in query or row['submitted'] == (query['status'][0] == 'published')]
            result = rows[(page - 1) * size:page * size]
        elif parts[0] == 'files' and method == 'PUT':
            if self.fail_upload:
                error, self.fail_upload = self.fail_upload, None
                raise error
            record = self.records[int(parts[1])]
            name = unquote(parts[2])
            file = {'id': name, 'filename': name, 'checksum': hashlib.md5(data).hexdigest()}
            record['files'] = [f for f in record['files'] if f['filename'] != name] + [file]
            result = file
        else:
            record = self.records[int(parts[2])]
            result = record
            if method == 'PUT':
                if self.fail_metadata:
                    error, self.fail_metadata = self.fail_metadata, None
                    raise error
                reserved = record['metadata'].get('prereserve_doi')
                record['metadata'] = copy.deepcopy(data['metadata'])
                record['metadata']['prereserve_doi'] = reserved
            elif method == 'DELETE':
                name = unquote(parts[-1])
                record['files'] = [f for f in record['files'] if f['id'] != name]
                result = None
            elif method == 'POST' and parts[-1] == 'newversion':
                new = copy.deepcopy(self.record(len(self.records) + 1, record['metadata']))
                new['files'] = copy.deepcopy(record['files'])
                new['conceptrecid'] = record['conceptrecid']
                self.records[new['id']] = new
                record['links']['latest_draft'] = new['links']['latest_draft']
            elif method == 'POST' and parts[-1] == 'publish':
                record.update(submitted=True, state='done', doi=f"10.5281/zenodo.{record['id']}", conceptdoi='10.5281/zenodo.100')
                record['metadata']['publication_date'] = '2026-10-28'
        if self.fail_after == (method, path):
            self.fail_after = None
            raise TimeoutError('Response lost after the remote operation completed')
        return copy.deepcopy(result)


class FakeGitHub:
    def __init__(self):
        self.releases, self.calls = {}, []
        self.bodies = {}
        self.uploads = []
        self.fail_dispatch = False
        self.fail_upload = None
        self.authored_publications = []

    @property
    def dispatches(self):
        return [call for call in self.calls if 'event_type=research-updates' in call]

    def release(self, tag):
        if tag not in self.releases:
            return None
        return {'assets': [{'name': n} for n in self.releases[tag]], 'body': self.bodies.get(tag, '')}

    def list_releases(self):
        return [{'tag_name': tag, **self.release(tag)} for tag in self.releases]

    def create(self, tag, title):
        self.releases[tag] = {}
        self.bodies[tag] = w.INITIAL_NOTES

    def rate_assets(self):
        return list(self.releases.get('outreach-control', {}))

    def save_rate(self, path):
        self.releases.setdefault('outreach-control', {})
        self.upload('outreach-control', path)

    def save_state(self, tag, state):
        self.bodies[tag] = w.encode(state).decode()

    def delete_asset(self, tag, name):
        del self.releases[tag][name]

    def upload(self, tag, path, replace=False):
        self.uploads.append((tag, Path(path).name))
        assets = self.releases[tag]
        if Path(path).name in assets and not replace:
            raise ValueError('Asset already exists')
        if self.fail_upload == Path(path).name:
            self.fail_upload = None
            assets.pop(Path(path).name, None)
            raise RuntimeError('Upload failed after clobber deleted the previous asset')
        assets[Path(path).name] = Path(path).read_bytes()

    def download(self, tag, name, directory):
        path = Path(directory) / name
        path.write_bytes(self.releases[tag][name])
        return path

    def run(self, *args):
        self.calls.append(args)
        if 'event_type=research-updates' in args:
            if self.fail_dispatch:
                raise RuntimeError('Dispatch temporarily unavailable')
            return b''
        if any('/contents/site/assets/research-news.json' in arg for arg in args):
            catalog = {'publications': self.authored_publications}
            return json.dumps({'content': base64.b64encode(w.encode(catalog)).decode()}).encode()
        return json.dumps({'content': base64.b64encode(w.encode(empty_feed())).decode()}).encode()


def empty_feed():
    return {'schema_version': 'research-updates.v1', 'publications': [], 'collaborations': []}


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.zenodo = FakeZenodo()
        self.saved = None

    def package(self, revision=1, **fields):
        meta = self.root / 'metadata.json'
        meta.write_bytes(w.encode({**metadata(revision), **fields}))
        pdf, source = self.root / 'note.pdf', self.root / 'source.zip'
        pdf.write_bytes(b'%PDF-1.4\nselected compiled example')
        with zipfile.ZipFile(source, 'w') as archive:
            archive.writestr('note.tex', r'\documentclass{article}\begin{document}Example\end{document}')
        output = self.root / ('v' + str(revision))
        w.prepare(meta, pdf, source, output)
        return w.read(output / f'note-v{revision}.json'), output

    def save(self, state):
        self.saved = copy.deepcopy(state)

    def test_pasted_token_outer_whitespace_is_trimmed_and_invalid_headers_are_safe(self):
        self.assertEqual(w.Zenodo('  selected-token\n').token, 'selected-token')
        for value in ('', 'private\nheader', 'private\x00header', 'private\u200bheader'):
            with self.assertRaisesRegex(ValueError, 'single ASCII token'):
                w.Zenodo(value)

    def deliver(self, revision=1, recover=None):
        package, folder = self.package(revision)
        return w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, recover)

    def test_one_existing_note_reaches_published_preprint(self):
        state = self.deliver()
        self.assertEqual(state['publication']['status'], 'preprint')
        self.assertEqual(state['publication']['url'], 'https://doi.org/10.5281/zenodo.1')
        self.assertEqual(state['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.records[1]['metadata']['publication_type'], 'preprint')

    def test_repeat_delivery_does_not_create_or_republish(self):
        package, folder = self.package()
        state = w.publish(package, folder, None, self.save, self.zenodo)
        calls = list(self.zenodo.calls)
        self.assertEqual(w.publish(package, folder, state, self.save, self.zenodo), state)
        self.assertEqual(self.zenodo.calls, calls)

    def test_second_revision_uses_same_zenodo_concept_and_clears_inherited_files(self):
        self.deliver()
        state = self.deliver(2)
        self.assertIn(('POST', '/deposit/depositions/1/actions/newversion'), self.zenodo.calls)
        self.assertEqual({f['filename'] for f in self.zenodo.records[2]['files']}, {'note-v2.pdf', 'source-v2.zip'})
        self.assertEqual(len(state['versions']), 2)
        self.assertEqual(state['versions']['1']['concept_doi'], state['versions']['2']['concept_doi'])

    def test_rdm_newversion_returns_draft_with_self_link_and_cleared_version(self):
        state = self.deliver(2)
        package, folder = self.package(7)
        original = self.zenodo.request

        def rdm(method, path, data=None):
            result = original(method, path, data)
            if method == 'POST' and path.endswith('/actions/newversion'):
                # Current Zenodo-RDM returns the new draft; the parent's
                # latest_draft still points at the parent itself.
                self.zenodo.records[1]['links']['latest_draft'] = self.zenodo.base + '/deposit/depositions/1'
                draft = self.zenodo.records[2]
                draft['metadata'].pop('version')
                return copy.deepcopy(draft)
            return result

        with patch.object(self.zenodo, 'request', side_effect=rdm):
            state = w.publish(package, folder, state, self.save, self.zenodo)
        entry = state['versions']['7']
        self.assertEqual((entry['record_id'], entry['phase']), (2, 'published'))
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)
        self.assertNotIn('discovery', entry)

    def test_distinct_newversion_post_needs_a_matching_published_parent(self):
        state = self.deliver(2)
        note = metadata(7)
        response = copy.deepcopy(self.zenodo.record(2, w.zenodo_metadata(metadata(2))))
        response.update(conceptrecid='999', state='unsubmitted')
        # A response cannot establish its own concept anchor even if it has
        # the right note keyword, and cannot cause another POST on rejection.
        original = self.zenodo.request

        def unrelated(method, path, data=None):
            if method == 'POST':
                self.zenodo.calls.append((method, path))
                return copy.deepcopy(response)
            return original(method, path, data)

        entry = {'phase': 'creating', 'creation_retry_attempted_at': '2026-12-08T12:00:00Z'}
        state['versions']['7'] = entry
        self.zenodo.calls.clear()
        with patch.object(self.zenodo, 'request', side_effect=unrelated), self.assertRaises(RuntimeError):
            w.create_deposition(w.zenodo_metadata(note), state, entry, state['versions']['2'],
                                self.save, self.zenodo, note)
        self.assertEqual(entry['discovery']['reason'], 'newversion_draft_rejected')
        self.assertNotIn('record_id', entry)
        self.assertEqual(self.zenodo.calls, [('POST', '/deposit/depositions/1/actions/newversion'),
                                            ('GET', '/deposit/depositions/1')])

    def test_no_draft_response_evidence_survives_failure_and_later_discovery(self):
        state = self.deliver(2)
        package, folder = self.package(7)
        note = package['metadata']
        parent = copy.deepcopy(self.zenodo.records[1])
        parent['links'] = {'latest_draft': self.zenodo.base + '/deposit/depositions/1',
                           'bucket': 'https://example.invalid/files?access_token=SYNTHETIC_SECRET'}
        parent['metadata']['description'] = 'SYNTHETIC_SECRET'
        original = self.zenodo.request

        def no_draft(method, path, data=None):
            if method == 'POST' or path == '/deposit/depositions/1':
                self.zenodo.calls.append((method, path))
                return copy.deepcopy(parent)
            return original(method, path, data)

        with patch.object(self.zenodo, 'request', side_effect=no_draft), self.assertRaises(RuntimeError):
            w.publish(package, folder, state, self.save, self.zenodo)
        state = self.saved
        entry = state['versions']['7']
        self.assertEqual(entry['discovery']['reason'], 'newversion_no_draft')
        self.assertEqual({r['source'] for r in entry['discovery']['responses']}, {'newversion_post', 'prior_get'})
        # Query returns the prior revision and a large unrelated account. The
        # inherited identity row must remain visible in the bounded evidence.
        with self.assertRaises(RuntimeError):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        evidence = self.saved['versions']['7']['discovery']
        self.assertEqual(evidence['skipped_candidates'][0]['id'], '1')
        self.assertEqual(evidence['skipped_candidates'][0]['identity_mismatch'], 'version')
        self.assertIn('newversion_post', {r['source'] for r in evidence['responses']})
        self.assertNotIn('SYNTHETIC_SECRET', json.dumps(evidence))
        self.assertNotIn('https:', json.dumps(evidence))

    def test_failed_parent_read_records_read_error_and_best_effort_post_evidence(self):
        state = self.deliver(2)
        package, folder = self.package(7)
        response = copy.deepcopy(self.zenodo.record(2, w.zenodo_metadata(metadata(2))))
        response['conceptrecid'] = '1'

        def unavailable(method, path, data=None):
            if method == 'POST':
                return copy.deepcopy(response)
            raise TimeoutError('synthetic unavailable read')

        with patch.object(self.zenodo, 'request', side_effect=unavailable), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo)
        entry = self.saved['versions']['7']
        self.assertNotIn('record_id', entry)
        self.assertEqual(entry['discovery']['reason'], 'read_error')
        self.assertEqual(entry['discovery']['responses'][0]['id'], '2')

    def test_changed_bytes_cannot_reuse_a_revision(self):
        package, folder = self.package()
        state = w.publish(package, folder, None, self.save, self.zenodo)
        changed = copy.deepcopy(package)
        changed['metadata']['title'] = 'A changed title'
        with self.assertRaisesRegex(ValueError, 'immutable'):
            w.publish(changed, folder, state, self.save, self.zenodo)

    def test_local_changed_artifact_is_rejected_before_network(self):
        package, folder = self.package()
        (folder / 'note-v1.pdf').write_bytes(b'changed')
        with self.assertRaisesRegex(ValueError, 'artifact changed'):
            w.publish(package, folder, None, self.save, self.zenodo)
        self.assertEqual(self.zenodo.calls, [])

    def test_first_public_revision_can_follow_unpublished_artifact_revisions(self):
        state = self.deliver(2)
        self.assertEqual(state['versions']['2']['record_id'], 1)
        self.assertEqual(self.zenodo.records[1]['metadata']['version'], '2')

    def test_save_failure_before_creation_does_not_create_a_deposit(self):
        package, folder = self.package()
        def failed_save(state):
            raise RuntimeError('Private release unavailable')
        with self.assertRaises(RuntimeError):
            w.publish(package, folder, None, failed_save, self.zenodo)
        self.assertEqual(self.zenodo.calls, [])

    def test_uncertain_initial_creation_never_repeats_post(self):
        package, folder = self.package()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        with self.assertRaisesRegex(RuntimeError, 'Uncertain'):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        state = w.publish(package, folder, self.saved, self.save, self.zenodo, recover_record=1)
        self.assertEqual(state['versions']['1']['record_id'], 1)

    def test_uncertain_new_version_can_recover_without_another_version(self):
        self.deliver()
        package, folder = self.package(2)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError) as raised:
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.assertEqual(raised.exception.zenodo_request, 'newversion')
        self.assertEqual(self.zenodo.calls[-1][0], 'POST')
        with self.assertRaisesRegex(RuntimeError, 'Uncertain'):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        state = w.publish(package, folder, self.saved, self.save, self.zenodo, recover_record=2)
        self.assertEqual(state['publication']['url'], 'https://doi.org/10.5281/zenodo.2')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    def fence(self, package):
        state = {'schema_version': 'short-note-state.v1', 'id': package['metadata']['id'],
                 'zenodo_api': self.zenodo.base, 'preferred': 'note', 'versions': {
                     str(package['metadata']['revision']): {
                         'phase': 'creating', 'package_id': hashlib.sha256(w.encode(package)).hexdigest(),
                         'requested_at': '2026-01-01T00:00:00+00:00'}}}
        self.save(state)
        return copy.deepcopy(state)

    def test_discovery_requires_note_keyword_for_drafts_and_publications(self):
        package, folder = self.package()
        for submitted in (False, True):
            with self.subTest(submitted=submitted):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                unrelated = self.published_candidate(package, folder) if submitted else self.zenodo.record(
                    1, w.zenodo_metadata(package['metadata']))
                unrelated['metadata']['keywords'] = ['trureturing-note:other-example']
                before = copy.deepcopy(unrelated)
                if submitted:
                    self.published_candidate(package, folder, 2)
                else:
                    self.zenodo.record(2, w.zenodo_metadata(package['metadata']))
                result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                self.assertEqual(result['versions']['1']['record_id'], 2)
                self.assertEqual(self.zenodo.records[1], before)

    def test_young_empty_discovery_cannot_recreate_even_with_old_empty_witness(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1'].update(requested_at=w.now(), discovery_empty_at='2026-01-01T00:00:00+00:00')
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(self.saved['versions']['1']['phase'], 'needs_attention')
        self.assertEqual(self.saved['versions']['1']['discovery']['reason'], 'too_young')
        self.assertTrue(self.saved['versions']['1']['discovery_pending'])
        self.assertNotIn('creation_retry_attempted_at', self.saved['versions']['1'])
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_discovery_threshold_rejects_below_floor_and_nonintegers(self):
        package, folder = self.package()
        for value in (0, 1799, True, 1800.5, '1800'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                w.publish(package, folder, self.fence(package), self.save, self.zenodo,
                          discover=True, recovery_seconds=value)
        self.assertEqual(self.zenodo.calls, [])

    def test_server_capped_pages_find_orphan_at_position_31(self):
        package, folder = self.package()
        state = self.fence(package)
        for number in range(1, 32):
            self.zenodo.record(number, w.zenodo_metadata(metadata(2) if number < 31 else package['metadata']))
        original = self.zenodo.request
        def capped(method, path, data=None):
            if method == 'GET' and '?' in path:
                path = path.replace('size=100', 'size=25')
            return original(method, path, data)
        self.zenodo.request = capped
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['record_id'], 31)
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_truncated_nonempty_page_must_continue_and_cap_is_incomplete(self):
        package, folder = self.package()
        for capped in (False, True):
            with self.subTest(capped=capped):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                original = self.zenodo.request
                def truncated(method, path, data=None):
                    if method == 'GET' and '?' in path:
                        self.zenodo.calls.append((method, path))
                        if parse_qs(urlsplit(path).query)['status'] == ['published']:
                            return []
                        page = int(parse_qs(urlsplit(path).query)['page'][0])
                        if page == 1 or capped:
                            return [{'id': page, 'metadata': w.zenodo_metadata(metadata(2)), 'submitted': False}]
                        return []
                    return original(method, path, data)
                self.zenodo.request = truncated
                with patch.object(w, 'MAX_DISCOVERY_PAGES', 3):
                    with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                        w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
                self.assertEqual(self.saved['versions']['1']['discovery']['pages'], 3)
                self.assertEqual('discovery_empty_at' in self.saved['versions']['1'], not capped)

    def test_empty_discovery_requires_two_runs_separated_by_threshold(self):
        package, folder = self.package()
        state = self.fence(package)
        for stamp in ('2026-02-01T00:00:00+00:00', '2026-02-01T00:59:59+00:00'):
            with patch.object(w, 'now', return_value=stamp), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                w.publish(package, folder, state, self.save, self.zenodo, discover=True)
            state = copy.deepcopy(self.saved)
            self.assertEqual(state['versions']['1']['discovery_empty_at'], '2026-02-01T00:00:00+00:00')
            self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
        with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'):
            result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_delayed_indexing_adopts_on_second_inventory_without_create(self):
        package, folder = self.package()
        state = self.fence(package)
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
        result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['record_id'], 1)
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_lost_newversion_adopts_direct_latest_draft_with_inherited_metadata(self):
        self.deliver()
        package, folder = self.package(2, title='A revised example theorem')
        original = self.zenodo.request
        def creation_500(method, path, data=None):
            result = original(method, path, data)
            if method == 'POST' and path.endswith('/actions/newversion'):
                raise w.ZenodoHTTPError(method, 500)
            return result
        self.zenodo.request = creation_500
        with self.assertRaises(w.ZenodoHTTPError) as raised:
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.assertEqual(raised.exception.code, 500)
        self.assertEqual(self.saved['versions']['2']['phase'], 'creating')
        self.assertNotIn('record_id', self.saved['versions']['2'])
        self.assertEqual(self.zenodo.records[2]['metadata']['title'], metadata()['title'])
        self.assertEqual(self.zenodo.records[2]['metadata']['version'], '1')
        self.assertFalse(w.remote_note_identity(self.zenodo.records[2]['metadata'], package['metadata']))
        def unindexed(method, path, data=None):
            if method == 'GET' and '?' in path:
                self.zenodo.calls.append((method, path))
                return []
            return original(method, path, data)
        self.zenodo.request = unindexed
        result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['2']['record_id'], 2)
        self.assertEqual(result['versions']['2']['phase'], 'published')
        self.assertEqual(self.zenodo.records[2]['metadata']['title'], package['metadata']['title'])
        self.assertEqual(self.zenodo.records[2]['metadata']['version'], '2')
        self.assertEqual({file['filename'] for file in self.zenodo.records[2]['files']},
                         {'note-v2.pdf', 'source-v2.zip'})
        self.assertIn(('POST', '/deposit/depositions/2/actions/publish'), self.zenodo.calls)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_direct_latest_draft_with_only_conceptdoi_is_adopted_and_published(self):
        self.deliver()
        package, folder = self.package(2, title='A revised example theorem')
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo)
        self.zenodo.records[2]['conceptdoi'] = self.zenodo.records[1]['conceptdoi']
        original = self.zenodo.request
        def doi_only(method, path, data=None):
            result = original(method, path, data)
            if method == 'GET' and '?' not in path:
                result.pop('conceptrecid', None)
            return result
        with patch.object(self.zenodo, 'request', side_effect=doi_only):
            result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['2']['phase'], 'published')
        self.assertEqual(result['versions']['2']['record_id'], 2)
        self.assertNotIn('creation_retry_attempted_at', result['versions']['2'])
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_direct_latest_draft_rejects_different_or_missing_concept_and_submitted_records(self):
        previous = copy.deepcopy(self.deliver()['versions']['1'])
        package, folder = self.package(2, title='A revised example theorem')
        for failure in ('concept', 'missing_draft_concept', 'missing_prior_concept', 'submitted'):
            with self.subTest(failure=failure):
                state = self.fence(package)
                state['versions']['1'] = copy.deepcopy(previous)
                state['versions']['2']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
                self.zenodo.records[1]['conceptrecid'] = '1'
                draft = self.zenodo.record(2, w.zenodo_metadata(metadata()))
                draft['conceptrecid'] = '1'
                self.zenodo.records[1]['links']['latest_draft'] = draft['links']['latest_draft']
                if failure == 'concept':
                    draft['conceptrecid'] = '999'
                elif failure == 'missing_draft_concept':
                    draft.pop('conceptrecid')
                elif failure == 'missing_prior_concept':
                    self.zenodo.records[1].pop('conceptrecid')
                else:
                    draft['submitted'] = True
                before = copy.deepcopy(self.zenodo.records)
                self.zenodo.calls.clear()
                with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['2']
                self.assertEqual(entry['discovery']['reason'], 'newversion_draft_rejected')
                self.assertNotIn('record_id', entry)
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertFalse(entry.get('discovery_pending'))
                self.assertEqual(self.zenodo.records, before)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_direct_latest_draft_cannot_reuse_a_record_assigned_to_another_revision(self):
        self.deliver()
        package, folder = self.package(3)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        state = copy.deepcopy(self.saved)
        state['versions']['2'] = {'phase': 'superseded', 'record_id': '2'}
        self.zenodo.calls.clear()
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['3']
        self.assertEqual(entry['discovery']['reason'], 'newversion_draft_rejected')
        self.assertNotIn('record_id', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def newversion_500_without_draft(self, *, timeout=False):
        self.deliver()
        package, folder = self.package(2, title='A revised example theorem')
        original = self.zenodo.request
        def failed_newversion(method, path, data=None):
            if method == 'POST' and path.endswith('/actions/newversion'):
                self.zenodo.calls.append((method, path))
                if timeout:
                    raise TimeoutError('Synthetic lost new-version request')
                raise w.ZenodoHTTPError(method, 500)
            return original(method, path, data)
        with (patch.object(self.zenodo, 'request', side_effect=failed_newversion),
              patch.object(w, 'now', return_value='2026-01-01T00:00:00+00:00'),
              self.assertRaises(TimeoutError if timeout else w.ZenodoHTTPError) as raised):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo)
        if not timeout:
            self.assertEqual(raised.exception.code, 500)
        self.assertEqual(set(self.zenodo.records), {1})
        self.assertTrue(self.zenodo.records[1]['submitted'])
        self.assertNotIn('record_id', self.saved['versions']['2'])
        return package, folder, copy.deepcopy(self.saved)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_newversion_no_draft_retries_once_after_two_spaced_complete_observations(self):
        case_root = self.root
        for absent, timeout in ((True, False), (False, False), (False, True)):
            with self.subTest(absent=absent, timeout=timeout):
                self.root = case_root / f'{absent}-{timeout}'
                self.root.mkdir()
                self.zenodo = FakeZenodo()
                self.saved = None
                package, folder, state = self.newversion_500_without_draft(timeout=timeout)
                prior_before = copy.deepcopy(self.zenodo.records[1])
                if absent:
                    self.zenodo.records[1]['links'].pop('latest_draft')
                with (patch.object(w, 'now', return_value='2026-02-01T00:00:00+00:00'),
                      self.assertRaisesRegex(RuntimeError, 'needs_attention')):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['2']
                self.assertEqual(entry['discovery']['reason'], 'newversion_no_draft')
                self.assertTrue(w.pending_creation_discovery(entry))
                self.assertEqual(entry['discovery']['draft_candidates'], 0)
                self.assertEqual(entry['discovery']['published_candidates'], 0)
                self.assertEqual(entry['discovery_empty_at'], '2026-02-01T00:00:00+00:00')
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)
                saved_before_post = []
                original = self.zenodo.request
                def retry_response(method, path, data=None):
                    if method == 'POST' and path.endswith('/actions/newversion'):
                        saved_before_post.append(copy.deepcopy(self.saved['versions']['2']))
                    result = original(method, path, data)
                    if method == 'POST' and path.endswith('/actions/newversion') and absent:
                        # Exercise the same original-deposition GET fallback.
                        result['links'].pop('latest_draft')
                        result.pop('id')
                    return result
                self.zenodo.request = retry_response
                authorising_start = len(self.zenodo.calls)
                with patch.object(w, 'now', return_value='2026-02-01T01:00:00+00:00'):
                    result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
                authorising_calls = self.zenodo.calls[authorising_start:]
                retry_post = authorising_calls.index(('POST', '/deposit/depositions/1/actions/newversion'))
                self.assertEqual(len(saved_before_post), 1)
                self.assertEqual(saved_before_post[0]['creation_retry_attempted_at'], '2026-02-01T01:00:00+00:00')
                self.assertNotIn('record_id', saved_before_post[0])
                self.assertEqual(result['versions']['2']['phase'], 'published')
                self.assertEqual(result['versions']['2']['record_id'], 2)
                self.assertEqual(self.zenodo.records[2]['metadata']['version'], '2')
                self.assertEqual(self.zenodo.records[2]['metadata']['title'], package['metadata']['title'])
                self.assertEqual({file['filename'] for file in self.zenodo.records[2]['files']},
                                 {'note-v2.pdf', 'source-v2.zip'})
                self.assertTrue(self.zenodo.records[2]['submitted'])
                self.assertEqual(self.zenodo.records[1]['metadata'], prior_before['metadata'])
                self.assertEqual(self.zenodo.records[1]['files'], prior_before['files'])
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 2)
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
                # A complete, unqueried traversal is mandatory before the retry.
                self.assertTrue(any(method == 'GET' and '?' in path and 'q' not in parse_qs(urlsplit(path).query)
                                    for method, path in authorising_calls[:retry_post]))

    @patch.object(w, 'now', lambda: '2026-01-01T00:00:00+00:00')
    def test_successful_newversion_without_adoptable_draft_allows_one_spaced_retry(self):
        self.deliver()
        package, folder = self.package(2, title='A revised example theorem')
        original = self.zenodo.request
        posts = []
        def no_draft_on_first_post(method, path, data=None):
            if method == 'POST' and path.endswith('/actions/newversion'):
                posts.append(path)
                if len(posts) == 1:
                    self.zenodo.calls.append((method, path))
                    return copy.deepcopy(self.zenodo.records[1])
            return original(method, path, data)
        with patch.object(self.zenodo, 'request', side_effect=no_draft_on_first_post):
            with self.assertRaisesRegex(RuntimeError, 'new-version recovery'):
                w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo)
            entry = self.saved['versions']['2']
            self.assertEqual(entry['phase'], 'needs_attention')
            self.assertEqual(entry['discovery']['reason'], 'newversion_no_draft')
            self.assertTrue(w.pending_creation_discovery(entry))
            self.assertNotIn('creation_retry_attempted_at', entry)
            self.assertNotIn('discovery_empty_at', entry)
            self.assertNotIn('record_id', entry)
            for stamp, reason in (('2026-01-01T00:30:00+00:00', 'newversion_no_draft'),
                                  ('2026-01-01T01:29:59+00:00', 'too_young')):
                with patch.object(w, 'now', return_value=stamp), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                    w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['2']
                self.assertEqual(entry['discovery']['reason'], reason)
                self.assertEqual(entry['discovery_empty_at'], '2026-01-01T00:30:00+00:00')
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertEqual(len(posts), 1)
            with patch.object(w, 'now', return_value='2026-01-01T01:30:00+00:00'):
                result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['2']['phase'], 'published')
        self.assertEqual(result['versions']['2']['creation_retry_attempted_at'], '2026-01-01T01:30:00+00:00')
        self.assertEqual(len(posts), 2)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 2)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_successful_retry_without_adoptable_draft_consumes_retry_and_never_posts_again(self):
        package, folder, state = self.newversion_500_without_draft()
        with patch.object(w, 'now', return_value='2026-01-01T01:00:00+00:00'), self.assertRaises(RuntimeError):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'newversion_no_draft')
        original = self.zenodo.request
        saved_before_post = []
        def no_draft_on_retry(method, path, data=None):
            if method == 'POST' and path.endswith('/actions/newversion'):
                saved_before_post.append(copy.deepcopy(self.saved['versions']['2']))
                self.zenodo.calls.append((method, path))
                return copy.deepcopy(self.zenodo.records[1])
            return original(method, path, data)
        marker = '2026-01-01T02:00:00+00:00'
        with (patch.object(self.zenodo, 'request', side_effect=no_draft_on_retry),
              patch.object(w, 'now', return_value=marker),
              self.assertRaisesRegex(RuntimeError, 'new-version recovery')):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(len(saved_before_post), 1)
        self.assertEqual(saved_before_post[0]['creation_retry_attempted_at'], marker)
        entry = self.saved['versions']['2']
        self.assertEqual(entry['phase'], 'needs_attention')
        self.assertEqual(entry['discovery']['reason'], 'retry_consumed')
        self.assertEqual(entry['creation_retry_attempted_at'], marker)
        self.assertTrue(w.pending_creation_discovery(entry))
        self.assertNotIn('record_id', entry)
        later_start = len(self.zenodo.calls)
        for stamp in ('2026-01-01T03:00:00+00:00', '2026-01-02T03:00:00+00:00'):
            with patch.object(w, 'now', return_value=stamp), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
            self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'retry_consumed')
            self.assertEqual(self.saved['versions']['2']['creation_retry_attempted_at'], marker)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls[later_start:]))
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 2)
        self.assertEqual(set(self.zenodo.records), {1})

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_newversion_retry_post_crash_preserves_marker_and_never_posts_again(self):
        package, folder, state = self.newversion_500_without_draft()
        state['versions']['2']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        original = self.zenodo.request
        class Crash(BaseException):
            pass
        def crash_on_post(method, path, data=None):
            if method == 'POST' and path.endswith('/actions/newversion'):
                self.assertIn('creation_retry_attempted_at', self.saved['versions']['2'])
                self.zenodo.calls.append((method, path))
                raise Crash()
            return original(method, path, data)
        with patch.object(self.zenodo, 'request', side_effect=crash_on_post), self.assertRaises(Crash):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        marker = self.saved['versions']['2']['creation_retry_attempted_at']
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'retry_consumed')
        self.assertEqual(self.saved['versions']['2']['creation_retry_attempted_at'], marker)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 2)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_newversion_marker_must_save_before_retry_post(self):
        package, folder, state = self.newversion_500_without_draft()
        state['versions']['2']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        def failed_save(value):
            if value['versions']['2'].get('creation_retry_attempted_at'):
                raise RuntimeError('Synthetic receipt failure')
            self.save(value)
        with self.assertRaisesRegex(RuntimeError, 'receipt failure'):
            w.publish(package, folder, state, failed_save, self.zenodo, discover=True)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_newversion_retry_crash_before_identity_save_adopts_the_created_draft(self):
        package, folder, state = self.newversion_500_without_draft()
        state['versions']['2']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        class Crash(BaseException):
            pass
        def crash_after_create(value):
            if value['versions']['2'].get('record_id'):
                raise Crash()
            self.save(value)
        with self.assertRaises(Crash):
            w.publish(package, folder, state, crash_after_create, self.zenodo, discover=True)
        self.assertIn('creation_retry_attempted_at', self.saved['versions']['2'])
        self.assertNotIn('record_id', self.saved['versions']['2'])
        self.assertFalse(self.zenodo.records[2]['submitted'])
        result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['2']['phase'], 'published')
        self.assertEqual(result['versions']['2']['record_id'], 2)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 2)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_newversion_retry_adoption_uses_rust_rejection_before_metadata_or_publish(self):
        package, folder, state = self.newversion_500_without_draft()
        state['versions']['2']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        original = self.zenodo.request
        def cross_concept_retry(method, path, data=None):
            result = original(method, path, data)
            if method == 'POST' and path.endswith('/actions/newversion'):
                self.zenodo.records[2]['conceptrecid'] = '999'
            return result
        self.zenodo.calls.clear()
        with patch.object(self.zenodo, 'request', side_effect=cross_concept_retry), self.assertRaises(RuntimeError):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['2']
        self.assertEqual(entry['discovery']['reason'], 'newversion_draft_rejected')
        self.assertIn('creation_retry_attempted_at', entry)
        self.assertNotIn('record_id', entry)
        self.assertFalse(self.zenodo.records[2]['submitted'])
        self.assertEqual(self.zenodo.records[2]['metadata']['version'], '1')
        self.assertEqual([call for call in self.zenodo.calls if call[0] != 'GET'],
                         [('POST', '/deposit/depositions/1/actions/newversion')])

    def test_historical_retry_marker_remains_consumed_during_empty_discovery(self):
        package, folder, state = self.newversion_500_without_draft()
        marker = '2026-01-01T02:00:00Z'
        state['versions']['2']['creation_retry_attempted_at'] = marker
        self.zenodo.calls.clear()
        for stamp in ('2026-02-01T03:00:00Z', '2026-03-01T03:00:00Z'):
            with patch.object(w, 'now', return_value=stamp), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                w.publish(package, folder, state, self.save, self.zenodo, discover=True)
            state = copy.deepcopy(self.saved)
            self.assertEqual(state['versions']['2']['discovery']['reason'], 'retry_consumed')
            self.assertEqual(state['versions']['2']['creation_retry_attempted_at'], marker)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_inherited_inventory_draft_is_adopted_only_with_verified_parent_and_concept(self):
        case_root = self.root
        for concept, listing in (('1', 'draft'), ('999', 'published'), ('1', 'changed')):
            with self.subTest(concept=concept, listing=listing):
                self.root = case_root / listing
                self.root.mkdir()
                self.zenodo = FakeZenodo()
                self.saved = None
                package, folder, state = self.newversion_500_without_draft()
                state['versions']['2']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
                if concept == '1':
                    self.zenodo.records[1]['links'].pop('latest_draft')
                orphan = self.zenodo.record(2, self.zenodo.records[1]['metadata'])
                orphan['conceptrecid'] = concept
                self.assertFalse(w.remote_note_identity(orphan['metadata'], package['metadata']))
                before = copy.deepcopy(self.zenodo.records)
                original = self.zenodo.request
                def hide_from_narrowed_drafts(method, path, data=None):
                    query = parse_qs(urlsplit(path).query)
                    if method == 'GET' and 'q' in query and query.get('status') == ['draft']:
                        self.zenodo.calls.append((method, path))
                        return []
                    if method == 'GET' and query and 'q' not in query:
                        page = int(query['page'][0])
                        if listing == 'published':
                            self.zenodo.calls.append((method, path))
                            return ([copy.deepcopy(self.zenodo.records[1]), copy.deepcopy(orphan)]
                                    if query.get('status') == ['published'] and page == 1 else [])
                        if listing == 'changed' and query.get('status') == ['draft']:
                            self.zenodo.calls.append((method, path))
                            row = copy.deepcopy(orphan)
                            if page == 1:
                                row['metadata']['keywords'] = ['trureturing-note:other-note']
                            return [row] if page <= 2 else []
                    return original(method, path, data)
                self.zenodo.calls.clear()
                if listing == 'draft':
                    with patch.object(self.zenodo, 'request', side_effect=hide_from_narrowed_drafts):
                        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                    self.assertEqual(result['versions']['2']['record_id'], 2)
                    self.assertFalse(any(method == 'POST' and path.endswith('/newversion')
                                         for method, path in self.zenodo.calls))
                    continue
                with (patch.object(self.zenodo, 'request', side_effect=hide_from_narrowed_drafts),
                      self.assertRaisesRegex(RuntimeError, 'needs_attention')):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['2']
                self.assertEqual(entry['discovery']['reason'], 'newversion_draft_rejected')
                self.assertEqual(entry['discovery']['draft_candidates'], 0)
                self.assertEqual(entry['discovery']['published_candidates'], 0)
                self.assertFalse(w.pending_creation_discovery(entry))
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertNotIn('discovery_empty_at', entry)
                self.assertNotIn('record_id', entry)
                self.assertEqual(self.zenodo.records, before)
                if listing == 'changed':
                    self.assertEqual(entry['discovery']['changed_unrelated_rows'], 1)
                if listing == 'published':
                    self.assertGreaterEqual(entry['discovery']['skipped_submitted'], 1)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
                self.assertTrue(any(method == 'GET' and 'q' not in parse_qs(urlsplit(path).query)
                                    and parse_qs(urlsplit(path).query).get('page') == ['2']
                                    for method, path in self.zenodo.calls))

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_second_no_draft_observation_too_soon_does_not_post(self):
        package, folder, state = self.newversion_500_without_draft()
        for stamp in ('2026-02-01T00:00:00+00:00', '2026-02-01T00:59:59+00:00'):
            with patch.object(w, 'now', return_value=stamp), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                w.publish(package, folder, state, self.save, self.zenodo, discover=True)
            state = copy.deepcopy(self.saved)
        entry = state['versions']['2']
        self.assertEqual(entry['discovery']['reason'], 'too_young')
        self.assertEqual(entry['discovery_empty_at'], '2026-02-01T00:00:00+00:00')
        self.assertTrue(w.pending_creation_discovery(entry))
        self.assertNotIn('creation_retry_attempted_at', entry)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_newversion_retry_consumed_never_posts_again_without_a_draft(self):
        package, folder, state = self.newversion_500_without_draft()
        marker = '2026-01-01T01:00:00+00:00'
        state['versions']['2'].update(creation_retry_attempted_at=marker,
                                      discovery_empty_at='2026-01-01T00:30:00+00:00')
        self.zenodo.calls.clear()
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                w.publish(package, folder, state, self.save, self.zenodo, discover=True)
            state = copy.deepcopy(self.saved)
            entry = state['versions']['2']
            self.assertEqual(entry['discovery']['reason'], 'retry_consumed')
            self.assertEqual(entry['creation_retry_attempted_at'], marker)
            self.assertTrue(w.pending_creation_discovery(entry))
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
        # A late, unindexed draft remains adoptable after consuming the retry.
        draft = self.zenodo.record(2, w.zenodo_metadata(metadata()))
        draft['conceptrecid'] = self.zenodo.records[1]['conceptrecid']
        self.zenodo.records[1]['links']['latest_draft'] = draft['links']['latest_draft']
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['2']['phase'], 'published')
        self.assertEqual(result['versions']['2']['creation_retry_attempted_at'], marker)
        self.assertFalse(any(method == 'POST' and path.endswith('/actions/newversion')
                             for method, path in self.zenodo.calls))

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_incomplete_or_failed_newversion_inventory_never_consumes_retry(self):
        package, folder, state = self.newversion_500_without_draft()
        original = self.zenodo.request
        for failure in ('page_cap', 'read_error', 'malformed', 'duplicate_conflict'):
            with self.subTest(failure=failure):
                attempt = copy.deepcopy(state)
                attempt['versions']['2']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
                self.zenodo.calls.clear()
                def incomplete(method, path, data=None):
                    query = parse_qs(urlsplit(path).query)
                    if method == 'GET' and query and 'q' not in query:
                        self.zenodo.calls.append((method, path))
                        if failure == 'read_error':
                            raise TimeoutError('Synthetic inventory read failure')
                        if failure == 'malformed':
                            return [{'id': 42, 'metadata': {}, 'submitted': None}]
                        if failure == 'duplicate_conflict':
                            row = {'id': 42, 'metadata': w.zenodo_metadata(package['metadata']), 'submitted': False}
                            return [row, {**row, 'state': 'changed'}]
                        return [{'id': int(query['page'][0]) + 10,
                                 'metadata': {}, 'submitted': False}]
                    return original(method, path, data)
                with (patch.object(self.zenodo, 'request', side_effect=incomplete),
                      patch.object(w, 'MAX_DISCOVERY_PAGES', 3),
                      self.assertRaisesRegex(RuntimeError, 'needs_attention')):
                    w.publish(package, folder, attempt, self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['2']
                self.assertEqual(entry['discovery']['reason'], failure)
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertNotIn('discovery_empty_at', entry)
                self.assertTrue(w.pending_creation_discovery(entry))
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_discovery_read_crash_preserves_historical_marker_and_never_posts(self):
        package, folder, state = self.newversion_500_without_draft()
        marker = '2026-01-01T01:00:00Z'
        state['versions']['2']['creation_retry_attempted_at'] = marker
        original = self.zenodo.request
        class Crash(BaseException):
            pass
        def crash_on_read(method, path, data=None):
            if method == 'GET' and '?' in path:
                raise Crash()
            return original(method, path, data)
        self.zenodo.calls.clear()
        with patch.object(self.zenodo, 'request', side_effect=crash_on_read), self.assertRaises(Crash):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(self.saved['versions']['2']['creation_retry_attempted_at'], marker)
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'retry_consumed')
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_newversion_discovery_receipt_failure_never_posts(self):
        package, folder, state = self.newversion_500_without_draft()
        def failed_save(value):
            raise RuntimeError('Synthetic receipt failure')
        self.zenodo.calls.clear()
        with self.assertRaisesRegex(RuntimeError, 'receipt failure'):
            w.publish(package, folder, state, failed_save, self.zenodo, discover=True)
        self.assertEqual(self.zenodo.calls, [])

    def test_newversion_crash_before_adoption_save_recovers_without_creation(self):
        package, folder, state = self.newversion_500_without_draft()
        draft = self.zenodo.record(2, self.zenodo.records[1]['metadata'])
        draft['conceptrecid'] = '1'
        class Crash(BaseException):
            pass
        def crash_after_adoption(value):
            if value['versions']['2'].get('record_id'):
                raise Crash()
            self.save(value)
        self.zenodo.calls.clear()
        with self.assertRaises(Crash):
            w.publish(package, folder, state, crash_after_adoption, self.zenodo, discover=True)
        self.assertNotIn('record_id', self.saved['versions']['2'])
        result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo,
                           discover=True, reserve_only=True)
        self.assertEqual(result['versions']['2']['record_id'], 2)
        self.assertTrue(all(method != 'POST' for method, _ in self.zenodo.calls))

    def test_newversion_inventory_uses_rust_rejection_before_metadata_or_publish(self):
        package, folder, state = self.newversion_500_without_draft()
        draft = self.zenodo.record(2, self.zenodo.records[1]['metadata'])
        draft['conceptrecid'] = '999'
        self.zenodo.calls.clear()
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['2']
        self.assertEqual(entry['discovery']['reason'], 'newversion_draft_rejected')
        self.assertNotIn('record_id', entry)
        self.assertFalse(self.zenodo.records[2]['submitted'])
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_direct_recovery_read_errors_remain_retryable_and_can_later_publish(self):
        case_root = self.root
        for failure_path in ('/deposit/depositions/1', '/deposit/depositions/2'):
            with self.subTest(failure_path=failure_path):
                self.root = case_root / failure_path.rsplit('/', 1)[1]
                self.root.mkdir()
                self.zenodo = FakeZenodo()
                self.saved = None
                self.deliver()
                package, folder = self.package(2, title='A revised example theorem')
                self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
                with self.assertRaises(TimeoutError):
                    w.publish(package, folder, self.saved, self.save, self.zenodo)
                self.zenodo.calls.clear()
                original = self.zenodo.request
                def read_error(method, path, data=None):
                    if method == 'GET' and urlsplit(path).path.removeprefix('/api') == failure_path:
                        self.zenodo.calls.append((method, failure_path))
                        raise w.ZenodoHTTPError('GET', 503)
                    return original(method, path, data)
                self.zenodo.request = read_error
                with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                    w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['2']
                self.assertEqual(entry['discovery']['reason'], 'read_error')
                self.assertTrue(w.pending_creation_discovery(entry))
                self.assertNotIn('record_id', entry)
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
                self.zenodo.request = original
                result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
                self.assertEqual(result['versions']['2']['phase'], 'published')
                self.assertFalse(any(method == 'POST' and path.endswith('/newversion')
                                     for method, path in self.zenodo.calls))

    @patch.object(w, 'now', lambda: '2026-02-01T02:00:00+00:00')
    def test_direct_latest_draft_is_revalidated_after_inventory_before_adoption(self):
        self.deliver()
        package, folder = self.package(2)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        original = self.zenodo.request
        reads = 0
        def changed_concept(method, path, data=None):
            nonlocal reads
            record = original(method, path, data)
            if method == 'GET' and urlsplit(path).path.removeprefix('/api') == '/deposit/depositions/2':
                reads += 1
                if reads == 2:
                    record['conceptrecid'] = '999'
            return record
        self.zenodo.request = changed_concept
        self.zenodo.calls.clear()
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(reads, 2)
        self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'newversion_draft_rejected')
        self.assertNotIn('record_id', self.saved['versions']['2'])
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_direct_latest_draft_wrong_identity_is_parked_without_writes(self):
        self.deliver()
        package, folder = self.package(2)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.zenodo.records[2]['metadata']['keywords'] = ['trureturing-note:other-example']
        before = copy.deepcopy(self.zenodo.records)
        self.zenodo.calls.clear()
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(self.saved['versions']['2']['phase'], 'needs_attention')
        self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'newversion_draft_rejected')
        self.assertFalse(self.saved['versions']['2'].get('discovery_pending'))
        self.assertEqual(self.zenodo.records, before)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_prior_read_failure_is_pending_but_wrong_prior_is_terminal(self):
        previous = copy.deepcopy(self.deliver()['versions']['1'])
        package, folder = self.package(2)
        original = self.zenodo.request
        for failure in ('read_error', 'malformed', 'identity_mismatch', 'newversion_no_draft'):
            with self.subTest(failure=failure):
                state = self.fence(package)
                state['versions']['1'] = copy.deepcopy(previous)
                self.zenodo.calls.clear()
                def prior_read(method, path, data=None):
                    record = original(method, path, data)
                    if path == '/deposit/depositions/1':
                        if failure == 'read_error':
                            raise TimeoutError('Synthetic private prior error')
                        if failure == 'malformed':
                            record['links']['latest_draft'] = 42
                        elif failure == 'identity_mismatch':
                            record['metadata']['keywords'] = ['trureturing-note:other-example']
                    return record
                self.zenodo.request = prior_read
                with self.assertRaises(RuntimeError):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['2']
                self.assertEqual(entry['discovery']['reason'], failure)
                self.assertEqual(bool(entry.get('discovery_pending')), failure in ('read_error', 'malformed', 'newversion_no_draft'))
                self.assertNotIn('record_id', entry)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_opposite_status_rows_are_skipped_before_empty_witness(self):
        package, folder = self.package()
        state = self.fence(package)
        row = {'id': 1, 'metadata': w.zenodo_metadata(metadata(2)), 'submitted': True}
        original = self.zenodo.request
        def disagrees(method, path, data=None):
            if method == 'GET' and '?' in path:
                self.zenodo.calls.append((method, path))
                query = parse_qs(urlsplit(path).query)
                if query['page'] == ['1']:
                    return [{**row, 'submitted': query['status'] == ['draft']}]
                return []
            return original(method, path, data)
        self.zenodo.request = disagrees
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['1']
        self.assertEqual(entry['phase'], 'needs_attention')
        self.assertEqual({key: entry['discovery'][key] for key in (
            'draft_candidates', 'published_candidates', 'pages', 'skipped_submitted', 'reason')},
            {'draft_candidates': 0, 'published_candidates': 0, 'pages': 4,
             'skipped_submitted': 2, 'reason': 'empty'})
        skipped = entry['discovery']['skipped_candidates']
        self.assertEqual({row['submitted'] for row in skipped}, {False, True})
        self.assertTrue(all(row['id'] == '1' and row['identity_mismatch'] == 'version' for row in skipped))
        self.assertTrue(entry['discovery_pending'])
        self.assertIn('discovery_empty_at', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_lost_draft_after_submitted_row_is_adopted_without_create(self):
        package, folder = self.package()
        state = self.fence(package)
        row = self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
        original = self.zenodo.request
        def mixed(method, path, data=None):
            if method == 'GET' and '?' in path:
                self.zenodo.calls.append((method, path))
                query = parse_qs(urlsplit(path).query)
                return ([{**row, 'id': 2, 'submitted': True,
                          'metadata': w.zenodo_metadata(metadata(2))}, row]
                        if query['status'] == ['draft'] and query['page'] == ['1'] else [])
            return original(method, path, data)
        self.zenodo.request = mixed
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = result['versions']['1']
        self.assertEqual((entry['record_id'], entry['phase']), (1, 'published'))
        self.assertEqual(entry['discovery']['skipped_submitted'], 1)
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_inventory_failures_record_partial_counts_and_retry_without_empty_witness(self):
        package, folder = self.package()
        for failure in ('page_cap', 'duplicate_conflict', 'read_error', 'malformed'):
            with self.subTest(failure=failure):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
                row = {'id': 1, 'metadata': w.zenodo_metadata(package['metadata']), 'submitted': False}
                def broken(method, path, data=None):
                    self.zenodo.calls.append((method, path))
                    page = int(parse_qs(urlsplit(path).query)['page'][0])
                    if page == 1:
                        return [row]
                    if failure == 'read_error':
                        raise TimeoutError('Synthetic private detail')
                    if failure == 'malformed':
                        return [{**row, 'submitted': None}]
                    return ([{**row, 'id': page, 'metadata': w.zenodo_metadata(metadata(2))}]
                            if failure == 'page_cap' else [{**row, 'state': 'changed'}])
                self.zenodo.request = broken
                with patch.object(w, 'MAX_DISCOVERY_PAGES', 2), self.assertRaises(RuntimeError) as raised:
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['1']
                self.assertTrue(entry['discovery_pending'])
                self.assertEqual(entry['discovery']['reason'], failure)
                self.assertEqual(entry['discovery']['pages'], 2)
                self.assertEqual(entry['discovery']['draft_candidates'], 1)
                self.assertEqual(entry['discovery_attempts'], 0 if failure == 'read_error' else 1)
                self.assertEqual(entry.get('discovery_transient_failures', 0), int(failure == 'read_error'))
                self.assertIn('discovery_attempted_at', entry)
                self.assertNotIn('discovery_empty_at', entry)
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertNotIn('reason', str(raised.exception))
                self.assertNotIn('Synthetic private detail', str(raised.exception))
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_insufficient_discovery_time_leaves_the_receipt_untouched(self):
        package, folder = self.package()
        state = self.fence(package)
        before = copy.deepcopy(state)
        for remaining in (0, 59.999, 90.5, 149.999):
            with (self.subTest(remaining=remaining), patch.object(w, 'time', wraps=w.time) as clock,
                  patch.object(self, 'save') as save,
                  self.assertRaises(w.DeliveryBudgetExhausted) as raised):
                clock.monotonic.return_value = 100
                w.publish(package, folder, state, save, self.zenodo, discover=True,
                          drain_deadline=100 + remaining)
            self.assertFalse(hasattr(raised.exception, 'zenodo_class'))
            self.assertEqual(state, before)
            save.assert_not_called()
            self.assertEqual(self.zenodo.calls, [])

    def test_creation_marker_save_cannot_defer_the_reserved_post(self):
        package, folder = self.package()
        for retry in (False, True):
            with self.subTest(retry=retry), patch.object(w, 'time', wraps=w.time) as clock:
                self.zenodo = FakeZenodo()
                state = self.fence(package) if retry else None
                if retry:
                    state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00Z'
                clock.monotonic.return_value = 0

                def save(value):
                    self.save(value)
                    entry = value['versions']['1']
                    if entry.get('discovery', {}).get('reason') == 'running':
                        clock.monotonic.return_value += 60
                    elif entry['phase'] == 'creating':
                        self.assertEqual('creation_retry_attempted_at' in entry, retry)
                        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)
                        clock.monotonic.return_value += 1

                with self.assertRaises(w.DeliveryBudgetExhausted) as deferred:
                    w.publish(package, folder, state, save, self.zenodo, discover=retry,
                              drain_deadline=150.5 if retry else 90.5)
                self.assertTrue(deferred.exception.acquired_draft)
                entry = self.saved['versions']['1']
                self.assertEqual((entry['phase'], entry['record_id']), ('uploading', 1))
                self.assertEqual('creation_retry_attempted_at' in entry, retry)
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
                result = w.publish(package, folder, self.saved, self.save, self.zenodo, discover=True)
                self.assertEqual(result['versions']['1']['phase'], 'published')
                self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_second_empty_inventory_deferral_spends_neither_attempt_nor_retry(self):
        package, folder = self.package()
        state = self.fence(package)
        empty_at = '2026-01-01T01:00:00Z'
        state['versions']['1'].update(discovery_empty_at=empty_at, discovery_attempts=5)
        fits = w.publication_fits

        def late_check(deadline, operation):
            clock.monotonic.return_value = 61
            return fits(deadline, operation)

        with (patch.object(w, 'time', wraps=w.time) as clock,
              patch.object(w, 'publication_fits', side_effect=late_check)):
            for _ in range(2):
                clock.monotonic.return_value = 0
                with self.assertRaises(w.DeliveryBudgetExhausted):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True, drain_deadline=150)
                state = self.saved
                entry = state['versions']['1']
                self.assertEqual(entry['discovery']['reason'], 'empty')
                self.assertEqual(entry['discovery_attempts'], 5)
                self.assertEqual(entry['discovery_empty_at'], empty_at)
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertNotIn('discovery_transient_failures', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
        result = w.publish(package, folder, self.saved, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_publish_and_newversion_need_time_for_their_verification_reads(self):
        package, folder = self.package()
        with patch.object(w, 'time', wraps=w.time) as clock:
            clock.monotonic.return_value = 0
            with self.assertRaises(w.DeliveryBudgetExhausted):
                w.publish(package, folder, None, self.save, self.zenodo, drain_deadline=179)
            self.assertEqual(self.saved['versions']['1']['phase'], 'uploading')
            self.assertNotIn(('POST', '/deposit/depositions/1/actions/publish'), self.zenodo.calls)
            w.publish(package, folder, self.saved, self.save, self.zenodo, drain_deadline=180)
            self.assertEqual(self.saved['versions']['1']['phase'], 'published')
            second, directory = self.package(2)
            self.zenodo.calls.clear()
            with self.assertRaises(w.DeliveryBudgetExhausted):
                w.publish(second, directory, self.saved, self.save, self.zenodo, drain_deadline=449.999)
            self.assertNotIn('2', self.saved['versions'])
            self.assertEqual(self.zenodo.calls, [])

    def test_newversion_reconciles_all_four_reads_before_deferring_upload(self):
        state = self.deliver()
        package, folder = self.package(2)
        self.zenodo.calls.clear()
        original = self.zenodo.request
        parent = '/deposit/depositions/1'
        post = ('POST', parent + '/actions/newversion')

        def save(value):
            self.save(value)
            if value['versions']['2']['phase'] == 'creating':
                clock.monotonic.return_value += 1

        def slow(method, path, data=None):
            result = original(method, path, data)
            if (method, path) == post:
                # A draft response requires a parent GET. A malformed link on
                # that GET forces a fresh parent, draft and final parent check.
                result = copy.deepcopy(self.zenodo.records[2])
            elif self.zenodo.calls.count(('GET', parent)) == 1:
                result['links']['latest_draft'] = 'invalid'
            clock.monotonic.return_value += 89.9
            return result

        with (patch.object(w, 'time', wraps=w.time) as clock,
              patch.object(self.zenodo, 'request', side_effect=slow),
              self.assertRaises(w.DeliveryBudgetExhausted) as deferred):
            clock.monotonic.return_value = 0
            w.publish(package, folder, state, save, self.zenodo, drain_deadline=450)
        self.assertTrue(deferred.exception.acquired_draft)
        self.assertEqual(self.zenodo.calls, [post, ('GET', parent), ('GET', parent),
                                            ('GET', '/deposit/depositions/2'), ('GET', parent)])
        entry = self.saved['versions']['2']
        self.assertEqual((entry['record_id'], entry['phase']), (2, 'uploading'))
        result = w.publish(package, folder, self.saved, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['2']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(post), 1)

    def test_newversion_discovery_reserves_the_post_and_all_reconciliation_reads(self):
        package, folder, state = self.newversion_500_without_draft()
        self.zenodo.calls.clear()
        with patch.object(w, 'time', wraps=w.time) as clock:
            clock.monotonic.return_value = 0
            with patch.object(self, 'save') as save, self.assertRaises(w.DeliveryBudgetExhausted):
                w.publish(package, folder, state, save, self.zenodo, discover=True, drain_deadline=509.999)
            save.assert_not_called()
            self.assertEqual(self.zenodo.calls, [])
            with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                w.publish(package, folder, state, self.save, self.zenodo, discover=True, drain_deadline=510)
            self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'newversion_no_draft')

    def test_publish_verifies_the_post_even_when_the_checkpoint_takes_time(self):
        package, folder = self.package()
        original = self.zenodo.request
        path = '/deposit/depositions/1'
        post = ('POST', path + '/actions/publish')

        def save(value):
            self.save(value)
            if value['versions']['1']['phase'] == 'publishing':
                clock.monotonic.return_value += 5

        def slow(method, target, data=None):
            result = original(method, target, data)
            if (method, target) == post:
                clock.monotonic.return_value += 90
            return result

        with patch.object(w, 'time', wraps=w.time) as clock, patch.object(self.zenodo, 'request', side_effect=slow):
            clock.monotonic.return_value = 0
            w.publish(package, folder, None, save, self.zenodo, drain_deadline=180)
        self.assertEqual(self.saved['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls[-2:], [post, ('GET', path)])
        w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.assertEqual(self.zenodo.calls.count(post), 1)

    def test_deadline_preserves_candidate_and_requires_new_inventory_before_adoption(self):
        package, folder = self.package()
        for seconds, conflict in [(480, False), (60, True)]:
            with self.subTest(seconds=seconds):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00Z'
                row = self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
                original = self.zenodo.request
                clock = [0]

                def slow(method, path, data=None):
                    result = original(method, path, data)
                    if 'page=2' in path:
                        clock[0] = seconds
                    return result

                self.zenodo.request = slow
                with (patch.object(w, 'time', wraps=w.time) as time_port,
                      self.assertRaisesRegex(RuntimeError, 'needs_attention') as raised):
                    time_port.monotonic.side_effect = lambda: clock[0]
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True,
                              drain_deadline=seconds + 90 if conflict else None)
                self.assertEqual(raised.exception.zenodo_class, 'timeout')
                entry = self.saved['versions']['1']
                discovery = entry['discovery']
                self.assertEqual((discovery['reason'], discovery['status'], discovery['page']),
                                 ('deadline', 'draft', 2))
                self.assertEqual((discovery['candidate_id'], discovery['draft_candidates']), ('1', 1))
                self.assertEqual((entry['discovery_attempts'], entry['discovery_transient_failures']), (0, 1))
                self.assertTrue(entry['discovery_pending'])
                for key in ('record_id', 'creation_retry_attempted_at', 'discovery_empty_at'):
                    self.assertNotIn(key, entry)
                self.assertEqual(len(self.zenodo.calls), 2)
                self.assertIsNone(w._discovery_deadline.get())

                def changed_index(method, path, data=None):
                    result = original(method, path, data)
                    if '?' in path:
                        return [{**row, 'id': 2}] if conflict and 'page=1' in path else []
                    return result

                self.zenodo.request = changed_index
                self.zenodo.calls.clear()
                if conflict:
                    with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                        w.publish(package, folder, self.saved, self.save, self.zenodo, discover=True)
                    self.assertEqual(self.saved['versions']['1']['discovery']['reason'], 'ambiguous')
                    self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
                else:
                    w.publish(package, folder, self.saved, self.save, self.zenodo, discover=True)
                    self.assertEqual(self.saved['versions']['1']['phase'], 'published')
                    self.assertTrue(any('status=published' in path for _, path in self.zenodo.calls))
                self.assertEqual(self.zenodo.calls[0], ('GET', '/deposit/depositions/1'))
                self.assertIn('page=1', self.zenodo.calls[1][1])
                self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_retained_canary_lookup_shares_deadline_and_leaves_a_retryable_receipt(self):
        package, folder = self.package()
        gh = w.GitHub('synthetic')
        state = self.fence(package)
        with (patch.object(w.recording, 'run', side_effect=w.subprocess.TimeoutExpired('private', 60)) as run,
              patch.object(w, 'time', wraps=w.time) as clock,
              self.assertRaisesRegex(RuntimeError, 'needs_attention') as raised):
            clock.monotonic.return_value = 100
            w.publish(package, folder, state, self.save, self.zenodo, discover=True,
                      retained_states=gh.list_releases, drain_deadline=250)
        self.assertEqual(run.call_args.kwargs['timeout'], 60)
        self.assertEqual(raised.exception.zenodo_class, 'timeout')
        self.assertNotIn('private', str(raised.exception))
        entry = self.saved['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'deadline')
        self.assertEqual(entry['discovery_attempts'], 0)
        self.assertEqual(self.zenodo.calls, [])

    def test_endlessly_repeated_skipped_rows_still_hit_the_page_cap(self):
        package, folder = self.package()
        state = self.fence(package)
        row = {'id': 1, 'metadata': {}, 'submitted': True}
        def drifting(method, path, data=None):
            self.zenodo.calls.append((method, path))
            return [row]
        self.zenodo.request = drifting
        with self.assertRaises(RuntimeError):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'page_cap')
        self.assertEqual(entry['discovery']['duplicate_rows'], w.MAX_DISCOVERY_PAGES - 1)
        self.assertEqual(entry['discovery']['skipped_submitted'], 1)
        self.assertTrue(entry['discovery_pending'])
        self.assertNotIn('creation_retry_attempted_at', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_ambiguity_is_terminal_even_when_inventory_is_incomplete(self):
        package, folder = self.package()
        state = self.fence(package)
        for number in (1, 2):
            self.zenodo.record(number, w.zenodo_metadata(package['metadata']))
        with patch.object(w, 'MAX_DISCOVERY_PAGES', 1), self.assertRaises(RuntimeError):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'ambiguous')
        self.assertFalse(entry.get('discovery_pending'))
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_non_os_read_errors_are_pending_and_interruptions_propagate(self):
        from http.client import IncompleteRead
        package, folder = self.package()
        for error in (IncompleteRead(b''), KeyboardInterrupt()):
            with self.subTest(error=type(error).__name__):
                state = self.fence(package)
                with patch.object(self.zenodo, 'request', side_effect=error):
                    with self.assertRaises(KeyboardInterrupt if isinstance(error, KeyboardInterrupt) else RuntimeError):
                        w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                entry = self.saved['versions']['1']
                self.assertEqual(entry['discovery_attempts'], 0)
                if not isinstance(error, KeyboardInterrupt):
                    self.assertEqual(entry['discovery']['reason'], 'read_error')
                    self.assertEqual(entry['discovery']['error_class'], 'reset')
                    self.assertEqual(entry['discovery_transient_failures'], 1)
                    self.assertTrue(entry['discovery_pending'])

    def test_candidate_readback_disagreement_parks_without_writes(self):
        package, folder = self.package()
        for change in ('id', 'submitted', 'metadata', 'http'):
            with self.subTest(change=change):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
                original = self.zenodo.request
                def changed(method, path, data=None):
                    row = original(method, path, data)
                    if method == 'GET' and path == '/deposit/depositions/1':
                        if change == 'http':
                            raise w.ZenodoHTTPError('GET', 503)
                        row[change] = {'id': 2, 'submitted': None, 'metadata': None}[change]
                    return row
                self.zenodo.request = changed
                with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                self.assertEqual(self.saved['versions']['1']['phase'], 'needs_attention')
                entry = self.saved['versions']['1']
                self.assertEqual(entry['discovery']['reason'], {
                    'id': 'identity_mismatch', 'submitted': 'malformed',
                    'metadata': 'malformed', 'http': 'read_error'}[change])
                self.assertEqual(bool(entry.get('discovery_pending')), change != 'id')
                self.assertNotIn('record_id', self.saved['versions']['1'])
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_incomplete_inventory_discards_earlier_empty_witness(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1'].update(discovery_empty_at='2026-01-01T01:00:00+00:00', discovery_pending=True)
        self.zenodo.record(1, w.zenodo_metadata(metadata(2)))
        with patch.object(w, 'MAX_DISCOVERY_PAGES', 1), self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertNotIn('discovery_empty_at', self.saved['versions']['1'])
        self.assertTrue(self.saved['versions']['1']['discovery_pending'])
        self.assertEqual(self.saved['versions']['1']['discovery']['reason'], 'page_cap')
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_discovery_adopts_one_matching_draft_before_upload_and_publishes(self):
        package, folder = self.package()
        state = self.fence(package)
        self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
        original = self.zenodo.request
        before_writes = []
        def checked(method, path, data=None):
            if method != 'GET':
                before_writes.append(copy.deepcopy(self.saved['versions']['1']))
            return original(method, path, data)
        self.zenodo.request = checked
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['phase'], 'published')
        self.assertEqual(result['versions']['1']['record_id'], 1)
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)
        self.assertTrue(before_writes)
        self.assertTrue(all(entry.get('record_id') == 1 for entry in before_writes))

    def test_discovery_matches_normalized_title_and_ordered_creator_names(self):
        package, folder = self.package(title='An “example” – café’s theorem',
                                       creators=[{'name': 'Émilie O’Neil'}])
        state = self.fence(package)
        meta = w.zenodo_metadata(package['metadata'])
        meta['title'] = unicodedata.normalize('NFD', 'An "example" - café\'s theorem')
        meta['creators'][0]['name'] = unicodedata.normalize('NFD', "O'Neil, Émilie")
        self.zenodo.record(1, meta)
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['record_id'], 1)
        self.assertEqual(result['versions']['1']['phase'], 'published')
        self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_ambiguous_discovery_records_counts_and_never_writes_zenodo(self):
        package, folder = self.package()
        state = self.fence(package)
        for number in (1, 2):
            self.zenodo.record(number, w.zenodo_metadata(package['metadata']))
        with self.assertRaisesRegex(RuntimeError, 'needs_attention: draft_candidates=2'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['1']
        self.assertEqual(entry['phase'], 'needs_attention')
        self.assertEqual(entry['discovery'], {'draft_candidates': 2, 'published_candidates': 0, 'pages': 2,
                                              'skipped_submitted': 0, 'reason': 'ambiguous'})
        self.assertFalse(entry.get('discovery_pending'))
        self.assertNotIn('record_id', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_empty_discovery_creates_once_and_recovers_crash_before_identity_save(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        class Crash(BaseException):
            pass
        def crash_after_create(value):
            if value['versions']['1'].get('record_id'):
                raise Crash()
            self.save(value)
        with self.assertRaises(Crash):
            w.publish(package, folder, state, crash_after_create, self.zenodo, discover=True)
        self.assertIn('creation_retry_attempted_at', self.saved['versions']['1'])
        self.assertNotIn('record_id', self.saved['versions']['1'])
        result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_retry_marker_prevents_second_create_when_response_and_inventory_are_empty(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        original = self.zenodo.request
        before_creates = []
        def lost_create(method, path, data=None):
            if method == 'POST' and path == '/deposit/depositions':
                before_creates.append(copy.deepcopy(self.saved['versions']['1']))
                self.zenodo.calls.append((method, path))
                raise TimeoutError('Synthetic uncertain response')
            return original(method, path, data)
        self.zenodo.request = lost_create
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(len(before_creates), 1)
        self.assertIn('creation_retry_attempted_at', before_creates[0])
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        entry = self.saved['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'retry_consumed')
        self.assertTrue(entry['discovery_pending'])
        # A later visible draft is still adoptable after the retry was consumed.
        self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
        result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_recovery_marker_must_save_before_retry_create(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        def failed_save(value):
            if value['versions']['1'].get('creation_retry_attempted_at'):
                raise RuntimeError('Synthetic receipt failure')
            self.save(value)
        with self.assertRaisesRegex(RuntimeError, 'receipt failure'):
            w.publish(package, folder, state, failed_save, self.zenodo, discover=True)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_rejected_recovery_post_retains_reason_and_never_recreates(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        original = self.zenodo.request
        def rejected(method, path, data=None):
            if method == 'POST':
                self.zenodo.calls.append((method, path))
                raise w.ZenodoHTTPError('POST', 403)
            return original(method, path, data)
        self.zenodo.request = rejected
        with self.assertRaises(w.ZenodoHTTPError):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['1']
        marker = entry['creation_retry_attempted_at']
        self.assertEqual(entry['discovery']['reason'], 'retry_consumed')
        self.assertTrue(entry['discovery_pending'])
        with self.assertRaises(RuntimeError):
            w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(self.saved['versions']['1']['creation_retry_attempted_at'], marker)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def published_candidate(self, package, folder, number=1):
        record = self.zenodo.record(number, w.zenodo_metadata(package['metadata']))
        record.update(submitted=True, doi=f'10.5281/zenodo.{number}', conceptdoi='10.5281/zenodo.100')
        record['metadata']['publication_date'] = '2026-01-01'
        record['files'] = [{'filename': name, 'checksum': 'md5:' + hashlib.md5((folder / name).read_bytes()).hexdigest()}
                           for name in package['files']]
        return record

    def discovery_listings(self, drafts, published):
        """Freeze synthetic index rows independently of direct record readback."""
        listings = copy.deepcopy({'draft': drafts, 'published': published})
        original = self.zenodo.request
        def listed(method, path, data=None):
            if method == 'GET' and '?' in path:
                self.zenodo.calls.append((method, path))
                query = parse_qs(urlsplit(path).query)
                size, page = int(query['size'][0]), int(query['page'][0])
                return copy.deepcopy(listings[query['status'][0]][(page - 1) * size:page * size])
            return original(method, path, data)
        self.zenodo.request = listed

    def test_submitted_draft_listing_row_is_verified_across_spaced_runs(self):
        package, folder = self.package(creators=[{'name': 'Example, A.', 'affiliation': 'Sample University'}])
        for mismatch in (None, 'checksum', 'affiliation', 'license', 'doi', 'submitted', 'identity'):
            with self.subTest(mismatch=mismatch):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                record = self.published_candidate(package, folder)
                self.discovery_listings([record], [])
                if mismatch == 'checksum':
                    record['files'][0]['checksum'] = 'md5:bad'
                elif mismatch == 'affiliation':
                    record['metadata']['creators'][0]['affiliation'] = 'Other University'
                elif mismatch == 'license':
                    record['metadata']['license'] = 'other'
                elif mismatch == 'doi':
                    record.pop('doi')
                elif mismatch == 'submitted':
                    record['submitted'] = False
                elif mismatch == 'identity':
                    record['metadata']['keywords'] = ['trureturing-note:other-example']
                for stamp in ('2026-02-01T00:00:00+00:00', '2026-02-01T01:00:00+00:00'):
                    with patch.object(w, 'now', return_value=stamp):
                        try:
                            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                        except RuntimeError:
                            pass
                    state = copy.deepcopy(self.saved)
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
                self.assertIn(('GET', '/deposit/depositions/1'), self.zenodo.calls)
                entry = state['versions']['1']
                self.assertNotIn('discovery_empty_at', entry)
                self.assertNotIn('creation_retry_attempted_at', entry)
                self.assertFalse(entry.get('discovery_pending'))
                if mismatch is None:
                    self.assertEqual((entry['phase'], entry['record_id'], entry['doi']),
                                     ('published', 1, '10.5281/zenodo.1'))
                    self.assertEqual(entry['discovery']['published_candidates'], 1)
                else:
                    self.assertEqual(entry['phase'], 'needs_attention')
                    self.assertEqual(entry['discovery']['reason'], 'verification')
                    self.assertNotIn('record_id', entry)

    def test_published_and_draft_candidates_are_terminal_ambiguous_in_either_listing(self):
        package, folder = self.package()
        for published_status in ('draft', 'published'):
            for draft_status in ('draft', 'published'):
                with self.subTest(published_status=published_status, draft_status=draft_status):
                    self.zenodo = FakeZenodo()
                    state = self.fence(package)
                    published = self.published_candidate(package, folder)
                    draft = self.zenodo.record(2, w.zenodo_metadata(package['metadata']))
                    listings = {'draft': [], 'published': []}
                    listings[published_status].append(published)
                    listings[draft_status].append(draft)
                    self.discovery_listings(listings['draft'], listings['published'])
                    with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                        w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                    entry = self.saved['versions']['1']
                    self.assertEqual(entry['discovery']['reason'], 'ambiguous')
                    self.assertEqual((entry['discovery']['draft_candidates'],
                                      entry['discovery']['published_candidates']), (1, 1))
                    self.assertFalse(entry.get('discovery_pending'))
                    self.assertNotIn('record_id', entry)
                    self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
                    self.assertFalse(self.zenodo.records[2]['submitted'])

    def test_unsubmitted_published_listing_row_is_a_deduplicated_draft_candidate(self):
        package, folder = self.package()
        for both_listings in (False, True):
            with self.subTest(both_listings=both_listings):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                draft = self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
                self.discovery_listings([draft] if both_listings else [], [{**draft, 'id': '1'}])
                result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                entry = result['versions']['1']
                self.assertEqual((entry['phase'], entry['record_id']), ('published', 1))
                self.assertEqual(entry['discovery']['draft_candidates'], 1)
                self.assertEqual(entry['discovery']['skipped_submitted'], 0)
                self.assertNotIn(('POST', '/deposit/depositions'), self.zenodo.calls)

    def test_submitted_candidates_are_deduplicated_across_listings(self):
        package, folder = self.package()
        state = self.fence(package)
        record = self.published_candidate(package, folder)
        self.discovery_listings([record], [{**record, 'id': '1'}])
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = result['versions']['1']
        self.assertEqual((entry['phase'], entry['record_id']), ('published', 1))
        self.assertEqual(entry['discovery']['published_candidates'], 1)
        self.assertEqual(entry['discovery']['skipped_submitted'], 0)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_submitted_draft_listing_candidate_must_retain_prior_concept(self):
        previous = copy.deepcopy(self.deliver()['versions']['1'])
        package, folder = self.package(2)
        for same_concept in (True, False):
            with self.subTest(same_concept=same_concept):
                self.zenodo.request = FakeZenodo.request.__get__(self.zenodo)
                state = self.fence(package)
                state['versions']['1'] = copy.deepcopy(previous)
                record = self.published_candidate(package, folder, 2)
                if not same_concept:
                    record['conceptdoi'] = '10.5281/zenodo.200'
                self.discovery_listings([record], [])
                self.zenodo.calls.clear()
                if same_concept:
                    result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                    self.assertEqual(result['versions']['2']['record_id'], 2)
                else:
                    with self.assertRaises(RuntimeError):
                        w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                    self.assertEqual(self.saved['versions']['2']['discovery']['reason'], 'identity_mismatch')
                    self.assertNotIn('record_id', self.saved['versions']['2'])
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_direct_latest_draft_cannot_bypass_a_matching_publication(self):
        previous = copy.deepcopy(self.deliver()['versions']['1'])
        package, folder = self.package(2)
        state = self.fence(package)
        state['versions']['1'] = previous
        draft = self.zenodo.record(2, w.zenodo_metadata(metadata(1)))
        draft['conceptrecid'] = self.zenodo.records[1]['conceptrecid']
        self.zenodo.records[1]['links']['latest_draft'] = draft['links']['latest_draft']
        record = self.published_candidate(package, folder, 3)
        self.discovery_listings([record], [])
        self.zenodo.calls.clear()
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['2']
        self.assertEqual(entry['discovery']['reason'], 'ambiguous')
        self.assertNotIn('record_id', entry)
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_interrupted_manual_terminal_discovery_is_not_legacy(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1'].update(phase='needs_attention', discovery={'reason': 'ambiguous'})
        with patch.object(self.zenodo, 'request', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['1']
        self.assertEqual(entry['phase'], 'needs_attention')
        self.assertEqual(entry['discovery']['reason'], 'running')
        self.assertEqual(entry['discovery']['previous_reason'], 'ambiguous')
        self.assertFalse(w.pending_creation_discovery(entry))
        self.assertTrue(w.pending_creation_discovery({'phase': 'needs_attention', 'discovery': {}}))
        self.assertFalse(w.pending_creation_discovery({'phase': 'needs_attention', 'discovery': {'reason': None}}))

    def test_interrupted_retryable_discovery_remains_schedulable(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1'].update(phase='needs_attention', discovery={
            'draft_candidates': 0, 'published_candidates': 0, 'pages': 1,
            'reason': 'page_cap'}, discovery_pending=True)
        with patch.object(self.zenodo, 'request', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        entry = self.saved['versions']['1']
        self.assertEqual(entry['discovery']['reason'], 'running')
        self.assertEqual(entry['discovery']['previous_reason'], 'page_cap')
        self.assertTrue(entry['discovery_pending'])
        self.assertTrue(w.pending_creation_discovery(entry))

    def test_discovery_records_matching_verified_publication_without_writes(self):
        package, folder = self.package()
        state = self.fence(package)
        self.published_candidate(package, folder)
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['phase'], 'published')
        self.assertEqual(result['versions']['1']['doi'], '10.5281/zenodo.1')
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_published_candidate_must_pass_all_metadata_and_checksums(self):
        package, folder = self.package(creators=[{'name': 'Example, A.', 'affiliation': 'Sample University'}])
        for mismatch in ('checksum', 'affiliation', 'license'):
            with self.subTest(mismatch=mismatch):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                record = self.published_candidate(package, folder)
                if mismatch == 'checksum':
                    record['files'][0]['checksum'] = 'md5:bad'
                elif mismatch == 'affiliation':
                    record['metadata']['creators'][0]['affiliation'] = 'Other University'
                else:
                    record['metadata']['license'] = 'other'
                with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                self.assertEqual(self.saved['versions']['1']['discovery']['reason'], 'verification')
                self.assertFalse(self.saved['versions']['1'].get('discovery_pending'))
                self.assertNotIn('record_id', self.saved['versions']['1'])
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_published_discovery_retains_the_existing_concept(self):
        prior_state = copy.deepcopy(self.deliver())
        package, folder = self.package(2)
        for same_concept in (True, False):
            with self.subTest(same_concept=same_concept):
                state = self.fence(package)
                state['versions']['1'] = copy.deepcopy(prior_state['versions']['1'])
                record = self.published_candidate(package, folder, 2)
                if not same_concept:
                    record['conceptdoi'] = '10.5281/zenodo.200'
                self.zenodo.calls.clear()
                if same_concept:
                    result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                    self.assertEqual(result['versions']['2']['phase'], 'published')
                else:
                    with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
                        w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                    self.assertNotIn('record_id', self.saved['versions']['2'])
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_multiple_published_candidates_never_allow_create_or_adoption(self):
        package, folder = self.package()
        state = self.fence(package)
        for number in (1, 2):
            self.published_candidate(package, folder, number)
        with self.assertRaisesRegex(RuntimeError, 'published_candidates=2'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertNotIn('record_id', self.saved['versions']['1'])
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_discovery_ignores_a_draft_for_another_revision(self):
        package, folder = self.package()
        state = self.fence(package)
        state['versions']['1']['discovery_empty_at'] = '2026-01-01T01:00:00+00:00'
        self.zenodo.record(1, w.zenodo_metadata(metadata(2)))
        result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['record_id'], 2)
        self.assertFalse(self.zenodo.records[1]['submitted'])
        self.assertEqual(self.zenodo.records[1]['metadata']['version'], '2')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_discovery_follows_numbered_pages_before_adopting(self):
        package, folder = self.package()
        state = self.fence(package)
        self.zenodo.record(1, w.zenodo_metadata(metadata(2)))
        self.zenodo.record(2, w.zenodo_metadata(package['metadata']))
        with patch.object(w, 'DEPOSITION_PAGE_SIZE', 1):
            result = w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['1']['record_id'], 2)
        listings = [parse_qs(urlsplit(path).query) for method, path in self.zenodo.calls if '?' in path]
        self.assertEqual([(row['status'], row['page']) for row in listings],
                         [(['draft'], ['1']), (['draft'], ['2']), (['draft'], ['3']), (['published'], ['1'])])
        self.assertTrue(all(row['all_versions'] == ['true'] for row in listings))

    def test_discovery_page_cap_is_independent_for_published_inventory(self):
        package, folder = self.package()
        state = self.fence(package)
        def full_inventory(method, path, data=None):
            self.zenodo.calls.append((method, path))
            query = parse_qs(urlsplit(path).query)
            if query['status'] == ['draft']:
                return []
            page, size = int(query['page'][0]), int(query['size'][0])
            return [{'id': page * size + i, 'metadata': w.zenodo_metadata(metadata(2)), 'submitted': True}
                    for i in range(size)]
        self.zenodo.request = full_inventory
        with self.assertRaisesRegex(RuntimeError, 'needs_attention'):
            w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(len(self.zenodo.calls), w.MAX_DISCOVERY_PAGES + 1)
        self.assertEqual(self.saved['versions']['1']['discovery']['pages'], w.MAX_DISCOVERY_PAGES + 1)
        self.assertNotIn('creation_retry_attempted_at', self.saved['versions']['1'])
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))
        self.assertTrue(all(int(parse_qs(urlsplit(path).query)['size'][0]) <= 100
                            for method, path in self.zenodo.calls))

    def test_one_draft_at_the_page_cap_cannot_establish_uniqueness(self):
        package, folder = self.package()
        state = self.fence(package)
        self.zenodo.record(1, w.zenodo_metadata(package['metadata']))
        with patch.object(w, 'DEPOSITION_PAGE_SIZE', 1), patch.object(w, 'MAX_DISCOVERY_PAGES', 1):
            with self.assertRaisesRegex(RuntimeError, 'draft_candidates=1'):
                w.publish(package, folder, state, self.save, self.zenodo, discover=True)
        self.assertEqual(len(self.zenodo.calls), 1)
        self.assertNotIn('record_id', self.saved['versions']['1'])
        self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_failed_or_unstable_inventory_never_authorizes_creation(self):
        package, folder = self.package()
        for failure in ('http', 'malformed', 'duplicate'):
            with self.subTest(failure=failure):
                self.zenodo = FakeZenodo()
                state = self.fence(package)
                def inventory(method, path, data=None):
                    self.zenodo.calls.append((method, path))
                    if failure == 'http':
                        raise w.ZenodoHTTPError('GET', 503)
                    if failure == 'malformed':
                        return {'unexpected': []}
                    return [{'id': 1, 'metadata': w.zenodo_metadata(package['metadata']), 'submitted': False}] * 100
                self.zenodo.request = inventory
                with self.assertRaises((ValueError, RuntimeError)):
                    w.publish(package, folder, state, self.save, self.zenodo, discover=True)
                self.assertNotIn('creation_retry_attempted_at', self.saved['versions']['1'])
                self.assertTrue(all(method == 'GET' for method, _ in self.zenodo.calls))

    def test_uncertain_newversion_with_inherited_metadata_does_not_create_again(self):
        self.deliver()
        package, folder = self.package(2)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        result = w.publish(package, folder, copy.deepcopy(self.saved), self.save, self.zenodo, discover=True)
        self.assertEqual(result['versions']['2']['record_id'], 2)
        self.assertEqual(result['versions']['2']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    def test_lost_publish_response_recovers_published_record(self):
        package, folder = self.package()
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/publish')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        state = w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.assertEqual(state['versions']['1']['phase'], 'published')
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/publish')), 1)

    def interrupted_first_draft(self):
        package, folder = self.package()
        self.zenodo.fail_upload = TimeoutError()
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        entry, = self.saved['versions'].values()
        self.assertEqual(entry['phase'], 'uploading')
        self.zenodo.calls.clear()
        return package, folder, self.zenodo.records[entry['record_id']]

    def test_upload_interruption_reuses_same_draft(self):
        package, folder, draft = self.interrupted_first_draft()
        w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.assertTrue(draft['submitted'])
        self.assertEqual(len(self.zenodo.records), 1)

    def test_zenodo_request_class_uses_only_method_and_path_shape(self):
        digits = ''.join(map(str, reversed(range(10))))
        base = '/deposit/depositions'
        draft = f'{base}/{digits}'
        bucket = f'https://example.invalid/api/files/b-{digits}/artifact%20{digits}?key={digits}'
        for method, path, expected in [
                ('PUT', draft, 'deposition-metadata'),
                ('DELETE', draft + '/files/' + digits, 'deposition-file-delete'),
                ('PUT', bucket, 'bucket-file'),
                ('POST', draft + '/actions/publish', 'publish'),
                ('POST', '/api' + draft + '/actions/newversion', 'newversion'),
                ('POST', base, 'create'),
                ('GET', base + '?page=' + digits, 'read'),
                ('GET', self.zenodo.base + draft, 'read'),
                ('PUT', draft + '/actions/publish', 'other'),
                ('POST', bucket, 'other'),
                ('DELETE', draft + '?next=/files/' + digits, 'other')]:
            with self.subTest(method=method, expected=expected):
                label = w.zenodo_request_class(method, path)
                self.assertEqual(label, expected)
                self.assertNotRegex(label, r'\d')
                error = w.ZenodoHTTPError(method, 504)
                with (patch.object(self.zenodo, 'request', side_effect=error),
                      self.assertRaises(w.ZenodoHTTPError) as raised):
                    w.publication_request(self.zenodo, method, path)
                self.assertIs(raised.exception, error)
                self.assertEqual(error.zenodo_request, expected)

    def test_metadata_put_504_reads_back_new_version_before_replacing_inherited_files(self):
        self.deliver()
        self.zenodo.calls.clear()
        original = self.zenodo.request

        def applied(method, path, data=None):
            result = original(method, path, data)
            if method == 'PUT' and isinstance(data, dict):
                raise w.ZenodoHTTPError(method, 504)
            return result

        with patch.object(self.zenodo, 'request', side_effect=applied):
            state = self.deliver(2)
        entry = state['versions']['2']
        self.assertEqual(entry['phase'], 'published')
        draft = f"/deposit/depositions/{entry['record_id']}"
        calls = self.zenodo.calls
        self.assertEqual(calls.count(('PUT', draft)), 1)
        index = calls.index(('PUT', draft))
        self.assertEqual(calls[index + 1], ('GET', draft))
        self.assertEqual([method for method, _ in calls[index + 2:]],
                         ['DELETE', 'DELETE', 'PUT', 'PUT', 'GET', 'POST', 'GET'])

    def test_unapplied_metadata_put_cannot_confirm_an_older_first_draft(self):
        created, retried = date(2026, 11, 1), date(2026, 11, 3)
        with patch.object(w, 'date', wraps=date) as clock:
            clock.today.return_value = created
            package, folder, draft = self.interrupted_first_draft()
            receipt = copy.deepcopy(self.saved)
            self.assertEqual(draft['metadata']['publication_date'], created.isoformat())
            path = f"/deposit/depositions/{draft['id']}"

            clock.today.return_value = retried
            for error in (w.ZenodoHTTPError('PUT', 504), TimeoutError()):
                with self.subTest(error=type(error).__name__):
                    self.save(receipt)
                    zenodo = copy.deepcopy(self.zenodo)
                    zenodo.fail_metadata = error
                    with (patch.object(zenodo, 'request', wraps=zenodo.request) as send,
                          self.assertRaises(type(error)) as raised):
                        w.publish(package, folder, self.saved, self.save, zenodo)
                    self.assertIs(raised.exception, error)
                    self.assertEqual(error.zenodo_request, 'deposition-metadata')
                    self.assertEqual(zenodo.calls, [('GET', path), ('PUT', path), ('GET', path)])
                    sent = send.call_args_list[1].args[2]['metadata']
                    self.assertEqual(sent['publication_date'], retried.isoformat())
                    self.assertEqual(zenodo.records, self.zenodo.records)
                    self.assertEqual(self.saved, receipt)

    def test_unapplied_metadata_put_rejects_a_single_stale_field(self):
        clock = self.enterContext(patch.object(w, 'date', wraps=date))
        clock.today.return_value = date(2026, 11, 1)
        package, folder, draft = self.interrupted_first_draft()
        receipt = copy.deepcopy(self.saved)
        expected = draft['metadata']
        cases = [('description', expected['description'] + ' '),
                 ('keywords', expected['keywords'][1:]),
                 ('related_identifiers', []),
                 ('creators', [{**expected['creators'][0], 'affiliation': 'stale'}]),
                 ('publication_date', None),
                 ('prereserve_doi', {}),
                 ('prereserve_doi', {'doi': True}),
                 ('prereserve_doi', {**expected['prereserve_doi'], 'recid': draft['id'] + 1})]
        for index, (field, stale) in enumerate(cases):
            with self.subTest(field=field, case=index):
                self.save(receipt)
                zenodo = copy.deepcopy(self.zenodo)
                record = zenodo.records[draft['id']]
                if stale is None:
                    del record['metadata'][field]
                else:
                    record['metadata'][field] = stale
                w.check_remote_metadata(record, package['metadata'])
                error = w.ZenodoHTTPError('PUT', 504)
                zenodo.fail_metadata = error
                with self.assertRaises(w.ZenodoHTTPError) as raised:
                    w.publish(package, folder, self.saved, self.save, zenodo)
                self.assertIs(raised.exception, error)
                self.assertEqual(error.zenodo_request, 'deposition-metadata')
                self.assertEqual(self.saved, receipt)
                self.assertFalse(record['submitted'])
                self.assertEqual([method for method, _ in zenodo.calls], ['GET', 'PUT', 'GET'])

    def test_metadata_readback_after_midnight_uses_sent_date_and_normalized_text(self):
        package, folder = self.package(title='An example – proof', abstract='A < B & B < C')
        original = self.zenodo.request

        def applied(method, path, data=None):
            result = original(method, path, data)
            if method == 'PUT' and isinstance(data, dict):
                clock.today.return_value = date(2026, 11, 2)
                draft, = self.zenodo.records.values()
                actual = draft['metadata']
                actual['title'] = actual['title'].replace('–', '-')
                creator, = actual['creators']
                family, given = creator['name'].split(', ')
                creator['name'] = f'{given} {family}'
                raise w.ZenodoHTTPError(method, 504)
            return result

        with (patch.object(w, 'date', wraps=date) as clock,
              patch.object(self.zenodo, 'request', side_effect=applied)):
            clock.today.return_value = date(2026, 11, 1)
            state = w.publish(package, folder, None, self.save, self.zenodo, reserve_only=True)
        entry, = state['versions'].values()
        self.assertEqual(entry['phase'], 'doi-reserved')
        self.assertEqual(self.zenodo.records[entry['record_id']]['metadata']['publication_date'], '2026-11-01')
        self.assertEqual([method for method, _ in self.zenodo.calls],
                         ['POST', 'GET', 'PUT', 'GET', 'PUT', 'PUT', 'GET'])

    def test_bucket_put_504_reads_back_each_checksum_before_the_full_inventory(self):
        package, folder = self.package()
        original = self.zenodo.request

        def applied(method, path, data=None):
            result = original(method, path, data)
            if method == 'PUT' and isinstance(data, bytes):
                record, = self.zenodo.records.values()
                if len(record['files']) == 1:
                    record['files'][0]['checksum'] = 'md5:' + result['checksum']
                raise w.ZenodoHTTPError(method, 504)
            return result

        with patch.object(self.zenodo, 'request', side_effect=applied):
            state = w.publish(package, folder, None, self.save, self.zenodo)
        entry, = state['versions'].values()
        self.assertEqual(entry['phase'], 'published')
        draft = f"/deposit/depositions/{entry['record_id']}"
        self.assertEqual([method for method, _ in self.zenodo.calls],
                         ['POST', 'GET', 'PUT', 'PUT', 'GET', 'PUT', 'GET', 'GET', 'POST', 'GET'])
        self.assertTrue(all(path == draft for method, path in self.zenodo.calls if method == 'GET'))

    def test_unapplied_bucket_put_preserves_the_exception_and_delivery_receipt(self):
        package, folder = self.package()
        error = w.ZenodoHTTPError('PUT', 504)
        self.zenodo.fail_upload = error
        with self.assertRaises(w.ZenodoHTTPError) as raised:
            w.publish(package, folder, None, self.save, self.zenodo)
        self.assertIs(raised.exception, error)
        self.assertEqual(str(error), 'Zenodo PUT returned HTTP 504; retained the receipt for recovery')
        self.assertEqual(error.zenodo_request, 'bucket-file')
        entry, = self.saved['versions'].values()
        self.assertEqual(entry['phase'], 'uploading')
        self.assertIn(entry['record_id'], self.zenodo.records)
        self.assertEqual([method for method, _ in self.zenodo.calls], ['POST', 'GET', 'PUT', 'PUT', 'GET'])

        gh = FakeGitHub()
        tag = w.tag_for(self.saved['id'])
        gh.create(tag, package['metadata']['title'])
        gh.save_state(tag, self.saved)
        row = {'id': self.saved['id'], 'request': 'synthetic',
               'operation': {'action': 'publish', 'revision': package['metadata']['revision']}}
        service.mark_delivery(gh, row, 'failed', raised.exception)
        saved = w.release_state(gh.release(tag), self.saved['id'])
        body = w.recovery_policy('outreach.receipt-state.v1', state=saved)['body']
        self.assertEqual(json.loads(body), saved)
        self.assertEqual(saved['versions'], self.saved['versions'])
        delivery, = saved['deliveries'].values()
        self.assertEqual(delivery['error'], str(error))
        self.assertEqual(delivery['zenodo_class'], 504)
        self.assertEqual(delivery['zenodo_request'], 'bucket-file')
        self.assertEqual(delivery['zenodo_record_id'], entry['record_id'])
        self.assertEqual(delivery['zenodo_transient_failures'], 1)

    def test_ambiguous_put_readback_requires_matching_evidence_on_the_same_draft(self):
        package, folder = self.package()
        for mismatch in ('metadata', 'checksum', 'filename', 'id', 'submitted'):
            with self.subTest(mismatch=mismatch):
                zenodo = FakeZenodo()
                error = w.ZenodoHTTPError('PUT', 504)
                original = zenodo.request
                bucket = mismatch in ('checksum', 'filename')

                def unconfirmed(method, path, data=None):
                    result = original(method, path, data)
                    if method == 'PUT' and isinstance(data, bytes) == bucket:
                        record, = zenodo.records.values()
                        if bucket:
                            record['files'][0][mismatch] = 'different'
                        elif mismatch == 'metadata':
                            record['metadata']['license'] = 'different'
                        elif mismatch == 'id':
                            record['id'] += 1
                        else:
                            record['submitted'] = True
                        raise error
                    return result

                with (patch.object(zenodo, 'request', side_effect=unconfirmed),
                      self.assertRaises(w.ZenodoHTTPError) as raised):
                    w.publish(package, folder, None, self.save, zenodo)
                self.assertIs(raised.exception, error)
                self.assertEqual(error.zenodo_request, 'bucket-file' if bucket else 'deposition-metadata')
                self.assertEqual([method for method, _ in zenodo.calls],
                                 ['POST', 'GET', 'PUT'] + (['PUT'] if bucket else []) + ['GET'])

    def test_gateway_error_and_transport_timeouts_can_confirm_applied_uploads(self):
        package, folder = self.package()
        failures = [w.ZenodoHTTPError('PUT', 502), TimeoutError(), URLError(TimeoutError())]
        original = self.zenodo.request

        def interrupted(method, path, data=None):
            result = original(method, path, data)
            if method == 'PUT':
                raise failures.pop(0)
            return result

        with patch.object(self.zenodo, 'request', side_effect=interrupted):
            state = w.publish(package, folder, None, self.save, self.zenodo)
        self.assertIn('publication', state)
        self.assertEqual(failures, [])
        self.assertEqual([method for method, _ in self.zenodo.calls],
                         ['POST', 'GET', 'PUT', 'GET', 'PUT', 'GET', 'PUT', 'GET', 'GET', 'POST', 'GET'])

    def test_put_readback_respects_the_drain_deadline_and_preserves_the_put_error(self):
        package, folder = self.package()
        original = self.zenodo.request
        error = w.ZenodoHTTPError('PUT', 504)

        def slow(method, path, data=None):
            result = original(method, path, data)
            if method == 'PUT':
                clock.monotonic.return_value = 11
                raise error
            return result

        with (patch.object(w, 'time', wraps=w.time) as clock,
              patch.object(self.zenodo, 'request', side_effect=slow),
              self.assertRaises(w.ZenodoHTTPError) as raised):
            clock.monotonic.return_value = 0
            w.publish(package, folder, None, self.save, self.zenodo, drain_deadline=100)
        self.assertIs(raised.exception, error)
        self.assertEqual([method for method, _ in self.zenodo.calls], ['POST', 'GET', 'PUT'])

    def test_failed_readback_is_one_http_get_and_does_not_replace_the_put_error(self):
        package, folder = self.package()
        run = service.ZenodoRun(FakeGitHub(), w.Zenodo('synthetic'))
        draft = self.zenodo.record(len(self.zenodo.records) + 1, w.zenodo_metadata(package['metadata']))
        replies = [io.BytesIO(w.encode(draft)), io.BytesIO(w.encode(draft)),
                   HTTPError(run.base, 504, 'gateway', {}, io.BytesIO()),
                   HTTPError(run.base, 502, 'gateway', {}, io.BytesIO())]
        with (patch.object(w.recording, 'open', side_effect=replies) as send,
              patch.object(w, 'time', wraps=w.time),
              patch.object(w.time, 'sleep') as pause,
              self.assertRaises(w.ZenodoHTTPError) as raised):
            w.publish(package, folder, None, self.save, run)
        self.assertEqual(raised.exception.code, 504)
        self.assertEqual(raised.exception.zenodo_request, 'deposition-metadata')
        requests = [call.args[2] for call in send.call_args_list]
        self.assertEqual([req.get_method() for req in requests], ['POST', 'GET', 'PUT', 'GET'])
        self.assertEqual(requests[-1].full_url, requests[-2].full_url)
        pause.assert_not_called()
        self.assertFalse(w._zenodo_probe.get())

    def test_other_upload_errors_and_post_failures_never_read_back_inline(self):
        package, folder = self.package()
        for stage, error in [('create', w.ZenodoHTTPError('POST', 504)),
                             ('publish', w.ZenodoHTTPError('POST', 502)),
                             ('deposition-metadata', w.ZenodoHTTPError('PUT', 503)),
                             ('bucket-file', w.ZenodoHTTPError('PUT', 429)),
                             ('bucket-file', ConnectionResetError())]:
            with self.subTest(stage=stage, error=type(error).__name__):
                zenodo = FakeZenodo()
                original = zenodo.request

                def interrupted(method, path, data=None):
                    result = original(method, path, data)
                    if w.zenodo_request_class(method, path) == stage:
                        raise error
                    return result

                with (patch.object(zenodo, 'request', side_effect=interrupted),
                      self.assertRaises(type(error)) as raised):
                    w.publish(package, folder, None, self.save, zenodo)
                self.assertIs(raised.exception, error)
                self.assertEqual(error.zenodo_request, stage)
                self.assertEqual(w.zenodo_request_class(*zenodo.calls[-1]), stage)

    def test_metadata_normalizes_only_title_and_creator_punctuation_and_nfc(self):
        note = {**metadata(), 'title': 'Döring’s “example” – café',
                'creators': [{'name': 'O’Neil, Émilie', 'affiliation': 'Université – A', 'orcid': '0000-0001'}]}
        original = copy.deepcopy(note)
        expected = w.zenodo_metadata(note)
        self.assertEqual(expected['title'], note['title'])
        self.assertEqual(expected['creators'], note['creators'])
        for title, name in (("Döring's \"example\" - café", "O'Neil, Émilie"),
                            (unicodedata.normalize('NFD', note['title']),
                             unicodedata.normalize('NFD', note['creators'][0]['name']))):
            with self.subTest(title=title):
                actual = copy.deepcopy(expected)
                actual['title'], actual['creators'][0]['name'] = title, name
                w.check_remote_metadata({'metadata': actual}, note)
        self.assertEqual(note, original)

    def test_null_remote_title_is_a_metadata_mismatch(self):
        note = metadata()
        actual = {**w.zenodo_metadata(note), 'title': None}
        with self.assertRaisesRegex(ValueError, 'metadata differs'):
            w.check_remote_metadata({'metadata': actual}, note)

    def test_metadata_real_differences_remain_errors(self):
        note = {**metadata(), 'title': 'An author’s café – theorem',
                'creators': [{'name': 'O’Neil, Émilie', 'affiliation': 'Université – A', 'orcid': '0000-0001'}]}
        for key, value in (('title', "An author's cafe - theorem"), ('version', '2'),
                           ('license', 'cc0-1.0'), ('upload_type', 'dataset'),
                           ('publication_type', 'article'), ('access_right', 'closed')):
            with self.subTest(key=key):
                actual = {**w.zenodo_metadata(note), key: value}
                with self.assertRaisesRegex(ValueError, 'metadata differs'):
                    w.check_remote_metadata({'metadata': actual}, note)
        for key, value in (('name', "O'Neill, Émilie"), ('affiliation', 'Université - A'), ('orcid', '0000-0002')):
            with self.subTest(creator=key):
                actual = w.zenodo_metadata(note)
                actual['creators'][0][key] = value
                with self.assertRaisesRegex(ValueError, 'metadata differs'):
                    w.check_remote_metadata({'metadata': actual}, note)

    def test_creation_and_update_preserve_metadata_and_accept_remote_nfd(self):
        package, folder = self.package(title=unicodedata.normalize('NFD', 'An author’s café – “theorem”'),
                                       creators=[{'name': unicodedata.normalize('NFD', 'O’Neil, Émilie')},
                                                 {'name': 'Anne–Marie Example'}])
        sent = []
        original = self.zenodo.request
        def transformed(method, path, data=None):
            if isinstance(data, dict) and 'metadata' in data:
                sent.append(copy.deepcopy(data['metadata']))
            result = original(method, path, data)
            if method == 'GET':
                result['metadata']['title'] = unicodedata.normalize('NFD', result['metadata']['title'])
                result['metadata']['creators'][0]['name'] = unicodedata.normalize('NFD', result['metadata']['creators'][0]['name'])
            return result
        self.zenodo.request = transformed
        state = w.publish(package, folder, None, self.save, self.zenodo)
        self.assertEqual(state['versions']['1']['phase'], 'published')
        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[0], sent[1])
        self.assertEqual(sent[0]['title'], package['metadata']['title'])
        self.assertEqual(sent[0]['creators'], [{'name': package['metadata']['creators'][0]['name']},
                                              {'name': 'Example, Anne–Marie'}])
        self.assertEqual(state['publication']['title'], package['metadata']['title'])

    def test_publication_preserves_en_dashes_when_zenodo_rewrites_only_apostrophe(self):
        class ApostropheOnlyZenodo(FakeZenodo):
            def request(self, method, path, data=None):
                if isinstance(data, dict) and 'metadata' in data:
                    data = copy.deepcopy(data)
                    data['metadata']['title'] = data['metadata']['title'].replace('’', "'")
                    for creator in data['metadata']['creators']:
                        creator['name'] = creator['name'].replace('’', "'")
                return super().request(method, path, data)

        self.zenodo = ApostropheOnlyZenodo()
        title = 'Example–O’Neil–Smith-Jones’s café theorem'
        creators = [{'name': 'O’Neil, Émilie'}, {'name': 'Smith-Jones, Anne'}]
        for revision in (1, 2):
            with self.subTest(revision=revision):
                package, folder = self.package(revision, title=title, creators=creators)
                state = w.publish(package, folder, self.saved, self.save, self.zenodo)
                self.assertEqual(state['versions'][str(revision)]['phase'], 'published')
                stored = self.zenodo.records[revision]['metadata']
                self.assertEqual(stored['title'], title.replace('’', "'"))
                self.assertEqual(stored['title'].count('–'), 2)
                self.assertEqual(stored['creators'], [{'name': "O'Neil, Émilie"}, creators[1]])
                self.assertEqual(state['publication']['title'], title)
                self.assertEqual(package['metadata']['title'], title)

    def test_recovery_cannot_override_a_retained_draft_id(self):
        package, folder = self.package()
        self.zenodo.fail_metadata = ConnectionResetError()
        with self.assertRaises(ConnectionResetError):
            w.publish(package, folder, None, self.save, self.zenodo)
        before = list(self.zenodo.calls)
        with self.assertRaisesRegex(ValueError, 'retain the recorded'):
            w.publish(package, folder, self.saved, self.save, self.zenodo, recover_record=99)
        self.assertEqual(before, self.zenodo.calls)

    def test_recovery_without_a_retained_intent_never_creates_a_deposit(self):
        package, folder = self.package()
        with self.assertRaisesRegex(ValueError, 'retained creation intent'):
            w.publish(package, folder, None, self.save, self.zenodo, recover_record=42)
        self.assertEqual(self.zenodo.calls, [])

    def test_reuse_cannot_override_the_earlier_retained_draft_id(self):
        package, folder = self.package()
        self.zenodo.fail_metadata = ConnectionResetError()
        with self.assertRaises(ConnectionResetError):
            w.publish(package, folder, None, self.save, self.zenodo)
        corrected, corrected_folder = self.package(2)
        before = list(self.zenodo.calls)
        with self.assertRaisesRegex(ValueError, 'retain the recorded'):
            w.publish(corrected, corrected_folder, self.saved, self.save, self.zenodo,
                      recover_record=99, reuse_draft_from=1)
        self.assertEqual(before, self.zenodo.calls)

    def test_corrected_artifacts_explicitly_reuse_the_unpublished_draft(self):
        package, folder = self.package()
        self.zenodo.fail_upload = TimeoutError()
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        corrected, corrected_folder = self.package(2)
        with self.assertRaisesRegex(ValueError, 'existing unpublished draft'):
            w.publish(corrected, corrected_folder, self.saved, self.save, self.zenodo)
        result = w.publish(corrected, corrected_folder, self.saved, self.save, self.zenodo, reuse_draft_from=1)
        self.assertEqual(result['versions']['1']['phase'], 'superseded')
        self.assertEqual(result['versions']['2']['record_id'], 1)
        self.assertEqual(self.zenodo.records[1]['metadata']['version'], '2')
        self.assertEqual(len(self.zenodo.records), 1)
        self.assertEqual({f['filename'] for f in self.zenodo.records[1]['files']}, {'note-v2.pdf', 'source-v2.zip'})

    def test_uncertain_first_draft_can_be_recovered_for_a_corrected_artifact_revision(self):
        package, folder = self.package()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        corrected, corrected_folder = self.package(2)
        result = w.publish(corrected, corrected_folder, self.saved, self.save, self.zenodo,
                           recover_record=1, reuse_draft_from=1)
        self.assertEqual(result['versions']['2']['record_id'], 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)

    def test_reuse_cannot_change_an_already_published_record(self):
        package, folder = self.package()
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/publish')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        corrected, corrected_folder = self.package(2)
        before = copy.deepcopy(self.zenodo.records)
        with self.assertRaisesRegex(ValueError, 'already published'):
            w.publish(corrected, corrected_folder, self.saved, self.save, self.zenodo, reuse_draft_from=1)
        self.assertEqual(self.zenodo.records, before)

    def test_reusing_a_later_draft_keeps_the_existing_published_concept(self):
        self.deliver()
        package, folder = self.package(2)
        self.zenodo.fail_upload = TimeoutError()
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        corrected, corrected_folder = self.package(3)
        result = w.publish(corrected, corrected_folder, self.saved, self.save, self.zenodo, reuse_draft_from=2)
        self.assertEqual(result['versions']['3']['record_id'], 2)
        self.assertEqual(result['versions']['1']['concept_doi'], result['versions']['3']['concept_doi'])
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/newversion')), 1)

    def test_definitive_creation_rejection_allows_a_corrected_unpublished_revision(self):
        package, folder = self.package()
        original = self.zenodo.request
        def rejected(method, path, data=None):
            if method == 'POST' and path == '/deposit/depositions':
                raise w.ZenodoHTTPError(method, 422)
            return original(method, path, data)
        self.zenodo.request = rejected
        with self.assertRaises(w.ZenodoHTTPError):
            w.publish(package, folder, None, self.save, self.zenodo)
        self.assertEqual(self.saved['versions']['1']['phase'], 'creation_rejected')
        self.assertEqual(self.zenodo.records, {})
        self.zenodo.request = original
        corrected, corrected_folder = self.package(2)
        result = w.publish(corrected, corrected_folder, self.saved, self.save, self.zenodo)
        self.assertEqual(result['versions']['2']['record_id'], 1)

    def test_wrong_recovery_record_is_rejected(self):
        package, folder = self.package()
        self.zenodo.fail_after = ('POST', '/deposit/depositions')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        self.zenodo.records[1]['metadata']['keywords'] = ['another-note']
        with self.assertRaisesRegex(ValueError, 'not this note'):
            w.publish(package, folder, self.saved, self.save, self.zenodo, recover_record=1)

    def test_reserved_doi_does_not_qualify_as_publication(self):
        package, folder = self.package()
        real_request = self.zenodo.request
        def not_published(method, path, data=None):
            result = real_request(method, path, data)
            if method == 'POST' and path.endswith('/publish'):
                self.zenodo.records[1]['submitted'] = False
            return result
        self.zenodo.request = not_published
        with self.assertRaisesRegex(ValueError, 'published DOI'):
            w.publish(package, folder, None, self.save, self.zenodo)
        self.assertNotIn('publication', self.saved)

    def test_later_paper_replaces_link_without_deleting_note_history(self):
        state = self.deliver()
        later = {**state['publication'], 'title': 'An extended paper', 'url': 'https://doi.org/10.1000/example',
                 'venue': 'Example Journal', 'status': 'published'}
        result = w.promote(state, later)
        self.assertEqual(result['publication'], later)
        self.assertEqual(result['versions'], state['versions'])
        self.assertEqual(result['preferred'], 'paper')
        self.assertEqual(w.promote(result, later), result)
        self.saved = result
        revised = self.deliver(2)
        self.assertEqual(revised['publication'], later)

    def test_feed_replacement_keeps_one_id_and_preserves_other_publications_and_collaborations(self):
        paper = self.deliver()['publication']
        other = {**paper, 'id': 'other-note', 'url': 'https://doi.org/10.1000/other'}
        collaboration = {'id': 'joint-project', 'problem_ids': ['another-problem'], 'topic': 'Joint topic',
                         'status': 'confirmed_active', 'people': [{'name': 'Example', 'institution': 'Institute'}],
                         'evidence_url': 'https://sample.example.invalid/project'}
        feed = {**empty_feed(), 'publications': [paper, other], 'collaborations': [collaboration]}
        changed = {**paper, 'url': 'https://doi.org/10.1000/later', 'venue': 'Journal', 'status': 'published'}
        result = w.replace_publication(feed, changed)
        self.assertEqual(len(result['publications']), 2)
        self.assertEqual(result['collaborations'], [collaboration])
        self.assertNotIn(paper['url'], json.dumps(result))

    def test_private_fields_and_draft_status_are_rejected(self):
        paper = self.deliver()['publication']
        for changed in ({**paper, 'message_id': 'private-mail'}, {**paper, 'status': 'submitted'}):
            with self.assertRaises(ValueError):
                w.replace_publication(empty_feed(), changed)
        with self.assertRaises(ValueError):
            w.validate_metadata({**metadata(), 'email': 'private@sample.example.invalid'})

    def test_canonical_arxiv_doi_aliases_are_rejected_as_duplicates(self):
        paper = self.deliver()['publication']
        first = {**paper, 'url': 'https://arxiv.org/abs/2609.12345v2'}
        alias = {**paper, 'id': 'other', 'url': 'https://doi.org/10.48550/arXiv.2609.12345'}
        with self.assertRaisesRegex(ValueError, 'Duplicate publication'):
            w.validate_feed({**empty_feed(), 'publications': [first, alias]})

    def test_staging_is_immutable_and_repeatable(self):
        package, folder = self.package()
        gh = FakeGitHub()
        first = w.stage(folder, gh)
        self.assertEqual(w.stage(folder, gh), first)
        gh.releases[first['tag']]['note-v1.pdf'] = b'changed remotely'
        with self.assertRaisesRegex(ValueError, 'immutable'):
            w.stage(folder, gh)

    def test_full_operation_survives_pages_dispatch_failure_without_republishing(self):
        package, folder = self.package()
        gh, pages = FakeGitHub(), FakeGitHub()
        w.stage(folder, gh)
        pages.fail_dispatch = True
        with self.assertRaisesRegex(RuntimeError, 'Dispatch'):
            w.operate('publish', metadata()['id'], 1, gh, self.zenodo, pages=pages)
        persisted = json.loads(gh.bodies[w.tag_for(metadata()['id'])])
        self.assertEqual(persisted['versions']['1']['phase'], 'published')
        pages.fail_dispatch = False
        w.operate('publish', metadata()['id'], 1, gh, self.zenodo, pages=pages)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions')), 1)
        self.assertEqual(self.zenodo.calls.count(('POST', '/deposit/depositions/1/actions/publish')), 1)
        feed = json.loads(pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(feed['publications'], [])

    def test_sandbox_never_reaches_public_feed(self):
        state = self.deliver()
        state['zenodo_api'] = 'https://sandbox.zenodo.org/api'
        with self.assertRaisesRegex(ValueError, 'Sandbox'):
            w.sync_pages(state, FakeGitHub())

    def test_pages_projection_accepts_formal_acceptance_but_not_archive_or_draft(self):
        archive = self.deliver()['publication']
        accepted = {**archive, 'id': 'accepted-paper', 'url': 'https://sample.example.invalid/paper',
                    'status': 'accepted', 'evidence_url': 'https://sample.example.invalid/acceptance'}
        draft = {**archive, 'id': 'draft-paper', 'url': 'https://sample.example.invalid/draft'}
        feed = {**empty_feed(), 'publications': [archive, accepted, draft]}
        result = w.project_pages_feed(feed)
        self.assertEqual(result['publications'], [accepted])
        self.assertEqual(len(feed['publications']), 3)
        self.assertTrue(w.is_pages_publication({**draft, 'url': 'https://arxiv.org/abs/math/0301234'}))
        self.assertFalse(w.is_pages_publication({**draft, 'url': 'https://arxiv.org/abs/not-an-id'}))

    def test_unchanged_pages_retry_redispatches_without_replacing_the_feed(self):
        state = self.deliver()
        state = w.promote(state, {**state['publication'], 'url': 'https://arxiv.org/abs/2611.00992'})
        pages = FakeGitHub()
        w.sync_pages(state, pages)
        before = pages.releases['research-updates']['research-updates.v1.json']
        uploads = list(pages.uploads)
        calls = len(pages.calls)
        w.sync_pages(state, pages)
        self.assertEqual(pages.uploads, uploads)
        self.assertEqual(pages.releases['research-updates']['research-updates.v1.json'], before)
        self.assertEqual(len(pages.calls), calls + 1)

    def test_feed_retry_recovers_release_created_before_asset_upload(self):
        state = self.deliver()
        state = w.promote(state, {**state['publication'], 'url': 'https://arxiv.org/abs/2611.00992'})
        pages = FakeGitHub()
        pages.create('research-updates', 'Incomplete first publication')
        w.sync_pages(state, pages)
        feed = json.loads(pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual(feed['publications'], [state['publication']])

    def test_feed_retry_keeps_other_results_after_clobber_loses_the_main_asset(self):
        state = self.deliver()
        state = w.promote(state, {**state['publication'], 'url': 'https://arxiv.org/abs/2611.00992'})
        pages = FakeGitHub()
        pages.create('research-updates', 'Existing publications')
        other = {**state['publication'], 'id': 'other-note', 'url': 'https://arxiv.org/abs/2611.01065'}
        pages.releases['research-updates']['research-updates.v1.json'] = w.encode(
            {**empty_feed(), 'publications': [other]})
        pages.fail_upload = 'research-updates.v1.json'
        with self.assertRaisesRegex(RuntimeError, 'clobber'):
            w.sync_pages(state, pages)
        self.assertNotIn('research-updates.v1.json', pages.releases['research-updates'])
        self.assertIn('research-updates.pending.json', pages.releases['research-updates'])
        w.sync_pages(state, pages)
        result = json.loads(pages.releases['research-updates']['research-updates.v1.json'])
        self.assertEqual({p['id'] for p in result['publications']}, {other['id'], state['id']})
        self.assertNotIn('research-updates.pending.json', pages.releases['research-updates'])

    def test_foreign_release_receipt_does_not_create_a_deposit(self):
        package, folder = self.package()
        gh = FakeGitHub()
        w.stage(folder, gh)
        gh.bodies[w.tag_for(metadata()['id'])] = json.dumps(
            {'schema_version': 'short-note-state.v1', 'id': 'someone-else'})
        with self.assertRaisesRegex(ValueError, 'receipt identity'):
            w.operate('publish', metadata()['id'], 1, gh, self.zenodo)
        self.assertEqual(self.zenodo.calls, [])

    def test_recovery_cannot_switch_zenodo_concepts(self):
        self.deliver()
        package, folder = self.package(2)
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/newversion')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, self.saved, self.save, self.zenodo)
        self.zenodo.record(99, self.zenodo.records[2]['metadata'])
        with self.assertRaisesRegex(ValueError, 'existing concept'):
            w.publish(package, folder, self.saved, self.save, self.zenodo, recover_record=99)

    def test_published_creator_mismatch_is_not_exported(self):
        package, folder = self.package()
        self.zenodo.fail_after = ('POST', '/deposit/depositions/1/actions/publish')
        with self.assertRaises(TimeoutError):
            w.publish(package, folder, None, self.save, self.zenodo)
        self.zenodo.records[1]['metadata']['creators'] = [{'name': 'Someone else'}]
        with self.assertRaisesRegex(ValueError, 'metadata differs'):
            w.publish(package, folder, self.saved, self.save, self.zenodo)

    def test_creator_mismatch_is_rejected_before_irreversible_publication(self):
        package, folder = self.package()
        original_request = self.zenodo.request
        def modified_metadata(method, path, data=None):
            result = original_request(method, path, data)
            if method == 'PUT' and path == '/deposit/depositions/1':
                self.zenodo.records[1]['metadata']['creators'] = [{'name': 'Someone else'}]
            return result
        self.zenodo.request = modified_metadata
        with self.assertRaisesRegex(ValueError, 'metadata differs'):
            w.publish(package, folder, None, self.save, self.zenodo)
        self.assertNotIn(('POST', '/deposit/depositions/1/actions/publish'), self.zenodo.calls)

    def test_source_zip_excludes_mail_and_path_traversal(self):
        for bad in ('../note.tex', '/note.tex', 'mail/thread.txt', 'outreach-polished.json'):
            source = self.root / 'bad.zip'
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('note.tex', 'example')
                archive.writestr(bad, 'must not publish')
            with self.assertRaises(ValueError, msg=bad):
                w.validate_source(source)

    def test_token_never_follows_external_bucket_or_redirect(self):
        zenodo = w.Zenodo('secret')
        with self.assertRaisesRegex(ValueError, 'outside'):
            zenodo.request('PUT', 'https://attacker.example/api/file', b'file')
        with self.assertRaisesRegex(ValueError, 'redirect'):
            w.NoRedirect().redirect_request(None, None, 302, '', {}, 'https://attacker.example')

    def test_transient_zenodo_reads_retry_with_the_original_request(self):
        error=HTTPError('https://zenodo.org/api/deposit/depositions',502,'Bad Gateway',{},io.BytesIO())
        with patch.object(w, 'time', wraps=w.time), \
                patch.object(w.recording,'open',side_effect=[error,io.BytesIO(b'[]')]) as opened, \
                patch.object(w.time,'sleep') as pause:
            self.assertEqual(w.Zenodo('synthetic-secret').request('GET','/deposit/depositions'),[])
            self.assertEqual(opened.call_count,2)
            self.assertIs(opened.call_args_list[0].args[2],opened.call_args_list[1].args[2])
            pause.assert_called_once_with(1)

    def test_uncertain_writes_and_permanent_read_refusals_are_never_retried(self):
        for method,code in [('POST',502),('PUT',503),('DELETE',504),('GET',404)]:
            with self.subTest(method=method):
                error=HTTPError('https://zenodo.org/api/deposit/depositions',code,'Refused',{},io.BytesIO())
                with (patch.object(w, 'time', wraps=w.time),
                      patch.object(w.recording,'open',side_effect=error) as opened,
                      patch.object(w.time,'sleep') as pause):
                    with self.assertRaises(w.ZenodoHTTPError) as failure:
                        w.Zenodo('synthetic-secret').request(method,'/deposit/depositions')
                    self.assertEqual(failure.exception.code,code)
                    opened.assert_called_once()
                    pause.assert_not_called()

    def test_zenodo_get_backoff_retry_after_and_wrapped_transport_errors(self):
        def http(code, hint):
            return HTTPError('https://example.invalid/private', code, 'private',
                             {'Retry-After': hint}, io.BytesIO())
        for first, second, pauses in [
                (http(503, '7'), http(599, '999'), [7, 20]),
                (http(501, '-4'), http(503, 'tomorrow'), [1, 2]),
                (URLError(TimeoutError()), URLError(ConnectionResetError()), [1, 2]),
                (TimeoutError(), ConnectionResetError(), [1, 2])]:
            with (self.subTest(first=type(first).__name__),
                  patch.object(w, 'time', wraps=w.time),
                  patch.object(w.recording, 'open', side_effect=[first, second, io.BytesIO(b'[]')]) as opened,
                  patch.object(w.time, 'sleep') as sleep):
                self.assertEqual(w.Zenodo('synthetic').request('GET', '/deposit/depositions'), [])
                self.assertEqual([call.args[0] for call in sleep.call_args_list], pauses)
                self.assertEqual(opened.call_count, 3)
                self.assertTrue(all(call.kwargs['timeout'] <= 30 for call in opened.call_args_list))
                self.assertTrue(all(call.args[2] is opened.call_args.args[2] for call in opened.call_args_list))

    def test_zenodo_transient_writes_are_classified_without_replay(self):
        for method in ('POST', 'PUT', 'DELETE'):
            for failure, label in [
                    (HTTPError('https://example.invalid/private', 429, 'private', {}, io.BytesIO()), 429),
                    (HTTPError('https://example.invalid/private', 504, 'private', {}, io.BytesIO()), 504),
                    (TimeoutError('private'), 'timeout'), (URLError(ConnectionResetError('private')), 'reset')]:
                with (self.subTest(method=method, label=label),
                      patch.object(w, 'time', wraps=w.time),
                      patch.object(w.recording, 'open', side_effect=failure) as opened,
                      patch.object(w.time, 'sleep') as sleep,
                      self.assertRaises((w.ZenodoHTTPError, OSError)) as raised):
                    w.Zenodo('synthetic').request(method, '/deposit/depositions')
                opened.assert_called_once()
                sleep.assert_not_called()
                self.assertTrue(raised.exception.transient)
                self.assertEqual(raised.exception.zenodo_class, label)
                self.assertNotIn('private', str(raised.exception))

    def test_completed_zenodo_writes_disarm_before_close_and_keep_the_response_at_deadline(self):
        for method in ('POST', 'PUT', 'DELETE', 'GET'):
            with (self.subTest(method=method), patch.object(w, 'time', wraps=w.time) as clock,
                  patch.object(w.signal, 'getitimer', return_value=(0, 0)),
                  patch.object(w.signal, 'setitimer') as timer):
                clock.monotonic.return_value = 0

                class Response(io.BytesIO):
                    def read(response):
                        clock.monotonic.return_value = 90
                        return super().read()

                    def __exit__(response, *args):
                        if method != 'GET':
                            self.assertEqual(timer.call_args.args, (w.signal.ITIMER_REAL, 0))
                        super().__exit__(*args)

                with patch.object(w.recording, 'open', return_value=Response(b'{"id":77}')) as opened:
                    client = w.Zenodo('synthetic')
                    if method == 'GET':
                        with self.assertRaises(TimeoutError):
                            client.request(method, '/deposit/depositions')
                    else:
                        self.assertEqual(client.request(method, '/deposit/depositions'), {'id': 77})
                    opened.assert_called_once()

    def test_zenodo_get_deadline_limits_attempts_sleep_and_socket_timeout(self):
        clock = [0]

        def slow(*args, timeout):
            clock[0] += timeout
            raise TimeoutError('private')

        def advance(seconds):
            clock[0] += seconds

        for deadline, timeouts, elapsed in [(None, [30, 30, 27], 90), (31, [30], 30), (5, [5], 5)]:
            clock[0] = 0
            token = w._discovery_deadline.set(deadline)
            try:
                with (self.subTest(deadline=deadline),
                      patch.object(w, 'time', wraps=w.time),
                      patch.object(w.recording, 'open', side_effect=slow) as opened,
                      patch.object(w.time, 'monotonic', side_effect=lambda: clock[0]),
                      patch.object(w.time, 'sleep', side_effect=advance),
                      self.assertRaises(TimeoutError)):
                    w.Zenodo('synthetic').request('GET', '/deposit/depositions')
                self.assertEqual([call.kwargs['timeout'] for call in opened.call_args_list], timeouts)
                self.assertEqual(clock[0], elapsed)
            finally:
                w._discovery_deadline.reset(token)

if __name__ == '__main__':
    unittest.main()
