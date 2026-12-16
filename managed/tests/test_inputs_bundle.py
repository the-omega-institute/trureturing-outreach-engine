"""Offline first-turn staging with disposable fixture Git objects and fake providers."""
import base64
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit

from managed import control, inputs_bundle
from managed.cma import CMARequestError
from managed.queue import digest
from managed.tasks import Tasks
from managed.tick import Tick, artifact_io_budget, artifact_io_timeout
from test_sandbox_pool import PoolFixture
from test_tasks import request


def fixture(root, paths):
    root.mkdir()
    def git(*args):
        return subprocess.check_output(['git', '-c', 'user.name=Fixture', '-c',
                                        'user.email=fixture@example.invalid', *args], cwd=root).decode().strip()
    git('init', '-q')
    for name, content in paths.items():
        path = root / name
        path.parent.mkdir(exist_ok=True, parents=True)
        if isinstance(content, str):
            path.symlink_to(content)
        else:
            path.write_bytes(content)
    if 'managed/control.py' in paths:
        (root / 'managed/control.py').chmod(0o755)
    git('add', '.')
    revision = git('commit-tree', git('write-tree'), '-m', 'synthetic')
    (root / 'AGENTS.md').write_bytes(b'uncommitted')
    return revision


def reference(name, raw, tag='synthetic'):
    return dict(name=name, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest(), release_tag=tag)


class FixtureFiles:
    """CMA file writes compare the precondition to the current file, if any."""
    def __init__(self):
        self.files = {}
        self.deletes = []

    def write(self, body):
        path = body['path']
        raw = base64.b64decode(body['content_base64'], validate=True)
        if len(raw) > 32 * 1024 * 1024:
            raise CMARequestError(413, {})
        current = self.files.get(path)
        expected = body.get('expected_sha256')
        if current != raw:
            if expected is not None:
                if current is None or hashlib.sha256(current).hexdigest() != expected:
                    raise CMARequestError(409, {'code': 'file_conflict'})
            elif current is not None:
                raise CMARequestError(409, {'code': 'file_name_taken'})
            self.files[path] = raw
        return dict(path=path, sha256=hashlib.sha256(raw).hexdigest(), size_bytes=len(raw))

    def delete(self, endpoint, body, key):
        self.deletes.append((endpoint, body, key))
        path, = parse_qs(urlsplit(endpoint).query)['path']
        if self.files.pop(path, None) is None:
            raise CMARequestError(404, {})
        return {}


def prompt_checks(prompt, task):
    scope = dict(TASK=task, paths=json.loads(prompt.split('Required paths by pin', 1)[1].splitlines()[1]))
    for start, end in [('rules = {', 'Treat archive'), ('def staging_route', 'Use the verified manifest'),
                       ('def source_bytes', 'Discard each missing')]:
        exec(prompt[prompt.index(start):prompt.index(end)], scope)
    return scope


class SplitBundleTests(unittest.TestCase):
    def test_cma_write_precondition(self):
        files = FixtureFiles()
        body = dict(path='work/sample.tar', directory=False, content_base64='YQ==')
        sha = hashlib.sha256(b'a').hexdigest()
        def rejected(request, code):
            with self.assertRaises(CMARequestError) as error:
                files.write(request)
            self.assertEqual((error.exception.code, error.exception.body['code']), (409, code))
        rejected(dict(body, expected_sha256=sha), 'file_conflict')
        view = files.write(body)
        self.assertEqual(view, dict(path=body['path'], sha256=sha, size_bytes=1))
        self.assertEqual(files.write(body), view)
        changed = dict(body, content_base64='Yg==')
        rejected(changed, 'file_name_taken')
        rejected(dict(changed, expected_sha256='0'*64), 'file_conflict')
        self.assertEqual(files.write(dict(changed, expected_sha256=sha))['sha256'],
                         hashlib.sha256(b'b').hexdigest())

    def test_pinned_selector_and_offload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = control.agent_paths(True)
            roots = {pin: root / pin for pin in paths}
            trees = {pin: {path: path.encode() for path in names} for pin, names in paths.items()}
            trees['source_revision'].update({
                **{f'managed/module{i}.py': b'x'*26000 for i in range(70)},
                'scripts/short_notes/helper.py': b'helper', 'scripts/short_notes/test_unused.py': b'excluded',
                'managed/sub/unused.py': b'excluded', 'other.py': b'excluded'})
            trees['policy_revision'].update({
                **{f'policy/docs/{i}.md': b'y'*12000 for i in range(16)}, 'tables/unused': b'excluded'})
            req = request('sample', kind='mathesis')
            for pin in paths:
                req[pin] = fixture(roots[pin], trees[pin])
            assets = {('synthetic', 'note.pdf'): b'p'*524288, ('review', 'record.json'): b'{}'}
            note, review = [reference(name, raw, tag) for (tag, name), raw in assets.items()]
            req['inputs'] = {'notes': [{'source': note}], 'previous_result': {
                'report': 'x'*150000, 'artifacts': [note], 'review': review}}
            row = {'id': 'sample', 'kind': 'mathesis', 'request': req, 'data': {
                'agent_id': 'sample', 'command_key': 'first', 'inputs_bundle': {'status': 'new'}}}

            class Releases:
                repo = 'fixture/data'
                def preserve_task(self, path, tag):
                    assets[tag, path.name] = path.read_bytes()
                def run(self, *args):
                    name = args[6]
                    (Path(args[-1]) / name).write_bytes(assets[args[2], name])
            remote = Releases()
            prompt = control.prepare_task_prompt(row, remote, root, {})
            self.assertIn('OFFLOADED INPUTS: Try the bundled JSON asset first', prompt)
            self.assertIn('assets/<release_tag>/<name>', prompt)
            def prepare():
                return inputs_bundle.prepare(row, remote, root, roots, paths, 'fixture/work')
            effect = prepare()
            self.assertEqual(effect, prepare())
            body, state = effect['body'], effect['state']
            raw = base64.b64decode(body['content_base64'], validate=True)
            self.assertNotIn('expected_sha256', body)
            self.assertEqual(len(raw), state['bytes'])
            self.assertEqual(state['sha256'], hashlib.sha256(raw).hexdigest())
            checks = prompt_checks(prompt, req)
            manifest, verified = checks['verified_bundle'](raw, state)
            self.assertEqual(set(manifest['repositories']), set(paths))
            self.assertEqual(manifest['assets'], sorted([
                dict(tag=tag, name=name, path=f'assets/{tag}/{name}', bytes=len(data),
                     sha256=hashlib.sha256(data).hexdigest()) for (tag,name), data in assets.items()
            ], key=lambda a: a['path']))
            expected = {f'assets/{tag}/{name}': data for (tag, name), data in assets.items()}
            for pin, tree in trees.items():
                selected = checks['select_paths'](pin, tree)
                expected.update({pin+'/'+p: tree[p] for p in selected})
                repo = manifest['repositories'][pin]
                self.assertEqual(repo['commit'], req[pin])
                self.assertEqual(repo['tree'], subprocess.check_output(
                    ['git', 'rev-parse', req[pin]+'^{tree}'], cwd=roots[pin], text=True).strip())
                self.assertEqual(repo['blobs'], {
                    p: dict(sha=hashlib.sha1(b'blob %d\0' % len(tree[p])+tree[p]).hexdigest(),
                            mode='100755' if p == 'managed/control.py' else '100644', size=len(tree[p]))
                    for p in selected})
            self.assertEqual(verified, expected)
            with tarfile.open(fileobj=io.BytesIO(raw), mode='r:') as tar:
                for path in tar.getnames():
                    if path.startswith('objects/'):
                        _, pin, oid = path.split('/')
                        args = ['commit', req[pin]] if oid == 'commit' else ['tree', oid]
                        expected[path] = subprocess.check_output(['git', 'cat-file', *args], cwd=roots[pin])
                self.assertEqual(tar.getnames(), sorted(expected, key=lambda p: (p.startswith('assets/'), p)) + ['manifest.json'])
                expected['manifest.json'] = tar.extractfile('manifest.json').read()
                self.assertEqual(state['files'], len(expected))
                for member in tar:
                    self.assertEqual(member.mode, 0o755 if member.name.endswith('/control.py') else 0o644)
                    self.assertEqual((member.uid, member.gid, member.mtime), (0, 0, 0))
                    self.assertEqual(tar.extractfile(member).read(), expected[member.name])
            for bad in (b'[]', b'longer'):
                assets['review', 'record.json'] = bad
                raw = base64.b64decode(prepare()['body']['content_base64'])
                with tarfile.open(fileobj=io.BytesIO(raw)) as tar:
                    self.assertEqual(set(tar.getnames()), set(expected) - {'assets/review/record.json'})
                    self.assertNotIn('review', [a['tag'] for a in json.load(tar.extractfile('manifest.json'))['assets']])

    def test_fetch_missing_engine_pin(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = control.agent_paths(True)
            roots = {pin: root / pin for pin in paths}
            req = request('sample')
            for pin in paths:
                req[pin] = fixture(roots[pin], {p: b'fixture' for p in paths[pin]})
            row = dict(id='sample', request=req, data=dict(agent_id='sample', command_key='key',
                                                           inputs_bundle=dict(status='new')))
            src = roots['source_revision']
            src.rename(root / 'donor')
            src.mkdir()

            class Releases:
                repo = 'fixture/data'
                def fetch_workflow_revision(self, revision, *, engine):
                    self.fetched = (revision, engine)
                    (root / 'donor/.git').rename(src / '.git')
                    return True
            remote = Releases()
            effect = inputs_bundle.prepare(row, remote, root, roots, paths, 'fixture/work')
            self.assertEqual(remote.fetched, (req['source_revision'], True))
            self.assertEqual(effect['state']['status'], 'pending')

    def test_prompt_discards_untrusted_candidates(self):
        req = request('plain', kind='reply')
        prompt = control.task_prompt({'request': req, 'kind': 'reply', 'data': {}})
        self.assertIn('.outreach-inputs/plain.tar', prompt)
        for instruction in ('worktree root', '0o644 -> "100644"', '0o755 -> "100755"',
                            'symlink -> "120000"', 'Delete .outreach-inputs/', 'checkpoints or deliverables'):
            self.assertIn(instruction, prompt)
        self.assertIn('shared 120-second deadline per task across all pins', prompt)
        self.assertIn('only when returning the final result, for any outcome', prompt)
        self.assertIn('Report "bundle"', prompt)
        scope = {}
        exec(prompt[prompt.index('def source_bytes'):prompt.index('Discard each missing')], scope)
        good = b'code'
        sha = hashlib.sha1(b'blob 4\0'+good).hexdigest()
        fetched = []
        def fetch(oid):
            fetched.append(oid)
            return good
        with tempfile.TemporaryDirectory() as directory:
            staged = Path(directory) / 'module.py'
            for candidate, mode in ((b'evil', '100644'), (good, '100755'), (None, None), (good, '100644')):
                staged.write_bytes(scope['source_bytes'](candidate, mode, dict(mode='100644', sha=sha, size=4), fetch))
                self.assertEqual(staged.read_bytes(), good)
            self.assertEqual(fetched, [sha]*3)


class AdmissionTests(PoolFixture, unittest.TestCase):
    bundle_path = 'fixture/work/.outreach-inputs/sample.tar'

    def setUp(self):
        super().setUp()
        root = self.folder / 'fixture'
        revision = fixture(root, {p: b'source' for p in control.agent_paths(False)['source_revision']})
        self.enterContext(patch.object(control, 'ROOT', root))
        self.enterContext(patch.object(control, 'request_binding', return_value={'workflow_hash': request()['workflow_hash']}))
        self.value = request('sample')
        self.value['source_revision'] = revision
        self.remote.repo = 'fixture/data'
        self.worktree = '/home/fixture/work'
        self.posts = []
        self.files = FixtureFiles()
        self.persisted = []
        self.saved_rows = []
        self.errors = []
        self.view = {}
        original = self.cma.request
        def post(path, method='GET', body=None, key=None):
            if method == 'DELETE' and '/files?' in path:
                return self.files.delete(path, body, key)
            if not path.endswith('/files'):
                record = original(path, method, body, key)
                if path.startswith('/api/v1/agents/'):
                    record['worktree'] = {'path': self.worktree}
                return record
            self.posts.append((path, method, body, key, self.state_data()))
            snapshot = self.folder / 'saved.sqlite3'
            snapshot.write_bytes(self.remote.assets[self.ledger.current])
            tasks = Tasks(snapshot)
            try:
                saved = tasks.get('sample')
                self.saved_rows.append(saved)
                self.persisted.append(saved['data']['inputs_bundle'])
            finally:
                tasks.close()
            if self.errors:
                raise self.errors.pop(0)
            return self.files.write(body) | self.view
        self.cma.request = post

    def state_data(self):
        return self.ledger.tasks.get('sample')['data']['inputs_bundle']

    def admitted_bundle(self):
        self.ledger.tasks.add(self.value)
        self.tick()
        prompt = self.cma.admissions[0][1]
        anchor = json.loads(prompt.split('Coordinator bundle anchor', 1)[1].splitlines()[1])
        self.assertEqual(anchor, json.loads(inputs_bundle.anchor(self.state_data())))
        raw = base64.b64decode(self.posts[0][2]['content_base64'])
        return prompt_checks(prompt, self.value), raw, anchor

    def test_nyxid_unavailable_stages_verified_split_pins(self):
        engine = self.folder / 'engine'
        paths = control.agent_paths(True)
        self.value['source_revision'] = fixture(engine, {p: p.encode() for p in paths['source_revision']})
        policy = self.folder / 'policy'
        self.value['policy_revision'] = fixture(policy, {p: p.encode() for p in paths['policy_revision']})
        with patch.object(control, 'ENGINE_ROOT', engine), patch.object(control, 'ROOT', policy), \
                patch.object(control, 'workflow', return_value=self.value['workflow_hash']):
            checks, raw, anchor = self.admitted_bundle()
        prompt = self.cma.admissions[0][1]
        for text in ('bundle-manifest', 'NyxID was unavailable', 'Source staging incomplete:',
                     'Source staging unavailable:', 'OUTREACH_DATA_ROOT="$data"', 'Policy identity mismatch:'):
            self.assertIn(text, prompt)
        manifest, verified = checks['verified_bundle'](raw, anchor)
        with tarfile.open(fileobj=io.BytesIO(raw), mode='r:') as tar:
            for pin, required in paths.items():
                repo = manifest['repositories'][pin]
                self.assertEqual(checks['staging_route'](repo, self.value[pin], None, None), 'bundle-manifest')
                dest = self.folder / 'staged' / pin
                for path, entry in repo['blobs'].items():
                    member = tar.getmember(pin+'/'+path)
                    data = verified[member.name]
                    target = dest / path
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(data)
                    target.chmod(member.mode)
                    self.assertEqual(target.read_bytes(), path.encode())
                    self.assertEqual(oct(target.stat().st_mode)[2:], entry['mode'])
                self.assertEqual({str(p.relative_to(dest)) for p in dest.rglob('*') if p.is_file()}, set(required))

    def test_tampered_member_requires_verified_blob(self):
        checks, raw, anchor = self.admitted_bundle()
        damaged = raw.replace(b'source' + bytes(506), b'tamper' + bytes(506), 1)
        manifest, verified = checks['verified_bundle'](damaged, dict(anchor, sha256=hashlib.sha256(damaged).hexdigest()))
        entry = manifest['repositories']['source_revision']['blobs']['AGENTS.md']
        self.assertNotIn('source_revision/AGENTS.md', verified)
        self.assertIn('source_revision/managed/control.py', verified)
        def unavailable(sha):
            self.assertEqual(sha, entry['sha'])
            raise TimeoutError('Source staging unavailable: blob timeout')
        for data, mode in ((b'tamper', '100644'), (b'source', '100755'), (None, None)):
            with self.assertRaisesRegex(TimeoutError, '^Source staging unavailable:'):
                checks['source_bytes'](data, mode, entry, unavailable)

    def test_unrepresentable_members_keep_verified_entries_for_individual_repair(self):
        paths = control.agent_paths(False)['source_revision']
        long_path = 'managed/' + 'p'*101 + '.py'
        long_link = 'managed/long.py'
        self.value['source_revision'] = fixture(self.folder / 'long', {
            **{p: b'code' for p in paths}, long_path: b'data', long_link: 'x'*101,
            'managed/short.py': 'x'*100})
        with patch.object(control, 'ROOT', self.folder / 'long'), \
                patch('sys.stderr', new_callable=io.StringIO) as log:
            checks, raw, anchor = self.admitted_bundle()
        manifest, verified = checks['verified_bundle'](raw, anchor)
        for name, reason in [(long_path, 'tar-path'), (long_link, 'tar-link')]:
            self.assertIn(name, manifest['repositories']['source_revision']['blobs'])
            self.assertNotIn('source_revision/'+name, verified)
            self.assertIn('inputs-bundle-asset-skip sample '+reason, log.getvalue())
        self.assertEqual(verified['source_revision/managed/short.py'], b'x'*100)

    def test_oversize_blobs_keep_proof_and_allow_later_small_members(self):
        paths = control.agent_paths(False)['source_revision']
        mib = 1024 * 1024
        tree = {**{p: b'code' for p in paths}, 'managed/a.py': b'a'*(8*mib+1),
                'managed/b.py': b'b'*(4*mib), 'managed/c.py': b'c'*(4*mib), 'managed/z.py': b'z'}
        self.value['source_revision'] = fixture(self.folder / 'big', tree)
        with patch.object(control, 'ROOT', self.folder / 'big'):
            checks, raw, anchor = self.admitted_bundle()
        self.assertLessEqual(len(raw), 8*mib)
        manifest, verified = checks['verified_bundle'](raw, anchor)
        blobs = manifest['repositories']['source_revision']['blobs']
        self.assertEqual(set(blobs), set(tree))
        for path in ('managed/a.py', 'managed/c.py'):
            self.assertNotIn('source_revision/'+path, verified)
            self.assertEqual(blobs[path]['size'], len(tree[path]))
            self.assertEqual(checks['source_bytes'](None, None, blobs[path], lambda oid: oid), blobs[path]['sha'])
        for path in ('managed/b.py', 'managed/z.py'):
            self.assertEqual(verified['source_revision/'+path], tree[path])

    def test_git_proof_rejects_reanchored_object_damage_and_incomplete_selection(self):
        paths = control.agent_paths(False)['source_revision']
        self.value['source_revision'] = fixture(self.folder / 'proof', {
            **{p: b'code' for p in paths}, 'managed/extra.py': b'also required'})
        with patch.object(control, 'ROOT', self.folder / 'proof'):
            checks, raw, anchor = self.admitted_bundle()
        with tarfile.open(fileobj=io.BytesIO(raw)) as tar:
            members = {m.name: tar.extractfile(m).read() for m in tar}
        def reject(files):
            stream = io.BytesIO()
            with tarfile.open(fileobj=stream, mode='w:') as tar:
                for name, payload in files.items():
                    member = tarfile.TarInfo(name)
                    member.size = len(payload)
                    tar.addfile(member, io.BytesIO(payload))
            data = stream.getvalue()
            updated = dict(anchor, bytes=len(data), sha256=hashlib.sha256(data).hexdigest(),
                           manifest_sha256=hashlib.sha256(files['manifest.json']).hexdigest())
            with self.assertRaisesRegex(ValueError, '^Source staging incomplete:'):
                checks['verified_bundle'](data, updated)
        for name in members:
            if name.startswith('objects/'):
                with self.subTest(name=name):
                    reject({**members, name: members[name]+b'x'})
        manifest = json.loads(members['manifest.json'])
        del manifest['repositories']['source_revision']['blobs']['managed/extra.py']
        del members['source_revision/managed/extra.py']
        reject({**members, 'manifest.json': json.dumps(manifest).encode()})

    def test_github_disagreement_is_incomplete_even_before_tree(self):
        checks, raw, anchor = self.admitted_bundle()
        manifest, _ = checks['verified_bundle'](raw, anchor)
        repo = manifest['repositories']['source_revision']
        sha = self.value['source_revision']
        commit = dict(sha=sha, commit=dict(tree=dict(sha=repo['tree'])))
        route = checks['staging_route']
        self.assertEqual(route(repo, sha, commit, repo['blobs']), 'bundle')
        self.assertEqual(route(repo, sha, commit, None), 'bundle-manifest')
        for response, entries in ((dict(commit, sha='0'*40), None),
                                  (dict(commit, commit=dict(tree=dict(sha='0'*40))), None),
                                  (commit, {}), (commit, {**repo['blobs'], 'extra.py': {}}),
                                  (commit, {**repo['blobs'], 'AGENTS.md': dict(repo['blobs']['AGENTS.md'], size=1)})):
            with self.assertRaisesRegex(ValueError, '^Source staging incomplete:'):
                route(repo, sha, response, entries)

    def test_digest_mismatch_falls_back_without_local_authority(self):
        checks, raw, anchor = self.admitted_bundle()
        for payload, expected in ((raw[:-1]+b'x', anchor), (raw, dict(anchor, bytes=1)),
                                  (raw, dict(anchor, manifest_sha256='0'*64))):
            self.assertIsNone(checks['verified_bundle'](payload, expected))
        sha = self.value['source_revision']
        self.assertEqual(checks['staging_route'](None, sha, {'sha': sha}, {}), 'nyxid-blobs')
        with self.assertRaisesRegex(TimeoutError, '^Source staging unavailable:'):
            checks['staging_route'](None, sha, None, None)

    def test_unlisted_duplicate_and_unsafe_members_reject_archive(self):
        checks, raw, anchor = self.admitted_bundle()
        for name in ('source_revision/extra.py', 'manifest.json', '../escape'):
            with self.subTest(name=name):
                stream = io.BytesIO(raw)
                with tarfile.open(fileobj=stream, mode='a:') as tar:
                    tar.addfile(tarfile.TarInfo(name))
                changed = stream.getvalue()
                updated = dict(anchor, bytes=len(changed), sha256=hashlib.sha256(changed).hexdigest())
                self.assertIsNone(checks['verified_bundle'](changed, updated))

    def test_uncertain_rewrite_before_admission(self):
        self.ledger.tasks.add(self.value)
        self.errors = [TimeoutError()]
        self.tick()
        self.assertFalse(self.cma.admissions)
        self.assertEqual(self.state_data()['status'], 'pending')
        prompt = self.ledger.tasks.get('sample')['data']['prompt']
        self.assertIn(inputs_bundle.anchor(self.state_data()), prompt)
        self.tick()
        self.assertEqual(self.cma.admissions[0][1], prompt)
        self.assertEqual(len(self.posts), 2)
        self.assertEqual(self.persisted, [post[-1] for post in self.posts])
        self.assertEqual(self.posts[0][:4], self.posts[1][:4])
        path, method, body, key, pending = self.posts[0]
        self.assertEqual((path, method), ('/api/v1/agents/'+self.cma.admissions[0][0]+'/files', 'POST'))
        self.assertEqual(pending['key'], key)
        self.assertNotIn('expected_sha256', body)
        self.assertEqual(pending['sha256'], hashlib.sha256(base64.b64decode(body['content_base64'])).hexdigest())
        self.assertEqual(body['path'], 'fixture/work/.outreach-inputs/sample.tar')
        self.assertIs(body['directory'], False)
        self.assertEqual(self.state_data()['status'], 'written')
        self.tick()
        self.assertEqual(len(self.posts), 2)
        self.assertEqual(len(self.cma.admissions), 1)

    def test_request_id_is_not_a_rate_limit(self):
        self.errors = [CMARequestError(400, {'request_id': 'fixture-4290'})]
        self.ledger.tasks.add(self.value)
        self.tick()
        self.assertEqual(self.state_data()['reason'], 'http-400')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_lost_receipt_replays_identical_bytes_without_delete(self):
        self.ledger.tasks.add(self.value)
        write = self.files.write
        def lost(body):
            write(body)
            raise TimeoutError()
        with patch.object(self.files, 'write', side_effect=lost):
            self.tick()
        self.assertEqual(self.state_data()['status'], 'pending')
        self.tick()
        self.assertEqual(self.posts[0][:4], self.posts[1][:4])
        self.assertFalse(self.files.deletes)
        self.assertEqual(self.state_data()['status'], 'written')

    def test_name_taken_replaces_only_task_bundle(self):
        self.files.files = {self.bundle_path: b'old', 'other': b'keep'}
        self.ledger.tasks.add(self.value)
        self.tick()
        self.assertEqual(self.state_data()['status'], 'written')
        self.assertEqual(len(self.cma.admissions), 1)
        self.assertEqual(len(self.posts), 2)
        endpoint, _, body, key, _ = self.posts[0]
        self.assertEqual(self.posts[1][:4], (endpoint, 'POST', body, key + '-retry'))
        self.assertEqual(self.files.deletes, [
            (endpoint + '?' + urlencode({'path': self.bundle_path}), None, key + '-replace')])
        self.assertEqual(self.files.files, {'other': b'keep', self.bundle_path: base64.b64decode(body['content_base64'])})
        self.assertEqual(self.persisted[1]['reason'], 'file-name-taken')

    def test_interruption_after_checkpointed_delete_never_deletes_again(self):
        self.files.files[self.bundle_path] = b'old'
        self.ledger.tasks.add(self.value)
        delete = self.files.delete
        def interrupted(*args):
            delete(*args)
            raise KeyboardInterrupt
        with patch.object(self.files, 'delete', side_effect=interrupted), self.assertRaises(KeyboardInterrupt):
            self.tick()
        self.restore()
        self.assertEqual(self.state_data()['reason'], 'file-name-taken')
        self.files.files[self.bundle_path] = b'new'
        self.tick()
        self.assertEqual(len(self.files.deletes), 1)
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.files.files[self.bundle_path], b'new')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_second_collision_is_terminal(self):
        self.files.files[self.bundle_path] = b'old'
        delete = self.files.delete
        def race(*args):
            delete(*args)
            self.files.files[self.bundle_path] = b'another'
            return {}
        self.ledger.tasks.add(self.value)
        with patch.object(self.files, 'delete', side_effect=race), patch('sys.stderr', new_callable=io.StringIO) as log:
            self.tick()
            self.tick()
        self.assertIn('inputs-bundle-skip sample file-name-taken file_name_taken', log.getvalue())
        self.assertEqual(self.state_data()['reason'], 'file-name-taken')
        self.assertEqual(len(self.files.deletes), 1)
        self.assertEqual(len(self.posts), 2)
        self.assertEqual(len(self.cma.admissions), 1)

    def test_conflict_is_definite_and_logs_only_code(self):
        problem = b'{"code":"file_conflict","detail":"private file_name_taken"}'
        self.errors = [HTTPError('https://fixture.invalid', 409, '', {}, io.BytesIO(problem))]
        self.ledger.tasks.add(self.value)
        with patch('sys.stderr', new_callable=io.StringIO) as log:
            self.tick()
        self.assertIn('inputs-bundle-skip sample file-conflict file_conflict', log.getvalue())
        self.assertNotIn('private', log.getvalue())
        self.assertEqual(self.state_data()['reason'], 'file-conflict')
        self.assertFalse(self.files.deletes)
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(len(self.cma.admissions), 1)

    def test_replacement_cannot_extend_budget(self):
        row = self.ledger.tasks.add(self.value)
        row = self.ledger.tasks.update('sample', row['revision'], 'admitting', {
            'inputs_bundle': {'status': 'new'}, 'agent_id': 'sample', 'command_key': 'first'})
        self.ledger.tick = Tick(seconds=120, clock=lambda: self.now)
        self.files.files[self.bundle_path] = b'old'
        delete = self.files.delete
        def slow(*args):
            self.now += artifact_io_timeout()
            return delete(*args)
        with patch.object(self.files, 'delete', side_effect=slow):
            inputs_bundle.deliver(self.ledger, self.cma, row, self.folder,
                                  {'source_revision': control.ROOT}, control.agent_paths(False))
        self.assertEqual(self.state_data()['reason'], 'file-name-taken')
        self.assertEqual(len(self.files.deletes), 1)
        self.assertEqual(len(self.posts), 1)

    def test_old_conditional_intent_skips_cleanly(self):
        self.ledger.tasks.add(self.value)
        self.errors = [TimeoutError()]
        self.tick()
        row = self.ledger.tasks.get('sample')
        data = row['data']
        state = data['inputs_bundle']
        state['key'] = 'outreach-inputs-' + digest([data['agent_id'], data['command_key'],
                                                    state['path'], state['sha256']])
        self.ledger.tasks.update('sample', row['revision'], row['state'], data)
        self.tick()
        self.assertEqual(self.state_data()['reason'], 'intent-changed')
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(len(self.cma.admissions), 1)

    def test_rejected_write_still_admits(self):
        self.errors = [CMARequestError(413, 'too large')]
        self.ledger.tasks.add(self.value)
        self.tick()
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.state_data()['reason'], 'http-413')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_lost_admission_does_not_post_again(self):
        self.ledger.tasks.add(self.value)
        with patch.object(self.cma, 'admit', side_effect=TimeoutError()):
            self.tick()
        self.assertEqual(self.state_data()['status'], 'written')
        self.now = self.ledger.tasks.get('sample')['data']['recovery']['next_at']
        self.tick()
        self.assertEqual(len(self.cma.admissions), 1)
        self.assertEqual(len(self.posts), 1)

    def test_exhausted_budget_never_starts_post(self):
        row = self.ledger.tasks.add(self.value)
        row = self.ledger.tasks.update(row['id'], row['revision'], 'admitting', {
            'inputs_bundle': {'status': 'new'}, 'agent_id': 'sample', 'command_key': 'first'})
        self.ledger.tick = Tick(seconds=0)
        updated = inputs_bundle.deliver(self.ledger, self.cma, row, self.folder,
                                        {'source_revision': control.ROOT}, control.agent_paths(False))
        self.assertEqual(updated['data']['inputs_bundle']['reason'], 'budget')
        self.assertFalse(self.posts)

    def test_oversize_before_download(self):
        self.value['inputs']['prior'] = {**reference('large', b''), 'bytes': 8*1024*1024}
        self.ledger.tasks.add(self.value)
        with patch.object(self.remote, 'run', create=True) as download:
            self.tick()
        download.assert_not_called()
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.state_data()['status'], 'written')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_transient_problems_stop_after_second_post(self):
        self.errors = [CMARequestError(422, {'detail': 'file_runtime_not_ready'}),
                       HTTPError('https://fixture.invalid', 422, '', {}, io.BytesIO(b'{"body":{"detail":"file_capacity"}}'))]
        self.ledger.tasks.add(self.value)
        with patch('sys.stderr', new_callable=io.StringIO) as log:
            self.tick()
        self.assertIn('inputs-bundle-pending sample', log.getvalue())
        self.assertIn('inputs-bundle-write sample CMARequestError', log.getvalue())
        self.assertNotIn('inputs-bundle-skip sample', log.getvalue())
        self.tick()
        self.assertEqual(self.posts[0][:4], self.posts[1][:4])
        self.assertEqual(self.state_data()['reason'], 'write-uncertain')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_mismatched_mutation_is_uncertain(self):
        self.ledger.tasks.add(self.value)
        self.view = {'size_bytes': 1}
        self.tick()
        self.assertEqual(self.state_data()['status'], 'pending')
        self.view = {'sha256': '0'*64}
        self.tick()
        self.assertEqual(self.state_data()['status'], 'skipped')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_worktree_change_never_redirects_replay(self):
        self.ledger.tasks.add(self.value)
        self.view = {'path': '.outreach-inputs/sample.tar'}
        self.tick()
        self.assertEqual(self.state_data()['status'], 'pending')
        self.worktree = '/home/fixture/other'
        self.tick()
        self.assertEqual(self.state_data()['reason'], 'intent-changed')
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(len(self.cma.admissions), 1)

    def test_no_shared_home_fallback(self):
        self.worktree = '/home'
        self.ledger.tasks.add(self.value)
        self.tick()
        self.assertEqual(self.state_data()['status'], 'skipped')
        self.assertFalse(self.posts)
        self.assertEqual(len(self.cma.admissions), 1)

    def test_missing_binary(self):
        self.ledger.tasks.add(self.value)
        with patch.object(inputs_bundle, 'call_native', side_effect=FileNotFoundError('private')), \
                patch('sys.stderr', new_callable=io.StringIO) as log:
            self.tick()
        self.assertIn('FileNotFoundError', log.getvalue())
        self.assertNotIn('private', log.getvalue())
        self.assertEqual(self.state_data()['status'], 'skipped')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_incompatible_binary(self):
        self.ledger.tasks.add(self.value)
        with patch.object(inputs_bundle, 'call_native', return_value={}):
            self.tick()
        self.assertFalse(self.posts)
        self.assertEqual(self.state_data()['status'], 'skipped')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_checkpoint_failure_skips_without_post(self):
        self.ledger.tasks.add(self.value)
        original = inputs_bundle.cma_journal.checkpoint
        def checkpoint(ledger, action, *args, **kwargs):
            if action == 'inputs-bundle':
                raise RuntimeError('fixture')
            return original(ledger, action, *args, **kwargs)
        with patch.object(inputs_bundle.cma_journal, 'checkpoint', side_effect=checkpoint):
            self.tick()
        self.assertFalse(self.posts)
        self.assertEqual(self.state_data()['status'], 'skipped')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_budget_expires_at_checkpoint(self):
        row = self.ledger.tasks.add(self.value)
        row = self.ledger.tasks.update(row['id'], row['revision'], 'admitting', {
            'inputs_bundle': {'status': 'new'}, 'agent_id': 'sample', 'command_key': 'first'})
        self.ledger.tick = Tick(seconds=120, clock=lambda: self.now)
        def advance_clock(*args):
            self.now += 31
        with patch.object(inputs_bundle.cma_journal, 'checkpoint', side_effect=advance_clock):
            updated = inputs_bundle.deliver(self.ledger, self.cma, row, self.folder,
                                            {'source_revision': control.ROOT}, control.agent_paths(False))
        self.assertEqual(updated['data']['inputs_bundle']['reason'], 'budget')
        self.assertFalse(self.posts)

    def test_agent_not_ready_and_rate_limit_are_uncertain(self):
        self.errors = [CMARequestError(409, {'body': json.dumps({'detail': 'agent_not_ready'})}),
                       CMARequestError(422, {'response': {'status': 429}})]
        self.ledger.tasks.add(self.value)
        self.tick()
        self.assertEqual(self.state_data()['status'], 'pending')
        self.tick()
        self.assertEqual(self.state_data()['reason'], 'write-uncertain')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_bad_receipt_and_cleanup_error_do_not_block(self):
        self.ledger.tasks.add(self.value)
        native = inputs_bundle.native
        def malformed(operation, *args, **kwargs):
            return {} if operation == 'receipt' else native(operation, *args, **kwargs)
        with patch.object(inputs_bundle, 'native', side_effect=malformed):
            self.tick()
        self.assertEqual(self.state_data()['status'], 'skipped')
        self.assertEqual(len(self.cma.admissions), 1)
        data = self.ledger.tasks.get('sample')['data']
        with patch.object(self.cma, 'request', side_effect=TimeoutError()) as delete, \
                patch('sys.stderr', new_callable=io.StringIO) as log:
            inputs_bundle.delete_bundle(self.cma, data, task='sample')
        delete.assert_called_once_with(self.posts[0][0]+'?'+urlencode({'path': self.posts[0][2]['path']}),
                                       'DELETE', key=self.posts[0][3] + '-delete')
        self.assertIn('inputs-bundle-cleanup sample TimeoutError', log.getvalue())
        self.assertNotIn('deleted', data['inputs_bundle'])

    def test_delete_404_is_final_and_timeout_is_short(self):
        self.admitted_bundle()
        data = self.ledger.tasks.get('sample')['data']
        def missing(*args, **kwargs):
            self.assertLessEqual(artifact_io_timeout(), 3)
            raise CMARequestError(404, {})
        with patch.object(self.cma, 'request', side_effect=missing) as delete:
            inputs_bundle.delete_bundle(self.cma, data, task='sample')
            inputs_bundle.delete_bundle(self.cma, data, task='sample')
        delete.assert_called_once()
        self.assertTrue(data['inputs_bundle']['deleted'])

    def test_retirement_deletes_once_with_remaining_tick_budget(self):
        self.admitted_bundle()
        data = self.ledger.tasks.get('sample')['data']
        tick = Tick(seconds=120, clock=lambda: self.now)
        def retire():
            inputs_bundle.delete_bundle(self.cma, data, task='sample', tick=tick)
        with patch.object(self.cma, 'request') as delete:
            with artifact_io_budget(lambda: self.now, self.now):
                retire()
            delete.assert_not_called()
            budgets = []
            delete.side_effect = lambda *a, **kw: budgets.append(artifact_io_timeout())
            with artifact_io_budget(lambda: self.now, self.now + 2):
                retire()
                retire()
            self.assertEqual(budgets, [2])
            self.assertTrue(data['inputs_bundle']['deleted'])

    def test_large_asset_never_enters_persisted_row(self):
        raw = b'synthetic-payload-' * 200000
        asset = reference('sample.bin', raw)
        self.value['inputs']['files'] = [asset]
        self.errors = [CMARequestError(429, {})]
        self.ledger.tasks.add(self.value)
        def download(*args):
            (Path(args[-1]) / args[6]).write_bytes(raw)
        with patch.object(self.remote, 'run', side_effect=download, create=True) as run:
            self.tick()
            self.tick()
        self.assertEqual(run.call_count, 2)
        self.assertEqual(self.posts[0][:4], self.posts[1][:4])
        self.assertEqual(self.state_data()['status'], 'written')
        for row in [*self.saved_rows, self.ledger.tasks.get('sample')]:
            state = row['data']['inputs_bundle']
            self.assertEqual(state['assets'], [dict(path='assets/synthetic/sample.bin',
                                                    sha256=asset['sha256'], bytes=len(raw))])
            saved = json.dumps(row)
            self.assertLess(len(saved), 100000)
            self.assertNotIn('synthetic-payload-', saved)
            self.assertNotIn(base64.b64encode(raw[:90]).decode(), saved)
            self.assertNotIn('content_base64', saved)
            self.assertNotIn('asset_cache', saved)

    def test_changed_replay_asset_skips_second_post(self):
        self.check_replay_failure(b'no')

    def test_missing_replay_asset_skips_second_post(self):
        self.check_replay_failure(None)

    def check_replay_failure(self, replacement):
        self.value['inputs']['files'] = [reference('sample.bin', b'ok')]
        self.errors = [TimeoutError()]
        self.ledger.tasks.add(self.value)
        contents = iter([b'ok', replacement])
        def download(*args):
            raw = next(contents)
            if raw is None:
                raise FileNotFoundError()
            (Path(args[-1]) / args[6]).write_bytes(raw)
        with patch.object(self.remote, 'run', side_effect=download, create=True):
            self.tick()
            self.tick()
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.state_data()['reason'], 'intent-changed')
        self.assertEqual(len(self.cma.admissions), 1)

    def test_download_cutoff_preserves_source_and_replays_only_verified_assets(self):
        self.value['inputs']['files'] = [reference(name, b'ok') for name in ('a', 'b', 'c')]
        self.errors = [TimeoutError()]
        row = self.ledger.tasks.add(self.value)
        row = self.ledger.tasks.update('sample', row['revision'], 'admitting', {
            'inputs_bundle': {'status': 'new'}, 'agent_id': 'sample', 'command_key': 'first'})
        self.ledger.tick = Tick(seconds=120, clock=lambda: self.now)
        def download(*args):
            name = args[6]
            if name == 'a':
                (Path(args[-1]) / name).write_bytes(b'ok')
                return
            self.now += artifact_io_timeout()
            raise TimeoutError()
        def deliver(current):
            with tempfile.TemporaryDirectory() as folder:
                return inputs_bundle.deliver(self.ledger, self.cma, current, folder,
                                             {'source_revision': control.ROOT}, control.agent_paths(False))
        with patch.object(self.remote, 'run', side_effect=download, create=True) as run, \
                patch('sys.stderr', new_callable=io.StringIO) as log:
            pending = deliver(row)
            self.assertEqual(pending['data']['inputs_bundle']['status'], 'pending')
            self.assertLess(self.now, 1030)
            self.assertIn('inputs-bundle-asset-skip sample', log.getvalue())
            done = deliver(self.ledger.tasks.get('sample'))
        self.assertEqual([call.args[6] for call in run.call_args_list], ['a', 'b', 'a'])
        self.assertEqual(done['data']['inputs_bundle']['status'], 'written')
        self.assertNotIn('asset_cache', done['data']['inputs_bundle'])
        self.assertEqual(self.posts[0][:4], self.posts[1][:4])
        with tarfile.open(fileobj=io.BytesIO(base64.b64decode(self.posts[0][2]['content_base64']))) as tar:
            self.assertIn('source_revision/AGENTS.md', tar.getnames())
            self.assertEqual([p for p in tar.getnames() if p.startswith('assets/')], ['assets/synthetic/a'])
