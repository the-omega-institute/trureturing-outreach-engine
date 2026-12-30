"""Pinned task-local TeX installation using only synthetic archives and fakes."""
import hashlib
import io
import json
from pathlib import Path
import stat
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from managed import runtime


PINS = {
    ('Linux', 'x86_64'): ('x86_64-unknown-linux-musl',
                          '8533d07f9ccbd7a65824b9e0459041bca34af1eb33daba48f59215593753a3b7'),
    ('Linux', 'aarch64'): ('aarch64-unknown-linux-musl',
                          'b10954a95404f3ab2328d2fa59a5ebab8e657f893fab096f98be8db7c0c979b8'),
    ('Darwin', 'arm64'): ('aarch64-apple-darwin',
                         'a3f1cac7c5678f01661a92212f58480ae3b0634115d880dbc59e2953ded45667'),
    ('Darwin', 'x86_64'): ('x86_64-apple-darwin',
                          '7c90ef5b6ddb1eb1937e4337add5237b79338e4b9676459fa91187d24d6cdf80'),
}
BINARY = b'Synthetic Tectonic binary; never executed.\n'


def archive_bytes(members):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode='w:gz') as archive:
        for name, content in members:
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    return stream.getvalue()


class RuntimeInstallTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve() / 'tex'
        self.raw = archive_bytes([('release/tectonic', BINARY), ('../unrelated', b'ignored')])
        self.digest = hashlib.sha256(self.raw).hexdigest()
        self.system = self.enterContext(patch.object(runtime.platform, 'system', return_value='Linux'))
        self.machine = self.enterContext(patch.object(runtime.platform, 'machine', return_value='x86_64'))
        self.urlopen = self.enterContext(patch.object(runtime, 'urlopen',
            side_effect=lambda *args, **kwargs: io.BytesIO(self.raw)))
        self.run = self.enterContext(patch.object(runtime.subprocess, 'run',
            return_value=subprocess.CompletedProcess([], 0, f'tectonic {runtime.VERSION}\n', '')))

    def host(self, pair):
        self.system.return_value, self.machine.return_value = pair

    def synthetic_pins(self):
        # Patch only the expected archive digests. install() still computes and
        # checks SHA-256 over the bytes returned by the fake HTTP response.
        return patch.dict(runtime.DISTRIBUTIONS,
                          {pair: (target, self.digest) for pair, (target, _) in PINS.items()})

    def assert_download(self, target, call_index=-1):
        args, kwargs = self.urlopen.call_args_list[call_index]
        self.assertEqual(len(args), 1)
        self.assertEqual(args[0].full_url,
            'https://github.com/tectonic-typesetting/tectonic/releases/download/'
            f'tectonic%40{runtime.VERSION}/tectonic-{runtime.VERSION}-{target}.tar.gz')
        self.assertEqual(kwargs, {'timeout': 60})

    def test_official_distribution_pins(self):
        self.assertEqual(runtime.DISTRIBUTIONS, PINS)

    def test_install_selects_and_verifies_each_supported_archive(self):
        for index, (pair, (target, _)) in enumerate(PINS.items()):
            with self.subTest(pair=pair), self.synthetic_pins():
                self.host(pair)
                root = self.root / str(index)
                binary = runtime.install(root)
                self.assert_download(target)
                self.assertEqual(binary, root / 'tectonic')
                self.assertEqual(binary.read_bytes(), BINARY)
                self.assertEqual(stat.S_IMODE(binary.stat().st_mode), 0o700)
                self.assertEqual({p.name for p in root.iterdir()}, {'tectonic', 'tectonic.json'})
                self.assertFalse((self.root / 'unrelated').exists())
                receipt = json.loads((root / 'tectonic.json').read_text())
                self.assertEqual(receipt, {
                    'version': runtime.VERSION, 'target_triple': target,
                    'url': self.urlopen.call_args.args[0].full_url,
                    'archive_sha256': self.digest,
                    'binary_sha256': hashlib.sha256(BINARY).hexdigest(),
                })
                self.run.assert_called_with([str(binary), '--version'], check=True,
                                            capture_output=True, text=True)
        self.assertEqual(self.urlopen.call_count, 4)

    def test_unsupported_platforms_are_refused_before_download(self):
        for pair in [('Windows', 'x86_64'), ('Linux', 'armv7l'), ('Darwin', 'armv7'),
                     ('Linux', 'arm64'), ('Darwin', 'aarch64'), ('Unknown', 'unknown'),
                     ('Linux', 'unknown')]:
            with self.subTest(pair=pair):
                self.host(pair)
                with self.assertRaisesRegex(ValueError,
                        r'^The pinned TeX runtime supports Linux x86_64/aarch64 and macOS \(Darwin\) arm64/x86_64') as error:
                    runtime.install(self.root)
                self.assertIn(f'unsupported platform: {pair[0]} {pair[1]}', str(error.exception))
                self.assertFalse(self.root.exists())
        self.urlopen.assert_not_called()
        self.run.assert_not_called()

    def test_wrong_archive_digest_is_refused_for_each_host(self):
        wrong = hashlib.sha256(self.raw + b'wrong archive').hexdigest()
        for pair, (target, _) in PINS.items():
            with self.subTest(pair=pair), patch.dict(runtime.DISTRIBUTIONS, {pair: (target, wrong)}):
                self.host(pair)
                with self.assertRaisesRegex(ValueError, 'does not match the pinned digest'):
                    runtime.install(self.root)
                self.assert_download(target)
                self.assertEqual(list(self.root.iterdir()), [])
        self.run.assert_not_called()

    def test_matching_receipt_reuses_verified_binary_for_each_host(self):
        with self.synthetic_pins():
            for index, pair in enumerate(PINS):
                with self.subTest(pair=pair):
                    self.host(pair)
                    root = self.root / str(index)
                    binary = runtime.install(root)
                    self.urlopen.reset_mock()
                    self.run.reset_mock()
                    self.assertEqual(runtime.install(root), binary)
                    self.urlopen.assert_not_called()
                    self.run.assert_not_called()

    def test_receipt_for_another_triple_forces_reinstall(self):
        # Deliberately share the synthetic archive/binary digests across hosts:
        # only the target triple can prevent reuse of the stale receipt here.
        with self.synthetic_pins():
            for old_pair in PINS:
                for new_pair, (target, _) in PINS.items():
                    if old_pair == new_pair:
                        continue
                    with self.subTest(old=old_pair, new=new_pair):
                        self.host(old_pair)
                        runtime.install(self.root)
                        self.urlopen.reset_mock()
                        self.run.reset_mock()
                        self.host(new_pair)
                        runtime.install(self.root)
                        self.assertEqual(self.urlopen.call_count, 1)
                        self.assertEqual(self.run.call_count, 1)
                        self.assert_download(target)
                        receipt = json.loads((self.root / 'tectonic.json').read_text())
                        self.assertEqual(receipt['target_triple'], target)

    def test_legacy_receipt_without_target_forces_reinstall(self):
        with self.synthetic_pins():
            runtime.install(self.root)
            path = self.root / 'tectonic.json'
            receipt = json.loads(path.read_text())
            receipt.pop('target_triple')
            path.write_text(json.dumps(receipt))
            self.urlopen.reset_mock()
            runtime.install(self.root)
            self.assertEqual(self.urlopen.call_count, 1)
            self.assertEqual(json.loads(path.read_text())['target_triple'], 'x86_64-unknown-linux-musl')

    def test_changed_binary_forces_reinstall(self):
        with self.synthetic_pins():
            binary = runtime.install(self.root)
            binary.write_bytes(b'altered binary')
            self.urlopen.reset_mock()
            runtime.install(self.root)
            self.assertEqual(self.urlopen.call_count, 1)
            self.assertEqual(binary.read_bytes(), BINARY)

    def test_archive_size_cap_is_enforced_even_with_matching_digest(self):
        self.raw = b'x' * (30 * 1024 * 1024 + 1)
        self.digest = hashlib.sha256(self.raw).hexdigest()
        with self.synthetic_pins(), self.assertRaisesRegex(ValueError, 'does not match the pinned digest'):
            runtime.install(self.root)
        self.assertEqual(list(self.root.iterdir()), [])
        self.run.assert_not_called()

    def test_archive_requires_exactly_one_tectonic_file(self):
        for members in [[('README', b'no binary')],
                        [('tectonic', BINARY), ('nested/tectonic', BINARY)]]:
            with self.subTest(members=[name for name, _ in members]):
                self.raw = archive_bytes(members)
                self.digest = hashlib.sha256(self.raw).hexdigest()
                with self.synthetic_pins(), self.assertRaisesRegex(ValueError, 'Unexpected TeX distribution contents'):
                    runtime.install(self.root)
                self.assertEqual(list(self.root.iterdir()), [])
        self.run.assert_not_called()

    def test_wrong_binary_version_does_not_write_receipt(self):
        self.run.return_value = subprocess.CompletedProcess([], 0, 'tectonic 0.0.0\n', '')
        with self.synthetic_pins(), self.assertRaisesRegex(ValueError, 'Unexpected installed TeX version'):
            runtime.install(self.root)
        self.assertFalse((self.root / 'tectonic.json').exists())

    def test_archive_ignores_symlink_and_hardlink_tectonic_members(self):
        for link_type in (tarfile.SYMTYPE, tarfile.LNKTYPE):
            for include_binary in (False, True):
                with self.subTest(link_type=link_type, include_binary=include_binary):
                    stream = io.BytesIO()
                    with tarfile.open(fileobj=stream, mode='w:gz') as archive:
                        payload = tarfile.TarInfo('payload')
                        payload.size = len(BINARY)
                        archive.addfile(payload, io.BytesIO(BINARY))
                        link = tarfile.TarInfo('tectonic')
                        link.type, link.linkname = link_type, 'payload'
                        archive.addfile(link)
                        if include_binary:
                            binary = tarfile.TarInfo('release/tectonic')
                            binary.size = len(BINARY)
                            archive.addfile(binary, io.BytesIO(BINARY))
                    self.raw = stream.getvalue()
                    self.digest = hashlib.sha256(self.raw).hexdigest()
                    root = self.root / (link_type.decode() + str(include_binary))
                    self.run.reset_mock()
                    with self.synthetic_pins():
                        if include_binary:
                            self.assertEqual(runtime.install(root).read_bytes(), BINARY)
                            self.assertEqual(self.run.call_count, 1)
                        else:
                            with self.assertRaisesRegex(ValueError, 'Unexpected TeX distribution contents'):
                                runtime.install(root)
                            self.assertEqual(list(root.iterdir()), [])
                            self.run.assert_not_called()


class RuntimeCompileTests(unittest.TestCase):
    def test_compile_passes_task_local_tectonic_cache_to_subprocess(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            task_runtime = root / '.runtime' / 'tex'
            source = root / 'note.tex'
            source.write_text('Synthetic TeX source; never compiled.\n')
            output = root / 'deliverables'
            binary = task_runtime / 'tectonic'
            pdf = b'%PDF-synthetic\n'

            def compile_stub(*args, **kwargs):
                (output / 'note.pdf').write_bytes(pdf)
                return subprocess.CompletedProcess(args[0], 0)

            with patch.object(runtime, 'install', return_value=binary) as install, \
                    patch.object(runtime.subprocess, 'run', side_effect=compile_stub) as run, \
                    patch.dict(runtime.os.environ, {'TECTONIC_CACHE_DIR': str(root / 'shared-cache')}):
                result = runtime.compile_pdf(source, output, task_runtime)

            install.assert_called_once_with(task_runtime)
            run.assert_called_once()
            environment = run.call_args.kwargs['env']
            cache = Path(environment['TECTONIC_CACHE_DIR'])
            self.assertEqual(cache, task_runtime / 'cache')
            self.assertTrue(cache.is_relative_to(task_runtime))
            self.assertTrue(cache.is_dir())
            self.assertEqual(environment['TECTONIC_CACHE_DIR'], environment['XDG_CACHE_HOME'])
            self.assertEqual(result, {'name': 'note.pdf', 'bytes': len(pdf),
                                     'sha256': hashlib.sha256(pdf).hexdigest(),
                                     'engine': 'tectonic-' + runtime.VERSION})


if __name__ == '__main__':
    unittest.main()
