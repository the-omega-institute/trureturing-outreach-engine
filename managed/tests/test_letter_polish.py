"""The local executor's final language pass keeps every link and attachment."""
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from managed import local_run


LINK = 'https://[2001:db8::1]/proof.lean'


class FakeProcess:
    args = ['codex']
    returncode = None

    def __init__(self, directory, body, hang):
        self.pid = os.getpgrp() + 2
        self.hang = hang
        if body is not None:
            (Path(directory) / 'polish' / 'body.txt').write_text(body)

    def wait(self, timeout=None):
        if self.hang and timeout is not None:
            time.sleep(timeout)
            raise local_run.subprocess.TimeoutExpired(self.args, timeout)
        self.returncode = -9 if self.hang else 0
        return self.returncode


def result(body):
    return {'outcome': 'completed', 'report': 'Draft ready.', 'packet': {'body': body}}


class PolishTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(os, 'killpg', side_effect=ProcessLookupError))
        self.enterContext(patch.object(local_run.control, 'settings', return_value={'first_names': ['Fixture']}))

    def run_polish(self, original, polished, *, hang=False):
        with tempfile.TemporaryDirectory() as temp:
            with patch.object(local_run.subprocess, 'Popen',
                              side_effect=lambda *a, **k: FakeProcess(temp, polished, hang)):
                out = local_run.polish(result(original), temp, {})
            skipped = (Path(temp) / 'polish' / 'skipped.txt')
            return out, skipped.read_text() if skipped.exists() else None

    def test_polished_body_replaces_draft(self):
        original = f'See {LINK} and note.pdf.'
        polished = f'Please see {LINK} and the attached note.pdf.'
        out, skipped = self.run_polish(original, polished)
        self.assertEqual(out['packet']['body'], polished)
        self.assertIsNone(skipped)
        self.assertIn('Final language pass', out['report'])

    def test_lost_link_or_attachment_keeps_original(self):
        original = f'See {LINK} and note.pdf.'
        out, skipped = self.run_polish(original, 'See the attached note.')
        self.assertEqual(out['packet']['body'], original)
        self.assertIn(LINK, skipped)
        self.assertIn('note.pdf', skipped)

    def test_failed_codex_keeps_original(self):
        out, skipped = self.run_polish('Original draft.', None)
        self.assertEqual(out['packet']['body'], 'Original draft.')
        self.assertIn('original body kept', skipped)

    @patch.object(local_run, 'POLISH_TIMEOUT', 0.01)
    def test_timeout_after_body_written_uses_polished_body(self):
        original = 'See note.pdf.'
        polished = 'Please see the attached note.pdf.'
        out, skipped = self.run_polish(original, polished, hang=True)
        self.assertEqual(out['packet']['body'], polished)
        self.assertIsNone(skipped)

    @patch.object(local_run, 'POLISH_TIMEOUT', 0.01)
    def test_timeout_without_body_keeps_original(self):
        out, skipped = self.run_polish('Original draft.', None, hang=True)
        self.assertEqual(out['packet']['body'], 'Original draft.')
        self.assertIn('exit -9', skipped)

    def test_no_reply_results_are_untouched(self):
        value = {'outcome': 'no-reply', 'report': 'No reply needed.', 'packet': None}
        self.assertEqual(local_run.polish(value, None, {}), value)


if __name__ == '__main__':
    unittest.main()
