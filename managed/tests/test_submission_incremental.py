"""Incremental receipt integration with synthetic mail and disposable file remotes."""
from contextlib import redirect_stdout, redirect_stderr
from datetime import datetime, timedelta
import copy
import io
import json
import os
import time
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit

from fixture_config import use_example_config
from managed import data_writes, run_log, submission_sync as sync, submissions
from managed.queue import GateError, canonical
from managed.mailbox import Graph, GraphMailbox
from managed.tests.fixture_clock import patch_sleep
from test_submission_sync import board


LIVE = '2026-10-30T00:00:00Z'
BRANCH = 'synthetic/live'


def instant(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def receipt(at='2026-11-10T12:00:00Z', arxiv_id='2611.99101'):
    return {'id': 'receipt-' + at + '-' + arxiv_id, 'receivedDateTime': at, 'internetMessageId': '<synthetic-receipt@example.invalid>',
            'subject': 'Synthetic public preprint',
            'from': {'emailAddress': {'address': 'synthetic@example.invalid'}},
            'uniqueBody': {'content': 'https://arxiv.org/abs/' + arxiv_id + 'v1'}}


def verified(value):
    return {'arxiv_id': value['arxiv_id'], 'arxiv_version': 'v1',
            'arxiv_url': value['arxiv_url'],
            'title': ('Extremal input entropy for deletion and insertion channels'
                      if value['arxiv_id'] == '2611.99101' else 'Synthetic recurrence identities'),
            'authors': ['Blaire Mercer', 'Avery Reed'], 'date': '2026-11-01',
            'abstract': 'We establish synthetic recurrence identities for the test fixture.'}


class Mailbox(GraphMailbox):
    """Synthetic Graph pages exercised through the real one-page adapter."""
    def __init__(self, rows=()):
        self.rows = list(rows)
        self.settings = {'live_since': LIVE}
        self.listings = []
        self.graph = Mock(request=self.request)

    def request(self, path, *, timeout):
        assert 0 < timeout <= 10
        query = parse_qs(urlsplit(path).query)
        assert query['$orderby'] == ['receivedDateTime asc']
        limit = int(query['$top'][0]); assert limit == 100
        start, end = query['$filter'][0].removeprefix('receivedDateTime ge ').split(' and receivedDateTime le ')
        rows = []
        for i, row in enumerate(self.rows):
            row.setdefault('id', 'synthetic-' + str(i))
            if instant(start) <= instant(row['receivedDateTime']) <= instant(end):
                rows.append(copy.deepcopy(row))
        rows.sort(key=lambda row: instant(row['receivedDateTime']))
        offset = int(query.get('$skip', ['0'])[0])
        page = rows[offset:offset + limit]
        self.listings.append((start, end, len(page)))
        result = {'value': page}
        if offset + limit < len(rows):
            query['$skip'] = [str(offset + limit)]
            result['@odata.nextLink'] = Graph.BASE + '/me/mailFolders/inbox/messages?' + urlencode(query, doseq=True)
        return result


class IncrementalSubmissionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / 'data'
        self.remote = Path(temporary.name) / 'remote.git'
        self.root.mkdir()
        self.enterContext(patch.dict(os.environ, {'GITHUB_ACTIONS': 'true', 'GIT_ALLOW_PROTOCOL': 'file'}))
        self.enterContext(patch.object(data_writes, 'DATA_BRANCH', BRANCH))
        self.enterContext(patch('managed.location.hosted', return_value=False))
        # Message-count scenarios use a deterministic clock. The partial-page
        # test below supplies an advancing clock to exercise elapsed expiry.
        self.enterContext(patch.object(sync, 'perf_counter', return_value=0.0))
        board(self.root)
        (self.root / 'tables/publications.json').write_text(json.dumps({
            'schema_version': 'research-publication.v1', 'publications': [], 'collaborations': [], 'notes': []}))
        submissions.render(self.root)
        self.git('init', '--quiet', '--bare', str(self.remote))
        self.git('init', '--quiet', '--initial-branch=' + BRANCH)
        self.git('add', 'tables')
        self.git('commit', '--quiet', '-m', 'Synthetic initial state')
        self.git('remote', 'add', 'origin', str(self.remote))
        self.git('push', '--quiet', 'origin', BRANCH)

    def git(self, *args):
        return subprocess.check_output(['git', '-c', 'user.name=Synthetic Test',
            '-c', 'user.email=synthetic@example.invalid', *args], cwd=self.root, text=True).strip()

    def read_board(self):
        return json.loads((self.root / 'tables/submissions.json').read_text())

    def remote_board(self):
        return json.loads(self.git('--git-dir=' + str(self.remote), 'show',
                                   'refs/heads/' + BRANCH + ':tables/submissions.json'))

    def remote_state(self):
        return json.loads(self.git('--git-dir=' + str(self.remote), 'show',
            'refs/heads/' + BRANCH + ':tables/submission-sync.json'))

    def run_sync(self, mailbox, until, verify=verified, *, push=True):
        original = sync.reconcile
        def reconcile(root, box):
            return original(root, box, until=until, verify=verify)
        output = io.StringIO()
        with patch.object(sync, 'load_config', return_value={'mailbox_adapter': 'microsoft-graph'}), \
                patch('managed.mailbox.configured', return_value=mailbox), \
                patch.object(sync, 'reconcile', side_effect=reconcile), redirect_stdout(output):
            result = sync.main(['--root', str(self.root), '--apply'] + (['--push'] if push else []))
        return result, json.loads(output.getvalue())

    def assert_clean(self):
        self.assertEqual(self.git('status', '--porcelain'), '')
        self.assertEqual(self.git('rev-parse', 'HEAD'),
                         self.git('--git-dir=' + str(self.remote), 'rev-parse', 'refs/heads/' + BRANCH))

    def test_first_small_batch_then_watermark_advances_with_same_board_catalog_commit(self):
        mailbox = Mailbox([receipt(), {'receivedDateTime': '2026-11-11T00:00:00Z',
                                     'subject': 'Synthetic ordinary message'}])
        code, report = self.run_sync(mailbox, '2026-11-12T00:00:00Z')
        self.assertEqual(code, 0)
        self.assertEqual(mailbox.listings, [(LIVE, '2026-11-12T00:00:00Z', 2)])
        self.assertEqual(self.remote_state(), {'watermark': '2026-11-12T00:00:00Z', 'last_full_sweep': '2026-11-12T00:00:00Z'})
        changed = set(self.git('diff-tree', '--no-commit-id', '--name-only', '-r', 'HEAD').splitlines())
        self.assertEqual(changed, {'tables/submissions.json', 'tables/SUBMISSIONS.md', 'tables/publications.json', 'tables/submission-sync.json'})
        self.assertEqual(len(report['updates']), 1)
        mailbox.rows.append(receipt('2026-11-12T12:00:00Z', '2611.99102'))
        self.run_sync(mailbox, '2026-11-13T00:00:00Z')
        self.assertEqual(mailbox.listings[-1][0], LIVE)
        self.assertEqual(self.remote_state()['watermark'], '2026-11-13T00:00:00Z')
        self.assert_clean()

    def test_overlap_reprocessing_deduplicates_board_updates_and_catalog(self):
        mailbox = Mailbox([receipt()])
        self.run_sync(mailbox, '2026-11-11T00:00:00Z')
        papers = self.read_board()['papers']
        no_repeat_lookup = Mock(side_effect=AssertionError('Already verified version must be skipped'))
        _, report = self.run_sync(mailbox, '2026-11-12T00:00:00Z', no_repeat_lookup)
        self.assertEqual(mailbox.listings[-1], (LIVE, '2026-11-12T00:00:00Z', 1))
        self.assertEqual(report['updates'], [])
        self.assertEqual(report['new_publications'], [])
        self.assertEqual(self.read_board()['papers'], papers)
        self.assertEqual(self.remote_state()['watermark'], '2026-11-12T00:00:00Z')
        self.assertEqual(len(json.loads((self.root / 'tables/publications.json').read_text())['publications']), 1)
        no_repeat_lookup.assert_not_called()
        self.assert_clean()

    def test_late_indexed_receipt_inside_overlap_is_processed(self):
        mailbox = Mailbox([{'receivedDateTime': '2026-11-11T00:00:00Z', 'id': 'synthetic-boundary', 'subject': 'Synthetic ordinary mail'}])
        self.run_sync(mailbox, '2026-11-12T00:00:00Z')
        mailbox.rows.append(receipt('2026-11-10T00:00:00Z'))
        _, report = self.run_sync(mailbox, '2026-11-13T00:00:00Z')
        self.assertEqual(len(report['updates']), 1)
        self.assertEqual(self.remote_board()['papers'][0]['arxiv_id'], '2611.99101')

    def test_deferred_verification_retries_independently_beyond_overlap(self):
        for failure, status in [('rate-limit', 'arxiv-unavailable'), ('unverified', 'verification-pending')]:
            with self.subTest(failure=failure):
                # Each subcase starts from the prior fully published state, with
                # a new version so both modes really exercise deferred verification.
                old = receipt('2026-11-02T00:00:00Z')
                old['uniqueBody']['content'] = 'https://arxiv.org/abs/2611.99101v2'
                if failure == 'unverified':
                    old['uniqueBody']['content'] = 'https://arxiv.org/abs/2611.99101v3'
                mailbox = Mailbox([old, receipt('2026-11-10T00:00:00Z', '2611.99102')])
                # Rewind the synthetic source to emulate newly indexed old mail.
                (self.root / 'tables/submission-sync.json').unlink(missing_ok=True)
                self.git('add', '-A', 'tables'); self.git('commit', '--quiet', '--allow-empty', '-m', 'Synthetic rewind')
                self.git('push', '--quiet', 'origin', BRANCH)
                def verify(value):
                    if value['arxiv_id'] == '2611.99101':
                        if failure == 'rate-limit':
                            raise HTTPError('https://synthetic.invalid/api', 429, 'Synthetic refusal', {}, None)
                        return None
                    return verified(value)
                _, report = self.run_sync(mailbox, '2026-11-11T00:00:00Z', verify)
                self.assertEqual(self.remote_state()['watermark'], '2026-11-11T00:00:00Z')
                self.assertEqual(self.remote_state()['pending'][0]['arxiv_id'], '2611.99101')
                self.assertEqual(report['deferred'][0]['reason'], status)
                def recovered(value):
                    return {**verified(value), 'arxiv_version': value['arxiv_version']}
                _, retry = self.run_sync(mailbox, '2026-11-22T00:00:00Z', recovered)
                self.assertEqual(mailbox.listings[-1][0], LIVE)
                self.assertEqual(retry['deferred'], [])
                self.assertEqual(self.remote_state()['watermark'], '2026-11-22T00:00:00Z')
                self.assertEqual(len(json.loads((self.root / 'tables/publications.json').read_text())['publications']), 2)
                self.assert_clean()

    def test_failed_push_changes_neither_checkout_head_index_nor_remote_watermark(self):
        before = {path: path.read_bytes() for path in (self.root / 'tables').iterdir()}
        head = self.git('rev-parse', 'HEAD')
        hook = self.remote / 'hooks/pre-receive'
        hook.write_text('#!/bin/sh\nexit 1\n'); hook.chmod(0o755)
        mailbox = Mailbox([receipt()])
        code, report = self.run_sync(mailbox, '2026-11-12T00:00:00Z')
        self.assertEqual(code, 1)
        self.assertEqual(report['commit'], {'committed': False, 'reason': 'push-failed'})
        self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.assertNotIn('reconciliation', self.remote_board())
        for path, raw in before.items():
            self.assertEqual(path.read_bytes(), raw)
        self.assert_clean()
        hook.unlink()
        code, _ = self.run_sync(mailbox, '2026-11-13T00:00:00Z')
        self.assertEqual(code, 0)
        self.assertEqual(mailbox.listings[-1][0], LIVE)
        self.assertIn('watermark', self.remote_state())
        self.assert_clean()

    def test_idle_runs_durably_advance_cutoff_and_same_cutoff_is_idempotent(self):
        mailbox = Mailbox()
        for cutoff in ['2026-11-10T00:00:00Z', '2026-11-11T00:00:00Z']:
            _, report = self.run_sync(mailbox, cutoff)
            self.assertEqual(report['status'], 'idle')
            self.assertTrue(report['commit']['committed'])
            self.assertEqual(self.remote_state()['watermark'], cutoff)
        head = self.git('rev-parse', 'HEAD')
        _, repeated = self.run_sync(mailbox, '2026-11-11T00:00:00Z')
        self.assertNotIn('commit', repeated)
        self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.assertEqual(mailbox.listings[-1][0], '2026-11-09T00:00:00Z')
        self.assert_clean()

    def test_apply_without_push_cannot_advance_cursor(self):
        self.run_sync(Mailbox([receipt()]), '2026-11-12T00:00:00Z', push=False)
        self.assertNotIn('reconciliation', self.read_board())
        self.assertNotIn('reconciliation', self.remote_board())

    def test_public_timing_lines_are_aggregate_numbers_only(self):
        lines = []
        token = run_log.OUTPUT.set(lines.append)
        try:
            _, report = self.run_sync(Mailbox([receipt()]), '2026-11-12T00:00:00Z')
            self.run_sync(Mailbox([receipt()]), '2026-11-12T00:00:00Z')
            self.run_sync(Mailbox([receipt()]), '2026-11-12T00:00:00Z')
        finally:
            run_log.OUTPUT.reset(token)
        self.assertEqual(set(report['timings']), {'listing_seconds', 'verification_seconds', 'push_seconds'})
        health_lines = [line for line in lines if line.startswith('receipts-health ')]
        self.assertEqual(len(health_lines), 3)
        lines = [line for line in lines if line.startswith('tick-phase ')]
        self.assertEqual(len(lines), 9)
        for line, phase in zip(lines, ('listing', 'verification', 'push') * 3):
            self.assertRegex(line, r'^tick-phase receipts-' + phase + r' [0-9]+\.[0-9]{3}s units=[0-9]+$')
        self.assertEqual(lines[-1], 'tick-phase receipts-push 0.000s units=0')

    def backlog(self, count):
        start = instant(LIVE)
        return Mailbox([receipt((start + timedelta(minutes=52 * i)).isoformat().replace('+00:00', 'Z'),
                                '2611.' + str(90000 + i)) for i in range(count)])

    def test_backlog_of_several_batches_converges_in_eleven_runs_without_duplicate_updates(self):
        mailbox = self.backlog(1081)
        verification = Mock(side_effect=verified)
        # The first identity maps to the board; the rest are distinct catalog entries.
        mailbox.rows[0] = receipt(LIVE)
        updates = additions = 0
        for run in range(11):
            code, report = self.run_sync(mailbox, '2026-12-08T00:00:00Z', verification)
            self.assertEqual(code, 0)
            self.assertEqual(report['processed_messages'], 100 if run == 0 else (99 if run < 10 else 90))
            updates += len(report['updates']); additions += len(report['new_publications'])
            state = self.remote_state()
            self.assertEqual('scan' in state, run < 10)
            self.assert_clean()
        self.assertEqual(updates, 1)
        self.assertEqual(additions, 1081)
        self.assertEqual(verification.call_count, 1081)
        self.assertEqual([listing[2] for listing in mailbox.listings], [100] * 10 + [91])
        self.assertEqual(state, {'watermark': '2026-12-08T00:00:00Z', 'last_full_sweep': '2026-12-08T00:00:00Z'})
        _, replay = self.run_sync(mailbox, '2026-12-08T00:15:00Z')
        self.assertEqual(replay['updates'], [])
        self.assertEqual(replay['new_publications'], [])
        self.assertEqual(mailbox.listings[-1][2], 56)

    def test_killed_mid_batch_loses_only_current_batch_and_retries_original_page(self):
        mailbox = self.backlog(250)
        self.run_sync(mailbox, '2026-12-08T00:00:00Z')
        durable = self.remote_state(); head = self.git('rev-parse', 'HEAD')
        calls = []
        def killed(value):
            calls.append(value['arxiv_id'])
            if len(calls) == 51:
                raise KeyboardInterrupt('Synthetic process killed mid-batch')
            return verified(value)
        with self.assertRaises(KeyboardInterrupt):
            self.run_sync(mailbox, '2026-12-08T00:00:00Z', killed)
        self.assertEqual(len(calls), 51)
        self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.assertEqual(self.remote_state(), durable)
        self.assert_clean()
        retried = Mock(side_effect=verified)
        for _ in range(2):
            self.run_sync(mailbox, '2026-12-08T00:00:00Z', retried)
        self.assertEqual(retried.call_count, 150)
        self.assertEqual(retried.call_args_list[0].args[0]['arxiv_id'], calls[0])
        self.assertEqual(len(json.loads((self.root / 'tables/publications.json').read_text())['publications']), 250)
        self.assertNotIn('scan', self.remote_state())
        self.assert_clean()

    def test_elapsed_budget_checkpoints_partial_page_and_tied_timestamps(self):
        mailbox = self.backlog(150)
        for row in mailbox.rows:
            row['receivedDateTime'] = LIVE
        elapsed = [0.0]
        def slow(value):
            elapsed[0] += 10.0
            return verified(value)
        with patch.object(sync, 'perf_counter', side_effect=lambda: elapsed[0]):
            _, report = self.run_sync(mailbox, '2026-12-08T00:00:00Z', slow)
        self.assertEqual(report['processed_messages'], 2)
        state = self.remote_state()
        self.assertEqual(len(state['scan']['completed']), 2)
        self.assertNotIn('page', state['scan'])
        verifier = Mock(side_effect=verified)
        self.run_sync(mailbox, '2026-12-08T00:00:00Z', verifier)
        self.assertEqual(verifier.call_count, 98)
        self.assertEqual(self.remote_state()['watermark'], LIVE)
        self.run_sync(mailbox, '2026-12-08T00:00:00Z', verifier)
        self.assertEqual(verifier.call_count, 148)
        self.assertNotIn('scan', self.remote_state())
        self.assertEqual(len(json.loads((self.root / 'tables/publications.json').read_text())['publications']), 150)
        self.assert_clean()

    def test_deletion_between_runs_cannot_skip_first_receipt_of_next_page(self):
        mailbox = self.backlog(250)
        wanted = mailbox.rows[100]['uniqueBody']['content']
        self.run_sync(mailbox, '2026-12-08T00:00:00Z')
        mailbox.rows.pop(5)
        verification = Mock(side_effect=verified)
        for _ in range(2):
            self.run_sync(mailbox, '2026-12-08T00:00:00Z', verification)
        self.assertIn(wanted, [call.args[0]['arxiv_url'] for call in verification.call_args_list])
        self.assertEqual(verification.call_count, 150)
        self.assertNotIn('scan', self.remote_state())
        self.assertNotIn('page', json.dumps(self.remote_state()))
        self.assert_clean()

    def test_late_move_older_than_overlap_is_found_by_batched_daily_full_sweep(self):
        mailbox = Mailbox()
        self.run_sync(mailbox, '2026-11-20T00:00:00Z')
        mailbox.rows.append(receipt('2026-11-10T00:00:00Z'))
        verifier = Mock(side_effect=verified)
        self.run_sync(mailbox, '2026-11-20T12:00:00Z', verifier)
        verifier.assert_not_called()
        _, report = self.run_sync(mailbox, '2026-11-21T00:00:00Z', verifier)
        self.assertEqual(verifier.call_count, 1)
        self.assertEqual(len(report['updates']), 1)
        self.assertEqual(mailbox.listings[-1][0], LIVE)

    def other_clone(self):
        other = self.root.parent / 'other'
        self.git('clone', '--quiet', '--branch', BRANCH, str(self.remote), str(other))
        return other

    def test_contents_api_style_catalog_update_before_publication_is_preserved(self):
        other = self.other_clone()
        def race(value):
            path = other / 'tables/publications.json'
            catalog = json.loads(path.read_text())
            catalog['notes'].append({'id': 'synthetic-note', 'enrollment': 'reviewed'})
            path.write_text(json.dumps(catalog))
            self.git('-C', str(other), 'add', 'tables/publications.json')
            self.git('-C', str(other), 'commit', '--quiet', '-m', 'Synthetic contents API registration')
            self.git('-C', str(other), 'push', '--quiet', 'origin', BRANCH)
            return verified(value)
        code, report = self.run_sync(Mailbox([receipt()]), '2026-12-08T00:00:00Z', race)
        self.assertEqual(code, 0)
        self.assertTrue(report['commit']['committed'])
        catalog = json.loads((self.root / 'tables/publications.json').read_text())
        self.assertEqual(catalog['notes'], [{'id': 'synthetic-note', 'enrollment': 'reviewed'}])
        self.assertEqual(len(catalog['publications']), 1)
        self.assertEqual(self.git('rev-parse', 'HEAD^'), self.git('-C', str(other), 'rev-parse', 'HEAD'))
        self.assert_clean()

    def test_non_fast_forward_during_push_retries_once_on_fresh_tip(self):
        other = self.other_clone()
        (other / 'other-writer.txt').write_text('Synthetic concurrent data\n')
        self.git('-C', str(other), 'add', 'other-writer.txt')
        self.git('-C', str(other), 'commit', '--quiet', '-m', 'Synthetic race')
        winner = self.git('-C', str(other), 'rev-parse', 'HEAD')
        hook = self.root / '.git/hooks/pre-push'
        import shlex
        hook.write_text('#!/bin/sh\nif [ ! -e "$0.once" ]; then\n  touch "$0.once"\n  git -C ' +
                        shlex.quote(str(other)) + ' push --quiet origin ' + BRANCH + '\nfi\n')
        hook.chmod(0o755)
        code, report = self.run_sync(Mailbox([receipt()]), '2026-12-08T00:00:00Z')
        self.assertEqual(code, 0)
        self.assertTrue(report['commit']['committed'])
        self.assertEqual(self.git('rev-parse', 'HEAD^'), winner)
        self.assertTrue((self.root / 'other-writer.txt').is_file())
        self.assert_clean()

    def test_idle_fifteen_minute_ticks_only_commit_cursor_hourly_and_leave_board_bytes_alone(self):
        original = (self.root / 'tables/submissions.json').read_bytes()
        self.run_sync(Mailbox(), '2026-11-20T00:00:00Z')
        head = self.git('rev-parse', 'HEAD')
        for minute in (15, 30, 45):
            _, report = self.run_sync(Mailbox(), f'2026-11-20T00:{minute}:00Z')
            self.assertNotIn('commit', report)
            self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.run_sync(Mailbox(), '2026-11-20T01:00:00Z')
        self.assertNotEqual(self.git('rev-parse', 'HEAD'), head)
        self.assertEqual((self.root / 'tables/submissions.json').read_bytes(), original)
        self.assertEqual(self.git('diff-tree', '--no-commit-id', '--name-only', '-r', 'HEAD'), 'tables/submission-sync.json')
        raw = (self.root / 'tables/submission-sync.json').read_text()
        self.assertIn('\n  "watermark"', raw)

    def test_owned_failures_require_distinct_runs_spanning_fourteen_days(self):
        old = receipt(LIVE)
        old['uniqueBody']['content'] = ('Title: ' + self.read_board()['papers'][0]['title'] +
            '\nAuthors: Blaire Mercer; Avery Reed\n' + old['uniqueBody']['content'])
        mailbox = Mailbox([old])
        failed = Mock(return_value=None)
        self.run_sync(mailbox, '2026-11-20T00:00:00Z', failed)
        self.assertNotIn('receipt_attention', self.remote_board())
        self.assertEqual(self.remote_state()['pending'][0]['failure_runs'], 1)
        self.assertTrue(self.remote_state()['pending'][0]['owned'])
        self.assertEqual(self.remote_state()['watermark'], '2026-11-20T00:00:00Z')
        self.run_sync(mailbox, '2026-12-03T23:00:00Z', failed)
        self.assertNotIn('receipt_attention', self.remote_board())
        _, report = self.run_sync(mailbox, '2026-12-04T00:00:00Z', failed)
        item = self.remote_board()['receipt_attention'][0]
        self.assertEqual(item['arxiv_id'], '2611.99101')
        self.assertEqual(item['failure_runs'], 3)
        self.assertEqual(item['first_failed_at'], '2026-11-20T00:00:00Z')
        self.assertEqual(item['last_failed_at'], '2026-12-04T00:00:00Z')
        text = (self.root / 'tables/SUBMISSIONS.md').read_text()
        self.assertIn('lookup failed in 3 distinct runs', text)
        self.assertNotIn('remained unverified', text)
        self.assertEqual(report['attention'], [item])
        self.run_sync(mailbox, '2026-12-04T01:00:00Z')
        self.assertNotIn('receipt_attention', self.remote_board())
        self.assertNotIn('pending', self.remote_state())

    def test_old_unrelated_reference_never_enters_attention(self):
        mailbox = Mailbox([receipt(LIVE)])
        failed = Mock(side_effect=TimeoutError('Synthetic transient lookup'))
        for cutoff in ('2026-11-20T00:00:00Z', '2026-12-05T00:00:00Z'):
            _, report = self.run_sync(mailbox, cutoff, failed)
            self.assertEqual(report['attention'], [])
            self.assertNotIn('receipt_attention', self.remote_board())
        self.assertEqual(failed.call_count, 1)
        self.assertNotIn('pending', self.remote_state())

    def test_daily_sweep_uses_remaining_budget_after_new_incremental_mail(self):
        mailbox = Mailbox([{'id': 'ordinary-%04d' % i,
            'receivedDateTime': (instant(LIVE) + timedelta(minutes=40 * i)).isoformat().replace('+00:00', 'Z'),
            'subject': 'Synthetic ordinary mail'} for i in range(1100)])
        for _ in range(12):
            self.run_sync(mailbox, '2026-12-08T00:00:00Z')
            if 'scan' not in self.remote_state():
                break
        self.assertNotIn('scan', self.remote_state())
        seen = Mock(side_effect=verified)
        for i in range(4):
            at = (instant('2026-12-09T00:15:00Z') + timedelta(minutes=15 * i)).isoformat().replace('+00:00', 'Z')
            identity = '2611.%05d' % (99101 + i)
            mailbox.rows.append(receipt(at, identity))
            start = len(mailbox.listings)
            _, report = self.run_sync(mailbox, at, seen)
            self.assertIn(identity, [call.args[0]['arxiv_id'] for call in seen.call_args_list])
            self.assertEqual(self.remote_state()['watermark'], at)
            self.assertIn('sweep', self.remote_state())
            self.assertNotIn('scan', self.remote_state())
            self.assertLessEqual(report['processed_messages'], 100)
            self.assertGreater(instant(mailbox.listings[start][0]), instant(LIVE))
            self.assertEqual(self.remote_state()['sweep']['until'], '2026-12-09T00:15:00Z')
        for _ in range(12):
            self.run_sync(mailbox, '2026-12-09T01:15:00Z')
            if 'sweep' not in self.remote_state():
                break
        self.assertNotIn('sweep', self.remote_state())
        self.assertEqual(self.remote_state()['last_full_sweep'], '2026-12-09T00:15:00Z')
        self.assert_clean()

    def test_twenty_failing_identifiers_cannot_starve_daily_sweep_or_commit_idle_runs(self):
        bad = {'2611.%05d' % (80000 + i) for i in range(20)}
        message = receipt('2026-10-30T00:52:00Z')
        message['uniqueBody']['content'] = '\n'.join(
            'https://arxiv.org/abs/' + identity + 'v1' for identity in sorted(bad))
        mailbox = Mailbox([message] + [{'id': 'ordinary-%04d' % i,
            'receivedDateTime': (instant(LIVE) + timedelta(minutes=52 * i)).isoformat().replace('+00:00', 'Z'),
            'subject': 'Synthetic ordinary mail'} for i in range(2, 30)])
        elapsed, retry_seconds, seen = [0.0], [1.0], []
        def flaky(value):
            seen.append(value['arxiv_id'])
            if value['arxiv_id'] in bad:
                elapsed[0] += retry_seconds[0]
                raise ValueError('Synthetic persistent verification failure')
            elapsed[0] += 1.0
            return verified(value)
        with patch.object(sync, 'perf_counter', side_effect=lambda: elapsed[0]):
            for _ in range(4):
                self.run_sync(mailbox, '2026-11-05T00:00:00Z', flaky)
            self.assertNotIn('scan', self.remote_state())
            self.assertEqual(len(self.remote_state()['pending']), 20)
            self.assertEqual(len(seen), 20)
            mailbox.rows.append(receipt('2026-11-02T00:00:00Z'))
            for i in range(6):
                # Full-length failures would exhaust the lookup allowance if
                # retries ran ahead of the due sweep on this first daily tick.
                retry_seconds[0] = 10.0 if i == 0 else 1.0
                now = (instant('2026-11-06T00:15:00Z') + timedelta(minutes=15 * i)).isoformat().replace('+00:00', 'Z')
                before = len(seen)
                _, report = self.run_sync(mailbox, now, flaky)
                retries = [identity for identity in seen[before:] if identity in bad]
                self.assertLessEqual(len(retries), 4)
                self.assertLessEqual(report['processed_messages'] + len(retries), 100)
                self.assertNotIn('sweep', self.remote_state())
            self.assertEqual(self.remote_state()['last_full_sweep'], '2026-11-06T00:15:00Z')
            self.assertEqual(self.remote_board()['papers'][0]['arxiv_status'], 'public')
            self.assertEqual(seen.count('2611.99101'), 1)
            self.assertTrue(all(seen.count(identity) >= 2 for identity in bad))
            # Drain the remaining eligible retries at this cutoff, then two
            # later ticks have neither a due lookup nor new scan progress.
            for _ in range(5):
                before = len(seen)
                self.run_sync(mailbox, now, flaky)
                if len(seen) == before:
                    break
            else:
                self.fail('Retry backoff never became idle')
            head = self.git('rev-parse', 'HEAD')
            pending = self.remote_state()['pending']
            for minute in (31, 32):
                _, report = self.run_sync(mailbox, f'2026-11-06T01:{minute}:00Z', flaky)
                self.assertEqual(report['status'], 'idle')
                self.assertEqual(report['processed_identifiers'], 0)
                self.assertNotIn('commit', report)
                self.assertEqual(self.remote_state()['pending'], pending)
                self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.assert_clean()

    def test_overlap_cannot_bypass_retry_backoff_and_expired_references_are_dropped(self):
        mailbox = Mailbox([receipt('2026-11-10T00:00:00Z')])
        failed = Mock(return_value=None)
        self.run_sync(mailbox, '2026-11-10T00:00:00Z', failed)
        self.run_sync(mailbox, '2026-11-10T00:15:00Z', failed)
        self.assertEqual(failed.call_count, 2)
        pending = self.remote_state()['pending']
        head = self.git('rev-parse', 'HEAD')
        for cutoff in ('2026-11-10T00:16:00Z', '2026-11-10T00:30:00Z'):
            _, report = self.run_sync(mailbox, cutoff, failed)
            self.assertEqual(failed.call_count, 2)
            self.assertNotIn('commit', report)
            self.assertEqual(self.remote_state()['pending'], pending)
            self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.run_sync(mailbox, '2026-11-10T00:45:00Z', failed)
        self.assertEqual(failed.call_count, 3)
        # Both the full sweep and retry lane must respect expiry before lookup.
        self.run_sync(mailbox, '2026-11-24T00:00:00Z', failed)
        self.assertEqual(failed.call_count, 3)
        self.assertNotIn('pending', self.remote_state())
        self.assertNotIn('receipt_attention', self.remote_board())
        self.assert_clean()

    def test_budget_expiry_keeps_verified_identifiers_and_resumes_message(self):
        message = receipt()
        message['uniqueBody']['content'] += ' https://arxiv.org/abs/2611.99102v1'
        elapsed = [0.0]
        verifier = Mock(side_effect=lambda value: (elapsed.__setitem__(0, 21.0), verified(value))[1])
        with patch.object(sync, 'perf_counter', side_effect=lambda: elapsed[0]):
            _, report = self.run_sync(Mailbox([message]), '2026-11-12T00:00:00Z', verifier)
        self.assertEqual(report['processed_messages'], 0)
        self.assertEqual(report['processed_identifiers'], 1)
        self.assertEqual(report['deferred'], [])
        self.assertEqual(len(report['updates']), 1)
        self.assertEqual(self.remote_state()['scan']['partial']['completed'], ['2611.99101@v1'])
        retried = Mock(side_effect=verified)
        _, retry = self.run_sync(Mailbox([message]), '2026-11-12T00:00:00Z', retried)
        self.assertEqual(retried.call_count, 1)
        self.assertEqual(retried.call_args.args[0]['arxiv_id'], '2611.99102')
        self.assertEqual(retry['processed_messages'], 1)
        self.assertNotIn('scan', self.remote_state())

    def test_twenty_five_links_finish_without_losing_or_repeating_identifiers(self):
        big = receipt('2026-10-30T00:01:00Z')
        big['uniqueBody']['content'] = '\n'.join(
            'https://arxiv.org/abs/2611.%05dv1' % (90000 + i) for i in range(25))
        later = receipt('2026-10-30T00:02:00Z')
        mailbox = Mailbox([{'id': 'ordinary', 'receivedDateTime': LIVE, 'subject': 'Synthetic ordinary mail'}, big, later])
        seen = []
        for _ in range(6):
            elapsed = [0.0]
            def slow(value):
                elapsed[0] += 3.0
                seen.append(value['arxiv_id'])
                return verified(value)
            with patch.object(sync, 'perf_counter', side_effect=lambda: elapsed[0]):
                _, report = self.run_sync(mailbox, '2026-12-08T00:00:00Z', slow)
            self.assertEqual(report['deferred'], [])
            if 'scan' not in self.remote_state():
                break
            self.assertIn(report['status'], {'updated', 'in-progress'})
        self.assertNotIn('scan', self.remote_state())
        self.assertEqual(len(seen), 26)
        self.assertEqual(len(set(seen)), 26)
        self.assertEqual(self.remote_board()['papers'][0]['arxiv_status'], 'public')
        self.assertEqual(len(json.loads((self.root / 'tables/publications.json').read_text())['publications']), 26)
        self.assertEqual(self.remote_state()['watermark'], '2026-12-08T00:00:00Z')
        self.assert_clean()

    def test_remote_board_edit_reports_a_conflict_and_does_not_publish_cursor(self):
        other = self.other_clone()
        board_path = other / 'tables/submissions.json'
        data = json.loads(board_path.read_text())
        data['papers'][0]['target_journal'] = 'Journal B (synthetic operator edit)'
        board_path.write_text(json.dumps(data))
        self.git('-C', str(other), 'commit', '--quiet', '-am', 'Synthetic operator edit')
        self.git('-C', str(other), 'push', '--quiet', 'origin', BRANCH)
        head = self.git('rev-parse', 'HEAD')
        code, report = self.run_sync(Mailbox([receipt()]), '2026-12-08T00:00:00Z')
        self.assertEqual(code, 1)
        self.assertEqual(report['commit']['reason'], 'conflict')
        self.assertIn('conflict', report['commit']['error'])
        self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.assertEqual(self.remote_board()['papers'][0]['target_journal'], data['papers'][0]['target_journal'])
        self.assertNotIn('arxiv_status', self.remote_board()['papers'][0])



class SubmissionBoundaryTests(unittest.TestCase):
    def test_bounded_graph_read_uses_native_timeout_without_retry_or_sleep(self):
        with patch('managed.mailbox.recording.open', side_effect=TimeoutError) as opened, \
                patch_sleep('managed.mailbox.time', Mock(side_effect=AssertionError('No in-call retries'))):
            with self.assertRaises(TimeoutError):
                Graph('synthetic-token').request('/me/mailFolders/inbox/messages', timeout=1.25)
        self.assertEqual(opened.call_count, 1)
        self.assertEqual(opened.call_args.kwargs['timeout'], 1.25)

    def test_schema_strictly_validates_optional_state(self):
        with tempfile.TemporaryDirectory() as folder:
            board(folder)
            path = Path(folder) / 'tables/submissions.json'
            original = json.loads(path.read_text())
        submissions.validate_data(original)
        for invalid in [None, False, [], '', {}, {'watermark': LIVE, 'extra': 1},
                        {'watermark': None}, {'watermark': 1}, {'watermark': False},
                        {'watermark': '2026-11-01'}, {'watermark': '2026-11-01T00:00:00'},
                        {'watermark': '2026-02-30T00:00:00Z'}, {'watermark': '2026-11-01T24:00:00Z'},
                        {'watermark': '2026-11-01T00:00:00+24:00'}, {'watermark': LIVE + '\n'}]:
            with self.subTest(invalid=invalid), self.assertRaises(GateError):
                submissions.validate_data({**original, 'reconciliation': invalid})
        for stamp in [LIVE, '2026-11-01T08:00:00+08:00', '2026-11-01T00:00:00.1234567Z']:
            submissions.validate_data({**original, 'reconciliation': {'watermark': stamp}})

    def test_live_boundary_floor_future_cursor_and_received_bounds(self):
        with tempfile.TemporaryDirectory() as folder:
            board(folder)
            root = Path(folder); path = root / 'tables/submissions.json'
            original = path.read_bytes()
            for live in [None, '', '2026-11-01', '2026-11-01T00:00:00', '2026-11-20T00:00:00Z']:
                mailbox = Mailbox(); mailbox.settings['live_since'] = live
                with self.subTest(live=live), self.assertRaises(GateError):
                    sync.reconcile(root, mailbox, until='2026-11-12T00:00:00Z')
                self.assertEqual(mailbox.listings, [])
            for cursor in ['2026-10-01T00:00:00Z', '2026-10-30T08:00:00+08:00', '2026-10-31T00:00:00Z']:
                data = json.loads(original); data['reconciliation'] = {'watermark': cursor}
                path.write_text(canonical(data))
                mailbox = Mailbox()
                sync.reconcile(root, mailbox, until='2026-11-12T00:00:00Z')
                self.assertEqual(mailbox.listings[-1][0], LIVE)
            data['reconciliation'] = {'watermark': '2026-11-13T00:00:00Z'}
            path.write_text(canonical(data))
            mailbox = Mailbox()
            with self.assertRaises(GateError):
                sync.reconcile(root, mailbox, until='2026-11-12T00:00:00Z')
            self.assertEqual(mailbox.listings, [])
            path.write_bytes(original)
            for stamp in [None, 'invalid', '2026-10-29T23:59:59Z', '2026-11-12T00:00:01Z']:
                mailbox = Mock(settings={'live_since': LIVE})
                mailbox.submission_page.return_value = ([{'receivedDateTime': stamp, 'id': 'synthetic-boundary',
                                                         'subject': 'Synthetic ordinary mail'}], None)
                with self.subTest(stamp=stamp), self.assertRaises(GateError):
                    sync.reconcile(root, mailbox, until='2026-11-12T00:00:00Z')
                self.assertEqual(path.read_bytes(), original)


def setUpModule():
    use_example_config()


class SubmissionRuntimeTests(unittest.TestCase):
    def test_timeout_kills_adapter_and_its_git_helper_process_group(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'rust/target/release/outreach-creation-recovery'
            binary.parent.mkdir(parents=True)
            marker = root / 'child.pid'
            import shlex
            binary.write_text('#!/bin/sh\n/bin/sleep 60 &\n'
                'task_child=$!\nprintf "%s" "$task_child" > ' + shlex.quote(str(marker)) +
                '\nwait "$task_child"\n')
            binary.chmod(0o755)
            with patch.object(submissions, 'ENGINE_ROOT', root):
                with self.assertRaises(subprocess.TimeoutExpired):
                    submissions.sync_native('limits', timeout=1)
            self.assertTrue(marker.exists())
            pid = int(marker.read_text())
            deadline = time.monotonic() + 1
            while time.monotonic() < deadline:
                try:
                    os.getpgid(pid)
                except ProcessLookupError:
                    return
                time.sleep(0.01)
            # A terminated helper may still be waiting for its parent to reap it.
            state = subprocess.run(['ps', '-p', str(pid), '-o', 'stat='], text=True, capture_output=True).stdout.strip()
            self.assertTrue(not state or state.startswith('Z'), state)

    def test_no_binary_coverage_maintenance_check_accepts_legacy_and_separate_cursor(self):
        from managed import maintenance, registry, location
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            board(root)
            path = root / 'tables/submissions.json'
            data = json.loads(path.read_text())
            data['reconciliation'] = {'watermark': LIVE, 'scan': {
                'since': LIVE, 'until': '2026-12-08T00:00:00Z', 'page':
                "https://graph.microsoft.com/v1.0/me/mailFolders('inbox')/messages?$skip=100",
                'completed': [], 'fence': None}}
            path.write_text(json.dumps(data))
            tables = {'contacts': {'contacts': []}, 'positive': {'entries': []},
                'refusals': {'refusals': []}, 'threads': {'lines': []}, 'projects': {'projects': []},
                'results': {'source_commit': 'a' * 40, 'results': []},
                'workspaces': {'workspaces': []}, 'operations': {}, 'decisions': {}, 'publications': {}}
            for name, table in tables.items():
                (root / 'tables' / (name + '.json')).write_text(json.dumps(table))
            (root / 'tables/submission-sync.json').write_text(json.dumps({'watermark': LIVE}))
            with patch.object(submissions, 'ENGINE_ROOT', root / 'absent-native'), \
                    patch.object(maintenance, 'ROOT', root), \
                    patch.object(maintenance, 'load_config', return_value=location.example_config()), \
                    patch.object(maintenance, 'check_config', return_value={}), \
                    patch.object(submissions, 'sync_native', side_effect=AssertionError('Read-only native dependency')):
                registry.render(root)
                result = maintenance.check()
                self.assertEqual(result['submissions']['total'], 1)

    def test_failed_and_no_progress_runs_record_consecutive_counts_even_if_publication_fails(self):
        previous = {'consecutive_failed': 3, 'consecutive_no_progress': 4}
        original = submissions.sync_native
        def native(operation, **inputs):
            return previous if operation == 'health-history' else original(operation, **inputs)
        lines = []
        token = run_log.OUTPUT.set(lines.append)
        try:
            with patch('managed.location.hosted', return_value=True), \
                    patch.object(submissions, 'sync_native', side_effect=native), \
                    patch.object(sync, '_main', side_effect=TimeoutError('Synthetic publication timeout')), \
                    redirect_stderr(io.StringIO()):
                with self.assertRaises(TimeoutError):
                    sync.main([])
        finally:
            run_log.OUTPUT.reset(token)
        health = json.loads(lines[-1].removeprefix('receipts-health '))
        self.assertEqual(health, {'consecutive_failed': 4, 'consecutive_no_progress': 5, 'history_available': True})

    def test_receipt_log_names_keep_the_existing_workflow_and_run_retention_binding(self):
        name = run_log.log_name().removesuffix('.log') + '-submissions.log'
        self.assertEqual(run_log.log_run_id(name), run_log.coordinator_run_id())
        self.assertEqual(run_log.log_workflow_id(name), run_log.log_workflow_id(name.replace('-submissions.log', '.log')))

    def test_native_health_history_reads_latest_retained_receipt_log_with_synthetic_gh(self):
        import shlex
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release = root / 'release.json'
            release.write_text(json.dumps({'id': 42, 'assets': []}))
            assets = root / 'assets.json'
            assets.write_text(json.dumps([[
                {'id': 1, 'name': 'run-log-0001-submissions.log'},
                {'id': 2, 'name': 'run-log-0002-submissions.log'},
                {'id': 3, 'name': 'run-log-0003-other.log'}], [
                {'id': 4, 'name': 'run-log-0004-submissions.log'}]]))
            summary = {'consecutive_failed': 7, 'consecutive_no_progress': 8, 'history_available': True}
            log = root / 'receipt.log'
            log.write_text('synthetic private run\nreceipts-health ' + json.dumps(summary) + '\n')
            gh = root / 'gh'
            gh.write_text('#!/bin/sh\ncase "$2" in\n'
                '*/releases/tags/outreach-control) cat ' + shlex.quote(str(release)) + ';;\n'
                '*/releases/42/assets?per_page=100) [ "$3" = --paginate ] && [ "$4" = --slurp ] && cat ' + shlex.quote(str(assets)) + ';;\n'
                '*/releases/assets/4) cat ' + shlex.quote(str(log)) + ';;\n'
                '*) exit 1;;\nesac\n')
            gh.chmod(0o755)
            with patch.dict(os.environ, {'PATH': str(root) + os.pathsep + os.environ['PATH']}):
                self.assertEqual(submissions.sync_native('health-history', repository='synthetic/data', timeout=5), summary)

    def test_retained_receipt_log_upload_has_a_shared_five_second_artifact_deadline(self):
        from managed.tick import artifact_io_timeout
        observed = []
        logs = []
        def upload(path, tick):
            observed.append(artifact_io_timeout())
            logs.append(path.name)
        with patch.dict(os.environ, {'OUTREACH_PUBLIC_LOG': '1'}), \
                patch.object(run_log, '_upload', side_effect=upload), \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(run_log.public_run(lambda: 0, 'submissions'), 0)
        self.assertTrue(0 < observed[0] <= 5)
        self.assertTrue(logs[0].endswith('-submissions.log'))


    def test_publishing_coauthored_metadata_alongside_a_deferral_is_progress(self):
        lines = []
        def partial_progress(argv):
            sync._OUTCOME.set({'status': 'updated', 'updates': [], 'deferred': [{'reason': 'verification-pending'}],
                'new_publications': [{'id': 'synthetic-publication'}], 'scan_pending': True,
                'cursor_progress': True, 'processed_messages': 2})
            return 0
        token = run_log.OUTPUT.set(lines.append)
        try:
            with patch('managed.location.hosted', return_value=False), \
                    patch.object(sync, '_main', side_effect=partial_progress), redirect_stderr(io.StringIO()):
                self.assertEqual(sync.main([]), 0)
        finally:
            run_log.OUTPUT.reset(token)
        self.assertEqual(json.loads(lines[-1].removeprefix('receipts-health '))['consecutive_no_progress'], 0)
