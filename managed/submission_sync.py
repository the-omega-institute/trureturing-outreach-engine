"""Reconcile arXiv system receipts into the compact submission board.

This is the read-only mailbox half of the submission-to-Pages bridge.  The
files it may update are the submission board, its generated reading view, and
the public publication catalog. It never creates drafts, sends messages, or submits
anything to arXiv or a journal.
"""
from __future__ import annotations

import argparse
from contextvars import ContextVar
from copy import deepcopy
from datetime import date, datetime, timezone
import json
import sys
from time import perf_counter
from pathlib import Path

from . import submission_mail, submissions
from .queue import canonical
from .run_log import phase_timing
from .location import DATA_ROOT as ROOT, load_config, settings


class BudgetExhausted(Exception):
    """Checkpoint the completed identifier prefix without a provider failure."""


def publication_catalog(root, records):
    """Add verified papers from mail, without publishing private mail fields."""
    path = Path(root) / 'tables/publications.json'
    if not path.exists():
        return None, []
    from .arxiv_watch import _publication
    from scripts.short_notes import workflow as w
    catalog = json.loads(path.read_text())
    w.validate_feed({'schema_version': 'research-updates.v1',
                    'publications': catalog['publications'], 'collaborations': catalog['collaborations']})
    identities = {w.publication_identity(paper['url']) for paper in catalog['publications']}
    ids = {item['id'] for kind in ('publications', 'collaborations', 'notes') for item in catalog[kind]}
    added = []
    for record in records:
        team = set(settings('identity')['team_authors'])
        if not team or not team <= set(record.get('authors', [])):
            continue
        identity = w.publication_identity(record['arxiv_url'])
        if identity in identities or date.fromisoformat(record['date']) > date.today():
            continue
        paper = _publication({'arxiv_id': record['arxiv_id'],
            'version': int(record['arxiv_version'][1:]), 'title': record['title'],
            'authors': record['authors'], 'date': date.fromisoformat(record['date']),
            'abstract': record.get('abstract', '')})
        if paper['id'] in ids:
            paper['id'] += '-' + record['arxiv_id'].replace('.', '-')
        catalog['publications'].append(paper)
        identities.add(identity); ids.add(paper['id']); added.append(paper)
    if not added:
        return None, []
    catalog['publications'].sort(key=lambda paper: paper['id'])
    w.validate_feed({'schema_version': 'research-updates.v1',
                    'publications': catalog['publications'], 'collaborations': catalog['collaborations']})
    return catalog, added


def collect(mailbox, since, until=None):
    """Legacy diagnostic listing; hosted reconciliation uses submission_page."""
    until = until or datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    rows = mailbox.messages('inbox', {'$filter': 'receivedDateTime ge ' + since +
                                     ' and receivedDateTime le ' + until}, include_unique_body=True)
    # The bounded Graph listing already includes the sender's unique body.
    # Reopening whole threads reintroduces quoted links, outbound drafts and
    # messages outside this incoming-mail window.
    return [row for row in rows if not row.get('isDraft') and submission_mail.parse_message(row)]


def reconcile(root=ROOT, mailbox=None, since=None, until=None, verify=None):
    """Execute the Rust scan/retry plan; publish nothing from this adapter."""
    from uuid import uuid4
    root = Path(root)
    board = json.loads((root / 'tables/submissions.json').read_text())
    submissions.validate_data(board)
    timings = {'listing_seconds': 0.0, 'verification_seconds': 0.0, 'push_seconds': 0.0}
    if mailbox is None:
        return {'updates': [], 'ambiguous': [], 'ignored': [], 'status': 'mailbox-unavailable',
                'timings': timings}, board
    until = until or datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    inputs = {'live_since': mailbox.settings.get('live_since'), 'until': until}
    state_path = root / 'tables/submission-sync.json'
    prior_state = json.loads(state_path.read_text()) if state_path.exists() else board.get('reconciliation')
    state = prior_state
    if since is not None:
        inputs['since'] = since
    started = perf_counter()
    processed = messages = processed_identifiers = used = 0
    attempted, resolved = [], []
    report = {key: [] for key in ('updates', 'ambiguous', 'ignored', 'publications', 'deferred')}
    updated = board
    query_since = None

    def context():
        return {**inputs, **({'reconciliation': state} if state is not None else {}),
                'elapsed_seconds': perf_counter() - started, 'used_messages': used}

    def bounded_verify(receipt):
        timeout = submissions.sync_native('budget', elapsed_seconds=perf_counter() - started)['timeout']
        if not timeout:
            raise BudgetExhausted()
        return verify(receipt) if verify else submission_mail.verify_public(receipt, timeout=timeout)

    def execute(receipt, message_ref=None):
        nonlocal updated, processed_identifiers
        verification_started = perf_counter()
        try:
            result = submission_mail.reconcile(updated['papers'], [], verify=bounded_verify,
                                               parsed=[(receipt, message_ref)])
        finally:
            timings['verification_seconds'] += perf_counter() - verification_started
        identity = {key: receipt.get(key) for key in ('arxiv_id', 'arxiv_version')}
        attempted.append(identity)
        if not result['deferred']:
            resolved.append(identity)
        for key in report:
            report[key].extend(result[key])
        updated = submission_mail.apply_updates(updated, result)
        processed_identifiers += 1

    for lane in submissions.sync_native('limits')['lanes']:
        if lane == 'retries':
            retries = submissions.sync_native('retries', **context(), attempted=attempted)['receipts']
            for receipt in retries:
                receipt = {**receipt, 'arxiv_url': submission_mail._public(receipt['arxiv_id'], receipt['arxiv_version']),
                           '_owned': receipt['owned']}
                try:
                    execute(receipt)
                except BudgetExhausted:
                    break
                used += 1
            continue
        window = submissions.sync_native('window', **context(), lane=lane)
        if query_since is None:
            query_since = window['since']
        if not window['enabled']:
            continue
        next_page = None
        listing_started = perf_counter()
        while True:
            rows, continuation = mailbox.submission_page(window['since'], window['until'], next_page,
                batch_messages=window['batch_messages'], timeout=window['provider_seconds'])
            page = [{'id': row.get('id'), 'receivedDateTime': row.get('receivedDateTime')} for row in rows]
            listing = submissions.sync_native('listing', **context(), lane=lane, page=page, next_page=continuation)
            rows = [rows[i] for i in listing['indices']]
            if not listing['continue']:
                break
            if continuation == next_page:
                raise ValueError('Graph page did not advance')
            next_page = continuation
        timings['listing_seconds'] += perf_counter() - listing_started
        page = [{'id': row.get('id'), 'receivedDateTime': row.get('receivedDateTime')} for row in rows]
        lane_processed = 0
        partial = None
        while True:
            index = submissions.sync_native('plan', **context(), lane=lane, page=page,
                                            processed=lane_processed)['index']
            if index is None:
                break
            row = rows[index]
            receipts = [] if row.get('isDraft') else [r for r in submission_mail.parse_receipts(row) if r.get('arxiv_id')]
            if receipts:
                receipt_input = {**context(), 'attempted': list(attempted),
                                 'receipts': receipts, 'message_id': row['id'],
                                 'received_at': row['receivedDateTime'], 'partial': window['partial']}
                selection = submissions.sync_native('receipt-plan', **receipt_input)['indices']
                handled = 0
                for i in selection:
                    try:
                        execute(receipts[i], row.get('internetMessageId'))
                    except BudgetExhausted:
                        break
                    handled += 1
                partial = submissions.sync_native('receipt-advance', **receipt_input, processed=handled)['partial']
                messages += 1
                if partial is not None:
                    break
            lane_processed += 1
        advance = submissions.sync_native('advance', **context(), lane=lane, page=page,
            processed=lane_processed, exhausted=listing['exhausted'], partial=partial)
        state = advance['reconciliation']
        processed += lane_processed
        used += lane_processed
    finish_inputs = {**inputs, **({'reconciliation': state} if state is not None else {}),
                     **({'prior_reconciliation': prior_state} if prior_state is not None else {}),
                     'run_id': uuid4().hex, 'deferred': report['deferred'], 'resolved': resolved}
    advance = submissions.sync_native('finish', **finish_inputs)
    state = advance['reconciliation']
    for phase in ('listing', 'verification'):
        timings[phase + '_seconds'] = round(timings[phase + '_seconds'], 3)
    phase_timing('receipts-listing', timings['listing_seconds'], processed)
    phase_timing('receipts-verification', timings['verification_seconds'], messages)
    updated = deepcopy(updated)
    updated.pop('reconciliation', None)
    if advance['attention']:
        updated['receipt_attention'] = advance['attention']
    else:
        updated.pop('receipt_attention', None)
    board_changed = updated != board
    if board_changed:
        updated['updated_on'] = datetime.now(timezone.utc).date().isoformat()
        submissions.validate_data(updated)
    state_changed = state != prior_state
    _, additions = publication_catalog(root, report.get('publications', []))
    checkpoint = state_changed and (advance['checkpoint'] or board_changed or bool(additions))
    scan_pending = 'scan' in state or 'sweep' in state
    status = 'updated' if report['updates'] or additions else ('in-progress' if scan_pending else 'idle')
    if status != 'updated' and report['deferred']:
        status = ('arxiv-unavailable' if any(item['reason'] == 'arxiv-unavailable' for item in report['deferred'])
                  else 'verification-pending')
        report['error'] = report['deferred'][0]['error']
    report = {**report, 'messages': messages, 'processed_messages': processed,
              'processed_identifiers': processed_identifiers, 'new_publications': additions, 'status': status,
              'watermark_changed': checkpoint, 'board_changed': board_changed,
              'reconciliation': state, 'attention': advance['attention'],
              'scan_pending': scan_pending, 'cursor_progress': state_changed,
              'query_since': query_since, 'timings': timings}
    return report, updated


def write_board(root, board):
    root = Path(root)
    path = root / 'tables/submissions.json'
    path.write_text(canonical(board))
    submissions.render(root)


def commit_board(root, files, *, timing):
    """Commit the board/view and public metadata through the selected data branch."""
    from .data_writes import publish_submission_files
    result = publish_submission_files(files, root)
    timing['push_seconds'] = round(result.pop('push_seconds'), 3)
    return result


def _main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=ROOT)
    parser.add_argument('--apply', action='store_true', help='Write verified board and catalog changes')
    parser.add_argument('--push', action='store_true', help='Publish board, catalog and cursor atomically (Actions only)')
    args = parser.parse_args(argv)
    root = args.root
    config = load_config(root)
    if config.get('mailbox_adapter') != 'microsoft-graph':
        print(canonical({'status': 'disabled', 'reason': 'mailbox adapter is not Microsoft Graph'}), end='')
        return 0
    from .mailbox import configured
    mailbox = configured(config, root)
    report, board = reconcile(root, mailbox)
    changed = bool(report.get('board_changed') or report.get('new_publications') or
                   report.get('watermark_changed'))
    if args.apply and changed:
        files = {}
        if report.get('board_changed'):
            files.update({'tables/submissions.json': canonical(board),
                          'tables/SUBMISSIONS.md': submissions.view(board)})
        if args.push and report.get('watermark_changed'):
            files['tables/submission-sync.json'] = json.dumps(report['reconciliation'],
                ensure_ascii=False, sort_keys=True, indent=2) + '\n'
        catalog, _ = publication_catalog(root, report.get('publications', []))
        if catalog:
            files['tables/publications.json'] = json.dumps(catalog, ensure_ascii=False, sort_keys=True, indent=2) + '\n'
        if args.push:
            if __import__('os').environ.get('GITHUB_ACTIONS') != 'true':
                raise ValueError('Board push is restricted to the serialized GitHub Actions writer')
            report['commit'] = commit_board(root, files, timing=report['timings'])
            if report['commit'].get('reason') == 'conflict':
                report['status'] = 'conflict'
                report['error'] = report['commit']['error']
        elif files:
            for relative, content in files.items():
                (root / relative).write_text(content)
    phase_timing('receipts-push', report['timings']['push_seconds'],
                 int(report.get('commit', {}).get('committed', False)))
    _OUTCOME.set(report)
    print(canonical(report), end='')
    return int(report.get('commit', {}).get('reason') in {'push-failed', 'conflict'})


_OUTCOME = ContextVar('receipt_outcome', default=None)


def main(argv=None):
    from . import run_log
    from .location import DATA_REPO, hosted
    previous, history_available = {}, True
    if hosted():
        try:
            previous = submissions.sync_native('health-history', repository=DATA_REPO, timeout=5)
        except Exception:
            history_available = False
    token = _OUTCOME.set(None)
    code = 1
    try:
        code = _main(argv)
        return code
    finally:
        report = _OUTCOME.get() or {}
        _OUTCOME.reset(token)
        failed = bool(code or report.get('status') in {'arxiv-unavailable', 'mailbox-unavailable'})
        stalled = failed or report.get('status') == 'verification-pending' or bool(
            report.get('scan_pending') and (not report.get('cursor_progress') or not (report.get('processed_messages') or report.get('processed_identifiers'))))
        try:
            health = submissions.sync_native('health', previous=previous, failed=failed, stalled=stalled)
            health['history_available'] = history_available
            line = 'receipts-health ' + json.dumps(health, sort_keys=True)
            print(line, file=sys.stderr)
            if run_log.OUTPUT.get() is not None:
                run_log.OUTPUT.get()(line)
        except Exception:
            print('receipts-health unavailable', file=sys.stderr)


if __name__ == '__main__':
    from .run_log import public_run
    raise SystemExit(public_run(main, 'submissions'))
