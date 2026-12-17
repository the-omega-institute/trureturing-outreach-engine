"""Validate and render the compact independent-submission board."""
from collections import Counter
from datetime import date, datetime
import json
from pathlib import Path, PurePosixPath
import re
import signal
import subprocess

from .process_groups import signal_group
from .queue import require

from .location import DATA_ROOT as ROOT, ENGINE_ROOT, settings
STAGES = {
    'verification_needed': '待核验',
    'needs_work': '有阻塞',
    'ready_to_submit': '可交接',
    'submitted': '已投稿',
}
ROW_KEYS = {
    'id', 'title', 'authors', 'version_date', 'stage', 'target_journal',
    'blocker', 'next_step_owner', 'workspace',
}
ARXIV_KEYS = {
    'arxiv_id', 'arxiv_url', 'arxiv_version', 'arxiv_status',
    'arxiv_title', 'arxiv_date', 'arxiv_evidence',
}
ARXIV_ID = re.compile(r'\d{4}\.\d{4,5}')
ARXIV_VERSION = re.compile(r'v[1-9]\d*')


def sync_native(operation, *, timeout=30, **inputs):
    """Delegate cursor validation, planning and publication to the Rust core."""
    from .queue import canonical
    with subprocess.Popen([str(ENGINE_ROOT / 'rust/target/release/outreach-creation-recovery')],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, start_new_session=True) as process:
        try:
            stdout, _ = process.communicate(canonical({'schema': 'outreach.submission-sync.v1',
                'operation': operation, **inputs}), timeout=timeout)
        except BaseException:
            # Git/credential helpers inherit this group. Killing only the adapter
            # leaves an uncertain push running after the receipt step has stopped.
            try:
                signal_group(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            raise
        require(process.returncode == 0, 'Invalid submission reconciliation state, boundary or publication')
    return json.loads(stdout)


def reconciliation_shape(state):
    """Read-only compatibility check; writer decisions are validated in Rust."""
    def stamp(value):
        require(isinstance(value, str) and re.fullmatch(
            r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,7})?(?:Z|[+-][0-9]{2}:[0-9]{2})', value),
            'Invalid submission reconciliation timestamp')
        try:
            return datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            require(False, 'Invalid submission reconciliation timestamp')
    require(isinstance(state, dict) and 'watermark' in state and
            set(state) <= {'watermark', 'last_full_sweep', 'scan', 'sweep', 'pending'}, 'Invalid reconciliation shape')
    watermark = stamp(state['watermark'])
    if 'last_full_sweep' in state:
        stamp(state['last_full_sweep'])
    for lane in ('scan', 'sweep'):
        if lane not in state:
            continue
        scan = state[lane]
        # Historical boards may still carry a legacy offset scan. Views accept
        # its shape; the writer starts a fresh full sweep during migration.
        modern = {'since', 'until', 'completed', 'fence', 'full', 'pending'}
        legacy = {'since', 'until', 'completed', 'fence', 'page'}
        current = {'since', 'until', 'completed', 'full'}
        require(isinstance(scan, dict) and (set(scan) in (modern, legacy, current) or
                set(scan) == current | {'partial'}), 'Invalid scan shape')
        start, end = stamp(scan['since']), stamp(scan['until'])
        require(start <= end and (lane == 'sweep' or watermark <= end), 'Invalid scan boundary')
        require(isinstance(scan['completed'], list) and all(isinstance(v, str) and 0 < len(v) <= 4096
                for v in scan['completed']) and len(set(scan['completed'])) == len(scan['completed']), 'Invalid completed IDs')
        if 'full' in scan:
            require(type(scan['full']) is bool, 'Invalid full sweep shape')
            require(isinstance(scan.get('pending', []), list), 'Invalid pending receipts')
            for item in scan.get('pending', []):
                require(isinstance(item, dict) and set(item) == {'arxiv_id', 'received_at', 'reason'},
                        'Invalid pending receipt shape')
                stamp(item['received_at'])
        else:
            require(scan['page'] is None or isinstance(scan['page'], str), 'Invalid legacy page shape')
        if scan.get('fence') is not None:
            require(stamp(scan['fence']) <= end, 'Invalid deferred fence')
        if 'partial' in scan:
            partial = scan['partial']
            require(isinstance(partial, dict) and set(partial) == {'message_id', 'received_at', 'completed'} and
                    isinstance(partial['message_id'], str) and bool(partial['message_id']) and
                    isinstance(partial['completed'], list) and all(isinstance(v, str) for v in partial['completed']),
                    'Invalid partial message')
            require(stamp(partial['received_at']) == start, 'Invalid partial message cursor')
    require(isinstance(state.get('pending', []), list), 'Invalid pending receipts')
    for item in state.get('pending', []):
        require(isinstance(item, dict) and isinstance(item.get('arxiv_id'), str) and
                ARXIV_ID.fullmatch(item['arxiv_id']) and type(item.get('owned')) is bool and
                type(item.get('failure_runs')) is int and item['failure_runs'] >= 1 and
                isinstance(item.get('last_run'), str) and bool(item['last_run']), 'Invalid receipt failure history')
        stamp(item['received_at'])
        require(stamp(item['first_failed_at']) <= stamp(item['last_failed_at']), 'Invalid receipt failure dates')


def local_path(value):
    """Accept portable pointers into the local mail root."""
    if not (isinstance(value, str) and value.startswith('../mail/')
            and len(PurePosixPath(value).parts) >= 4
            and '..' not in PurePosixPath(value).parts[2:]
            and not any(c in value for c in '\n\r\\')):
        return False
    return True


def validate_data(data):
    require(data.get('schema_version') == 1, 'Unknown submissions schema')
    date.fromisoformat(data['updated_on'])
    require(data.get('scope') == settings('identity')['submission_scope'], 'Independent submission scope required')
    if 'reconciliation' in data:
        reconciliation_shape(data['reconciliation'])
    attention = data.get('receipt_attention', [])
    require(isinstance(attention, list), 'Invalid receipt attention list')
    for item in attention:
        facts = {'first_failed_at', 'last_failed_at', 'failure_runs'}
        require(isinstance(item, dict) and set(item) in ({'arxiv_id', 'received_at', 'reason'},
                {'arxiv_id', 'received_at', 'reason'} | facts) and
                isinstance(item['arxiv_id'], str) and ARXIV_ID.fullmatch(item['arxiv_id']) and
                item['reason'] in {'verification-pending', 'arxiv-unavailable'}, 'Invalid receipt attention')
        reconciliation_shape({'watermark': item['received_at']})
        if facts <= set(item):
            for key in ('first_failed_at', 'last_failed_at'):
                reconciliation_shape({'watermark': item[key]})
            require(type(item['failure_runs']) is int and item['failure_runs'] >= 2 and
                    (datetime.fromisoformat(item['last_failed_at'].replace('Z', '+00:00')) -
                     datetime.fromisoformat(item['first_failed_at'].replace('Z', '+00:00'))).days >= 14,
                    'Invalid receipt attention history')
    rows = data.get('papers')
    require(isinstance(rows, list), 'Submissions must be a list')
    require(len({r.get('id') for r in rows}) == len(rows), 'Duplicate submission ID')
    for row in rows:
        require(set(row) in (ROW_KEYS, ROW_KEYS | ARXIV_KEYS),
                'Submission row must use the compact schema')
        require(re.fullmatch(r'[a-z0-9]+(?:-[a-z0-9]+)*', row['id']), 'Invalid submission ID')
        require(row['title'] and isinstance(row['title'], str), 'Missing submission title')
        require(isinstance(row['authors'], list) and row['authors']
                and len(row['authors']) == len(set(row['authors']))
                and set(row['authors']) <= set(settings('identity')['team_authors']),
                'Independent authors are required')
        date.fromisoformat(row['version_date'])
        require(row['stage'] in STAGES, 'Invalid submission stage')
        require(isinstance(row['target_journal'], str) and row['target_journal'],
                'Missing target journal')
        require(isinstance(row['blocker'], str) and '\n' not in row['blocker']
                and len(row['blocker']) <= 160, 'Blocker must be one short line')
        require(isinstance(row['next_step_owner'], str) and row['next_step_owner'],
                'Missing next-step owner')
        require(local_path(row['workspace']), 'Use a relative mail workspace path')
        if ARXIV_KEYS <= set(row):
            arxiv_status = row['arxiv_status']
            require(arxiv_status in {'submitted', 'public', 'withdrawn'},
                    'Invalid arXiv status')
            if row['arxiv_id']:
                require(isinstance(row['arxiv_id'], str) and ARXIV_ID.fullmatch(row['arxiv_id']),
                        'Invalid arXiv identifier')
            if row['arxiv_version']:
                require(isinstance(row['arxiv_version'], str) and ARXIV_VERSION.fullmatch(row['arxiv_version']),
                        'Invalid arXiv version')
            for key in ('arxiv_url', 'arxiv_evidence'):
                if row[key]:
                    require(isinstance(row[key], str) and row[key].startswith('https://arxiv.org/'),
                            'arXiv evidence must be a public arXiv URL')
            if row['arxiv_title']:
                require(isinstance(row['arxiv_title'], str) and row['arxiv_title'].strip(),
                        'Invalid public arXiv title')
            if row['arxiv_date']:
                date.fromisoformat(row['arxiv_date'])
            if arxiv_status == 'public':
                require(row['arxiv_id'] and row['arxiv_url'] and row['arxiv_version']
                        and row['arxiv_title'] and row['arxiv_date'] and row['arxiv_evidence'],
                        'Public arXiv rows require a verified identity and evidence')
    return counts(data)


def counts(data):
    stages = Counter(row['stage'] for row in data['papers'])
    return {
        'total': len(data['papers']),
        'ready_to_submit': stages['ready_to_submit'],
        'blocked': stages['needs_work'] + stages['verification_needed'],
        'submitted': stages['submitted'],
    }


def reconcile_tasks(papers, tasks):
    """Compare existing submission identities and pinned board snapshots offline."""
    from .automation import paper_identity, paper_summary
    from .queue import digest
    from .thread_staging import effective_inputs

    def title(value):
        return ' '.join(str(value or '').casefold().split())

    issues = []; matched = set()
    by_id = {p['id']: p for p in papers}
    for task in tasks:
        if task['kind'] != 'submission' or task['state'] == 'superseded':
            continue
        inputs = effective_inputs(task)
        pinned = inputs.get('paper') or {}; link = inputs.get('submission_source') or {}
        paper = by_id.get(pinned.get('id')) or by_id.get(link.get('paper_id'))
        candidates = [p for p in papers if title(p['title']) == title(pinned.get('title'))]
        if paper is None and len(candidates) == 1:
            paper = candidates[0]
        if paper is None:
            issues.append({'task_id': task['id'], 'paper_id': pinned.get('id') or link.get('paper_id') or '?',
                           'reason': 'Submission task paper is not on the board'})
            continue
        matched.add(paper['id'])
        reasons = []
        if any(value and value != paper['id'] for value in (pinned.get('id'), link.get('paper_id'))):
            reasons.append('paper id mismatch')
        if pinned.get('title') and title(pinned['title']) != title(paper['title']):
            reasons.append('title mismatch')
        current = paper_summary(paper)
        if link and link.get('identity') not in {digest(current), paper_identity(current)}:
            reasons.append('source identity mismatch')
        elif any(key in pinned and pinned[key] != current[key] for key in ('authors', 'workspace')):
            reasons.append('source identity mismatch')
        version = pinned.get('version_date') or pinned.get('version', {}).get('date')
        if version and version != current['version_date']:
            reasons.append('version mismatch')
        if pinned.get('stage') and pinned['stage'] != current['stage']:
            reasons.append('stage mismatch')
        if reasons:
            issues.append({'task_id': task['id'], 'paper_id': paper['id'], 'reason': '; '.join(reasons)})
    issues += [{'paper_id': p['id'], 'reason': 'Board paper has no submission task'}
               for p in papers if p['id'] not in matched]
    return issues


def escape(value):
    return (str(value).replace('&', '&amp;').replace('<', '&lt;')
            .replace('>', '&gt;').replace('|', '&#124;').replace('\n', '<br>'))


def view(data):
    metrics = validate_data(data)
    lines = [
        '# 独立投稿看板',
        '',
        (f'总计 {metrics["total"]} 篇 · 可交接 {metrics["ready_to_submit"]} 篇 · '
         f'有阻塞 {metrics["blocked"]} 篇 · 已投稿 {metrics["submitted"]} 篇。'),
        '',
        '| 论文 | 阶段 | 目标期刊 | arXiv | 卡在哪 | 下一步在谁 | 目录 |',
        '| --- | --- | --- | --- | --- | --- | --- |',
    ]
    for row in data['papers']:
        blocker = escape(row['blocker']) if row['blocker'] else '—'
        arxiv = '—'
        if set(row) == ROW_KEYS | ARXIV_KEYS:
            if row['arxiv_status'] == 'public':
                arxiv = f'[{escape(row["arxiv_id"] + row["arxiv_version"])}]({escape(row["arxiv_url"])})'
            elif row['arxiv_status'] == 'submitted':
                arxiv = '已提交·待公开 ID'
        lines.append('| ' + ' | '.join([
            escape(row['title']),
            STAGES[row['stage']],
            escape(row['target_journal']),
            arxiv,
            blocker,
            escape(row['next_step_owner']),
            f'`{escape(row["workspace"])}`',
        ]) + ' |')
    if data.get('receipt_attention'):
        lines += ['', '## arXiv receipts needing attention', '',
                  'Review the recorded lookup failures for these submission receipts.']
        for item in data['receipt_attention']:
            lines.append('- ' + escape(item['arxiv_id']) + ' · ' + escape(item['received_at']) +
                         ' · ' + escape(item['reason']))
            if 'failure_runs' in item:
                lines[-1] += (' · lookup failed in ' + str(item['failure_runs']) + ' distinct runs, first ' +
                              escape(item['first_failed_at']) + ', latest ' + escape(item['last_failed_at']))
    return '\n'.join(lines) + '\n'


def render(root=ROOT, check=False):
    root = Path(root)
    data = json.loads((root / 'tables/submissions.json').read_text())
    content = view(data)
    path = root / 'tables/SUBMISSIONS.md'
    if check:
        require(path.exists() and path.read_text() == content,
                'Regenerate submissions: python3 -m managed.registry render')
    else:
        path.write_text(content)
    return counts(data)


def validate(root=ROOT):
    return render(root, check=True)
