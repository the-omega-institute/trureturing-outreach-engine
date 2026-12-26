"""Temporary synthetic ledgers built using the live engine and its test helpers."""
import copy
import io
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ENGINE = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ENGINE), str(ENGINE / 'managed/tests')]
os.environ['OUTREACH_DATA_ROOT'] = str(ENGINE / 'rust/vectors/nonexistent')
os.environ['GITHUB_ACTIONS'] = 'false'
from managed import control, exceptions
from managed.queue import canonical, digest
from managed.tasks import Tasks, STATES
from test_tasks import request
from test_review_binding import sign
import test_exceptions

NOW = 2_000_000_000.0


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def base(root):
    (root / 'tables').mkdir(parents=True)
    config = {'paused': True, 'kinds': {k: True for k in sorted(control.KINDS)},
              'max_active': 5, 'kind_quota': 'equal', 'followup_lane': True,
              'identity': {'owner_labels': ['operator']}}
    write(root / 'config.json', config)
    for table, value in {'contacts': {'contacts': []}, 'refusals': {'refusals': []},
                         'decisions': {}, 'threads': {'lines': []}, 'submissions': {'papers': []}}.items():
        write(root / 'tables' / (table + '.json'), value)
    return config


def build(root, rows, work=None, *, bulk=False):
    path = root / 'snapshot # π.sqlite3'
    tasks = Tasks(path, clock=lambda: NOW - 4 * 86400)
    if bulk:
        # Reproducible temporary synthetic data; avoid fsync per history row.
        tasks.db.execute('PRAGMA synchronous=OFF')
    try:
        for n, original in enumerate(rows):
            row = copy.deepcopy(original)
            identity = row.get('id') or row.get('task_id') or f'synthetic-{n}'
            kind = row.get('kind') or row.get('request', {}).get('kind') or 'research'
            req = request(identity, kind=kind)
            req.update(row.get('request') or {})
            req.update(id=identity, kind=kind)
            if req.get('workflow_hash') == 'current':
                req['workflow_hash'] = control.workflow(kind)
            if len(req.get('workflow_hash', '')) != 64:
                req['workflow_hash'] = digest(req.get('workflow_hash', ''))
            data = row.get('data') or {}
            if data.get('review', {}).get('binding', {}).get('workflow_hash') == 'current':
                data['review']['binding']['workflow_hash'] = control.workflow(kind)
            tasks.add(req)
            state = row.get('state') or 'queued'
            if state != 'queued' or data:
                tasks.update(identity, 1, state, data)
            row.update(request=req, data=data)
        work_path = root / 'work.json'
        write(work_path, work if work is not None else {'reviews': tasks.reviews()})
    finally:
        tasks.close()
    return path, work_path


def generate(folder):
    fixtures = []
    root = folder / 'empty'; base(root)
    fixtures.append(('empty', root, *build(root, [])))
    from test_engagements import citation, collaboration
    root = folder / 'engagements'; base(root)
    write(root / 'tables/contacts.json', {'contacts': [
        {'id': 'contact-a', 'email': 'a@example.invalid', 'name': 'Synthetic correspondent'}]})
    write(root / 'tables/citations.json', {'schema_version': 1, 'citations': [citation()]})
    write(root / 'tables/collaborations.json', {'schema_version': 1,
          'collaborations': [collaboration(waiting_since='2026-12-06')]})
    fixtures.append(('engagements', root, *build(root, [])))
    for variant in ('deadline-evidence', 'renamed-contact', 'malformed-json'):
        root = folder / ('engagements-' + variant); base(root)
        write(root / 'tables/contacts.json', {'contacts': [
            {'id': 'contact-a', 'email': 'a@example.invalid', 'name': 'Synthetic correspondent'}]})
        row = citation(deadline='2026-12-11') if variant == 'deadline-evidence' else citation(contact_ids=['renamed'])
        write(root / 'tables/citations.json', {'schema_version': 1, 'citations': [row]})
        if variant == 'malformed-json':
            (root / 'tables/citations.json').write_text('{invalid')
        fixtures.append(('engagements-' + variant, root, *build(root, [])))
    # Status reuses native refusal validation even when the chain is disabled.
    # Exercise canonical reason order, every binding, ignored records, and the
    # distinction between no selected caches ({}) and stale caches (all zeros).
    reasons = ['privacy', 'prior-work', 'joint-work', 'family-hold', 'publication-decision',
               'deliver-mode', 'owner-authorship', 'existing-executor', 'review-binding',
               'validation', 'observation-unavailable']
    for variant in ('current', 'stale', 'unrelated'):
        root = folder / ('note-chain-' + variant); base(root)
        path, work = build(root, [])
        tasks = Tasks(path, clock=lambda: NOW)
        try:
            for n, reason in enumerate([*reasons, 'prior-work']):
                req = request(f'note-{n}', kind='mathesis' if variant == 'unrelated' else 'shortnote')
                req['inputs'] = {}
                row = tasks.add(req)
                data = {'result': {'report': 'Synthetic π result', 'integer': 10**100},
                        'review': {'verdict': 'HOLD'}, 'note_chain': {'state': 'idle'},
                        'queue_order': 100 - n}
                row = tasks.update(row['id'], row['revision'], 'held', data)
                cache = {'result_hash': digest(data['result']), 'review_hash': digest(data['review']),
                         'workflow_hash': req['workflow_hash'], 'claim_hash': digest(data['note_chain']),
                         'shadow': {'outcome': 'refused', 'reason': reason}}
                if variant == 'stale':
                    cache[['result_hash', 'review_hash', 'workflow_hash', 'claim_hash'][n % 4]] = '0' * 64
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                 ('note-chain-blocked:' + row['id'], canonical(cache)))
            # Orphans and nonrefused short notes never reach the validator.
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                             ('note-chain-blocked:orphan', canonical(cache)))
            req = request('not-refused', kind='shortnote'); tasks.add(req)
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                             ('note-chain-blocked:not-refused', canonical({
                                 **cache, 'shadow': {'outcome': 'would-deliver', 'reason': 'privacy'}})))
            for key, value in [
                ('prior-work-issue:z', {'result_id': 'synthetic-z'}),
                ('prior-work-issue:a', {'result_id': 'synthetic-a'}),
                ('prior-work-check:z', {'last_error': 'Synthetic error'}),
                ('prior-work-check:a', {'last_error': None}),
                ('prior-work-backfill:z', 'c' * 64),
                ('mathesis-legacy-migration', {'pending': 3, 'synthetic': 'π'}),
            ]:
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (key, canonical(value)))
        finally:
            tasks.close()
        fixtures.append((root.name, root, path, work))
    # CMA lifecycle evidence is durable task data; compact status still exposes
    # the existing operator-check projection, with byte-identical Python/Rust output.
    root = folder / 'cma-cleanup'; base(root)
    check = {'kind': 'cma-agent-cleanup', 'agents': ['agt_synthetic'],
             'reason': 'Agent cleanup is still pending after 24 hours of observation'}
    path, work = build(root, [
        {'id': 'cma-inflight', 'state': 'failed', 'data': {'agent_id': 'agt_inflight',
            'cleanup': {'deleted': False, 'delete_outcome': 'accepted', 'cleanup_attempts': 0,
                        'cleanup_started_at': NOW - 100, 'delete_requested_at': NOW - 100}}},
        {'id': 'cma-timeout', 'state': 'failed', 'data': {'agent_id': 'agt_synthetic',
            'cleanup': {'deleted': False, 'delete_outcome': 'accepted', 'cleanup_attempts': 3,
                        'cleanup_started_at': NOW - 86400, 'operator_check': check,
                        'operator_check_acknowledged': 'a' * 64}}},
        {'id': 'cma-foreign', 'state': 'failed', 'data': {'owned_sandbox_id': 'sbx_legacy',
            'cleanup': {'deleted': True, 'sandbox_retired': False, 'foreign_agents_since': NOW - 86400,
                        'operator_check': {'kind': 'cma-sandbox-cleanup', 'sandbox_id': 'sbx_legacy',
                                           'agents': ['agt_foreign'], 'reason': 'Foreign Agents remain'}}}},
    ])
    tasks = Tasks(path)
    try:
        tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
            ('sandbox_pool_operator_checks', canonical([{'sandbox_id': 'sbx_synthetic', 'check': check}])))
    finally: tasks.close()
    fixtures.append(('cma-cleanup', root, path, work))
    root = folder / 'states'; config = base(root)
    rows = []
    for n, state in enumerate(sorted(STATES)):
        kind = sorted(control.KINDS)[n % len(control.KINDS)]
        result = {'outcome': 'hold' if state == 'held' else 'completed', 'report': 'Synthetic π. Further detail',
                  'artifacts': [], 'routing': {'mail': 'owner', 'questions': [{'id': 'q1'}, {'id': 'q2'}]},
                  'formalization_gaps': [], 'value_assessment': {'verdict': 'substantial', 'reasons': 'synthetic'}}
        req = request(f'state-{n}', kind=kind)
        req['inputs'] = {'pipeline': {'scenario': [2, 3, 4, 5][n % 4]}, 'owner_ids': ['scholar-b']}
        rows.append({'id': req['id'], 'kind': kind, 'request': req, 'state': state,
                     'data': {'result': result, 'future_field': {'z': 10**100, 'a': [True, 1.0]}}})
    path, work = build(root, rows)
    tasks = Tasks(path, clock=lambda: NOW)
    try:
        for key, value in [('baseline', {'z': 1, 'a': 'π'}), ('ingest_rejected', {'b': {'attempts': 3}, 'a': {'attempts': 2}}),
                           ('connector_errors', [{'connector': 'synthetic', 'error': 'unavailable'}]), ('future-key', {'opaque': 10**100})]:
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (key, canonical(value)))
        tasks.db.execute('INSERT INTO input_asset_receipts VALUES(?,?)', ('["synthetic","request-test.json",null]', 7))
        tasks.db.execute('INSERT INTO control_events VALUES(?,?)', ('synthetic-event', canonical({'future': 10**100})))
        tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)', ('result-1', 'i', '{}', 0, None))
    finally:
        tasks.close()
    fixtures.append(('states', root, path, work))
    # Rich digest inputs use the same work-file contract as control review-digest.
    root = folder / 'digest'; base(root)
    contacts = [{'id': 'scholar-a', 'name': 'Professor Σ', 'email': 'a@example.invalid',
                 'relationship': {'aliases': ['alias@example.invalid']}}]
    write(root / 'tables/contacts.json', {'contacts': contacts})
    work = {'reviews': [], 'note_coverage_overlap': [{'task_id': 'digest-1', 'covering_note_task_id': 'note-1'}]}
    for n, kind in enumerate(sorted(control.KINDS)):
        req = request(f'digest-{n}', kind=kind)
        req['owner'] = 'ALIAS@EXAMPLE.INVALID' if n % 2 else 'scholar-a'
        req['workflow_hash'] = 'b' * 64
        req['inputs'] = {'owner_ids': ['scholar-a', 'scholar-a'], 'result_id': 'result-π',
                         'note_round': 'uplift', 'submission_round': 'finalize',
                         'review_feedback': {'reason': '1. First point 2. Second point 2. Duplicate'}}
        result = {'outcome': 'hold' if n % 2 else 'completed', 'report': '  Synthetic\x1c multi-line. Second sentence',
                  'self_audit': [{'check': 'feedback 1', 'status': 'pass'}, {'check': 'other', 'status': 'fail'}],
                  'owner_brief': {'summary_zh': '  合成\n证明  '}, 'routing': {'mail': 'owner'},
                  'packet': {'attachments': [{}, {}]}, 'artifacts': [{}]}
        work['reviews'].append({'binding': {'task_id': req['id'], 'task_revision': n+1}, 'request': req,
                                'result': result, 'submission_review_requested': n % 2 == 0,
                                'workflow_binding': {'legacy_hash': 'b'*64, 'workflow_hash': control.workflow(kind)} if n % 2 else {}})
    # Compare both digest renderings before and after the operator's checks pass.
    cases = json.loads(Path(__file__).with_name('shortnote_reopen_feedback.json').read_text())
    for n, case in enumerate(cases):
        if 'error' in case:
            continue  # Rejected requests never reach the writer.
        for stage, checks in [('partial', case['review_items']), ('full', case['review_items'] + case['operator_items'])]:
            req = request(f'reopened-{n}-{stage}', kind='shortnote')
            req['inputs']['review_feedback'] = {'reason': case['expected']}
            audits = [{'check': 'feedback ' + number, 'status': 'pass', 'note': 'note.tex:12'} for number in checks]
            work['reviews'].append({'request': req, 'result': {'self_audit': audits}})
    fixtures.append(('digest', root, *build(root, [], work)))

    # Grouped capacities, borrowing, followup lanes and correspondence ancestry.
    root = folder / 'groups'; config = base(root)
    config.update(paused=False, mailbox_adapter='microsoft-graph')
    config['sandbox_pool'] = {'max_sandboxes': 4, 'agents_per_sandbox': 2,
        'prioritize_correspondence_notes': True,
        'groups': [{'name': 'correspondents', 'max_sandboxes': 2, 'kinds': ['reply', 'firstcontact']},
                   {'name': 'notes', 'max_sandboxes': 2, 'kinds': ['shortnote', 'mathesis', 'research', 'daily', 'submission']}]}
    write(root / 'config.json', config)
    contact = {'id': 'contact-a', 'name': 'Professor Ω', 'email': 'a@example.invalid',
               'problem_ids': ['problem-a'], 'relationship': {'aliases': ['alias@example.invalid']},
               'hub': {'events': [{'kind': 'sent', 'at': '2026-01-01', 'task_id': 'other'}],
                       'undeliverable_addresses': [{'email': 'a@example.invalid'}]}}
    write(root / 'tables/contacts.json', {'contacts': [contact]})
    write(root / 'tables/refusals.json', {'refusals': [{'id': 'stop', 'active': True,
          'emails': ['alias@example.invalid'], 'name': 'Professor Ω'}]})
    write(root / 'tables/decisions.json', {'firstcontact_excluded_regions': {'domain_suffixes': ['@example.invalid']}})
    rows = []
    for n, (kind, state, inputs, data) in enumerate([
        ('reply', 'queued', {'mailbox_observation': {'email': 'alias@example.invalid'}}, {}),
        ('shortnote', 'queued', {'result_id': 'problem-a'}, {}),
        ('mathesis', 'queued', {'reply_origin_task_id': 'group-0'}, {}),
        ('research', 'running', {}, {'pool_group': 'notes'}),
        ('shortnote', 'running', {}, {'pool_group': 'correspondents', 'pool_lane': 'correspondence'}),
        ('shortnote', 'queued', {'owner_ids': ['contact-b']}, {}),
        ('shortnote', 'approved', {'pipeline': {'scenario': 3}}, {}),
        ('research', 'queued', {'kind_tag': 'triage'}, {}),
        ('research', 'queued', {'kind_tag': 'triage'}, {'pool_group': 'notes'}),
        ('research', 'running', {'kind_tag': 'triage'}, {'pool_group': 'correspondents'}),
        ('research', 'awaiting-review', {'kind_tag': 'triage'}, {'result': {'outcome': 'completed', 'report': 'Synthetic judgment', 'packet': None}}),
    ]):
        req = request(f'group-{n}', owner='contact-a', kind=kind); req['inputs'] = inputs
        rows.append({'id': req['id'], 'kind': kind, 'request': req, 'state': state, 'data': data})
    paper = {'id': 'synthetic-paper', 'title': 'A synthetic theorem', 'authors': ['Synthetic A'],
             'workspace': '../mail/synthetic/paper', 'version_date': '2026-11-01', 'stage': 'needs_work',
             'target_journal': 'Synthetic Journal', 'blocker': '', 'next_step_owner': 'operator'}
    write(root / 'tables/submissions.json', {'papers': [paper]})
    req = request('submission-pinned', kind='submission')
    req['inputs'] = {'paper': {**paper, 'authors': ['Synthetic B']},
                     'submission_source': {'paper_id': paper['id'], 'identity': digest({k: paper[k] for k in ('id', 'authors', 'workspace')})}}
    rows.append({'id': req['id'], 'kind': 'submission', 'request': req, 'state': 'running', 'data': {}})
    path, work = build(root, rows)
    tasks = Tasks(path)
    try:
        tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('reply_holding', canonical({'counts': {
            'stalled_conversations': 7, 'pool_entries': 5, 'uncovered_messages': 2, 'uncovered_gated_messages': 3,
            'triage_tasks_staged': 1, 'escalations_staged': 2, 'owner_visible_escalations': 1, 'phase_incomplete': 1},
            'pool': [{'hold_reason': 'Synthetic private context excluded from public counts'}]})))
        for n, result_id in enumerate(['problem-a', 'unregistered']):
            tasks.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)', (result_id, str(n), '{}', 0, 'group-6'))
    finally: tasks.close()
    fixtures.append(('groups', root, path, work))

    # Shared ownership and rollback status, including simultaneous review/execution.
    for hosted in (True, False):
        root = folder / ('hosted-groups' if hosted else 'separate-groups-again')
        config = base(root)
        config['sandbox_pool'] = {'max_sandboxes': 2, 'agents_per_sandbox': 16,
            'groups': [{'name':'mail','kinds':['reply','research','daily','submission'],
                        'max_sandboxes':1,'agents_per_sandbox':8},
                       {'name':'notes','kinds':['shortnote','mathesis','firstcontact'],
                        **({'host':'mail'} if hosted else {'max_sandboxes':1}),
                        'agents_per_sandbox':8}]}
        write(root / 'config.json', config)
        rows = []
        for i, kind in enumerate(('reply','shortnote')):
            req = request('shared-'+str(i), kind=kind)
            rows.append({'id':req['id'],'kind':kind,'request':req,'state':'running',
                'data':{'pool_group':'mail' if kind=='reply' else 'notes',
                        'pool_sandbox_id':'sbx_shared','agent_id':'agt_shared_'+str(i),
                        'prompt':'Synthetic bulky field excluded from pool status',
                        'hosted_review':{'create_key':'review-'+str(i),'sandbox_id':'sbx_shared','phase':'creating'}}})
        path, work = build(root, rows)
        tasks = Tasks(path)
        try:
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('sandbox_pool',canonical([
                {'sandbox_id':'sbx_shared','workspace_id':'wks_shared','group':'mail',
                 'state':'active','idle_since':NOW}])))
        finally:tasks.close()
        fixtures.append(('hosted-groups' if hosted else 'separate-groups-again',root,path,work))


    root = folder / 'holding-incomplete'; base(root)
    path, work = build(root, [])
    tasks = Tasks(path)
    try:
        tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('reply_holding', canonical({'counts': {'phase_incomplete': 1}})))
    finally: tasks.close()
    fixtures.append(('holding-incomplete', root, path, work))

    root = folder / 'holding-disabled'; base(root)
    path, work = build(root, [])
    tasks = Tasks(path)
    try:
        tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('reply_holding', canonical({
            'counts': {'stale': True, 'phase_incomplete': 0}})))
    finally: tasks.close()
    fixtures.append(('holding-disabled', root, path, work))

    # Verdict boundaries, contiguous cleanup revisions and changed-result holds.
    root = folder / 'binding'; base(root)
    path, work = build(root, [])
    tasks = Tasks(path, clock=lambda: NOW)
    try:
        for n in range(4):
            req = request(f'binding-{n}', kind='reply'); row = tasks.add(req)
            result = {'outcome': 'hold' if n >= 2 else 'completed', 'report': 'Synthetic checked result', 'artifacts': []}
            state = 'held' if n >= 2 else 'awaiting-review'
            row = tasks.update(row['id'], row['revision'], state, {'result': result})
            for step in ['stopped', 'deleted']:
                row = tasks.update(row['id'], row['revision'], state, {**row['data'], 'cleanup': step})
            if n >= 2:
                binding = tasks.review_binding(row)
                row = tasks.verdict(sign(binding, verdict='HOLD'), 'secret')
                if n == 3:
                    row = tasks.update(row['id'], row['revision'], 'held', {**row['data'], 'result': {**result, 'report': 'Changed hold'}})
            if n == 1:
                row = tasks.update(row['id'], row['revision'], 'running', {})
                row = tasks.update(row['id'], row['revision'], 'awaiting-review', {'result': result, 'thread_inputs': {'future': 10**100}, 'mailbox_history': {'complete': False}})
        write(work, {'reviews': tasks.reviews()})
    finally: tasks.close()
    fixtures.append(('binding', root, path, work))
    # Hosted reviews qualify for the same publication exceptions as local reviews.
    root = folder / 'hosted-review'; base(root)
    write(root / 'tables/decisions.json', {'short_note_publication': {'enabled': True}})
    row = test_exceptions.passed('hosted-note')
    current = control.workflow('shortnote')
    row['request']['workflow_hash'] = current
    row['data']['review']['binding']['workflow_hash'] = current
    row['data']['review']['reviewer'] = 'hosted-cma-review'
    fixtures.append(('hosted-review', root, *build(root, [row], {'tasks':[row]})))
    # Operator supersessions lift only the named review HOLD in exception views.
    for variant in ('held', 'superseded', 'different-task', 'lineage', 'joint-work', 'invalid'):
        root = folder / ('superseded-hold-' + variant); base(root)
        successor = test_exceptions.passed('note-new', inputs={'result_id': 'result-shared'})
        successor['request']['workflow_hash'] = current
        successor['data']['review']['binding']['workflow_hash'] = current
        held = test_exceptions.task('note-old', kind='shortnote', state='held',
                                    inputs={'result_id': 'result-shared'}, review={'verdict': 'HOLD'})
        entry = {'decision': 'sUpErSeDeD', 'task_id': 'note-old', 'successor': 'operator-recorded-successor'}
        if variant == 'different-task': entry['task_id'] = 'another-held-note'
        if variant == 'lineage':
            successor['request']['inputs']['automation_parent'] = {'task_id': 'note-old'}
        if variant == 'joint-work': held['data']['joint_work'] = True
        if variant == 'invalid': entry['successor'] = ''
        write(root / 'tables/decisions.json', {'holds': [] if variant == 'held' else [entry],
                                             'short_note_publication': {'enabled': True}})
        rows = [held, successor]
        fixtures.append(('superseded-hold-' + variant, root, *build(root, rows, {'tasks': rows})))
    # Holding-restage parent authorization is a read gate in both implementations.
    for variant in ('pass', 'revoked', 'changed-artifacts', 'referenced', 'changed-reference',
                    'partial-pass', 'partial-unapplied', 'partial-revoked'):
        root = folder / ('holding-' + variant); base(root)
        previous = {'outcome': 'hold', 'report': 'Synthetic missing input', 'artifacts': []}
        if variant in {'referenced', 'changed-reference'}:
            previous = {'offloaded': True, 'release_tag': 'synthetic-holding-evidence',
                        'asset': 'synthetic.json', 'bytes': 123, 'sha256': 'c' * 64,
                        'field': 'synthetic-entry.previous_result'}
        entry = {'entry_id': 'synthetic-entry', 'previous_result': previous, 'artifacts': []}
        parent = request('triage-parent', kind='research')
        parent['inputs'] = {'kind_tag': 'triage', 'holding_entries': [entry]}
        result = {'schema_version': 1, 'task_id': parent['id'], 'outcome': 'completed', 'report': 'Synthetic judgment',
                  'packet': None, 'artifacts': [], 'routing': {'mail': 'none', 'questions': [], 'independent_submission': None},
                  'triage_actions': [{'entry_id': entry['entry_id'], 'action': 'restage', 'instructions': 'Complete the check', 'artifacts': []}]}
        review = {'verdict': 'HOLD' if variant in {'revoked', 'partial-revoked'} else 'PASS', 'binding': {
            'task_id': parent['id'], 'workflow_hash': parent['workflow_hash'], 'result_hash': digest(result)}}
        child = request('holding-child', kind='reply')
        child['inputs'] = {'automation_parent': {'task_id': parent['id'], 'result_hash': digest(result), 'purpose': 'holding-restage'},
                           'holding_entry_id': entry['entry_id'], 'previous_result': previous,
                           'checkpoint_artifacts': [] if variant != 'changed-artifacts' else [{'name': 'synthetic.txt'}]}
        if variant == 'changed-reference':
            child['inputs']['previous_result'] = {**previous, 'sha256': 'd' * 64}
        rows = [{'id': parent['id'], 'kind': 'research', 'request': parent,
                 'state': 'handoff-ready' if variant != 'revoked' else 'held',
                 'data': {'result': result, 'review': review, 'triage_applied': True}},
                {'id': child['id'], 'kind': 'reply', 'request': child, 'state': 'queued', 'data': {}}]
        if variant.startswith('partial-'):
            rows[0]['state'] = 'held'
            rows[0]['data'].pop('triage_applied')
            rows[0]['data']['triage_applied_entries'] = [
                'unapplied-entry' if variant == 'partial-unapplied' else entry['entry_id']]
        fixtures.append(('holding-' + variant, root, *build(root, rows, {'tasks': rows})))
    # Reuse every source snapshot exercised by the production exceptions suite.
    # Capture before later test edits; retain only in this TemporaryDirectory.
    real_inventory = exceptions.inventory
    captured = []
    def capture(work, root):
        value = real_inventory(work, root)
        tables = {p.name: json.loads(p.read_text()) for p in (root / 'tables').glob('*.json')}
        captured.append((copy.deepcopy(work), tables))
        return value
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(test_exceptions.ExceptionsTests)
    with patch.object(exceptions, 'inventory', side_effect=capture):
        result = unittest.TextTestRunner(stream=io.StringIO()).run(suite)
    if not result.wasSuccessful():
        raise AssertionError(result.errors + result.failures)
    for n, (work, tables) in enumerate(captured):
        root = folder / f'exceptions-{n:02d}'; base(root)
        for name, value in tables.items(): write(root / 'tables' / name, value)
        # Convert the synthetic test hash sentinel to this run's live workflow.
        def hashes(value, kind='research'):
            if isinstance(value, dict):
                kind = value.get('kind', kind)
                if isinstance(value.get('request'), dict): kind = value['request'].get('kind', kind)
                return {k: control.workflow(kind) if k == 'workflow_hash' and v == 'current' else hashes(v, kind)
                        for k, v in value.items()}
            if isinstance(value, list): return [hashes(v, kind) for v in value]
            return value
        work = hashes(work)
        rows = exceptions.SnapshotTasks(work).all()
        fixtures.append((root.name, root, *build(root, rows, work)))
    return fixtures
