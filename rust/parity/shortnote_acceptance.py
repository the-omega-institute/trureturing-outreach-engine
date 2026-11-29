#!/usr/bin/env python3
"""Exercise real local-result ingestion, including reviewed metadata bytes."""
import hashlib
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch

from ingestion import build, compare, control, Tasks, canonical, workflow_reader
from signing_ingest import fixture, write_inputs, sign, KEY, NOW

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'managed/tests'))
from test_tasks import request

METADATA = {'id': 'alpha', 'revision': 1, 'problem_ids': ['alpha'], 'topic': 'Question',
            'title': '  Synthetic theorem: α e\u0301  ', 'creators': [{'name': 'Example Author'}],
            'abstract': 'Line one.\nLine two.  ', 'summary': 'Checked result.',
            'license': 'cc-by-4.0', 'evidence_url': 'https://example.invalid/proof'}


def cases():
    yield 'valid', METADATA, None
    yield 'evidence', {**METADATA, 'finite_checks': {'synthetic': True}}, None
    yield 'unknown', {**METADATA, 'unknown': True}, None
    for field in METADATA:
        value = dict(METADATA); value.pop(field)
        yield 'missing-' + field, value, None
    mutations = {
        'revision': [True, False, 0, -1, 1.0, '1', None, 10**100],
        'id': [None, 1, '', 'Alpha', 'alpha_beta', '-alpha', 'alpha-', 'a--b', 'a\n'],
        'problem_ids': [[], ['alpha', 'alpha'], 'alpha', [None], [[]], ['Alpha'], [True, 1], [1, 1.0]],
        'creators': [[], {}, None, [True], [{}], [{'name': ''}], [{'name': 'Author', 'extra': True}],
                     [{'name': 'Author', 'affiliation': 1}], [{'name': 'Author', 'orcid': ''}],
                     [{'name': 'Author', 'affiliation': 'Synthetic University', 'orcid': 'synthetic'}]],
        'evidence_url': [None, '', 'http://example.invalid', 'HTTPS://example.invalid',
            'https://', 'https://user@example.invalid', 'https://@example.invalid',
            'https://example.invalid/a b', 'https://example.invalid/%no', 'https://example.invalid/%20',
            'https://example.invalid/\\path', 'https://example.invalid:bad', 'https://example.invalid:65536',
            'https://example.invalid:443', 'https://bad_host.invalid', 'https://-bad.invalid',
            'https://[::1]/proof', 'https://[bad]', 'https://例子.invalid/proof',
            'https://-例子.invalid/proof', 'https://例子-.invalid/proof', 'https://ex\u00adample.invalid/proof'],
    }
    for field in ('topic', 'title', 'abstract', 'summary', 'license'):
        mutations[field] = ['', ' \x1c\n', None, True, [], {}, '  α e\u0301\n  ']
    for field, values in mutations.items():
        for n, value in enumerate(values):
            yield f'{field}-{n}', {**METADATA, field: value}, None
    raw = canonical(METADATA)
    yield 'duplicate-revision', (raw[:-1] + ', "revision":1}').encode(), None
    yield 'duplicate-creator', raw.replace('"Example Author"', '"Example Author","name":"Other"').encode(), None
    for manifest in ('note-v1.json', 'handoff.json'):
        yield manifest + '-precedence', b'{"unused":true}', manifest
        yield manifest + '-duplicate-precedence', b'{"unused":true,"unused":false}', manifest


def main():
    build()
    total = rejected = 0
    with tempfile.TemporaryDirectory(prefix='shortnote-local-parity-') as temporary:
        folder = Path(temporary)
        root = folder / 'root'
        snapshot, *_ = fixture(root)
        tasks = Tasks(snapshot, clock=lambda: NOW - 100)
        with patch.object(control, 'workflow_text', side_effect=workflow_reader(root)):
            row = tasks.add(request('local-shortnote', kind='shortnote'))
        tasks.close()
        for label, metadata, manifest in cases():
            directory = folder / label
            raw = metadata if isinstance(metadata, bytes) else canonical(metadata).encode()
            files = [('metadata.json', raw, 'evidence'), ('note.tex', b'Synthetic source', 'note-tex'),
                     ('note.pdf', b'%PDF-Synthetic', 'note-pdf')]
            if manifest:
                files.append((manifest, b'{}', 'evidence'))
            result = {'schema_version': 1, 'task_id': row['id'], 'outcome': 'completed',
                'report': 'Checked synthetic result.', 'packet': None, 'artifacts': [],
                'formalization_gaps': [], 'value_assessment': {
                    'verdict': 'incremental', 'reasons': 'Includes the boundary case.'}}
            for name, content, role in files:
                result['artifacts'].append({'release_tag': 'outreach-task-' + row['id'], 'name': name,
                    'role': role, 'bytes': len(content), 'sha256': hashlib.sha256(content).hexdigest()})
            envelope = sign({'schema_version': 1, 'task_id': row['id'], 'task_revision': row['revision'],
                'request_hash': row['request_hash'], 'executor': 'local-codex',
                'session_id': 'synthetic-session', 'context': {}, 'result': result})
            write_inputs(directory, [('local-result', envelope)])
            resources = directory / 'resources' / ('outreach-task-' + row['id'])
            resources.mkdir(parents=True)
            for name, content, _ in files:
                (resources / name).write_bytes(content)
            expected, actual = compare(snapshot, directory, root, KEY, passes=2, generation=7, now=NOW)
            assert canonical(expected) == canonical(actual), (label, expected['errors'], actual['errors'])
            accepted = not expected['errors'][0]
            if accepted:
                stored = next(r for r in actual['tables']['tasks']['rows'] if r['id'] == row['id'])
                assert stored['state'] == 'awaiting-review' and stored['data']['result'] == result
            rejected += not accepted
            total += 1
    print(f'Short-note local acceptance: {total} Python/Rust comparisons; {rejected} matching rejections; exact reviewed results preserved')


if __name__ == '__main__':
    main()
