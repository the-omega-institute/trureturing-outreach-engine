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

SOURCES = {
    'template': b'Synthetic\n% Give checked bibliographic details here',
    'identifier': b'Table\nFIRST\\_COLUMN',
    'handle': b'Abstract\ngemini-fixture',
    'unresolved': b'See ??',
    'style': b'Claim. \\cite{example}',
    'exempt': b'\\texttt{ABC_DEF} \\href{https://example.invalid}{ABC_DEF} 10\\%',
    'model-prose': b'The values were computed with GPT-4 assistance. We compared gpt-5.2, GPT-4o, and Gemini 2.5.',
    'model-bibliography': br'\bibitem{example} Example Author. \emph{A Synthetic Study of GPT-4}.',
    'math-constants': br'Consider $\mathrm{SL}_2$ and the sequence $A_{n}$ with bound $A_N$.',
}


def cases():
    yield 'valid', METADATA, None
    for label in SOURCES:
        yield label, METADATA, None
    yield 'metadata-handle', {**METADATA, 'abstract': 'By codex-fixture'}, None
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
            'https://-例子.invalid/proof', 'https://例子-.invalid/proof', 'https://ex\u00adample.invalid/proof',
            'https://a..invalid', 'https://.invalid', 'https://a..', 'https://.',
            'https://\u00ad.invalid', 'https://' + 'a' * 64 + '.invalid',
            'https://' + 'é' * 64 + '.invalid', 'https://example.invalid./proof'],
    }
    for field in ('topic', 'title', 'abstract', 'summary', 'license'):
        mutations[field] = ['', ' \x1c\n', None, True, [], {}, '  α e\u0301\n  ']
    for field, values in mutations.items():
        for n, value in enumerate(values):
            yield f'{field}-{n}', {**METADATA, field: value}, None
    raw = canonical(METADATA)
    yield 'duplicate-revision', (raw[:-1] + ', "revision":1}').encode(), None
    yield 'duplicate-creator', raw.replace('"Example Author"', '"Example Author","name":"Other"').encode(), None
    for token in ('NaN', 'Infinity', '-Infinity', '1e400', '-1e400'):
        for field in ('title', 'finite_checks'):
            # Even evidence values omitted from the public projection must be canonical.
            value = raw[:-1] + ', "finite_checks":' + token + '}' if field == 'finite_checks' else raw.replace(
                canonical(METADATA['title']), token)
            yield field + '-' + token, value.encode(), None
    for index, invalid in enumerate((b'\xff', b'\xe2\x82', b'\xe2(\xa1')):
        yield f'non-utf8-{index}', raw.encode().replace(b'Question', invalid), None
    for digits in (4300, 4301):
        yield f'integer-{digits}', raw.replace('"revision":1', '"revision":' + '1' * digits).encode(), None
    yield 'surrogate-pair', raw.replace(canonical(METADATA['title']), r'"\ud83d\ude00"').encode(), None
    # CPython reports UTF-8 encoding / recursion errors; Rust reports its string
    # decoder / explicit container limit. Both must reject; only diagnostics in
    # the returned errors and persisted ingest_rejected record may differ.
    # All other cases (including N3 codec, IDNA and integer errors) compare exact text.
    for token in (r'"\ud800"', r'"\udfff"'):
        yield 'surrogate-' + token[3:7], raw.replace(canonical(METADATA['title']), token).encode(), None, (
            'surrogates not allowed', 'unexpected end of hex escape' if 'd800' in token else 'lone leading surrogate')
    yield 'surrogate-evidence', (raw[:-1] + r', "finite_checks":["\ud800"]}').encode(), None, (
        'surrogates not allowed', 'unexpected end of hex escape')
    yield 'surrogate-key', (raw[:-1] + r', "\ud800":true}').encode(), None, (
        'surrogates not allowed', 'unexpected end of hex escape')
    yield 'excessive-nesting', (raw[:-1] + ', "finite_checks":' + '[' * 10000 + '0' + ']' * 10000 + '}').encode(), None, (
        'maximum recursion depth', 'JSON nesting exceeds 512 containers')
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
        for case in cases():
            label, metadata, manifest = case[:3]
            text_difference = case[3] if len(case) == 4 else None
            directory = folder / label
            raw = metadata if isinstance(metadata, bytes) else canonical(metadata).encode()
            files = [('metadata.json', raw, 'evidence'), ('note.tex', SOURCES.get(label, b'Synthetic source'), 'note-tex'),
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
            if text_difference:
                for observed, message in zip((expected, actual), text_difference):
                    assert len(observed['errors']) == 2, (label, observed['errors'])
                    assert all(len(errors) == 1 and message in errors[0]['error']
                               for errors in observed['errors']), (label, observed['errors'])
                    rows = [r for r in observed['tables']['pipeline_state']['rows'] if r['key'] == 'ingest_rejected']
                    assert len(rows) == 1 and len(rows[0]['payload']) == 1, (label, rows)
                    rejection = next(iter(rows[0]['payload'].values()))
                    assert rejection['error'] == observed['errors'][0][0]['error'], (label, rejection)
                    rejection['error'] = expected['errors'][0][0]['error']
                for expected_errors, actual_errors in zip(expected['errors'], actual['errors']):
                    actual_errors[0]['error'] = expected_errors[0]['error']
            assert canonical(expected) == canonical(actual), (label, expected['errors'], actual['errors'])
            accepted = not expected['errors'][0]
            if label in SOURCES:
                assert accepted, (label, expected['errors'])
            if accepted:
                stored = next(r for r in actual['tables']['tasks']['rows'] if r['id'] == row['id'])
                if label in {'template', 'identifier', 'handle', 'unresolved', 'metadata-handle'}:
                    assert stored['state'] == 'bounced' and stored['data']['result'] == result
                    review = stored['data']['review']
                    assert review['verdict'] == 'BOUNCE' and review['reviewer'] == 'shortnote-presentation-lint'
                    assert ('metadata.json:1:' if label == 'metadata-handle' else 'note.tex:') in review['reason']
                elif label == 'style':
                    assert stored['state'] == 'awaiting-review'
                    report = stored['data']['result']['report']
                    assert report.startswith(result['report']) and report.count('note.tex:1:') == 1
                    assert stored['data']['result'] == {**result, 'report': report}
                else:
                    assert stored['state'] == 'awaiting-review' and stored['data']['result'] == result
            rejected += not accepted
            total += 1
    print(f'Short-note local acceptance: {total} Python/Rust comparisons; {rejected} matching rejections; presentation decisions matched')


if __name__ == '__main__':
    main()
