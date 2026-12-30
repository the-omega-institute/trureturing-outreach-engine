#!/usr/bin/env python3
"""Exercise short-note ingestion and collection with synthetic artifact bytes."""
import base64
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from ingestion import build, compare, control, Tasks, canonical, workflow_reader
from signing_ingest import fixture, write_inputs, sign, KEY, NOW

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'managed/tests'))
sys.path.insert(0, str(ROOT / 'scenarios'))
from test_collection import artifact, base, capture, row
from test_tasks import request
from test_shortnote_provenance import (
    LEAN, PROOF, PRONOUN_LABEL, PRONOUN_RULE, PROVENANCE_RULE, WORKFLOW, WRITTEN, note,
)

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


NOTE_CASES = {
    'wrapped': (note(LEAN.replace(' ', '\n '), PROOF), None),
    'written': (note(), None),
    'missing': (note(''), 'Missing'),
    'duplicate': (note(WRITTEN + ' ' + WRITTEN), 'Duplicate'),
    'title': (note('', title=WRITTEN), 'Misplaced'),
    'abstract': (note('', abstract=WRITTEN), 'Misplaced'),
    'declared-lean': (note(), 'Wrong'),
    'delivered-lean': (note(), 'Wrong'),
    'lean-no-declaration': (note(LEAN), None),
    'cited-lean': (note(WRITTEN, PROOF + r' Example formalized a case in Lean~\cite{x}. A lean proof.'), None),
    'styled': (note(r'\begin{remark}' + WRITTEN.replace("examples'", r'\emph{examples’}')
                    + r'\end{remark}\medskip\par\newpage'), None),
    'hidden': (note(r'\iffalse ' + WRITTEN + r'\fi'), 'Missing'),
    'names': (note(scope=r"He and Example~\cite{x}. See T.~Her. We use He's method. “His work.”"), None),
    'metadata': (note(), 'Remove'),
    'body-pronoun': (note(scope='First. We use\nhis graph of omitted pairs. Last.'), PRONOUN_LABEL),
    'abstract-pronoun': (note(abstract='Her argument ends here.'), PRONOUN_LABEL),
    'title-pronoun': (note(title='His entry A123456'), PRONOUN_LABEL),
    'caption-footnote': (note(scope=r'\caption{She wrote it.}\footnote{We cite him.}'), PRONOUN_LABEL),
    'inline-footnote': (note(scope='We use her\\footnote{See\nhis proof.} graph.'), PRONOUN_LABEL),
    'citation-note': (note(scope=r'See \cite[his argument]{her}.'), PRONOUN_LABEL),
    'visible-link': (note(scope=r'\href{https://example.invalid/her}{His theorem}.'), PRONOUN_LABEL),
    'metadata-pronoun': (note(), PRONOUN_LABEL),
    'description-pronoun': (note(), PRONOUN_LABEL),
    'both': (note('', scope='Her example.'), 'Missing'),
    'non-prose': (note(scope=r"""Hermite hence the theorem. $he$ \[her\] \cite{his} \ref{him}
\href{https://example.invalid/her}{the article} HE2 \texttt{HE} \verb|herself| % she
\begin{verbatim}himself\end{verbatim}""").replace(
        r'\end{document}', r'\begin{thebibliography}{1}\bibitem{he} His example.\end{thebibliography}\end{document}'), None),
    'explicit-only': ('She proved this.', PRONOUN_LABEL),
    'explicit-clean': ('Example proved this.', None),
    'explicit-handoff': ('Example proved this.', PRONOUN_LABEL),
    'explicit-manifest': ('Example proved this.', PRONOUN_LABEL),
    'provenance-only': (note(scope='He proved this.'), None),
    'inactive': ('He proved it.', None),
}

NOTE_METADATA = {
    'metadata': {'summary': WRITTEN},
    'declared-lean': {'formal_declarations': ['Example.bound']},
    'cited-lean': {'evidence_url': 'https://example.invalid/Example.lean#L3'},
    'metadata-pronoun': {'title': 'His theorem', 'abstract': 'First.\nWe cite her.'},
    'description-pronoun': {'description': 'She extended the proof.'},
    'non-prose': {'summary': '“His example.”', 'abstract': 'See https://example.invalid/she and $he$.'},
}

NOTE_EXTRAS = {
    'delivered-lean': ('Example.lean', b'example : True := trivial', 'evidence'),
    'explicit-handoff': ('handoff.json', b'{"source_note":{\n"abstract":"She proved it."}}', 'handoff'),
    'explicit-manifest': ('note-v2.json', b'{"metadata":{\n"summary":"See his proof."}}', 'evidence'),
}


def note_case(label):
    # The legacy metadata contract has no description field. A reviewed
    # handoff can accompany metadata.json with that field.
    return label, {**METADATA, **NOTE_METADATA.get(label, {})}, 'handoff.json' if label == 'description-pronoun' else None


def compare_notes(inputs, workflow=None):
    total = rejected = 0
    with tempfile.TemporaryDirectory(prefix='shortnote-local-parity-') as temporary:
        folder = Path(temporary)
        root = folder / 'root'
        snapshot, *_ = fixture(root)
        tasks = Tasks(snapshot, clock=lambda: NOW - 100)
        if workflow:
            policy = root / 'policy/managed/research/workflow.json'
            policy.parent.mkdir(parents=True)
            policy.write_text(canonical(workflow))
        with patch.object(control, 'workflow_text', side_effect=workflow_reader(root)):
            req = request('local-shortnote', kind='shortnote')
            if workflow:
                req['policy_revision'] = 'b' * 40
            row = tasks.add(req)
        tasks.close()
        for case in inputs:
            label, metadata, manifest = case[:3]
            text_difference = case[3] if len(case) == 4 else None
            directory = folder / label
            raw = metadata if isinstance(metadata, bytes) else canonical(metadata).encode()
            source = NOTE_CASES[label][0].encode() if workflow else SOURCES.get(label, b'Synthetic source')
            files = [('metadata.json', raw, 'evidence'), ('note.tex', source, 'note-tex'),
                     ('note.pdf', b'%PDF-Synthetic', 'note-pdf')]
            if manifest:
                files.append((manifest, b'{}', 'evidence'))
            if label in NOTE_EXTRAS:
                files.append(NOTE_EXTRAS[label])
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
            if workflow:
                error = NOTE_CASES[label][1]
                assert accepted == (error is None), (label, expected['errors'])
                if error:
                    assert expected['errors'][0][0]['error'].startswith(error), (label, expected['errors'])
            elif label in SOURCES:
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
    return total, rejected


def compare_collection():
    # Replay the exact Python writes, readbacks, budget calls and final ledger
    # in the native collector. Never check in copies of the scripted ledgers.
    subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'outreach-core',
                    '--example', 'scenarios'], cwd=ROOT / 'rust', check=True)
    scripts = []
    for label in ('written', 'missing', 'duplicate', 'declared-lean', 'delivered-lean', 'abstract',
                  'lean-no-declaration', 'cited-lean', 'styled', 'hidden', 'names', 'provenance-only',
                  'body-pronoun', 'abstract-pronoun', 'title-pronoun', 'metadata-pronoun', 'both',
                  'non-prose', 'caption-footnote', 'inline-footnote', 'citation-note', 'visible-link',
                  'explicit-only', 'explicit-clean', 'explicit-handoff', 'explicit-manifest',
                  'resumed', 'mixed', 'portable', 'corrupt', 'deferred', 'no-policy', 'invalid-policy'):
        case = base('provenance-' + label)
        workflow = PRONOUN_RULE if label.startswith('explicit-') else WORKFLOW
        if label == 'provenance-only':
            workflow = PROVENANCE_RULE
        if label == 'invalid-policy':
            workflow = {'short_note': {'uplift_round': {'required_repairs': [
                "Use one provenance sentence: 'This is a sample.' (omit the Lean clause).",
            ]}}}
        case.update(shortnote_workflow={} if label == 'no-policy' else workflow,
                    serial_schedule=True, tick_seconds=540)
        task = row(case)
        task['kind'] = 'shortnote'
        task['request'].update(kind='shortnote', inputs={'note_round': 'uplift'})
        task['request_hash'] = control.digest(task['request'])
        case['config']['kinds'] = {'shortnote': True}
        provider = case['provider']
        provider['result'].update(formalization_gaps=[], value_assessment={
            'verdict': 'incremental', 'reasons': 'Provides a boundary case.'})
        provider['files'] = {}
        tex, error = NOTE_CASES.get(label, NOTE_CASES['written'])
        if label in ('resumed', 'portable'):
            tex, error = NOTE_CASES['missing']
        if label == 'no-policy':
            tex, error = NOTE_CASES['inactive']
        if label == 'corrupt':
            provider['corrupt'] = True
            error = 'Artifact readback failed'
        if label == 'deferred':
            provider['artifact_elapsed'] = 250
        files = [('note.pdf', b'%PDF-Synthetic', 'note-pdf'),
                 ('metadata.json', canonical(note_case(label)[1]).encode(), 'evidence'),
                 ('other.tex', tex.encode(), 'note-tex')]
        if label in NOTE_EXTRAS:
            files.append(NOTE_EXTRAS[label])
        for name, data, role in files:
            item = artifact(name, data, agent=label != 'portable')
            item['role'] = role
            provider['result']['artifacts'].append(item)
            provider['files'][name] = base64.b64encode(data).decode()
            if label == 'resumed' or (label == 'mixed' and name == 'metadata.json'):
                key = control.artifact_key(SimpleNamespace(repo='fixture/repo'), item)
                task['data'].setdefault('artifact_progress', {})[key] = 'verified'
        with patch.object(control, 'shortnote_workflow', return_value=case['shortnote_workflow']):
            capture(case)
        final = case['expected_final_rows']['tasks']['rows'][0]
        if label == 'deferred':
            assert final['state'] == 'running', label
        elif label == 'invalid-policy':
            assert final['state'] == 'running' and 'completed_response' in final['data'], label
            assert final['data']['last_error'].startswith('RuntimeError: Invalid pinned short-note workflow'), label
            assert not {'repair_attempts', 'repair_error', 'result', 'review'} & final['data'].keys(), label
        elif error and label != 'no-policy':
            assert final['state'] == 'held' and final['data']['repair_error'].startswith(error), label
            assert 'review' not in final['data'], label
            if error == PRONOUN_LABEL or label == 'both':
                message = final['data']['repair_error']
                assert '[2, §3, p. 3]' in message, label
                location = {'metadata-pronoun': 'metadata.json:1:', 'explicit-handoff': 'handoff.json:2:',
                            'explicit-manifest': 'note-v2.json:2:'}.get(label, 'other.tex:')
                assert location in message, label
                if label == 'inline-footnote':
                    assert 'other.tex:3: We use her graph.' in message, label
                    assert 'other.tex:4: See his proof.' in message, label
                if label == 'citation-note':
                    assert 'other.tex:3: his argument' in message and 'her}' not in message, label
        else:
            assert final['state'] == 'awaiting-review', label
        scripts.append(json.dumps(case) + '\n')
    output = subprocess.check_output([ROOT / 'rust/target/debug/examples/scenarios', '--jsonl'],
                                     input=''.join(scripts), text=True)
    assert json.loads(output)['equal'] == len(scripts)
    return len(scripts)


def main():
    build()
    total, rejected = compare_notes(cases())
    groups = [
        (WORKFLOW, [k for k in NOTE_CASES if not k.startswith('explicit-') and k not in ('inactive', 'provenance-only')]),
        (PRONOUN_RULE, [k for k in NOTE_CASES if k.startswith('explicit-')]),
        (PROVENANCE_RULE, ['provenance-only']),
        ({'short_note': {}}, ['inactive']),
    ]
    for workflow, labels in groups:
        count, failures = compare_notes(map(note_case, labels), workflow)
        total += count
        rejected += failures
    print(f'Short-note local acceptance: {total} Python/Rust comparisons; {rejected} matching rejections; presentation decisions matched')
    print(f'Short-note collection: {compare_collection()} matching Python/Rust scenarios')


if __name__ == '__main__':
    main()
