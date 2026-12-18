#!/usr/bin/env python3
"""Seeded differential validation against the unmodified live Python gates."""
import copy
import json
import random
import subprocess
from datetime import datetime, timedelta, timezone
from ingestion import RUST, control, canonical
from managed.tasks import Tasks, validate_request
from managed.queue import digest, validate_packet
from managed.note_closure import validate_gaps
from managed.mailbox import instant
from managed.reply_holding import validate_actions
from managed.automation import parent_gate
from types import SimpleNamespace


def repinned_parents():
    # Shared with the native writer test. Run both parent gates on the actual
    # successor and the registration left behind by the Python writer.
    for case in json.loads((RUST / 'parity/uplift_repin.json').read_text()):
        purpose = case['purpose']
        result = dict(outcome='completed', report='Synthetic note')
        if purpose == 'shortnote-value-uplift':
            result.update(value_assessment=dict(verdict='trivial'), formalization_gaps=[])
        base = dict(schema_version=1, kind='shortnote', owner='fixture', source_revision='a'*40,
                    workflow_hash='a'*64)
        link = dict(task_id='parent', purpose=purpose, result_hash=digest(result))
        inputs = dict(automation_parent=link, previous_result=result, note_round='uplift',
                      note_value_uplifts=int(purpose == 'shortnote-value-uplift'))
        tasks = Tasks(':memory:')
        try:
            note_round = 'draft' if purpose == 'shortnote-uplift' else 'uplift'
            tasks.add(dict(base, id='parent', inputs=dict(note_round=note_round)))
            tasks.add(dict(base, id='child', inputs=inputs))
            before = tasks.update('parent', 1, case['state'], dict(result=result, continuation_id='child'))
            child = tasks.repin('child', 1, 'b'*64, 'b'*40)
            parent = tasks.get('parent')
            if case['register']:
                assert parent['state'] == 'revising' and parent['data']['continuation_id'] == child['id']
            else:
                assert parent == before
            yield dict(request=child['request'], rows=[parent])
        finally:
            tasks.close()


def uplift_parents():
    for purpose, note_round, verdict in [
            ('shortnote-uplift', 'draft', 'incremental'),
            ('shortnote-closure', 'uplift', None),
            ('shortnote-value-uplift', 'uplift', 'trivial')]:
        result = {'outcome': 'completed', 'report': 'Synthetic note'}
        if verdict:
            result.update(value_assessment={'verdict': verdict}, formalization_gaps=[])
        parent = dict(id='previous', kind='shortnote', state='revising',
                      request=dict(id='previous', kind='shortnote', inputs=dict(note_round=note_round)),
                      data=dict(result=result, continuation_id='successor'))
        link = dict(task_id=parent['id'], result_hash=digest(result), purpose=purpose)
        inputs = dict(automation_parent=link, note_round='uplift', previous_result=result,
                      note_value_uplifts=int(verdict == 'trivial'))
        child = dict(id='successor', kind='shortnote', inputs=inputs)
        for state in ('round-complete', 'revising', 'held', 'superseded'):
            yield dict(request=child, rows=[dict(parent, state=state)])
        for change in (dict(continuation_id='elsewhere'), dict(continuation_id=None),
                       dict(result=dict(result, report='Revised note'))):
            yield dict(request=child, rows=[dict(parent, data={**parent['data'], **change})])
        yield dict(request=child, rows=[dict(parent, kind='research')])
        yield dict(request=dict(child, kind='research'), rows=[parent])
        for change in (dict(note_value_uplifts=2), dict(note_round='draft'), dict(previous_result={}),
                       dict(automation_parent=dict(link, result_hash='f'*64)),
                       dict(automation_parent=dict(link, purpose='shortnote-closure' if verdict else 'shortnote-uplift'))):
            yield dict(request=dict(child, inputs={**inputs, **change}), rows=[parent])
        checkpoint = dict(outcome='hold', artifacts=[])
        stopped = dict(id=child['id'], kind='shortnote', state='revising', request=child,
                       data=dict(result=checkpoint, continuation_id='guard'))
        guard = dict(id='guard', kind='shortnote', inputs=dict(automation_parent=dict(
            task_id=child['id'], purpose='guard-continuation', result_hash=digest(checkpoint))))
        yield dict(request=guard, rows=[parent, stopped])
        yield dict(request=guard, rows=[parent, dict(stopped, state='held')])


def main():
    subprocess.run(['cargo', 'build', '-q', '--locked', '-p', 'outreach-core', '--example', 'validate_inputs'], cwd=RUST, check=True)
    rng = random.Random(2026112402)
    requests = [{'schema_version': 1, 'id': 'synthetic-π', 'kind': kind, 'owner': 'synthetic-scholar',
                 'source_revision': 'a' * 40, 'workflow_hash': 'b' * 64, 'inputs': {}}
                for kind in sorted(control.KINDS)]
    first = {'schema_version': 1, 'kind': 'firstcontact', 'sender': 'operator@example.invalid',
             'to': ['a@example.invalid'], 'cc': [], 'subject': 'Synthetic π', 'body': 'Synthetic body',
             'problem_ids': ['synthetic-p1'], 'attachments': []}
    packets = [first, {**first, 'kind': 'reply', 'problem_ids': [], 'thread_id': 'thread',
                      'latest_inbound_message_id': '<synthetic@example.invalid>', 'user_decision_ever': False},
               {'schema_version': 1, 'kind': 'daily', 'account': 'synthetic-account', 'covered_days': ['2026-01-01', '2026-01-02'],
                'text': 'Synthetic text', 'media': [], 'evidence_fingerprint': 'c' * 64}]
    cases = [('request', r) for r in requests] + [('packet', p) for p in packets]
    values = [None, True, False, 0, 1, 1.0, -1, 10**100, '', ' \x1c\n', 'synthetic', [], {}, ['synthetic'], ['a', 'a']]
    entry = {'entry_id': 'synthetic-entry', 'artifacts': [{'name': 'checkpoint.txt', 'bytes': 4}]}
    triage_row = {'request': {'inputs': {'holding_entries': [entry]}}}
    judgment = {'outcome': 'completed', 'packet': None,
                'routing': {'mail': 'none', 'questions': [], 'independent_submission': None},
                'triage_actions': [{'entry_id': entry['entry_id'], 'action': 'keep', 'reason': 'A decline needs no reply'}]}
    triage_cases = [copy.deepcopy(judgment)]
    triage_cases.append({**judgment, 'triage_actions': [
        {'entry_id': entry['entry_id'], 'action': 'restage', 'instructions': 'Complete the checked argument', 'artifacts': entry['artifacts']}]})
    triage_cases.append({**judgment, 'triage_actions': [
        {'entry_id': entry['entry_id'], 'action': 'escalate', 'reason': 'Owner must review the stalled conversation'}]})
    question = {'id': 'synthetic-choice', 'question': '是否提供权限？', 'source_quote': 'Please check.', 'evidence_ref': '<synthetic@example.invalid>'}
    triage_cases.append({**judgment, 'outcome': 'needs-decision',
        'routing': {**judgment['routing'], 'questions': [question]}, 'triage_actions': [
            {'entry_id': entry['entry_id'], 'action': 'ask_owner', 'question': question, 'brief': '请确认访问权限。'}]})
    for base in triage_cases[:]:
        for field in ('triage_actions', 'outcome', 'packet', 'routing'):
            for value in values:
                triage_cases.append({**base, field: value})
        for field in ('entry_id', 'action', 'reason', 'artifacts', 'instructions', 'question', 'brief'):
            for value in values:
                triage_cases.append({**base, 'triage_actions': [{**base['triage_actions'][0], field: value}]})
    cases += [('triage', {'result': value, 'row': triage_row}) for value in triage_cases]
    # Duplicate immutable entry IDs must reject with either one or two actions.
    duplicate_row = copy.deepcopy(triage_row)
    duplicate_row['request']['inputs']['holding_entries'].append(copy.deepcopy(entry))
    cases += [('triage', {'result': {**judgment, 'triage_actions': judgment['triage_actions'] * n},
                         'row': duplicate_row}) for n in (1, 2)]
    for family, bases in [('request', requests), ('packet', packets)]:
        for n in range(1800):
            v = copy.deepcopy(rng.choice(bases))
            k = rng.choice(list(v))
            if n % 8 == 0:
                del v[k]
            elif n % 8 == 1:
                v['extra'] = rng.choice(values)
            else:
                v[k] = rng.choice(values)
            cases.append((family, v))
    for cp in [0x345, 0xB2, 0x216B, 0x1C89, 0x10D50, 0x1E4D0, 0x31350, 0x1F600]:
        cases.append(('request', {**requests[0], 'id': 'id-' + chr(cp)}))
    for date in ['20260101', '2026-W01-4', '2026W014', '2026-W014', '2026W01-4', '9999-W52-7', '+001-01-01', '2026-+1-01', '2026-02-29', '2024-02-29', '2026-1-1', '2026-01-01']:
        cases.append(('packet', {**packets[2], 'covered_days': [date]}))
    for media in [{'name': 'synthetic.txt', 'media_type': 'text/plain', 'content_b64': b64}
                  for b64 in ['', 'Zg==', 'Zh==', 'Zm8=', 'Zm9=', 'abc', 'abc=', 'π', None, 1, []]]:
        cases.append(('packet', {**packets[0], 'attachments': [media]}))
    for field in ['note_sources', 'owner_ids', 'reply_origin_task_id', 'supersedes_owner_questions']:
        for value in values:
            cases.append(('request', {**requests[0], 'inputs': {field: value}}))
    for value in values:
        cases.append(('request', {**next(r for r in requests if r['kind'] == 'shortnote'), 'inputs': {'note_round': value}}))
    gap = {'statement': 'Synthetic statement', 'note_locator': 'Lemma 1', 'source_locator': 'Theorem 1', 'why_it_matters': 'Synthetic significance',
           'source_doi': None, 'source_arxiv': None, 'source_url': 'https://example.invalid/source'}
    for n in range(500):
        v = copy.deepcopy(gap);v[rng.choice(list(v))] = rng.choice(values);cases.append(('gaps', [v]))
    for url in ['HTTPS://example.invalid', 'https://example.invalid#x', 'https://#x', 'https://?x', 'https://:123', 'https://@example.invalid',
                'https://:@example.invalid', 'https://user@example.invalid', 'https://[::1]', 'https://[127.0.0.1]', 'https://[bad]',
                'https://[v1.future]', 'https://[vbad]', 'https://[::1%zone]', 'https://[::1%]', 'https://[bad', 'https://example.invalid:bad',
                '\x00https://example.invalid', 'https://example.invalid／secret', 'https://example.invalid\x1c/source']:
        cases.append(('gaps', [{**gap, 'source_url': url}]))
    stamps = ['20260101T120000Z', '2026-W01T12:00Z', '2026-W01-4T12Z', '2026W014T12Z', '2026-W014T12Z', '2026W01-4T12Z',
        '2026-01-01T12.5Z', '2026-01-01T12:30.5Z', '2026-01-01T12:00+00:99', '2026-01-01T12:00+01:99',
        '2026-01-01T12:00+00:00:00.5', '2026-01-01T12:00+00.5', '2026-01-01T12:00+01.5', '2026-01-01T12:00+24:00',
        '2026-01-01T12:00+00:59:99', '2026-01-01_12:00Z', '2026-01-01T00:00:00.000001Z', '2026-01-01T00:00:00.000002Z',
        '9999-W52-7T12Z', '0001-01-01T00:00:00+23:59', '9999-12-31T23:59:59-23:59']
    for n in range(300):
        day = datetime(rng.randrange(1, 10000), rng.randrange(1, 13), rng.randrange(1, 28), rng.randrange(24), rng.randrange(60), rng.randrange(60), rng.randrange(1000000),
                       timezone(timedelta(seconds=rng.randrange(-86399, 86400), microseconds=rng.randrange(1000000))))
        text = day.isoformat(sep=rng.choice(['T', ' ', '_', '🐍', '\x1c']), timespec=rng.choice(['hours', 'minutes', 'seconds', 'milliseconds', 'microseconds']))
        if n % 4 == 0:
            text = text[:10].replace('-', '') + text[10:].replace(':', '')
        elif n % 4 in (1, 2):
            y, week, weekday = day.isocalendar()
            prefix = f'{y:04}-W{week:02}-{weekday}' if n % 4 == 1 else f'{y:04}W{week:02}{weekday}'
            text = prefix + text[10:]
        stamps.append(text)
    cases.extend(('instant', stamp) for stamp in stamps)
    cases.extend(('instant', value) for value in values)
    # Parent authorization binds the reviewed task/result, independent of
    # today's research workflow. Every tampered binding must still reject.
    frozen = {'entry_id': 'synthetic-entry', 'previous_result': {'report': 'Synthetic source'}}
    action = {'entry_id': 'synthetic-entry', 'action': 'restage', 'artifacts': [], 'instructions': 'Answer with completed work'}
    result = {'triage_actions': [action]}
    parent = {'id': 'synthetic-triage', 'kind': 'research', 'state': 'approved',
        'request': {'id': 'synthetic-triage', 'kind': 'research', 'workflow_hash': 'b'*64,
                    'inputs': {'kind_tag': 'triage', 'holding_entries': [frozen]}},
        'data': {'triage_applied': True, 'result': result, 'review': {'verdict': 'PASS',
            'binding': {'task_id': 'synthetic-triage', 'workflow_hash': 'b'*64, 'result_hash': digest(result)}}}}
    request = {'id': 'synthetic-restage', 'kind': 'reply', 'inputs': {
        'holding_entry_id': 'synthetic-entry', 'checkpoint_artifacts': [], 'previous_result': frozen['previous_result'],
        'automation_parent': {'task_id': parent['id'], 'result_hash': digest(result), 'purpose': 'holding-restage'}}}
    base = {'request': request, 'rows': [parent]}
    parent_cases = [base]
    partial = copy.deepcopy(base)
    partial['rows'][0]['state'] = 'held'
    partial['rows'][0]['data'].pop('triage_applied')
    partial['rows'][0]['data']['triage_applied_entries'] = ['synthetic-entry']
    parent_cases.append(partial)
    for field, value in [('triage_applied_entries', []), ('triage_applied_entries', ['other-entry'])]:
        item = copy.deepcopy(partial)
        item['rows'][0]['data'][field] = value
        parent_cases.append(item)
    item = copy.deepcopy(partial)
    item['rows'][0]['data']['review']['verdict'] = 'HOLD'
    parent_cases.append(item)
    for entries in ([], None, {}, {'synthetic-entry': True}):
        item = copy.deepcopy(base)
        item['rows'][0]['data']['triage_applied_entries'] = entries
        parent_cases.append(item)
    for keys, value in [
        (('data', 'review', 'verdict'), 'HOLD'),
        (('data', 'review', 'binding', 'task_id'), 'other-synthetic-task'),
        (('data', 'review', 'binding', 'result_hash'), 'c'*64),
        (('data', 'triage_applied'), False), (('kind',), 'reply')]:
        item = copy.deepcopy(base)
        obj = item['rows'][0]
        for key in keys[:-1]: obj = obj[key]
        obj[keys[-1]] = value
        parent_cases.append(item)
    for field, value in [('checkpoint_artifacts', [{'name': 'unreviewed.txt'}]),
                         ('previous_result', {'report': 'Changed source'})]:
        item = copy.deepcopy(base);item['request']['inputs'][field] = value
        parent_cases.append(item)
    cases.extend(('parent', item) for item in parent_cases)
    cases.extend(('parent', item) for item in uplift_parents())
    cases.extend(('parent', item) for item in repinned_parents())
    expected = []
    for family, value in cases:
        if family == 'instant':
            try:
                delta = instant(value) - datetime(1970, 1, 1, tzinfo=timezone.utc)
                micros = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
                expected.append({'ok': True, 'micros': micros})
            except (ValueError, TypeError, AttributeError, OverflowError):
                expected.append({'ok': False, 'micros': None})
            continue
        try:
            if family == 'parent':
                parent_gate(value['request'], SimpleNamespace(get=lambda identity: next(row for row in value['rows'] if row['id'] == identity)))
            elif family == 'triage':
                validate_actions(value['result'], value['row'])
            else:
                {'request': validate_request, 'packet': validate_packet, 'gaps': validate_gaps}[family](value)
            expected.append({'ok': True})
        except (ValueError, KeyError, TypeError) as exc:
            expected.append({'ok': False, 'error': str(exc)})
    process = subprocess.run([str(RUST / 'target/debug/examples/validate_inputs')],
                             input=''.join(canonical({'family': family, 'value': value}) + '\n' for family, value in cases),
                             capture_output=True, text=True)
    assert process.returncode == 0, f'Validator panic/failure: {process.returncode}'
    actual = [json.loads(line) for line in process.stdout.splitlines()]
    assert len(actual) == len(expected)
    failures = [(n, cases[n], a, b) for n, (a, b) in enumerate(zip(expected, actual)) if canonical(a) != canonical(b)]
    for failure in failures[:12]:
        print('Synthetic mismatch:', failure)
    assert not failures, f'{len(failures)} validator mismatches'
    print(f'Input validators: {len(cases)} live Python comparisons; {sum(not r["ok"] for r in expected)} identical rejections; no panics')


if __name__ == '__main__':
    main()
