"""Run with python3 -m unittest managed.tests.test_shortnote_reopen or test discovery."""

import base64
from contextlib import redirect_stdout
import hashlib
import io
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from managed import automation, control, delivery, note_revisions, shortnote_reopen
from managed.queue import Queue, canonical, digest
from managed.tests.fixture_config import test_config
from managed.tests.test_tasks import Releases, request, use_fixture_workflow_revisions


KEY = 'invented-review-key'
NOTE = 'shortnote-invented'
REASON = 'Credit the invented lemma and revise the abstract.'
ATTACHMENT = {'name': 'invented.pdf', 'content_b64': base64.b64encode(b'invented note').decode()}
BOUNCE_CONFIG = {'automation': {'max_revisions': 3}}
MID_LINE_ERROR = ("Short-note reopen list numbers must start a line. Move each item to a new line "
                  "or rephrase mid-line references, e.g. 'Lemma 4, its proof'.")


def setUpModule():
    # The shared harnesses import siblings by their discovery names.
    directory = str(Path(__file__).resolve().parent)
    if directory not in sys.path:
        sys.path.insert(0, directory)
        unittest.addModuleCleanup(sys.path.remove, directory)


def envelope(note, **changes):
    return control.sign_review({
        'schema_version': 1, 'action': 'shortnote-reopen', 'task_id': note['id'],
        'revision': note['revision'], 'request_hash': note['request_hash'],
        'result_hash': digest(note['data']['result']), 'reason': REASON, **changes,
    }, KEY)


class ShortnoteReopenTests(unittest.TestCase):
    def ledger(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        ledger = control.Ledger(Releases(), folder)
        ledger.releases.send_journal_assets = lambda: []
        self.addCleanup(ledger.tasks.close)
        return ledger

    def fixture(self, kind='shortnote', state='handoff-ready', verdict='PASS', inputs=None, **data):
        ledger = self.ledger()
        note = ledger.tasks.add({**request(NOTE, kind=kind), 'inputs': inputs or {}})
        artifact = {'name': 'note.pdf', 'role': 'note-pdf',
                    'sha256': hashlib.sha256(b'invented note').hexdigest()}
        note = ledger.tasks.update(NOTE, note['revision'], state, {
            'review': {'verdict': verdict}, 'result': {'task_id': NOTE, 'artifacts': [artifact]}, **data})
        return ledger, note

    def add_linked(self, ledger, note, kind, state, link='pipeline', **data):
        value = request(NOTE + '-later' if kind == 'shortnote' else kind + '-invented', kind=kind)
        result = note['data']['result']
        links = {
            'pipeline': {'pipeline': {'note_task_id': NOTE, 'note_result_hash': digest(result)}},
            'automation_parent': {'automation_parent': {'task_id': NOTE, 'result_hash': digest(result),
                                                       'purpose': 'revision'}},
            'note': {'note': result},
            'note_sources': {'note_sources': [{'task_id': NOTE, 'result_hash': digest(result)}]},
            'attachment': {},
            'selected_inputs': {'selected_inputs': [{**result['artifacts'][0], 'release_tag': 'outreach-task-' + NOTE}]},
            'thread_inputs': {},
            'malformed': {},
        }
        if link == 'thread_inputs':
            data['thread_inputs'] = links['selected_inputs']
        row = ledger.tasks.add({**value, 'inputs': links[link]})
        return ledger.tasks.update(row['id'], row['revision'], state, data)

    def refused(self, ledger, value, message, *, config=None):
        before = list(ledger.tasks.db.iterdump())
        with self.assertRaisesRegex(ValueError, message):
            shortnote_reopen.ingest(ledger, value, KEY, config=config)
        self.assertEqual(list(ledger.tasks.db.iterdump()), before)

    def bounce(self, tasks, row, reason):
        result = {'task_id': row['id'], 'outcome': 'completed', 'formalization_gaps': [],
                  'value_assessment': {'verdict': 'incremental', 'reasons': 'Synthetic check.'},
                  'artifacts': [{'name': 'metadata.json', 'sha256': hashlib.sha256(b'invented').hexdigest()}]}
        row = tasks.update(row['id'], row['revision'], 'awaiting-review', {'result': result})
        return tasks.verdict(control.sign_review({
            'binding': tasks.review_binding(row), 'reviewer': 'local-claude-loop',
            'verdict': 'BOUNCE', 'reason': reason, 'evidence_ref': 'invented:review',
        }, KEY), KEY)

    def exhausted_note(self):
        use_fixture_workflow_revisions(self)
        ledger = self.ledger()
        tasks = ledger.tasks
        (ledger.folder / 'tables').mkdir()
        for name in ('contacts', 'refusals'):
            (ledger.folder / 'tables' / (name + '.json')).write_text(canonical({name: []}))
        config = test_config()
        config['automation']['max_revisions'] = 3

        def tick():
            automation.reconcile(ledger, config, ledger.folder, revision='b' * 40)

        row = tasks.add({**request(NOTE, kind='shortnote'), 'inputs': {'review_revisions': 3}})
        note = self.bounce(tasks, row, '1. Correct the attribution.')
        return ledger, note, config, tick

    def test_exhausted_bounce_gets_one_revision_per_signed_reopen(self):
        ledger, note, config, tick = self.exhausted_note()
        tasks = ledger.tasks
        original = note['data']['review']
        tick()
        self.assertEqual(tasks.all(), [note])
        value = envelope(note)
        with patch('managed.publication.download') as download, \
             patch.object(ledger.releases, 'send_journal_assets') as inventory:
            shortnote_reopen.ingest(ledger, value, KEY, config=config)
            download.assert_not_called()
            inventory.assert_not_called()
        reopened = tasks.get(NOTE)
        self.assertEqual(reopened['state'], 'bounced')
        self.assertEqual(reopened['revision'], note['revision'] + 1)
        review = reopened['data']['review']
        for key in ('verdict', 'reason', 'reviewer', 'binding', 'evidence_ref'):
            self.assertEqual(review[key], original[key])
        self.assertEqual(review['operator_reopen'], digest(value))
        self.assertEqual(review['operator_reason'], REASON)
        self.assertNotIn('signature', review)
        self.assertEqual(review['signed_review_hash'], digest(original))
        self.assertEqual(dict(tasks.db.execute('SELECT id,payload FROM control_events')),
                         {digest(original): canonical(original), digest(value): canonical(value)})
        self.assertFalse(tasks.db.execute(
            "SELECT 1 FROM pipeline_state WHERE key LIKE 'shortnote-reopen-artifacts:%'").fetchone())
        self.refused(ledger, envelope(reopened), 'already reopened', config=config)
        before = list(tasks.db.iterdump())
        shortnote_reopen.ingest(ledger, value, KEY)
        shortnote_reopen.ingest(ledger, value, KEY, config={'automation': {'max_revisions': 10}})
        self.assertEqual(list(tasks.db.iterdump()), before)

        tick()
        tick()
        parent, child = tasks.all()
        self.assertEqual(parent['state'], 'revising')
        self.assertEqual(parent['data']['continuation_id'], child['id'])
        self.assertEqual(child['state'], 'queued')
        inputs = child['request']['inputs']
        self.assertEqual(inputs['automation_parent'], {'purpose': 'revision', 'task_id': NOTE,
                                                      'result_hash': digest(note['data']['result'])})
        self.assertEqual(inputs['review_revisions'], 4)
        self.assertEqual(inputs['previous_result'], note['data']['result'])
        self.assertEqual(inputs['review_feedback']['reason'],
                         'Operator request\n2. ' + REASON + '\n\nReview\n' + original['reason'])
        self.assertNotIn('operator_reason', inputs['review_feedback'])
        self.assertEqual(automation.parent_gate(child['request'], tasks), [parent])
        self.assertIn(note_revisions.OWN_UPSTREAM_CREDIT_INSTRUCTION, control.task_prompt(child))
        second = self.bounce(tasks, child, '2. Correct the cross-reference.')
        shortnote_reopen.ingest(ledger, value, KEY)
        tick()
        self.assertEqual(tasks.all(), [parent, second])
        self.assertNotIn('operator_reopen', second['data']['review'])

        instructions = '1. Check the reference.\n1. Correct the caption.'
        shortnote_reopen.ingest(ledger, envelope(second, reason=instructions), KEY, config=config)
        tick()
        tick()
        _, previous, last = tasks.all()
        self.assertEqual(previous['data']['continuation_id'], last['id'])
        self.assertEqual(last['request']['inputs']['review_revisions'], 5)
        self.assertEqual(previous['data']['review']['operator_reason'], instructions)
        self.assertEqual(last['request']['inputs']['review_feedback']['reason'],
                         'Operator request\n3. Check the reference.\n4. Correct the caption.\n\nReview\n'
                         '2. Correct the cross-reference.')

    def test_operator_feedback_requires_separate_self_audit_entries(self):
        cases = Path(__file__).resolve().parents[2] / 'rust/parity/shortnote_reopen_feedback.json'
        for case in json.loads(cases.read_text()):
            with self.subTest(review=case['review'], operator=case['operator']):
                if 'error' in case:
                    with self.assertRaises(ValueError) as error:
                        shortnote_reopen.native('reason', reason=case['operator'])
                    self.assertEqual(str(error.exception), case['error'])
                    continue
                self.assertEqual(re.findall(r'(?<!\S)(\d+)\.\s', case['review']), case['review_items'])
                shortnote_reopen.native('reason', reason=case['operator'])
                review = {'verdict': 'BOUNCE', 'reason': case['review'],
                          'operator_reopen': 'invented-event', 'operator_reason': case['operator']}
                feedback = shortnote_reopen.native('feedback', review=review)
                self.assertEqual(feedback['reason'], case['expected'])
                self.assertNotIn('operator_reason', feedback)
                audits = [{'check': 'feedback ' + number, 'status': 'pass', 'note': 'note.tex:12'}
                          for number in case['review_items']]
                item = {'request': {'kind': 'shortnote', 'inputs': {'review_feedback': feedback}},
                        'result': {'self_audit': audits}}
                total = len(audits) + len(case['operator_items'])
                with patch('managed.registry.people', return_value=[]):
                    for number in case['operator_items']:
                        row = control.review_digest({'reviews': [item]})['items'][0]
                        self.assertEqual(row['feedback'], f'feedback {len(audits)}/{total}')
                        self.assertIn(f'feedback unresolved: {total - len(audits)}/{total}', row['risk_flags'])
                        audits.append({'check': 'feedback ' + number, 'status': 'pass', 'note': 'note.tex:24'})
                    row = control.review_digest({'reviews': [item]})['items'][0]
                    self.assertEqual(row['feedback'], f'feedback {total}/{total}')
                    self.assertEqual(row['risk_flags'], [])

    def test_mid_line_references_are_rejected_before_staging_and_on_ingest(self):
        ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3})
        ledger.save(force=True)
        for reason in ('Correct Lemma 4. Its proof omits a case. See item 1. above.',
                       'Check Lemma 4.',
                       '1. Check the abstract.\n2. See item 1. above.',
                       'See Lemma ٤.\tCheck its proof.', '1. 2. Adjacent items.'):
            with self.subTest(reason=reason), patch.object(control, 'load_config', return_value=test_config()), \
                 patch.object(control, 'Releases', return_value=ledger.releases), \
                 patch.object(control, 'review_key') as key, patch.object(control, 'stage') as stage:
                with self.assertRaises(ValueError) as error:
                    control.main(['shortnote-reopen', '--task', NOTE, '--reason', reason])
                self.assertEqual(str(error.exception), MID_LINE_ERROR)
                key.assert_not_called()
                stage.assert_not_called()
                signed = envelope(note, reason=reason)
                before = list(ledger.tasks.db.iterdump())
                with self.assertRaises(ValueError) as error:
                    shortnote_reopen.ingest(ledger, signed, KEY, config=BOUNCE_CONFIG)
                self.assertEqual(str(error.exception), MID_LINE_ERROR)
                self.assertEqual(list(ledger.tasks.db.iterdump()), before)

                # An event accepted before the validation rule still replays unchanged.
                ledger.tasks.db.execute('INSERT INTO control_events VALUES(?,?)', (digest(signed), canonical(signed)))
                before = list(ledger.tasks.db.iterdump())
                shortnote_reopen.ingest(ledger, signed, KEY)
                self.assertEqual(list(ledger.tasks.db.iterdump()), before)

    def test_reopened_child_pass_with_questions_continues_after_answer(self):
        ledger, note, config, tick = self.exhausted_note()
        tasks = ledger.tasks
        reason = '  7. Correct Lemma 4, its proof omits a case.\r\n\t7. See item 1 above. Keep π and Lemma 2.1.'
        ledger.save(force=True)
        ledger.releases.ensure = lambda: None
        with patch.object(control, 'Releases', return_value=ledger.releases), \
             patch.object(control, 'load_config', return_value=config), \
             patch.object(control, 'review_key', return_value=KEY), redirect_stdout(io.StringIO()) as output:
            control.main(['shortnote-reopen', '--task', NOTE, '--reason', reason])
        receipt = json.loads(output.getvalue())
        signed = envelope(note, reason=reason)
        self.assertEqual(receipt['sha256'], digest(signed))
        self.assertEqual(ledger.releases.assets[receipt['asset']], canonical(signed).encode())
        self.assertEqual(receipt['writer_reason'], 'Operator request\n'
                         '  2. Correct Lemma 4, its proof omits a case.\r\n\t3. See item 1 above. Keep π and Lemma 2.1.'
                         '\n\nReview\n1. Correct the attribution.')
        self.assertEqual(ledger.ingest(KEY, config=config), [])
        tick()
        parent, child = tasks.all()
        self.assertEqual(child['request']['inputs']['review_feedback']['reason'], receipt['writer_reason'])
        self.assertEqual(child['request']['inputs']['review_revisions'], 4)
        result = {'task_id': child['id'], 'outcome': 'needs-decision', 'artifacts': [],
                  'routing': {'questions': [{'id': 'scope', 'question': 'Include the synthetic example?'}]}}
        child = tasks.update(child['id'], child['revision'], 'awaiting-review', {'result': result})
        child = tasks.verdict(control.sign_review({
            'binding': tasks.review_binding(child), 'reviewer': 'local-claude-loop', 'verdict': 'PASS',
            'reason': 'The question is warranted.', 'evidence_ref': 'invented:review',
        }, KEY), KEY)
        self.assertNotIn('operator_reopen', child['data']['review'])
        self.assertEqual(automation.approved_route(child), 'awaiting-user')
        tasks.update(child['id'], child['revision'], 'awaiting-user', child['data'])
        tick()
        self.assertEqual(len(tasks.all()), 2)
        decision = control.sign_review({
            'schema_version': 1, 'task_id': child['id'], 'result_hash': digest(result),
            'reviewer': 'local-claude-loop', 'answers': {'scope': 'Include it.'}, 'evidence_ref': 'invented:answer',
        }, KEY)
        self.assertEqual(tasks.decision(decision, KEY)['state'], 'decision-recorded')
        tick()
        tick()
        _, answered, continuation = tasks.all()
        inputs = continuation['request']['inputs']
        self.assertEqual(inputs['automation_parent']['purpose'], 'user-answer')
        self.assertEqual(inputs['user_answers'], [decision])
        self.assertEqual(inputs['review_revisions'], 4)
        self.assertEqual(inputs['review_feedback'], child['data']['review'])
        self.assertEqual(automation.parent_gate(continuation['request'], tasks), [answered, parent])
        stopped = self.bounce(tasks, continuation, '1. Verify the synthetic example.')
        tick()
        self.assertEqual(tasks.all(), [parent, answered, stopped])

    def test_bounced_reopen_requires_an_explicit_limit(self):
        for config in (None, {}, {'automation': None}, {'automation': {}}, {'automation': {'max_revisions': None}}):
            with self.subTest(config=config):
                ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3})
                self.refused(ledger, envelope(note), r'requires.*automation\.max_revisions', config=config)
        for limit in (0, 11, True, '3'):
            with self.subTest(limit=limit):
                ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3})
                self.refused(ledger, envelope(note), 'Bound review revisions', config={'automation': {'max_revisions': limit}})
        ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3})
        value = envelope(note)
        ledger.releases.assets['shortnote-reopen-' + digest(value) + '.json'] = canonical(value).encode()
        self.assertIn('automation.max_revisions', ledger.ingest(KEY)[0]['error'])
        self.assertEqual(ledger.tasks.get(NOTE), note)
        self.assertEqual(ledger.ingest(KEY, config=BOUNCE_CONFIG), [])
        self.assertEqual(ledger.tasks.get(NOTE)['data']['review']['operator_reopen'], digest(value))

    def test_bounced_staging_and_ingest_use_the_configured_limit(self):
        ledger, note = self.fixture(state='bounced', inputs={'review_revisions': 2},
                                    review={'verdict': 'BOUNCE', 'reason': 'Fix the abstract.'})
        config = test_config()
        config['automation']['max_revisions'] = 2
        ledger.save(force=True)
        ledger.releases.ensure = lambda: None
        with patch.object(control, 'Releases', return_value=ledger.releases), \
             patch.object(control, 'load_config', return_value=config), \
             patch.object(control, 'review_key', return_value=KEY), redirect_stdout(io.StringIO()) as output:
            with patch.dict(config['automation'], max_revisions=None), \
                 self.assertRaisesRegex(ValueError, r'automation\.max_revisions'):
                control.main(['shortnote-reopen', '--task', NOTE, '--reason', REASON])
            self.assertFalse(any(name.startswith('shortnote-reopen-') for name in ledger.releases.assets))
            control.main(['shortnote-reopen', '--task', NOTE, '--reason', REASON])
        receipt = json.loads(output.getvalue())
        self.assertEqual(receipt['writer_reason'], 'Operator request\n1. ' + REASON + '\n\nReview\nFix the abstract.')
        asset = receipt['asset']
        self.assertEqual(json.loads(ledger.releases.assets[asset]), envelope(note))
        self.assertEqual(ledger.tasks.get(NOTE), note)
        self.assertIn('not exhausted', ledger.ingest(KEY, config={'automation': {'max_revisions': 3}})[0]['error'])
        self.assertEqual(ledger.tasks.get(NOTE), note)
        self.assertEqual(ledger.ingest(KEY, config=config), [])
        self.assertEqual(ledger.tasks.get(NOTE)['data']['review']['operator_reopen'], digest(envelope(note)))

    def test_refuses_ineligible_bounces_and_stale_reopens(self):
        for count, changes, error in (
                (2, {}, 'not exhausted'),
                (3, {'continuation_id': 'shortnote-invented-later'}, 'continuation'),
                (3, {'kind': 'research'}, 'short note'),
                (3, {'thread_inputs': {'review_revisions': 2}}, 'not exhausted'),
                (3, {'review': {'verdict': 'PASS'}}, 'BOUNCE')):
            with self.subTest(count=count, changes=changes):
                ledger, note = self.fixture(state='bounced', verdict='BOUNCE',
                                            inputs={'review_revisions': count}, **changes)
                self.refused(ledger, envelope(note), error, config=BOUNCE_CONFIG)
        ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3})
        for change in ({'revision': 0}, {'result_hash': '0' * 64}, {'request_hash': '0' * 64}):
            self.refused(ledger, envelope(note, **change), 'request, revision or result changed', config=BOUNCE_CONFIG)
        self.refused(ledger, envelope(note, reason='é' * 301), 'reason of 1 to 300', config=BOUNCE_CONFIG)
        self.refused(ledger, {**envelope(note), 'reason': 'Edited after signing'}, 'signature', config=BOUNCE_CONFIG)
        shortnote_reopen.ingest(ledger, envelope(note, reason='é' * 300), KEY, config=BOUNCE_CONFIG)
        self.assertEqual(ledger.tasks.get(NOTE)['data']['review']['operator_reason'], 'é' * 300)

    def test_bounced_reopen_refuses_downstream_evidence_without_changing_it(self):
        for data, linked, error in (
                ({'doi': '10.5555/invented'}, None, 'public record or DOI'),
                ({'publication_loop': {'phase': 'queued'}}, None, 'publication'),
                ({'publication_loop': {'phase': 'pending'}}, None, 'Mathesis or publication evidence'),
                ({'mathesis_delivery': {'phase': 'ready'}}, None, 'Mathesis or publication evidence'),
                ({'draft_intent': {'key': 'invented'}}, None, 'mail delivery evidence'),
                ({'draft_receipt': {'remote_id': 'invented'}}, None, 'mail delivery evidence'),
                ({'draft_revision_intent': {'key': 'invented'}}, None, 'mail delivery evidence'),
                ({'sent_receipt': {'remote_id': 'invented'}}, None, 'mail delivery evidence'),
                ({'note_chain': {'phase': 'pending'}}, None, 'Mathesis delivery has already started'),
                ({'successor': NOTE + '-later'}, None, 'no longer the head'),
                ({}, ('shortnote', 'queued', 'automation_parent'), 'no longer the head'),
                ({}, ('mathesis', 'queued', 'pipeline'), 'linked Mathesis task'),
                ({}, ('firstcontact', 'verified', 'note_sources'), 'linked mail'),
                ({}, ('reply', 'awaiting-mailbox', 'attachment'), 'linked mail')):
            with self.subTest(data=data, linked=linked):
                ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3}, **data)
                if linked:
                    packet = {'attachments': [ATTACHMENT]} if linked[2] == 'attachment' else {}
                    self.add_linked(ledger, note, *linked, result={'packet': packet})
                self.refused(ledger, envelope(note), error, config=BOUNCE_CONFIG)

        for source in ('attempts', 'items', 'send-journal-quarantine', 'send-journal-resolved'):
            with self.subTest(source=source):
                ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3})
                db = ledger.tasks.db
                # Isolate the two projections so an item cannot mask a missed attempt.
                if source == 'attempts':
                    db.execute('CREATE TABLE attempts(item TEXT PRIMARY KEY, status TEXT)')
                    db.execute("INSERT INTO attempts VALUES(?, 'not-sent')", (NOTE,))
                elif source == 'items':
                    db.execute('CREATE TABLE items(id TEXT PRIMARY KEY, state TEXT)')
                    db.execute("INSERT INTO items VALUES(?, 'sending')", (NOTE,))
                else:
                    payload = {'task_id': NOTE, 'asset': {'name': 'send-journal-invented.json'}}
                    db.execute('INSERT INTO pipeline_state VALUES(?,?)', (source + ':invented', canonical(payload)))
                self.refused(ledger, envelope(note), 'mail delivery evidence', config=BOUNCE_CONFIG)

        ledger, note = self.fixture(state='bounced', verdict='BOUNCE', inputs={'review_revisions': 3})
        selection = {'package_id': note['data']['result']['artifacts'][0]['sha256'], 'decisions': {}}
        ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                ('publication-selection:invented', canonical(selection)))
        self.refused(ledger, envelope(note), 'publication selection', config=BOUNCE_CONFIG)

    def test_refuses_ineligible_note_and_stale_or_invalid_envelope(self):
        for changes in ({'kind': 'research'}, {'state': 'approved'}, {'verdict': 'HOLD'}):
            with self.subTest(changes=changes):
                ledger, note = self.fixture(**changes)
                self.refused(ledger, envelope(note), 'handoff-ready short note with PASS')
        ledger, note = self.fixture()
        for reason in (' ', '\u001c\u001d\u001e\u001f', 'é' * 301):
            self.refused(ledger, envelope(note, reason=reason), 'reason of 1 to 300')
        for change in ({'revision': 0}, {'result_hash': '0' * 64}, {'request_hash': '0' * 64}):
            self.refused(ledger, envelope(note, **change), 'request, revision or result changed')
        self.refused(ledger, {**envelope(note), 'reason': 'Edited after signing'}, 'signature')

    def test_refuses_successor(self):
        for data in ({'continuation_id': 'shortnote-invented-later'}, {}):
            ledger, note = self.fixture(**data)
            if not data:
                successor = request('shortnote-invented-later', kind='shortnote')
                successor['inputs'] = {'automation_parent': {
                    'task_id': NOTE, 'result_hash': digest(note['data']['result']), 'purpose': 'revision'}}
                ledger.tasks.add(successor)
            self.refused(ledger, envelope(note), 'no longer the head')

    def test_refuses_verified_or_started_mathesis_and_publication_evidence(self):
        for state, data in (
            ('verified', {}), ('handoff-ready', {'mathesis_delivery': {'phase': 'pending'}}),
            ('handoff-ready', {'mathesis_delivery': {'phase': 'conflict'}}),
            ('handoff-ready', {'mathesis_delivery': {'phase': 'delivered'}}),
        ):
            with self.subTest(state=state, data=data):
                ledger, note = self.fixture()
                self.add_linked(ledger, note, 'mathesis', state, **data)
                self.refused(ledger, envelope(note), 'Mathesis delivery has already started')
        for data in ({'doi': '10.5555/invented'}, {'publication_receipt': {'id': 'invented'}},
                     {'publication_loop': {'phase': 'queued'}}):
            ledger, note = self.fixture(**data)
            self.refused(ledger, envelope(note), 'public record or DOI|publication has already been queued')

    def test_checks_publication_release_for_exact_revision_at_ingest(self):
        raw = canonical({'id': 'invented-note', 'revision': 2}).encode()
        result = {'artifacts': [{'name': 'metadata.json', 'release_tag': 'outreach-task-' + NOTE,
                                  'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}]}
        ledger, note = self.fixture(result=result)
        release = {'assets': [], 'body': canonical({
            'schema_version': 'short-note-state.v1', 'id': 'invented-note',
            'versions': {'2': {'publication': {'id': 'invented'}, 'doi': '10.5555/invented'}}})}
        ledger.releases.repo = 'invented/fixture'
        def download(_row, name, folder, _remote):
            path = Path(folder) / name
            path.write_bytes(raw)
            return path
        with patch('managed.publication.download', side_effect=download), \
             patch('managed.publication.Publications') as gh:
            gh.return_value.release.return_value = release
            self.refused(ledger, envelope(note), 'public record or DOI')
            gh.return_value.release.assert_called_once_with('short-note-invented-note')
            from managed.publication import notes
            release['body'] = notes.w.INITIAL_NOTES
            release['assets'] = [{'name': notes.request_name({
                'schema_version': 'short-note-request.v1', 'id': 'invented-note',
                'action': 'publish', 'revision': 2})}]
            self.refused(ledger, envelope(note), 'publication has already been queued')

    def test_refuses_mail_delivery_journal_newer_than_the_snapshot(self):
        ledger, note = self.fixture()
        self.add_linked(ledger, note, 'reply', 'awaiting-mailbox')
        ledger.releases.send_journal_assets = lambda: [
            {'name': 'send-journal-invented.json', 'digest': 'sha256:' + 'a' * 64}]
        self.refused(ledger, envelope(note), 'Mail delivery journal needs reconciliation')

    def test_refuses_sent_reply_and_firstcontact_with_exact_reference_or_attachment(self):
        for kind, link in (('firstcontact', 'note_sources'), ('reply', 'attachment')):
            ledger, note = self.fixture()
            attachment = {'name': 'invented.pdf', 'content_b64': base64.b64encode(b'invented note').decode()}
            self.add_linked(ledger, note, kind, 'verified', link, sent_receipt={'remote_id': 'invented'},
                            result={'packet': {'attachments': [attachment]}})
            self.refused(ledger, envelope(note), 'Mail already sent')

    def test_closes_all_three_mathesis_link_shapes(self):
        for link, state in (('pipeline', 'queued'), ('note', 'revising'), ('note_sources', 'awaiting-review')):
            ledger, note = self.fixture()
            data = {} if state == 'queued' else {'cleanup': {'deleted': True}}
            row = self.add_linked(ledger, note, 'mathesis', state, link, **data)
            value = envelope(note)
            shortnote_reopen.ingest(ledger, value, KEY)
            later = ledger.tasks.get(row['id'])
            self.assertEqual(later['state'], 'superseded')
            self.assertEqual(later['data']['reason'], REASON)
            before = list(ledger.tasks.db.iterdump())
            shortnote_reopen.ingest(ledger, value, KEY)
            self.assertEqual(list(ledger.tasks.db.iterdump()), before)

    def test_delivery_sends_no_pending_letter_with_reopened_note(self):
        # Exercise the normal delivery entry point with a reviewed reply.
        from test_automation import AutomationTests, Mailbox

        harness = AutomationTests()
        harness.setUp()
        self.addCleanup(harness.doCleanups)
        self.addCleanup(harness.tearDown)
        ledger = harness.ledger
        tasks = ledger.tasks
        note = tasks.add(request(NOTE, kind='shortnote'))
        result = {'task_id': NOTE, 'outcome': 'completed', 'artifacts': [],
                  'formalization_gaps': [], 'value_assessment': {'verdict': 'incremental', 'reasons': 'Invented example.'}}
        note = tasks.update(NOTE, note['revision'], 'awaiting-review', {'result': result})
        review = control.sign_review({'binding': tasks.review_binding(note), 'reviewer': 'local-claude-loop',
                                       'verdict': 'PASS', 'reason': 'Invented check.', 'evidence_ref': 'invented:review'}, KEY)
        note = tasks.verdict(review, KEY)
        note = tasks.update(NOTE, note['revision'], 'handoff-ready', note['data'])
        reply = harness.add('reply-invented')
        reply_result = harness.result(reply)
        reply_result['note_sources'] = [{'task_id': NOTE, 'result_hash': digest(result)}]
        reply = harness.review(reply, reply_result)
        tasks.update(reply['id'], reply['revision'], 'awaiting-mailbox', reply['data'])
        ledger.releases.send_journal_assets = lambda: []
        shortnote_reopen.ingest(ledger, envelope(note), KEY)
        del ledger.releases.send_journal_assets
        mailbox = Mailbox()
        with patch('managed.control.workflow', return_value=reply['request']['workflow_hash']):
            delivery.advance(ledger, harness.cfg, harness.root, mailbox)
        self.assertEqual(mailbox.calls, [])
        self.assertFalse(tasks.delivery_attempted(reply['id']))
        self.assertIn('exact PASS', tasks.get(reply['id'])['data']['last_error'])

    def test_shared_reopen_cases(self):
        cases = json.loads((Path(__file__).resolve().parents[2] / 'rust/parity/shortnote_reopen.json').read_text())
        for case in cases:
            with self.subTest(case=case['name']):
                inputs = {'problem_id': 'invented-problem'} if case.get('later_problem') else {}
                ledger, note = self.fixture(inputs=inputs, **case.get('note', {}))
                tasks = ledger.tasks
                if inputs:
                    tasks.add({**request(NOTE + '-later', kind='shortnote'), 'inputs': inputs})
                if state := case.get('mathesis_state'):
                    child = self.add_linked(ledger, note, 'mathesis', state, **case.get('mathesis', {}))
                if state := case.get('mail_state'):
                    data = case.get('mail', {}).copy()
                    if case['link'] == 'attachment':
                        data['result'] = {'packet': {'attachments': [ATTACHMENT]}}
                    elif case['link'] == 'malformed':
                        data['result'] = {'packet': {'attachments': [{'content_b64': '?'}]}}
                    mail = self.add_linked(ledger, note, 'reply', state, case['link'], **data)
                    if 'item' in case or 'attempt' in case:
                        Queue(tasks.path, {'reply': mail['request']['workflow_hash']}, connection=tasks.db)
                        tasks.db.execute('INSERT INTO items VALUES(?,?,1,?,?)',
                                         (mail['id'], case.get('item', 'sending'), 'reply', ''))
                    if 'attempt' in case:
                        tasks.db.execute("INSERT INTO attempts VALUES(?,'invented','mail',?,1,1,'','','')",
                                         (mail['id'], case['attempt']))
                if case.get('barrier'):
                    tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('send-journal-quarantine:invented', '{}'))
                if case.get('selection'):
                    tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('publication-selection:invented',
                        canonical({'package_id': note['data']['result']['artifacts'][0]['sha256'],
                                   'decisions': {'doi': '10.5555/invented'}})))
                value = envelope(note)
                if 'error' in case:
                    self.refused(ledger, value, case['error'])
                    if case.get('retryable'):
                        with self.assertRaises(shortnote_reopen.Retryable):
                            shortnote_reopen.ingest(ledger, value, KEY)
                    continue
                plan = shortnote_reopen.preflight(ledger, value, KEY)
                if 'mail_state' in case:
                    self.assertEqual(plan['mail_linked'], case['link'] != 'malformed')
                shortnote_reopen.ingest(ledger, value, KEY)
                self.assertEqual(tasks.get(NOTE)['state'], 'bounced')
                if 'mathesis_after' in case:
                    self.assertEqual(tasks.get(child['id'])['state'], case['mathesis_after'])
                if 'mail_after' in case:
                    self.assertEqual(tasks.get(mail['id'])['state'], case['mail_after'])
                    if case['link'] == 'attachment':
                        with self.assertRaisesRegex(ValueError, 'needs a fresh PASS'):
                            shortnote_reopen.attachment_gate(tasks, data['result']['packet'])

    def test_waits_for_journal_without_consuming_control(self):
        ledger, note = self.fixture()
        self.add_linked(ledger, note, 'reply', 'awaiting-mailbox')
        journal = {'id': 77, 'name': 'send-journal-invented.json', 'digest': 'sha256:' + 'a' * 64}
        value = envelope(note)
        name = 'shortnote-reopen-' + digest(value) + '.json'
        ledger.releases.assets[name] = canonical(value).encode()
        del ledger.releases.send_journal_assets
        for _ in range(3):
            self.assertIn('journal is unavailable', ledger.ingest(KEY)[0]['error'])
        ledger.releases.send_journal_assets = Mock(side_effect=RuntimeError('invented read failure'))
        for _ in range(3):
            self.assertIn('journal is unavailable', ledger.ingest(KEY)[0]['error'])
        ledger.releases.send_journal_assets = lambda: [journal]
        for _ in range(3):
            self.assertIn('needs reconciliation', ledger.ingest(KEY)[0]['error'])
        self.assertEqual(control.ingest_rejections(ledger.tasks), {})
        self.assertEqual(ledger.tasks.get(NOTE)['state'], 'handoff-ready')
        ledger.receipt_input(journal)
        cma = {**journal, 'id': 78, 'name': 'cma-journal-invented.json'}
        ledger.receipt_input(cma)
        self.assertEqual(ledger.ingest(KEY), [])
        self.assertEqual(ledger.tasks.get(NOTE)['state'], 'bounced')
        self.assertIn(control.input_identity(journal), ledger.ingestion_receipts())
        self.assertIn(control.input_identity(cma), ledger.ingestion_receipts())

    def test_inherited_attachment_blocks_send_and_draft_save(self):
        from test_automation import AutomationTests, Mailbox

        for state, route in (('awaiting-mailbox', 'auto'), ('owner-draft', 'owner')):
            with self.subTest(state=state):
                harness = AutomationTests()
                harness.setUp()
                self.addCleanup(harness.doCleanups)
                self.addCleanup(harness.tearDown)
                ledger = harness.ledger
                tasks = ledger.tasks
                note = tasks.add(request(NOTE, kind='shortnote'))
                note = tasks.update(NOTE, note['revision'], 'handoff-ready', {
                    'review': {'verdict': 'PASS'}, 'result': {
                        'artifacts': [{'name': 'note.pdf', 'sha256': hashlib.sha256(b'invented note').hexdigest()}],
                    },
                })
                shortnote_reopen.ingest(ledger, envelope(note), KEY)
                # The new reply did not exist when the note was reopened.
                reply = harness.add('reply-invented', user_decision_ever=route == 'owner')
                result = harness.result(reply, route=route)
                result['packet']['attachments'] = [{**ATTACHMENT, 'media_type': 'application/pdf'}]
                reply = harness.review(reply, result)
                tasks.update(reply['id'], reply['revision'], state, reply['data'])
                mailbox = Mailbox()
                with patch('managed.control.workflow', return_value=reply['request']['workflow_hash']):
                    delivery.advance(ledger, harness.cfg, harness.root, mailbox)
                self.assertEqual((mailbox.calls, mailbox.saved), ([], []))
                self.assertFalse(tasks.delivery_attempted(reply['id']))
                self.assertIn('needs a fresh PASS', tasks.get(reply['id'])['data']['last_error'])

    def test_inherited_attachment_blocks_replacement_draft(self):
        from test_draft_revision import DraftRevisionTests

        harness = DraftRevisionTests()
        harness.setUp()
        self.addCleanup(harness.doCleanups)
        ledger = harness.ledger
        tasks = ledger.tasks
        note = tasks.add(request(NOTE, kind='shortnote'))
        note = tasks.update(NOTE, note['revision'], 'handoff-ready', {
            'review': {'verdict': 'PASS'}, 'result': {'artifacts': [
                {'name': 'note.pdf', 'sha256': hashlib.sha256(b'invented note').hexdigest()},
            ]},
        })
        shortnote_reopen.ingest(ledger, envelope(note), KEY)
        replacement = {**harness.new_packet, 'attachments': [{**ATTACHMENT, 'media_type': 'application/pdf'}]}
        harness.stage(harness.envelope(replacement))
        harness.tick()
        harness.assert_no_writes()
        self.assertIn('needs a fresh PASS', harness.row()['data']['last_error'])

    def test_shared_artifacts_require_a_current_pass(self):
        def artifact(name, raw):
            return {'name': name, 'sha256': hashlib.sha256(raw).hexdigest()}

        lean = b'theorem invented : True := trivial\n'
        pdf = b'invented note'
        obsolete = b'obsolete invented file'
        files = [artifact('note.pdf', pdf), artifact('proof.lean', lean),
                 artifact('obsolete.pdf', obsolete)]
        for relationship, state, shared in (
            ('revision', 'handoff-ready', [artifact('proof.lean', lean), artifact('new.pdf', b'revised')]),
            ('revision', 'approved', [artifact('note.pdf', pdf)]),
            ('other', 'verified', [artifact('shared.pdf', pdf)]),
        ):
            with self.subTest(relationship=relationship, state=state):
                ledger, note = self.fixture(result={'task_id': NOTE, 'artifacts': files})
                shortnote_reopen.ingest(ledger, envelope(note), KEY)
                tasks = ledger.tasks
                inputs = {}
                if relationship == 'revision':
                    inputs['automation_parent'] = {'task_id': NOTE, 'purpose': 'revision',
                                                   'result_hash': digest(note['data']['result'])}
                successor = tasks.add({**request(NOTE + '-later', kind='shortnote'), 'inputs': inputs})
                result = {'task_id': successor['id'], 'outcome': 'completed', 'artifacts': shared,
                          'formalization_gaps': [], 'value_assessment': {'verdict': 'incremental',
                                                                       'reasons': 'Invented check.'}}
                successor = tasks.update(successor['id'], successor['revision'], 'awaiting-review',
                                         {'result': result})
                review = control.sign_review({'binding': tasks.review_binding(successor),
                                              'reviewer': 'local-claude-loop', 'verdict': 'PASS',
                                              'reason': 'Invented check.', 'evidence_ref': 'invented:review'}, KEY)
                successor = tasks.verdict(review, KEY)
                successor = tasks.update(successor['id'], successor['revision'], state, successor['data'])
                raw = lean if shared[0]['name'] == 'proof.lean' else pdf
                packet = {'attachments': [{'name': 'attachment', 'content_b64': base64.b64encode(raw).decode()}]}
                shortnote_reopen.attachment_gate(tasks, packet)
                with self.assertRaisesRegex(ValueError, 'needs a fresh PASS'):
                    shortnote_reopen.attachment_gate(tasks, {'attachments': [
                        {'name': 'obsolete.pdf', 'content_b64': base64.b64encode(obsolete).decode()}]})
                tasks.update(successor['id'], successor['revision'], state,
                             {**successor['data'], 'result': {**result, 'report': 'Changed after review'}})
                with self.assertRaisesRegex(ValueError, 'needs a fresh PASS'):
                    shortnote_reopen.attachment_gate(tasks, packet)

    def test_attachment_gate_skips_native_for_unrelated_hashes(self):
        ledger, note = self.fixture()
        with patch.object(shortnote_reopen, 'native') as native, \
             patch.object(shortnote_reopen, '_attachment') as attachment:
            shortnote_reopen.attachment_gate(ledger.tasks, {'attachments': [ATTACHMENT]})
            native.assert_not_called()
            attachment.assert_not_called()
        shortnote_reopen.ingest(ledger, envelope(note), KEY)
        with patch.object(shortnote_reopen, 'native') as native:
            shortnote_reopen.attachment_gate(ledger.tasks, {'attachments': [
                {'name': 'unrelated.pdf', 'content_b64': base64.b64encode(b'unrelated').decode()}]})
            native.assert_not_called()

    def test_pending_execution_refuses_before_fingerprinting_attachments(self):
        ledger, note = self.fixture()
        self.add_linked(ledger, note, 'reply', 'awaiting-mailbox', 'attachment',
                        result={'packet': {'attachments': [ATTACHMENT]}})
        self.add_linked(ledger, note, 'firstcontact', 'awaiting-mailbox', 'attachment',
                        result={'packet': {'attachments': [ATTACHMENT]}})
        self.add_linked(ledger, note, 'mathesis', 'running', agent_id='invented-agent')
        with patch('managed.note_chain._attachment') as attachment:
            with self.assertRaisesRegex(shortnote_reopen.Retryable, 'execution needs reconciliation'):
                shortnote_reopen.ingest(ledger, envelope(note), KEY)
            attachment.assert_not_called()

    def test_publication_checkpoint_fences_requests_and_drafts(self):
        from managed.publication import notes

        for kind, phase in (('shortnote', 'preparing'), ('mathesis', 'pending')):
            with self.subTest(kind=kind):
                checkpoint = {'publication_loop': {'note_id': 'invented-checkpoint', 'revision': 2, 'phase': phase}}
                ledger, note = self.fixture(**(checkpoint if kind == 'shortnote' else {}))
                if kind == 'mathesis':
                    self.add_linked(ledger, note, kind, 'handoff-ready', cleanup={'deleted': True}, **checkpoint)
                ledger.releases.repo = 'invented/fixture'
                value = envelope(note)
                name = 'shortnote-reopen-' + digest(value) + '.json'
                ledger.releases.assets[name] = canonical(value).encode()
                with patch('managed.publication.Publications') as gh:
                    read = gh.return_value.release
                    read.side_effect = RuntimeError('invented release failure')
                    for _ in range(3):
                        self.assertIn('publication evidence is unavailable', ledger.ingest(KEY)[0]['error'])
                    self.assertEqual(control.ingest_rejections(ledger.tasks), {})
                    read.side_effect = None
                    read.return_value = {'assets': [], 'body': canonical({
                        'schema_version': 'short-note-state.v1', 'id': 'invented-checkpoint',
                        'versions': {'2': {'record_id': 77}}})}
                    self.refused(ledger, value, 'public record or DOI')
                    read.assert_called_with('short-note-invented-checkpoint')
                    read.return_value = {'id': 77, 'body': notes.w.INITIAL_NOTES, 'assets': []}
                    gh.return_value.run.return_value = canonical([[], [{'name': notes.request_name({
                        'schema_version': 'short-note-request.v1', 'id': 'invented-checkpoint',
                        'action': 'publish', 'revision': 2})}]]).encode()
                    self.refused(ledger, value, 'publication has already been queued')
                    read.return_value = None
                    self.assertEqual(ledger.ingest(KEY), [])
