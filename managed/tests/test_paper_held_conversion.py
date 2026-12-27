"""Synthetic coordinator conversion and Graph follow-up checks."""
import base64
from contextlib import contextmanager
import copy
from email import policy as email_policy
from email.parser import BytesParser
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fixture_config import use_example_config
from managed import automation, control, delivery, local_run, mailbox, paper_held, registry, thread_staging
from managed.queue import GateError, Queue, canonical, digest
from managed.control import sign_review
from test_automation import Mailbox
from test_tasks import CMA, Releases, request, use_fixture_workflow_revisions

FIXTURE = json.loads((Path(__file__).resolve().parents[2] /
                      'rust/parity/paper_held_conversion.json').read_text())
SUPERSESSION = json.loads((Path(__file__).resolve().parents[2] /
                           'rust/parity/paper_held_supersession.json').read_text())
CC_HISTORY = json.loads((Path(__file__).resolve().parents[2] /
                         'rust/parity/paper_held_cc_history.json').read_text())


def addr(address):
    return {'emailAddress': {'address': address}}


class PaperHeldConversionTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        use_example_config()

    def fixture_ledger(self, tables=FIXTURE['tables']):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        (root / 'tables').mkdir()
        for name, table in tables.items():
            self.write_table(root, name, table)
        ledger = control.Ledger(Releases(), root)
        self.addCleanup(ledger.tasks.close)
        config = copy.deepcopy(FIXTURE['config'])
        config.update(paused=False, max_active=0, agent_template={})
        config['automation']['automatic_mail'] = True
        return root, ledger, config

    def write_table(self, root, name, data):
        (root / 'tables' / (name + '.json')).write_text(json.dumps(data))

    def held(self, ledger, task_id, inputs=None):
        value = request(task_id, 'invented-briar', 'firstcontact')
        value['inputs'] = copy.deepcopy(FIXTURE['inputs'] if inputs is None else inputs)
        row = ledger.tasks.add(value)
        return ledger.tasks.update(row['id'], row['revision'], 'held',
                                   {'reason': 'paper-author-already-contacted',
                                    'excluded_contact_ids': ['invented-alden']})

    def tick(self, root, ledger, config, box=None):
        with patch.object(control, 'ROOT', root):
            control.advance(ledger, CMA(), config, root, revision='b' * 40, mailbox=box)

    def staged_reply(self, root, ledger, config, inputs=None):
        self.held(ledger, 'invented-held', inputs)
        self.tick(root, ledger, config)
        return next(row for row in ledger.tasks.all() if row['kind'] == 'reply'
                    and row['request']['inputs']['converted_firstcontact']['task_id'] == 'invented-held')

    def reviewed_reply(self, root, ledger, config, row=None, *, resolved=None):
        if row is None:
            inputs = copy.deepcopy(FIXTURE['inputs'])
            del inputs['pipeline']
            row = self.staged_reply(root, ledger, config, inputs)
        planned = row['request']['inputs']['converted_firstcontact']
        packet = dict(schema_version=1, kind='reply', sender='sender@example.org',
                      to=planned['to'], cc=planned['cc'], problem_ids=['invented-reviewed-problem'], attachments=[],
                      subject='An invented identity', body='An invented proof.',
                      thread_id='invented-graph', latest_inbound_message_id='<invented-older@example.org>',
                      user_decision_ever=False)
        data = {}
        if resolved is not None:
            data['thread_inputs'] = resolved
            packet.update(sender='sender@example.invalid', thread_id=resolved['thread_id'],
                          latest_inbound_message_id=resolved['latest_inbound_message_id'])
        result = dict(schema_version=1, task_id=row['id'], outcome='completed',
                      report='Checked the invented identity.', packet=packet, artifacts=[],
                      routing={'mail': 'auto', 'questions': [], 'independent_submission': None})
        row = ledger.tasks.update(row['id'], row['revision'], 'awaiting-review', {**data, 'result': result})
        review = dict(binding=ledger.tasks.review_binding(row), reviewer='local-claude-loop', verdict='PASS',
                      reason='Checked the invented proof.', evidence_ref='fixture:invented-review')
        ledger.tasks.verdict(sign_review(review, 'invented-key', kind='reply'), 'invented-key')
        self.tick(root, ledger, config)
        row = ledger.tasks.get(row['id'])
        self.assertEqual(row['state'], 'awaiting-mailbox', row['data'])
        box = Mailbox()
        preflight = box.preflight
        box.preflight = Mock(side_effect=lambda p, req: {
            **preflight(p, req),
            'recipient_exception': {'basis': 'converted-firstcontact', 'added': planned['cc'],
                                    'replaced': [], 'internet_message_id': p['latest_inbound_message_id']},
        })
        return row, box

    def test_supersedes_all_duplicates_and_reuses_verified_successor(self):
        root, ledger, config = self.fixture_ledger()
        older = self.held(ledger, 'invented-older-hold')
        another_inputs = copy.deepcopy(FIXTURE['inputs'])
        another_inputs['excluded_recipients'][0]['thread_ids'] = ['invented-newer']
        self.held(ledger, 'invented-concurrent-hold', another_inputs)
        self.tick(root, ledger, config)
        rows = ledger.tasks.all()
        reply = rows[-1]
        self.assertEqual(len(rows), 3)
        for predecessor in rows[:2]:
            self.assertEqual(predecessor['state'], 'superseded')
            self.assertEqual(predecessor['data']['successor'], reply['id'])
        ledger.tasks.update(reply['id'], reply['revision'], 'verified',
                            {**reply['data'], 'sent_receipt': {'synthetic': True}})
        late = self.held(ledger, 'invented-late-hold', another_inputs)
        self.tick(root, ledger, config)
        self.assertEqual(len([row for row in ledger.tasks.all() if row['kind'] == 'reply']), 1)
        self.assertEqual(ledger.tasks.get(late['id'])['data']['successor'], reply['id'])
        self.assertEqual(ledger.tasks.get(older['id'])['data']['successor'], reply['id'])

    def test_malformed_row_is_recorded_once_and_batch_continues(self):
        root, ledger, config = self.fixture_ledger()
        inputs = copy.deepcopy(FIXTURE['inputs'])
        inputs['pipeline'] = {'note_task_id': 'invented-malformed-note'}
        inputs['result'] = {'id': 'invented-malformed-result'}
        inputs['recipient_emails'].append('invalid-address')
        bad = self.held(ledger, 'invented-malformed-hold', inputs)
        self.held(ledger, 'invented-valid-hold')
        self.tick(root, ledger, config)
        failed = ledger.tasks.get(bad['id'])
        self.assertEqual(failed['state'], 'held')
        self.assertEqual(failed['data']['paper_held_conversion'], 'row-error: Use a bare email address')
        self.assertEqual(len([row for row in ledger.tasks.all() if row['kind'] == 'reply']), 1)
        self.tick(root, ledger, config)
        self.assertEqual(ledger.tasks.get(bad['id']), failed)

    def test_pending_send_defers_conversion_then_added_recipients_are_reserved(self):
        root, ledger, config = self.fixture_ledger()
        inputs = copy.deepcopy(FIXTURE['inputs'])
        del inputs['pipeline']
        held = self.held(ledger, 'invented-pending-hold', inputs)
        queue = Queue(ledger.tasks.path, {'firstcontact': control.workflow('firstcontact')},
                      connection=ledger.tasks.db)
        packet = dict(schema_version=1, kind='firstcontact', sender='sender@example.org',
                      to=['briar@example.org'], cc=[], subject='Invented pending letter', body='Invented content.',
                      problem_ids=['invented-other-result'], attachments=[])
        queue.add('invented-attempt', packet)
        ledger.tasks.db.execute(
            "INSERT INTO attempts(item,key,transport,status,calls,policy_revision,authority)"
            " VALUES(?,?,?,'unknown',1,1,?)",
            ('invented-attempt', 'invented-key', 'microsoft-graph', canonical({})))
        self.tick(root, ledger, config)
        self.assertEqual(ledger.tasks.get(held['id'])['data']['paper_held_conversion'], 'pending-send')
        self.assertEqual(len(ledger.tasks.all()), 1)
        ledger.tasks.db.execute("UPDATE attempts SET status='rejected' WHERE item='invented-attempt'")
        self.tick(root, ledger, config)
        superseded = ledger.tasks.get(held['id'])
        self.assertEqual(superseded['state'], 'superseded')
        row, box = self.reviewed_reply(root, ledger, config, ledger.tasks.get(superseded['data']['successor']))
        delivery.advance(ledger, config, root, box)
        self.assertEqual(len(box.calls), 1, ledger.tasks.get(row['id'])['data'])
        tokens = {key for key, in ledger.tasks.db.execute('SELECT token FROM reservations WHERE item=?', (row['id'],))}
        for name in ('briar', 'celyn'):
            self.assertIn(digest(['firstcontact-scholar', 'invented-' + name]), tokens)
            self.assertIn(digest(['firstcontact', name + '@example.org', 'invented-result']), tokens)
            self.assertIn(digest(['firstcontact', name + '@example.org', 'invented-reviewed-problem']), tokens)
        self.assertNotIn(digest(['firstcontact-scholar', 'invented-alden']), tokens)

    def test_delivery_holds_exact_review_on_new_recipient_boundaries(self):
        refusal = 'table-3-refusal-or-stop-boundary'
        for reason, allows_replies in (
            (refusal, True), (refusal, False), ('excluded-region-mainland-china', False),
            ('undeliverable-address', False), ('superseded-address', False),
            ('home-domain', False), ('owner-controlled', False),
        ):
            with self.subTest(reason=reason, allows_replies=allows_replies):
                root, ledger, config = self.fixture_ledger()
                row, box = self.reviewed_reply(root, ledger, config)
                if reason == refusal:
                    self.write_table(root, 'refusals', {'refusals': [
                        {'id': 'invented-refusal', 'active': True, 'emails': ['briar@example.org'],
                         'allows_replies': allows_replies, 'scope': 'collaboration'}]})
                elif reason == 'excluded-region-mainland-china':
                    self.write_table(root, 'decisions', {'firstcontact_excluded_regions': {
                        'domain_suffixes': ['example.org']}})
                elif reason in ('undeliverable-address', 'superseded-address'):
                    contacts = copy.deepcopy(FIXTURE['tables']['contacts'])
                    key = reason.replace('-', '_') + 'es'
                    contacts['contacts'][1]['hub'] = {key: [{'email': 'briar@example.org',
                                                             'current': 'invented-briar-new@example.org'}]}
                    self.write_table(root, 'contacts', contacts)
                elif reason == 'home-domain':
                    config['mailbox'] = {'home_domains': ['example.org']}
                else:
                    self.write_table(root, 'decisions', {'owner_controlled_threads': ['Briar Rowan']})
                delivery.advance(ledger, config, root, box)
                parked = ledger.tasks.get(row['id'])
                self.assertEqual(parked['state'], 'held', parked['data'])
                self.assertEqual(parked['data']['hold_reason'], 'Paper-held recipient briar@example.org: ' + reason)
                self.assertEqual(parked['data']['result'], row['data']['result'])
                self.assertEqual(parked['data']['review'], row['data']['review'])
                self.assertEqual(box.calls + box.saved, [])

    def test_hold_mode_parks_approved_conversion_before_mailbox_preflight(self):
        root, ledger, config = self.fixture_ledger()
        row, box = self.reviewed_reply(root, ledger, config)
        config['firstcontact']['paper_held']['mode'] = 'hold'
        delivery.advance(ledger, config, root, box)
        parked = ledger.tasks.get(row['id'])
        self.assertEqual(parked['state'], 'held')
        self.assertEqual(parked['data']['reason'], 'paper-held-mode-hold')
        box.preflight.assert_not_called()
        self.assertEqual(box.calls + box.saved, [])
        config['firstcontact']['paper_held']['mode'] = 'thread-reply'
        delivery.advance(ledger, config, root, box)
        self.assertEqual(ledger.tasks.get(row['id'])['state'], 'awaiting-mailbox')
        self.assertEqual(len(box.calls), 1)

    def test_hold_mode_queued_conversion_resumes_when_reenabled(self):
        root, ledger, config = self.fixture_ledger()
        row = self.staged_reply(root, ledger, config)
        config['max_active'] = 2
        config['firstcontact']['paper_held']['mode'] = 'hold'
        self.tick(root, ledger, config)
        self.assertEqual(ledger.tasks.get(row['id'])['data']['reason'], 'paper-held-mode-hold')
        config['max_active'] = 0
        config['firstcontact']['paper_held']['mode'] = 'thread-reply'
        self.tick(root, ledger, config)
        resumed = ledger.tasks.get(row['id'])
        self.assertEqual(resumed['state'], 'queued')
        self.assertEqual(resumed['request_hash'], row['request_hash'])

    def test_owner_excluded_name_and_address_never_delivered_to_or_cc(self):
        root, ledger, config = self.fixture_ledger()
        threads = copy.deepcopy(FIXTURE['tables']['threads'])
        threads['ownership'] = {'excluded_people': ['Celyn Rowan (CELYN@example.org)']}
        self.write_table(root, 'threads', threads)
        inputs = copy.deepcopy(FIXTURE['inputs'])
        del inputs['pipeline']
        reply = self.staged_reply(root, ledger, config, inputs)
        planned = reply['request']['inputs']['converted_firstcontact']
        self.assertEqual(planned['to'], ['alden@example.org'])
        self.assertEqual(planned['cc'], ['briar@example.org'])
        row, box = self.reviewed_reply(root, ledger, config, reply)
        delivery.advance(ledger, config, root, box)
        self.assertEqual(len(box.calls), 1, ledger.tasks.get(row['id'])['data'])
        packet, _ = box.calls[0]
        self.assertEqual(packet['to'], planned['to'])
        self.assertEqual(packet['cc'], planned['cc'])

    def test_delivery_blocks_new_collaboration_refusal_on_baseline_addressee(self):
        root, ledger, config = self.fixture_ledger()
        row, box = self.reviewed_reply(root, ledger, config)
        self.write_table(root, 'refusals', {'refusals': [
            {'id': 'invented-refusal', 'active': True, 'emails': ['alden@example.org'],
             'scope': 'collaboration', 'allows_replies': True}]})
        delivery.advance(ledger, config, root, box)
        parked = ledger.tasks.get(row['id'])
        self.assertEqual(parked['state'], 'held')
        self.assertEqual(parked['data']['hold_reason'],
                         'Paper-held recipient alden@example.org: table-3-refusal-or-stop-boundary')
        self.assertEqual(parked['data']['review'], row['data']['review'])
        self.assertEqual(box.calls + box.saved, [])

    def test_superseded_unsent_reply_records_each_predecessor_and_replans(self):
        root, ledger, config = self.fixture_ledger()
        self.held(ledger, 'invented-held')
        self.held(ledger, 'invented-duplicate')
        self.tick(root, ledger, config)
        reply = ledger.tasks.get(ledger.tasks.get('invented-held')['data']['successor'])
        sent = {'id': 'invented-older', 'conversationId': 'invented-graph',
                'internetMessageId': '<invented-older@example.org>', 'sentDateTime': '2026-12-01T00:00:00Z'}
        incoming = {'id': 'invented-newer', 'conversationId': 'invented-graph',
                    'internetMessageId': '<invented-newer@example.org>', 'receivedDateTime': '2026-12-10T00:00:00Z'}
        ledger.tasks.update(reply['id'], reply['revision'], 'owner-draft', {
            **reply['data'], 'thread_inputs': {'thread_id': 'invented-graph', 'thread': [sent],
                                              'latest_inbound_message_id': sent['internetMessageId'],
                                              'reply_source_direction': 'outgoing'}})
        successor = ledger.tasks.add(request('invented-inbound', 'invented-alden', 'reply'))
        ledger.tasks.update(successor['id'], successor['revision'], 'queued', {'thread_inputs': {
            'thread_id': 'invented-graph', 'thread': [sent, incoming],
            'latest_inbound_message_id': incoming['internetMessageId']}})
        ledger.tasks.supersede_reply_drafts(successor['id'])
        self.assertEqual(ledger.tasks.get(reply['id'])['state'], 'superseded')
        for task_id in ('invented-held', 'invented-duplicate'):
            self.assertEqual(ledger.tasks.get(task_id)['data']['paper_held_reply_outcome'], 'superseded')
        self.held(ledger, 'invented-late')
        self.tick(root, ledger, config)
        self.assertEqual(ledger.tasks.get('invented-held')['data']['successor'], reply['id'])
        self.assertEqual(ledger.tasks.get('invented-late')['state'], 'held')
        self.assertEqual([row['id'] for row in ledger.tasks.all()
                          if row['kind'] == 'reply' and row['state'] == 'queued'], [successor['id']])
        successor = ledger.tasks.get(successor['id'])
        ledger.tasks.update(successor['id'], successor['revision'], 'no-reply', successor['data'])
        self.tick(root, ledger, config)
        replacement = ledger.tasks.get('invented-held')['data']['successor']
        self.assertNotEqual(replacement, reply['id'])
        self.assertEqual(ledger.tasks.get(replacement)['state'], 'queued')
        for task_id in ('invented-duplicate', 'invented-late'):
            self.assertEqual(ledger.tasks.get(task_id)['data']['successor'], replacement)

    def held_conversion(self, root, ledger, config, **data):
        reply = self.staged_reply(root, ledger, config)
        return ledger.tasks.update(reply['id'], reply['revision'], 'held',
                                   {**reply['data'], 'reason': 'Invented hold', **data})

    def test_shared_cc_history_planning(self):
        for case in CC_HISTORY['planning']:
            with self.subTest(case=case['name']):
                tables = copy.deepcopy(CC_HISTORY['tables'])
                contacts = tables['contacts']['contacts']
                contacts[1].update(case.get('contact', {}))
                if 'alias' in case:
                    contacts.append(case['alias'])
                if 'thread' in case:
                    tables['threads']['lines'].append(case['thread'])
                root, ledger, config = self.fixture_ledger(tables)
                prior = self.held(ledger, 'invented-held', CC_HISTORY['inputs'])
                if 'message' in case:
                    history = {'complete': True, 'messages': [case['message']],
                               'recipient_addresses': {'briar@example.invalid': ['briar@example.invalid',
                                                                                'prior@example.invalid']}}
                    ledger.tasks.update(prior['id'], prior['revision'], 'held',
                                        {**prior['data'], 'mailbox_history': history})
                self.tick(root, ledger, config)
                reply = ledger.tasks.get(ledger.tasks.get(prior['id'])['data']['successor'])
                inputs = reply['request']['inputs']
                plan = inputs['converted_firstcontact']
                self.assertEqual(plan['to'], ['alden@example.invalid'])
                self.assertEqual(plan['author_emails'], ['alden@example.invalid', 'briar@example.invalid',
                                                         'celyn@example.invalid'])
                if 'reason' in case:
                    self.assertEqual(plan['cc'], ['celyn@example.invalid'])
                    self.assertEqual(plan['excluded_cc'], [
                        {'email': 'briar@example.invalid', 'name': 'Briar Vale', 'reason': case['reason']}])
                    self.assertIn('excluded_cc', inputs['instructions'])
                else:
                    self.assertEqual(plan['cc'], CC_HISTORY['inputs']['recipient_emails'])
                    self.assertNotIn('excluded_cc', plan)
                self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])

    def test_shared_cc_history_supersession_after_deferred_staging(self):
        for case in CC_HISTORY['holds']:
            with self.subTest(case=case['name']):
                root, ledger, config = self.fixture_ledger(CC_HISTORY['tables'])
                tasks = ledger.tasks
                prior = self.staged_reply(root, ledger, config, CC_HISTORY['inputs'])
                answer = {'answers': {'credit': 'Keep author order.'}, 'evidence_ref': 'fixture:credit'}
                held = tasks.update(prior['id'], prior['revision'], 'held', {
                    'hold_reason': case['hold_reason'], 'hold_kind': case.get('hold_kind', 'delivery-terminal'),
                    'thread_inputs': {'user_decision_ever': True}, 'carried_user_answers': [answer]})
                before = tasks.all()
                changed = paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=0)
                self.assertEqual(ledger.connector_errors, [])
                if 'reason' not in case:
                    self.assertEqual(changed, [])
                    self.assertEqual(tasks.all(), before)
                    continue
                self.assertEqual(changed, [prior['id']])
                retired = tasks.get(prior['id'])
                self.assertEqual(retired['state'], 'superseded')
                self.assertEqual(retired['request'], held['request'])
                self.assertEqual(retired['data'], {**held['data'], 'reason': 'planned-recipient-history',
                                                   'affected_addresses': ['briar@example.invalid']})
                predecessor = tasks.get('invented-held')
                self.assertEqual(predecessor['data']['successor'], prior['id'])
                self.assertEqual(predecessor['data']['paper_held_reply_outcome'], 'superseded')
                self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=0), [])
                self.tick(root, ledger, config)
                successor = tasks.get(tasks.get(predecessor['id'])['data']['successor'])
                self.assertNotEqual(successor['id'], prior['id'])
                self.assertEqual(successor['state'], 'queued')
                inputs = successor['request']['inputs']
                self.assertEqual(inputs['user_answers'], [answer])
                self.assertIs(inputs['user_decision_ever'], True)
                plan = inputs['converted_firstcontact']
                self.assertEqual(plan['to'], ['alden@example.invalid'])
                self.assertEqual(plan['cc'], ['celyn@example.invalid'])
                self.assertEqual(plan['excluded_cc'], [
                    {'email': 'briar@example.invalid', 'name': 'Briar Vale', 'reason': case['reason']}])
                before = tasks.all()
                self.tick(root, ledger, config)
                self.assertEqual(tasks.all(), before)

    def test_cc_history_preserves_draft_receipts_and_attempts(self):
        for effect in ('draft_intent', 'draft_receipt', 'sent_receipt', 'rejected', 'unknown', 'journal'):
            with self.subTest(effect=effect):
                root, ledger, config = self.fixture_ledger(CC_HISTORY['tables'])
                tasks = ledger.tasks
                reply = self.staged_reply(root, ledger, config, CC_HISTORY['inputs'])
                data = {'hold_reason': CC_HISTORY['holds'][0]['hold_reason'], 'hold_kind': 'delivery-terminal'}
                if effect in ('rejected', 'unknown'):
                    plan = reply['request']['inputs']['converted_firstcontact']
                    queue = Queue(tasks.path, {'reply': control.workflow('reply')}, connection=tasks.db)
                    queue.add(reply['id'], dict(schema_version=1, kind='reply', sender='sender@example.invalid',
                              to=plan['to'], cc=plan['cc'], subject='Invented subject', body='Invented content.',
                              problem_ids=[], attachments=[], thread_id='invented-thread', user_decision_ever=False,
                              latest_inbound_message_id='<anchor@example.invalid>'))
                    tasks.db.execute(
                        'INSERT INTO attempts(item,key,transport,status,calls,policy_revision,authority) '
                        'VALUES(?,?,?,?,1,1,?)', (reply['id'], 'invented-key', 'microsoft-graph', effect, canonical({})))
                elif effect == 'journal':
                    tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (
                        'send-journal-quarantine:invented', canonical({'task_id': reply['id'], 'validated': True})))
                else:
                    data[effect] = {}
                tasks.update(reply['id'], reply['revision'], 'held', data)
                before = tasks.all()
                self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])
                self.assertEqual(tasks.all(), before)
                self.assertEqual(ledger.connector_errors, [])

    def test_cc_history_accumulates_across_reviews_and_grouped_predecessors(self):
        root, ledger, config = self.fixture_ledger(CC_HISTORY['tables'])
        tasks = ledger.tasks
        for task_id in ('invented-held', 'invented-duplicate'):
            self.held(ledger, task_id, CC_HISTORY['inputs'])
        self.tick(root, ledger, config)
        excluded = []
        for address, folder in [('briar@example.invalid', 'sent'), ('celyn@example.invalid', 'inbox')]:
            old = tasks.get(tasks.get('invented-held')['data']['successor'])
            tasks.update(old['id'], old['revision'], 'held', {
                'hold_kind': 'delivery-terminal',
                'hold_reason': f'Paper-held recipient {address}: already-contacted-in-{folder}'})
            self.tick(root, ledger, config)
            fresh = tasks.get(tasks.get('invented-held')['data']['successor'])
            self.assertEqual(tasks.get('invented-duplicate')['data']['successor'], fresh['id'])
            self.assertEqual(fresh['state'], 'queued')
            excluded.append(address)
            plan = fresh['request']['inputs']['converted_firstcontact']
            self.assertEqual(plan['cc'], CC_HISTORY['inputs']['recipient_emails'][len(excluded):])
            self.assertEqual([e['email'] for e in plan['excluded_cc']], excluded)
        snapshot = tasks.all()
        self.tick(root, ledger, config)
        self.assertEqual(tasks.all(), snapshot)

    def test_held_conversion_restages_corrected_plan_once(self):
        for field, replace in (('to', True), ('cc', True), ('cc', False)):
            with self.subTest(field=field, replace=replace):
                root, ledger, config = self.fixture_ledger()
                reply = self.held_conversion(root, ledger, config)
                plan = reply['request']['inputs']['converted_firstcontact']
                old = plan[field][0]
                expected = {key: list(plan[key]) for key in ('to', 'cc')}
                if field == 'to' or not replace:
                    registry.mark_undeliverable(old, 'Synthetic recipient unknown', root)
                if replace:
                    current = 'replacement@example.invalid'
                    name = next(p['name'] for p in registry.people(root) if old in p['emails'])
                    registry.register(current, name, root=root)
                    registry.mark_superseded(old, current, 'https://example.invalid/profile', root)
                    expected[field][0] = current
                else:
                    expected[field].remove(old)
                self.tick(root, ledger, config)
                retired = ledger.tasks.get(reply['id'])
                self.assertEqual(retired['state'], 'superseded')
                self.assertEqual(retired['request'], reply['request'])
                self.assertEqual(retired['data']['reason'], 'planned-address-superseded')
                self.assertEqual(retired['data']['affected_addresses'], [old])
                prior = ledger.tasks.get('invented-held')
                self.assertNotIn('paper_held_reply_outcome', prior['data'])
                replacement = ledger.tasks.get(prior['data']['successor'])
                self.assertNotEqual(replacement['id'], reply['id'])
                self.assertEqual(replacement['state'], 'queued')
                fresh = replacement['request']['inputs']['converted_firstcontact']
                self.assertEqual({key: fresh[key] for key in expected}, expected)
                self.assertEqual(fresh['task_id'], prior['id'])
                self.assertEqual(fresh['pipeline'], plan['pipeline'])
                events = [json.loads(data).get('reason') for data, in ledger.tasks.db.execute(
                    "SELECT data FROM task_events WHERE state='superseded' ORDER BY seq")]
                self.assertIn('planned-address-superseded', events)
                self.assertIn('Paper-held reply ended superseded', events)
                snapshot = ledger.tasks.all()
                self.tick(root, ledger, config)
                self.assertEqual(ledger.tasks.all(), snapshot)

    def test_held_conversion_waits_for_current_to_without_reusing_dead_address(self):
        root, ledger, config = self.fixture_ledger()
        reply = self.held_conversion(root, ledger, config)
        old, = reply['request']['inputs']['converted_firstcontact']['to']
        registry.mark_undeliverable(old, 'Synthetic bounce', root)
        self.tick(root, ledger, config)
        self.assertEqual(ledger.tasks.get(reply['id'])['state'], 'superseded')
        self.assertEqual(ledger.tasks.get('invented-held')['data']['paper_held_reply_outcome'], 'superseded')
        self.assertEqual(len(ledger.tasks.all()), 2)
        current = 'current@example.invalid'
        registry.register(current, FIXTURE['tables']['contacts']['contacts'][0]['name'], root=root)
        registry.mark_superseded(old, current, 'https://example.invalid/profile', root)
        self.tick(root, ledger, config)
        fresh = ledger.tasks.get(ledger.tasks.get('invented-held')['data']['successor'])
        self.assertEqual(fresh['request']['inputs']['converted_firstcontact']['to'], [current])

    def test_restage_carries_decisions_once_even_after_a_deferred_tick(self):
        first = {'evidence_ref': 'fixture:decision-a', 'answers': {'timing': 'Wait for revision two.'}}
        later = {'evidence_ref': 'fixture:decision-b', 'answers': {'credit': 'Keep the agreed order.'}}
        for mode, expected in (('both', [first, later]), ('request-only', [first]), ('carried-only', [later]),
                               ('history-only', []), ('hydrated-history', []), ('packet-history', [])):
            with self.subTest(mode=mode):
                tables = copy.deepcopy(SUPERSESSION['tables'])
                tables['contacts']['contacts'].append(
                    {'id': 'invented-coauthor', 'name': 'Briar Vale', 'email': 'briar@example.invalid'})
                tables['threads']['lines'][0]['user_decision_ever'] = mode == 'history-only'
                root, ledger, config = self.fixture_ledger(tables)
                tasks = ledger.tasks
                inputs = {**SUPERSESSION['inputs'], 'recipient_emails': ['briar@example.invalid']}
                self.held(ledger, 'invented-held', inputs)
                self.held(ledger, 'invented-duplicate', inputs)
                self.tick(root, ledger, config)
                old = tasks.get(tasks.get('invented-held')['data']['successor'])
                if mode in ('both', 'request-only'):
                    with tasks.tx():
                        old = tasks._carry_user_answers(old, [first])
                data = {'reason': 'Invented hold'}
                if mode in ('both', 'carried-only'):
                    data['carried_user_answers'] = [later, dict(later)]
                if mode == 'both':
                    data['carried_user_answers'].append({**first, 'duplicate': True})
                if mode == 'hydrated-history':
                    data['thread_inputs'] = {'user_decision_ever': True}
                if mode == 'packet-history':
                    data['result'] = {'packet': {'user_decision_ever': True}}
                old = tasks.update(old['id'], old['revision'], 'held', data)
                tables['threads']['lines'][0].pop('user_decision_ever')
                self.write_table(root, 'threads', tables['threads'])
                registry.mark_undeliverable('briar@example.invalid', 'Synthetic bounce', root)
                if mode != 'both':
                    paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=0)
                    self.assertEqual(tasks.get(old['id'])['state'], 'superseded')
                    self.assertEqual(len(tasks.all()), 3)
                self.tick(root, ledger, config)
                fresh = tasks.get(tasks.get('invented-held')['data']['successor'])
                self.assertNotEqual(fresh['id'], old['id'])
                self.assertEqual(tasks.get('invented-duplicate')['data']['successor'], fresh['id'])
                self.assertEqual(tasks.get(old['id'])['request'], old['request'])
                self.assertEqual(fresh['state'], 'queued')
                self.assertEqual(fresh['request_hash'], digest(fresh['request']))
                inputs = fresh['request']['inputs']
                self.assertEqual(inputs['converted_firstcontact']['cc'], [])
                self.assertIs(inputs['user_decision_ever'], True)
                self.assertEqual(inputs.get('user_answers', []), expected)
                self.assertEqual(inputs['instructions'].count('Treat those questions as settled'), int(bool(expected)))
                snapshot = tasks.all()
                self.tick(root, ledger, config)
                self.assertEqual(tasks.all(), snapshot)

    def test_failed_restage_rolls_back_answer_transfer_and_predecessor_links(self):
        root, ledger, config = self.fixture_ledger(SUPERSESSION['tables'])
        tasks = ledger.tasks
        prior = self.staged_reply(root, ledger, config, SUPERSESSION['inputs'])
        answer = {'answers': {'timing': 'After the revision.'}, 'evidence_ref': 'fixture:decision'}
        tasks.update(prior['id'], prior['revision'], 'held', {'carried_user_answers': [answer]})
        registry.register('updated@example.invalid', 'Alden Rowan', root=root)
        registry.mark_superseded('old@example.invalid', 'updated@example.invalid', 'https://example.invalid', root)
        paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=0)
        before = tasks.all()
        events = tasks.db.execute('SELECT * FROM task_events ORDER BY seq').fetchall()
        update = tasks._update

        def interrupt_link(task_id, *args, **kwargs):
            update(task_id, *args, **kwargs)
            if task_id == 'invented-held':
                successor = tasks.get(tasks.get(task_id)['data']['successor'])
                self.assertEqual(successor['request']['inputs']['user_answers'], [answer])
                raise RuntimeError('Synthetic interruption')

        with patch.object(tasks, '_update', side_effect=interrupt_link), self.assertRaisesRegex(
                RuntimeError, 'Synthetic interruption'):
            paper_held.convert(ledger, config, root, 'b' * 40)
        self.assertEqual(tasks.all(), before)
        self.assertEqual(tasks.db.execute('SELECT * FROM task_events ORDER BY seq').fetchall(), events)
        self.tick(root, ledger, config)
        successor = tasks.get(tasks.get('invented-held')['data']['successor'])
        self.assertEqual(successor['request']['inputs']['user_answers'], [answer])
        self.assertEqual(len(tasks.all()), len(before) + 1)

    def test_unlinked_answer_continuation_is_not_retired(self):
        root, ledger, config = self.fixture_ledger(SUPERSESSION['tables'])
        tasks = ledger.tasks
        parent = self.staged_reply(root, ledger, config, SUPERSESSION['inputs'])
        answer = {'answers': {'timing': 'After the revision.'}, 'evidence_ref': 'fixture:decision'}
        tasks.update(parent['id'], parent['revision'], 'decision-recorded', {
            'result': {'outcome': 'needs-decision', 'routing': {'mail': 'owner'}}, 'user_decision': answer})
        config['automation']['enabled'] = True
        automation.reconcile(ledger, config, root, revision='b' * 40)
        parent = tasks.get(parent['id'])
        child = tasks.get(parent['data']['continuation_id'])
        self.assertEqual(child['request']['inputs']['user_answers'], [answer])
        self.assertEqual(tasks.get('invented-held')['data']['successor'], parent['id'])
        tasks.update(child['id'], child['revision'], 'held', {'reason': 'Invented hold'})
        registry.mark_undeliverable('old@example.invalid', 'Synthetic bounce', root)
        before = tasks.all()
        self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])
        self.assertEqual(tasks.all(), before)
        automation.parent_gate(child['request'], tasks)

    def restaged_followup(self, *, chain=False, incoming=False, new='new@example.invalid', bounce=False, cc=None):
        root, ledger, config = self.fixture_ledger(SUPERSESSION['tables'])
        inputs = copy.deepcopy(SUPERSESSION['inputs'])
        if cc:
            registry.register(cc, 'Briar Vale', root=root)
            inputs['recipient_emails'].append(cc)
        stale = self.staged_reply(root, ledger, config, inputs)
        ledger.tasks.update(stale['id'], stale['revision'], 'held', {'reason': 'Invented bounce'})
        old, = stale['request']['inputs']['converted_firstcontact']['to']
        registry.mark_undeliverable(old, 'Synthetic bounce', root)
        for current in (['mid@example.invalid'] if chain else []) + [new]:
            registry.register(current, 'Alden Rowan', root=root)
            registry.mark_superseded(old, current, 'https://example.invalid/profile', root)
            old = current
        self.tick(root, ledger, config)
        fresh = ledger.tasks.get(ledger.tasks.get('invented-held')['data']['successor'])
        self.assertNotEqual(fresh['id'], stale['id'])
        self.assertEqual(fresh['request']['inputs']['converted_firstcontact']['to'], [new])
        self.assertEqual(fresh['request']['inputs']['converted_firstcontact']['cc'], [cc] if cc else [])
        messages = [SUPERSESSION['sent']]
        if incoming:
            messages.append(SUPERSESSION['incoming'])
        if bounce:
            messages.append(SUPERSESSION['bounce'])
        box = mailbox.GraphMailbox(Mock(), {'account': 'sender@example.invalid', 'reconciled': True})
        box.verify_owner = Mock(return_value='sender@example.invalid')
        box.conversation_for_message = Mock(return_value='invented-graph')
        box.thread = Mock(return_value=copy.deepcopy(messages))
        box.graph.pages.return_value = SUPERSESSION['bounce']['attachments']
        box.recipient_history = Mock(return_value=[])
        resolved = thread_staging.resolve(fresh, box, ledger, root)
        row, transport = self.reviewed_reply(root, ledger, config, fresh, resolved=resolved)
        # Exercise real Graph preflight through the writer. Only submission is synthetic.
        transport.preflight = box.preflight
        return root, ledger, config, row, transport, box

    def test_reviewed_cc_history_block_restages_without_reusing_review(self):
        cc = 'briar@example.invalid'
        for folder, reason in [('sentitems', 'already-contacted-in-sent'), ('inbox', 'already-contacted-in-inbox')]:
            with self.subTest(folder=folder):
                root, ledger, config, row, transport, box = self.restaged_followup(cc=cc)
                tasks = ledger.tasks
                box.recipient_history.side_effect = lambda who: [
                    {'folder': folder, 'from': addr(cc if folder == 'inbox' else 'sender@example.invalid')}
                ] if who == cc else []
                delivery.advance(ledger, config, root, transport)
                held = tasks.get(row['id'])
                self.assertEqual(held['state'], 'held')
                self.assertEqual(held['data']['hold_kind'], 'delivery-terminal')
                self.assertEqual(held['data']['hold_reason'], f'Paper-held recipient {cc}: {reason}')
                self.assertFalse(tasks.delivery_attempted(row['id']))
                self.assertEqual(transport.calls + transport.saved, [])
                self.tick(root, ledger, config)
                old = tasks.get(row['id'])
                self.assertEqual(old['state'], 'superseded')
                self.assertEqual(old['data']['reason'], 'planned-recipient-history')
                self.assertEqual(old['data']['affected_addresses'], [cc])
                self.assertEqual(old['request'], row['request'])
                self.assertEqual(old['data']['review'], row['data']['review'])
                self.assertEqual(old['data']['result'], row['data']['result'])
                fresh = tasks.get(tasks.get('invented-held')['data']['successor'])
                self.assertEqual(fresh['state'], 'queued')
                self.assertNotIn('review', fresh['data'])
                self.assertNotIn('result', fresh['data'])
                plan = fresh['request']['inputs']['converted_firstcontact']
                self.assertEqual(plan['to'], ['new@example.invalid'])
                self.assertEqual(plan['cc'], [])
                self.assertEqual(plan['excluded_cc'], [{'email': cc, 'name': 'Briar Vale', 'reason': reason}])
                self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])

                # An exclusion never overrides the actual conversation at hydration.
                box.thread.return_value[0]['ccRecipients'] = [addr(cc)]
                with self.assertRaisesRegex(GateError, 'omits a participating paper author'):
                    thread_staging.resolve(fresh, box, ledger, root)
                box.thread.return_value[0]['ccRecipients'] = []
                resolved = thread_staging.resolve(fresh, box, ledger, root)
                reviewed, replacement = self.reviewed_reply(root, ledger, config, fresh, resolved=resolved)
                replacement.preflight = box.preflight
                box.recipient_history.reset_mock()
                delivery.advance(ledger, config, root, replacement)
                box.recipient_history.assert_called_once_with('new@example.invalid')
                self.assertEqual(len(replacement.calls), 1)
                packet, _ = replacement.calls[0]
                self.assertEqual(packet, reviewed['data']['result']['packet'])
                self.assertEqual(packet['to'], ['new@example.invalid'])
                self.assertEqual(packet['cc'], [])
                self.assertEqual(tasks.get(row['id']), old)

    def test_converted_review_keeps_new_mail_and_planned_cc_bounces(self):
        for case in SUPERSESSION['keep_inbound']:
            with self.subTest(case=case['name']):
                root, ledger, config, row, transport, box = self.restaged_followup(cc=case.get('cc'))
                if case.get('register'):
                    registry.register(case['register'], 'Celyn Vale', root=root)
                if case.get('alias'):
                    contacts = registry.read(root, 'contacts')
                    contacts['contacts'][0].setdefault('relationship', {}).setdefault('aliases', []).append(case['alias'])
                    self.write_table(root, 'contacts', contacts)
                if case.get('recorded'):
                    registry.mark_undeliverable(case['cc'], 'Synthetic bounce', root)
                keep = case.get('keep', True)
                if keep and case.get('cc'):
                    box.thread.return_value[0]['ccRecipients'] = [addr(case['cc'])]
                box.thread.return_value.append({**SUPERSESSION['newer'], **case['patch']})
                if not keep:
                    resolved = thread_staging.resolve(row, box, ledger, root)
                    self.assertEqual(resolved['thread'], box.thread.return_value[:1])
                    self.assertEqual(resolved['latest_inbound_message_id'], SUPERSESSION['sent']['internetMessageId'])
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                if not keep:
                    self.assertEqual(len(transport.calls), 1, after['data'].get('last_error'))
                    self.assertEqual(transport.calls[0][0], row['data']['result']['packet'])
                    continue
                self.assertEqual(after['state'], 'held', after['data'].get('last_error'))
                self.assertEqual(after['data']['hold_reason'], 'A newer incoming message requires a new reply/review')
                self.assertEqual(after['data']['review'], row['data']['review'])
                self.assertEqual(transport.calls + transport.saved, [])
                self.assertFalse(ledger.tasks.delivery_attempted(row['id']))

    def test_converted_refusals_cover_the_whole_bounce_before_exclusion(self):
        postmaster, dara = 'postmaster@example.invalid', 'dara@example.invalid'
        for emails in ([dara], [postmaster, dara]):
            with self.subTest(emails=emails):
                root, ledger, config, row, transport, box = self.restaged_followup()
                self.write_table(root, 'refusals', {'refusals': [
                    {'id': 'invented-stop', 'active': True, 'emails': emails}]})
                notice = {**SUPERSESSION['bounce'], 'ccRecipients': [addr(dara)], 'hasAttachments': False}
                box.thread.return_value.append(notice)
                plan = row['request']['inputs']['converted_firstcontact']
                context = paper_held.mailbox_context(plan, root, hydration=True)
                # The sender is registered only in the second case. The copied
                # address must block hydration and a fresh read in both cases.
                self.assertEqual(postmaster in context['registered_senders'], postmaster in emails)
                with self.assertRaisesRegex(GateError, 'Current conversation has an active table-3 refusal'):
                    thread_staging.resolve(row, box, ledger, root)
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                self.assertEqual(after['state'], 'held', after['data'].get('last_error'))
                self.assertIn('Current conversation has an active table-3 refusal', after['data']['hold_reason'])
                self.assertEqual(transport.calls + transport.saved, [])
                self.assertFalse(ledger.tasks.delivery_attempted(row['id']))

    def test_converted_preflight_and_draft_require_refusal_list(self):
        root, ledger, _, row, _, box = self.restaged_followup()
        packet = row['data']['result']['packet']
        request = delivery._mailbox_request(row, ledger.tasks, root)
        context = request['bounce_context']
        self.assertEqual(context['reply_refusals'], [])
        missing = {k: v for k, v in context.items() if k != 'reply_refusals'}
        for invalid in (None, {}, missing, {'reply_refusals': None}, {'reply_refusals': {}}, {'reply_refusals': [None]}):
            with self.subTest(context=invalid):
                with self.assertRaisesRegex(GateError, 'reply_refusals'):
                    box.preflight(packet, {**request, 'bounce_context': invalid})
                self.assertIsNone(box._converted_reply_packet)
                box.preflight(packet, request)
                # Simulate a cached proof losing its refusal projection after preflight.
                box._converted_reply_packet = (*box._converted_reply_packet[:3], invalid)
                with self.assertRaisesRegex(GateError, 'reply_refusals'):
                    box.create_draft(packet, 'invented-attempt', quote_source=False)
                box.graph.mime.assert_not_called()

    def test_converted_draft_rechecks_a_newly_copied_alias_on_an_older_bounce(self):
        root, ledger, _, row, _, box = self.restaged_followup()
        dara, alias = 'dara@example.invalid', 'dara.other@example.invalid'
        registry.register(dara, 'Dara Vale', root=root)
        contacts = registry.read(root, 'contacts')
        person = next(r for r in contacts['contacts'] if r['email'] == dara)
        person.setdefault('relationship', {})['aliases'] = [alias]
        self.write_table(root, 'contacts', contacts)
        self.write_table(root, 'refusals', {'refusals': [
            {'id': 'invented-stop', 'active': True, 'emails': [dara]}]})
        packet = row['data']['result']['packet']
        box.preflight(packet, delivery._mailbox_request(row, ledger.tasks, root))
        # Freshness alone cannot catch an older message.
        box.thread.return_value.append({**SUPERSESSION['bounce'], 'receivedDateTime': '2026-11-30T00:00:00Z',
                                        'ccRecipients': [addr(alias)]})
        with self.assertRaisesRegex(GateError, 'Current conversation has an active table-3 refusal'):
            box.create_draft(packet, 'invented-attempt', quote_source=False)
        box.graph.mime.assert_not_called()

    def test_converted_hydration_keeps_sender_refusal_and_attachment_checks(self):
        root, ledger, _, row, _, box = self.restaged_followup()
        notice = {**SUPERSESSION['newer'], 'subject': 'Returned mail: my old address'}
        box.thread.return_value.append(notice)
        with self.assertRaisesRegex(GateError, 'Latest sender is outside'):
            thread_staging.resolve(row, box, ledger, root)
        notice['hasAttachments'] = True
        with self.assertRaises(mailbox.UnsupportedThreadAttachments):
            thread_staging.resolve(row, box, ledger, root)
        box.graph.pages.assert_called_once()
        notice.pop('attachments')
        notice['hasAttachments'] = False
        notice['from'] = addr('old@example.invalid')
        self.assertEqual(thread_staging.resolve(row, box, ledger, root)['latest_inbound_message_id'],
                         notice['internetMessageId'])
        notice['ccRecipients'] = [addr('briar@example.invalid')]
        self.write_table(root, 'refusals', {'refusals': [
            {'id': 'invented-stop', 'active': True, 'emails': ['briar@example.invalid']}]})
        with self.assertRaisesRegex(GateError, 'Current conversation has an active table-3 refusal'):
            thread_staging.resolve(row, box, ledger, root)

    def test_converted_draft_rereads_latest_for_both_anchor_directions(self):
        for incoming in (False, True):
            with self.subTest(incoming=incoming):
                root, ledger, _, row, _, box = self.restaged_followup(incoming=incoming, bounce=True)
                packet = row['data']['result']['packet']
                box.preflight(packet, delivery._mailbox_request(row, ledger.tasks, root))
                box.thread.return_value.append({**SUPERSESSION['newer'], 'subject': 'Returned mail: old address'})
                with self.assertRaisesRegex(GateError, 'A newer incoming message'):
                    box.create_draft(packet, 'invented-attempt', quote_source=True)
                box.graph.mime.assert_not_called()

    def test_preflight_rebuilds_bounce_context_after_sender_registration(self):
        root, ledger, _, row, _, box = self.restaged_followup(bounce=True)
        packet = row['data']['result']['packet']
        request = delivery._mailbox_request(row, ledger.tasks, root)
        box.preflight(packet, request)
        registry.register('postmaster@example.invalid', 'Celyn Vale', root=root)
        staged = {**row, 'request': {**row['request'], 'bounce_context': request['bounce_context']}}
        with self.assertRaisesRegex(GateError, 'A newer incoming message'):
            box.preflight(packet, delivery._mailbox_request(staged, ledger.tasks, root))
        with self.assertRaisesRegex(GateError, 'reply_refusals'):
            box.preflight(packet, delivery._mailbox_request(staged, ledger.tasks))
        self.assertNotIn('bounce_context', row['data']['thread_inputs'])

    def test_restaged_to_passes_sent_preflight_and_reserves_the_replacement(self):
        for chain in (False, True):
            with self.subTest(chain=chain):
                root, ledger, config, row, transport, box = self.restaged_followup(chain=chain)
                # Sent reconciliation stores the event on the first alias row (NEW or MID).
                registry.record_event('old@example.invalid', 'sent', '2026-12-01', 'Original synthetic letter',
                                      json.dumps({'recipient': 'old@example.invalid',
                                                  'internetMessageId': SUPERSESSION['sent']['internetMessageId']}), root)
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                self.assertEqual(len(transport.calls), 1, after['data'].get('last_error'))
                packet, _ = transport.calls[0]
                self.assertEqual(packet, row['data']['result']['packet'])
                self.assertEqual(packet['latest_inbound_message_id'], SUPERSESSION['sent']['internetMessageId'])
                self.assertEqual(packet['to'], ['new@example.invalid'])
                box.recipient_history.assert_called_once_with('new@example.invalid')
                self.assertEqual(after['data']['recipient_exception']['added'], packet['to'])
                self.assertEqual(after['data']['recipient_exception']['replaced'], ['old@example.invalid'])
                self.assertEqual(after['data']['recipient_exception']['superseded_to'],
                                 {'new@example.invalid': ['old@example.invalid']})
                self.assertNotIn('to_predecessors', after['request'])
                tokens = {key for key, in ledger.tasks.db.execute(
                    'SELECT token FROM reservations WHERE item=?', (row['id'],))}
                self.assertNotIn(digest(['firstcontact-scholar', registry.people(root)[0]['id']]), tokens)
                self.assertIn(digest(['firstcontact', packet['to'][0], 'invented-reviewed-problem']), tokens)
                self.assertIn(digest(['firstcontact', packet['to'][0], 'invented-result']), tokens)

    def test_replacement_respects_the_original_scholar_reservation(self):
        # The original row retains the minimum ID after the addresses merge.
        with patch.object(registry, 'identity', return_value='invented-new'):
            root, ledger, config, row, transport, _ = self.restaged_followup()
        original = SUPERSESSION['tables']['contacts']['contacts'][0]
        self.assertEqual(registry.people(root)[0]['id'], original['id'])
        scholar = digest(['firstcontact-scholar', original['id']])
        queue = Queue(ledger.tasks.path, {'firstcontact': control.workflow('firstcontact')},
                      connection=ledger.tasks.db)
        queue.add('invented-original', dict(schema_version=1, kind='firstcontact', sender='sender@example.invalid',
                  to=[original['email']], cc=[], subject='Invented identity', body='Original synthetic letter',
                  problem_ids=['invented-result'], attachments=[]))
        ledger.tasks.db.execute('INSERT INTO reservations VALUES(?,?)', (scholar, 'invented-original'))
        delivery.advance(ledger, config, root, transport)
        self.assertEqual(len(transport.calls), 1, ledger.tasks.get(row['id'])['data'].get('last_error'))
        self.assertEqual(transport.calls[0][0]['to'], ['new@example.invalid'])
        tokens = dict(ledger.tasks.db.execute('SELECT token,item FROM reservations'))
        self.assertEqual(tokens[scholar], 'invented-original')
        self.assertEqual(tokens[digest(['firstcontact', 'new@example.invalid', 'invented-result'])], row['id'])
        # A later address change must not replace or repeat the accepted attempt.
        registry.register('updated@example.invalid', 'Alden Rowan', root=root)
        registry.mark_superseded('new@example.invalid', 'updated@example.invalid', 'https://example.invalid', root)
        transport.lookup = Mock(wraps=transport.lookup)
        delivery.advance(ledger, config, root, transport)
        transport.lookup.assert_called_once_with(*transport.calls[0])
        self.assertEqual(ledger.tasks.get(row['id'])['state'], 'verified')
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])

    def test_predecessor_row_only_exempts_explicit_predecessor_events(self):
        old, new = 'old@example.invalid', 'updated@example.invalid'
        for kind, evidence, block in (
            ('reply', json.dumps({'sender': new}), True),
            ('sent', 'https://example.invalid/manual', True),
            ('reply', 'fixture:message-id', True),
            ('sent', json.dumps({'recipient': old}), False),
            ('reply', json.dumps({'sender': old}), False),
        ):
            with self.subTest(kind=kind, evidence=evidence):
                root, ledger, config, row, transport, _ = self.restaged_followup(new=new)
                event = registry.record_event(new if block else old, kind, '2026-12-03',
                                              'Invented correspondence', evidence, root)
                first = registry.people(root)[0]['records'][0]
                self.assertEqual(first['email'], old)
                self.assertIn(event, first['hub']['events'])
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                if block:
                    self.assertEqual(after['state'], 'held')
                    self.assertIn('already-contacted-use-the-existing-thread', after['data']['hold_reason'])
                    self.assertEqual(transport.calls, [])
                else:
                    self.assertEqual(len(transport.calls), 1, after['data'].get('last_error'))

    def test_restaged_delivery_uses_reconciled_sender_and_keeps_legacy_hold(self):
        for sender, legacy in (('old@example.invalid', False), ('new@example.invalid', False),
                               ('old@example.invalid', True)):
            with self.subTest(sender=sender, legacy=legacy):
                root, ledger, config, row, transport, _ = self.restaged_followup(incoming=True)
                self.write_table(root, 'positive', {'entries': []})
                self.write_table(root, 'submissions', {
                    'schema_version': 1, 'updated_on': '2026-12-02', 'scope': 'independent-team',
                    'verification': {'mailbox_check': 'saved-evidence-only'}, 'papers': []})
                detail = {'email': sender.upper(), 'at': '2026-12-02', 'message_id': '<answer@example.invalid>',
                          'evidence_ref': 'graph:thread:invented-inbound', 'subject': 'Invented reply'}
                if legacy:
                    registry.record_event(sender, 'reply', detail['at'], detail['subject'],
                                          detail['evidence_ref'] + '; ' + detail['message_id'], root)
                work = {'registry_updates': [{'task_id': row['id'], 'incoming': detail}]}
                report = registry.reconcile(work, apply=True, root=root)
                self.assertEqual(report['exceptions'], [])
                self.assertEqual(report['applied']['events'], int(not legacy))
                self.assertTrue(automation._recorded_message(root, detail))
                self.assertEqual(registry.reconcile(work, apply=True, root=root)['applied']['events'], 0)
                event, = registry.people(root)[0]['records'][0]['hub']['events']
                if not legacy:
                    self.assertEqual(json.loads(event['evidence'])['sender'], sender)
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                if legacy or sender == 'new@example.invalid':
                    self.assertEqual(after['state'], 'held')
                    self.assertIn('already-contacted-use-the-existing-thread', after['data']['hold_reason'])
                    self.assertEqual(transport.calls, [])
                else:
                    self.assertEqual(len(transport.calls), 1, after['data'].get('last_error'))

    def test_hub_thread_on_old_row_needs_an_explicit_predecessor(self):
        for correspondent in (None, 'new@example.invalid', 'old@example.invalid'):
            with self.subTest(correspondent=correspondent):
                root, ledger, config, row, transport, _ = self.restaged_followup()
                contacts = registry.read(root, 'contacts')
                old = next(r for r in contacts['contacts'] if r['email'] == 'old@example.invalid')
                thread = {'id': 'invented-history', 'stage': 'closed',
                          'last_in': {'date': '2026-12-02', 'ROWID': 7}}
                if correspondent:
                    thread['correspondent_email'] = correspondent
                old['hub']['threads'] = [thread]
                self.write_table(root, 'contacts', contacts)
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                if correspondent == old['email']:
                    self.assertEqual(len(transport.calls), 1, after['data'].get('last_error'))
                else:
                    self.assertEqual(after['state'], 'held')
                    self.assertIn('already-contacted-use-the-existing-thread', after['data']['hold_reason'])
                    self.assertEqual(transport.calls, [])

    def test_relationship_date_and_id_on_old_row_do_not_prove_an_address(self):
        for field in ('last_sent', 'last_reply'):
            with self.subTest(field=field):
                root, ledger, config, row, transport, _ = self.restaged_followup()
                contacts = registry.read(root, 'contacts')
                old = next(r for r in contacts['contacts'] if r['email'] == 'old@example.invalid')
                rel = old['relationship']
                rel[field] = '2026-12-01'
                rel[field + '_message_id'] = '<letter@example.invalid>'
                rel.pop(field + '_receipt', None)
                self.write_table(root, 'contacts', contacts)
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                self.assertEqual(after['state'], 'held')
                self.assertIn('already-contacted-use-the-existing-thread', after['data']['hold_reason'])
                self.assertEqual(transport.calls, [])

    def test_misplaced_address_changes_do_not_retire_an_unrelated_reply(self):
        root, ledger, config = self.fixture_ledger(SUPERSESSION['tables'])
        old = self.staged_reply(root, ledger, config, SUPERSESSION['inputs'])
        reply = ledger.tasks.update(old['id'], old['revision'], 'held', {'reason': 'Invented hold'})
        tables = copy.deepcopy(SUPERSESSION['tables'])
        tables['contacts']['contacts'].append({
            'id': 'invented-other', 'name': 'Briar Vale', 'email': 'briar@example.invalid',
            'hub': {'superseded_addresses': [{'email': 'old@example.invalid', 'current': 'briar@example.invalid'}],
                    'undeliverable_addresses': [{'email': 'old@example.invalid'}]}})
        self.write_table(root, 'contacts', tables['contacts'])
        reasons = registry.preflight('old@example.invalid', root=root)['reasons']
        self.assertNotIn('undeliverable-address', reasons)
        self.assertNotIn('superseded-address', reasons)
        self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])
        self.assertEqual(ledger.tasks.get(reply['id']), reply)
        self.assertEqual(ledger.connector_errors, [])
        context = paper_held.mailbox_context(reply['request']['inputs']['converted_firstcontact'], root)
        self.assertEqual(context['to_predecessors'], {})
        self.assertEqual(context['bounce_context']['unavailable'], [])
        self.assertEqual(paper_held.preflight_predecessors({'to': ['old@example.invalid']}, root), {})
        root, ledger, config = self.fixture_ledger(tables)
        fresh = self.staged_reply(root, ledger, config, SUPERSESSION['inputs'])
        self.assertEqual(fresh['request']['inputs']['converted_firstcontact']['to'], ['old@example.invalid'])

    def test_restaged_to_rechecks_registry_and_first_contact_before_delivery(self):
        for change, reason in (
            ('alias-only', 'absent from the conversation'), ('different-contact', 'absent from the conversation'),
            ('bounce', 'undeliverable-address'), ('sentitems', 'already-contacted-in-sent'),
            ('inbox', 'already-contacted-in-inbox'), ('home', 'home-domain'),
            ('refusal', 'table-3-refusal-or-stop-boundary'), ('region', 'excluded-region-mainland-china'),
            ('indexed', 'already-contacted-use-the-existing-thread'),
            ('active', 'already-contacted-use-the-existing-thread'),
        ):
            with self.subTest(change=change):
                root, ledger, config, row, transport, box = self.restaged_followup()
                new = 'new@example.invalid'
                if change in ('alias-only', 'different-contact'):
                    contacts = registry.read(root, 'contacts')
                    old = next(r for r in contacts['contacts'] if r['email'] == 'old@example.invalid')
                    if change == 'alias-only':
                        del old['hub']['superseded_addresses']
                    else:
                        del old['relationship']['aliases']
                    self.write_table(root, 'contacts', contacts)
                    hydration_reason = reason if change == 'alias-only' else 'omits a participating paper author'
                    with self.assertRaisesRegex(GateError, hydration_reason):
                        thread_staging.resolve(row, box, ledger, root)
                elif change == 'bounce':
                    registry.mark_undeliverable(new, 'Second synthetic bounce', root)
                elif change in ('sentitems', 'inbox'):
                    box.recipient_history.return_value = [{'folder': change, 'from': addr(new)}]
                elif change == 'home':
                    config['mailbox'] = {'home_domains': ['example.invalid']}
                elif change == 'refusal':
                    self.write_table(root, 'refusals', {'refusals': [
                        {'id': 'invented-stop', 'active': True, 'emails': [new], 'allows_replies': True}]})
                elif change == 'indexed':
                    contacts = registry.read(root, 'contacts')
                    old = next(r for r in contacts['contacts'] if r['email'] == 'old@example.invalid')
                    old['hub']['events'] = [{'kind': 'sent', 'at': '2026-11-15', 'evidence': {'recipient': new}}]
                    self.write_table(root, 'contacts', contacts)
                elif change == 'active':
                    threads = registry.read(root, 'threads')
                    threads['lines'].append({'id': 'invented-other', 'correspondent': {'email': new},
                                             'stage': 'exchange'})
                    self.write_table(root, 'threads', threads)
                else:
                    self.write_table(root, 'decisions', {'firstcontact_excluded_regions': {
                        'domain_suffixes': ['example.invalid']}})
                delivery.advance(ledger, config, root, transport)
                held = ledger.tasks.get(row['id'])
                self.assertEqual(held['state'], 'held', held['data'].get('last_error'))
                self.assertIn(reason, held['data']['hold_reason'])
                self.assertEqual(transport.calls, [])
                self.assertEqual(held['request'], row['request'])
                if change in ('sentitems', 'inbox', 'refusal'):
                    self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])
                    self.assertEqual(ledger.tasks.get(row['id']), held)

    def test_refreshed_preflight_rechecks_new_address_before_sending(self):
        root, ledger, config, row, transport, box = self.restaged_followup()
        checks = []

        def near_expiry(packet, request):
            checks.append(request)
            policy = box.preflight(packet, request)
            policy['expires_at'] = 0
            return policy

        def record_bounce(*args):
            registry.mark_undeliverable('new@example.invalid', 'Late synthetic bounce', root)
            return {'task_ids': [], 'draft_ids': []}

        transport.preflight = near_expiry
        with patch.object(delivery, '_send_conflicts', side_effect=record_bounce):
            delivery.advance(ledger, config, root, transport)
        held = ledger.tasks.get(row['id'])
        self.assertEqual(held['state'], 'held', held['data'].get('last_error'))
        self.assertIn('undeliverable-address', held['data']['hold_reason'])
        self.assertEqual(len(checks), 1)
        self.assertEqual(transport.calls, [])

    def test_bounce_with_attached_letter_is_never_a_source_or_participant(self):
        for incoming in (False, True):
            with self.subTest(incoming=incoming):
                root, ledger, config, row, transport, box = self.restaged_followup(incoming=incoming, bounce=True)
                anchor = SUPERSESSION['incoming' if incoming else 'sent']
                thread = row['data']['thread_inputs']
                self.assertNotIn(SUPERSESSION['bounce'], thread['thread'])
                self.assertEqual(thread['latest_inbound_message_id'], anchor['internetMessageId'])
                box.graph.pages.assert_not_called()
                delivery.advance(ledger, config, root, transport)
                after = ledger.tasks.get(row['id'])
                self.assertEqual(len(transport.calls), 1, after['data'].get('last_error'))
                packet = transport.calls[0][0]
                self.assertEqual(after['data']['recipient_exception']['superseded_to'],
                                 {'new@example.invalid': ['old@example.invalid']})
                box.recipient_history.assert_called_once_with('new@example.invalid')
                box.message = Mock(return_value=anchor)
                box.graph.mime.side_effect = GateError('Synthetic transport stopped')
                with self.assertRaisesRegex(GateError, 'Synthetic transport stopped'):
                    box.create_draft(packet, 'invented-attempt', quote_source=True)
                raw = base64.b64decode(box.graph.mime.call_args.args[1])
                draft = BytesParser(policy=email_policy.default).parsebytes(raw)
                self.assertEqual(draft['In-Reply-To'], anchor['internetMessageId'])
                for part in ('plain', 'html'):
                    self.assertNotIn('Final-Recipient', draft.get_body(preferencelist=(part,)).get_content())
                if incoming:
                    # A fresh read of the same ID may now report a delivery failure.
                    box.message.return_value = {**SUPERSESSION['bounce'],
                                                'internetMessageId': anchor['internetMessageId']}
                    with self.assertRaisesRegex(GateError, 'Reply source identity changed'):
                        box.create_draft(packet, 'invented-second-attempt', quote_source=True)
                    box.graph.mime.assert_called_once()

                # Normal replies retain the attachment check and the ordinary freshness gate.
                with self.assertRaises(mailbox.UnsupportedThreadAttachments):
                    box.research_thread(packet['thread_id'])
                with self.assertRaisesRegex(GateError, 'A newer incoming message'):
                    box.preflight(packet, {'inputs': thread})

    def test_converted_bounce_filter_preserves_drafts_and_real_message_checks(self):
        root, ledger, _, row, _, box = self.restaged_followup(bounce=True)
        packet = row['data']['result']['packet']
        request = delivery._mailbox_request(row, ledger.tasks, root)
        sent, bounce = SUPERSESSION['sent'], SUPERSESSION['bounce']
        materialized = SimpleNamespace(settings=box.settings, verify_owner=box.verify_owner,
                                       conversation_for_message=box.conversation_for_message,
                                       research_thread=lambda conversation: [sent, bounce])
        self.assertEqual(thread_staging.resolve(row, materialized, ledger, root)['thread'], [sent])
        box.thread.return_value = [sent, {**bounce, 'isDraft': True, 'hasAttachments': False}]
        with self.assertRaisesRegex(GateError, 'A server draft already exists'):
            thread_staging.resolve(row, box, ledger, root)
        with self.assertRaisesRegex(GateError, 'A server draft already exists'):
            box.preflight(packet, request)
        box.thread.return_value = [sent, bounce, {**SUPERSESSION['incoming'], 'hasAttachments': True}]
        with self.assertRaises(mailbox.UnsupportedThreadAttachments):
            thread_staging.resolve(row, box, ledger, root)
        box.graph.pages.assert_called_once()
        self.assertIn(SUPERSESSION['incoming']['id'], box.graph.pages.call_args.args[0])
        with self.assertRaisesRegex(GateError, 'A newer incoming message'):
            box.preflight(packet, request)

    def test_superseded_to_preserves_saved_draft_and_records_revision_block_once(self):
        root, ledger, config, row, transport, _ = self.restaged_followup()
        packet = row['data']['result']['packet']
        replacement = {**packet, 'body': 'A corrected synthetic argument.'}
        receipt = {'remote_id': 'invented-draft', 'content_hash': digest(packet)}
        change = {'old_packet_hash': digest(packet), 'new_packet_hash': digest(replacement),
                  'packet': replacement}
        ledger.tasks.update(row['id'], row['revision'], 'owner-draft', {
            **row['data'], 'routing_override': {'reason': 'Invented owner route'},
            'draft_receipt': receipt, 'draft_revision_requests': [change]})
        transport.message = Mock(return_value={'id': receipt['remote_id'], 'isDraft': True})
        transport.verify_owner = Mock(return_value=packet['sender'])
        transport.matches = Mock(return_value=True)
        registry.register('updated@example.invalid', 'Alden Rowan', root=root)
        registry.mark_superseded(packet['to'][0], 'updated@example.invalid', 'https://example.invalid/profile', root)
        delivery.advance(ledger, config, root, transport)
        blocked = ledger.tasks.get(row['id'])
        self.assertEqual(blocked['state'], 'owner-draft')
        self.assertIn('superseded-address', blocked['data']['last_error'])
        self.assertEqual(blocked['data']['draft_receipt'], receipt)
        self.assertEqual(blocked['data']['draft_revision_requests'], [change])
        delivery.advance(ledger, config, root, transport)
        self.assertEqual(ledger.tasks.get(row['id']), blocked)
        self.assertEqual(transport.message.call_count, 2)
        self.assertEqual(transport.calls + transport.saved, [])

    def test_draft_and_staged_predecessor_cannot_supply_participation(self):
        root, ledger, _, row, _, box = self.restaged_followup()
        packet = row['data']['result']['packet']
        old = SUPERSESSION['sent']
        new, = packet['to']
        stale = delivery._mailbox_request(row, ledger.tasks, root)['to_predecessors']
        contacts = registry.read(root, 'contacts')
        for record in contacts['contacts']:
            record.get('hub', {}).pop('superseded_addresses', None)
        self.write_table(root, 'contacts', contacts)
        staged = {**row, 'request': {**row['request'], 'to_predecessors': stale}}
        request = delivery._mailbox_request(staged, ledger.tasks, root)
        self.assertEqual(request['to_predecessors'], {})
        box.thread.return_value = [old, {**old, 'id': 'draft', 'isDraft': True, 'toRecipients': [addr(new)]}]
        with self.assertRaisesRegex(GateError, 'absent from the conversation'):
            box.preflight(packet, request, allow_draft_id='draft')

    def test_superseded_to_does_not_authorize_quoting_an_inbound_message(self):
        root, ledger, config, row, transport, box = self.restaged_followup(incoming=True)
        delivery.advance(ledger, config, root, transport)
        self.assertEqual(len(transport.calls), 1, ledger.tasks.get(row['id'])['data'].get('last_error'))
        packet, _ = transport.calls[0]
        incoming = SUPERSESSION['incoming']
        self.assertEqual(packet['latest_inbound_message_id'], incoming['internetMessageId'])
        self.assertTrue(mailbox.can_quote(incoming, ['old@example.invalid']))
        self.assertFalse(mailbox.can_quote(incoming, packet['to']))
        box.message = Mock(return_value=incoming)
        box.graph.mime.side_effect = GateError('Synthetic transport stopped')
        with self.assertRaisesRegex(GateError, 'Synthetic transport stopped'):
            box.create_draft(packet, 'invented-attempt', quote_source=True)
        raw = base64.b64decode(box.graph.mime.call_args.args[1])
        draft = BytesParser(policy=email_policy.default).parsebytes(raw)
        self.assertEqual(draft['In-Reply-To'], incoming['internetMessageId'])
        self.assertEqual(draft[mailbox.HTML_FORMAT_HEADER], mailbox.HTML_LETTER)
        for part in ('plain', 'html'):
            text = draft.get_body(preferencelist=(part,)).get_content()
            self.assertIn(packet['body'], text)
            self.assertNotIn(incoming['body']['content'], text)

    def test_stale_mode_hold_is_superseded_before_resume_even_without_a_reply_slot(self):
        root, ledger, config = self.fixture_ledger()
        reply = self.held_conversion(root, ledger, config, reason=paper_held.MODE_HOLD)
        old = reply['request']['inputs']['converted_firstcontact']['cc'][0]
        registry.mark_undeliverable(old, 'Synthetic bounce', root)
        with patch.object(control, 'ROOT', root):
            control.advance(ledger, CMA(), config, root, revision='b' * 40, reply_budget=0)
        self.assertEqual(ledger.tasks.get(reply['id'])['state'], 'superseded')
        self.assertEqual(ledger.tasks.get('invented-held')['data']['paper_held_reply_outcome'], 'superseded')
        self.assertEqual(len(ledger.tasks.all()), 2)
        self.tick(root, ledger, config)
        self.assertEqual(len(ledger.tasks.all()), 3)

    def test_unchanged_retirement_skips_native_and_invalidates_on_each_input(self):
        root, ledger, config = self.fixture_ledger(SUPERSESSION['tables'])
        tasks = ledger.tasks
        prior = self.staged_reply(root, ledger, config, SUPERSESSION['inputs'])
        held = tasks.update(prior['id'], prior['revision'], 'held', {'reason': 'Invented hold'})

        def check(budget=0):
            return paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=budget)

        with patch.object(paper_held, '_native', wraps=paper_held._native) as native:
            self.assertEqual(check(), [])
            version = ledger.version()
            self.assertEqual(check(), [])
            self.assertEqual(check(1), [])
            self.assertEqual(ledger.version(), version)
            native.assert_called_once()
            tasks.update(held['id'], held['revision'], 'held', held['data'])
            self.assertEqual(check(), [])
            self.assertEqual(native.call_count, 2)
            self.write_table(root, 'refusals', {'refusals': [
                {'id': 'invented-stop', 'name': 'Briar Vale', 'active': True, 'emails': ['briar@example.invalid']}]})
            self.assertEqual(check(), [])
            self.assertEqual(native.call_count, 3)
            registry.register('celyn@example.invalid', 'Celyn Vale', root=root)
            self.assertEqual(check(), [])
            self.assertEqual(native.call_count, 4)
            predecessor = tasks.get('invented-held')
            data = {**predecessor['data'], 'successor': 'invented-other'}
            unlinked = tasks.update(predecessor['id'], predecessor['revision'], 'superseded', data)
            self.assertEqual(check(), [])
            self.assertEqual(native.call_count, 5)
            tasks.update(predecessor['id'], unlinked['revision'], 'superseded', predecessor['data'])
            registry.mark_undeliverable('old@example.invalid', 'Invented bounce', root)
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (
                'send-journal-quarantine:invented', canonical({'task_id': held['id'], 'validated': True})))
            self.assertEqual(check(), [])
            self.assertEqual(check(), [])
            self.assertEqual(native.call_count, 6)
            tasks.db.execute("DELETE FROM pipeline_state WHERE key='send-journal-quarantine:invented'")
            self.assertEqual(check(), [held['id']])
            self.assertEqual(native.call_count, 7)
            self.assertEqual(tasks.get(held['id'])['state'], 'superseded')
            self.assertEqual(len(tasks.all()), 2)
            self.assertEqual(ledger.connector_errors, [])

    def test_retirement_cache_retries_errors_and_never_suppresses_staging(self):
        root, ledger, config = self.fixture_ledger(SUPERSESSION['tables'])
        reply = self.staged_reply(root, ledger, config, SUPERSESSION['inputs'])
        ledger.tasks.update(reply['id'], reply['revision'], 'held', {'reason': 'Invented hold'})
        with patch.object(paper_held, '_native', side_effect=OSError('Synthetic failure')):
            self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=0), [])
        self.assertEqual(len(ledger.connector_errors), 1)
        with patch.object(paper_held, '_native', wraps=paper_held._native) as native:
            self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=0), [])
            self.held(ledger, 'invented-another', SUPERSESSION['inputs'])
            paper_held.convert(ledger, config, root, 'b' * 40, reply_budget=1)
            self.assertEqual([call.kwargs['phase'] for call in native.call_args_list], ['supersede', 'stage'])
            self.assertEqual(len(ledger.connector_errors), 1)

    def test_held_conversion_preserves_current_plan_and_mailbox_effects(self):
        statuses = ('sending', 'unknown', 'accepted', 'verified', 'rejected')
        for field in ('current', 'draft_intent', 'draft_receipt', 'sent_receipt', 'owner_draft_close',
                      'draft_revision_intent', 'stale_draft_conflict', 'packet_override',
                      'quarantine', *statuses):
            with self.subTest(field=field):
                root, ledger, config = self.fixture_ledger()
                data = {} if field in ('current', 'quarantine', *statuses) else {field: {'id': 'invented-effect'}}
                reply = self.held_conversion(root, ledger, config, **data)
                plan = reply['request']['inputs']['converted_firstcontact']
                address = (FIXTURE['tables']['contacts']['contacts'][3]['email']
                           if field == 'current' else plan['cc'][0])
                registry.mark_undeliverable(address, 'Synthetic bounce', root)
                if field == 'quarantine':
                    ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', (
                        'send-journal-quarantine:invented', canonical({'task_id': reply['id'], 'validated': True})))
                if field in statuses:
                    queue = Queue(ledger.tasks.path, {'reply': control.workflow('reply')}, connection=ledger.tasks.db)
                    queue.add(reply['id'], dict(schema_version=1, kind='reply', sender='sender@example.invalid',
                              to=plan['to'], cc=plan['cc'], subject='Invented subject', body='Invented content.',
                              problem_ids=[], attachments=[], thread_id='invented-thread', user_decision_ever=False,
                              latest_inbound_message_id='<anchor@example.invalid>'))
                    ledger.tasks.db.execute(
                        'INSERT INTO attempts(item,key,transport,status,calls,policy_revision,authority) '
                        'VALUES(?,?,?,?,1,1,?)', (reply['id'], 'invented-key', 'microsoft-graph', field, canonical({})))
                before = ledger.tasks.all()
                self.assertEqual(paper_held.convert(ledger, config, root, 'b' * 40), [])
                self.assertEqual(ledger.tasks.all(), before)
                self.assertEqual(ledger.connector_errors, [])

    def test_open_ordinary_reply_defers_conversion_by_thread_or_conversation(self):
        for inputs in ({'thread_ref': {'thread_id': 'invented-older'}},
                       {'thread_id': 'invented-graph', 'latest_inbound_message_id': '<invented-next@example.org>'}):
            with self.subTest(inputs=inputs):
                root, ledger, config = self.fixture_ledger()
                threads = copy.deepcopy(FIXTURE['tables']['threads'])
                threads['lines'][0]['mail_match'] = {'conversationId': 'invented-graph'}
                self.write_table(root, 'threads', threads)
                reply = ledger.tasks.add({**request('invented-ordinary', 'invented-alden', 'reply'),
                                          'inputs': inputs})
                predecessor = self.held(ledger, 'invented-held')
                self.tick(root, ledger, config)
                self.assertEqual(ledger.tasks.get(predecessor['id']), predecessor)
                ledger.tasks.update(reply['id'], reply['revision'], 'no-reply', reply['data'])
                self.tick(root, ledger, config)
                self.assertEqual(ledger.tasks.get(predecessor['id'])['state'], 'superseded')

    def test_malformed_legacy_reply_leaves_conversion_running(self):
        root, ledger, config = self.fixture_ledger()
        reply = ledger.tasks.add({**request('invented-legacy', 'invented-alden', 'reply'),
                                  'inputs': {'thread': [None, 'invented-legacy', 17]}})
        reply = ledger.tasks.update(reply['id'], reply['revision'], 'queued',
                                    {**reply['data'], 'draft_receipt': 'invented-draft'})
        self.held(ledger, 'invented-held')
        self.tick(root, ledger, config)
        staged = ledger.tasks.get(ledger.tasks.get('invented-held')['data']['successor'])
        self.assertEqual(staged['state'], 'queued')
        self.assertEqual(staged['request']['inputs']['converted_firstcontact']['task_id'], 'invented-held')
        self.assertEqual(ledger.tasks.get(reply['id']), reply)

    def test_owner_close_and_unverified_stale_draft_keep_predecessor_covered(self):
        for owner_closed in (False, True):
            with self.subTest(owner_closed=owner_closed):
                root, ledger, config = self.fixture_ledger()
                reply = self.staged_reply(root, ledger, config)
                predecessor = ledger.tasks.get('invented-held')
                data = {**reply['data'], 'draft_receipt': {'remote_id': 'invented-draft'}}
                reply = ledger.tasks.update(reply['id'], reply['revision'], 'owner-draft', data)
                if owner_closed:
                    data['owner_draft_close'] = {'reason': 'Answered in an invented later letter'}
                reply = ledger.tasks.update(reply['id'], reply['revision'], 'superseded', data)
                for verified in (False, 'true'):
                    data['stale_draft_replacement'] = {'verified_absent': verified}
                    reply = ledger.tasks.update(reply['id'], reply['revision'], 'superseded', data)
                    self.tick(root, ledger, config)
                    self.assertEqual(ledger.tasks.get(predecessor['id']), predecessor)
                    self.assertEqual(len(ledger.tasks.all()), 2)
                data['stale_draft_replacement'] = {'verified_absent': True}
                ledger.tasks.update(reply['id'], reply['revision'], 'superseded', data)
                current = ledger.tasks.get(predecessor['id'])
                self.assertEqual(current['data'].get('paper_held_reply_outcome'),
                                 None if owner_closed else 'superseded')
                paper_held.convert(ledger, config, root, 'b' * 40)
                current = ledger.tasks.get(predecessor['id'])
                self.assertEqual(current['data']['successor'] == reply['id'], owner_closed)
                self.assertEqual(len(ledger.tasks.all()), 2 if owner_closed else 3)

    def test_terminal_reply_outcome_is_recorded_once_on_predecessor(self):
        for state in ('no-reply', 'failed', 'owner-discarded'):
            with self.subTest(state=state):
                root, ledger, config = self.fixture_ledger()
                reply = self.staged_reply(root, ledger, config)
                old = ledger.tasks.get('invented-held')
                reply = ledger.tasks.update(reply['id'], reply['revision'], state, reply['data'])
                ledger.tasks.update(reply['id'], reply['revision'], state, reply['data'])
                prior = ledger.tasks.get(old['id'])
                self.assertEqual(prior['revision'], old['revision'] + 1)
                self.assertEqual(prior['data']['paper_held_reply_outcome'], state)
                event, = ledger.tasks.db.execute(
                    'SELECT data FROM task_events WHERE id=? AND revision=?', (old['id'], prior['revision']))
                self.assertEqual(json.loads(event[0])['reason'], 'Paper-held reply ended ' + state)

    def test_shared_cases_through_two_coordinator_ticks(self):
        for case in FIXTURE['cases']:
            with self.subTest(case=case['name']), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / 'tables').mkdir()
                tables = copy.deepcopy(FIXTURE['tables'])
                if case.get('administrative_only'):
                    tables['threads']['lines'] = [
                        {**FIXTURE['administrative'], **{field: case[field] for field in ('topic', 'subject')
                                                        if field in case}}]
                if case.get('thread_patch'):
                    tables['threads']['lines'][0].update(case['thread_patch'])
                if case.get('derive_stage'):
                    tables['threads']['lines'][0].pop('research_exchange', None)
                if case.get('stage_aliases'):
                    tables['threads']['stage_aliases'] = case['stage_aliases']
                if case.get('linked'):
                    for thread in tables['threads']['lines']:
                        if thread['id'] in case['linked']:
                            thread['result_id'] = FIXTURE['inputs']['result']['id']
                if case.get('ownership') == 'contact':
                    tables['contacts']['contacts'][2]['owner_controlled'] = True
                if case.get('ownership') == 'hub':
                    tables['contacts']['contacts'][2]['hub'] = {'owner_controlled': True}
                if case.get('ownership') == 'decisions':
                    tables['decisions'] = {'owner_controlled_threads': ['Celyn Rowan']}
                if case.get('ownership') == 'threads':
                    tables['threads']['ownership'] = {'excluded_people': ['invented-celyn']}
                if case.get('excluded_people'):
                    tables['threads']['ownership'] = {'excluded_people': case['excluded_people']}
                if case.get('refused') or case.get('refuse_all'):
                    emails = FIXTURE['inputs']['recipient_emails'] if case.get('refuse_all') else [case['refused']]
                    tables['refusals']['refusals'] = [{'id': 'invented-refusal', 'active': True, 'emails': emails}]
                for name, table in tables.items():
                    (root / 'tables' / f'{name}.json').write_text(json.dumps(table))
                ledger = control.Ledger(Releases(), root)
                self.addCleanup(ledger.tasks.close)
                cfg = {**copy.deepcopy(FIXTURE['config']), 'paused': False, 'max_active': 0,
                       'kinds': {'firstcontact': True, 'reply': True}, 'agent_template': {}}
                if case.get('disable'):
                    cfg['kinds'][case['disable']] = False
                elif not (case.get('thread') or case.get('outcome')):
                    cfg['firstcontact']['paper_held'] = {'mode': case['mode']} if 'mode' in case else {}
                inputs = copy.deepcopy(FIXTURE['inputs'])
                reason = 'paper-author-already-contacted'
                ids = ['invented-alden']
                if case.get('index'):
                    inputs.update(excluded_recipients=[])
                    inputs['recipient_emails'].append('alden@example.org')
                    reason = ('First-contact index gate refused alden@example.org: '
                              'already-contacted-use-the-existing-thread')
                    ids = []
                if case.get('recorded_thread'):
                    inputs['excluded_recipients'][0]['thread_ids'] = [case['recorded_thread']]
                value = {**request('invented-held', 'invented-briar', 'firstcontact'), 'inputs': inputs}
                old = ledger.tasks.add(value)
                old = ledger.tasks.update(old['id'], old['revision'], 'held',
                                          {'reason': reason, 'excluded_contact_ids': ids})
                cma = CMA()
                with patch.object(control, 'ROOT', root):
                    control.advance(ledger, cma, cfg, root, revision='b' * 40)
                    rows = ledger.tasks.all()
                    events = ledger.tasks.db.execute('SELECT * FROM task_events').fetchall()
                    control.advance(ledger, cma, cfg, root, revision='b' * 40)
                self.assertEqual(ledger.tasks.all(), rows)
                self.assertEqual(ledger.tasks.db.execute('SELECT * FROM task_events').fetchall(), events)
                self.assertFalse(cma.creates)
                if case.get('thread'):
                    first, reply = rows
                    self.assertEqual(first['state'], 'superseded')
                    self.assertEqual(reply['state'], 'queued')
                    self.assertEqual(first['data']['successor'], reply['id'])
                    self.assertEqual(reply['request']['inputs']['thread_ref']['thread_id'], case['thread'])
                    instructions = reply['request']['inputs']['instructions']
                    self.assertIn('earlier letter in one sentence', instructions)
                    self.assertIn('readable proof in the body', instructions)
                    self.assertEqual('trureturing as our AI orchestration system' in instructions, bool(case['cc']))
                    if case['cc']:
                        self.assertIn('connects knowledge and state that this result came from it', instructions)
                    self.assertEqual(reply['request']['inputs']['converted_firstcontact'],
                                     {'task_id': old['id'], 'pipeline': inputs['pipeline'], 'result': inputs['result'],
                                      'author_emails': ['alden@example.org', 'briar@example.org', 'celyn@example.org'],
                                      'to': case.get('to', ['alden@example.org']), 'cc': case['cc']})
                elif case.get('outcome'):
                    self.assertEqual(len(rows), 1)
                    self.assertEqual(rows[0]['state'], 'held')
                    self.assertEqual(rows[0]['data']['paper_held_conversion'], case['outcome'])
                else:
                    self.assertEqual(rows, [old])

    def test_local_queue_keeps_mailbox_discovery_as_a_structured_hold(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'tables').mkdir()
            for name in ('contacts', 'refusals'):
                (root / 'tables' / f'{name}.json').write_text(json.dumps(FIXTURE['tables'][name]))
            ledger = control.Ledger(Releases(), root)
            self.addCleanup(ledger.tasks.close)
            cfg = {**copy.deepcopy(FIXTURE['config']), 'paused': False, 'max_active': 2,
                   'kinds': {'firstcontact': True, 'reply': True}, 'agent_template': {},
                   'sandbox_pool': {'max_sandboxes': 1, 'agents_per_sandbox': 1,
                                    'local_kinds': ['firstcontact'],
                                    'groups': [{'name': 'mail', 'kinds': ['reply'], 'max_sandboxes': 1}]}}
            addresses = ['alden@example.org', 'briar@example.org']
            value = {**request('invented-queued', 'invented-alden', 'firstcontact'),
                     'inputs': {'recipient_emails': addresses}}
            old = ledger.tasks.add(value)
            box = Mock()
            box.settings = {'reconciled': True}
            box.verify_owner.return_value = 'sender@example.org'
            box.recipient_history.side_effect = lambda address: [{
                'id': 'invented-notice', 'conversationId': 'invented-admin',
                'internetMessageId': '<invented-notice@example.org>',
                'from': addr(address), 'toRecipients': [addr('sender@example.org')],
                'receivedDateTime': '2026-12-18T00:00:00Z',
            }] if address == addresses[0] else []
            cma = CMA()
            with patch.object(control, 'ROOT', root):
                control.advance(ledger, cma, cfg, root, revision='b' * 40, mailbox=box)
                held = ledger.tasks.get(old['id'])
                self.assertEqual(held['state'], 'held')
                self.assertEqual(held['data']['reason'], 'paper-author-already-contacted')
                self.assertEqual(held['data']['excluded_contact_ids'], ['invented-alden'])
                control.advance(ledger, cma, cfg, root, revision='b' * 40, mailbox=box)
            self.assertEqual(ledger.tasks.get(old['id'])['data']['paper_held_conversion'], 'no-research-thread')
            self.assertFalse(cma.creates)

    def test_negative_mailbox_history_is_cached_by_queued_revision(self):
        root, ledger, config = self.fixture_ledger()
        config.update(max_active=2, sandbox_pool={
            'max_sandboxes': 1, 'agents_per_sandbox': 1, 'local_kinds': ['firstcontact'],
            'groups': [{'name': 'invented-mail', 'kinds': ['reply'], 'max_sandboxes': 1}],
        })
        value = request('invented-clear-queued', 'invented-briar', 'firstcontact')
        value['inputs']['recipient_emails'] = ['briar@example.org']
        row = ledger.tasks.add(value)
        box = Mock()
        box.settings = {'reconciled': True}
        box.verify_owner.return_value = 'sender@example.org'
        box.recipient_history.return_value = []
        self.tick(root, ledger, config, box)
        cached = ledger.tasks.get(row['id'])
        self.assertEqual(cached, row)
        self.tick(root, ledger, config, box)
        box.recipient_history.assert_called_once_with('briar@example.org')
        self.assertEqual(ledger.tasks.get(row['id']), cached)
        ledger.tasks.update(row['id'], cached['revision'], 'queued', cached['data'])
        self.tick(root, ledger, config, box)
        self.assertEqual(box.recipient_history.call_count, 2)

    def test_local_firstcontact_can_ingest_result_prepared_before_clean_history_check(self):
        root, ledger, config = self.fixture_ledger()
        config.update(max_active=2, sandbox_pool={
            'max_sandboxes': 1, 'agents_per_sandbox': 1, 'local_kinds': ['firstcontact'],
            'groups': [{'name': 'invented-mail', 'kinds': ['reply'], 'max_sandboxes': 1}],
        })
        value = request('invented-local', 'invented-briar', 'firstcontact')
        value['inputs']['recipient_emails'] = ['briar@example.org']
        row = ledger.tasks.add(value)
        box = Mock()
        box.settings = {'reconciled': True}
        box.verify_owner.return_value = 'sender@example.org'
        box.recipient_history.return_value = []
        with patch.object(control, 'ROOT', root):
            prepared = local_run.prepare(row, ledger, config, box)
        result = dict(schema_version=1, task_id=row['id'], outcome='hold', report='Invented hold.',
                      packet=None, artifacts=[], routing={'mail': 'none', 'questions': [],
                                                          'independent_submission': None})
        envelope = sign_review({
            'schema_version': 1, 'task_id': row['id'], 'task_revision': row['revision'],
            'request_hash': row['request_hash'], 'executor': 'local-codex', 'session_id': 'invented-local',
            'context': {'mailbox_history': prepared['data']['mailbox_history']}, 'result': result,
        }, 'invented-key')
        self.tick(root, ledger, config, box)
        self.assertEqual(ledger.tasks.get(row['id']), row)
        with patch.object(control, 'ROOT', root):
            ingested = local_run.ingest(ledger, envelope, 'invented-key')
        self.assertEqual(ingested['state'], 'held')
        self.assertEqual(ingested['data']['result'], result)

    def test_nonlocal_admission_refreshes_expired_history_in_same_revision(self):
        root, ledger, config = self.fixture_ledger()
        self.write_table(root, 'threads', {'lines': []})
        config['max_active'] = 2
        config['firstcontact']['paper_held']['history_freshness_seconds'] = 10
        ledger.tasks.clock = Mock(return_value=1000)
        value = request('invented-nonlocal', 'invented-alden', 'firstcontact')
        value['inputs']['recipient_emails'] = ['alden@example.org', 'briar@example.org']
        row = ledger.tasks.add(value)
        box = Mock()
        box.settings = {'reconciled': True}
        box.verify_owner.return_value = 'sender@example.org'
        box.recipient_history.return_value = []
        original = control.unit

        @contextmanager
        def defer_claim(*args, **kwargs):
            if args[-1] == 'claim':
                yield False
            else:
                with original(*args, **kwargs) as ready:
                    yield ready

        with patch.object(control, 'unit', defer_claim):
            self.tick(root, ledger, config, box)
            cached = ledger.tasks.get(row['id'])
            self.assertEqual(cached['data']['paper_held_history_revision'], cached['revision'])
            ledger.tasks.clock.return_value += 9
            self.tick(root, ledger, config, box)
        self.assertEqual(ledger.tasks.get(row['id']), cached)
        self.assertEqual(box.recipient_history.call_count, 2)
        ledger.tasks.clock.return_value += 1
        box.recipient_history.side_effect = lambda address: [{
            'id': 'invented-new-mail', 'conversationId': 'invented-graph',
            'internetMessageId': '<invented-new-mail@example.org>', 'from': addr(address),
            'toRecipients': [addr('sender@example.org')], 'receivedDateTime': '2026-12-18T00:00:00Z',
        }] if address == 'alden@example.org' else []
        self.tick(root, ledger, config, box)
        held = ledger.tasks.get(row['id'])
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['data']['reason'], 'paper-author-already-contacted')
        self.assertEqual(box.recipient_history.call_count, 4)

    def test_outgoing_only_hydration_and_fresh_delivery_preflight(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'tables').mkdir()
            for name, table in FIXTURE['tables'].items():
                (root / 'tables' / f'{name}.json').write_text(json.dumps(table))
            converted = {'to': ['alden@example.org'], 'cc': ['briar@example.org']}
            value = thread_staging.build_request('invented-older', 'reply', 'Deliver the proof.', root, 'b' * 40)
            value['inputs']['converted_firstcontact'] = converted
            sent = {'id': 'invented-sent', 'conversationId': 'invented-graph',
                    'internetMessageId': '<invented-older@example.org>', 'sentDateTime': '2026-12-01T00:00:00Z',
                    'from': addr('sender@example.org'), 'toRecipients': [addr('alden@example.org')],
                    'ccRecipients': [], 'body': {'contentType': 'text', 'content': 'Earlier letter'}}
            graph = Mock()
            box = mailbox.GraphMailbox(graph, {'account': 'sender@example.org', 'reconciled': True})
            box.verify_owner = Mock(return_value='sender@example.org')
            box.conversation_for_message = Mock(return_value='invented-graph')
            box.research_thread = Mock(return_value=[sent])
            box.thread = Mock(return_value=[sent])
            box.recipient_history = Mock(return_value=[])
            row = {'request': value, 'kind': 'reply'}
            resolved = thread_staging.resolve(row, box, Mock(), root)
            self.assertEqual(resolved['reply_source_direction'], 'outgoing')
            self.assertEqual(resolved['latest_inbound_message_id'], sent['internetMessageId'])
            self.assertNotIn('mailbox_observation', resolved)
            omitted = FIXTURE['omitted_to_author']
            box.research_thread.return_value = [{**sent, 'toRecipients': list(map(addr, omitted['participants']))}]
            with self.assertRaises(GateError) as held:
                thread_staging.resolve(row, box, Mock(), root)
            self.assertEqual(str(held.exception), omitted['error'])
            box.research_thread.return_value = [sent]
            self.write_table(root, 'decisions', {'owner_controlled_threads': ['Briar Rowan']})
            with self.assertRaisesRegex(GateError, 'briar@example.org: owner-controlled'):
                thread_staging.resolve(row, box, Mock(), root)
            self.write_table(root, 'decisions', {})
            req = {**value, 'inputs': {**value['inputs'], **resolved}, **paper_held.mailbox_context(converted, root)}
            packet = {'kind': 'reply', 'thread_id': sent['conversationId'], 'sender': 'sender@example.org',
                      'latest_inbound_message_id': sent['internetMessageId'], **converted,
                      'attachments': [], 'body': 'An invented proof.', 'subject': 'An invented identity'}
            policy = box.preflight(packet, req)
            self.assertEqual(policy['recipient_exception']['added'], ['briar@example.org'])
            box.recipient_history.assert_called_once_with('briar@example.org')
            box.recipient_history.return_value = [{**sent, 'folder': 'sentitems'}]
            with self.assertRaisesRegex(GateError, 'briar@example.org: already-contacted-in-sent'):
                box.preflight(packet, req)
            box.recipient_history.return_value = []
            absent = FIXTURE['absent_to_author']
            with self.assertRaises(GateError) as held:
                box.preflight({**packet, **absent['plan']}, {
                    **paper_held.mailbox_context(absent['plan'], root),
                    'inputs': {**req['inputs'], 'converted_firstcontact': absent['plan']}})
            self.assertEqual(str(held.exception), absent['error'])
            for cc in ([], ['briar@example.org', 'celyn@example.org']):
                with self.assertRaisesRegex(GateError, 'To/Cc differ from the converted author plan'):
                    box.preflight({**packet, 'cc': cc}, req)
            with self.assertRaisesRegex(GateError, 'has no incoming message'):
                box.preflight(packet, {'inputs': resolved})
            box.preflight(packet, req)
            # Draft creation reads the exact Sent anchor and its threading headers.
            box.message = Mock(side_effect=[sent, GateError('Synthetic draft readback stopped')])
            graph.mime.side_effect = GateError('Synthetic transport stopped')
            with self.assertRaisesRegex(GateError, 'Synthetic transport stopped'):
                box.create_draft(packet, 'invented-attempt', quote_source=True)
            box.message.assert_called_once_with('invented-sent', html_body=False)
            raw = base64.b64decode(graph.mime.call_args.args[1])
            self.assertIn(b'In-Reply-To: <invented-older@example.org>', raw)
            self.assertNotIn(b'Earlier letter', raw)
            incoming = {**sent, 'id': 'invented-in', 'internetMessageId': '<invented-in@example.org>',
                        'from': addr('alden@example.org'), 'toRecipients': [addr('sender@example.org')],
                        'receivedDateTime': '2026-12-02T00:00:00Z'}
            box.thread.return_value = [sent, incoming]
            with self.assertRaisesRegex(GateError, 'A newer incoming message'):
                box.preflight(packet, req)
            latest = {**packet, 'latest_inbound_message_id': incoming['internetMessageId']}
            self.assertEqual(box.preflight(latest, req)['recipient_exception']['basis'], 'converted-firstcontact')
            incoming['ccRecipients'] = [addr('observer@example.org')]
            policy = box.preflight(latest, req)
            self.assertEqual(policy['recipient_exception']['replaced'], ['observer@example.org'])
            self.assertFalse(mailbox.can_quote(incoming, latest['to'] + latest['cc']))
            with self.assertRaisesRegex(GateError, 'To/Cc differ from the converted author plan'):
                box.preflight({**latest, 'cc': ['briar@example.org', 'observer@example.org']}, req)

            # An earlier participant can be on To even if the anchor omitted them.
            sent['ccRecipients'] = [addr('briar@example.org')]
            two_authors = {'to': ['alden@example.org', 'briar@example.org'], 'cc': ['celyn@example.org']}
            box.recipient_history.reset_mock()
            policy = box.preflight({**latest, **two_authors}, {
                **paper_held.mailbox_context(two_authors, root),
                'inputs': {**req['inputs'], 'converted_firstcontact': two_authors}})
            self.assertEqual(policy['recipient_exception']['added'], ['celyn@example.org'])
            box.recipient_history.assert_called_once_with('celyn@example.org')

    def test_completed_result_checks_converted_to_and_cc(self):
        root, ledger, config = self.fixture_ledger()
        row, _ = self.reviewed_reply(root, ledger, config)
        result = row['data']['result']
        mismatch = FIXTURE['result_recipient_mismatch']
        changed = {**result, 'packet': {**result['packet'], **mismatch['packet_recipients']}}
        with patch.object(control, 'ROOT', root):
            control.validate_result(result, row)
            with self.assertRaises(GateError) as rejected:
                control.validate_result(changed, row, allow_packet_artifact=False)
        self.assertEqual(str(rejected.exception), mismatch['error'])
        running = ledger.tasks.update(row['id'], row['revision'], 'running',
                                      {'agent_id': 'invented-agent', 'response_id': 'invented-response'})
        cma = CMA()
        cma.response = Mock(return_value={'status': 'completed', 'output': [
            {'type': 'message', 'content': [{'type': 'output_text', 'text': json.dumps(changed)}]},
        ]})
        with patch.object(control, 'ROOT', root):
            control.advance(ledger, cma, config, root, revision='b' * 40)
        held = ledger.tasks.get(running['id'])
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['data']['repair_error'], mismatch['error'])
        self.assertNotIn('result', held['data'])

    def test_disengagement_after_staging_holds_at_hydration_and_delivery(self):
        for case in FIXTURE['cases']:
            if case.get('outcome') != 'thread-disengaged' or 'linked' in case:
                continue
            with self.subTest(case=case['name']):
                root, ledger, config = self.fixture_ledger()
                row, box = self.reviewed_reply(root, ledger, config)
                delivery._defer_delivery_blocker(ledger.tasks, row,
                    GateError('Historical thread is closed or declined'), control.workflow('reply'), root)
                threads = copy.deepcopy(FIXTURE['tables']['threads'])
                threads['lines'][0].update(case['thread_patch'])
                self.write_table(root, 'threads', threads)
                with self.assertRaises(GateError) as held:
                    thread_staging.resolve(row, box, ledger, root)
                self.assertEqual(str(held.exception), case['outcome'])
                with patch.object(control, 'ROOT', root):
                    delivery.advance(ledger, config, root, box)
                held = ledger.tasks.get(row['id'])
                self.assertEqual((held['state'], held['data']['hold_reason']), ('held', case['outcome']))
                box.preflight.assert_not_called()
