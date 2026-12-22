"""Mailbox intake with a persisted backlog and a deterministic tick clock."""
import binascii
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, call
from urllib.error import HTTPError, URLError

from managed import mailbox, mailbox_triage, pipeline, registry
from managed.control import Ledger
from managed.queue import canonical, digest
from managed.tick import Tick
from test_mailbox_attachments import AttachmentReleases
from test_tasks import use_fixture_workflow_revisions


NOW = datetime(2026, 10, 20, 12, tzinfo=timezone.utc)
OWNER = 'desk@example.org'
WRITER = 'quill@example.org'
ALIAS = 'quill.alias@example.org'
UNKNOWN = 'stranger@example.org'
OTHER = 'orin.vale@example.org'
DEFERRED = 'tick budget; retained'
SUPERSEDED = 'superseded; awaiting selected message'
MISSING = 'Inbox message missing from conversation readback; retained'
ANSWERED = 'answered by a later Sent Items message in this conversation'
PRESERVATION_FAILED = 'thread attachment preservation failed; retained'
TICK_GAPS = json.loads((Path(__file__).resolve().parents[2] / 'rust/parity/intake_tick_gaps.json').read_text())


def stamp(at):
    return at.isoformat().replace('+00:00', 'Z')


def message(key, sender=WRITER, *, at=NOW, reason=None, auto=False):
    return {'id': key, 'conversationId': key, 'internetMessageId': f'<{key}@example.org>',
            'receivedDateTime': stamp(at), 'subject': 'A question about the blue tiles',
            'from': {'emailAddress': {'address': sender}},
            'toRecipients': [{'emailAddress': {'address': OWNER}}],
            'internetMessageHeaders': ([{'name': 'Auto-Submitted', 'value': 'auto-replied'}]
                                       if auto else []),
            **({'intake_reason': reason} if reason else {})}


def checked_stranger(key, at):
    return {**message(key, UNKNOWN, at=at, reason=mailbox.UNREGISTERED),
            'evidence_checked': True, 'sender_registered': False, 'category': 'person'}


class IntakeStarvationTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.root / 'tables').mkdir()
        (self.root / 'ledger').mkdir()
        for name, rows in {
            'contacts': [{'id': 'quill', 'name': 'Nira Quill', 'email': WRITER}],
            'refusals': [], 'papers': [],
        }.items():
            table = 'submissions' if name == 'papers' else name
            (self.root / 'tables' / (table + '.json')).write_text(canonical({name: rows}))
        self.ledger = Ledger(AttachmentReleases(), self.root / 'ledger')
        self.addCleanup(self.ledger.tasks.close)
        self.ledger.tasks.clock = lambda: NOW.timestamp()
        self.config = {'paused': False, 'kinds': {'reply': True},
                       'automation': {'max_new_tasks_per_tick': 4}}
        self.box = mailbox.GraphMailbox(Mock(), {'reconciled': True,
                                                 'live_since': stamp(NOW - timedelta(days=40))})
        self.box.verify_owner = Mock(return_value=OWNER)
        self.box.messages = Mock()
        self.threads = {}
        self.box.research_thread = Mock(side_effect=self.threads.__getitem__)

    def conversation(self, key, at=NOW, sender=WRITER):
        incoming = message(key, sender, at=at)
        sent_at = at - timedelta(hours=1)
        sent = {**message('sent-' + key, OWNER, at=sent_at), 'conversationId': key,
                'sentDateTime': stamp(sent_at), 'toRecipients': [incoming['from']]}
        self.threads[key] = [sent, incoming]
        return incoming

    def seed(self, *rows, **extra):
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('mailbox', canonical({
            'through': stamp(NOW - timedelta(days=1)), 'intake_audited': True,
            'unmapped': list(rows), **extra})))

    def intake(self, *rows, now=NOW):
        self.box.messages.return_value = list(rows)
        mailbox.intake(self.ledger, self.config, self.root, self.box, revision='b' * 40, now=now)
        return self.state()

    def state(self):
        return json.loads(self.ledger.tasks.db.execute(
            "SELECT payload FROM pipeline_state WHERE key='mailbox'").fetchone()[0])

    def staged(self):
        return [r['request']['inputs']['latest_inbound_message_id'] for r in self.ledger.tasks.all()]

    def alias_reply(self, key, at=NOW):
        self.box.match_inbound_sent = Mock(return_value=None)
        self.conversation(key, at)
        reply = message(key, ALIAS, at=at)
        self.threads[key][-1] = reply
        return reply

    def advance_clock(self, **delta):
        later = NOW + timedelta(**delta)
        self.ledger.tasks.clock = lambda: later.timestamp()
        return later

    def register_alias(self, sender):
        contacts = [{'id': 'quill', 'name': 'Nira Quill', 'email': WRITER,
                     'relationship': {'aliases': [sender]}}]
        (self.root / 'tables/contacts.json').write_text(canonical({'contacts': contacts}))

    def test_legacy_alias_without_evidence_marker_ages_locally(self):
        reply = self.alias_reply('legacy', NOW - timedelta(days=20))
        self.seed({**reply, 'intake_reason': mailbox.UNREGISTERED,
                   'checked_at': (NOW - timedelta(days=19)).timestamp()})
        row, = self.intake({**reply, 'id': 'moved'})['unmapped']
        self.assertEqual((row['intake_reason'], row['aged_from']), (mailbox.AGED, mailbox.UNREGISTERED))
        self.assertFalse(row.get('evidence_checked'))
        self.box.research_thread.assert_not_called()

    def test_registered_sender_without_history_ages_in_attention(self):
        first = message('new-topic')
        self.threads['new-topic'] = [first]
        initial, = self.intake(first)['unmapped']
        self.assertEqual(initial['intake_reason'], mailbox.UNREGISTERED)
        self.assertFalse(initial.get('thread_has_sent'))
        row, = self.intake(now=self.advance_clock(days=15))['unmapped']
        self.assertEqual((row['intake_reason'], row['category']), (mailbox.AGED, 'known-contact'))
        self.assertTrue(initial['evidence_checked'])
        self.assertTrue(initial['sender_registered'])
        self.box.research_thread.assert_called_once_with('new-topic')

    def test_sender_registered_after_expiry_without_sent_stays_visible(self):
        first = message('visitor', UNKNOWN)
        self.threads['visitor'] = [first]
        self.box.match_inbound_sent = Mock(return_value=None)
        initial, = self.intake(first)['unmapped']
        self.register_alias(UNKNOWN)
        row, = self.intake(now=self.advance_clock(days=15))['unmapped']
        self.assertEqual((row['intake_reason'], row['category'], row['contact_id']),
                         (mailbox.AGED, 'known-contact', 'quill'))
        self.assertTrue(initial['evidence_checked'])
        self.assertFalse(initial['sender_registered'])
        self.box.research_thread.assert_called_once_with('visitor')

    def test_service_notice_stays_in_attention_after_expiry(self):
        self.config['mailbox'] = {'service_attention_domains': ['service.example.org']}
        notice = message('notice', 'notify@service.example.org', at=NOW - timedelta(days=20))
        self.seed({**notice, 'intake_reason': mailbox.AUTOMATED, 'category': 'service-notice'})
        state = self.intake()
        row, = state['unmapped']
        self.assertEqual((row['intake_reason'], row['aged_from']), (mailbox.AGED, mailbox.AUTOMATED))
        work = mailbox_triage.inventory(state, [], self.root, self.config)
        self.assertEqual([item['category'] for item in work['mailbox_attention']], ['service-notice'])
        self.box.research_thread.assert_not_called()

    def test_only_completed_negative_checks_and_informational_rows_expire(self):
        first = message('checked', UNKNOWN)
        second = message('uncertain', ALIAS)
        self.threads.update(checked=[first], uncertain=[second])
        self.box.match_inbound_sent = Mock(side_effect=[None, TimeoutError('Sent lookup failed')])
        initial = self.intake(first, second)['unmapped']
        self.assertEqual([m['evidence_checked'] for m in initial], [True, False])
        self.box.research_thread.reset_mock()
        Tick(seconds=0).bind(self.ledger)
        boundary = self.intake(first, second, now=self.advance_clock(days=14))
        self.assertEqual(boundary['unmapped'], initial)
        row, = self.intake(first, second, now=self.advance_clock(days=14, seconds=1))['unmapped']
        self.assertEqual((row['id'], row['intake_reason']), ('uncertain', mailbox.AGED))
        self.box.research_thread.assert_not_called()

    def test_registered_bulk_and_attention_survive_legacy_budget_expiry(self):
        at = NOW - timedelta(days=16)
        self.seed({**message('auto', at=at, reason=DEFERRED, auto=True), 'category': 'bulk'},
                  {**message('notice', 'no-reply@service.example.org', at=at, reason=mailbox.AUTOMATED),
                   'category': 'service-notice'},
                  {**checked_stranger('likely', at), 'category': 'likely-contact', 'contact_id': 'quill'},
                  {**message('editorial', UNKNOWN, at=at, reason=DEFERRED), 'category': 'editorial-info'},
                  {**message('digest', UNKNOWN, at=at, reason=mailbox.UNREGISTERED), 'category': 'bulk'})
        rows = self.intake()['unmapped']
        self.assertEqual({m['id']: m['category'] for m in rows},
                         {'auto': 'known-contact', 'notice': 'service-notice', 'likely': 'likely-contact'})
        self.assertTrue(all(m['intake_reason'] == mailbox.AGED for m in rows))
        self.box.research_thread.assert_not_called()

    def test_aged_alias_leaves_when_new_reply_selected(self):
        reply = self.alias_reply('conv')
        self.intake(reply)
        later = self.advance_clock(days=15)
        row, = self.intake(now=later)['unmapped']
        self.assertEqual(row['intake_reason'], mailbox.AGED)
        fresh = {**message('followup', at=later), 'conversationId': 'conv'}
        self.threads['conv'].append(fresh)
        for day in (15, 16, 30):
            state = self.intake(*([fresh] if day == 15 else []), now=self.advance_clock(days=day, minutes=1))
            self.assertEqual(state['unmapped'], [])
        self.assertEqual(self.staged(), [fresh['internetMessageId']])

    def add_inbound_task(self, conversation, key, at=None, *, state='queued', kind='reply', resolved=None):
        link = {'thread_id': conversation, 'latest_inbound_message_id': f'<{key}@example.org>'}
        inputs = dict(link)
        if at is not None:
            inputs['mailbox_observation'] = {'at': stamp(at), 'message_id': link['latest_inbound_message_id']}
        task = self.ledger.tasks.add(pipeline.request(kind, link, 'quill', inputs, 'b' * 40))
        data = {'thread_inputs': resolved} if resolved else {}
        self.ledger.tasks.db.execute('UPDATE tasks SET state=?,data=? WHERE id=?', (state, canonical(data), task['id']))
        return task['id']

    def check_earlier_task(self, reason, state, *, dated=True):
        first = self.conversation('conv', NOW - timedelta(days=30))
        at = NOW - timedelta(days=15 if reason == 'thread changed; retained' else 20)
        later = {**message('r2', at=at), 'conversationId': 'conv'}
        answer = {**self.threads['conv'][0], 'id': 's2', 'internetMessageId': '<s2@example.org>',
                  'sentDateTime': stamp(NOW - timedelta(days=29))}
        self.threads['conv'].extend([answer, later])
        if state:
            self.add_inbound_task('conv', first['id'], NOW - timedelta(days=30) if dated else None, state=state)
        row = {**later, 'intake_reason': reason}
        if reason == mailbox.AGED:
            row['checked_at'] = (NOW - timedelta(hours=3)).timestamp()
        self.seed(row)
        result = self.intake()
        self.assertEqual([(m['id'], m['intake_reason']) for m in result['unmapped']], [('r2', mailbox.AGED)])
        self.assertEqual(result['covered'], [])
        self.assertEqual(result['no_task'], {})
        self.assertEqual(self.box.research_thread.call_args_list,
                         [call('conv')] if reason == 'thread changed; retained' else [])

    def test_budget_row_survives_earlier_verified_task_without_observation(self):
        self.check_earlier_task(DEFERRED, 'verified', dated=False)

    def test_budget_row_survives_earlier_active_task(self):
        self.check_earlier_task(DEFERRED, 'queued')

    def test_aged_row_survives_earlier_verified_task(self):
        self.check_earlier_task(mailbox.AGED, 'verified')

    def test_aged_row_survives_earlier_task_after_thread_read(self):
        self.check_earlier_task('thread changed; retained', 'verified')

    def test_budget_row_ages_without_a_task(self):
        self.check_earlier_task(DEFERRED, None)

    def test_aged_row_retires_for_later_reply_task_only(self):
        old = NOW - timedelta(days=20)
        local = old.astimezone(timezone(timedelta(hours=8)))
        keys = ('handled', 'other', 'same-time', 'earlier', 'invalid', 'future')
        self.seed(*(message(key, at=old, reason=mailbox.AGED) for key in keys))
        self.add_inbound_task('handled', 'first', old - timedelta(days=1), state='verified')
        later = self.add_inbound_task('handled', 'second', old + timedelta(hours=1), state='verified')
        same = self.add_inbound_task('same-time', 'third', local)
        self.add_inbound_task('other', 'fourth', NOW, kind='research')
        self.add_inbound_task('earlier', 'fifth', local - timedelta(microseconds=1))
        self.add_inbound_task('invalid', 'sixth', resolved={'mailbox_observation': {'at': 'invalid'}})
        self.add_inbound_task('future', 'seventh', NOW + timedelta(microseconds=1))
        state = self.intake()
        self.assertEqual([m['id'] for m in state['unmapped']], ['other', 'earlier', 'invalid', 'future'])
        self.assertEqual([(m['id'], m['intake_reason'], m['task_id']) for m in state['covered']],
                         [('handled', 'covered', later), ('same-time', 'covered', same)])
        self.box.research_thread.assert_not_called()

    def test_retained_row_retires_for_exact_message_or_hydrated_observation(self):
        old = NOW - timedelta(days=20)
        self.seed(message('exact', at=old, reason=DEFERRED),
                  message('resolved', at=old, reason=mailbox.AGED),
                  message('retry', at=NOW - timedelta(hours=2), reason=DEFERRED))
        exact = self.add_inbound_task('exact', 'exact', state='verified')
        resolved = self.add_inbound_task('resolved', 'first', old - timedelta(days=1), resolved={
            'thread_id': 'resolved', 'latest_inbound_message_id': '<second@example.org>',
            'mailbox_observation': {'at': stamp(old + timedelta(days=1)), 'message_id': '<second@example.org>'}})
        retry = self.add_inbound_task('retry', 'other', NOW)
        Tick(seconds=0).bind(self.ledger)
        state = self.intake()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual({m['id']: m['task_id'] for m in state['covered']},
                         {'exact': exact, 'resolved': resolved, 'retry': retry})
        self.box.research_thread.assert_not_called()

    def test_unlisted_reply_state_cannot_cover_an_aged_or_exact_row(self):
        self.seed(message('old', at=NOW - timedelta(days=20), reason=mailbox.AGED))
        self.add_inbound_task('old', 'old', NOW, state='unlisted')
        self.add_inbound_task('fresh', 'fresh', NOW, state='unlisted')
        first = message('fresh')
        self.threads['fresh'] = [first]
        state = self.intake(first)
        self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                         {'old': mailbox.AGED, 'fresh': mailbox.UNREGISTERED})
        self.assertEqual(state['covered'], [])

    def test_reply_coverage_takes_priority_over_expiring_a_retained_informational_row(self):
        old = NOW - timedelta(days=20)
        self.seed({**message('notice', UNKNOWN, at=old, reason=DEFERRED), 'category': 'editorial-info'})
        task = self.add_inbound_task('notice', 'later', old + timedelta(days=2))
        state = self.intake()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual([(m['id'], m['task_id']) for m in state['covered']], [('notice', task)])
        self.box.research_thread.assert_not_called()

    def test_earlier_selection_from_incomplete_readback_keeps_later_retained_row(self):
        first = self.conversation('conv', NOW - timedelta(hours=2))
        self.seed({**message('later', at=NOW - timedelta(hours=1), reason=DEFERRED), 'conversationId': 'conv'})
        self.add_inbound_task('conv', 'conv', NOW - timedelta(hours=2), state='verified')
        state = self.intake(first)
        self.assertEqual([m['id'] for m in state['unmapped']], ['later'])
        self.assertEqual([m['id'] for m in state['covered']], ['conv'])
        self.assertEqual(state['no_task'], {})

    def test_earlier_selection_retains_missing_owner_row_for_recheck(self):
        first = self.conversation('conv', NOW - timedelta(hours=2))
        self.add_inbound_task('conv', 'conv', NOW - timedelta(hours=2))
        self.seed({**message('manual', at=NOW - timedelta(hours=1), reason='owner-controlled'),
                   'conversationId': 'conv', 'checked_at': NOW.timestamp(), 'owner_ids': ['quill']})
        state = self.intake(first)
        self.assertEqual([(m['id'], m['intake_reason']) for m in state['unmapped']], [('manual', MISSING)])
        self.assertEqual(state['unmapped'][0]['checked_at'], NOW.timestamp())
        self.intake(now=self.advance_clock(hours=5))
        self.box.research_thread.assert_called_once_with('conv')
        self.assertEqual(state['no_task'], {})

    def test_fresh_selection_records_task_for_prior_retained_row(self):
        fresh = self.conversation('conv')
        old = {**message('earlier', at=NOW - timedelta(minutes=10)), 'conversationId': 'conv'}
        self.threads['conv'].insert(1, old)
        self.seed({**old, 'intake_reason': DEFERRED})
        state = self.intake(fresh)
        task, = self.ledger.tasks.all()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual([(m['id'], m['task_id']) for m in state['covered']], [('earlier', task['id'])])
        self.assertEqual(state['no_task'], {})

    def test_retained_coverage_by_saved_id_without_a_timestamp(self):
        old = message('old', at=NOW - timedelta(days=20), reason=mailbox.AGED)
        self.seed(old, covered=[{**old, 'intake_reason': 'covered', 'task_id': 'reply-fixture'}])
        state = self.intake()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual([m['task_id'] for m in state['covered']], ['reply-fixture'])
        self.box.research_thread.assert_not_called()

    def test_covering_task_preserves_all_retirements_in_one_checkpoint(self):
        old = NOW - timedelta(days=20)
        rows = [{**message(f'old-{i}', at=old, reason=mailbox.AGED), 'conversationId': 'conv'}
                for i in range(21)]
        self.seed(*rows)
        task = self.add_inbound_task('conv', 'later', NOW)
        state = self.intake()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual([(m['id'], m['task_id']) for m in state['covered']], [(m['id'], task) for m in rows])
        self.assertEqual(self.intake(now=self.advance_clock(minutes=1))['covered'], state['covered'][-20:])
        self.box.research_thread.assert_not_called()

    def test_aged_audit_lifetime_does_not_slide_on_replay(self):
        older = NOW - timedelta(days=20)
        first = message('audit', UNKNOWN, at=older)
        self.seed({**first, 'intake_reason': mailbox.AGED, 'aged_from': DEFERRED,
                   'checked_at': NOW.timestamp()})
        row, = self.intake(first, now=self.advance_clock(days=89))['unmapped']
        self.assertEqual(row['checked_at'], NOW.timestamp())
        expired = self.intake(first, now=self.advance_clock(days=90))
        self.assertEqual(expired['unmapped'], [])
        self.assertEqual(expired['exit_audit'], [self.exit_record(first, '90-day AGED retention limit',
                                                                 aged_from=DEFERRED)])
        self.box.research_thread.assert_not_called()

    @staticmethod
    def exit_record(row, reason, **evidence):
        fields = {k: row[k] for k in ('id', 'internetMessageId', 'conversationId', 'receivedDateTime')}
        return {**fields, 'reason': reason, **evidence}

    def test_p3_old_owner_row_manual_reply_is_audited(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        first = self.conversation('held', NOW - timedelta(days=20))
        answer = {**message('answer', OWNER), 'conversationId': 'held',
                  'sentDateTime': stamp(NOW - timedelta(hours=1)), 'toRecipients': [first['from']]}
        self.threads['held'].append(answer)
        self.seed({**first, 'intake_reason': 'owner-controlled', 'checked_at': NOW.timestamp() - 7 * 3600,
                   'owner_ids': ['quill']})
        state = self.intake()
        self.assertEqual((state['unmapped'], state['no_task'], state['covered']), ([], {}, []))
        self.assertEqual(state['exit_audit'], [self.exit_record(first, ANSWERED, sent=answer['internetMessageId'])])
        self.assertEqual(self.intake(now=self.advance_clock(minutes=15))['exit_audit'], state['exit_audit'])
        self.box.research_thread.assert_called_once_with('held')

    def test_manual_reply_audited_when_old_retained_row_is_superseded(self):
        first = self.conversation('held', NOW - timedelta(days=20))
        answer = {**message('answer', OWNER), 'conversationId': 'held',
                  'sentDateTime': stamp(NOW - timedelta(days=1))}
        latest = {**message('latest', ALIAS), 'conversationId': 'held'}
        self.box.match_inbound_sent = Mock(return_value=None)
        self.threads['held'].extend([answer, latest])
        self.seed({**first, 'intake_reason': 'owner-controlled', 'checked_at': NOW.timestamp() - 7 * 3600})
        state = self.intake(latest)
        self.assertEqual([m['id'] for m in state['unmapped']], ['latest'])
        self.assertEqual(state['exit_audit'], [self.exit_record(first, ANSWERED, sent=answer['internetMessageId'])])

    def test_aged_exit_audit_rolls_after_large_batch_and_skips_covered(self):
        old = NOW - timedelta(days=111)
        rows = [{**message(f'old-{i}', at=old, reason=mailbox.AGED), 'aged_from': SUPERSEDED,
                 'checked_at': NOW.timestamp() - 90 * 86400} for i in range(22)]
        self.seed(*rows)
        task = self.add_inbound_task('old-21', 'later', NOW)
        state = self.intake()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual([(m['id'], m['task_id']) for m in state['covered']], [('old-21', task)])
        self.assertEqual(state['exit_audit'], [self.exit_record(row, '90-day AGED retention limit',
                                                                aged_from=SUPERSEDED) for row in rows[:-1]])
        self.assertEqual(self.intake(now=self.advance_clock(minutes=1))['exit_audit'], state['exit_audit'][-20:])
        self.box.research_thread.assert_not_called()

    def test_aged_bad_checked_at_starts_one_repaired_audit_window(self):
        self.seed(*({**message(f'bad-{i}', at=NOW - timedelta(days=20), reason=mailbox.AGED),
                     'checked_at': value} for i, value in enumerate(('corrupt', True, {}, None))))
        for day in (0, 89):
            rows = self.intake(now=self.advance_clock(days=day))['unmapped']
            self.assertEqual([m['checked_at'] for m in rows], [NOW.timestamp()] * 4)
        self.assertEqual(len(self.intake(now=self.advance_clock(days=90))['exit_audit']), 4)
        self.box.research_thread.assert_not_called()

    def test_owner_thread_readback_cannot_restart_an_aged_lifetime(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        earlier = self.conversation('manual', NOW - timedelta(days=110))
        later = {**message('latest'), 'conversationId': 'manual'}
        self.threads['manual'].append(later)
        self.seed({**earlier, 'intake_reason': mailbox.AGED, 'aged_from': SUPERSEDED,
                   'checked_at': NOW.timestamp() - 90 * 86400})
        state = self.intake(later)
        self.assertEqual([(r['id'], r['intake_reason']) for r in state['unmapped']], [('latest', 'owner-controlled')])
        self.assertEqual(state['exit_audit'], [self.exit_record(earlier, '90-day AGED retention limit',
                                                                aged_from=SUPERSEDED)])
        self.box.research_thread.assert_called_once_with('manual')

    def test_registered_sender_without_history_observes_six_hour_pause(self):
        first = message('new-topic')
        self.threads['new-topic'] = [first]
        initial, = self.intake(first)['unmapped']
        self.box.research_thread.reset_mock()
        for minute in (10, 20, 30):
            state = self.intake(now=self.advance_clock(minutes=minute))
            self.assertEqual(state['unmapped'], [initial])
        self.box.research_thread.assert_not_called()
        self.intake(now=self.advance_clock(hours=6))
        self.box.research_thread.assert_called_once_with('new-topic')

    def test_registration_change_bypasses_pause_once_even_on_replay(self):
        first = message('visitor', UNKNOWN)
        self.threads['visitor'] = [first]
        self.box.match_inbound_sent = Mock(return_value=None)
        self.intake(first)
        self.register_alias(UNKNOWN)
        self.box.research_thread.reset_mock()
        self.intake(now=self.advance_clock(minutes=1))
        self.intake(first, now=self.advance_clock(minutes=2))
        self.box.research_thread.assert_called_once_with('visitor')
        self.register_alias(ALIAS)
        row, = self.intake(now=self.advance_clock(minutes=3))['unmapped']
        self.assertFalse(row['sender_registered'])
        self.assertEqual(self.box.research_thread.call_count, 2)

    def test_legacy_registration_change_wakes_only_the_now_registered_sender(self):
        fresh = self.conversation('new-contact', NOW - timedelta(hours=1))
        unknown = message('unknown', UNKNOWN, at=NOW - timedelta(hours=1))
        self.seed(*({**m, 'intake_reason': mailbox.UNREGISTERED, 'checked_at': NOW.timestamp() - 60}
                    for m in (fresh, unknown)))
        state = self.intake(fresh)
        self.assertEqual(self.box.research_thread.call_args_list, [call('new-contact')])
        self.assertEqual(self.staged(), [fresh['internetMessageId']])
        self.assertEqual([m['id'] for m in state['unmapped']], ['unknown'])

    def test_registered_machine_sender_stays_local_on_replay_and_expiry(self):
        sender = 'noreply@journal.example.org'
        self.register_alias(sender)
        notice = message('jn', sender)
        self.threads['jn'] = [notice]
        for hours in (0, 1, 7):
            state = self.intake(notice, now=self.advance_clock(hours=hours))
            row, = state['unmapped']
            self.assertEqual(row['intake_reason'], 'registered machine sender; operator review')
            self.assertEqual(row['category'], 'known-contact')
            self.assertEqual(state['machine_notice_count'], 0)
        aged, = self.intake(now=self.advance_clock(days=15))['unmapped']
        self.assertEqual((aged['intake_reason'], aged['aged_from']),
                         (mailbox.AGED, 'registered machine sender; operator review'))
        self.box.research_thread.assert_not_called()
        self.assertEqual(self.staged(), [])

    def test_registered_machine_sender_replaces_false_missing_readback_reason(self):
        sender = 'no-reply@journal.example.org'
        self.register_alias(sender)
        self.seed({**message('legacy', sender, reason='Inbox message missing from conversation readback; retained'),
                   'category': 'known-contact', 'checked_at': NOW.timestamp(), 'thread_has_sent': True})
        row, = self.intake()['unmapped']
        self.assertEqual(row['intake_reason'], 'registered machine sender; operator review')
        self.assertTrue(row['thread_has_sent'])
        self.box.research_thread.assert_not_called()

    def test_cooldown_does_not_hide_a_different_conversation_with_the_same_id(self):
        first = self.conversation('new')
        other = {**checked_stranger('other', NOW), 'internetMessageId': first['internetMessageId'],
                 'checked_at': NOW.timestamp()}
        self.seed(other)
        self.intake(first)
        self.box.research_thread.assert_called_once_with('new')
        self.assertEqual(self.staged(), [first['internetMessageId']])

    def test_alias_reply_registered_after_expiry(self):
        at = NOW - timedelta(days=13)
        reply = self.alias_reply('alias', at)
        first, = self.intake(reply)['unmapped']
        self.assertEqual(first['intake_reason'], mailbox.UNREGISTERED)
        contacts = [{'id': 'quill', 'name': 'Nira Quill', 'email': WRITER,
                     'relationship': {'aliases': [ALIAS]}}]
        (self.root / 'tables/contacts.json').write_text(canonical({'contacts': contacts}))
        later = at + timedelta(days=16)
        self.ledger.tasks.clock = lambda: later.timestamp()
        state = self.intake(now=later)
        self.assertEqual([(m['id'], m['intake_reason']) for m in state['unmapped']],
                         [('alias', mailbox.AGED)])
        self.assertTrue(first['thread_has_sent'])
        work = mailbox_triage.inventory(state, [], self.root, self.config)
        self.assertEqual(work['mailbox_category_counts'], {'known-contact': 1})
        self.assertEqual(work['mailbox_attention'][0]['contact_id'], 'quill')
        self.assertEqual(self.staged(), [])

    def test_q2f_same_tick_registered_predecessor_stays_in_attention(self):
        first, latest = self.superseding_pair()
        self.seed()
        rows = self.check_superseded(first, latest, minutes=(0, 15, 359))
        self.assertEqual((rows['conv']['category'], rows['conv']['contact_id']), ('known-contact', 'quill'))
        state = self.intake(now=self.advance_clock(days=15))
        rows = {m['id']: m for m in state['unmapped']}
        self.assertEqual({k: m['aged_from'] for k, m in rows.items()},
                         {'conv': SUPERSEDED, 'next-conv': mailbox.UNREGISTERED})
        self.assertTrue(all(m['intake_reason'] == mailbox.AGED and m['thread_has_sent'] for m in rows.values()))
        work = mailbox_triage.inventory(state, [], self.root, self.config)
        self.assertEqual(work['mailbox_attention'][0]['category'], 'known-contact')
        self.assertEqual(work['mailbox_attention'][0]['contact_id'], 'quill')
        self.assertEqual(self.staged(), [])

    def test_q2f_registered_alias_covers_same_tick_predecessor(self):
        first, latest = self.superseding_pair()
        self.intake(latest, first)
        self.register_alias(ALIAS)
        state = self.intake(now=self.advance_clock(minutes=15))
        self.assertEqual(self.staged(), [latest['internetMessageId']])
        self.assertEqual(state['unmapped'], [])
        task, = self.ledger.tasks.all()
        self.assertEqual({m['id']: m['task_id'] for m in state['covered']},
                         {'conv': task['id'], 'next-conv': task['id']})

    def linked_pair(self):
        from managed.registry import people
        first, latest = self.superseding_pair()
        self.box.match_inbound_sent.return_value = {
            'person': people(self.root)[0], 'sent': self.threads['conv'][0], 'match': 'subject-within-90-days'}
        return first, latest

    def test_q2f_linked_alias_owner_hold_keeps_registered_predecessor(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        first, latest = self.linked_pair()
        rows = self.check_superseded(first, latest, minutes=(0, 15), selected='owner-controlled')
        self.assertEqual(rows['conv']['category'], 'known-contact')
        self.assertEqual(rows['next-conv']['owner_ids'], ['quill'])

    def test_q2f_linked_alias_stages_without_retaining_predecessor(self):
        first, latest = self.linked_pair()
        state = self.intake(first, latest)
        self.assertEqual(self.staged(), [latest['internetMessageId']])
        self.assertEqual(state['unmapped'], [])
        self.assertEqual(state['no_task'][digest(first['internetMessageId'])]['selected'],
                         latest['internetMessageId'])

    def test_q8_old_cursor_retains_same_tick_registered_predecessor(self):
        latest = self.alias_reply('late', NOW - timedelta(days=18))
        first = {**message('early', at=NOW - timedelta(days=20)), 'conversationId': 'late'}
        self.threads['late'][0]['sentDateTime'] = stamp(NOW - timedelta(days=21))
        self.threads['late'].insert(1, first)
        self.seed(through=stamp(NOW - timedelta(days=21)))
        state = self.intake(first, latest)
        rows = {m['id']: m for m in state['unmapped']}
        self.assertEqual((rows['early']['aged_from'], rows['early']['category']), (SUPERSEDED, 'known-contact'))
        self.assertEqual(rows['late']['aged_from'], mailbox.UNREGISTERED)
        self.assertEqual(state['no_task'], {})
        self.assertFalse(state.get('exit_audit'))

    def test_q8_other_no_task_exits_audit_only_past_fourteen_days(self):
        boundary = NOW - timedelta(days=14)
        older = boundary - timedelta(seconds=1)
        self.seed(through=stamp(older))
        own = message('own', OWNER, at=older)
        recent = message('boundary', OWNER, at=boundary)
        first = message('alias', ALIAS, at=older)
        latest = {**message('latest', UNKNOWN, at=boundary), 'conversationId': 'alias'}
        self.threads['alias'] = [first, latest]
        self.box.match_inbound_sent = Mock(return_value=None)
        state = self.intake(own, recent, first, latest)
        self.assertEqual(list(state['no_task']), [digest(recent['internetMessageId'])])
        self.assertEqual(state['exit_audit'], [
            self.exit_record(own, 'mailbox owner is the sender'),
            self.exit_record(first, 'newer incoming message selected for this conversation',
                             selected=latest['internetMessageId'])])

    def superseding_pair(self, key='conv', sender=ALIAS):
        self.box.match_inbound_sent = Mock(return_value=None)
        first = self.conversation(key, NOW - timedelta(hours=2))
        latest = {**message('next-' + key, sender, at=NOW - timedelta(hours=1)), 'conversationId': key}
        self.threads[key].append(latest)
        return first, latest

    def check_superseded(self, *arrivals, minutes=(0, 10, 20, 30), selected=mailbox.UNREGISTERED):
        for minute in minutes:
            state = self.intake(*(arrivals if minute == 0 else ()), now=self.advance_clock(minutes=minute))
            rows = {m['id']: m for m in state['unmapped']}
            self.assertEqual({k: m['intake_reason'] for k, m in rows.items()},
                             {'conv': SUPERSEDED, 'next-conv': selected})
            self.assertEqual(rows['conv']['checked_at'], NOW.timestamp())
            self.assertTrue(rows['conv']['thread_has_sent'])
            self.assertTrue(rows['conv']['sender_registered'])
            self.assertNotIn('read_failed_at', rows['conv'])
            if selected == mailbox.UNREGISTERED:
                self.assertIs(rows['next-conv']['sender_registered'], False)
                self.assertTrue(rows['next-conv']['superseded_registered'])
            self.assertEqual(state['no_task'], {})
        self.box.research_thread.assert_called_once_with('conv')
        self.assertEqual(self.staged(), [])
        return rows

    def test_p1_retained_registered_superseded_by_unlinked_alias(self):
        first, latest = self.superseding_pair()
        self.seed({**first, 'intake_reason': DEFERRED})
        self.check_superseded(latest, minutes=(0, 10, 20, 30, 359))
        state = self.intake(now=self.advance_clock(hours=6))
        self.assertEqual(self.box.research_thread.call_count, 2)
        self.assertEqual({m['checked_at'] for m in state['unmapped']}, {NOW.timestamp() + 21600})

    def test_p2b_retained_budget_row_behind_fresh_owner_hold(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        first, latest = self.superseding_pair(sender=WRITER)
        self.seed({**first, 'intake_reason': DEFERRED},
                  {**latest, 'intake_reason': 'owner-controlled', 'checked_at': NOW.timestamp() - 300,
                   'owner_ids': ['quill']})
        rows = self.check_superseded(selected='owner-controlled')
        self.assertEqual(rows['next-conv']['owner_ids'], ['quill'])

    def test_p6_successful_read_clears_prior_read_failure(self):
        first, latest = self.superseding_pair()
        self.seed({**first, 'intake_reason': mailbox.READ_FAILED, 'checked_at': NOW.timestamp() - 3600},
                  {**latest, 'intake_reason': mailbox.UNREGISTERED, 'checked_at': NOW.timestamp() - 1800})
        self.check_superseded(minutes=(0, 20, 40))

    def test_p7_superseded_rows_yield_the_next_tick_to_a_fresh_alias(self):
        count = 3
        seeded = []
        for i in range(count):
            first, latest = self.superseding_pair(f'conv-{i}')
            seeded.extend([{**first, 'intake_reason': DEFERRED},
                           {**latest, 'intake_reason': mailbox.UNREGISTERED, 'checked_at': NOW.timestamp() - 300,
                            'sender_registered': False, 'evidence_checked': True}])
        self.seed(*seeded)
        fresh = self.alias_reply('fresh', NOW - timedelta(minutes=1))
        reads = []
        reasons = []
        for minute in (0, 10, 20, 359):
            self.box.research_thread.reset_mock()
            tick = Tick(seconds=count, clock=lambda: self.box.research_thread.call_count)
            tick.bind(self.ledger)
            state = self.intake(*([fresh] if not minute else []), now=self.advance_clock(minutes=minute))
            tick.finish()
            reads.append([c.args[0] for c in self.box.research_thread.call_args_list])
            reasons.append(next(m['intake_reason'] for m in state['unmapped'] if m['id'] == 'fresh'))
        self.assertEqual(reads, [[f'conv-{i}' for i in range(count)], ['fresh'], [], []])
        self.assertEqual(reasons, [DEFERRED] + [mailbox.UNREGISTERED] * 3)
        self.assertEqual(sum(m['intake_reason'] == SUPERSEDED for m in state['unmapped']), count)

    def test_p8_legacy_unregistered_now_registered_and_superseded(self):
        first, latest = self.superseding_pair()
        self.seed({**first, 'intake_reason': mailbox.UNREGISTERED, 'checked_at': NOW.timestamp() - 1800,
                   'evidence_checked': True})
        rows = self.check_superseded(latest)
        self.assertTrue(rows['conv']['evidence_checked'])

    def test_q6_due_superseded_rechecks_follow_fresh_alias(self):
        seeded = []
        for i in range(3):
            first, latest = self.superseding_pair(f'due-{i}')
            seeded.extend([{**first, 'intake_reason': SUPERSEDED, 'checked_at': NOW.timestamp() - 7 * 3600,
                            'sender_registered': True, 'thread_has_sent': True},
                           {**latest, 'intake_reason': mailbox.UNREGISTERED, 'checked_at': NOW.timestamp() - 3600,
                            'sender_registered': False, 'thread_has_sent': True,
                            'evidence_checked': True, 'superseded_registered': True}])
        self.seed(*seeded)
        fresh = self.alias_reply('fresh', NOW - timedelta(minutes=1))
        for minute, expected in [(0, ['fresh', 'due-0', 'due-1']), (15, ['due-2'])]:
            self.box.research_thread.reset_mock()
            tick = Tick(seconds=3, clock=lambda: self.box.research_thread.call_count)
            tick.bind(self.ledger)
            state = self.intake(*([fresh] if not minute else []), now=self.advance_clock(minutes=minute))
            tick.finish()
            self.assertEqual(self.box.research_thread.call_args_list, [call(key) for key in expected])
            rows = {m['id']: m['intake_reason'] for m in state['unmapped']}
            self.assertEqual(rows['fresh'], mailbox.UNREGISTERED)
            self.assertEqual([rows[f'due-{i}'] for i in range(3)], [SUPERSEDED] * 3)

    def test_readback_distinguishes_present_and_missing_even_at_deadline(self):
        first, latest = self.superseding_pair(sender=WRITER)
        absent = {**message('absent', at=NOW - timedelta(minutes=20)), 'conversationId': 'conv'}
        self.seed({**first, 'intake_reason': 'bounded; retained'},
                  {**absent, 'intake_reason': mailbox.READ_FAILED, 'checked_at': NOW.timestamp() - 3600})
        refusal = {'id': 'declined', 'active': True, 'name': 'Nira Quill', 'emails': [WRITER]}
        (self.root / 'tables/refusals.json').write_text(canonical({'refusals': [refusal]}))
        Tick(seconds=1, clock=lambda: self.box.research_thread.call_count).bind(self.ledger)
        state = self.intake(latest)
        rows = {m['id']: m for m in state['unmapped']}
        self.assertEqual(rows['conv']['intake_reason'], SUPERSEDED)
        self.assertEqual(rows['absent']['intake_reason'], MISSING)
        self.assertEqual(rows['next-conv']['intake_reason'], mailbox.REFUSAL_BLOCKED)
        for key in ('conv', 'absent'):
            self.assertEqual(rows[key]['checked_at'], NOW.timestamp())
            self.assertTrue(rows[key]['thread_has_sent'])
        del self.ledger.tick
        self.intake(now=self.advance_clock(minutes=20))
        self.box.research_thread.assert_called_once_with('conv')

    def test_superseded_exits_locally_for_task_sent_and_age(self):
        old = NOW - timedelta(days=14)
        rows = [{**message(key, at=old, reason=SUPERSEDED), 'sender_registered': True,
                 'checked_at': NOW.timestamp() - 21600, 'thread_has_sent': True, 'evidence_checked': True}
                for key in ('manual', 'covered', 'aged')]
        self.seed(*rows)
        task = self.add_inbound_task('covered', 'newer', NOW)
        reply = {**message('manual-sent', OWNER), 'conversationId': 'manual', 'sentDateTime': stamp(NOW)}
        self.box.sent = [reply, {**reply, 'conversationId': 'aged', 'isDraft': True}]
        Tick(seconds=0).bind(self.ledger)
        state = self.intake()
        self.assertEqual(state['no_task'][digest(rows[0]['internetMessageId'])]['sent'], reply['internetMessageId'])
        self.assertEqual([(m['id'], m['task_id']) for m in state['covered']], [('covered', task)])
        self.assertEqual([(m['id'], m['intake_reason']) for m in state['unmapped']], [('aged', SUPERSEDED)])
        del self.ledger.tick
        aged, = self.intake(now=self.advance_clock(seconds=1))['unmapped']
        self.assertEqual((aged['intake_reason'], aged['aged_from']), (mailbox.AGED, SUPERSEDED))
        self.assertTrue(aged['thread_has_sent'] and aged['sender_registered'] and aged['evidence_checked'])
        self.box.research_thread.assert_not_called()

    def test_superseded_task_after_cooldown_needs_no_extra_read(self):
        first = self.conversation('conv', NOW - timedelta(hours=8))
        self.seed({**first, 'intake_reason': SUPERSEDED, 'checked_at': NOW.timestamp() - 21600})
        task = self.add_inbound_task('conv', 'later', NOW - timedelta(minutes=20))
        state = self.intake()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual(state['covered'][0]['task_id'], task)
        self.box.research_thread.assert_not_called()

    def test_later_group_readback_replaces_deferred_failures_and_releases_answered(self):
        first, latest = self.superseding_pair()
        absent = {**message('absent', at=NOW - timedelta(minutes=5)), 'conversationId': 'conv'}
        answered = {**message('answered', at=NOW - timedelta(hours=4)), 'conversationId': 'conv'}
        self.threads['conv'].insert(0, answered)
        self.seed(*({**m, 'intake_reason': mailbox.READ_FAILED, 'checked_at': NOW.timestamp() - 60,
                     'read_failure_cooldown': 21600} for m in (first, absent, answered)))
        state = self.intake(latest)
        rows = {m['id']: m for m in state['unmapped']}
        self.assertEqual({k: m['intake_reason'] for k, m in rows.items()},
                         {'conv': SUPERSEDED, 'absent': MISSING, 'next-conv': mailbox.UNREGISTERED})
        self.assertEqual(state['no_task'][digest(answered['internetMessageId'])]['sent'], '<sent-conv@example.org>')
        for row in rows.values():
            self.assertNotIn('read_failure_cooldown', row)
            self.assertEqual(row['checked_at'], NOW.timestamp())
        self.intake(now=self.advance_clock(minutes=20))
        self.box.research_thread.assert_called_once_with('conv')

    def test_later_group_readback_reclassifies_selected_legacy_row_once(self):
        latest = message('selected', UNKNOWN, at=NOW - timedelta(minutes=5))
        first = {**message('first', ALIAS, at=NOW - timedelta(minutes=10)), 'conversationId': 'selected'}
        self.threads['selected'] = [first, latest]
        self.box.match_inbound_sent = Mock(return_value=None)
        self.seed({**latest, 'intake_reason': mailbox.UNREGISTERED, 'checked_at': NOW.timestamp() - 120},
                  {**first, 'intake_reason': DEFERRED})
        state = self.intake()
        rows = {m['id']: m for m in state['unmapped']}
        self.assertEqual(rows['first']['intake_reason'], SUPERSEDED)
        self.assertIs(rows['selected']['sender_registered'], False)
        self.assertEqual(rows['selected']['checked_at'], NOW.timestamp())
        self.box.research_thread.assert_called_once_with('selected')

    def test_superseded_first_read_uses_later_snapshot_sent_even_if_missing_in_thread(self):
        first, latest = self.superseding_pair()
        answer = {**message('answer', OWNER), 'conversationId': 'conv',
                  'sentDateTime': stamp(NOW - timedelta(minutes=90))}
        self.box.sent = [answer, {**answer, 'id': 'draft', 'isDraft': True, 'sentDateTime': stamp(NOW)}]
        self.seed({**first, 'intake_reason': DEFERRED})
        state = self.intake(latest)
        self.assertEqual([m['id'] for m in state['unmapped']], ['next-conv'])
        self.assertEqual(state['no_task'][digest(first['internetMessageId'])]['sent'], answer['internetMessageId'])
        self.box.research_thread.assert_called_once_with('conv')

    def test_superseded_preserves_prior_registration_and_negative_evidence_marker(self):
        first, latest = self.superseding_pair()
        first = {**first, 'from': message('other', UNKNOWN)['from']}
        self.threads['conv'][1] = first
        self.seed({**first, 'intake_reason': mailbox.UNREGISTERED, 'checked_at': NOW.timestamp() - 60,
                   'sender_registered': True, 'evidence_checked': False})
        state = self.intake(latest)
        row = next(m for m in state['unmapped'] if m['id'] == 'conv')
        self.assertEqual(row['intake_reason'], SUPERSEDED)
        self.assertIs(row['sender_registered'], True)
        self.assertIs(row['evidence_checked'], False)

    def test_unseen_fresh_row_in_already_read_conversation_keeps_missing_reason(self):
        first = self.conversation('conv', NOW - timedelta(hours=2))
        later = {**message('later', ALIAS, at=NOW - timedelta(minutes=1)), 'conversationId': 'conv'}
        state = self.intake(first, later)
        self.assertEqual([(r['id'], r['intake_reason']) for r in state['unmapped']], [('later', MISSING)])
        self.assertEqual(state['no_task'], {})
        self.assertEqual(self.staged(), [first['internetMessageId']])
        self.intake(now=self.advance_clock(hours=5))
        self.box.research_thread.assert_called_once_with('conv')

    def test_missing_retained_id_on_inclusive_replay_is_checked_once(self):
        first = self.conversation('missing', NOW - timedelta(minutes=10))
        self.threads['missing'] = []
        self.seed({**first, 'intake_reason': DEFERRED})
        state = self.intake({**first, 'id': 'moved'})
        self.assertEqual([m['intake_reason'] for m in state['unmapped']], [MISSING])
        self.intake(first, now=self.advance_clock(hours=5))
        self.box.research_thread.assert_called_once_with('missing')

    def test_partial_recheck_cannot_stage_a_previously_superseded_message(self):
        first, latest = self.superseding_pair()
        self.seed({**first, 'intake_reason': DEFERRED})
        self.intake(latest)
        self.threads['conv'].pop()
        self.box.research_thread.reset_mock()
        for minute in (360, 370):
            state = self.intake(now=self.advance_clock(minutes=minute))
            self.assertEqual(self.staged(), [])
            self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                             {'conv': SUPERSEDED, 'next-conv': MISSING})
        self.box.research_thread.assert_called_once_with('conv')

    def check_retained_read_error(self, error, *, cold_reason=mailbox.UNREGISTERED):
        old = self.conversation('retry', NOW - timedelta(days=2))
        fresh = self.conversation('arrival')
        stranger = message('cold', UNKNOWN)
        self.threads['cold'] = [stranger]
        self.box.match_inbound_sent = Mock(return_value=None)
        self.seed({**old, 'intake_reason': DEFERRED})

        def read(key):
            if key == 'retry':
                raise error
            return self.threads[key]

        self.box.research_thread.side_effect = read
        with self.assertRaises(type(error)):
            self.intake(fresh, stranger)
        state = self.state()
        self.assertEqual(state['through'], stamp(NOW))
        self.assertEqual(self.staged(), [fresh['internetMessageId']])
        self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                         {'retry': 'thread read failed; retained', 'cold': cold_reason})

    def test_http_429_on_retained(self):
        self.check_retained_read_error(HTTPError('https://example.org', 429, 'Too Many Requests',
                                                {}, io.BytesIO()), cold_reason=DEFERRED)

    def check_q1_auth_recovery(self, status):
        rows = [self.conversation(f'auth-{i}', NOW - timedelta(minutes=5)) for i in range(3)]
        self.seed()
        self.box.research_thread.side_effect = HTTPError('https://example.org', status, 'Denied', {}, io.BytesIO())
        with self.assertRaises(HTTPError) as raised:
            self.intake(*rows)
        self.assertEqual(raised.exception.code, status)
        self.box.research_thread.assert_called_once_with('auth-0')
        self.assertEqual(self.staged(), [])
        state = self.state()
        self.assertEqual(state['through'], stamp(NOW))
        failed, *waiting = state['unmapped']
        self.assertEqual((failed['intake_reason'], failed['checked_at']), (mailbox.READ_FAILED, NOW.timestamp()))
        self.assertEqual(failed['read_failure_status'], status)
        self.assertEqual(failed.get('read_failure_cooldown', 900), 900)
        self.assertEqual([(m['intake_reason'], m['category_reason']) for m in waiting],
                         [(DEFERRED, f'Thread reads paused after HTTP {status}')] * 2)
        self.box.research_thread.reset_mock()
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.assertEqual(self.intake(now=self.advance_clock(minutes=15))['unmapped'], [])
        self.assertEqual(self.box.research_thread.call_args_list, [call('auth-1'), call('auth-2'), call('auth-0')])
        self.assertCountEqual(self.staged(), [m['internetMessageId'] for m in rows])

    def test_q1_401_mid_tick(self):
        self.check_q1_auth_recovery(401)

    def test_q1_403_mid_tick(self):
        self.check_q1_auth_recovery(403)

    def blocked_threads(self, *keys, retained=(), bounces=()):
        self.failures = dict.fromkeys(keys, 403)

        def read(key):
            if key in self.failures:
                raise HTTPError('https://example.org', self.failures[key], 'Denied', {}, io.BytesIO())
            return self.threads[key]

        self.box.research_thread.side_effect = read
        self.box.match_inbound_sent = Mock(return_value=None)
        (self.root / 'tables/contacts.json').write_text(canonical({'contacts': [
            {'id': 'quill', 'name': 'Nira Quill', 'email': WRITER},
            {'id': 'vale', 'name': 'Orin Vale', 'email': OTHER}]}))
        self.seed(*retained, bounces=list(bounces))

    def auth_arrivals(self):
        return (self.conversation('x', NOW - timedelta(minutes=10)),
                self.conversation('y', NOW - timedelta(minutes=9), OTHER),
                self.conversation('u', NOW - timedelta(minutes=8), UNKNOWN))

    def auth_tick(self, *rows, seconds=0, report=None):
        self.box.research_thread.reset_mock()
        now = self.advance_clock(seconds=seconds)
        if report:
            with self.assertRaises(HTTPError) as raised:
                self.intake(*rows, now=now)
            self.assertEqual(raised.exception.code, report)
        else:
            self.intake(*rows, now=now)
        self.assertEqual(self.state()['through'], stamp(now))
        return [c.args[0] for c in self.box.research_thread.call_args_list]

    def bounded_tick(self, limit, index, *rows, report=None):
        self.box.research_thread.reset_mock()
        tick = Tick(seconds=limit, clock=lambda: self.box.research_thread.call_count)
        tick.bind(self.ledger)
        try:
            reads = self.auth_tick(*rows, seconds=index * 960, report=report)
            self.assertLessEqual(len(reads), limit)
            return reads
        finally:
            tick.finish()
            del self.ledger.tick

    def registered_outage(self, limit, retained=(), status=401):
        self.blocked_threads(retained=retained)
        self.failures['r'] = status
        r = self.conversation('r', NOW - timedelta(minutes=1))
        self.assertEqual(self.bounded_tick(limit, 0, r, report=status), ['r'])
        self.assertFalse(self.staged())
        self.failures.clear()

    def check_registered_recovery(self, backlog):
        self.registered_outage(3, backlog)
        reads = self.bounded_tick(3, 1)
        self.assertEqual(reads[0], 'r')
        self.assertEqual(self.staged(), ['<r@example.org>'])
        for index in range(2, 5):
            reads.extend(self.bounded_tick(3, index))
        self.assertCountEqual(reads[1:], [row['id'] for row in backlog])

    def test_j1_registered_retry_before_due_unregistered_rechecks(self):
        backlog = []
        for i in range(6):
            row = checked_stranger(f'g{i}', NOW - timedelta(days=1))
            self.threads[row['id']] = [row]
            backlog.append({**row, 'checked_at': NOW.timestamp() - 7 * 3600})
        self.check_registered_recovery(backlog)

    def test_j2_registered_retry_under_continuous_arrivals(self):
        self.registered_outage(4)
        for index in range(1, 9):
            at = NOW + timedelta(minutes=16 * index)
            arrivals = [self.conversation(f'v{index}x{i}', at - timedelta(minutes=3-i), UNKNOWN)
                        for i in range(3)]
            fresh = self.conversation(f'n{index}', at - timedelta(minutes=1), OTHER)
            reads = self.bounded_tick(4, index, *arrivals, fresh)
            self.assertEqual(len(reads), 4)
            self.assertEqual(reads[0], fresh['id'])
            if index == 1:
                self.assertEqual(reads[1], 'r')
            self.assertIn(fresh['internetMessageId'], self.staged())
            self.assertEqual(self.staged().count('<r@example.org>'), 1)

    def test_j4_registered_retry_before_due_owner_rechecks(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Orin Vale']}))
        backlog = [{**self.conversation(f'o{i}', NOW - timedelta(days=1), OTHER),
                    'intake_reason': 'owner-controlled', 'owner_ids': ['vale'],
                    'checked_at': NOW.timestamp() - 7 * 3600} for i in range(6)]
        self.check_registered_recovery(backlog)

    def test_repeated_denial_yields_only_one_turn_on_a_one_read_tick(self):
        self.registered_outage(1, status=403)
        self.failures['r'] = 403
        self.assertEqual(self.bounded_tick(1, 1, report=403), ['r'])
        self.failures.clear()
        for index, expected in [(2, 'v2'), (3, 'r')]:
            fresh = self.conversation(f'v{index}', NOW + timedelta(minutes=16 * index - 1), UNKNOWN)
            self.assertEqual(self.bounded_tick(1, index, fresh), [expected])
        self.assertEqual(self.staged(), ['<r@example.org>'])

    def test_repeated_pause_cannot_block_the_only_due_recheck(self):
        row = checked_stranger('g', NOW - timedelta(days=1))
        self.threads['g'] = [row]
        self.registered_outage(3, [{**row, 'checked_at': NOW.timestamp() - 7 * 3600}], status=403)
        self.failures['r'] = 403
        self.assertEqual(self.bounded_tick(3, 1, report=403), ['r'])
        self.assertEqual(self.bounded_tick(3, 2), ['g', 'r'])
        failed = next(m for m in self.state()['unmapped'] if m['id'] == 'r')
        self.assertEqual(failed['read_failure_cooldown'], 900)
        self.assertTrue(failed['read_denial_continued'])

    def check_intermittent_outage(self, status):
        self.blocked_threads()
        for index in range(3):
            key = f'x{index}'
            self.failures[key] = status
            row = self.conversation(key, NOW + timedelta(minutes=16 * index - 1))
            self.assertEqual(self.auth_tick(row, seconds=index * 960, report=status), [key])
        y = self.conversation('y', NOW + timedelta(minutes=47), OTHER)
        self.assertEqual(self.auth_tick(y, seconds=48 * 60), ['y', 'x0', 'x1'])
        self.assertEqual([m['read_failure_cooldown'] for m in self.state()['unmapped']], [900] * 3)
        self.failures.clear()
        self.assertCountEqual(self.auth_tick(seconds=64 * 60), ['x2', 'x1', 'x0'])
        self.assertCountEqual(self.staged(), [f'<{key}@example.org>' for key in ('x0', 'x1', 'x2', 'y')])
        self.assertEqual(self.state()['unmapped'], [])

    def test_h3_intermittent_403(self):
        self.check_intermittent_outage(403)

    def test_h3b_intermittent_401(self):
        self.check_intermittent_outage(401)

    def test_l1_quiet_outage_recovers_after_three_denials(self):
        self.blocked_threads()
        self.box.research_thread.side_effect = HTTPError('https://example.org', 401, 'Denied', {}, io.BytesIO())
        r = self.conversation('r', NOW - timedelta(minutes=1))
        for tick in range(3):
            self.auth_tick(*([r] if tick == 0 else []), seconds=960 * tick, report=401 if tick < 2 else None)
            self.assertFalse(self.staged())
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.assertEqual(self.auth_tick(seconds=2880), ['r'])
        self.assertEqual(self.staged(), ['<r@example.org>'])
        self.assertFalse(self.state()['unmapped'])

    def test_l3_mid_tick_outage_lasts_one_more_tick(self):
        self.blocked_threads()
        y = self.conversation('y', NOW - timedelta(minutes=3), OTHER)
        x = self.conversation('x', NOW - timedelta(minutes=2))
        u = self.conversation('u', NOW - timedelta(minutes=1), UNKNOWN)
        denied = HTTPError('https://example.org', 403, 'Denied', {}, io.BytesIO())
        self.box.research_thread.side_effect = [self.threads['y'], denied, denied]
        self.assertEqual(self.auth_tick(y, x, u, report=403), ['y', 'x', 'u'])
        self.assertTrue(next(m for m in self.state()['unmapped'] if m['id'] == 'x')['read_denial_continued'])
        self.box.research_thread.side_effect = denied
        self.auth_tick(seconds=960, report=403)
        self.assertEqual(self.staged(), ['<y@example.org>'])
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.assertCountEqual(self.auth_tick(seconds=1920), ['x', 'u'])
        self.assertCountEqual(self.staged(), ['<y@example.org>', '<x@example.org>'])
        self.assertEqual([m['id'] for m in self.state()['unmapped']], ['u'])

    def quiet_tick(self, tick, alarms, *rows, status=403):
        self.box.research_thread.reset_mock()
        now = self.advance_clock(seconds=tick * 960)
        try:
            self.intake(*rows, now=now)
        except HTTPError as error:
            self.assertEqual(error.code, status)
            alarms.append(tick)
        self.assertEqual(self.state()['through'], stamp(now))
        return [c.args[0] for c in self.box.research_thread.call_args_list]

    def quiet_recovery(self, key, sender, heal):
        self.blocked_threads('r1', 'r2', key)
        rows = [self.conversation('r1', NOW - timedelta(minutes=9)),
                self.conversation('r2', NOW - timedelta(minutes=8), OTHER),
                self.conversation(key, NOW - timedelta(minutes=1), sender)]
        alarms, recovered = [], []
        total = 0
        for tick in range(12):
            if tick == heal:
                del self.failures[key]
            reads = self.quiet_tick(tick, alarms, *rows)
            total += len(reads)
            rows = []
            if tick >= heal and key in reads:
                recovered.append(tick)
                if sender == UNKNOWN:
                    guest = next(m for m in self.state()['unmapped'] if m['id'] == key)
                    self.assertEqual(guest['intake_reason'], mailbox.UNREGISTERED)
            self.assertLessEqual(len(reads), 3 if tick in recovered else 2)
        self.assertEqual(len(recovered), 1)
        self.assertLessEqual(recovered[0], heal + 4)
        self.assertLessEqual(len(alarms), 6)
        return recovered[0], total

    def test_n1_two_denials_registered_heals_at_four(self):
        self.quiet_recovery('h', WRITER, 4)
        self.assertEqual(self.staged(), ['<h@example.org>'])

    def test_n2_two_denials_guest_heals_at_six(self):
        recovered, total = self.quiet_recovery('v', UNKNOWN, 6)
        # The guest's success wakes both retries. Their confirmed holds then
        # expire together with the guest's routine recheck at tick 30.
        for tick in range(12, 40):
            total += len(self.auth_tick(seconds=tick * 960))
        self.assertEqual((recovered, total), (7, 14))
        guest = next(m for m in self.state()['unmapped'] if m['id'] == 'v')
        self.assertEqual(guest['intake_reason'], mailbox.UNREGISTERED)
        self.assertFalse(self.staged())

    def test_q9_eight_permanent_401s_rotate_with_recovering_guest(self):
        self.blocked_threads('v')
        keys = [f'p{i}' for i in range(8)]
        self.failures.update(dict.fromkeys(keys, 401))
        rows = [self.conversation(key, NOW - timedelta(minutes=30-i)) for i, key in enumerate(keys)]
        rows.append(self.conversation('v', NOW - timedelta(minutes=1), UNKNOWN))
        attempts, total = [], 0
        for tick in range(26):
            if tick == 20:
                del self.failures['v']
            alarm = 403 if tick == 8 else 401 if tick < 17 else None
            reads = self.bounded_tick(3, tick, *rows, report=alarm)
            rows = []
            total += len(reads)
            self.assertLessEqual(len(reads), 3 if tick == 25 else 2)
            if 'v' in reads:
                attempts.append(tick)
            guest = next(m for m in self.state()['unmapped'] if m['id'] == 'v')
            self.assertEqual(guest['intake_reason'] == mailbox.UNREGISTERED, tick == 25, tick)
        self.assertEqual(attempts, [8, 17, 25])
        self.assertEqual(total, 29)
        self.assertFalse(self.staged())

    def test_older_backoff_precedes_younger_guest_retry(self):
        # Both are due. Group 3 must compare their clocks across retry kinds.
        rows = [{**self.conversation(key, sender=sender), 'intake_reason': mailbox.READ_FAILED,
                 'read_failure_status': 401, 'read_failure_cooldown': delay,
                 'checked_at': NOW.timestamp() - delay, 'read_denial_continued': True}
                for key, sender, delay in [('v', UNKNOWN, 900), ('r', WRITER, 1800)]]
        self.blocked_threads(retained=rows)
        self.failures = {'r': 401, 'v': 401}
        self.assertEqual(self.auth_tick(report=401), ['r'])

    def test_n11_confirmed_quarantine_due_behind_two_denials(self):
        self.prior_denial()
        self.assertTrue(self.state()['unmapped'][0]['read_isolation_confirmed'])
        self.failures = {'r1': 403, 'r2': 403}
        rows = [self.conversation('r1', NOW + timedelta(minutes=47)),
                self.conversation('r2', NOW + timedelta(minutes=47, seconds=30), OTHER)]
        alarms = []
        for tick in range(3, 26):
            reads = self.quiet_tick(tick, alarms, *rows)
            rows = []
            self.assertLessEqual(len(reads), 3 if tick == 25 else 2)
            self.assertEqual('x' in reads, tick == 25)
        self.assertLessEqual(len(alarms), 4)
        self.assertEqual(self.staged().count('<x@example.org>'), 1)

    def test_n4_four_denials_rotate_and_back_off(self):
        keys = ['p0', 'p1', 'p2', 'p3']
        self.blocked_threads()
        self.failures = dict.fromkeys(keys, 401)
        rows = [self.conversation(k, NOW - timedelta(minutes=9-i)) for i, k in enumerate(keys)]
        alarms, attempts = [], []
        for tick in range(36):
            reads = self.quiet_tick(tick, alarms, *rows, status=401)
            rows = []
            self.assertLessEqual(len(reads), 2)
            attempts.extend(reads)
        self.assertEqual(attempts[4:8], keys)
        self.assertLessEqual(len(attempts), 36)
        self.assertLessEqual(len(alarms), 8)
        self.assertEqual([m['read_failure_cooldown'] for m in self.state()['unmapped']], [3600] * 4)
        for key in keys:
            self.assertGreaterEqual(attempts.count(key), 5)

    def test_n5b_denied_thread_and_bounce_share_backoff(self):
        self.blocked_threads('r', 'b1')
        arrivals = {0: [self.conversation('r', NOW - timedelta(minutes=1))],
                    3: [message('b1', 'postmaster@example.org', at=NOW - timedelta(minutes=9), auto=True)]}
        alarms, attempts = [], []
        for tick in range(60):
            reads = self.quiet_tick(tick, alarms, *arrivals.get(tick, []))
            self.assertLessEqual(len(reads), 2)
            attempts.extend(reads)
        self.assertLessEqual(len(attempts), 16)
        self.assertLessEqual(len(alarms), 4)
        for key in ('r', 'b1'):
            self.assertGreaterEqual(attempts.count(key), 3)

    def test_nbounce_repeat_after_last_due_nonrepeat(self):
        # Enough 401s to occupy every lead read even at the one-hour cap.
        rows = [{**self.conversation(f'p{i}'), 'intake_reason': mailbox.READ_FAILED,
                 'read_failure_status': 401, 'checked_at': NOW.timestamp() - 4000 + i,
                 'read_failure_cooldown': 3600, 'read_quiet_retry': True, 'read_denial_continued': True}
                for i in range(4)]
        old = {**message('old', 'postmaster@example.org', auto=True), 'read_failure_status': 401,
               'read_failed_at': NOW.timestamp() - 5000, 'read_quiet_retry': True}
        other = {**message('other', 'postmaster@example.org', auto=True), 'read_failure_status': 500,
                 'read_failed_at': NOW.timestamp() - 3000}
        self.blocked_threads(retained=rows, bounces=[old, other])
        self.failures.update({row['id']: 401 for row in rows}, other=500)
        self.threads['old'] = [{**old, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        self.assertEqual(self.auth_tick(report=401), ['p0', 'other'])
        self.assertEqual(self.auth_tick(seconds=899, report=401), ['p1', 'old'])
        recovered = next(b for b in self.state()['bounces'] if b['id'] == 'old')
        self.assertEqual(recovered['recipient'], 'lost@example.org')

    def test_nprobe_skips_repeat_for_due_quarantine(self):
        rows = [{**self.conversation(k), 'intake_reason': mailbox.READ_FAILED,
                 'read_failure_status': 403, 'checked_at': NOW.timestamp() - age,
                 'read_failure_cooldown': 900, 'read_quiet_retry': True, 'read_denial_continued': False}
                for k, age in [('newer', 990), ('older', 1200)]]
        rows.append({**self.conversation('x'), 'intake_reason': mailbox.READ_FAILED,
                     'read_failure_status': 403, 'checked_at': NOW.timestamp() - 21600,
                     'read_failure_cooldown': 21600, 'read_isolation_confirmed': True})
        self.blocked_threads('newer', 'older', retained=rows)
        self.assertEqual(self.auth_tick(report=403), ['older', 'x'])
        self.assertEqual(self.staged(), ['<x@example.org>'])

    def test_quiet_isolation_rechecks_once_on_next_success(self):
        self.prior_denial()
        self.assertEqual(self.auth_tick(seconds=400 * 60), ['x'])
        self.assertEqual(self.auth_tick(seconds=416 * 60), [])
        self.assertEqual(self.auth_tick(self.conversation('a'), seconds=432 * 60), ['a', 'x'])
        self.assertEqual(self.auth_tick(self.conversation('b'), seconds=448 * 60), ['b'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 21600)

    def test_legacy_quiet_backoff_wakes_after_historical_read(self):
        r = self.conversation('r', NOW - timedelta(hours=1))
        notice = message('notice', 'postmaster@example.org', auto=True)
        self.threads['notice'] = [notice]
        self.blocked_threads(retained=[{**r, 'intake_reason': mailbox.READ_FAILED,
                                       'checked_at': NOW.timestamp() - 960, 'read_failure_status': 403,
                                       'read_failure_cooldown': 21600}], bounces=[notice])
        self.assertEqual(self.auth_tick(), ['notice', 'r'])
        self.assertEqual(self.staged(), ['<r@example.org>'])

    def test_failed_quiet_probe_keeps_pause_and_short_retry(self):
        notices = [message(key, 'postmaster@example.org', auto=True) for key in ('n1', 'n2')]
        self.blocked_threads('r', bounces=notices)
        self.failures['n1'] = 500
        self.assertEqual(self.auth_tick(self.conversation('r'), report=403), ['r'])
        self.assertEqual(self.auth_tick(seconds=960, report=403), ['r'])
        self.assertEqual(self.auth_tick(seconds=1920), ['r', 'n1'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)

    @staticmethod
    def aged_registered():
        return {**message('l', at=NOW - timedelta(days=20), reason=mailbox.AGED),
                'aged_from': DEFERRED, 'category': 'known-contact', 'sender_registered': True,
                'evidence_checked': True, 'checked_at': NOW.timestamp() - 86400}

    def quiet_rechecks(self, local, young=False):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Orin Vale']}))
        yesterday = NOW - timedelta(days=1)
        g = checked_stranger('g0', yesterday)
        self.threads['g0'] = [g]
        o = self.conversation('o', yesterday, OTHER)
        due = NOW.timestamp() - 7 * 3600
        backlog = [{**g, 'checked_at': due}, {**o, 'intake_reason': 'owner-controlled',
                                             'owner_ids': ['vale'], 'checked_at': due}]
        if local:
            backlog.append(self.aged_registered())
        if young:
            backlog.insert(0, {**checked_stranger('n0', yesterday), 'checked_at': NOW.timestamp() - 60})
        self.blocked_threads('r', retained=backlog)
        r = self.conversation('r', NOW - timedelta(minutes=1))
        for tick in range(10):
            reads = self.auth_tick(*([r] if tick == 0 else []), seconds=960 * tick,
                                   report=403 if tick < 2 else None)
            due_reads = ['r', 'g0', 'o'] if young else ['g0', 'r', 'o']
            self.assertEqual(reads, [['r'], ['r'], due_reads][tick] if tick < 3 else [])
            rows = {m['id']: m for m in self.state()['unmapped']}
            for key in ('g0', 'o'):
                self.assertEqual(rows[key]['checked_at'], due if tick < 2 else NOW.timestamp() + 1920)
            if local:
                self.assertEqual(rows['l']['checked_at'], NOW.timestamp() - 86400)
            self.assertEqual(rows['r']['read_failure_cooldown'], 900 if tick < 2 else 21600)
            self.assertEqual(rows['r']['read_error_reported_at'], NOW.timestamp() + (960 if tick else 0))

    def test_k1_quiet_repeat_behind_local_registered_row(self):
        self.quiet_rechecks(True)

    def test_k1c_quiet_repeat_without_local_row(self):
        self.quiet_rechecks(False)

    def test_k1n_lead_is_not_due(self):
        self.quiet_rechecks(False, young=True)

    def test_k4_isolated_thread_stays_isolated_on_quiet_retry(self):
        self.prior_denial(visitor=True)
        for tick in range(12):
            reads = self.auth_tick(seconds=(361 + 16 * tick) * 60)
            self.assertEqual(reads, {1: ['u'], 2: ['x']}.get(tick, []))
            x = next(m for m in self.state()['unmapped'] if m['id'] == 'x')
            self.assertEqual(x['read_failure_cooldown'], 21600)
            self.assertEqual(x['read_error_reported_at'], NOW.timestamp())

    def test_quiet_401_repeat_stays_due_and_reports_again_at_one_day(self):
        self.blocked_threads()
        self.failures['r'] = 401
        self.auth_tick(self.conversation('r'), report=401)
        self.auth_tick(seconds=960, report=401)
        for seconds in (1920, 1920 + 21600, 1920 + 43200):
            self.assertEqual(self.auth_tick(seconds=seconds), ['r'])
            row, = self.state()['unmapped']
            self.assertEqual(row['read_failure_cooldown'], 900)
            self.assertEqual(row['read_error_reported_at'], NOW.timestamp() + 960)
        self.assertEqual(self.auth_tick(seconds=960 + 86400, report=401), ['r'])
        self.failures['r'] = 403
        self.assertEqual(self.auth_tick(seconds=960 + 86400 + 21600, report=403), ['r'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)

    def prior_denial(self, *, visitor=False):
        self.blocked_threads('x')
        x, y, u = self.auth_arrivals()
        arrivals = [x, y, u] if visitor else [x, y]
        self.assertEqual(self.auth_tick(*arrivals, report=403), ['x'])
        self.assertEqual(self.auth_tick(seconds=16 * 60), ['y', 'u', 'x'] if visitor else ['y', 'x'])
        self.assertTrue(next(m for m in self.state()['unmapped'] if m['id'] == 'x')['read_denial_continued'])
        z = self.conversation('z', NOW + timedelta(minutes=20))
        self.assertEqual(self.auth_tick(z, seconds=32 * 60), ['z', 'x'])
        failed = next(m for m in self.state()['unmapped'] if m['id'] == 'x')
        self.assertEqual(failed['read_failure_cooldown'], 21600)

    def test_b3_failed_first_read_cannot_establish_item_denial(self):
        self.prior_denial()
        # A historical bounce makes a pause after the last due row observable.
        state = self.state()
        notice = message('notice', 'postmaster@example.org', auto=True)
        state['bounces'] = [notice]
        self.threads['notice'] = [notice]
        self.ledger.tasks.db.execute("UPDATE pipeline_state SET payload=? WHERE key='mailbox'", (canonical(state),))
        self.failures.update(f=500, x=401)
        f = self.conversation('f', NOW + timedelta(hours=6))
        self.assertEqual(self.auth_tick(f, seconds=400 * 60, report=500), ['f', 'x'])
        failed = next(m for m in self.state()['unmapped'] if m['id'] == 'x')
        self.assertEqual((failed['read_failure_status'], failed['read_failure_cooldown']), (401, 900))
        self.assertIs(failed['read_denial_continued'], False)
        self.failures.clear()
        self.assertEqual(self.auth_tick(seconds=415 * 60), ['f', 'x', 'notice'])
        self.assertIn('<x@example.org>', self.staged())

    def test_matching_403_after_500_still_needs_a_success_this_tick(self):
        self.prior_denial()
        self.failures['f'] = 500
        f = self.conversation('f', NOW + timedelta(hours=6))
        self.assertEqual(self.auth_tick(f, seconds=400 * 60, report=500), ['f', 'x'])
        x = next(m for m in self.state()['unmapped'] if m['id'] == 'x')
        self.assertEqual((x['read_failure_status'], x['read_failure_cooldown']), (403, 900))
        self.assertIs(x['read_denial_continued'], False)

    def test_changed_status_needs_same_tick_corroboration_before_backoff(self):
        self.prior_denial()
        self.failures.update(f=500, x=401)
        self.auth_tick(self.conversation('f', NOW + timedelta(hours=6)), seconds=400 * 60, report=500)
        self.failures = {'x': 403}
        self.assertEqual(self.auth_tick(seconds=416 * 60, report=403), ['f', 'x'])
        self.assertEqual(self.auth_tick(seconds=780 * 60, report=403), ['x'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)
        self.assertEqual(self.auth_tick(seconds=796 * 60), ['x'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)

    def test_c3_changed_status_after_success_is_a_mailbox_failure(self):
        self.prior_denial()
        self.failures['x'] = 401
        a = self.conversation('a', NOW + timedelta(hours=6))
        self.assertEqual(self.auth_tick(a, seconds=400 * 60, report=401), ['a', 'x'])
        failed, = self.state()['unmapped']
        self.assertEqual((failed['read_failure_status'], failed['read_failure_cooldown']), (401, 900))
        self.assertEqual(failed['read_error_reported_at'], NOW.timestamp() + 400 * 60)
        self.failures.clear()
        self.assertEqual(self.auth_tick(seconds=415 * 60 - 1), [])
        self.assertEqual(self.auth_tick(seconds=415 * 60), ['x'])
        self.assertIn('<x@example.org>', self.staged())

    def test_a2_quiet_mailbox_reports_each_first_read_denial(self):
        self.prior_denial(visitor=True)
        self.failures['u'] = 401
        for minute in (400, 416):
            self.assertEqual(self.auth_tick(seconds=minute * 60, report=401), ['u'])
            failed = next(m for m in self.state()['unmapped'] if m['id'] == 'u')
            self.assertEqual(failed['read_error_reported_at'], NOW.timestamp() + minute * 60)
        del self.failures['u']
        self.assertEqual(self.auth_tick(seconds=432 * 60), ['u', 'x'])
        self.assertEqual(self.auth_tick(seconds=448 * 60), [])

    def due_recheck(self):
        g = message('g', UNKNOWN, at=NOW - timedelta(days=1), reason=mailbox.UNREGISTERED)
        self.threads['g'] = [g]
        self.blocked_threads(retained=[{**g, 'checked_at': NOW.timestamp() - 7 * 3600, 'category': 'person'}])

    def test_d_burst_of_denied_arrivals(self):
        self.due_recheck()
        rows = [self.conversation(f'd{i}', NOW - timedelta(minutes=10 - i), UNKNOWN) for i in range(4)]
        self.failures.update({m['id']: 403 for m in rows})
        rows.extend(self.conversation(f'h{i}', NOW - timedelta(minutes=5 - i), UNKNOWN) for i in range(2))
        for tick in range(8):
            r = self.conversation(f'r{tick}', NOW + timedelta(minutes=16 * tick - 1), OTHER)
            reads = self.auth_tick(*rows, r, seconds=tick * 960, report=403 if tick <= 3 else None)
            rows = []
            self.assertEqual(reads[0], r['id'])
            self.assertIn(r['internetMessageId'], self.staged())
            if tick < 2:
                self.assertEqual(reads[1:], [f'd{2 * tick}', f'd{2 * tick + 1}'])
                failed = next(m for m in self.state()['unmapped'] if m['id'] == reads[1])
                self.assertEqual(failed['read_failure_cooldown'], 900)
            elif tick == 2:
                self.assertEqual(reads[1:4], ['h0', 'h1', 'g'])
                self.assertEqual(reads[4:], ['d0', 'd1', 'd2', 'd3'])
                # Oldest first: d1 takes the report slot before d3.
                d1 = next(m for m in self.state()['unmapped'] if m['id'] == 'd1')
                self.assertEqual(d1['read_error_reported_at'], NOW.timestamp() + 32 * 60)
            elif tick == 3:
                d3 = next(m for m in self.state()['unmapped'] if m['id'] == 'd3')
                self.assertEqual(d3['read_error_reported_at'], NOW.timestamp() + 48 * 60)

    def test_e_stream_of_denied_arrivals(self):
        self.due_recheck()
        waiting = {'g': 0}
        for tick in range(10):
            at = NOW + timedelta(minutes=16 * tick)
            d = self.conversation(f'd{tick}', at - timedelta(minutes=2), UNKNOWN)
            h = self.conversation(f'h{tick}', at - timedelta(minutes=1), UNKNOWN)
            self.failures[d['id']] = 403
            waiting[h['id']] = tick
            reads = self.auth_tick(d, h, seconds=tick * 960, report=403)
            for key in reads:
                waiting.pop(key, None)
            self.assertTrue(all(arrival == tick for arrival in waiting.values()), (tick, waiting))
            if tick == 1:
                self.assertEqual(reads, ['h0', 'd1', 'h1', 'g', 'd0'])
                rows = {m['id']: m for m in self.state()['unmapped']}
                self.assertEqual(rows['d1']['read_failure_cooldown'], 900)
                self.assertEqual(rows['d0']['read_failure_cooldown'], 900)
                self.assertIs(rows['d0']['read_denial_continued'], False)
        self.assertFalse(waiting)

    def test_s1_persistent_403_on_one_thread(self):
        self.blocked_threads('x')
        self.assertEqual(self.auth_tick(*self.auth_arrivals(), report=403), ['x'])
        self.assertEqual(self.auth_tick(seconds=16 * 60), ['y', 'u', 'x'])
        rows = {m['id']: m for m in self.state()['unmapped']}
        self.assertEqual(rows['u']['intake_reason'], mailbox.UNREGISTERED)
        self.assertEqual(rows['x']['read_failure_status'], 403)
        self.assertEqual(rows['x']['read_failure_cooldown'], 900)
        self.assertTrue(rows['x']['read_denial_continued'])
        z = self.conversation('z', NOW + timedelta(minutes=20))
        v = self.conversation('v', NOW + timedelta(minutes=21), UNKNOWN)
        self.assertEqual(self.auth_tick(z, v, seconds=32 * 60), ['z', 'x', 'v'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 21600)
        self.assertCountEqual(self.staged(), ['<y@example.org>', '<z@example.org>'])
        for minute in (48, 361):
            self.assertNotIn('x', self.auth_tick(seconds=minute * 60))
        self.assertIn('x', self.auth_tick(seconds=1442 * 60, report=403))
        self.assertEqual(self.auth_tick(seconds=15 * 86400), [])
        aged = {m['id']: m['aged_from'] for m in self.state()['unmapped']}
        self.assertEqual(aged, {'x': mailbox.READ_FAILED, 'u': mailbox.UNREGISTERED, 'v': mailbox.UNREGISTERED})

    def test_s2_persistent_403_on_one_attachment(self):
        self.blocked_threads()
        x, y, u = self.auth_arrivals()
        self.threads['x'][-1] = {**x, 'attachments': [{'id': 'blocked', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=HTTPError('https://example.org', 403, 'Denied', {}, io.BytesIO()))
        self.assertEqual(self.auth_tick(x, y, u, report=403), ['x', 'y'])
        self.assertEqual(self.staged(), [y['internetMessageId']])
        self.assertEqual(self.auth_tick(seconds=16 * 60), ['u', 'x'])
        rows = {m['id']: m for m in self.state()['unmapped']}
        self.assertEqual(rows['u']['intake_reason'], mailbox.UNREGISTERED)
        self.assertEqual(rows['x']['intake_reason'], PRESERVATION_FAILED)
        self.assertEqual(rows['x']['read_failure_status'], 403)
        self.assertEqual(rows['x']['read_failure_cooldown'], 900)
        self.assertTrue(rows['x']['read_denial_continued'])
        z = self.conversation('z', NOW + timedelta(minutes=20))
        v = self.conversation('v', NOW + timedelta(minutes=21), UNKNOWN)
        self.assertEqual(self.auth_tick(z, v, seconds=32 * 60), ['z', 'x', 'v'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 21600)
        self.assertEqual(self.auth_tick(seconds=48 * 60), [])
        self.assertEqual(self.box.attachment_content.call_count, 3)
        self.assertCountEqual(self.staged(), [y['internetMessageId'], z['internetMessageId']])

    def two_bounces(self):
        self.blocked_threads('b1')
        b1, b2 = [{**message(key, 'mailer-daemon@example.org', at=NOW - timedelta(minutes=minute)),
                   'subject': 'Undeliverable: A question about the blue tiles'}
                  for key, minute in [('b1', 9), ('b2', 8)]]
        self.threads['b2'] = [{**b2, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        return b1, b2

    def test_h1_bounce_only_outage_reports_each_first_denial(self):
        b1, b2 = self.two_bounces()
        self.failures['b2'] = 403
        y = self.conversation('y', NOW - timedelta(minutes=5), OTHER)
        self.assertEqual(self.auth_tick(b1, b2, y, report=403), ['y', 'b1', 'b2'])
        for minute in (16, 32, 48, 64, 80, 96):
            status = 403 if minute < 48 else 401
            self.failures.update(b1=status, b2=status)
            key, = self.auth_tick(seconds=minute * 60, report=status)
            self.assertEqual(key, 'b1' if minute % 32 else 'b2')
            bounce = next(b for b in self.state()['bounces'] if b['id'] == key)
            self.assertEqual(bounce['read_failure_status'], status)
            self.assertEqual(bounce['read_failure_cooldown'], 900)
            self.assertEqual(bounce['read_error_reported_at'], NOW.timestamp() + minute * 60)
        self.failures['f'] = 401
        f = self.conversation('f', NOW + timedelta(minutes=100))
        self.assertEqual(self.auth_tick(f, seconds=112 * 60, report=401), ['f'])

    def test_h2_bounces_share_the_thread_denial_limit(self):
        bounces = [message(f'b{i}', 'mailer-daemon@example.org', at=NOW - timedelta(hours=2), reason='bounce')
                   for i in range(5)]
        self.blocked_threads('u', *(b['id'] for b in bounces), bounces=bounces)
        for b in bounces:
            self.threads[b['id']] = [{**b, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        y = self.conversation('y', NOW - timedelta(minutes=3), OTHER)
        u = self.conversation('u', NOW - timedelta(minutes=2), UNKNOWN)
        self.assertEqual(self.auth_tick(y, u, report=403), ['y', 'u', 'b0'])
        self.assertEqual([b['id'] for b in self.state()['bounces'] if 'read_failed_at' in b], ['b0'])
        self.assertEqual(self.auth_tick(seconds=960, report=403), ['u'])
        self.failures.clear()
        self.assertEqual(self.auth_tick(seconds=1920), ['u', 'b1', 'b2', 'b3', 'b4', 'b0'])
        self.assertEqual([b['recipient'] for b in self.state()['bounces']], ['lost@example.org'] * 5)

    def test_changed_bounce_status_after_success_bypasses_daily_suppression(self):
        b1, _ = self.two_bounces()
        self.assertEqual(self.auth_tick(b1, report=403), ['b1'])
        self.failures['b1'] = 401
        y = self.conversation('y', NOW + timedelta(minutes=10), OTHER)
        self.assertEqual(self.auth_tick(y, seconds=960, report=401), ['y', 'b1'])
        bounce, = self.state()['bounces']
        self.assertEqual(bounce['read_error_reported_at'], NOW.timestamp() + 960)
        self.assertEqual(bounce['read_failure_cooldown'], 900)

    def test_bounce_only_denials_after_success_stop_at_the_second_failure(self):
        bounces = [message(f'b{i}', 'postmaster@example.org', reason='bounce') for i in range(4)]
        self.blocked_threads(*(b['id'] for b in bounces), bounces=bounces)
        self.assertEqual(self.auth_tick(self.conversation('y'), report=403), ['y', 'b0', 'b1'])
        self.assertEqual([b['id'] for b in self.state()['bounces'] if 'read_failed_at' in b], ['b0', 'b1'])

    def test_g6_persistent_bounce_403_over_91_ticks(self):
        b1, _ = self.two_bounces()
        y = self.conversation('y', NOW - timedelta(minutes=5), OTHER)
        self.assertEqual(self.auth_tick(b1, y, report=403), ['y', 'b1'])
        elapsed = 0
        due = 900
        attempts = 1
        for gap in TICK_GAPS:
            elapsed += gap
            if elapsed < due:
                self.assertEqual(self.auth_tick(seconds=elapsed), [])
            else:
                self.assertEqual(self.auth_tick(seconds=elapsed, report=403 if attempts == 1 else None), ['b1'])
                bounce, = self.state()['bounces']
                self.assertEqual(bounce['read_failure_cooldown'], 21600)
                self.assertEqual(bounce['read_error_reported_at'], NOW.timestamp() + TICK_GAPS[0])
                due = elapsed + 21600
                attempts += 1
        self.assertEqual(attempts, 5)

    def persistent_bounces(self, busy):
        b1, b2 = self.two_bounces()
        self.failures['b2'] = 403
        y = self.conversation('y', NOW - timedelta(minutes=5), OTHER)
        self.assertEqual(self.auth_tick(b1, b2, y, report=403), ['y', 'b1', 'b2'])
        elapsed = 0
        attempts = {'b1': [0], 'b2': [0]}
        due = dict.fromkeys(attempts, 900)
        for tick, gap in enumerate(TICK_GAPS, 1):
            elapsed += gap
            arrivals = [self.conversation(f'a{tick}', NOW + timedelta(seconds=elapsed-30), UNKNOWN)] if busy else []
            reads = self.auth_tick(*arrivals, seconds=elapsed, report=403 if tick <= (1 if busy else 2) else None)
            if busy:
                self.assertEqual(reads[0], f'a{tick}')
            for row in self.state()['bounces']:
                key = row['id']
                self.assertNotIn('recipient', row)
                if key in reads:
                    self.assertGreaterEqual(elapsed, due[key])
                    attempts[key].append(elapsed)
                    due[key] = elapsed + row['read_failure_cooldown']
                if len(attempts[key]) >= 4:
                    self.assertEqual(row['read_failure_cooldown'], 21600)
        for times in attempts.values():
            self.assertGreaterEqual(len(times), 5)
            self.assertLessEqual(len(times), 7)

    def test_k3_two_bounces_quiet(self):
        self.persistent_bounces(False)

    def test_k3b_two_bounces_busy(self):
        self.persistent_bounces(True)

    def test_alternating_visitor_transition_alarm(self):
        self.blocked_threads('v')
        v = self.conversation('v', NOW - timedelta(minutes=6), UNKNOWN)
        y = self.conversation('y', NOW - timedelta(minutes=5), OTHER)
        self.assertEqual(self.auth_tick(v, y, report=403), ['y', 'v'])
        for tick in range(1, 8):
            arrivals = [] if tick % 2 else [self.conversation(f'a{tick}', sender=OTHER)]
            self.auth_tick(*arrivals, seconds=960 * tick, report=403 if tick == 1 else None)
        row = next(m for m in self.state()['unmapped'] if m['id'] == 'v')
        self.assertEqual(row['read_transition_reported_at'], NOW.timestamp() + 960)
        self.assertEqual(self.auth_tick(self.conversation('z'), seconds=86400), ['z', 'v'])
        self.assertEqual(self.auth_tick(seconds=86400 + 960, report=403), ['v'])
        self.assertEqual(self.state()['unmapped'][0]['read_transition_reported_at'], NOW.timestamp() + 87360)

    def test_alternating_bounce_transition_alarms(self):
        b1, b2 = self.two_bounces()
        self.failures['b2'] = 403
        self.auth_tick(b1, b2, self.conversation('y'), report=403)
        for tick in range(1, 10):
            arrivals = [] if tick % 2 else [self.conversation(f'a{tick}', sender=UNKNOWN)]
            self.auth_tick(*arrivals, seconds=960 * tick, report=403 if tick <= 3 else None)
        times = {b['id']: b['read_transition_reported_at'] for b in self.state()['bounces']}
        self.assertEqual(times, {'b1': NOW.timestamp() + 960, 'b2': NOW.timestamp() + 2880})

    def test_g_denied_bounce_does_not_block_recipient_or_registry_proposal(self):
        b1, b2 = self.two_bounces()
        self.register_alias('lost@example.org')
        y = self.conversation('y', NOW - timedelta(minutes=5))
        self.assertEqual(self.auth_tick(b1, b2, y, report=403), ['y', 'b1', 'b2'])
        self.assertEqual(self.staged(), [y['internetMessageId']])
        for minute in (0, 16, 32, 48, 1500):
            if minute:
                retry = minute in (16, 1500)
                reads = self.auth_tick(seconds=minute * 60, report=403 if retry else None)
                self.assertEqual(reads, ['b1'] if retry else [])
            bounces = self.state()['bounces']
            by_id = {b['id']: b for b in bounces}
            self.assertEqual(by_id['b2']['recipient'], 'lost@example.org')
            self.assertEqual(by_id['b2']['original_recipient'], 'lost@example.org')
            failed = by_id['b1']
            last = 16 if minute in (32, 48) else minute
            self.assertEqual(failed['read_failed_at'], NOW.timestamp() + last * 60)
            self.assertEqual((failed['read_failure_status'], failed['read_failure_cooldown']),
                             (403, 21600 if minute else 900))
            self.assertEqual(failed['read_error_reported_at'], failed['read_failed_at'])
            proposal, = registry.bounce_updates(bounces, self.root)
            self.assertEqual(proposal['registry_patch']['undeliverable']['email'], 'lost@example.org')
            self.assertEqual(proposal['evidence_ref'], 'graph:inbox:b2')
            self.assertFalse(proposal['recorded'])

    def test_bounce_retry_follows_untried_bounce_even_on_boundary_replay(self):
        b1, b2 = self.two_bounces()
        b1['receivedDateTime'] = b2['receivedDateTime'] = stamp(NOW)
        self.assertEqual(self.auth_tick(b1, b2, report=403), ['b1'])
        self.assertEqual(self.auth_tick(b1, seconds=900), ['b2', 'b1'])
        self.assertEqual({b['id']: b.get('recipient') for b in self.state()['bounces']},
                         {'b1': None, 'b2': 'lost@example.org'})

    def test_bounce_429_pauses_even_after_a_success(self):
        b1, b2 = self.two_bounces()
        self.failures['b1'] = 429
        self.assertEqual(self.auth_tick(b1, b2, self.conversation('y'), report=429), ['y', 'b1'])
        self.assertEqual(self.state()['bounces'][0]['read_failure_status'], 429)
        self.assertEqual(self.auth_tick(seconds=899), ['b2'])

    def test_legacy_bounce_report_sorts_after_untried_and_allows_inline_recovery(self):
        first = {**message('b1', 'postmaster@example.org'), 'read_error_reported_at': NOW.timestamp() - 1800}
        second = message('b2', 'postmaster@example.org')
        self.blocked_threads('b1', bounces=[first, second])
        self.threads['b2'] = [{**second, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        replay = message('b1', 'postmaster@example.org')
        self.assertEqual(self.auth_tick(replay), ['b2', 'b1'])
        replay['body'] = {'content': 'Final-Recipient: rfc822; gone@example.org'}
        self.assertEqual(self.auth_tick(replay, seconds=60), [])
        bounces = self.state()['bounces']
        self.assertEqual({b['id']: b['recipient'] for b in bounces},
                         {'b1': 'gone@example.org', 'b2': 'lost@example.org'})
        self.assertFalse(any(k.startswith('read_') for b in bounces for k in b))

    def test_first_bounce_alert_pauses_and_moves_behind_older_failures(self):
        failed = [{**message(key, 'postmaster@example.org', auto=True), 'intake_reason': 'bounce',
                   'read_failure_cooldown': 900, 'read_failure_status': 403,
                   'read_failed_at': NOW.timestamp() - 900, 'read_error_reported_at': NOW.timestamp() - 900}
                  for key in ('blocked', 'healthy')]
        self.blocked_threads('blocked', bounces=failed)
        self.threads['healthy'] = [{**failed[1], 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        self.assertEqual(self.auth_tick(report=403), ['blocked'])
        self.assertEqual(self.auth_tick(seconds=900), ['healthy', 'blocked'])
        recovered = next(b for b in self.state()['bounces'] if b['id'] == 'healthy')
        self.assertEqual(recovered['recipient'], 'lost@example.org')
        self.assertFalse(any(k.startswith('read_') for k in recovered))

    def test_s6_persistent_403_on_bounce_enrichment(self):
        self.blocked_threads('ndr')
        ndr = {**message('ndr', 'mailer-daemon@example.org', at=NOW - timedelta(minutes=8)),
               'subject': 'Undeliverable: A question about the blue tiles'}
        self.assertEqual(self.auth_tick(ndr, report=403), ['ndr'])
        y = self.conversation('y', NOW + timedelta(minutes=5), OTHER)
        self.assertEqual(self.auth_tick(y, seconds=16 * 60), ['y', 'ndr'])
        self.assertEqual(self.staged(), [y['internetMessageId']])
        self.assertEqual(self.auth_tick(seconds=32 * 60, report=403), ['ndr'])
        bounce, = self.state()['bounces']
        self.assertNotIn('recipient', bounce)
        self.assertEqual(bounce['read_error_reported_at'], NOW.timestamp() + 32 * 60)
        self.assertEqual(self.auth_tick(seconds=25 * 3600, report=403), ['ndr'])
        self.assertEqual(self.state()['bounces'][0]['read_error_reported_at'], NOW.timestamp() + 25 * 3600)

    def check_auth_cadence(self, *, second=False, local=False):
        self.assertEqual(len(TICK_GAPS), 90)
        self.blocked_threads('x', 'w', retained=[self.aged_registered()] if local else [])
        waiting = {'y': 0, 'u': 0}
        seconds = 0
        attempts = 0
        for tick, gap in enumerate([0, *TICK_GAPS]):
            seconds += gap
            at = NOW + timedelta(seconds=seconds)
            if tick == 0:
                rows = self.auth_arrivals()
            else:
                rows = [self.conversation(f'a{tick}', at - timedelta(seconds=30), UNKNOWN)]
                if tick % 4 == 0:
                    rows.append(self.conversation(f'r{tick}', at - timedelta(seconds=20), OTHER))
                waiting.update({m['conversationId']: tick for m in rows})
                if second and tick == 1:
                    rows.append(self.conversation('w', at - timedelta(seconds=10)))
            reads = self.auth_tick(*rows, seconds=seconds, report=403 if tick == 0 or (second and tick == 1) else None)
            attempts += reads.count('x')
            if not second:
                self.assertNotIn('l', reads)
                x = next(m for m in self.state()['unmapped'] if m['id'] == 'x')
                self.assertEqual(x['read_failure_cooldown'], 900 if tick < 3 else 21600)
            for key in reads:
                waiting.pop(key, None)
            self.assertEqual([key for key, arrived in waiting.items() if arrived < tick], [], f'tick {tick}')
        self.assertFalse(waiting)
        if not second:
            self.assertEqual(attempts, 6)
        self.assertCountEqual(self.staged(), ['<y@example.org>', *(f'<r{i}@example.org>' for i in range(4, 91, 4))])

    def test_k2_cadence_with_local_registered_row(self):
        self.check_auth_cadence(local=True)

    def test_k2c_cadence_without_local_row(self):
        self.check_auth_cadence(local=False)

    def test_c1_one_persistent_403(self):
        self.check_auth_cadence(second=False)

    def test_c2_two_persistent_403s(self):
        self.check_auth_cadence(second=True)

    def test_first_read_denial_pauses_even_after_an_intervening_healthy_tick(self):
        self.blocked_threads('x')
        x = self.conversation('x')
        self.auth_tick(x, report=403)
        self.assertEqual(self.auth_tick(self.conversation('healthy'), seconds=600), ['healthy'])
        failed, = self.state()['unmapped']
        self.assertNotIn('read_denial_continued', failed)
        # A lookup after the main loop makes the pause observable.
        ndr = message('notice', 'postmaster@example.org', auto=True)
        state = self.state()
        state['bounces'] = [ndr]
        self.threads['notice'] = [ndr]
        self.ledger.tasks.db.execute("UPDATE pipeline_state SET payload=? WHERE key='mailbox'", (canonical(state),))
        self.assertEqual(self.auth_tick(seconds=900, report=403), ['x'])
        failed, = self.state()['unmapped']
        self.assertEqual(failed['read_failure_cooldown'], 900)
        self.assertIs(failed['read_denial_continued'], False)
        self.assertEqual(self.auth_tick(seconds=1800), ['x', 'notice'])
        failed, = self.state()['unmapped']
        self.assertTrue(failed['read_isolation_confirmed'])
        self.assertEqual(failed['read_failure_cooldown'], 21600)
        self.assertEqual(failed['read_error_reported_at'], NOW.timestamp() + 900)
        self.assertEqual(self.auth_tick(seconds=2700), ['notice'])

    def test_repeat_attachment_denial_needs_other_thread_success_in_this_tick(self):
        self.blocked_threads()
        x = self.conversation('x')
        self.threads['x'][-1] = {**x, 'attachments': [{'id': 'blocked', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=HTTPError('https://example.org', 403, 'Denied', {}, io.BytesIO()))
        self.auth_tick(x, report=403)
        self.assertEqual(self.auth_tick(seconds=900), ['x'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)
        self.assertEqual(self.auth_tick(self.conversation('healthy'), seconds=1200), ['healthy'])
        self.assertEqual(self.auth_tick(seconds=1800), ['x'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)
        fresh = self.conversation('fresh', NOW + timedelta(minutes=40))
        self.assertEqual(self.auth_tick(fresh, seconds=2700), ['fresh', 'x'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)
        another = self.conversation('another', NOW + timedelta(minutes=50))
        self.assertEqual(self.auth_tick(another, seconds=3600), ['another', 'x'])
        failed, = self.state()['unmapped']
        self.assertEqual(failed['read_failure_cooldown'], 21600)
        self.assertEqual(self.auth_tick(seconds=3600 + 21599), [])
        self.assertEqual(self.auth_tick(seconds=3600 + 21600), ['x'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)

    def test_repeat_401_allows_later_reads_and_429_still_pauses(self):
        self.blocked_threads()
        ndr = message('notice', 'postmaster@example.org', auto=True)
        a, b, c = [self.conversation(key) for key in ('a', 'b', 'c')]
        denied = HTTPError('https://example.org', 401, 'Denied', {}, io.BytesIO())
        busy = HTTPError('https://example.org', 429, 'Busy', {}, io.BytesIO())
        self.box.research_thread.side_effect = [denied, self.threads['b'], denied, [ndr],
                                                self.threads['c'], busy]
        with self.assertRaises(HTTPError) as raised:
            self.intake(a, b, ndr)
        self.assertEqual(raised.exception.code, 401)
        self.assertEqual(self.auth_tick(seconds=900), ['b', 'a', 'notice'])
        self.assertEqual(self.state()['unmapped'][0]['read_failure_cooldown'], 900)
        self.assertTrue(self.state()['unmapped'][0]['read_denial_continued'])
        self.assertEqual(self.auth_tick(c, seconds=900 + 21600), ['c', 'a'])
        failed, = self.state()['unmapped']
        self.assertEqual(failed['read_failure_status'], 429)
        self.assertEqual(failed.get('read_failure_cooldown', 900), 900)
        self.assertNotIn('read_denial_continued', failed)

    def test_denied_attachment_keeps_status_when_upload_pass_runs_out_of_time(self):
        self.blocked_threads()
        x = self.conversation('x')
        self.threads['x'][-1] = {**x, 'attachments': [{'id': 'blocked', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=HTTPError('https://example.org', 403, 'Denied', {}, io.BytesIO()))
        self.auth_tick(x, report=403)
        failed, = self.state()['unmapped']
        self.box.research_thread.reset_mock()
        tick = Tick(seconds=1, clock=lambda: self.box.research_thread.call_count)
        tick.bind(self.ledger)
        self.assertEqual(self.auth_tick(seconds=900), ['x'])
        tick.finish()
        self.box.attachment_content.assert_called_once()
        self.assertEqual(self.state()['unmapped'], [failed])

    def test_inclusive_bounce_replay_respects_cooldown_and_report_clock(self):
        self.blocked_threads('ndr')
        ndr = message('ndr', 'postmaster@example.org', auto=True)
        new = self.conversation('visitor', NOW + timedelta(seconds=5), UNKNOWN)
        self.auth_tick(ndr, report=403)
        self.assertEqual(self.auth_tick(ndr, new, seconds=600), ['visitor'])
        self.assertEqual(self.auth_tick(seconds=899), [])
        self.assertEqual(self.auth_tick(seconds=900, report=403), ['ndr'])
        self.assertEqual(self.auth_tick(seconds=86400 - 900), ['visitor', 'ndr'])
        self.assertEqual(self.auth_tick(seconds=86399), [])
        self.assertEqual(self.auth_tick(seconds=86400), ['ndr'])
        self.assertEqual(self.state()['bounces'][0]['read_transition_reported_at'], NOW.timestamp() + 900)
        self.threads['ndr'] = [{**ndr, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.assertEqual(self.auth_tick(seconds=86460), [])
        self.assertEqual(self.auth_tick(seconds=86400 + 21599), ['visitor'])
        self.assertEqual(self.auth_tick(seconds=86400 + 21600), ['ndr'])
        bounce, = self.state()['bounces']
        self.assertEqual(bounce['recipient'], 'lost@example.org')
        self.assertFalse(any(k.startswith('read_') for k in bounce))

    def test_q1_json_decode_retries_at_fifteen_minutes(self):
        rows = [self.conversation(f'json-{i}', NOW - timedelta(minutes=5)) for i in range(3)]
        self.box.research_thread.side_effect = json.JSONDecodeError('Expecting value', '', 0)
        with self.assertRaises(json.JSONDecodeError):
            self.intake(*rows)
        self.assertEqual(self.box.research_thread.call_count, 3)
        self.assertEqual([m['intake_reason'] for m in self.state()['unmapped']], [mailbox.READ_FAILED] * 3)
        self.box.research_thread.reset_mock()
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.intake(now=self.advance_clock(minutes=14))
        self.box.research_thread.assert_not_called()
        self.assertEqual(self.intake(now=self.advance_clock(minutes=15))['unmapped'], [])
        self.assertEqual(self.box.research_thread.call_count, 3)
        self.assertCountEqual(self.staged(), [m['internetMessageId'] for m in rows])

    def test_q1_other_value_errors_and_http_conflict_are_transient(self):
        rows = [self.conversation(key) for key in ('encoding', 'value', 'conflict', 'bad-request')]
        self.box.research_thread.side_effect = [
            UnicodeDecodeError('utf-8', b'\xff', 0, 1, 'invalid start byte'),
            ValueError('unexpected response'), HTTPError('https://example.org', 409, 'Conflict', {}, io.BytesIO()),
            HTTPError('https://example.org', 400, 'Bad Request', {}, io.BytesIO())]
        with self.assertRaises(UnicodeDecodeError):
            self.intake(*rows)
        self.assertEqual(self.box.research_thread.call_count, 4)
        self.box.research_thread.side_effect = self.threads.__getitem__
        remaining, = self.intake(now=self.advance_clock(minutes=15))['unmapped']
        self.assertCountEqual(self.staged(), [m['internetMessageId'] for m in rows[:3]])
        self.assertEqual((remaining['id'], remaining['read_failure_cooldown']), ('bad-request', 21600))

    def test_q1_403_in_sent_matching_pauses_threads_and_bounces(self):
        first = self.alias_reply('alias')
        later = self.alias_reply('later')
        notice = message('notice', 'postmaster@example.org', auto=True)
        self.box.match_inbound_sent.side_effect = HTTPError('https://example.org', 403, 'Denied', {}, io.BytesIO())
        with self.assertRaises(HTTPError):
            self.intake(first, later, notice)
        self.box.research_thread.assert_called_once_with('alias')
        self.box.match_inbound_sent.assert_called_once()
        failed, waiting = self.state()['unmapped']
        self.assertEqual((failed['intake_reason'], waiting['intake_reason']), (mailbox.READ_FAILED, DEFERRED))
        self.assertEqual(self.state()['bounce_count'], 1)
        self.assertTrue(failed['thread_has_sent'])

    def test_q1_401_during_attachment_fetch_stops_queued_fetches(self):
        rows = [self.conversation(key) for key in ('first', 'later')]
        for row in rows:
            self.threads[row['id']][-1] = {**row, 'attachments': [{'id': 'sample', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=HTTPError('https://example.org', 401, 'Denied', {}, io.BytesIO()))
        with self.assertRaises(HTTPError):
            self.intake(*rows)
        self.box.attachment_content.assert_called_once()
        failed, waiting = self.state()['unmapped']
        self.assertEqual((failed['intake_reason'], failed['read_failure_cooldown']), (PRESERVATION_FAILED, 900))
        self.assertEqual(waiting['category_reason'], 'Thread reads paused after HTTP 401')
        self.assertEqual(self.staged(), [])
        self.box.attachment_content = Mock(return_value='Ymx1ZQ==')
        self.assertEqual(self.intake(now=self.advance_clock(minutes=15))['unmapped'], [])
        self.assertCountEqual(self.staged(), [m['internetMessageId'] for m in rows])

    def test_q1_invalid_attachment_content_waits_six_hours(self):
        row = self.conversation('damaged')
        self.threads['damaged'][-1] = {**row, 'attachments': [{'id': 'sample', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=['!!!!', 'Ymx1ZQ=='])
        with self.assertRaises(binascii.Error):
            self.intake(row)
        failed, = self.intake(now=self.advance_clock(minutes=359))['unmapped']
        self.assertEqual((failed['intake_reason'], failed['read_failure_cooldown']), (PRESERVATION_FAILED, 21600))
        self.box.attachment_content.assert_called_once()
        self.assertEqual(self.intake(now=self.advance_clock(hours=6))['unmapped'], [])
        self.assertEqual(self.staged(), [row['internetMessageId']])

    def test_429_defers_pending_attachment_without_fetching_content(self):
        attachment = self.conversation('att', NOW - timedelta(minutes=5))
        busy = self.conversation('busy', NOW - timedelta(minutes=1))
        self.threads['att'][-1] = {**attachment, 'attachments': [{'id': 'sample', 'name': 'tile.txt'}]}
        self.box.research_thread.side_effect = [
            self.threads['att'], HTTPError('https://example.org', 429, 'Busy', {}, io.BytesIO())]
        self.box.attachment_content = Mock(return_value='Ymx1ZQ==')
        with self.assertRaises(HTTPError):
            self.intake(attachment, busy)
        self.box.attachment_content.assert_not_called()
        self.assertEqual(self.staged(), [])
        state = self.state()
        self.assertEqual(state['through'], stamp(NOW))
        failed, waiting = state['unmapped']
        self.assertEqual((failed['id'], failed['intake_reason']), ('busy', mailbox.READ_FAILED))
        self.assertEqual((waiting['id'], waiting['intake_reason'], waiting['category_reason']),
                         ('att', DEFERRED, 'Thread reads paused after HTTP 429'))
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.intake(now=self.advance_clock(minutes=1))
        self.assertEqual(self.staged(), [attachment['internetMessageId']])
        self.box.attachment_content.assert_called_once()

    def test_429_stops_thread_and_bounce_reads_but_checkpoints_all_rows(self):
        rows = [self.conversation(f'c{i}', NOW - timedelta(hours=i + 1)) for i in range(4)]
        ndr = message('old-ndr', 'postmaster@example.org', reason='bounce', auto=True)
        self.seed(bounces=[ndr])
        current = message('new-ndr', 'postmaster@example.org', auto=True)
        self.box.research_thread.side_effect = HTTPError('https://example.org', 429, 'Too Many Requests',
                                                        {'Retry-After': '30'}, io.BytesIO())
        with self.assertRaises(HTTPError):
            self.intake(*rows, current)
        self.box.research_thread.assert_called_once_with('c0')
        state = self.state()
        self.assertEqual(state['through'], stamp(NOW))
        self.assertEqual([m['id'] for m in state['bounces']], ['old-ndr', 'new-ndr'])
        self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                         {'c0': mailbox.READ_FAILED, 'c1': DEFERRED, 'c2': DEFERRED, 'c3': DEFERRED})

    def test_429_during_bounce_read_stops_later_threads(self):
        notice = message('new-ndr', 'postmaster@example.org', auto=True)
        self.box.research_thread.side_effect = HTTPError('https://example.org', 429, 'Too Many Requests',
                                                        {}, io.BytesIO())
        with self.assertRaises(HTTPError):
            self.intake(notice, self.alias_reply('alias'))
        self.box.research_thread.assert_called_once_with('new-ndr')
        self.assertEqual(self.state()['bounce_count'], 1)
        row, = self.state()['unmapped']
        self.assertEqual((row['id'], row['intake_reason']), ('alias', DEFERRED))

    def test_read_failure_pauses_replays_then_retries(self):
        retry = self.conversation('retry')
        self.box.research_thread.side_effect = HTTPError('https://example.org', 408, 'Timeout', {}, io.BytesIO())
        with self.assertRaises(HTTPError):
            self.intake(retry)
        self.box.research_thread.side_effect = self.threads.__getitem__
        row, = self.intake(retry, now=self.advance_clock(minutes=1))['unmapped']
        self.assertEqual((row['intake_reason'], row['checked_at']), (mailbox.READ_FAILED, NOW.timestamp()))
        self.box.research_thread.assert_called_once_with('retry')
        self.assertEqual(self.intake(now=self.advance_clock(minutes=15))['unmapped'], [])
        self.assertEqual(self.staged(), [retry['internetMessageId']])

    def test_owner_read_failure_preserves_hold_and_pauses_retries(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        first = self.conversation('manual')
        self.intake(first)
        self.box.research_thread.reset_mock()
        self.box.research_thread.side_effect = TimeoutError('manual recheck')
        with self.assertRaises(TimeoutError):
            self.intake(now=self.advance_clock(hours=6))
        row, = self.intake(now=self.advance_clock(hours=6, minutes=10))['unmapped']
        self.assertEqual((row['intake_reason'], row['owner_ids']), ('owner-controlled', ['quill']))
        self.box.research_thread.assert_called_once_with('manual')
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.intake(now=self.advance_clock(hours=6, minutes=15))
        self.assertEqual(self.box.research_thread.call_count, 2)

    def test_429_in_sent_matching_keeps_evidence_and_defers_the_next_thread(self):
        first = self.alias_reply('alias')
        second = self.alias_reply('later')
        self.box.match_inbound_sent.side_effect = HTTPError('https://example.org', 429, 'Busy', {}, io.BytesIO())
        with self.assertRaises(HTTPError):
            self.intake(first, second)
        self.box.research_thread.assert_called_once_with('alias')
        failed, waiting = self.state()['unmapped']
        self.assertEqual((failed['intake_reason'], waiting['intake_reason']), (mailbox.READ_FAILED, DEFERRED))
        self.assertTrue(failed['thread_has_sent'])
        self.assertEqual(failed['checked_at'], NOW.timestamp())

    def test_later_429_stops_reads_and_reports_first_error(self):
        rows = [self.conversation(f'msg-{i}') for i in range(3)]
        self.box.research_thread.side_effect = [TimeoutError('first failure'),
                                                HTTPError('https://example.org', 429, 'Busy', {}, io.BytesIO())]
        with self.assertRaisesRegex(TimeoutError, 'first failure'):
            self.intake(*rows)
        self.assertEqual(self.box.research_thread.call_count, 2)
        self.assertEqual([m['intake_reason'] for m in self.state()['unmapped']],
                         [mailbox.READ_FAILED, mailbox.READ_FAILED, DEFERRED])

    def test_urlerror_on_retained(self):
        self.check_retained_read_error(URLError(TimeoutError('timed out')))

    def test_http_exception_on_retained(self):
        self.check_retained_read_error(HTTPException('Incomplete headers'))

    def check_deterministic_thread_failure(self, error):
        bad = self.conversation('bad', NOW - timedelta(minutes=5))
        good = self.conversation('good', NOW - timedelta(minutes=1))
        self.box.research_thread.side_effect = [error, self.threads['good']]
        with self.assertRaises(type(error)):
            self.intake(bad, good)
        self.assertEqual(self.box.research_thread.call_args_list, [call('bad'), call('good')])
        self.assertEqual(self.staged(), [good['internetMessageId']])
        state = self.state()
        self.assertEqual(state['through'], stamp(NOW))
        row, = state['unmapped']
        self.assertEqual((row['id'], row['intake_reason']), ('bad', mailbox.READ_FAILED))

    def test_pagination_value_error_isolated_to_bad_thread(self):
        self.check_deterministic_thread_failure(ValueError('attachment pagination exceeded'))

    def test_gate_error_isolated_to_bad_thread(self):
        self.check_deterministic_thread_failure(mailbox.GateError('invalid attachment metadata'))

    def test_daily_failure_report_does_not_delay_retries_or_slide_on_replay(self):
        bad = self.conversation('bad')
        self.box.research_thread.side_effect = HTTPError('https://example.org', 503, 'Unavailable', {}, io.BytesIO())
        with self.assertRaises(HTTPError):
            self.intake(bad)
        for minute in (1, 15, 30, 23 * 60 + 45):
            later = self.advance_clock(minutes=minute)
            row, = self.intake(bad, now=later)['unmapped']
            self.assertEqual(row['intake_reason'], mailbox.READ_FAILED)
            self.assertEqual(self.state()['through'], stamp(later))
        self.assertEqual(self.box.research_thread.call_count, 4)
        with self.assertRaises(HTTPError):
            self.intake(now=self.advance_clock(days=1))
        self.assertEqual(self.box.research_thread.call_count, 5)

    def test_p4_attachment_404_retries_after_six_hours_reports_once_a_day(self):
        inbound = self.conversation('att', NOW - timedelta(minutes=5))
        self.threads['att'][-1] = {**inbound, 'attachments': [{'id': 'sample', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=HTTPError('https://example.org', 404, 'Missing',
                                                                 {}, io.BytesIO()))
        self.seed()
        with self.assertRaises(HTTPError):
            self.intake(inbound)
        row, = self.state()['unmapped']
        self.assertEqual(self.state()['through'], stamp(NOW))
        self.assertEqual((row['intake_reason'], row['read_failed_at']), (PRESERVATION_FAILED, NOW.timestamp()))
        for minute in (10, 20, 359, 360, 720, 1080, 1439):
            row, = self.intake(now=self.advance_clock(minutes=minute))['unmapped']
            self.assertEqual(row['read_failed_at'], NOW.timestamp() + (minute // 360) * 21600)
            self.assertEqual(row['read_error_reported_at'], NOW.timestamp())
            self.assertEqual(self.box.research_thread.call_count, minute // 360 + 1)
            self.assertEqual(self.box.attachment_content.call_count, minute // 360 + 1)
        with self.assertRaises(HTTPError):
            self.intake(now=self.advance_clock(days=1))
        self.assertEqual(self.box.attachment_content.call_count, 5)
        self.assertEqual(self.staged(), [])
        self.box.attachment_content.side_effect = None
        self.box.attachment_content.return_value = 'Ymx1ZQ=='
        self.assertEqual(self.intake(now=self.advance_clock(hours=30))['unmapped'], [])
        self.assertEqual(self.staged(), [inbound['internetMessageId']])

    def test_attachment_transient_exception_retries_after_fifteen_minutes(self):
        inbound = self.conversation('att')
        self.threads['att'][-1] = {**inbound, 'attachments': [{'id': 'sample', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=[RuntimeError('unavailable'), 'Ymx1ZQ=='])
        with self.assertRaisesRegex(RuntimeError, 'unavailable'):
            self.intake(inbound)
        row, = self.intake(inbound, now=self.advance_clock(minutes=14))['unmapped']
        self.assertEqual((row['intake_reason'], row['read_failed_at']), (PRESERVATION_FAILED, NOW.timestamp()))
        self.box.attachment_content.assert_called_once()
        self.assertEqual(self.intake(now=self.advance_clock(minutes=15))['unmapped'], [])
        self.assertEqual(self.box.attachment_content.call_count, 2)

    def test_another_row_cannot_bypass_selected_attachment_cooldown(self):
        first, latest = self.superseding_pair(sender=WRITER)
        self.threads['conv'][-1] = {**latest, 'attachments': [{'id': 'sample', 'name': 'tile.txt'}]}
        self.box.attachment_content = Mock(side_effect=HTTPError('https://example.org', 404, 'Missing',
                                                                 {}, io.BytesIO()))
        with self.assertRaises(HTTPError):
            self.intake(latest)
        failed, = self.state()['unmapped']
        self.seed_later_retained(first)
        state = self.intake(now=self.advance_clock(minutes=20))
        self.assertEqual(next(m for m in state['unmapped'] if m['id'] == latest['id']), failed)
        self.assertEqual(self.box.attachment_content.call_count, 1)
        self.assertEqual(self.staged(), [])

    def test_deterministic_read_errors_pause_all_affected_rows_for_six_hours(self):
        first = self.conversation('bad-value')
        second = {**message('also-bad'), 'conversationId': 'bad-value'}
        gate = self.conversation('bad-gate')
        gone = self.conversation('gone')
        self.box.research_thread.side_effect = [
            ValueError('Mailbox scan incomplete; preserve the cursor and inspect pagination'),
            mailbox.GateError('invalid metadata'),
            HTTPError('https://example.org', 410, 'Gone', {}, io.BytesIO())]
        with self.assertRaisesRegex(ValueError, 'inspect pagination'):
            self.intake(first, second, gate, gone)
        self.assertEqual(self.box.research_thread.call_count, 3)
        self.box.research_thread.side_effect = self.threads.__getitem__
        for minute in (15, 359):
            state = self.intake(gone, now=self.advance_clock(minutes=minute))
            self.assertEqual([m['intake_reason'] for m in state['unmapped']], [mailbox.READ_FAILED] * 4)
            self.assertEqual(self.box.research_thread.call_count, 3)
        self.intake(now=self.advance_clock(hours=6))
        self.assertEqual(self.box.research_thread.call_count, 6)
        self.assertCountEqual(self.staged(), [m['internetMessageId'] for m in (first, gate, gone)])

    def test_suppressed_429_still_defers_later_reads(self):
        first = self.conversation('bad')
        second = self.conversation('later')
        self.box.research_thread.side_effect = [TimeoutError('failed'),
                                                HTTPError('https://example.org', 429, 'Busy', {}, io.BytesIO())]
        with self.assertRaises(TimeoutError):
            self.intake(first)
        self.seed_later_retained(second)
        state = self.intake(now=self.advance_clock(minutes=15))
        self.assertEqual(self.box.research_thread.call_args_list, [call('bad'), call('bad')])
        self.assertEqual([m['intake_reason'] for m in state['unmapped']], [mailbox.READ_FAILED, DEFERRED])

    def seed_later_retained(self, message):
        state = self.state()
        state['unmapped'].append({**message, 'intake_reason': DEFERRED})
        self.ledger.tasks.db.execute("UPDATE pipeline_state SET payload=? WHERE key='mailbox'", (canonical(state),))

    def test_suppressed_error_does_not_mask_another_row(self):
        bad = self.conversation('bad')
        later = self.conversation('later')
        self.box.research_thread.side_effect = [TimeoutError('first'), TimeoutError('repeat'), ValueError('other')]
        with self.assertRaises(TimeoutError):
            self.intake(bad)
        self.seed_later_retained(later)
        with self.assertRaisesRegex(ValueError, 'other'):
            self.intake(now=self.advance_clock(minutes=15))
        self.assertEqual(len(self.state()['unmapped']), 2)

    def test_new_thread_read_failure_resumes_from_checkpoint_without_replay(self):
        first = self.conversation('first')
        second = self.conversation('second')
        self.box.research_thread.side_effect = [HTTPError('https://example.org', 503,
                                                         'Unavailable', {}, io.BytesIO()),
                                                self.threads['second']]
        with self.assertRaises(HTTPError):
            self.intake(first, second)
        self.assertEqual(self.state()['through'], stamp(NOW))
        row, = self.state()['unmapped']
        self.assertEqual((row['id'], row['intake_reason']), ('first', 'thread read failed; retained'))
        self.assertEqual(self.staged(), [second['internetMessageId']])
        self.box.research_thread.side_effect = self.threads.__getitem__
        state = self.intake(now=self.advance_clock(minutes=15))
        self.assertEqual(state['unmapped'], [])
        self.assertEqual(self.staged(), [second['internetMessageId'], first['internetMessageId']])

    def test_failed_thread_replay_does_not_retry_the_same_read_until_cooldown(self):
        first = self.conversation('retry', NOW - timedelta(days=1))
        self.seed({**first, 'intake_reason': DEFERRED})
        self.box.research_thread.side_effect = [URLError(TimeoutError()), self.threads['retry']]
        with self.assertRaises(URLError):
            self.intake({**first, 'id': 'moved'})
        self.box.research_thread.assert_called_once_with('retry')
        self.assertEqual(len(self.state()['unmapped']), 1)
        self.assertEqual(self.staged(), [])
        self.assertEqual(self.intake(now=self.advance_clock(minutes=15))['unmapped'], [])
        self.assertEqual(self.staged(), [first['internetMessageId']])

    def test_thread_interrupt_does_not_advance_cursor(self):
        old = self.conversation('retry', NOW - timedelta(days=2))
        self.seed({**old, 'intake_reason': DEFERRED})
        before = self.state()
        self.box.research_thread.side_effect = KeyboardInterrupt('stop')
        with self.assertRaises(KeyboardInterrupt):
            self.intake()
        self.assertEqual(self.state(), before)

    def test_incomplete_inbox_clears_only_intake_deferrals_and_keeps_cursor(self):
        self.seed(message('retry', reason=DEFERRED))
        before = self.state()
        units = {'mailbox-intake': ['retry'], 'other': ['keep']}
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('tick_deferred', canonical({'units': units})))
        tick = Tick(seconds=60)
        tick.bind(self.ledger)
        self.box.messages.side_effect = URLError(TimeoutError('Inbox page'))
        with self.assertRaises(URLError):
            self.intake()
        tick.finish()
        self.assertEqual(self.state(), before)
        self.assertEqual(tick.previous, units)
        resumed = Tick(seconds=60)
        resumed.bind(self.ledger)
        self.assertEqual(resumed.previous, {'other': ['keep']})

    def test_ndr_boundary_replay(self):
        ndr = message('notice', 'postmaster@example.org', at=NOW - timedelta(days=1),
                      reason='bounce', auto=True)
        self.seed(bounces=[ndr], through=ndr['receivedDateTime'])
        self.threads['notice'] = [{**ndr, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        Tick(seconds=1, clock=lambda: self.box.research_thread.call_count).bind(self.ledger)
        state = self.intake(ndr)
        self.box.research_thread.assert_called_once_with('notice')
        self.assertEqual([b['recipient'] for b in state['bounces']], ['lost@example.org'])
        self.assertEqual(state['bounces'][0]['original_recipient'], 'lost@example.org')
        self.assertNotIn('body', state['bounces'][0])

    def test_fresh_alias_precedes_retained_unregistered(self):
        old = message('cold-old', UNKNOWN, at=NOW - timedelta(days=3), reason=DEFERRED)
        self.threads['cold-old'] = [old]
        self.seed(old)
        fresh = self.alias_reply('alias')
        tick = Tick(seconds=1, clock=lambda: self.box.research_thread.call_count)
        tick.bind(self.ledger)
        tick.previous['mailbox-intake'] = [digest(old['internetMessageId'])]
        state = self.intake(fresh)
        self.box.research_thread.assert_called_once_with('alias')
        self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                         {'alias': mailbox.UNREGISTERED, 'cold-old': DEFERRED})

    def test_owner_rows_cannot_starve_third_group(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        checked = NOW.timestamp() - 60
        rows = [{**self.conversation(f'own-{i}', NOW - timedelta(days=2)),
                 'intake_reason': 'owner-controlled', 'checked_at': checked} for i in range(3)]
        cold = message('cold', UNKNOWN, at=NOW - timedelta(days=20), reason=DEFERRED)
        self.threads['cold'] = [cold]
        self.seed(*rows, cold)
        for step in range(3):
            at = NOW + timedelta(minutes=10 * step)
            self.ledger.tasks.clock = lambda: at.timestamp()
            self.box.research_thread.reset_mock()
            tick = Tick(seconds=3, clock=lambda: self.box.research_thread.call_count)
            tick.bind(self.ledger)
            state = self.intake(now=at)
            tick.finish()
            self.assertNotIn(DEFERRED, [m['intake_reason'] for m in state['unmapped']])
            self.assertEqual([(m['id'], m['intake_reason'], m['checked_at']) for m in state['unmapped']
                              if m['id'].startswith('own-')],
                             [(m['id'], 'owner-controlled', checked) for m in rows])
            self.box.research_thread.assert_not_called()

    def test_owner_rows_due_together_follow_fresh_alias_and_backlog(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        checked = NOW.timestamp() - 6 * 3600 - 1
        rows = [{**self.conversation(f'own-{i}', NOW - timedelta(days=2)),
                 'intake_reason': 'owner-controlled', 'checked_at': checked, 'owner_ids': ['quill']}
                for i in range(3)]
        retry = self.alias_reply('backlog', NOW - timedelta(days=1))
        self.seed(*rows, {**retry, 'intake_reason': DEFERRED})
        tick = Tick(seconds=3, clock=lambda: self.box.research_thread.call_count)
        tick.bind(self.ledger)
        tick.previous['mailbox-intake'] = [digest(rows[-1]['internetMessageId'])]
        state = self.intake(self.alias_reply('alias'))
        self.assertEqual(self.box.research_thread.call_args_list, [call('alias'), call('backlog'), call('own-2')])
        self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                         {'alias': mailbox.UNREGISTERED, 'backlog': mailbox.UNREGISTERED,
                          **{m['id']: 'owner-controlled' for m in rows}})

    def test_later_sent_snapshot_wakes_owner_before_six_hours(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        first = self.conversation('manual')
        self.intake(first)
        self.box.research_thread.reset_mock()
        later = self.advance_clock(minutes=1)
        answer = {**message('answer', OWNER, at=later), 'conversationId': 'manual',
                  'sentDateTime': stamp(later), 'toRecipients': [first['from']]}
        self.box.sent = [self.threads['manual'][0], {**answer, 'isDraft': True},
                         {**answer, 'conversationId': 'other'}, {**answer, 'from': first['from']}]
        self.intake(now=later)
        self.box.research_thread.assert_not_called()
        self.box.sent.append(answer)
        self.threads['manual'].append(answer)
        state = self.intake(now=self.advance_clock(minutes=2))
        self.box.research_thread.assert_called_once_with('manual')
        self.assertEqual(state['unmapped'], [])
        self.assertEqual(state['no_task'][digest(first['internetMessageId'])]['sent'], answer['internetMessageId'])

    def test_owner_recheck_skips_replay_but_reads_new_message_and_released_owner(self):
        decisions = self.root / 'tables/decisions.json'
        decisions.write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        first = self.conversation('manual')
        row, = self.intake(first)['unmapped']
        self.assertEqual(row['owner_ids'], ['quill'])
        self.box.research_thread.reset_mock()
        self.intake(first, now=NOW + timedelta(minutes=1))
        self.box.research_thread.assert_not_called()
        later = NOW + timedelta(minutes=2)
        second = {**message('followup', at=later), 'conversationId': 'manual'}
        self.threads['manual'].append(second)
        self.ledger.tasks.clock = lambda: later.timestamp()
        held = self.intake(second, now=later)['unmapped']
        self.box.research_thread.assert_called_once_with('manual')
        self.assertEqual([m['id'] for m in held], ['manual', 'followup'])
        self.assertEqual([m['intake_reason'] for m in held], [SUPERSEDED, 'owner-controlled'])
        self.assertTrue(all(m['checked_at'] == later.timestamp() for m in held))
        self.assertEqual(self.staged(), [])
        decisions.write_text(canonical({'owner_controlled_threads': []}))
        self.intake(now=later + timedelta(minutes=1))
        self.assertEqual(self.staged(), [second['internetMessageId']])

    def test_owner_recheck_after_new_mail_retires_previously_answered_row(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        first = self.conversation('manual')
        self.intake(first)
        later = NOW + timedelta(minutes=2)
        answer_at = later - timedelta(minutes=1)
        answer = {**message('answer', OWNER, at=answer_at), 'conversationId': 'manual',
                  'sentDateTime': stamp(answer_at), 'toRecipients': [first['from']]}
        followup = {**message('again', at=later), 'conversationId': 'manual'}
        self.threads['manual'].extend([answer, followup])
        state = self.intake(followup, now=later)
        self.assertEqual([m['id'] for m in state['unmapped']], ['again'])
        self.assertEqual(self.staged(), [])

    def test_owner_cooldown_leaves_a_read_for_fresh_unregistered_mail(self):
        (self.root / 'tables/decisions.json').write_text(canonical({'owner_controlled_threads': ['Nira Quill']}))
        self.intake(self.conversation('manual'))
        self.box.research_thread.reset_mock()
        Tick(seconds=1, clock=lambda: self.box.research_thread.call_count).bind(self.ledger)
        state = self.intake(self.alias_reply('alias'))
        self.box.research_thread.assert_called_once_with('alias')
        self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                         {'manual': 'owner-controlled', 'alias': mailbox.UNREGISTERED})

    def test_missing_readback_after_sent_link_keeps_evidence_through_expiry(self):
        alias = self.alias_reply('alias')
        self.intake(alias)
        self.threads['alias'] = []
        later = NOW + timedelta(hours=6)
        self.ledger.tasks.clock = lambda: later.timestamp()
        missing, = self.intake(now=later)['unmapped']
        self.assertIn('missing from conversation', missing['intake_reason'])
        self.assertTrue(missing['thread_has_sent'])
        later = NOW + timedelta(days=15)
        row, = self.intake(now=later)['unmapped']
        self.assertTrue(row['thread_has_sent'])
        self.assertEqual(row['intake_reason'], mailbox.AGED)
        self.assertEqual(self.staged(), [])

    def test_missing_internet_id_in_our_thread_ages_into_audit(self):
        arrival = self.conversation('unidentified')
        del arrival['internetMessageId']
        row, = self.intake(arrival)['unmapped']
        self.assertEqual(row['intake_reason'], 'missing Internet Message-ID')
        later = NOW + timedelta(days=15)
        row, = self.intake(now=later)['unmapped']
        self.assertEqual((row['id'], row['intake_reason']), ('unidentified', mailbox.AGED))
        self.assertTrue(row['thread_has_sent'])
        self.assertEqual(self.staged(), [])

    def test_expired_unregistered_replay_keeps_flags_across_later_ticks(self):
        alias = self.alias_reply('alias')
        self.intake(alias)
        self.box.research_thread.reset_mock()
        for days in (15, 16):
            later = NOW + timedelta(days=days)
            self.ledger.tasks.clock = lambda: later.timestamp()
            row, = self.intake({**alias, 'id': 'moved'}, now=later)['unmapped']
            self.assertTrue(row['thread_has_sent'])
            self.assertEqual(row['intake_reason'], mailbox.AGED)
        self.box.research_thread.assert_not_called()
        self.assertEqual(self.staged(), [])

    def test_superseded_registered_without_sent_survives_deferral_and_replay(self):
        self.box.match_inbound_sent = Mock(return_value=None)
        initial = message('registered', at=NOW - timedelta(hours=1))
        followup = {**message('followup', ALIAS), 'conversationId': 'registered'}
        self.threads['registered'] = [initial, followup]
        rows = {m['id']: m for m in self.intake(initial, followup)['unmapped']}
        self.assertEqual(rows['registered']['intake_reason'], SUPERSEDED)
        self.assertFalse(rows['registered'].get('thread_has_sent'))
        row = rows['followup']
        self.assertTrue(row['superseded_registered'])
        self.assertFalse(row.get('thread_has_sent'))
        Tick(seconds=0).bind(self.ledger)
        rows = {m['id']: m for m in self.intake(followup, now=NOW + timedelta(days=14))['unmapped']}
        self.assertEqual(rows['registered']['aged_from'], SUPERSEDED)
        row = rows['followup']
        self.assertEqual(row['intake_reason'], mailbox.UNREGISTERED)
        self.assertTrue(row['superseded_registered'])
        rows = self.intake(now=NOW + timedelta(days=15))['unmapped']
        self.assertEqual({m['id']: m['intake_reason'] for m in rows},
                         {'registered': mailbox.AGED, 'followup': mailbox.AGED})
        self.assertEqual(self.staged(), [])

    def test_expired_unread_rows_stop_retrying_without_losing_evidence(self):
        old = NOW - timedelta(days=15)
        self.seed(message('failed', at=old, reason='thread read failed; retained'),
                  message('bounded', UNKNOWN, at=old, reason='bounded; retained'),
                  message('deferred', UNKNOWN, at=old, reason=DEFERRED))
        for step in range(2):
            later = NOW + timedelta(days=step)
            self.ledger.tasks.clock = lambda: later.timestamp()
            state = self.intake(now=later)
            self.assertEqual({m['id']: m['aged_from'] for m in state['unmapped']},
                             {'failed': 'thread read failed; retained', 'bounded': 'bounded; retained',
                              'deferred': DEFERRED})
            self.assertTrue(all(m['intake_reason'] == mailbox.AGED for m in state['unmapped']))
        self.box.research_thread.assert_not_called()
        self.assertEqual(self.staged(), [])

    def test_read_failure_survives_a_budget_denial_until_expiry(self):
        failed = message('failed', at=NOW - timedelta(days=14), reason='thread read failed; retained')
        self.seed(failed)
        Tick(seconds=0).bind(self.ledger)
        row, = self.intake()['unmapped']
        self.assertEqual(row['intake_reason'], failed['intake_reason'])
        row, = self.intake(now=NOW + timedelta(seconds=1))['unmapped']
        self.assertEqual((row['intake_reason'], row['aged_from']), (mailbox.AGED, failed['intake_reason']))
        self.box.research_thread.assert_not_called()

    def test_compact_automatic_rows_age_without_requiring_original_headers(self):
        old = NOW - timedelta(days=16)
        self.seed({**message('notice', UNKNOWN, at=old, reason=mailbox.AUTOMATED),
                   'category': 'service-notice'},
                  {**message('edit', UNKNOWN, at=old, reason='editorial-action'),
                   'category': 'editorial-action', 'manuscript_id': 'TILE-52'})
        rows = {m['id']: m for m in self.intake()['unmapped']}
        self.assertEqual(set(rows), {'notice', 'edit'})
        self.assertEqual((rows['notice']['category'], rows['notice']['intake_reason']),
                         ('service-notice', mailbox.AGED))
        row = rows['edit']
        self.assertEqual((row['id'], row['intake_reason'], row['manuscript_id']),
                         ('edit', mailbox.AGED, 'TILE-52'))
        self.box.research_thread.assert_not_called()

    def test_automatic_notices_expire_and_editorial_requests_remain_auditable(self):
        self.config['mailbox'] = {'editorial_domains': ['journal.example.org'],
                                  'service_attention_domains': ['service.example.org']}
        editor = 'digest@journal.example.org'
        notice = message('info', editor, auto=True)
        service = message('service', 'support@service.example.org', auto=True)
        action = {**message('action', editor, auto=True), 'subject': 'Confirm authorship for TILE-123'}
        Tick(seconds=0).bind(self.ledger)
        rows = self.intake(notice, service, action)['unmapped']
        self.assertEqual({m['category'] for m in rows}, {'editorial-info', 'service-notice', 'editorial-action'})
        for day in (15, 16):
            rows = {m['category']: m for m in self.intake(now=self.advance_clock(days=day))['unmapped']}
            self.assertEqual(set(rows), {'service-notice', 'editorial-action'})
            self.assertEqual(rows['service-notice']['intake_reason'], mailbox.AGED)
            row = rows['editorial-action']
            self.assertEqual((row['intake_reason'], row['category'], row['manuscript_id']),
                             (mailbox.AGED, 'editorial-action', 'TILE-123'))
        self.box.research_thread.assert_not_called()

    def test_fresh_registered_reply_precedes_slow_deferred_registered_thread(self):
        old = self.conversation('retry', NOW - timedelta(days=2))
        fresh = self.conversation('arrival')
        self.seed({**old, 'intake_reason': DEFERRED})
        elapsed = 0
        tick = Tick(seconds=5, clock=lambda: elapsed)
        tick.bind(self.ledger)
        tick.previous['mailbox-intake'] = [digest(old['internetMessageId'])]

        def read(key):
            nonlocal elapsed
            elapsed += 5
            return self.threads[key]

        self.box.research_thread.side_effect = read
        state = self.intake(fresh)
        self.assertEqual(self.staged(), [fresh['internetMessageId']])
        self.assertEqual(self.box.research_thread.call_args_list, [call('arrival')])
        self.assertEqual([m['id'] for m in state['unmapped']], ['retry'])
        self.assertEqual(state['through'], stamp(NOW))

    def test_replayed_retained_id_cannot_take_the_last_task_slot(self):
        old = self.conversation('retry', NOW - timedelta(days=1))
        fresh = self.conversation('arrival')
        self.seed({**old, 'intake_reason': 'bounded; retained'})
        self.config['automation']['max_new_tasks_per_tick'] = 1
        state = self.intake(old, fresh)
        self.assertEqual(self.staged(), [fresh['internetMessageId']])
        self.assertEqual([m['id'] for m in state['unmapped']], ['retry'])
        self.intake(fresh, now=NOW + timedelta(minutes=1))
        self.assertEqual(self.staged(), [fresh['internetMessageId'], old['internetMessageId']])

    def test_boundary_replay_cannot_retain_a_reply_just_staged_at_deadline(self):
        old = self.conversation('retry', NOW - timedelta(days=1))
        self.seed({**old, 'intake_reason': DEFERRED})
        tick = Tick(seconds=1, clock=lambda: self.box.research_thread.call_count)
        tick.bind(self.ledger)
        state = self.intake(old)
        self.assertEqual(self.staged(), [old['internetMessageId']])
        self.assertEqual(state['unmapped'], [])
        self.assertFalse(tick.pending.get('mailbox-intake'))

    def test_inclusive_replay_does_not_revive_expired_unknown_mail(self):
        old = message('visitor', UNKNOWN, at=NOW - timedelta(days=20))
        self.seed(checked_stranger('visitor', NOW - timedelta(days=20)), through=old['receivedDateTime'])
        Tick(seconds=0).bind(self.ledger)
        state = self.intake(old)
        self.assertEqual(state['unmapped'], [])
        self.assertEqual(state['through'], stamp(NOW))
        self.box.research_thread.assert_not_called()

    def test_fresh_registered_attachment_upload_precedes_retained_plain_reply(self):
        old = self.conversation('retry', NOW - timedelta(days=2))
        self.seed({**old, 'intake_reason': DEFERRED})
        self.config['automation']['max_new_tasks_per_tick'] = 1
        fresh = self.conversation('arrival')
        self.threads['arrival'][1] = {**fresh, 'attachments': [
            {'id': 'sample', 'name': 'tile.txt', 'contentBytes': 'Ymx1ZQ=='}]}
        state = self.intake(fresh)
        self.assertEqual(self.staged(), [fresh['internetMessageId']])
        self.assertEqual([m['id'] for m in state['unmapped']], ['retry'])
        self.assertIn('upload', [op for op, _ in self.ledger.releases.calls])

    def test_old_ndr_enrichment_follows_arrival_and_keeps_recipient(self):
        ndr = message('notice', 'postmaster@example.org', at=NOW - timedelta(days=25),
                      reason='bounce', auto=True)
        self.seed(bounces=[ndr])
        self.threads['notice'] = [{**ndr, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        fresh = self.conversation('arrival')
        state = self.intake(fresh)
        self.assertEqual(self.box.research_thread.call_args_list, [call('arrival'), call('notice')])
        self.assertEqual(state['bounces'][0]['recipient'], 'lost@example.org')
        self.assertEqual(self.staged(), [fresh['internetMessageId']])

    def test_incomplete_notice_waits_for_reply_then_retries_exact_read(self):
        old = {'id': 'receipt', 'conversationId': 'notice', 'internetMessageId': None,
               'receivedDateTime': None, 'subject': 'Retained subject'}
        self.seed(machine_notices=[old], machine_notice_count=1)
        reply = self.conversation('reply', NOW - timedelta(minutes=1))
        self.assertEqual(self.bounded_tick(1, 0, reply), ['reply'])
        self.assertEqual(self.staged(), [reply['internetMessageId']])
        self.box.research_thread.side_effect = HTTPError('https://example.org', 429, 'Busy', {}, io.BytesIO())
        self.assertEqual(self.auth_tick(seconds=60, report=429), ['notice'])
        self.assertEqual(self.auth_tick(seconds=959), [])
        notice, = self.state()['machine_notices']
        self.assertEqual(notice['read_failure_status'], 429)
        self.assertNotIn('receivedDateTime', notice)
        self.box.research_thread.side_effect = None
        self.box.research_thread.return_value = [
            {**message('other', 'postmaster@example.org'), 'conversationId': 'notice'},
            {**message('receipt', 'noreply@example.org'), 'conversationId': 'notice', 'subject': None,
             'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        self.assertEqual(self.auth_tick(seconds=960), ['notice'])
        state = self.state()
        self.assertEqual((state['machine_notice_count'], state['machine_notices']), (1, []))
        bounce, = state['bounces']
        self.assertEqual((bounce['id'], bounce['subject'], bounce['recipient']),
                         ('receipt', 'Retained subject', 'lost@example.org'))
        self.assertNotIn('body', bounce)
        self.assertFalse(any(k.startswith('read_') for k in bounce))

    def test_exhausted_slice_counts_notice_and_preserves_ndrs_for_recovery(self):
        old = NOW - timedelta(days=21)
        notice = message('bulletin', 'no-reply@example.org', at=old, reason=DEFERRED, auto=True)
        ndr = message('failure', 'postmaster@example.org', at=old, reason='bounce', auto=True)
        self.seed(notice, bounces=[ndr])
        self.threads['failure'] = [{**ndr, 'body': {'content': 'Final-Recipient: rfc822; lost@example.org'}}]
        current = {**message('second', 'postmaster@example.org', auto=True),
                   'body': {'content': 'X-Failed-Recipients: absent@example.org'}}
        Tick(seconds=0).bind(self.ledger)
        state = self.intake(current)
        self.box.research_thread.assert_not_called()
        self.assertEqual(state['unmapped'], [])
        self.assertEqual(state['machine_notice_count'], 1)
        self.assertEqual([b.get('recipient') for b in state['bounces']], [None, 'absent@example.org'])
        self.assertTrue(all('body' not in b for b in state['bounces']))
        del self.ledger.tick
        state = self.intake(now=NOW + timedelta(minutes=1))
        self.assertEqual([b['recipient'] for b in state['bounces']], ['lost@example.org', 'absent@example.org'])
        self.assertEqual(state['machine_notice_count'], 1)
        self.assertEqual(self.staged(), [])

    def test_cursor_advances_with_retained_work_and_resumes_inclusively(self):
        self.config['automation']['max_new_tasks_per_tick'] = 0
        fresh = self.conversation('arrival')
        state = self.intake(message('our-copy', OWNER), fresh)
        self.assertEqual(state['through'], stamp(NOW))
        self.assertEqual([m['id'] for m in state['unmapped']], ['arrival'])
        self.assertIn(digest('<our-copy@example.org>'), state['no_task'])
        self.config['automation']['max_new_tasks_per_tick'] = 1
        self.intake(fresh, now=NOW + timedelta(minutes=1))
        self.assertIn('receivedDateTime ge ' + stamp(NOW), self.box.messages.call_args.args[1]['$filter'])
        self.assertEqual(self.staged(), [fresh['internetMessageId']])

    def test_retained_thread_timeout_reports_after_checkpointing_completed_inbox(self):
        old = self.conversation('retry', NOW - timedelta(days=2))
        self.seed({**old, 'intake_reason': DEFERRED})
        fresh = self.conversation('arrival')

        def read(key):
            if key == 'retry':
                raise TimeoutError('Synthetic thread timeout')
            return self.threads[key]

        self.box.research_thread.side_effect = read
        with self.assertRaisesRegex(TimeoutError, 'Synthetic thread timeout'):
            self.intake(fresh)
        self.assertEqual(self.staged(), [fresh['internetMessageId']])
        self.box.research_thread.side_effect = self.threads.__getitem__
        self.intake(now=self.advance_clock(minutes=15))
        self.assertIn('receivedDateTime ge ' + stamp(NOW), self.box.messages.call_args.args[1]['$filter'])
        self.assertEqual(self.staged(), [fresh['internetMessageId'], old['internetMessageId']])

    def test_expiry_precedes_both_budgets_and_preserves_operator_holds(self):
        limit = NOW - mailbox.MAX_INBOUND_AGE
        old = limit - timedelta(seconds=1)
        self.seed(message('auto', UNKNOWN, at=old, reason=DEFERRED, auto=True),
                  checked_stranger('unknown', old),
                  message('boundary', UNKNOWN, at=limit, reason=mailbox.UNREGISTERED),
                  {**message('manual', at=old, reason='owner-controlled'), 'checked_at': 1},
                  {**message('hold', at=old, reason=mailbox.UNSUPPORTED_ATTACHMENTS, auto=True),
                   'checked_at': 1, 'attachment_issues': [{'name': 'tile.eml'}]},
                  {**message('refused', at=old, reason=mailbox.REFUSAL_BLOCKED), 'checked_at': 1})
        self.config['automation']['max_new_tasks_per_tick'] = 0
        Tick(seconds=0).bind(self.ledger)
        state = self.intake()
        self.assertEqual({m['id'] for m in state['unmapped']}, {'boundary', 'manual', 'hold', 'refused'})
        hold = next(m for m in state['unmapped'] if m['id'] == 'hold')
        self.assertEqual(hold['checked_at'], 1)
        self.assertEqual(hold['attachment_issues'], [{'name': 'tile.eml'}])
        self.assertEqual(state['through'], stamp(NOW))
        self.box.research_thread.assert_not_called()

    def test_automatic_mail_loses_budget_reason_then_ages_out(self):
        auto = message('auto', UNKNOWN, at=NOW - timedelta(days=2), reason=DEFERRED, auto=True)
        self.seed(auto)
        row, = self.intake()['unmapped']
        self.assertEqual(row['intake_reason'], 'automated or bulk mail')
        self.assertEqual(self.intake(now=NOW + timedelta(days=13))['unmapped'], [])
        self.assertEqual(self.staged(), [])
        self.box.research_thread.assert_not_called()

    def test_restart_drops_expired_deferrals_and_keeps_unfinished_work(self):
        old = NOW - timedelta(days=22)
        expired = [checked_stranger(f'old-{i}', old) for i in range(32)]
        expired.append(message('away', UNKNOWN, at=old, reason=DEFERRED, auto=True))
        retry = self.conversation('retry', NOW - timedelta(days=2))
        self.seed(*expired, {**retry, 'intake_reason': DEFERRED})
        units = {'delivery': ['untouched'],
                 'mailbox-intake': [digest(m['internetMessageId']) for m in [*expired, retry]]}
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('tick_deferred', canonical({'units': units})))
        tick = Tick(seconds=0)
        tick.bind(self.ledger)
        state = self.intake()
        tick.finish()
        self.assertEqual([m['id'] for m in state['unmapped']], ['retry'])
        resumed = Tick(seconds=60)
        resumed.bind(self.ledger)
        self.assertEqual(resumed.previous, {'mailbox-intake': [digest(retry['internetMessageId'])],
                                            'delivery': ['untouched']})
        self.intake(now=NOW + timedelta(minutes=1))
        self.assertEqual(self.staged(), [retry['internetMessageId']])

    def test_large_backlog_makes_progress_alongside_repeated_arrivals(self):
        stale = NOW - timedelta(days=31)
        backlog = [checked_stranger(f'unknown-{i}', stale) for i in range(256)]
        backlog.extend(message(f'auto-{i}', UNKNOWN, at=stale, reason=DEFERRED, auto=True) for i in range(128))
        backlog.extend({**self.conversation(f'retry-{i}', NOW - timedelta(days=3)),
                        'intake_reason': DEFERRED} for i in range(128))
        self.seed(*backlog)
        units = {'mailbox-intake': [digest(m['internetMessageId']) for m in backlog]}
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('tick_deferred', canonical({'units': units})))
        for step in range(5):
            at = NOW + timedelta(minutes=step)
            fresh = self.conversation(f'fresh-{step}', at)
            self.box.research_thread.reset_mock()
            tick = Tick(seconds=2, clock=lambda: self.box.research_thread.call_count)
            tick.bind(self.ledger)
            state = self.intake(fresh, now=at)
            tick.finish()
            self.assertEqual(self.box.research_thread.call_args_list,
                             [call(f'fresh-{step}'), call(f'retry-{step}')])
            self.assertEqual(state['through'], stamp(at))
            self.assertEqual(len(state['unmapped']), 127 - step)
            self.assertEqual(len(tick.pending['mailbox-intake']), 127 - step)
            self.assertEqual(len(self.staged()), 2 * (step + 1))
            self.assertEqual(len(set(self.staged())), len(self.staged()))

    def test_retained_readback_cannot_stage_an_older_task_over_existing_coverage(self):
        first = self.conversation('partial', NOW - timedelta(hours=2))
        self.seed({**first, 'intake_reason': DEFERRED})
        task = self.add_inbound_task('partial', 'later', NOW - timedelta(hours=1), state='verified')
        state = self.intake()
        self.assertEqual([t['id'] for t in self.ledger.tasks.all()], [task])
        self.assertEqual(state['unmapped'], [])
        self.assertEqual([(m['id'], m['task_id']) for m in state['covered']], [('partial', task)])

    def test_saved_coverage_prevents_restaging_a_retained_message(self):
        archived = self.conversation('archived', NOW - timedelta(hours=1))
        self.seed({**archived, 'intake_reason': DEFERRED},
                  covered=[{**archived, 'intake_reason': 'covered', 'task_id': 'reply-fixture'}])
        state = self.intake()
        self.assertEqual(self.staged(), [])
        self.assertEqual(state['unmapped'], [])
        self.assertEqual([(m['id'], m['task_id']) for m in state['covered']], [('archived', 'reply-fixture')])

    def test_selected_attachment_hold_does_not_replace_superseded_evidence(self):
        first, latest = self.superseding_pair()
        checked = NOW.timestamp() - 300
        self.seed({**first, 'intake_reason': SUPERSEDED, 'checked_at': checked,
                   'evidence_checked': True, 'sender_registered': True},
                  {**latest, 'intake_reason': mailbox.UNSUPPORTED_ATTACHMENTS, 'checked_at': NOW.timestamp(),
                   'attachment_issues': [{'name': 'tile.txt'}]})
        for minute in (0, 355):
            state = self.intake(now=self.advance_clock(minutes=minute))
            rows = {m['id']: m for m in state['unmapped']}
            self.assertEqual(rows['conv']['intake_reason'], SUPERSEDED)
            self.assertEqual(rows['conv']['checked_at'], checked)
            self.assertTrue(rows['conv']['sender_registered'] and rows['conv']['evidence_checked'])
            self.assertEqual(rows['next-conv']['intake_reason'], mailbox.UNSUPPORTED_ATTACHMENTS)
            self.box.research_thread.assert_not_called()
        state = self.intake(now=self.advance_clock(hours=6))
        self.assertEqual({m['id']: m['intake_reason'] for m in state['unmapped']},
                         {'conv': SUPERSEDED, 'next-conv': mailbox.UNREGISTERED})
        self.box.research_thread.assert_called_once_with('conv')
