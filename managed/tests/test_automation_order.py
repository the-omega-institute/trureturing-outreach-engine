"""Exact branch/action equivalence and bounded scheduling on synthetic ledgers."""
from collections import Counter
from contextlib import nullcontext, redirect_stderr
import copy
import io
import math
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from managed import automation, automation_order, note_chain, note_closure
from managed.queue import GateError, canonical
from managed.tasks import KINDS, STATES, Tasks
from managed.tick import Tick
from managed.thread_staging import effective_inputs
from automation_fixtures import completed, guard, matrix_rows, row, seed
from test_tasks import use_fixture_workflow_revisions


def full_plan(ledger, rows, rounds, max_revisions):
    """Old candidate set: every row, in the old units() deferred order."""
    tick = getattr(ledger, 'tick', None)
    previous = {key: i for i, key in enumerate(tick.previous.get('automation', []))} if tick else {}
    ids = [r['id'] for r in sorted(rows, key=lambda r: previous.get(r['id'], len(previous)))]
    return {'order': ids, 'rotation': ids, 'fair_after': dict.fromkeys(ids, False)}


def old_branch(row, max_revisions=3):
    """Original branch predicates and revision-limit no-op exit."""
    data = row['data']
    if (row['kind'] == 'submission' and data.get('result', {}).get('outcome') == 'completed'
            and ((row['state'] == 'awaiting-review' and not data.get('submission_review_requested'))
                 or (row['state'] in automation.REVIEWED and data.get('review', {}).get('verdict') == 'PASS'
                     and automation.next_submission_round(effective_inputs(row)) is not None))):
        return 'submission'
    if note_closure.retry_reason(row):
        return 'note-retry'
    if automation.guard_continuable(row):
        return 'guard'
    if row['state'] in {'bounced', 'decision-recorded'} and not data.get('continuation_id'):
        count = effective_inputs(row).get('review_revisions', 0)
        if (row['state'] == 'bounced' and isinstance(count, (int, float)) and count + 1 > max_revisions
                and not data.get('review', {}).get('operator_reopen')):
            return None
        return 'revision'
    if (row['state'] in automation.REVIEWED and data.get('review', {}).get('verdict') == 'PASS'
            and (row['kind'] != 'shortnote' or automation.reviewed_shortnote(row))
            and row['kind'] != 'submission'
            and data['result'].get('routing', {}).get('independent_submission')):
        return 'independent-submission'
    return None


class AutomationOrderingTests(unittest.TestCase):
    def setUp(self):
        use_fixture_workflow_revisions(self)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'tables').mkdir()
        (self.root / 'tables/contacts.json').write_text('{"contacts": []}')
        (self.root / 'tables/refusals.json').write_text('{"refusals": []}')
        self.cfg = {'paused': False, 'automation': {
            'enabled': True, 'max_new_tasks_per_tick': 16, 'max_revisions': 3}}

    def ledger(self, name):
        tasks = Tasks(self.root / (name + '.sqlite3'), clock=lambda: 100.)
        self.addCleanup(tasks.close)
        return SimpleNamespace(tasks=tasks, save=Mock())

    def reconcile(self, ledger):
        automation.reconcile(ledger, self.cfg, self.root, revision='b' * 40)

    def test_prefilter_matches_every_original_branch_for_every_state_and_kind(self):
        rows = [automation_order.project(item) for item in matrix_rows()]
        self.assertEqual({r['kind'] for r in rows}, KINDS)
        self.assertEqual({r['state'] for r in rows}, STATES)
        # Compute the oracle from raw fixtures so a projection omission cannot
        # change both the native input and the expected candidate set.
        expected = {r['id'] for r in matrix_rows() if old_branch(r)}
        self.assertEqual({old_branch(r) for r in matrix_rows()} - {None}, {
            'submission', 'note-retry', 'guard', 'revision', 'independent-submission'})
        schedule = automation_order.plan(self.ledger('predicates'), rows, automation.submission_rounds(), 3)
        self.assertEqual(set(schedule['order']), expected)

    def test_projection_keeps_scheduling_fields_without_copying_payloads(self):
        item = guard('projection')
        item['request']['inputs']['instructions'] = 'synthetic private instructions'
        item['data']['result'].update(report='synthetic private report', packet={
            'body': 'synthetic private letter', 'attachments': [{'content_b64': 'c3ludGhldGlj'}]})
        item['data']['runtime_guard']['controls'][0]['prompt'] = 'synthetic guard prompt'
        projected = canonical(automation_order.project(item))
        for omitted in ('instructions', 'report', 'packet', 'attachments', 'content_b64', 'prompt'):
            self.assertNotIn(omitted, projected)
        self.assertIn('synthetic-response', projected)

    def test_nullable_historical_fields_on_noop_rows_do_not_fail_projection(self):
        rows = [row('nullable-' + kind, kind, data={
            'result': None, 'review': None, 'runtime_guard': None, 'thread_inputs': None})
            for kind in sorted(KINDS - {'submission'})]
        for item in rows:
            self.assertIsNone(old_branch(item))
            self.assertIsNone(automation_order.project(item)['data']['result'])
        ledger = self.ledger('nullable')
        seed(ledger.tasks, rows)
        self.reconcile(ledger)
        self.assertEqual(ledger.tasks.all(), [ledger.tasks.get(item['id']) for item in rows])
        self.assertFalse(ledger.save.called)

    def test_review_limit_matches_python_boundary_defaults_and_thread_overrides(self):
        ledger = self.ledger('review-limits')
        for limit in range(1, 11):
            rows, expected = [], set()
            counts = [-10 ** 400, -1, 0, False, True, limit - 1, limit, limit + 1,
                      float(limit), math.nextafter(float(limit - 1), math.inf),
                      10 ** 400, '3', '', None, [], {}]
            for state in ('bounced', 'decision-recorded'):
                for kind in sorted(KINDS):
                    for source in ('request', 'thread'):
                        for index, count in enumerate(counts):
                            name = f'{state}-{kind}-{source}-{index}'
                            item = row(name, kind, state, {'review_revisions': count}, completed(name))
                            if source == 'thread':
                                item['request']['inputs']['review_revisions'] = limit + 10
                                item['data']['thread_inputs'] = {'review_revisions': count}
                            rows.append(item)
                            try:
                                excluded = (state == 'bounced'
                                            and effective_inputs(item).get('review_revisions', 0) + 1 > limit)
                            except TypeError:
                                excluded = False
                            if not excluded:
                                expected.add(name)
                    name = f'{state}-{kind}-default'
                    rows.append(row(name, kind, state, data=completed(name)))
                    expected.add(name)
            ledger.tick = Tick()
            ledger.tick.previous['automation'] = [item['id'] for item in reversed(rows)]
            schedule = automation_order.plan(ledger, rows, automation.submission_rounds(), limit)
            self.assertEqual(set(schedule['order']), expected, limit)
            self.assertEqual(set(schedule['rotation']), expected, limit)

    def test_reconcile_passes_configured_limit_and_excludes_over_limit_mail(self):
        ledger = self.ledger('configured-limit')
        rows = []
        for name, count in [('at-limit', 0), ('over-limit', 1)]:
            item = row(name, state='bounced', inputs={'review_revisions': 9}, data=completed(name))
            item['data']['thread_inputs'] = {'review_revisions': count}
            rows.append(item)
        seed(ledger.tasks, rows)
        over_limit = ledger.tasks.get('over-limit')
        self.cfg['automation']['max_revisions'] = 1
        tick = Tick(60); tick.bind(ledger)
        tick.previous['automation'] = ['over-limit', 'at-limit']
        self.reconcile(ledger)
        at_limit = ledger.tasks.get('at-limit')
        child = ledger.tasks.get(at_limit['data']['continuation_id'])
        self.assertEqual(child['request']['inputs']['review_revisions'], 1)
        self.assertEqual(ledger.tasks.get('over-limit'), over_limit)
        self.assertEqual(tick.count, 1)
        self.assertEqual(tick.pending['automation'], [])

    def test_unknown_submission_round_waits_until_original_branch_is_reached(self):
        for source in ('request', 'thread'):
            with self.subTest(source=source):
                ledger = self.ledger('unknown-round-' + source)
                bad = row('unknown-round', 'submission', 'round-complete',
                          {'submission_round': 'synthetic-unknown'}, completed('unknown-round'))
                if source == 'thread':
                    bad['request']['inputs']['submission_round'] = 'finalize'
                    bad['data']['thread_inputs'] = {'submission_round': 'synthetic-unknown'}
                mail = row('urgent-mail', state='bounced', data=completed('urgent-mail'))
                rows = [bad, mail]
                seed(ledger.tasks, rows)
                original_bad = ledger.tasks.get(bad['id'])
                schedule = automation_order.plan(ledger, rows, automation.submission_rounds(), 3)
                self.assertEqual(schedule['order'], ['urgent-mail', 'unknown-round'])
                self.cfg['automation']['max_new_tasks_per_tick'] = 1
                self.reconcile(ledger)
                self.assertTrue(ledger.tasks.get(mail['id'])['data'].get('continuation_id'))
                self.assertEqual(ledger.tasks.get(bad['id']), original_bad)
                with self.assertRaisesRegex(GateError, '^Unknown submission round$'):
                    self.reconcile(ledger)

    def test_helper_errors_fail_closed_and_preserve_stderr(self):
        ledger = self.ledger('helper-errors')
        rows = [row('mail', state='bounced', data=completed('mail'))]
        failures = [
            (subprocess.CalledProcessError(1, ['helper'], stderr='synthetic native refusal'),
             'CalledProcessError', 'synthetic native refusal'),
            (subprocess.TimeoutExpired(['helper'], 30, stderr=b'synthetic timeout details'),
             'TimeoutExpired', 'synthetic timeout details'),
            (FileNotFoundError(2, 'No such file or directory', 'synthetic-missing-helper'),
             'FileNotFoundError', 'synthetic-missing-helper'),
            (subprocess.CompletedProcess(['helper'], 0, stdout='{', stderr='synthetic JSON details'),
             'JSONDecodeError', 'synthetic JSON details'),
        ]
        for outcome, error_type, detail in failures:
            with self.subTest(error_type=error_type):
                arguments = ({'side_effect': outcome} if isinstance(outcome, Exception)
                             else {'return_value': outcome})
                with patch.object(note_chain.subprocess, 'run', **arguments), \
                        patch.object(automation_order, 'units') as units:
                    with self.assertRaises(GateError) as raised:
                        with automation_order.ordered(ledger, rows, automation.submission_rounds(), 3):
                            self.fail('An unavailable helper must not admit rows')
                    message = str(raised.exception)
                    self.assertIn('Automation ordering helper failed', message)
                    self.assertIn(error_type, message)
                    self.assertIn(detail, message)
                    self.assertIn('stderr:', message)
                    self.assertIsNotNone(raised.exception.__cause__)
                    units.assert_not_called()
        self.assertFalse(ledger.save.called)
        self.assertEqual(ledger.tasks.all(), [])

    def test_unknown_helper_ids_fail_closed(self):
        ledger = self.ledger('unknown-helper-ids')
        response = {'schema': automation_order.SCHEMA, 'turn_key': automation_order.TURN_KEY,
                    'order': ['unknown'], 'rotation': ['unknown'], 'fair_after': {'unknown': False}}
        with patch.object(automation_order, 'call_native', return_value=response), \
                patch.object(automation_order, 'units') as units:
            with self.assertRaisesRegex(GateError, '^Unknown automation candidate IDs$'):
                with automation_order.ordered(ledger, [row('known')], automation.submission_rounds(), 3):
                    self.fail('Unknown helper IDs must not admit rows')
            units.assert_not_called()

    def test_input_bound_uses_automation_name_and_stops_before_helper(self):
        with patch.object(automation_order, 'MAX_JSON', 1), \
                patch.object(note_chain.subprocess, 'run') as helper:
            with self.assertRaisesRegex(GateError, '^Automation ordering input exceeds bound$'):
                automation_order.plan(self.ledger('input-bound'), [row('row')],
                                      automation.submission_rounds(), 3)
            helper.assert_not_called()

    def test_thread_note_round_does_not_affect_retry_reason(self):
        rows = []
        for request_round, thread_round, reason in [('draft', 'uplift', 'draft'), ('uplift', 'draft', None)]:
            name = 'immutable-' + request_round
            data = completed(name)
            data.update(thread_inputs={'note_round': thread_round})
            data['result'].update(formalization_gaps=[], value_assessment={'verdict': 'substantial'})
            item = row(name, 'shortnote', 'awaiting-review', {'note_round': request_round}, data)
            self.assertEqual(note_closure.retry_reason(item), reason)
            rows.append(item)
        schedule = automation_order.plan(self.ledger('note-round'), rows, automation.submission_rounds(), 3)
        self.assertEqual(schedule['order'], ['immutable-draft'])

    def test_falsey_continuation_ids_allow_revision_and_guard_candidates(self):
        rows = []
        for index, continuation in enumerate(('', 0, None, 'existing-child')):
            for kind in ('reply', 'firstcontact'):
                for state in ('bounced', 'decision-recorded', 'held'):
                    name = f'continuation-{index}-{kind}-{state}'
                    item = (guard(name, kind) if state == 'held'
                            else row(name, kind, state, data=completed(name)))
                    item['data']['continuation_id'] = continuation
                    rows.append(item)
        schedule = automation_order.plan(self.ledger('continuations'), rows, automation.submission_rounds(), 3)
        self.assertEqual(set(schedule['order']), {item['id'] for item in rows
                                                if not item['data']['continuation_id']})

    def test_full_and_filtered_ledgers_produce_identical_actions(self):
        results = []
        for name, unfiltered in [('old', True), ('filtered', False)]:
            ledger = self.ledger(name)
            seed(ledger.tasks, matrix_rows())
            ledger.tasks.db.executemany('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',
                                        ((r['id'], 'synthetic-identity', '{}', 0, r['id']) for r in matrix_rows()))
            actions = []
            add, update = ledger.tasks._add, ledger.tasks._update

            def capture_add(request):
                actions.append(('add', copy.deepcopy(request)))
                return add(request)

            def capture_update(task_id, revision, state, data):
                actions.append(('update', task_id, revision, state, copy.deepcopy(data)))
                return update(task_id, revision, state, data)

            # Plain replacements avoid Mock call histories retaining every full
            # ledger snapshot. The explicit action records remain the oracle.
            selection = patch.object(automation_order, 'plan', new=full_plan) if unfiltered else nullcontext()
            with selection, patch.object(ledger.tasks, '_add', new=capture_add), \
                    patch.object(ledger.tasks, '_update', new=capture_update):
                for _ in range(100):
                    before = ledger.tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0]
                    self.reconcile(ledger)
                    after = ledger.tasks.db.execute('SELECT COUNT(*) FROM task_events').fetchone()[0]
                    if before == after:
                        break
                else:
                    self.fail('Synthetic continuation ledger did not settle')
            # _add calls for already-existing immutable children are also
            # compared by the final task set; action records count real writes.
            writes = Counter(canonical([r['id'], r['state'], r['revision'], r['data']])
                             for r in ledger.tasks.all())
            added = {canonical(a[1]) for a in actions if a[0] == 'add'}
            updated = Counter(canonical(a) for a in actions if a[0] == 'update')
            sources = [tuple(r) for r in ledger.tasks.db.execute('SELECT * FROM pipeline_sources ORDER BY result_id')]
            results.append((writes, added, updated, sources))
            actions.clear()
            ledger.tasks.close()
        self.assertEqual(results[0], results[1])

    def test_bounced_reply_last_after_10000_noops_continues_in_first_small_slice(self):
        def rows():
            for i in range(10_000):
                yield row(f'non-actionable-{i}', 'research', 'verified')
            yield row('last-bounced-reply', state='bounced', data=completed('last-bounced-reply'))

        self.cfg['automation']['max_new_tasks_per_tick'] = 1
        for name, unfiltered in [('old-small-slice', True), ('new-small-slice', False)]:
            with self.subTest(unfiltered=unfiltered):
                ledger = self.ledger(name)
                seed(ledger.tasks, rows())
                ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)', ('tick_deferred', canonical({
                    'units': {'automation': [r['id'] for r in rows()]}, 'resume': 'automation'})))
                now = [100.]
                tick = Tick(.01, clock=lambda: now[0]); tick.bind(ledger)
                original = automation.guard_continuable

                def per_row_cost(item):
                    now[0] += .004
                    return original(item)

                selection = patch.object(automation_order, 'plan', new=full_plan) if unfiltered else nullcontext()
                with selection, patch.object(automation, 'guard_continuable', new=per_row_cost), \
                        redirect_stderr(io.StringIO()):
                    self.reconcile(ledger)
                    tick.finish()
                parent = ledger.tasks.get('last-bounced-reply')
                self.assertEqual(bool(parent['data'].get('continuation_id')), not unfiltered)
                if not unfiltered:
                    child = ledger.tasks.get(parent['data']['continuation_id'])
                    self.assertEqual(child['request']['inputs']['automation_parent']['task_id'], parent['id'])
                    self.assertEqual(tick.count, 1)
                    self.assertEqual(tick.pending['automation'], [])
                else:
                    self.assertIn(parent['id'], tick.pending['automation'])
                    self.assertEqual(tick.count, 3)
                ledger.tasks.close()

    def test_mail_then_guard_then_stable_deferred_rotation(self):
        ledger = self.ledger('order')
        rows = [row('new-other', state='bounced', kind='research', data=completed('new-other')),
                guard('guard'), row('mail', state='decision-recorded', data=completed('mail')),
                row('old-other', state='bounced', kind='daily', data=completed('old-other'))]
        ledger.tick = Tick()
        ledger.tick.previous['automation'] = ['old-other', 'irrelevant-old-row', 'new-other', 'guard', 'mail']
        schedule = automation_order.plan(ledger, rows, automation.submission_rounds(), 3)
        self.assertEqual(schedule['order'], ['mail', 'guard', 'old-other', 'new-other'])
        self.assertEqual(schedule['rotation'], ['old-other', 'new-other', 'guard', 'mail'])

    def test_budget_break_retains_tail_and_restarts_fairly_under_continuous_priority_arrivals(self):
        ledger = self.ledger('fairness')
        originals = [row('ordinary-' + str(i), 'research', 'bounced', data=completed('ordinary-' + str(i)))
                     for i in range(4)]
        originals.append(guard('old-guard'))
        seed(ledger.tasks, originals)
        self.cfg['automation']['max_new_tasks_per_tick'] = 1
        first = None
        for i in range(12):
            mail = row(f'new-mail-{i}', state='bounced', data=completed(f'new-mail-{i}'))
            seed(ledger.tasks, [mail])
            tick = Tick(60); tick.bind(ledger)
            self.reconcile(ledger)
            tick.finish()
            if i == 0:
                first = ledger.tasks.get(mail['id'])
                self.assertTrue(first['data'].get('continuation_id'))
                self.assertEqual(tick.pending['automation'], [r['id'] for r in originals])
            # Reopen the actual SQLite ledger every time: turns and deferred
            # rotation must survive beyond a particular Tick/Python instance.
            path = ledger.tasks.path
            ledger.tasks.close()
            ledger.tasks = Tasks(path, clock=lambda: 100.)
            self.addCleanup(ledger.tasks.close)
        self.assertIsNotNone(first)
        for original in originals:
            self.assertTrue(ledger.tasks.get(original['id'])['data'].get('continuation_id'), original['id'])

    def test_exhausted_slice_drops_noops_but_keeps_all_actionable_deferred_rows(self):
        ledger = self.ledger('expired')
        rows = [row('noop'), guard('guard'), row('mail', state='bounced', data=completed('mail'))]
        seed(ledger.tasks, rows)
        tick = Tick(0); tick.bind(ledger)
        tick.previous['automation'] = ['noop', 'guard', 'mail']
        self.reconcile(ledger)
        self.assertEqual(tick.count, 0)
        self.assertEqual(tick.pending['automation'], ['guard', 'mail'])
        self.assertIsNone(ledger.tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',
                                                (automation_order.TURN_KEY,)).fetchone())

    def test_exhausted_slice_keeps_persisted_fairness_turn_until_a_row_completes(self):
        ledger = self.ledger('expired-fair-turn')
        rows = [row('ordinary', 'research', 'bounced', data=completed('ordinary')),
                row('urgent', state='bounced', data=completed('urgent'))]
        seed(ledger.tasks, rows)
        ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                (automation_order.TURN_KEY, 'true'))
        tick = Tick(0); tick.bind(ledger)
        tick.previous['automation'] = ['ordinary', 'urgent']
        self.reconcile(ledger)
        self.assertEqual(tick.count, 0)
        self.assertEqual(tick.pending['automation'], ['ordinary', 'urgent'])
        self.assertEqual(ledger.tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',
                                                (automation_order.TURN_KEY,)).fetchone()[0], 'true')
        tick.finish()
        ledger.tasks.close()
        ledger.tasks = Tasks(ledger.tasks.path, clock=lambda: 100.)
        self.addCleanup(ledger.tasks.close)
        tick = Tick(60); tick.bind(ledger)
        self.cfg['automation']['max_new_tasks_per_tick'] = 1
        self.reconcile(ledger)
        self.assertTrue(ledger.tasks.get('ordinary')['data'].get('continuation_id'))
        self.assertFalse(ledger.tasks.get('urgent')['data'].get('continuation_id'))
        self.assertEqual(ledger.tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',
                                                (automation_order.TURN_KEY,)).fetchone()[0], 'false')


if __name__ == '__main__':
    unittest.main()
