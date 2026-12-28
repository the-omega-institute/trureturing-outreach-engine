"""Synthetic checks for local execution alongside the serialized CMA writer."""
from collections import Counter
from contextlib import redirect_stderr
import io
import math
from pathlib import Path
import random
import unittest
from unittest.mock import patch

from managed import control, lanes, local_run, pipeline
from managed.firstcontact_history import PAPER_CONTACT_REASON
from managed.queue import canonical
from managed.sandbox_pool import SandboxPool, group_config, local_queued, rotate_groups, task_group
from managed.tasks import WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH, unstarted
from managed.tick import Tick
from test_sandbox_groups import GroupFixture
from test_tasks import request


class LocalKindTests(GroupFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.local = ['shortnote', 'mathesis', 'firstcontact']
        self.cfg.update(kind_quota='equal', followup_lane=True, advance={})
        self.cfg['kinds'].update(reply=True, mathesis=True, firstcontact=True)
        self.pool = self.cfg['sandbox_pool']
        self.pool.update(local_kinds=self.local, prioritize_correspondence_notes=True,
                         groups=[{'name': 'mail', 'kinds': ['reply', 'research'], 'max_sandboxes': 2}])

    def contact_tables(self):
        tables = self.folder / 'tables'
        tables.mkdir(exist_ok=True)
        contact = dict(id='author', name='Synthetic Author', email='author@example.invalid')
        (tables / 'contacts.json').write_text(canonical({'contacts': [contact]}))
        (tables / 'refusals.json').write_text(canonical({'refusals': []}))
        self.enterContext(patch.object(control, 'ROOT', self.folder))

    def test_validate_local_kinds_and_group_coverage(self):
        lanes.validate(self.cfg)
        for invalid, reason in [
            (None, 'list'), ('shortnote', 'list'), ([{}], 'known'), (['other'], 'known'),
            (self.local * 2, 'duplicate'), (self.local + ['reply'], 'group'),
            (['mathesis'], 'missing'),
        ]:
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, reason):
                lanes.validate({**self.cfg, 'sandbox_pool': {**self.pool, 'local_kinds': invalid}})
        for groups in ({}, {'groups': []}):
            with self.subTest(groups=groups):
                pool = dict(max_sandboxes=1, local_kinds=self.local, **groups)
                group_config(pool, {'shortnote': True})
                with self.assertRaisesRegex(ValueError, 'missing'):
                    lanes.validate({**self.cfg, 'sandbox_pool': pool})
        with self.assertRaisesRegex(ValueError, 'known'):
            lanes.validate({'kinds': {}, 'sandbox_pool': {'local_kinds': ['other']}})

    def test_local_reply_requires_enabled_research_to_be_local(self):
        pool = dict(max_sandboxes=1, local_kinds=['reply'],
                    groups=[dict(name='science', kinds=['research'], max_sandboxes=1)])
        with self.assertRaisesRegex(ValueError, 'research.*local'):
            group_config(pool, dict(reply=True, research=True))
        group_config(pool, dict(reply=True, research=False))
        group_config(dict(local_kinds=['reply', 'research']), dict(reply=True, research=True))

    def test_local_queue_is_untouched_while_mail_admits(self):
        self.contact_tables()
        reply = self.queue('mail', 'reply')
        queued = [self.queue('note', 'shortnote', reply_origin_task_id=reply['id']),
                  self.queue('followup', 'mathesis', owner_ids=['scholar']),
                  self.queue('contact', 'firstcontact', recipient_emails=['author@example.invalid']),
                  self.queue('new', 'shortnote')]
        self.cfg['max_active'] = 1
        saved = {'units': {'advance': [r['id'] for r in queued]}}
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('tick_deferred', canonical(saved)))
        tick = Tick(540, clock=lambda: 0)
        tick.bind(self.ledger)
        tick.current = 'advance'
        log = io.StringIO()
        with redirect_stderr(log), patch('managed.recording.admission') as decisions:
            self.tick()
            tick.finish()
        self.assertEqual([c.args[0] for c in decisions.call_args_list], ['mail'])
        self.assertEqual(self.ledger.tasks.get('mail')['state'], 'running')
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual(len(self.cma.admissions), 1)
        self.assertEqual([line for line in log.getvalue().splitlines() if 'local-kinds' in line],
                         ['local-kinds queued=4 kinds=firstcontact,mathesis,shortnote'])
        self.assertFalse(tick.pending.get('advance'))
        self.assertFalse(self.state('tick_deferred'))
        rows = self.ledger.tasks.all()
        self.assertEqual([self.ledger.tasks.get(r['id']) for r in queued], queued)
        self.assertEqual({r['id'] for r in local_run.selection(rows, set(self.local))},
                         {r['id'] for r in queued})
        for row in queued:
            self.assertTrue(local_run.executable(row))
            self.assertEqual(local_run.target(rows, row['id']), row)

    def test_local_notes_never_use_reply_slots_or_quota(self):
        note = self.queue('linked', 'shortnote')
        note = self.ledger.tasks.update(note['id'], note['revision'], 'queued', {'pool_group': 'mail'})
        linked = {note['id']}
        pool = SandboxPool(self.ledger, self.pool, self.cfg['kinds'], correspondence=linked)
        self.assertIsNone(task_group(note, pool.kind_groups, linked))
        self.assertFalse(pool.can_admit(note, [note]))
        self.assertEqual(pool.slot(note, cma=self.cma), (False, None))
        self.assertFalse(pool.busy('mail', [note]))
        self.assertEqual(lanes.quotas(self.cfg), {'reply': 6, 'research': 6})
        self.assertFalse(control.lane_demand(note, self.ledger.tasks, self.cfg, [], set()))
        self.assertFalse(self.cma.calls)
        self.pool['groups'] = [dict(name=kind, kinds=[kind], max_sandboxes=1)
                               for kind in ('reply', 'research')]
        first = self.queue('first')
        second = self.queue('second')
        mail = self.queue('other', 'reply')
        rows = [first, note, second, mail]
        saved = {note['id']: 0}
        self.assertEqual(rotate_groups(rows, self.cfg, linked, saved), [first, note, mail, second])
        self.assertEqual(control.dispatch_order(rows, self.cfg, linked, saved), [mail, first, second])

    def test_all_local_queue_uses_no_admission_units_or_reserve(self):
        self.pool.update(local_kinds=list(self.cfg['kinds']), groups=[],
                         prioritize_correspondence_notes=False)
        rows = [self.queue('triage', kind_tag='triage'), self.queue('note', 'shortnote')]
        pool = SandboxPool(self.ledger, self.pool, self.cfg['kinds'])
        self.assertFalse(pool.busy(None, rows))
        self.assertFalse(pool.can_admit(rows[0], rows))
        self.assertEqual(pool.slot(rows[0], cma=self.cma), (False, None))
        tick = Tick(1, clock=lambda: 0)
        tick.bind(self.ledger)
        tick.current = 'advance'
        with patch('managed.recording.admission') as decisions, redirect_stderr(io.StringIO()) as log:
            self.tick()
        decisions.assert_not_called()
        self.assertNotIn('admission-skips', log.getvalue())
        self.assertFalse(tick.pending.get('advance'))
        self.assertFalse(self.cma.calls or self.cma.creates or self.cma.admissions)
        self.assertEqual(self.ledger.tasks.all(), rows)

    def test_distant_first_contact_gets_paper_hold_on_first_local_tick(self):
        self.contact_tables()
        notes = [self.queue(f'note-{i}', 'shortnote') for i in range(600)]
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('local_admission_cursor', canonical(notes[79]['queue_order'])))
        self.queue('paper', 'firstcontact', excluded_recipients=[
            dict(contact_id='author', reason='active thread; continue as a reply')])
        self.tick()
        paper = self.ledger.tasks.get('paper')
        self.assertEqual(paper['state'], 'held')
        self.assertEqual(paper['data']['reason'], PAPER_CONTACT_REASON)
        self.assertEqual(self.state('local_admission_cursor'), notes[110]['queue_order'])

    def test_large_local_queue_reads_tables_once_per_tick_and_rotates_after_restore(self):
        self.contact_tables()
        tables = self.folder / 'tables'
        result = dict(id='result', upstream_status='resolved-at-current-snapshot',
                      upstream=dict(repository='synthetic', resolution_kind='proof',
                                    declaration_gids=['proof']))
        link = dict(scenario=3, result_id=result['id'], source_identity=pipeline.source_identity(result))
        (tables / 'results.json').write_text(canonical({'results': [result]}))
        (tables / 'decisions.json').write_text('{}')
        (tables / 'threads.json').write_text('{"lines":[]}')
        for index in range(800):
            if index % 16:
                self.queue(f'local-{index}', 'shortnote', pipeline=link)
            else:
                self.queue(f'local-{index}', 'firstcontact', recipient_emails=['author@example.invalid'])
        reads = Counter()
        read_text = Path.read_text

        def count(path, *args, **kwargs):
            if path.parent == tables:
                reads[path.name] += 1
            return read_text(path, *args, **kwargs)

        with patch.object(Path, 'read_text', count), patch.object(
                control, 'queued_gates', wraps=control.queued_gates) as gates:
            letters = [f'local-{i}' for i in range(0, 800, 16)]
            notes = [f'local-{i}' for i in range(800) if i % 16]
            seen = set()
            share = control.LOCAL_CHECK_LIMIT // 2
            for start in range(0, len(letters), share):
                reads.clear()
                gates.reset_mock()
                self.tick()
                visited = [c.args[0]['id'] for c in gates.call_args_list]
                self.assertEqual(len(set(visited)), 32)
                self.assertEqual(visited[::2], (letters * 2)[start:start+share])
                self.assertEqual(visited[1::2], notes[start:start+share])
                seen.update(visited[::2])
                self.assertEqual(self.state('local_letter_cursor'),
                                 self.ledger.tasks.get(visited[-2])['queue_order'])
                self.assertEqual(self.state('local_admission_cursor'),
                                 self.ledger.tasks.get(visited[-1])['queue_order'])
                self.assertEqual(reads, {name+'.json': 1 for name in
                                 ('results', 'decisions', 'contacts', 'refusals', 'threads')})
                if not start:
                    self.restore()
                    (tables / 'results.json').write_text('{"results":[]}')
        self.assertEqual(seen, set(letters))
        self.assertEqual(self.ledger.tasks.get('local-1')['state'], 'queued')
        self.assertEqual(self.ledger.tasks.get(notes[16])['state'], 'held')
        self.assertEqual(self.ledger.tasks.get(notes[64])['state'], 'queued')
        self.assertFalse(self.cma.calls or self.cma.creates)

    def test_letters_alone_use_full_window_without_moving_rotation_cursor(self):
        self.pool.update(local_kinds=list(self.cfg['kinds']), groups=[],
                         prioritize_correspondence_notes=False)
        letters = [self.queue(f'letter-{i}', ('research', 'reply', 'firstcontact')[i % 3])
                   for i in range(51)]
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('local_admission_cursor', canonical(17)))
        seen = set()
        with patch.object(control, 'queued_gates') as gates:
            for turn in range(math.ceil(len(letters) / control.LOCAL_CHECK_LIMIT)):
                gates.reset_mock()
                self.tick()
                visited = [c.args[0]['id'] for c in gates.call_args_list]
                self.assertEqual(visited, [r['id'] for r in (letters * 2)[turn*32:turn*32+32]])
                seen.update(visited)
                self.assertEqual(self.state('local_letter_cursor'),
                                 self.ledger.tasks.get(visited[-1])['queue_order'])
                self.assertEqual(self.state('local_admission_cursor'), 17)
        self.assertIn(letters[-1]['id'], seen)
        self.assertEqual(len(seen), len(letters))

    def test_reserve_reached_after_letter_preserves_rotation_cursor(self):
        note = self.queue('note', 'shortnote')
        self.queue('other', 'shortnote')
        self.queue('letter', 'firstcontact')
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('local_admission_cursor', canonical(note['queue_order'])))
        visited = []
        tick = Tick(150, clock=lambda: len(visited))
        tick.bind(self.ledger)
        tick.current = 'advance'
        with patch.object(control, 'queued_gates', lambda row, *args: visited.append(row['id'])):
            self.tick()
        self.assertEqual(visited, ['letter'])
        self.assertEqual(self.state('local_admission_cursor'), note['queue_order'])

    def test_reserve_saves_only_visited_positions_then_full_pass_clears_both(self):
        notes = [self.queue(f'note-{i}', 'shortnote') for i in range(3)]
        letters = [self.queue(f'letter-{i}', 'firstcontact') for i in range(3)]
        visited = []
        with patch.object(control, 'queued_gates', lambda row, *args: visited.append(row['id'])):
            for budget in (152, 149, 160):
                tick = Tick(budget, clock=lambda: len(visited))
                tick.bind(self.ledger)
                tick.current = 'advance'
                self.tick()
                if budget < 160:
                    self.assertEqual(visited, ['letter-0', 'note-0', 'letter-1'])
                    self.assertEqual(self.state('local_letter_cursor'), letters[1]['queue_order'])
                    self.assertEqual(self.state('local_admission_cursor'), notes[0]['queue_order'])
        self.assertEqual(visited[3:], ['letter-2', 'note-1', 'letter-0', 'note-2', 'letter-1', 'note-0'])
        self.assertEqual(self.state('local_letter_cursor'), [])
        self.assertEqual(self.state('local_admission_cursor'), [])

    def test_local_checks_stop_at_reserve_and_resume_with_the_next_row(self):
        for index in range(3):
            self.queue(f'note-{index}', 'shortnote')
        now = 0
        visited = []

        def check(row, *args):
            nonlocal now
            visited.append(row['id'])
            now += 1

        with patch.object(control, 'queued_gates', check):
            for _ in range(4):
                tick = Tick(150, clock=lambda: now)
                tick.bind(self.ledger)
                tick.current = 'advance'
                self.tick()
                self.assertFalse(tick.pending.get('advance'))
        self.assertEqual(visited, ['note-0', 'note-1', 'note-2', 'note-0'])

    def test_removing_local_kinds_clears_both_cursors(self):
        self.ledger.tasks.db.executemany('INSERT INTO pipeline_state VALUES(?,?)',
                                         [('local_admission_cursor', '32'), ('local_letter_cursor', '12')])
        self.pool['groups'][0]['kinds'].extend(self.pool.pop('local_kinds'))
        self.tick()
        self.assertEqual(self.state('local_admission_cursor'), [])
        self.assertEqual(self.state('local_letter_cursor'), [])

    def test_invalid_native_local_checks_fall_back_to_the_same_rotation(self):
        rows = [self.queue(f'note-{i}', 'shortnote') for i in range(34)]
        letters = [self.queue(f'letter-{i}', 'firstcontact') for i in range(20)]
        native = control.sandbox_lifecycle.native
        expected = [i for pair in zip([52, 53, *range(34, 48)], [31, 32, 33, *range(13)]) for i in pair]
        # Reject stale positions even when every index is in range and alternates correctly.
        for invalid in (-1, 54, 0, True, 13):
            def respond(operation, **values):
                if operation == 'local-checks':
                    return [*expected[:-1], invalid]
                return native(operation, **values)

            self.ledger.tasks.db.executemany('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)', [
                ('local_admission_cursor', canonical(rows[30]['queue_order'])),
                ('local_letter_cursor', canonical(letters[17]['queue_order']))])
            with self.subTest(index=invalid), patch.object(control.sandbox_lifecycle, 'native', respond), \
                    patch.object(control, 'queued_gates') as gates, redirect_stderr(io.StringIO()) as log:
                self.tick()
                self.assertIn('Invalid native local-checks indices', log.getvalue())
                self.assertEqual([c.args[0]['id'] for c in gates.call_args_list],
                                 [(rows + letters)[i]['id'] for i in expected])
                self.assertEqual(self.state('local_admission_cursor'), rows[12]['queue_order'])
                self.assertEqual(self.state('local_letter_cursor'), letters[13]['queue_order'])

    def test_random_local_checks_match_native(self):
        rng = random.Random(90117)
        for case in range(1200):
            size = rng.randrange(150)
            keys = [rng.randrange(1, 200) for _ in range(size)]
            after, letter_after = rng.randrange(201), rng.randrange(201)
            args = dict(keys=keys, after=after)
            kinds = []
            if case % 10:
                choices = rng.choice([('reply', 'research', 'firstcontact'), ('mathesis', 'shortnote'),
                                      ('reply', 'research', 'firstcontact', 'mathesis', 'shortnote')])
                kinds = rng.choices(choices, k=size)
                args.update(kinds=kinds, letter_after=letter_after)
            letters = [kind in control.LOCAL_LETTER_KINDS for kind in kinds] if kinds else [False] * size
            with self.subTest(case=case):
                turns = control.sandbox_lifecycle.native('local-checks', **args)
                self.assertEqual(turns, control._local_turns(keys, letters, after, letter_after))
                self.assertLessEqual(len(turns), 32)
                self.assertEqual(len(turns), len(set(turns)))

    def test_queued_local_notes_do_not_keep_surplus_capacity_busy(self):
        self.pool['groups'].append(dict(name='notes', kinds=[], max_sandboxes=1))
        entries = self.seed_pool(3)
        for entry, group in zip(entries, ['mail', 'mail', 'notes']):
            entry.update(group=group, idle_since=self.now - 1000)
        self.ledger.tasks.db.execute('UPDATE pipeline_state SET payload=? WHERE key=?',
                                     (canonical(entries), 'sandbox_pool'))
        row = self.queue('linked', 'shortnote')
        pool = SandboxPool(self.ledger, self.pool, self.cfg['kinds'], correspondence={row['id']})
        pool.health(self.cma)
        pool.idle(self.cma)
        self.assertEqual([entry['group'] for entry in pool.entries], ['mail', 'notes'])
        self.assertEqual([(entry['sandbox_id'], entry['rotated']) for entry in pool.failed],
                         [(entries[1]['sandbox_id'], 'idle')])
        self.assertEqual(self.ledger.tasks.get(row['id']), row)

    def test_unstarted_local_probe_after_capacity_refusal_releases_only_the_reservation(self):
        self.pool['local_kinds'] = ['mathesis', 'firstcontact']
        self.pool['groups'].append(dict(name='notes', kinds=['shortnote'], max_sandboxes=1))
        self.queue('probe', 'shortnote')
        control.CreditGate(self.ledger, self.cfg).observe('prior')
        refused = {'status': 'failed', 'error': 'sandbox limit reached: 10 of 10'}
        with patch.object(self.cma, 'operation', return_value=refused):
            self.tick()
        row = self.ledger.tasks.get('probe')
        self.assertTrue(local_run.executable(row))
        self.assertEqual(self.state('credit_block')['probe_task'], 'probe')
        self.restore()
        self.pool['local_kinds'] = self.local
        self.pool['groups'].pop()
        self.queue('mail', 'reply')
        self.tick()
        self.assertEqual(self.ledger.tasks.get('probe'), row)
        self.assertEqual(self.ledger.tasks.get('mail')['state'], 'running')
        self.assertEqual(self.state('credit_block')['probe_task'], 'mail')

    def test_prompt_only_shortnote_restart_requires_an_explicit_local_route(self):
        other = {'sandbox_pool': {'local_kinds': ['mathesis']}}
        row = self.queue('restart-shortnote', 'shortnote')
        self.assertTrue(local_run.executable(row))
        restarted = dict(row, data=dict(prompt='cached prompt', execution_restart='network-1'))
        self.assertFalse(local_run.executable(restarted))
        self.assertFalse(local_run.selection([restarted], {'shortnote'}))
        with self.assertRaisesRegex(ValueError, 'already'):
            local_run.target([restarted], row['id'])
        self.assertFalse(local_run.executable(restarted, config=other))
        self.assertTrue(local_run.executable(restarted, config=self.cfg))

    def test_prompt_only_reply_restart_is_executable_without_a_local_route(self):
        row = self.queue('restart-reply', 'reply')
        restarted = dict(row, data=dict(prompt='cached prompt', execution_restart='network-1'))
        self.assertTrue(unstarted(restarted))
        self.assertTrue(local_run.executable(restarted, config=None))
        self.assertTrue(local_run.executable(restarted, config=self.cfg))

    def test_prompt_only_restart_is_local_without_changing_unstarted(self):
        row = self.queue('restart', 'shortnote')
        data = dict(prompt='cached prompt', execution_restart='runtime-lost-1',
                    execution_history=[dict(agent_id='agt_old', pool_group='mail', cleanup=dict(deleted=True))],
                    recovery=dict(status='retry-scheduled', next_at=0, attempts=1))
        row = self.ledger.tasks.update(row['id'], row['revision'], 'queued', data)
        routes = {'shortnote': None, 'reply': 'mail'}
        self.assertFalse(unstarted(row))
        self.assertTrue(local_queued(row, routes))
        self.assertTrue(local_run.executable(row, config=self.cfg))
        self.assertEqual(local_run.selection([row], {'shortnote'}, config=self.cfg), [row])
        self.assertEqual(local_run.target([row], row['id'], config=self.cfg), row)
        self.assertIsNone(task_group(row, routes, {row['id']}))
        self.assertFalse(local_queued(row, {'shortnote': 'notes'}))
        self.assertFalse(local_queued(row, {}))
        self.assertFalse(local_run.selection([row], {'research'}, config=self.cfg))
        for config in ({}, {'sandbox_pool': {'local_kinds': ['reply']}}):
            self.assertFalse(local_run.executable(row, config=config))
            self.assertFalse(local_run.selection([row], {'shortnote'}, config=config))
            with self.assertRaisesRegex(ValueError, 'already'):
                local_run.target([row], row['id'], config=config)
        for key in ('agent_id', 'operation_id', 'response_id', 'create_body', 'create_key',
                    'command_key', 'owned_sandbox_id', 'response_text', 'result', 'review'):
            for value in (None, 'synthetic'):
                with self.subTest(key=key, value=value):
                    retained = dict(row, data={**data, key: value})
                    self.assertFalse(local_queued(retained, routes))
                    self.assertFalse(local_run.executable(retained, config=self.cfg))
        for marker in (None, '', False):
            with self.subTest(marker=marker):
                ordinary = dict(row, data=dict(data, execution_restart=marker))
                self.assertFalse(local_queued(ordinary, routes))
                self.assertFalse(local_run.executable(ordinary, config=self.cfg))
        for state in ('running', 'credit-wait', 'held'):
            with self.subTest(state=state):
                active = dict(row, state=state)
                self.assertFalse(local_queued(active, routes))
                self.assertFalse(local_run.executable(active, config=self.cfg))
        self.assertEqual(row['data'], data)

    def test_prompt_only_restart_with_a_stale_workflow_is_held_without_repinning(self):
        tasks = self.ledger.tasks
        row = tasks.add({**request('stale-retry', kind='shortnote'), 'workflow_hash': 'a' * 64})
        data = dict(prompt=None, execution_restart='source-staging-1',
                    execution_history=[dict(executor='local-codex', local_session_id='prior')])
        tasks.update(row['id'], row['revision'], 'queued', data)
        routes = {**dict.fromkeys(self.local), 'reply': 'mail', 'research': 'mail'}
        with patch('managed.sandbox_pool._native_groups', return_value=({'mail': 2}, routes)), \
             patch.object(control.sandbox_lifecycle, 'native', return_value=[0]), \
             patch.object(tasks, 'repin') as repin, redirect_stderr(io.StringIO()):
            self.tick()
        repin.assert_not_called()
        held, = tasks.all()
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['data'], dict(data, reason=WORKFLOW_CHANGED))
        self.assertFalse(self.cma.creates or self.cma.admissions)

    def test_source_staging_retry_stays_local_with_an_idle_ungrouped_sandbox(self):
        self.cfg['kinds']['submission'] = True
        self.pool.update(local_kinds=list(self.cfg['kinds']), groups=[],
                         prioritize_correspondence_notes=False)
        routes = dict.fromkeys(self.pool['local_kinds'])
        row = self.queue('retry', 'shortnote')
        prior = dict(executor='local-codex', local_session_id='synthetic-session',
                     result=dict(schema_version=1, task_id=row['id'], outcome='hold', artifacts=[],
                                 packet=None, report='Source staging unavailable: transport timeout'))
        held = self.ledger.tasks.update(row['id'], row['revision'], 'held', prior)
        self.now += 1800
        self.seed_pool()

        # Supply the two native policy decisions. Exercise the actual coordinator
        # restart, persistence, routing and claim boundary over two ticks.
        with patch('managed.sandbox_pool._native_groups', return_value=({}, routes)), \
             patch.object(control.sandbox_lifecycle, 'native', side_effect=[1, [0]]) as policy, \
             patch('managed.recording.admission') as decisions, redirect_stderr(io.StringIO()) as log:
            self.tick()
            self.restore()
            retry = self.ledger.tasks.get(row['id'])
            self.assertEqual(retry['state'], 'queued')
            self.assertEqual(retry['data'], dict(execution_history=[prior], prompt=None,
                                                 execution_restart='source-staging-1', source_staging_retries=1))
            self.assertTrue(local_queued(retry, routes))
            self.assertFalse(local_run.executable(retry))
            self.assertTrue(local_run.executable(retry, config=self.cfg))
            self.assertFalse(control.lane_demand(retry, self.ledger.tasks, self.cfg, [], set()))
            self.tick()
        self.assertEqual([c.args[0] for c in policy.call_args_list], ['source-staging-retry', 'local-checks'])
        self.assertEqual(policy.call_args_list[0].kwargs['task'], held)
        self.assertIn('local-kinds queued=1 kinds=shortnote', log.getvalue())
        self.assertEqual(self.ledger.tasks.get(row['id']), retry)
        decisions.assert_not_called()
        self.assertFalse(self.cma.creates or self.cma.admissions)

    def test_prompt_only_restart_outside_local_kinds_keeps_the_cma_retry_key(self):
        self.pool.pop('local_kinds')
        self.pool['groups'][0]['kinds'].extend(self.local)
        row = self.queue('restart', 'shortnote')
        data = dict(prompt='cached prompt', execution_restart='runtime-lost-1',
                    execution_history=[dict(agent_id='agt_old', cleanup=dict(deleted=True))],
                    recovery=dict(status='retry-scheduled', next_at=0, attempts=1))
        row = self.ledger.tasks.update(row['id'], row['revision'], 'queued', data)
        self.assertFalse(local_run.executable(row, config=self.cfg))
        inventory = dict(scope='synthetic', entries=[], omitted=0)
        with patch('managed.source_notes.call_native', return_value=inventory), redirect_stderr(io.StringIO()):
            self.tick()
        running = self.ledger.tasks.get(row['id'])
        self.assertEqual(running['state'], 'running')
        self.assertEqual(running['data']['pool_group'], 'mail')
        self.assertEqual(self.cma.admissions[0][1], running['data']['prompt'])
        self.assertTrue(running['data']['create_key'].endswith('-execution-runtime-lost-1'))
        self.assertEqual(len(self.cma.creates), 1)

    def test_restart_with_create_key_prefers_its_previous_group_and_obeys_its_limit(self):
        self.pool['groups'].append(dict(name='notes', kinds=[], max_sandboxes=1))
        self.pool['agents_per_sandbox'] = 1
        notes, mail = self.tagged_entries()
        row = self.queue('restart', 'shortnote')
        data = dict(prompt='cached prompt', execution_restart='runtime-lost-1', create_key='original',
                    execution_history=[dict(pool_group='notes', cleanup=dict(deleted=True))])
        row = self.ledger.tasks.update(row['id'], row['revision'], 'queued', data)
        routes = {**dict.fromkeys(self.local), 'reply': 'mail', 'research': 'mail'}
        with patch('managed.sandbox_pool._native_groups', return_value=({'mail': 2, 'notes': 1}, routes)):
            pool = SandboxPool(self.ledger, self.pool, self.cfg['kinds'])
        pool.health(self.cma)
        self.assertEqual(pool.group(row), 'notes')
        self.assertEqual(pool.slot(row), (True, notes))
        self.occupy(notes, 0, state='running')
        self.assertEqual(pool.slot(row), (False, None))
        self.assertEqual(pool.slot(self.queue('mail', 'reply')), (True, mail))

    def test_local_probe_with_uncertain_intent_keeps_its_handle_and_advances(self):
        row = self.queue('uncertain', 'shortnote')
        intent = dict(create_key='original', create_body={'name': 'outreach-uncertain'},
                      prompt='cached prompt', execution_restart='runtime-lost-1')
        row = self.ledger.tasks.update(row['id'], row['revision'], 'queued', intent)
        block = {'since': 900, 'last_probe_at': 950, 'probe_task': row['id']}
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('credit_block', canonical(block)))
        self.queue('mail', 'reply')
        with redirect_stderr(io.StringIO()) as log:
            self.tick()
        self.assertNotIn('local-kinds', log.getvalue())
        self.assertEqual(self.state('credit_block'), block)
        self.assertEqual(self.ledger.tasks.get(row['id'])['state'], 'running')
        self.assertFalse(local_run.executable(row, config=self.cfg))
        self.assertEqual(self.cma.creates, {'original': intent['create_body']})
        self.assertEqual(self.ledger.tasks.get('mail')['state'], 'queued')
        self.now += control.CREDIT_PROBE_ACCEPT
        self.tick()
        self.assertFalse(self.state('credit_block'))
        self.assertEqual(self.ledger.tasks.get('mail')['state'], 'running')

    def test_retained_create_intent_without_local_kinds_keeps_original_placement(self):
        self.pool.pop('local_kinds')
        self.pool['groups'][0]['kinds'].extend(self.local)
        entries = self.seed_pool()
        entries[0].update(group='mail', agents_placed=0)
        self.ledger.tasks.db.execute('UPDATE pipeline_state SET payload=? WHERE key=?',
                                     (canonical(entries), 'sandbox_pool'))
        row = self.queue('retry', 'shortnote')
        body = {'name': 'outreach-retry', 'workspace_id': 'wks_original'}
        self.ledger.tasks.update(row['id'], row['revision'], 'queued',
                                 dict(create_key='original', create_body=body, workspace_id='wks_original'))
        self.tick()
        running = self.ledger.tasks.get(row['id'])
        self.assertEqual(running['state'], 'running')
        self.assertEqual(self.cma.creates, {'original': body})
        self.assertEqual(running['data']['workspace_id'], 'wks_original')
        self.assertEqual(self.state()[0].get('agents_placed', 0), 0)

    def test_held_restart_releases_probe_without_losing_execution_evidence(self):
        row = self.ledger.tasks.add({**request('stale', kind='shortnote'), 'workflow_hash': 'a'*64})
        self.ledger.tasks.update(row['id'], row['revision'], 'queued', {'create_key': 'original'})
        block = dict(since=900, last_probe_at=950, probe_task=row['id'])
        self.ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                                     ('credit_block', canonical(block)))
        self.tick()
        held = self.ledger.tasks.get(row['id'])
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['data']['reason'], WORKFLOW_CHANGED)
        self.assertEqual(held['data']['create_key'], 'original')
        self.assertEqual(self.state('credit_block'), {**block, 'probe_task': None})
        self.assertFalse(self.cma.creates)
        self.queue('mail', 'reply')
        self.tick()
        self.assertEqual(self.state('credit_block')['probe_task'], 'mail')
        self.assertEqual(self.ledger.tasks.get('mail')['state'], 'running')

    def test_legacy_hold_requeued_in_place_cannot_fall_through_to_admission(self):
        self.pool['local_kinds'] = [*self.local, 'research']
        self.pool['groups'][0]['kinds'] = ['reply']
        row = self.queue('retry', kind_tag='triage')
        self.ledger.tasks.update(row['id'], row['revision'], 'held',
            {'reason': 'Thread resolution failed: TimeoutError: synthetic timeout'})
        with patch('managed.recording.admission') as decisions:
            self.tick()
        decisions.assert_not_called()
        retry = self.ledger.tasks.get(row['id'])
        self.assertEqual(retry['state'], 'queued')
        self.assertTrue(local_run.executable(retry))
        self.assertFalse(self.cma.creates or self.cma.admissions)

    def test_local_repin_is_bounded_and_progresses_without_cma_capacity(self):
        self.cfg['max_active'] = 0
        count = 40
        for index in range(count):
            self.ledger.tasks.add({**request(f'note-{index}', kind='shortnote'), 'workflow_hash': 'a'*64})
        current = control.workflow('shortnote')
        binding = control.request_binding

        def pinned(kind, source, policy=None):
            if source == 'a'*40:
                return {'workflow_hash': 'a'*64}
            return binding(kind, source, policy)

        with patch.object(control, 'request_binding', pinned), patch('managed.recording.admission') as decisions:
            with redirect_stderr(io.StringIO()) as log, patch.object(
                    control, 'workflow', wraps=control.workflow) as workflow:
                self.tick()
            self.assertEqual([c.args for c in workflow.call_args_list if len(c.args) == 1], [('shortnote',)])
            self.assertIn('local-kinds queued=8 kinds=shortnote', log.getvalue())
            self.assertIn('local-kinds waiting-repin=32 kinds=shortnote', log.getvalue())
            self.assertEqual(self.ledger.tasks.get(f'note-{count-1}')['state'], 'queued')
            self.assertEqual(len(self.ledger.tasks.all()), count + control.WORKFLOW_REPIN_LIMIT)
            for _ in range(control.WORKFLOW_REPIN_LIMIT, count, control.WORKFLOW_REPIN_LIMIT):
                self.tick()
            decisions.assert_not_called()
        for index in range(count):
            old = self.ledger.tasks.get(f'note-{index}')
            self.assertEqual(old['data']['reason'], WORKFLOW_CHANGED)
            successor = self.ledger.tasks.get(old['data']['successor'])
            self.assertEqual(successor['queue_order'], old['queue_order'])
            self.assertEqual(successor['request']['workflow_hash'], current)
            self.assertTrue(local_run.executable(successor))
            local_run.gates(successor, self.ledger.tasks)
        self.assertFalse(self.cma.calls or self.cma.creates or self.cma.admissions)

    def test_full_local_repin_batch_leaves_held_repair_budget_intact(self):
        for index in range(control.WORKFLOW_REPIN_LIMIT):
            self.queue(f'note-{index}', 'shortnote')
        held = self.queue('held', 'research')
        self.ledger.tasks.update(held['id'], held['revision'], 'held', {'reason': 'stale'})
        binding = control.request_binding

        def pinned(kind, source, policy=None):
            if source == 'a'*40:
                return {'workflow_hash': 'a'*64}
            return binding(kind, source, policy)

        with patch.object(control, 'request_binding', pinned):
            self.tick()
        originals = [self.ledger.tasks.get(f'note-{i}') for i in range(control.WORKFLOW_REPIN_LIMIT)]
        for row in [*originals, self.ledger.tasks.get('held')]:
            self.assertEqual(row['state'], 'superseded')
            self.assertEqual(row['data']['reason'], WORKFLOW_PIN_MISMATCH)

    def test_local_unavailable_or_changed_binding_is_reported_separately(self):
        ready = self.queue('ready', 'shortnote')
        waiting = [self.queue('unavailable', 'mathesis'), self.queue('changed', 'firstcontact')]
        binding = control.request_binding

        def pinned(kind, source, policy=None):
            if kind == 'mathesis' and source == 'b'*40:
                raise FileNotFoundError
            if kind in {'mathesis', 'firstcontact'}:
                return {'workflow_hash': 'a'*64}
            return binding(kind, source, policy)

        with patch.object(control, 'request_binding', pinned), redirect_stderr(io.StringIO()) as log:
            self.tick()
        self.assertEqual(self.ledger.tasks.all(), [ready, *waiting])
        self.assertIn('local-kinds queued=1 kinds=shortnote', log.getvalue())
        self.assertIn('local-kinds waiting-repin=2 kinds=firstcontact,mathesis', log.getvalue())

    def test_local_pin_mismatch_and_unavailable_source_rebind_without_fetch(self):
        for name, source in [('mismatch', 'a'), ('unavailable', 'c')]:
            self.ledger.tasks.add({**request(name, kind='shortnote'), 'source_revision': source*40})
        binding = control.request_binding

        def pinned(kind, source, policy=None):
            if source == 'a'*40:
                return {'workflow_hash': 'a'*64}
            if source == 'c'*40:
                raise FileNotFoundError
            return binding(kind, source, policy)

        with patch.object(control, 'request_binding', pinned), \
                patch.object(self.remote, 'fetch_workflow_revision', create=True) as fetch:
            self.tick()
            fetch.assert_not_called()
        for name in ('mismatch', 'unavailable'):
            old = self.ledger.tasks.get(name)
            self.assertEqual(old['data']['reason'], WORKFLOW_PIN_MISMATCH)
            successor = self.ledger.tasks.get(old['data']['successor'])
            self.assertEqual(successor['request']['source_revision'], 'b'*40)
            self.assertTrue(local_run.executable(successor))
        self.assertFalse(self.cma.creates)

    def test_local_checks_hold_blocked_contacts_before_mailbox_and_claim(self):
        self.contact_tables()
        self.queue('paper', 'firstcontact', excluded_recipients=[
            dict(contact_id='author', reason='active thread; continue as a reply')])
        self.queue('missing', 'firstcontact')
        with patch('managed.recording.admission') as decisions, redirect_stderr(io.StringIO()) as log:
            self.tick()
        decisions.assert_not_called()
        self.assertNotIn('local-kinds', log.getvalue())
        paper = self.ledger.tasks.get('paper')
        self.assertEqual(paper['state'], 'held')
        self.assertEqual(paper['data']['reason'], PAPER_CONTACT_REASON)
        self.assertEqual(paper['data']['excluded_contact_ids'], ['author'])
        missing = self.ledger.tasks.get('missing')
        self.assertEqual(missing['state'], 'held')
        self.assertIn('recipient_emails', missing['data']['reason'])
        self.assertFalse(self.cma.calls or self.cma.creates)

    def test_covered_local_answer_is_superseded_before_repin(self):
        self.pool.update(local_kinds=list(self.cfg['kinds']), groups=[],
                         prioritize_correspondence_notes=False)
        answers = [{'answers': {'question': 'proceed'}}]
        self.queue('old', 'reply', user_answers=answers, latest_inbound_message_id='inbound@example.invalid')
        self.queue('new', 'reply', user_answers=answers, latest_inbound_message_id='<inbound@example.invalid>')
        with redirect_stderr(io.StringIO()) as log:
            self.tick()
        old = self.ledger.tasks.get('old')
        self.assertEqual(old['state'], 'superseded')
        self.assertEqual(old['data']['superseded_by'], 'new')
        self.assertTrue(local_run.executable(self.ledger.tasks.get('new')))
        self.assertIn('local-kinds queued=1 kinds=reply', log.getvalue())
        self.assertFalse(self.cma.calls or self.cma.creates)

    def test_removed_group_finishes_provisioning_collection_and_cleanup(self):
        self.cma.create_status = 'queued'
        self.queue('existing')
        self.tick()
        existing = self.ledger.tasks.get('existing')
        self.assertEqual(existing['state'], 'provisioning')
        self.assertEqual(existing['data']['pool_group'], 'mail')
        self.restore()
        self.pool.update(local_kinds=[*self.local, 'research'],
                         groups=[{'name': 'replies', 'kinds': ['reply'], 'max_sandboxes': 1}])
        queued = self.queue('new', kind_tag='triage')
        self.cma.operations[existing['data']['operation_id']]['status'] = 'succeeded'
        self.tick()
        running = self.ledger.tasks.get('existing')
        self.assertEqual(running['state'], 'running')
        self.assertEqual(running['data']['pool_group'], 'mail')
        self.assertEqual(self.state()[0]['group'], 'mail')
        self.assertFalse(self.cma.retire_calls)
        self.assertFalse(any(method == 'DELETE' for _, method, _ in self.cma.calls))
        result = dict(schema_version=1, task_id='existing', outcome='completed',
                      report='Checked synthetic result.', artifacts=[], packet=None)
        self.cma.response = lambda _: {'status': 'completed', 'output': [
            {'type': 'message', 'content': [{'type': 'output_text', 'text': canonical(result)}]}]}
        self.tick()
        done = self.ledger.tasks.get('existing')
        self.assertEqual(done['state'], 'awaiting-review')
        self.assertEqual(done['data']['result'], result)
        self.assertTrue(done['data']['cleanup']['deleted'])
        self.assertEqual(self.cma.retire_calls[0][0], running['data']['agent_id'])
        self.assertEqual(self.state('sandbox_pool_cleanup')[0]['rotated'], 'group-removed')
        self.assertEqual(len(self.cma.creates), 1)
        self.assertEqual(self.ledger.tasks.get('new'), queued)
