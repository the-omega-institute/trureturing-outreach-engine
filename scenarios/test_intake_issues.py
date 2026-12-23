"""Recording boundaries and local replay for the new offline stages."""
import contextlib
import copy
import hashlib
from http.client import IncompleteRead, RemoteDisconnected
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT),str(ROOT/'scenarios'),str(ROOT/'rust')]
import runner
from managed import recording
from managed.tasks import Tasks
from replay_mathesis import replay


class IntakeIssuesReplayTests(unittest.TestCase):
    def test_starvation_scenarios_match_native_intake(self):
        from extract_intake_issues import extract_modules
        with tempfile.TemporaryDirectory() as folder, patch('managed.location.example_config', return_value={}):
            mapping = {}
            count = extract_modules(['test_mailbox_starvation'], Path(folder), mapping)
            self.assertTrue(mapping and all(mapping.values()))
            for probe in ('p1', 'p2b', 'p3', 'p4', 'p6', 'p7', 'p8',
                          'q1_401', 'q1_403', 'q1_json', 'q2f', 'q6', 'q8'):
                self.assertTrue(any(f'.test_{probe}_' in name for name in mapping), probe)
            recordings = {}
            for probe, ticks in {'s1': 7, 's2': 4, 's6': 4, 'c1': 91, 'c2': 91,
                                 'g': 5, 'b3': 5, 'c3': 6, 'd': 8, 'e': 10, 'a2': 7,
                                 'j1': 5, 'j2': 9, 'j4': 5, 'h3': 5, 'h3b': 5,
                                 'h1': 8, 'h2': 3, 'g6': 91, 'k1': 10, 'k1c': 10,
                                 'k2': 91, 'k2c': 91, 'k3': 91, 'k3b': 91, 'k4': 15,
                                 'quiet_401': 7, 'k1n': 10, 'l1': 4, 'l3': 3,
                                 'quiet_isolation': 7, 'legacy_quiet': 1, 'failed_quiet': 3,
                                 'alternating_visitor': 10, 'alternating_bounce': 10,
                                 'n1': 12, 'n2': 40, 'n11': 26, 'n4': 36, 'n5b': 60, 'nprobe': 1,
                                 'nbounce': 2, 'q9': 26, 'older_backoff': 1,
                                 'incomplete_notice': 4}.items():
                recorded = [ids for name, ids in mapping.items() if f'.test_{probe}_' in name]
                self.assertEqual([len(ids) for ids in recorded], [ticks], probe)
                recordings[probe] = recorded[0]
            cases = [json.loads(path.read_text()) for path in sorted(Path(folder).glob('*.json'))]
            self.assertEqual(len(cases), count)
            # Legacy recordings predate the Python exception ancestry field.
            template = next(case for case in cases if case['source_test'].endswith('.test_http_exception_on_retained'))
            for error in (IncompleteRead(b'', 1), RemoteDisconnected('Connection closed')):
                case = copy.deepcopy(template)
                case['id'] += '-legacy-' + type(error).__name__
                entry = next(entry for entry in case['script'] if 'error' in entry)
                case['error'] = runner.error_value(error)
                entry['error'] = dict(case['error'])
                if isinstance(error, IncompleteRead):
                    entry['error'].update(partial='', expected=1)
                cases.append(case)
            for case in cases:
                runner.execute(case)
            self.assert_native_replay(cases)
            # Each mutation must be caught on its own, including fields that
            # appear only in the checkpoint and do not change the return value.
            by_id = {case['id']: case for case in cases}
            for probe, tick, bucket, key, field, expected, wrong in [
                ('s1', 2, 'unmapped', 'x', 'read_denial_continued', True, False),
                ('s1', 3, 'unmapped', 'x', 'read_failure_cooldown', 21600, 900),
                ('g', 1, 'bounces', 'b2', 'recipient', 'lost@example.org', None),
                ('g', 1, 'bounces', 'b1', 'read_failure_cooldown', 900, 21600),
                ('b3', 4, 'unmapped', 'x', 'read_failure_cooldown', 900, 21600),
                ('c3', 4, 'unmapped', 'x', 'read_failure_status', 401, 403),
                ('d', 2, 'unmapped', 'h0', 'auth_deferred', True, False),
                ('e', 2, 'unmapped', 'g', 'checked_at', 1792498560, 1792472400),
                ('a2', 5, 'unmapped', 'u', 'read_error_reported_at', 1792522560, 1792521600),
                ('h3', 4, 'unmapped', 'x2', 'read_failure_cooldown', 900, 21600),
                ('h3b', 4, 'unmapped', 'x1', 'read_failure_cooldown', 900, 21600),
                ('h1', 5, 'bounces', 'b2', 'read_error_reported_at', 1792501440, 1792500480),
                ('h2', 1, 'bounces', 'b0', 'read_failure_status', 403, 401),
                ('g6', 2, 'bounces', 'b1', 'read_failure_cooldown', 21600, 900),
                ('k1', 3, 'unmapped', 'g0', 'checked_at', 1792499520, 1792472400),
                ('k1', 3, 'unmapped', 'o', 'checked_at', 1792499520, 1792472400),
                ('k1c', 4, 'unmapped', 'r', 'read_failure_cooldown', 21600, 900),
                ('k2', 4, 'unmapped', 'x', 'read_failure_cooldown', 21600, 900),
                ('k2c', 4, 'unmapped', 'x', 'read_failure_cooldown', 21600, 900),
                ('k3', 4, 'bounces', 'b1', 'read_error_reported_at', 1792498534, 1792500576),
                ('k3', 3, 'bounces', 'b2', 'read_quiet_retry', True, False),
                ('k3', 5, 'bounces', 'b2', 'read_failure_cooldown', 21600, 900),
                ('k3b', 2, 'bounces', 'b1', 'read_failure_cooldown', 21600, 900),
                ('k4', 6, 'unmapped', 'x', 'read_failure_cooldown', 21600, 900),
                ('quiet_401', 3, 'unmapped', 'r', 'read_mailbox_alarm_status', 401, 403),
                ('l1', 3, 'unmapped', 'r', 'read_failure_cooldown', 900, 21600),
                ('l3', 2, 'unmapped', 'x', 'read_failure_cooldown', 900, 21600),
                ('k1n', 3, 'unmapped', 'r', 'read_isolation_confirmed', True, False),
                ('failed_quiet', 3, 'unmapped', 'r', 'read_failure_cooldown', 900, 21600),
                ('quiet_isolation', 6, 'unmapped', 'x', 'read_isolation_confirmed', True, False),
                ('alternating_visitor', 8, 'unmapped', 'v', 'read_transition_reported_at', 1792498560, 1792504320),
                ('alternating_visitor', 10, 'unmapped', 'v', 'read_transition_reported_at', 1792584960, 1792498560),
                ('alternating_bounce', 10, 'bounces', 'b1', 'read_transition_reported_at', 1792498560, 1792506240),
                ('alternating_bounce', 10, 'bounces', 'b2', 'read_transition_reported_at', 1792500480, 1792506240),
                ('n1', 9, 'unmapped', 'r1', 'read_failure_cooldown', 1800, 900),
                ('n2', 8, 'unmapped', 'r2', 'read_isolation_confirmed', True, False),
                ('n11', 25, 'unmapped', 'x', 'read_isolation_confirmed', True, False),
                ('n4', 36, 'unmapped', 'p0', 'read_failure_cooldown', 3600, 900),
                ('n5b', 60, 'unmapped', 'r', 'read_failure_cooldown', 14400, 21600),
                ('n5b', 8, 'bounces', 'b1', 'read_failure_cooldown', 21600, 900),
                ('nbounce', 2, 'bounces', 'old', 'recipient', 'lost@example.org', None),
                ('incomplete_notice', 4, 'bounces', 'receipt', 'subject', 'Retained subject', None),
                ('q9', 26, 'unmapped', 'v', 'intake_reason',
                 'unregistered sender, no link to our Sent', 'thread read failed; retained'),
            ]:
                with self.subTest(probe=probe, field=field):
                    altered = copy.deepcopy(by_id[recordings[probe][tick - 1]])
                    rows = altered['expected_final_rows']['pipeline_state']['rows']
                    mailbox = next(row['payload'] for row in rows if row['key'] == 'mailbox')
                    item = next(row for row in mailbox[bucket] if row['id'] == key)
                    self.assertEqual(item[field], expected)
                    item[field] = wrong
                    self.assert_native_replay([altered], different=1)
            # Removing a recovery read must fail replay even when the other rows agree.
            for probe, tick, key in [('l1', 4, 'r'), ('l3', 3, 'x'), ('legacy_quiet', 1, 'r'),
                                     ('n1', 6, 'h'), ('n2', 8, 'v'), ('n11', 26, 'x'), ('nprobe', 1, 'x')]:
                with self.subTest(probe=probe):
                    altered = copy.deepcopy(by_id[recordings[probe][tick - 1]])
                    script = altered['script']
                    skipped, = [c for c in script if c['method'] == 'research_thread' and c['args'] == [key]]
                    script.remove(skipped)
                    self.assert_native_replay([altered], different=1)
            # Replay the old first recovery tick. With the registered retry
            # behind all other work the deadline cut it out of all three scripts.
            for probe, expected, old in [
                ('j1', ['r', 'g0', 'g1'], ['g0', 'g1', 'g2']),
                ('j2', ['n1', 'r', 'v1x0', 'v1x1'], ['n1', 'v1x0', 'v1x1', 'v1x2']),
                ('j4', ['r', 'o0', 'o1'], ['o0', 'o1', 'o2']),
            ]:
                with self.subTest(probe=probe):
                    altered = copy.deepcopy(by_id[recordings[probe][1]])
                    reads = [call for call in altered['script'] if call['method'] == 'research_thread']
                    self.assertEqual([call['args'][0] for call in reads], expected)
                    for call, key in zip(reads, old, strict=True):
                        call['args'] = [key]
                    self.assert_native_replay([altered], different=1)

    def assert_native_replay(self, cases, *, different=0):
        replayed = subprocess.run(
            [str(ROOT / 'rust/target/debug/examples/scenarios'), '--jsonl'],
            input=''.join(json.dumps(case) + '\n' for case in cases),
            text=True, capture_output=True)
        self.assertEqual(replayed.returncode, int(different > 0), replayed.stderr)
        self.assertEqual(json.loads(replayed.stdout),
                         {'equal': len(cases) - different, 'different': different, 'skipped': 0})

    def roundtrip(self,case,expected):
        binary=ROOT/'rust/target/debug/examples/scenarios'
        self.assertTrue(binary.is_file())
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);records=root/'records';records.mkdir();snapshot=root/'snapshot.sqlite3'
            tasks=Tasks(snapshot);runner.load(tasks,case['initial_rows']);tasks.close()
            before=hashlib.sha256(snapshot.read_bytes()).hexdigest()
            with patch.dict(os.environ,{'OUTREACH_RECORD_DIR':str(records)}):
                recording.pointer('start',{'schema_version':1,'snapshot':{'sha256':before}})
                runner.execute(case)
            with contextlib.redirect_stdout(io.StringIO()) as out,contextlib.redirect_stderr(io.StringIO()) as err:
                actual=replay(records,snapshot,binary,None)
            self.assertEqual(actual,expected)
            self.assertEqual(out.getvalue()+err.getvalue(),'')
            self.assertEqual(hashlib.sha256(snapshot.read_bytes()).hexdigest(),before)
            return ''.join(p.read_text() for p in records.glob('calls-*.jsonl'))

    def test_new_stages_replay_without_key_and_keep_snapshot_immutable(self):
        patterns=[
            'intake-test_mailbox_triage-TriageTests-test_departmental_reply_links_to_a_sent_copy-*.json',
            'inbound-test_thread_staging-StagingTests-test_split_conversations_choose_incoming_and_keep_read_only_sent_context-*.json',
            'formalization-test_formalization_requests-FilingTests-test_lost_post_is_reconciled_after_restoring_snapshot-*.json',
            'prior-work-test_prior_work_issues-FilingTests-test_lost_post_recovers_by_result_even_after_sources_change-*.json',
            'prior-work-test_prior_work_issues-FilingTests-test_legacy_reads_exact_evidence_and_caches_projection-*.json',
        ]
        for pattern in patterns:
            cases=[json.loads(p.read_text()) for p in sorted((ROOT/'scenarios/cases').glob(pattern))]
            case=next(c for c in cases if c.get('operation') in {'advance','resolve'} and c['script'] and not c.get('error'))
            with self.subTest(stage=case['stage']):
                # Existing hydration fixtures contain mail bodies. This stage
                # intentionally emits only the content-free unavailable frame.
                body=case['stage']=='inbound' and recording.mail_bodies(case)
                text=self.roundtrip(case,{'equal':int(not body),'different':0,'skipped':int(body)})
                if body:
                    self.assertNotIn('Exact mathematical request',text)
                    def metadata(value):
                        if isinstance(value,dict):
                            if 'from' in value or 'internetMessageId' in value:value.pop('body',None)
                            for part in value.values():metadata(part)
                        elif isinstance(value,list):
                            for part in value:metadata(part)
                    metadata(case)
                    self.roundtrip(case,{'equal':1,'different':0,'skipped':0})

    def test_issue_subclass_errors_replay_with_recorded_ancestry(self):
        for stage in ('formalization','prior-work'):
            for kind in ('URLError','JSONDecodeError','ConnectionResetError','SyntheticValueError'):
                case=json.loads((ROOT/'scenarios/cases'/f'{stage}-review-round2-post-{kind}.json').read_text())
                with self.subTest(stage=stage,kind=kind):
                    text=self.roundtrip(case,{'equal':1,'different':0,'skipped':0})
                    self.assertIn('bases',text)

    def test_evidence_subclass_errors_replay_with_recorded_ancestry(self):
        paths=sorted((ROOT/'scenarios/cases').glob('prior-work-review-round3-*.json'))
        self.assertEqual(len(paths),4)
        for path in paths:
            with self.subTest(case=path.stem):
                text=self.roundtrip(json.loads(path.read_text()),{'equal':1,'different':0,'skipped':0})
                self.assertIn('bases',text)

    def test_round4_legacy_errors_record_ancestry_and_replay(self):
        paths=sorted((ROOT/'scenarios/cases').glob('*-review-round4-*.json'))
        self.assertEqual(len(paths),4)
        paths.append(ROOT/'scenarios/cases/intake-review-round3-match-sent-base-only.json')
        for path in paths:
            with self.subTest(case=path.stem):
                text=self.roundtrip(json.loads(path.read_text()),{'equal':1,'different':0,'skipped':0})
                frames=[json.loads(line)['case'] for line in text.splitlines() if 'case' in json.loads(line)]
                self.assertEqual(len(frames),1)
                errors=[e['error'] for e in frames[0]['script'] if 'error' in e]
                self.assertTrue(errors)
                for error in errors:
                    self.assertIn('BaseException',error['bases'])
                    self.assertEqual('Exception' in error['bases'],error['type']!='SyntheticBaseOnly')
                if frames[0].get('error'):
                    self.assertEqual(frames[0]['error']['bases'],['BaseException'])

    def test_new_intake_frames_omit_mail_bodies(self):
        case=json.loads(next((ROOT/'scenarios/cases').glob('intake-test_mailbox_triage-TriageTests-test_hello_stranger_stays_in_attention-*.json')).read_text())
        marker='SYNTHETIC MAIL CONTENT THAT MUST NOT BE RECORDED'
        for entry in case['script']:
            if entry['adapter']=='mailbox' and entry['method'] in {'messages','research_thread'}:
                for message in entry['result']:message['body']={'contentType':'text','content':marker}
        # Intake retains only metadata for this unmapped message.
        text=self.roundtrip(case,{'equal':0,'different':0,'skipped':1})
        self.assertNotIn(marker,text)
        self.assertIn('intake_stage_unavailable',text)

    def test_graph_content_fields_emit_only_unavailable_frames(self):
        import copy
        original=json.loads(next((ROOT/'scenarios/cases').glob('intake-test_mailbox_triage-TriageTests-test_hello_stranger_stays_in_attention-*.json')).read_text())
        marker='SYNTHETIC GRAPH CONTENT MUST NOT BE RECORDED'
        for field in ('body','uniqueBody','bodyPreview','contentBytes','content_b64'):
            for nested in (False, True):
                with self.subTest(field=field,nested=nested):
                    case=copy.deepcopy(original)
                    for entry in case['script']:
                        if entry['adapter']=='mailbox' and entry['method'] in {'messages','research_thread'}:
                            for message in entry['result']:
                                value={field:({'contentType':'text','content':marker} if field in {'body','uniqueBody'} else marker)}
                                if nested:message['attachments']=[value]
                                else:message.update(value)
                    text=self.roundtrip(case,{'equal':0,'different':0,'skipped':1})
                    self.assertNotIn(marker,text)
                    self.assertIn('intake_stage_unavailable',text)
        self.assertTrue(recording.mail_bodies({'contentType':'text','content':marker}))

    def test_standalone_attachment_content_is_unavailable_in_both_read_stages(self):
        marker='SYNTHETIC BASE64 ATTACHMENT'
        for stage in ('intake','inbound'):
            frame={'stage':stage,'script':[]}
            token=recording._STAGE.set(frame)
            try:
                self.assertIs(recording._capture('mailbox','attachment_content',lambda:marker,(),{}),marker)
            finally:recording._STAGE.reset(token)
            with self.subTest(stage=stage):
                self.assertTrue(frame.get('incomplete'))
                self.assertNotIn(marker,json.dumps(frame))

    def test_recording_disabled_preserves_handles_and_performs_no_capture(self):
        from managed import formalization_requests,thread_staging,mailbox
        ledger=object();config=object();box=object();row=object();root=object()
        for decorator,args in [(recording.issue_stage,(ledger,config,box)),(recording.inbound_stage,(row,box,ledger,root)),(recording.stage_frame('intake'),(ledger,config,root,box))]:
            seen=[]
            @decorator
            def stage(*a):seen.append(a);return box
            with patch.dict(os.environ,{},clear=True),patch.object(recording,'capture_tables',create=True,side_effect=AssertionError('capture forbidden')),patch.object(recording,'emit',side_effect=AssertionError('emit forbidden')):
                self.assertIs(stage(*args),box)
            self.assertEqual(seen,[args])
        self.assertTrue(callable(formalization_requests.advance) and callable(thread_staging.resolve) and callable(mailbox.intake))

    def test_capture_failure_does_not_prevent_or_repeat_immutable_upload(self):
        from types import SimpleNamespace
        calls=[]
        target=SimpleNamespace(upload_task_batch=lambda *args:calls.append(args) or 'synthetic-receipt')
        frame={'stage':'intake','script':[],'options':{}}
        token=recording._STAGE.set(frame)
        try:
            with patch.dict(os.environ,{'OUTREACH_RECORD_DIR':'synthetic-unused'}),patch('managed.scenario_contract.encode',side_effect=RuntimeError('Synthetic capture failure')),contextlib.redirect_stderr(io.StringIO()):
                result=recording.adapter('releases',target).upload_task_batch({Path('synthetic.bin'):{}},'synthetic-tag',{})
        finally:recording._STAGE.reset(token)
        self.assertEqual(result,'synthetic-receipt')
        self.assertEqual(len(calls),1)
        self.assertTrue(frame['incomplete'])

    def test_json_string_pipeline_payload_roundtrips(self):
        with tempfile.TemporaryDirectory() as directory:
            tasks=Tasks(Path(directory)/'state.sqlite3')
            try:
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',('prior-work-backfill:synthetic',json.dumps('a'*64)))
                before=runner.dump(tasks);runner.load(tasks,before)
                self.assertEqual(runner.dump(tasks),before)
            finally:tasks.close()

if __name__=='__main__':unittest.main()
