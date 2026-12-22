"""Shared public first-contact vectors and coordinator boundaries."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from managed import control, local_run
from managed.queue import GateError

HERE = Path(__file__).parent
BODY = (HERE / 'fixtures/firstcontact.txt').read_text()
VECTORS = json.loads((HERE.parents[1] / 'rust/parity/firstcontact_body.json').read_text())


class FirstContactBodyTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / 'tables').mkdir()
        (root / 'tables/contacts.json').write_text(json.dumps({'contacts': VECTORS['contacts']}))
        (root / 'tables/refusals.json').write_text('{"refusals":[]}')
        self.enterContext(patch.object(control, 'ROOT', root))
        self.packet = json.loads((HERE / 'fixtures/letter.json').read_text())
        self.packet.update(to=['alden@example.invalid'], cc=['briar@example.invalid'],
                           body=BODY.replace('Professor Example', 'Professor Rowan and Dr. Vale'))
        inputs = {'to': self.packet['to'], 'cc': self.packet['cc'],
                  'recipient_emails': self.packet['to'] + self.packet['cc']}
        self.row = {'kind': 'firstcontact', 'id': 'invented', 'data': {},
                    'request': {'kind': 'firstcontact', 'inputs': inputs,
                                'workflow_hash': control.workflow('firstcontact')}}
        self.result = {'schema_version': 1, 'task_id': 'invented', 'outcome': 'completed',
                       'report': 'Checked synthetic packet.', 'artifacts': [], 'packet': self.packet}

    def test_shared_body_vectors(self):
        self.assertEqual(VECTORS['required_phrase'], control.FIRSTCONTACT_OPENING_PHRASE)
        for case in VECTORS['cases']:
            with self.subTest(case=case['case']):
                body = case['greeting'] + '\n' + BODY.split('\n', 1)[1]
                if 'later' in case:
                    body = body.replace('The calculation gives 5.', case['later'])
                if 'phrase' in case:
                    body = body.replace('connects knowledge', case['phrase'])
                packet = dict(self.packet, body=body, to=case['to'], cc=case['cc'])
                if case['error'] is None:
                    control.firstcontact_review_body_gate(body, packet)
                else:
                    with self.assertRaises(GateError) as caught:
                        control.firstcontact_review_body_gate(body, packet)
                    self.assertEqual(str(caught.exception), case['error'])

    def test_private_prompt_includes_only_effective_recipients(self):
        for prompt in (control.task_prompt(self.row), local_run.prompt(self.row, {}, None)):
            context = json.loads(prompt.split('PRIVATE DATA LOCATIONS AND IDENTITY:\n')[1].splitlines()[0])
            registry = context['registry_salutations']
            self.assertEqual(set(registry), set(self.row['request']['inputs']['recipient_emails']))
            for contact in VECTORS['contacts'][:2]:
                self.assertEqual(registry[contact['email']], {k: contact[k] for k in ('name', 'salutation')})

    def test_legacy_registry_titles_are_canonical_in_the_private_prompt(self):
        addresses = [name + '@example.invalid' for name in ('dov', 'fin', 'wint', 'orin')]
        self.row['request']['inputs'].update(to=addresses, cc=[], recipient_emails=addresses)
        prompt = control.task_prompt(self.row)
        context = json.loads(prompt.split('PRIVATE DATA LOCATIONS AND IDENTITY:\n')[1].splitlines()[0])
        projected = [context['registry_salutations'][address]['salutation'] for address in addresses]
        self.assertEqual([(p['title'], p['verified']) for p in projected],
                         [('Dr.', True), (None, True), ('Professor', True), (None, False)])

    def test_prompt_keeps_both_addresses_for_one_greeting(self):
        addresses = ['alden@example.invalid', 'alias@example.invalid']
        self.row['request']['inputs'].update(to=addresses[:1], cc=addresses[1:], recipient_emails=addresses)
        self.packet.update(cc=addresses[1:], body=self.packet['body'].replace(' and Dr. Vale', ''))
        for prompt in (control.task_prompt(self.row), local_run.prompt(self.row, {}, None)):
            context = json.loads(prompt.split('PRIVATE DATA LOCATIONS AND IDENTITY:\n')[1].splitlines()[0])
            registry = context['registry_salutations']
            self.assertEqual(set(registry), set(addresses))
            self.assertEqual(registry[addresses[0]], registry[addresses[1]])
        control.validate_result(self.result, self.row)

    def test_current_overlay_enforces_configured_terms_without_an_extra_field(self):
        overlay = control.ROOT / 'policy/managed/firstcontact/workflow.json'
        overlay.parent.mkdir(parents=True)
        overlay.write_text(control.workflow_text('firstcontact/workflow.json'))
        self.row['request']['workflow_hash'] = control.workflow('firstcontact')
        settings = control.settings
        identity = dict(settings('identity'), firstcontact_opening_terms=[
            'example fellow', control.FIRSTCONTACT_OPENING_PHRASE])
        with patch.object(control, 'settings', side_effect=lambda key:
                          identity if key == 'identity' else settings(key)):
            with self.assertRaisesRegex(GateError, 'opening is missing required content'):
                control.validate_result(self.result, self.row)
            self.packet['body'] = self.packet['body'].replace('Avery Reed', 'Avery Reed, Example Fellow,')
            control.validate_result(self.result, self.row)
            self.packet['body'] = self.packet['body'].replace('connects knowledge', 'connects papers')
            with self.assertRaisesRegex(GateError, "opening must keep 'connects knowledge'"):
                control.validate_result(self.result, self.row)

    def test_local_preserve_and_polish_use_previous_collection_rules(self):
        self.row['request']['workflow_hash'] = 'b' * 64
        previous = self.packet['body'].replace('connects knowledge', 'connects papers').replace(
            'Example Research Group', 'Example Library')
        self.packet['body'] = previous
        # Locally run tasks need not have a saved admission prompt.
        self.assertEqual(local_run.preserve(self.result, self.row, None, control.ROOT), self.result)
        identity = dict(firstcontact_opening_terms=['example library'],
                        firstcontact_signature=previous.rstrip().split('\n\n')[-1])
        self.row['data']['prompt'] = 'PRIVATE DATA LOCATIONS AND IDENTITY:\n' + json.dumps({'identity': identity})
        self.assertEqual(local_run.preserve(self.result, self.row, None, control.ROOT), self.result)
        for old, new, error in [('Dr. Vale', 'Prof. Vale', 'greeting title differs'),
                                ('connects papers', 'links papers', 'opening is missing'),
                                ('Example Library', 'Other Library', 'opening is missing'),
                                ('Example University; Example Library', 'Example Library', 'closing must use')]:
            with self.subTest(change=old):
                changed = previous.replace(old, new)
                self.packet['body'] = changed
                with self.assertRaisesRegex(GateError, error):
                    local_run.preserve(self.result, self.row, None, control.ROOT)
                self.packet['body'] = previous
                self.assertIn(error, local_run.closing_guard('firstcontact', previous, changed,
                                                            self.packet, self.row))

    def test_previous_compose_checks_exact_closing_when_pin_is_available(self):
        self.row['request'].update(workflow_hash='b' * 64, source_revision='a' * 40, policy_revision='c' * 40)
        self.row['data']['prompt'] = control.task_prompt(self.row)
        previous = control.workflow_text('firstcontact/workflow.json').replace('More broadly,', 'In this project,')
        current = self.packet['body']
        body = current.replace('connects knowledge', 'connects papers')
        self.packet['body'] = body.replace('More broadly,', 'In this project,')
        (control.ROOT / '.git').mkdir()
        with patch.object(control.recording, 'run') as read:
            read.return_value.returncode = 0
            read.return_value.stdout = previous.encode()
            local_run.preserve(self.result, self.row, None, control.ROOT)
            read.assert_called_once_with(['git', '--no-lazy-fetch', 'cat-file', 'blob',
                                          'c' * 40 + ':policy/managed/firstcontact/workflow.json'],
                                         cwd=control.ROOT, capture_output=True)
            self.packet['body'] = body
            with self.assertRaisesRegex(GateError, 'closing must use'):
                control.validate_result(self.result, self.row)
            # The current opening and closing together pass despite the older pin.
            self.packet['body'] = current
            local_run.preserve(self.result, self.row, None, control.ROOT)

    def test_collection_local_preservation_and_polish(self):
        control.validate_result(self.result, self.row)
        original = self.packet['body']
        for change, reason in [
                (original.replace('connects knowledge', 'connects results') + '\n\nconnects knowledge',
                 "First-contact opening must keep 'connects knowledge'"),
                (original.replace('Dr. Vale', 'Briar Vale'),
                 'First-contact greeting title differs from the registry for Vale')]:
            with self.subTest(reason=reason):
                self.packet['body'] = change
                with self.assertRaises(GateError) as caught:
                    local_run.preserve(self.result, self.row, None, control.ROOT)
                self.assertEqual(str(caught.exception), reason)
                self.packet['body'] = original
                with tempfile.TemporaryDirectory() as directory:
                    output = Path(directory) / 'polish'
                    output.mkdir()
                    (output / 'body.txt').write_text(change)
                    kept = local_run.polish(self.result, directory, {}, 'firstcontact')
                    self.assertEqual(kept['packet']['body'], original)
                    self.assertIn(reason, (output / 'skipped.txt').read_text())
