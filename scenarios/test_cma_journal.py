"""Compare the native publication against the legacy adapter's byte contract."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from managed.cma_journal import native
from managed.control import admission_command
from managed.queue import canonical, digest


class CmaJournalParity(unittest.TestCase):
    def test_exact_sql_text_and_pointer(self):
        fixture = json.loads(Path(__file__).with_name('cma-journal.json').read_text())
        pointer = fixture.pop('pointer')
        expected = {**fixture['delta'], 'schema':'outreach.cma-journal.v1', 'intent':fixture['intent'],
                    'generation':7, 'base':pointer['snapshot']['sha256'], 'parent':digest([])}
        receipt = native('prepare', pointer, **fixture)
        self.assertEqual(receipt, expected)
        self.assertEqual(admission_command(json.loads(receipt['tasks'][0]['data'])),
                         {'command_key':'retry','prompt':'exact\ncorrection'})
        self.assertEqual(json.loads(receipt['state'][0]['payload'])[0]['intent']['key'], 'resume')
        asset = {'id':1, 'name':'cma-journal-'+digest(expected)+'.json'}
        self.assertEqual(native('commit', pointer, asset=asset, receipt=receipt, readback=canonical(expected)),
                         {**pointer, 'schema_version':2, 'cma_journal':[asset]})
        pointer.update(schema_version=2, cma_journal=[asset])
        generic = json.loads(Path(__file__).with_name('generic-journal.json').read_text())
        expected = {**generic['delta'], 'schema':'outreach.cma-journal.v1', 'kind':'generic',
                    'generation':7, 'base':pointer['snapshot']['sha256'], 'parent':digest([asset])}
        receipt = native(generic.pop('operation'), pointer, **generic)
        self.assertEqual(receipt, expected)
        second = {'id':2, 'name':'cma-journal-'+digest(expected)+'.json'}
        self.assertEqual(native('commit', pointer, asset=second, receipt=receipt, readback=canonical(expected)),
                         {**pointer, 'cma_journal':[asset, second]})
        pointer['cma_journal'].append(second)
        rows = json.loads(Path(__file__).with_name('ledger-rows-journal.json').read_text())
        expected = {**rows['delta'], 'schema':'outreach.cma-journal.v2', 'kind':'generic',
                    'generation':7, 'base':pointer['snapshot']['sha256'], 'parent':digest([asset, second])}
        receipt = native(rows.pop('operation'), pointer, **rows)
        self.assertEqual(receipt, expected)
        third = {'id':3, 'name':'cma-journal-'+digest(expected)+'.json'}
        self.assertEqual(native('commit', pointer, asset=third, receipt=receipt, readback=canonical(expected)),
                         {**pointer, 'cma_journal':[asset, second, third]})
