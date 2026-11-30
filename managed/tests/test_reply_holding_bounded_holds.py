"""Regressions for bounded holds and persistent owner escalation."""
import copy
from datetime import timedelta
import unittest
from unittest.mock import patch

from managed import automation
from managed.queue import canonical, digest
from test_reply_holding_escalation import EscalationTests, NOW, incoming, ask, restage


def keep(entry):
    return {'entry_id': entry['entry_id'], 'action': 'keep', 'reason': 'A decline needs no reply.'}


class BoundedHoldTests(EscalationTests):

    def test_permanent_restage_failure_without_answers_has_bounded_holds(self):
        self.add('a', incoming('a', 'conv-a'))
        with patch('managed.thread_staging.build_inbound_request', side_effect=ValueError('synthetic permanent')):
            for day in range(5):
                self.tick(now=NOW + timedelta(days=day))
                row = self.triages()[-1]
                if row['state'] == 'queued':
                    self.finish(row, [restage(e) for e in row['request']['inputs']['holding_entries']])
                    for minute in range(1, 5):
                        self.tick(now=NOW + timedelta(days=day, minutes=minute))
        self.assertEqual(len(self.triages()), 2)
        escalation, = self.holding.owner_escalations(self.ledger.tasks)
        self.assertEqual(escalation['task_id'], 'a')
        self.assertTrue(escalation['reason'])
        self.assertEqual(self.holding.counts(self.ledger.tasks)['owner_visible_escalations'], 1)
        self.assertEqual(self.kids(), [])
        # Source changes cannot silently retire an owner escalation.
        source = self.ledger.tasks.get('a')
        self.ledger.tasks.update('a', source['revision'], source['state'], {
            **source['data'], 'result': {**source['data']['result'], 'report': 'New checked evidence'}})
        self.tick(now=NOW + timedelta(days=5))
        self.assertEqual(len(self.triages()), 2)
        self.assertEqual(len(self.holding.owner_escalations(self.ledger.tasks)), 1)


def load_tests(loader, tests, pattern):
    # Reuse fixture helpers without rerunning the inherited regression suites.
    return unittest.TestSuite(BoundedHoldTests(name) for name in loader.getTestCaseNames(BoundedHoldTests)
                              if name in BoundedHoldTests.__dict__)
