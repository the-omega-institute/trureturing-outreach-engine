"""Uncovered escalations identify their sender and incoming date."""
from datetime import timedelta
import unittest
from unittest.mock import patch

from managed import automation
from managed.owner_todo import owner_todo
from test_reply_holding_bounded_holds import BoundedHoldTests, NOW, incoming, ask, restage, keep


FAIL = 'managed.thread_staging.build_inbound_request'


class UncoveredTests(BoundedHoldTests):

    def test_n6_uncovered_escalation_identifies_sender_and_date(self):
        message = incoming('u', 'conv-u', age=30)
        self.observe([message])
        with patch(FAIL, side_effect=ValueError('synthetic permanent')):
            for day in range(4):
                self.tick(now=NOW + timedelta(days=day))
                latest = self.triages()[-1]
                if latest['state'] == 'queued':
                    self.finish(latest, [restage(e) for e in latest['request']['inputs']['holding_entries']])
                    self.tick(now=NOW + timedelta(days=day, minutes=1))
        escalation, = self.holding.owner_escalations(self.ledger.tasks)
        view = owner_todo({'holding_escalations': [escalation]}, self.root, now=NOW)
        row, = view['operator_check']['rows']
        self.assertEqual(row['email'], 'author@example.invalid')
        self.assertEqual(row['person'], 'Professor Synthetic')
        self.assertEqual(row['incoming_date'], message['receivedDateTime'][:10])
        self.assertIsNone(escalation['task_id'])
        self.assertEqual(escalation['conversation'], 'conv-u')
        self.assertEqual(escalation['message_id'], '<u@example.invalid>')
        self.assertEqual(len(self.triages()), 2)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(UncoveredTests(name) for name in loader.getTestCaseNames(UncoveredTests)
                              if name in UncoveredTests.__dict__)
