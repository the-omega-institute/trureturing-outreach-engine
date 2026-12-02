"""Run the live Python admission pass, stopping at its real task-claim boundary.

No Agent transport is emulated: each claim uses Tasks.claim, then the host's
claim unit declines further work before any creation intent or external write.
"""
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch

from managed import control
from managed.tasks import WORKFLOW_CHANGED


def execute(case, ledger, root):
    tasks = ledger.tasks
    last = None
    for step in case.get('steps', []):
        row = tasks.get(last if step['id'] == '$last' else step['id'])
        if step['op'] == 'repin':
            row = tasks.repin(row['id'], row['revision'], step['workflow'], step['source'],
                              step.get('reason', WORKFLOW_CHANGED),
                              policy_revision=step.get('policy'))
            last = row['id']
        elif step['op'] == 'update':
            tasks.update(row['id'], row['revision'], step['state'], step['data'])
        else:
            raise AssertionError('unknown admission setup step')
    requests = []

    def binding(kind, source, policy=None):
        workflow = case['pin_workflows'].get(source)
        if workflow is None:
            raise ValueError('Synthetic workflow commit unavailable')
        return dict(source_revision=source, workflow_hash=workflow,
                    **({'policy_revision': policy} if policy else {}))

    @contextmanager
    def unit(ledger, lane, key, step=None):
        if step == 'claim':
            row = tasks.claim(key, case['config']['max_active'])
            requests.append(row['request'])
            yield False
        else:
            yield True

    allow = control.CreditGate.allow
    def credit(self, row, **kwargs):
        return row['id'] not in case.get('slot_blocked', []) and allow(self, row, **kwargs)

    with patch.object(control, 'unit', unit), \
            patch.object(control, 'current_policy_revision', return_value=None), \
            patch.object(control, 'request_binding', binding), \
            patch.object(control, 'legacy_workflow', return_value=case.get('legacy_workflow')), \
            patch.object(control.CreditGate, 'allow', credit), \
            patch.object(ledger, 'save', lambda *a, **kw: None):
        control.advance(ledger, SimpleNamespace(), case['config'], root,
                        revision=case['revision'])
    return requests
