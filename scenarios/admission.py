"""Run the live Python admission pass, stopping at its real task-claim boundary.

No Agent transport is emulated: each claim uses Tasks.claim, then the host's
claim unit declines further work before any creation intent or external write.
"""
from contextlib import contextmanager, ExitStack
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
        # First contacts have passed queued/slot/credit gates at this point;
        # stop before mailbox hydration, which has independent parity coverage.
        if step == 'claim' or (step == 'firstcontact-history' and case.get('claim_firstcontact')):
            row = tasks.claim(key, case['config']['max_active'])
            requests.append(row['request'])
            yield False
        else:
            yield True

    allow = control.CreditGate.allow
    def credit(self, row, **kwargs):
        return row['id'] not in case.get('slot_blocked', []) and allow(self, row, **kwargs)

    with ExitStack() as stack, patch.object(control, 'unit', unit), \
            patch.object(control, 'ROOT', root), \
            patch.object(control, 'current_policy_revision', return_value=case.get('policy_revision')), \
            patch.object(control, 'request_binding', binding), \
            patch.object(control, 'legacy_workflow', return_value=case.get('legacy_workflow')), \
            patch.object(control.CreditGate, 'allow', credit), \
            patch.object(ledger, 'save', lambda *a, **kw: None):
        if 'pool_available' in case:
            from managed.sandbox_pool import SandboxPool
            def health(pool, *args, **kwargs):pool.available.update(case['pool_available'])
            stack.enter_context(patch.object(SandboxPool, 'health', health))
            stack.enter_context(patch.object(SandboxPool, 'idle', lambda *a, **kw: None))
        if 'previous_units' in case or 'tick_seconds' in case:
            from managed.tick import Tick
            tick=Tick(case.get('tick_seconds',540),clock=lambda:0.0);tick.bind(ledger);tick.current='advance'
            tick.previous=case.get('previous_units',{})
        control.advance(ledger, SimpleNamespace(), case['config'], root,
                        revision=case['revision'])
    return requests
