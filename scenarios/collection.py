"""Isolated calls into the unchanged Python collection/retirement branches.

Unit admission declines unrelated stages; adapters supply observations only.
"""
from contextlib import contextmanager
from unittest.mock import patch
from managed import control, sandbox_pool


def execute(case, ledger, root, cma):
    operation = case.get('operation', 'collect')
    if 'tick_seconds' in case:
        from managed.tick import Tick
        tick=Tick(case['tick_seconds'],clock=lambda:ledger._collection_clock[0]);tick.bind(ledger);tick.current='advance'
    row = ledger.tasks.get(case['task_id'])
    if operation == 'repair':
        control.queue_result_repair(ledger, row, case['config'], frozenset(case.get('ignore_owners', [])))
    elif operation == 'ack':
        control.clear_task_operator_check(ledger, case['envelope'], case.get('secret', 'secret'))
    elif operation == 'slot':
        return sandbox_pool.live_reference(row, case['entry'])
    elif operation == 'read':
        import threading
        return control.read_agent_artifact(cma, row['data']['agent_id'], case['artifact'], threading.Lock(), lambda delay=0: delay<case.get('read_remaining',float('inf')))
    else:
        if case.get('serial_schedule'):
            from concurrent.futures import Future
            class Executor:
                def __init__(self,**kw):pass
                def __enter__(self):return self
                def __exit__(self,*a):pass
                def submit(self,fn,*a):
                    future=Future()
                    try:future.set_result(fn(*a))
                    except BaseException as e:future.set_exception(e)
                    return future
        @contextmanager
        def unit(ledger, lane, key, step=None):
            yield (operation == 'advance' and step in {'result','repair','admit','retire'}) or step == ('result' if operation == 'collect' else 'retire') or (operation == 'retire' and step == 'repair')
        from contextlib import nullcontext
        schedule=patch('concurrent.futures.ThreadPoolExecutor',Executor) if case.get('serial_schedule') else nullcontext()
        with schedule, patch.object(control, 'unit', unit), patch.object(control, 'current_policy_revision', return_value=None):
            control.advance(ledger, cma, case['config'], root)
    return None
