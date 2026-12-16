"""Isolated calls into the unchanged Python collection/retirement branches.

Unit admission declines unrelated stages; adapters supply observations only.
"""
from contextlib import contextmanager, ExitStack
from unittest.mock import patch
from managed import control, sandbox_pool


def execute(case, ledger, root, cma):
    operation = case.get('operation', 'collect')
    observations=[]
    ledger._collection_runtime=observations
    if 'tick_seconds' in case:
        from managed.tick import Tick
        tick=Tick(case['tick_seconds'],clock=lambda:ledger._collection_clock[0]);tick.bind(ledger);tick.current='advance'
        tick.previous=case.get('previous_units',{});tick.pending={k:list(v) for k,v in tick.previous.items()}
        tick.stages=case.get('stages',['advance','delivery'])
        if case.get('clock_start'):ledger._collection_clock[0]=case['clock_start']
    row = ledger.tasks.get(case['task_id'])
    if operation == 'classify':
        return control.execution_failure_class(case['provider']['response_error'])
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
        from managed import tick as tick_module
        original_budget=tick_module.artifact_io_budget
        @contextmanager
        def io_budget(clock, deadline):
            observations.append(['artifact_deadline',deadline])
            try:
                with original_budget(clock,deadline):yield
            finally:observations.append(['artifact_deadline',None])
        # Observe decisions made by the unchanged coordinator, including pending
        # changes which do not cross a service port.
        class Pending(list):
            def append(self,key):
                observations.append(['defer',key]);super().append(key)
        class PendingLanes(dict):
            def __setitem__(self,key,value):super().__setitem__(key, value if isinstance(value,Pending) else Pending(value))
            def setdefault(self,key,default=None):
                if key not in self:self[key]=Pending(default or [])
                return self[key]
        if hasattr(ledger,'tick'):
            ledger.tick.pending=PendingLanes({k:Pending(v) for k,v in ledger.tick.pending.items()})
        original_retire=cma.retire if hasattr(cma,'retire') else None
        def retire(*args,**kwargs):
            if str(args[1]).startswith('outreach-retire-history-'):
                observations.append(['history_slot',True])
            return original_retire(*args,**kwargs)
        with schedule, ExitStack() as stack:
            stack.enter_context(patch.object(control, 'ROOT', root))
            original_units=control.units
            def units(ledger,lane,rows,**kwargs):
                # Recovery/health are separate stage ports; only advance units
                # are admitted by these collection entry-point scenarios.
                if lane!='advance':return
                for row in original_units(ledger,lane,rows,**kwargs):
                    if case.get('trace_order'):observations.append(['visit',row['id']])
                    # Claim-boundary cases cover admission separately. These
                    # cases isolate the coordinator's dynamic scheduling passes.
                    if case.get('queue_order_only') and row['state']=='queued':continue
                    if row['id']=='queued' and case.get('queued_elapsed'):ledger._collection_clock[0]=max(ledger._collection_clock[0],case['queued_elapsed'])
                    yield row
            stack.enter_context(patch.object(control,'units',units))
            # Health/idle have independent pool scenarios. Keep the initial
            # runtime unchanged here so retirement's observe_live is measured.
            def health(self,*a,**kw):
                self.available.update(case.get('pool_available',[]));self.ledger.save()
            stack.enter_context(patch.object(sandbox_pool.SandboxPool,'health',health))
            if 'reserve_review_slots' in case:
                stack.enter_context(patch.object(sandbox_pool.SandboxPool,'admission_limit',
                    lambda self,entry,rows:self.agents_per_sandbox-case['reserve_review_slots']))
            stack.enter_context(patch.object(sandbox_pool.SandboxPool,'idle',lambda *a,**kw:None))
            stack.enter_context(patch.object(control, 'unit', unit))
            stack.enter_context(patch.object(control, 'current_policy_revision', return_value=None))
            stack.enter_context(patch.object(control,'artifact_io_budget',io_budget))
            if original_retire:stack.enter_context(patch.object(cma,'retire',retire))
            control.advance(ledger, cma, case['config'], root)
        ledger._collection_tick_state=({'pending':{k:v for k,v in ledger.tick.pending.items() if v},'exhausted':ledger.tick.exhausted,'resume':ledger.tick.resume} if hasattr(ledger,'tick') else None)
    return None
