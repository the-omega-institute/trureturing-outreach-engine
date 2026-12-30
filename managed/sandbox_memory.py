"""CMA/SQLite adapter for the native policy, with fixed-count availability fallback."""
import json
import subprocess
import sys
import time

from .location import ENGINE_ROOT
from .queue import canonical
from .tick import (artifact_io_budget, artifact_io_timeout, check_health_io,
                   health_request, raise_health_timeout)


def live_data(row, entry):
    from .sandbox_pool import execution_live_reference, references
    from .independent_review import runs, live
    candidates = [run for run in runs(row) if live(run) and references(run, entry)]
    if execution_live_reference(row, entry):candidates.append(row['data'])
    return candidates


def occupied(rows, entry):
    # Include asynchronous reservations and simultaneous execution/review Agents.
    identities = {}
    for row in rows:
        for index, data in enumerate(live_data(row, entry)):
            key = next(((name, data[name]) for name in ('agent_id', 'create_key') if data.get(name)),
                       ('reservation', (row['id'], index)))
            identities[key] = (row, data)
    return identities


def live_agents(rows, entry):
    return len(occupied(rows, entry))


def report_pool_agents(rows, entries):
    from .sandbox_pool import ACTIVE
    slots = {}
    for entry in entries:
        slots.update(occupied(rows, entry))
    live = retiring = stuck = 0
    for row, data in slots.values():
        if row['state'] in ACTIVE:
            live += 1
        elif (data.get('cleanup') or {}).get('operator_check'):
            stuck += 1
        elif data is row['data']:
            retiring += 1
        else:
            live += 1
    print(f'pool-agents live={live} retiring={retiring} stuck={stuck}', file=sys.stderr, flush=True)


def native(config, **payload):
    request = {'schema': 'outreach.sandbox-memory.v1', 'config': config, **payload}
    result = subprocess.run([str(ENGINE_ROOT / 'rust/target/release/outreach-creation-recovery')],
                            input=canonical(request), text=True, capture_output=True, check=True,
                            timeout=artifact_io_timeout(5))
    values = json.loads(result.stdout)
    if not isinstance(values, dict):raise ValueError('Invalid native memory response')
    expected = {item['entry']['sandbox_id'] for item in payload.get('sandboxes', [])}
    if set(values) != expected:raise ValueError('Incomplete native memory response')
    for value in values.values():
        if not isinstance(value, dict):raise ValueError('Invalid native memory state')
        decision = value.get('decision')
        limit = value.get('admission_limit') if payload['operation'] == 'limits' else (decision or {}).get('admission_limit')
        if not isinstance(decision, dict) or type(limit) is not int or limit < 0:
            raise ValueError('Invalid native memory decision')
        if payload['operation'] == 'limits' and not isinstance(value.get('telemetry'), dict):
            raise ValueError('Invalid native memory telemetry')
    return values


def validate(config):
    if 'memory_admission' in config:
        try:
            native(config['memory_admission'], operation='validate',
                   fixed_limit=config.get('agents_per_sandbox', 0))
        except (OSError, subprocess.SubprocessError, ValueError, TypeError, AttributeError) as error:
            raise ValueError('Invalid sandbox_pool.memory_admission configuration') from error


def retained_ids(ledger):
    ids = set()
    for (payload,) in ledger.tasks.db.execute("SELECT payload FROM pipeline_state WHERE key IN ('sandbox_pool','sandbox_pool_cleanup')"):
        ids.update(entry['sandbox_id'] for entry in json.loads(payload))
    return ids


def prune(ledger, saved=None):
    """Persist resource state only for current pool or cleanup Sandbox identities."""
    db = ledger.tasks.db
    if saved is None:
        row = db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_memory'").fetchone()
        if not row:return {}
        saved = json.loads(row[0])
    ids = retained_ids(ledger)
    saved = {sid: value for sid, value in saved.items() if sid in ids} if isinstance(saved, dict) else {}
    db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)', ('sandbox_pool_memory', canonical(saved)))
    return saved


def for_tick(ledger, config):
    if config is None or 'memory_admission' not in config:
        return None
    tick = getattr(ledger, 'tick', None)
    if tick is None:
        return MemoryAdmission(ledger, config)
    if not hasattr(tick, 'sandbox_memory'):
        tick.sandbox_memory = MemoryAdmission(ledger, config)
    return tick.sandbox_memory


class MemoryAdmission:
    def __init__(self, ledger, config):
        self.ledger = ledger
        self.config = config['memory_admission']
        self.fixed = config['agents_per_sandbox']
        row = ledger.tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_memory'").fetchone()
        self.saved = json.loads(row[0]) if row else {}
        if not isinstance(self.saved, dict):self.saved = {}
        self.states = {}
        self.entries = {}
        self.placed = {}
        self.limits = {}
        self.version = None

    def persist(self):
        self.saved = prune(self.ledger, self.saved)
        ids = retained_ids(self.ledger)
        for values in (self.states, self.entries, self.placed, self.limits):
            for sid in set(values) - ids:values.pop(sid)

    def observe(self, entries, cma, rows, sandboxes):
        pending = []
        tick = getattr(self.ledger, 'tick', None)
        deferred = tick.pending.get('pool-health', ()) if tick else ()
        for entry in entries:
            sid = entry['sandbox_id']
            if sid in deferred:continue
            self.entries[sid] = entry
            if sid in self.states:
                continue
            # Mark before I/O: errors never cause a second read in this tick.
            self.states[sid] = None
            agent = None
            for row in rows:
                # Prefer a live review over a retired parent execution.
                agent = next((data['agent_id'] for data in live_data(row, entry)
                              if data.get('agent_id')), None)
                if agent:
                    break
            attempted = bool(agent and cma is not None)
            resources = None
            if attempted:
                try:
                    # Reuse CMA.request's existing HTTP and proxy timeout path.
                    with artifact_io_budget(time.monotonic, time.monotonic() + 2):
                        resources = health_request(cma.request, '/api/v1/agents/' + agent + '/resources')
                except Exception as exc:
                    raise_health_timeout(exc)
            pending.append({'entry': entry, 'previous': self.saved.get(sid),
                            'resources': resources, 'attempted': attempted,
                            'sandbox': sandboxes.get(sid), 'fixed_limit': self.fixed,
                            'live_agents': live_agents(rows, entry)})
        if pending:
            try:
                states = native(self.config, operation='observe', now=self.ledger.tasks.clock(), sandboxes=pending)
            except Exception as exc:
                # An optional observation cannot fail the coordinator tick.
                # Leave admission on its existing fixed-count path.
                raise_health_timeout(exc)
                states = {}
            check_health_io()
            self.states.update(states)
            self.saved.update(states)
            self.version = None
            self.persist()

    def refresh(self, rows):
        version = (self.ledger.tasks.row_version(), tuple(sorted(self.placed.items())))
        if version == self.version:
            return
        # A Sandbox removed from the pool earlier in this tick has no saved
        # state any more; never compute or store a limit for it.
        items = [{'entry': self.entries[sid], 'state': state, 'placed': self.placed.get(sid, 0),
                  'live_agents': live_agents(rows, self.entries[sid])}
                 for sid, state in self.states.items()
                 if state is not None and sid in self.saved and sid in self.entries]
        if items:
            try:
                values = native(self.config, operation='limits', sandboxes=items)
            except Exception:
                values = {}
            self.limits = {sid: value['admission_limit'] for sid, value in values.items()}
            for sid, value in values.items():
                if sid not in self.states or sid not in self.saved:
                    continue
                self.states[sid]['decision'] = value['decision']
                self.saved[sid]['decision'] = value['decision']
                self.saved[sid]['telemetry'] = value['telemetry']
            self.persist()
        self.version = version

    def forget(self, sandbox_ids):
        """Drop per-tick state for Sandboxes that left the pool during this tick."""
        for sid in sandbox_ids:
            for table in (self.states, self.entries, self.placed, self.limits):
                table.pop(sid, None)
        self.version = None

    def admission_limit(self, entry, rows):
        self.refresh(rows)
        return self.limits.get(entry['sandbox_id'], self.fixed)

    def assigned(self, entry):
        sid = entry['sandbox_id']
        self.entries[sid] = entry
        self.placed[sid] = self.placed.get(sid, 0) + 1

    def report(self, rows):
        # A newly created Sandbox may have hosted only its first Agent, with
        # no later slot lookup to initialize its observation this tick.
        self.persist()
        self.observe(list(self.entries.values()), None, rows, {})
        self.refresh(rows)
        for sid in self.entries:
            value = self.saved.get(sid, {}).get('telemetry')
            if self.states.get(sid) is None or sid not in self.limits:
                current = live_agents(rows, self.entries[sid])
                value = {'source': 'fallback', 'reason': 'native_policy_unavailable',
                         'fixed_limit': self.fixed, 'admission_limit': self.fixed,
                         'live_agents': current, 'allowed_new_agents': 0,
                         'remaining_admissions': max(0, self.fixed - current),
                         'placed_this_tick': self.placed.get(sid, 0)}
            print('sandbox-memory ' + sid + ' ' + json.dumps(value, separators=(',', ':')),
                  file=sys.stderr, flush=True)
