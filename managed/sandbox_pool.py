"""Ordered, ledger-backed CMA Sandbox rotation; no per-task inventory calls."""
from copy import deepcopy
from functools import lru_cache
import json
import math
import os
import time

from .tick import (PoolHealthIO, check_health_io, group_turns, health_checkpoint,
                   health_io, health_request, raise_health_timeout, units, unit)
from .run_log import journal_diagnostic
from .queue import canonical, require
from .tasks import ACTIVE, KINDS, local_restart, unstarted
from . import recording, cma_journal
from . import sandbox_lifecycle

HEALTHY={'active','paused','pausing','reviving'}
# A failed Sandbox retained because other Agents remain is rechecked at most
# this often. Each recheck lists Agents and Workspaces and often times out
# (~40-50 s), and three such Sandboxes at 30 min made almost every tick pay one.
# Their leftover Agents need an owner decision, so a slow cadence suffices.
RETAINED_RECHECK_SECONDS=6*3600
# A pool Sandbox outside HEALTHY this long (all three stayed credential_rotating
# for more than 40 h on 2026-11-08..10) no longer blocks opening another
# Sandbox within max_sandboxes; it still counts against that limit.
STALLED_SECONDS=2*3600
# An empty pool Sandbox that stays outside HEALTHY this long (one stayed
# credential_rotating for four days on 2026-11-09..13 while counting against
# max_sandboxes) is retired through the failed-Sandbox cleanup path, so the
# pool can open a working replacement.
RETIRE_STALLED_SECONDS=12*3600
# Retain account-quota evidence across ticks after the failed creation leaves
# ACTIVE. While it lasts, an empty surplus Sandbox of the group is kept; it
# expires unless a fresh failure is observed.
CAPACITY_BLOCK_SECONDS=2*3600
# A lost/blocked creation must not reserve the next Sandbox indefinitely.
# After this bound, missing first-Workspace identity is quota evidence and the
# creation follows failed-Sandbox recovery instead of replaying its key forever.
POOL_WAIT_SECONDS=30*60
# A legacy cleanup entry may contain dozens of failed/ready Agents. Keep the
# one-time ownership sweep inside the normal pool-health budget so one tick
# cannot monopolize the coordinator or issue an unbounded CMA request burst.
AGENT_CLEANUP_PER_TICK=8
AGENT_SWEEP_VERSION=1


def validate_revive_wait(config):
    value=config.get('revive_wait_seconds',60)
    require(type(value) is int and value>=0,
            'sandbox_pool.revive_wait_seconds must be a non-negative integer')
    return value


def revive_poll_time(ledger):
    def read():
        tick=getattr(ledger,'tick',None)
        return [time.monotonic(), max(0,tick.limit()-tick.clock()) if tick else None]
    return recording._capture('runtime','pool_time',read,(),{})


def revive_poll_sleep(seconds):
    return recording._capture('runtime','sleep',time.sleep,(seconds,),{})


def admission_reserve(config):
    value = config.get('admission_reserve_seconds', 150)
    require(type(value) is int and value > 0,
            'sandbox_pool.admission_reserve_seconds must be a positive integer')
    return value


@lru_cache(maxsize=16)
def _native_groups(policy):
    # Lane checks reuse the same routing table for every row. Key by the
    # projected configuration bytes so edits cannot reuse stale decisions.
    result = sandbox_lifecycle.native('group-config', **json.loads(policy))
    require('error' not in result, result.get('error'))
    return result['limits'], result['kind_groups']


def group_config(config, kinds):
    """Return owning limits (zero for hosted groups) and task-kind membership."""
    admission_reserve(config)
    if 'local_kinds' in config:
        pool = {k: config[k] for k in ('groups', 'local_kinds', 'max_sandboxes',
                                       'prioritize_correspondence_notes') if k in config}
        limits, routes = _native_groups(canonical({'config': pool, 'kinds': kinds}))
        return limits.copy(), routes.copy()
    priority = config.get('prioritize_correspondence_notes', False)
    require(type(priority) is bool, 'prioritize_correspondence_notes must be a boolean')
    if 'groups' not in config:
        require(not priority, 'Correspondence note priority requires a Sandbox group for reply')
        return {}, {}
    groups = config['groups']
    require(isinstance(groups, list) and groups, 'sandbox_pool.groups must be a nonempty list')
    limits = {}
    kind_groups = {}
    for group in groups:
        require(isinstance(group, dict), 'Each sandbox_pool group must be an object')
        name = group.get('name')
        limit = group.get('max_sandboxes')
        members = group.get('kinds')
        require(isinstance(name, str) and name.strip() and name not in limits,
                'Sandbox group names must be nonempty and unique')
        if 'host' in group:
            require('max_sandboxes' not in group, 'Hosted Sandbox group must not set max_sandboxes: '+name)
            require(isinstance(group['host'], str) and group['host'].strip(),
                    'Sandbox group host must be a nonempty name: '+name)
            limit = 0
        else:
            require(type(limit) is int and limit > 0, 'Sandbox group max_sandboxes must be positive')
        if 'agents_per_sandbox' in group:
            require(type(group['agents_per_sandbox']) is int and group['agents_per_sandbox'] >= 1,
                    'Sandbox group agents_per_sandbox must be a positive integer: '+name)
        require(isinstance(members, list) and members, 'Sandbox group kinds must be a nonempty list')
        limits[name] = limit
        for kind in members:
            require(isinstance(kind, str) and kind in KINDS, 'Sandbox group kinds must be known')
            require(kind not in kind_groups, 'Task kind belongs to multiple Sandbox groups: '+kind)
            kind_groups[kind] = name
    by_name = {g['name']: g for g in groups}
    for group in groups:
        if 'host' not in group:continue
        name, host = group['name'], group['host']
        require(host != name, 'Sandbox group must not host itself: '+name)
        require(host in by_name, 'Unknown Sandbox group host: '+host)
        require('host' not in by_name[host], 'Sandbox group host must not itself be hosted: '+host)
    missing = sorted(kind for kind, enabled in kinds.items() if enabled and kind not in kind_groups)
    require(not missing, 'Enabled task kinds missing from Sandbox groups: '+', '.join(missing))
    require(sum(limits.values()) <= config['max_sandboxes'],
            'Sandbox group limits exceed sandbox_pool.max_sandboxes')
    require(not priority or 'reply' in kind_groups,
            'Correspondence note priority requires a Sandbox group for reply')
    return limits, kind_groups


def local_kind(kind, kind_groups):
    """Rust marks local destinations explicitly with null in the routing table."""
    return kind in kind_groups and kind_groups[kind] is None


def local_queued(row, kind_groups):
    return (row is not None and row['state'] == 'queued'
            and local_kind(row['kind'], kind_groups) and (unstarted(row) or local_restart(row)))


def kind_routes(config):
    """Use the compiled routing table for local kinds, including offline views."""
    pool = config.get('sandbox_pool') or {}
    if 'local_kinds' in pool:
        return group_config(pool, config.get('kinds', {}))[1]
    return {kind: g['name'] for g in pool.get('groups', []) for kind in g['kinds']}


def task_group(row, kind_groups, correspondence):
    if local_queued(row, kind_groups):
        return None
    if row['kind'] == 'research' and row['request']['inputs'].get('kind_tag') == 'triage':
        return (row['data'].get('pool_group') if row['state'] != 'queued' else None) or kind_groups.get('reply')
    if row['state'] == 'queued':
        return kind_groups.get('reply' if row['id'] in correspondence else row['kind'])
    return row['data'].get('pool_group') or kind_groups.get(row['kind'])


def rotate_groups(rows, config, correspondence, deferred):
    """Project queued positions into the Rust scheduler, leaving other tiers fixed."""
    groups = (config.get('sandbox_pool') or {}).get('groups', [])
    if len(groups) < 2:
        return rows
    kinds = kind_routes(config)
    positions, keys = [], []
    for index, row in enumerate(rows):
        if row['state'] != 'queued':
            continue
        group = task_group(row, kinds, correspondence)
        if group is not None:
            positions.append(index)
            keys.append([group, deferred.get(row['id'])])
    if len({key[0] for key in keys}) < 2:
        return rows
    result = list(rows)
    for index, source in zip(positions, group_turns(keys)):
        result[index] = rows[positions[source]]
    return result


def runtime_corrupt(agent):
    """CMA rejects every new Agent in a Sandbox whose runtime journal is corrupt.

    The Sandbox itself still reports active, so the pool must stop placing work
    there, wait for its live Agents and then retire it.
    """
    failure=(agent or {}).get('failure') or {}
    return ((agent or {}).get('status')=='failed' and failure.get('class')=='agent_runtime_rejected'
            and '_corrupt' in str(failure.get('detail','')) and str(failure.get('detail',''))[:200] or None)


def references(data, entry):
    return (entry['sandbox_id'] in {data.get('sandbox_id'),data.get('pool_sandbox_id'),
                                    data.get('owned_sandbox_id')} or
            (bool(entry.get('workspace_id')) and data.get('workspace_id')==entry['workspace_id']))


def live_reference(row, entry):
    from .independent_review import runs, live
    return (any(live(run) and references(run, entry) for run in runs(row)) or
            execution_live_reference(row, entry))


def execution_live_reference(row, entry):
    data=row['data']
    # Reserve slots while lifecycle creation is still asynchronous. Held results
    # and failed tasks also occupy a slot until their Agent's stop is accepted
    # (stopping or later); it runs nothing more, and cleanup confirms deletion.
    cleanup=data.get('cleanup') or {}
    # CMA.retire records agent_id only after it has requested stop (or found the
    # Agent already stopping/deleting); errors mark a refused stop/delete.
    retiring=(cleanup.get('deleted') or cleanup.get('stopped') or
              cleanup.get('status') in {'stopping','stopped','deleting','deleted'} or
              (bool(cleanup.get('agent_id')) and not cleanup.get('errors')))
    return references(data,entry) and (row['state'] in ACTIVE or
                                      (bool(data.get('agent_id')) and not retiring))


def placements(rows, entry):
    """Backfill legacy usage, counting repeated execution snapshots only once."""
    count=0
    for row in rows:
        from .independent_review import runs
        groups=[];matched=False;pending=[row['data'], *runs(row)]
        while pending:
            data=pending.pop()
            if not isinstance(data,dict):continue
            pending.extend(data.get('execution_history',[]))
            pending.extend(data.get('sandbox_failure_history',[]))
            if not references(data,entry):continue
            matched=True
            identities={(key,data[key]) for key in ('agent_id','create_key','operation_id') if data.get(key)}
            if (data.get('cleanup') or {}).get('agent_id'):
                identities.add(('agent_id',data['cleanup']['agent_id']))
            if not identities:continue
            # Failure history may contain only agent_id, while an earlier
            # reservation has only create_key; a full snapshot connects them.
            overlapping=[group for group in groups if identities & group]
            while overlapping:
                for group in overlapping:
                    identities.update(group);groups.remove(group)
                overlapping=[group for group in groups if identities & group]
            groups.append(identities)
        count+=len(groups) or int(matched)
    return count


def ledger_agents(rows):
    """Every Agent id our ledger ever created; callers exclude live ones first."""
    found=set()
    for row in rows:
        data=row['data']
        history=[data,*data.get('execution_history',[]),*data.get('sandbox_failure_history',[]),
                 *data.get('admission_history',[])]
        if isinstance(data.get('credit_recovery'),dict):history.append(data['credit_recovery'])
        from .independent_review import runs
        history.extend(runs(row))
        for item in history:
            if isinstance(item,dict):
                found.update(a for a in (item.get('agent_id'),(item.get('cleanup') or {}).get('agent_id')) if a)
    return frozenset(found)


def revive_stall(entry):
    """A pool Sandbox drained only because its CMA revive outlasted the bound.

    Its cleanup waits for CMA to allow retirement. When CMA later completes the
    revive, the Sandbox is usable again but would hold an account-quota slot
    indefinitely (2026-12-05: sbx_7f98...); the operator may verify it active
    and readopt it.
    """
    stall = entry.get('lifecycle_stall') or {}
    return (entry.get('state') == 'failed' and entry.get('stalled') == 'revive'
            and stall.get('reason') == 'revive' and not entry.get('corrupt'))


def readoption_refusal(entry, rows):
    """Why a cleanup-list Sandbox may not return to the pool, or None.

    A soft rotation whose retirement CMA declined (other Agents or Workspaces
    remain) is still a usable Sandbox, and so is a revive-stalled Sandbox that
    CMA has not retired. Other retired or retiring, failed, corrupt and stalled
    Sandboxes stay on the cleanup list, as does one with an unresolved cleanup
    error or a live Agent of ours.
    """
    cleanup = entry.get('cleanup') or {}
    revived = revive_stall(entry)
    if not revived and (not entry.get('rotated') or entry.get('state') != 'retiring'):
        return 'not a rotated Sandbox'
    if entry.get('corrupt') or (entry.get('stalled') and not revived):
        return 'corrupt or stalled'
    if revived:
        if cleanup.get('sandbox_retired') or cleanup.get('sandbox_delete_requested') or entry.get('cleanup_error'):
            return 'CMA has not retained it'
    elif cleanup.get('sandbox_retired') is not False or not cleanup.get('reason') or entry.get('cleanup_error'):
        return 'CMA has not retained it'
    if any(live_reference(row, entry) for row in rows):
        return 'a live Agent of ours references it'
    return None


def summary(tasks, rows=None, config=None):
    record=tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool'").fetchone()
    entries=json.loads(record[0]) if record else []
    if not entries:return []
    rows=tasks.pool_rows() if rows is None else rows
    groups=(config or {}).get('sandbox_pool', {}).get('groups', [])
    kind_groups=kind_routes(config or {})
    from .sandbox_memory import live_agents
    names=dict.fromkeys(g['name'] for g in groups)
    names.update(dict.fromkeys(task_group(r,kind_groups,()) for r in rows
                               if task_group(r,kind_groups,()) is not None))
    names.update(dict.fromkeys(e['group'] for e in entries if e.get('group')))
    return [{'sandbox_id':e['sandbox_id'],'state':e.get('state','unknown'),
             **({'group':e['group']} if 'group' in e else {}),
             'live_agents':live_agents(rows,e),
             **({'live_agents_by_group':{g:live_agents([r for r in rows if task_group(r,kind_groups,())==g],e)
                                        for g in names}} if names else {}),'idle_since':e.get('idle_since')}
            for e in entries]


class SandboxPool:
    memory = None  # Restored legacy/offline runtime snapshots have no adapter.

    @recording.pool_operation
    def __init__(self, ledger, config, kinds=None, *, correspondence=(), rows=None, reserve_review_slots=0):
        self.ledger=ledger
        self.correspondence = correspondence
        self.max_sandboxes=config['max_sandboxes']
        self.agents_per_sandbox=config['agents_per_sandbox']
        validate_revive_wait(config)
        if 'revive_wait_seconds' in config:self.revive_wait_seconds=config['revive_wait_seconds']
        from .sandbox_memory import for_tick
        if 'memory_admission' in config:self.memory = for_tick(ledger, config)
        self.reserve_review_slots=min(reserve_review_slots, max(0, self.agents_per_sandbox-1))
        require(type(self.max_sandboxes) is int and self.max_sandboxes>0,
                'sandbox_pool.max_sandboxes must be positive')
        require(type(self.agents_per_sandbox) is int and 0<self.agents_per_sandbox<=16,
                'sandbox_pool.agents_per_sandbox must be between 1 and 16')
        # Unused: the number of Agents a Sandbox has hosted never affects
        # admission or retirement (owner decision 2026-11-26). Existing
        # configurations that still set these former thresholds validate.
        for key in ('rotate_after_agents','quota_blocked_max_agents_placed'):
            require(type(config.get(key,1)) is int and config.get(key,1)>0,
                    'sandbox_pool.'+key+' must be a positive integer')
        # Enabled kinds only validate group coverage; retirement never reads them.
        self.group_limits, self.kind_groups = group_config(config, kinds or {})
        hosts={g['name']:g['host'] for g in config.get('groups',[]) if 'host' in g}
        caps={g['name']:g['agents_per_sandbox'] for g in config.get('groups',[]) if 'agents_per_sandbox' in g}
        if hosts:self.group_hosts=hosts
        if caps:self.group_caps=caps
        if policy:=sandbox_lifecycle.policy_config(config):
            self.lifecycle_config=policy
        self.idle_seconds=float(os.environ.get('OUTREACH_POOL_IDLE_PAUSE_SECONDS','600'))
        require(math.isfinite(self.idle_seconds) and self.idle_seconds>=0,
                'Invalid pool idle pause seconds')
        self.entries=self.read('sandbox_pool')
        self.failed=self.read('sandbox_pool_cleanup')
        rows=ledger.tasks.all() if rows is None else rows
        for entry in [*self.entries,*self.failed]:
            # agents_placed is telemetry only; it keeps counting and is never reset.
            if 'agents_placed' not in entry:entry['agents_placed']=placements(rows,entry)
            entry.pop('draining',None)  # Flag of the former count-based rotation.
        if self.group_limits:
            self.migrate_groups(rows)
        self.write('sandbox_pool',self.entries)
        self.write('sandbox_pool_cleanup',self.failed)
        self.available=set()
        self.observed={};self.attempted=set();self.errors=[]
        self.agent_cleanup_remaining=AGENT_CLEANUP_PER_TICK

    def read(self, key):
        row=self.ledger.tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',(key,)).fetchone()
        return json.loads(row[0]) if row else []

    def write(self, key, value):
        self.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',(key,canonical(value)))
        if key in {'sandbox_pool', 'sandbox_pool_cleanup'}:
            from .sandbox_memory import prune
            saved = prune(self.ledger)
            if self.memory is not None:
                self.memory.saved = {sid: state for sid, state in self.memory.saved.items() if sid in saved}
                # Forget only Sandboxes with a real state that left the saved set;
                # a None state marks a failed observation this tick and must stay
                # so the Sandbox is not observed again on every placement.
                self.memory.forget({sid for sid, state in self.memory.states.items()
                                    if state is not None and sid not in saved})

    def group(self, row):
        if not self.kind_groups or row is None:
            return None
        group = task_group(row, self.kind_groups, self.correspondence)
        if (row['state'] == 'queued' and local_kind(row['kind'], self.kind_groups)
                and not local_queued(row, self.kind_groups)):
            # A retained CMA intent can outlive its group. Match pool migration
            # when neither the original placement nor a reply route remains.
            data = row['data']
            for saved in (data, *data.get('execution_history', [])[-1:]):
                if saved.get('pool_group') in self.group_limits:
                    return saved['pool_group']
            return group or next((name for name, limit in self.group_limits.items() if limit), None)
        return group

    def host_group(self, group):
        return getattr(self, 'group_hosts', {}).get(group, group)

    def sandbox_group(self, row):
        # Creation/recovery follows the owner; task data keeps self.group(row).
        return self.host_group(self.group(row))

    def group_room(self, group, entry, rows):
        cap=getattr(self, 'group_caps', {}).get(group)
        if cap is None:return True
        from .sandbox_memory import live_agents
        return live_agents([r for r in rows if self.group(r)==group],entry)<cap

    def migrate_groups(self, rows):
        untagged = sorted((e for e in self.entries if not e.get('group')),
                          key=lambda e: (e['agents_placed'], e['sandbox_id']))
        counts = {name: sum(e.get('group') == name for e in self.entries)
                  for name,limit in self.group_limits.items() if limit}
        # Reserve one existing Sandbox per group before filling any extra room.
        destinations = [name for name, count in counts.items() if count == 0]
        for name, limit in self.group_limits.items():
            if not limit:continue
            destinations.extend([name] * max(0, limit - max(1, counts[name])))
        for entry, name in zip(untagged, destinations):
            entry['group'] = name
        # Preserve surplus and cleanup-only entries, including any live Agents.
        creators = {row['id']: self.group(row) for row in rows}
        default = next(name for name,limit in self.group_limits.items() if limit)
        for entry in [*untagged[len(destinations):], *self.failed]:
            if not entry.get('group'):
                entry['group'] = self.host_group(creators.get(entry.get('created_by_task'))) or default

        capacity = self.read('sandbox_pool_capacity') or {}
        if 'capacity_blocked_at' in capacity:
            # Before groups, creation failures applied to the entire account.
            self.write('sandbox_pool_capacity',
                       {'groups': dict.fromkeys(self.group_limits, capacity['capacity_blocked_at'])})

    @recording.pool_operation
    def record_capacity_failure(self, row=None):
        blocked_at = self.ledger.tasks.clock()
        if not self.group_limits:
            self.write('sandbox_pool_capacity', {'capacity_blocked_at': blocked_at})
        elif (group := self.sandbox_group(row)) is not None:
            capacity = self.read('sandbox_pool_capacity') or {}
            capacity.setdefault('groups', {})[group] = blocked_at
            self.write('sandbox_pool_capacity', capacity)

    @recording.pool_operation
    def clear_capacity_failure(self, row=None):
        if not self.group_limits:
            self.write('sandbox_pool_capacity', {})
        elif (group := self.sandbox_group(row)) is not None:
            capacity = self.read('sandbox_pool_capacity') or {}
            if group in capacity.get('groups', {}):
                del capacity['groups'][group]
                self.write('sandbox_pool_capacity', capacity)
        replacements=self.read('sandbox_pool_replacements')
        if replacements:
            result=sandbox_lifecycle.native('clear', replacements=replacements,
                checks=self.read('sandbox_pool_operator_checks'), group=self.sandbox_group(row))
            self.write('sandbox_pool_replacements',result['replacements'])
            self.write('sandbox_pool_operator_checks',result['checks'])

    @recording.pool_operation
    def replacement_quota(self, row, status, reason):
        result=sandbox_lifecycle.native('quota', replacements=self.read('sandbox_pool_replacements'),
            checks=self.read('sandbox_pool_operator_checks'), group=self.sandbox_group(row),
            now=self.ledger.tasks.clock(), task=row, status=status, reason=reason)
        if not result['handled']:return False
        self.write('sandbox_pool_replacements',result['replacements'])
        self.write('sandbox_pool_operator_checks',result['checks'])
        task=result['task']
        self.ledger.tasks.update(row['id'],row['revision'],task['state'],task['data'])
        self.ledger.save()
        return True

    def creation_waiting(self, row):
        data=row['data']
        return (row['state'] in ACTIVE and data.get('pool_create') and not data.get('workspace_id') and
                (sandbox_lifecycle.quota_waiting(row) or
                 self.ledger.tasks.clock()-data.get('pool_create_started_at',row['updated'])<POOL_WAIT_SECONDS))

    def creation_stalled(self, row):
        data=row['data']
        return (row['state'] in ACTIVE and data.get('pool_create') and not data.get('workspace_id') and
                not sandbox_lifecycle.quota_waiting(row) and
                self.ledger.tasks.clock()-data.get('pool_create_started_at',row['updated'])>=POOL_WAIT_SECONDS)

    def capacity_blocked(self, rows, group=None):
        capacity = self.read('sandbox_pool_capacity') or {}
        blocked_at = (capacity.get('groups', {}).get(group) if self.group_limits
                      else capacity.get('capacity_blocked_at'))
        return ((blocked_at is not None and
                 0<=self.ledger.tasks.clock()-blocked_at<CAPACITY_BLOCK_SECONDS) or
                any(self.sandbox_group(r) == group and (self.creation_stalled(r) or
                    (self.creation_waiting(r) and r['data'].get('capacity_retries',0)>0)) for r in rows))

    def drop(self, sandbox_id):
        self.entries[:]=[e for e in self.entries if e['sandbox_id']!=sandbox_id]
        self.available.discard(sandbox_id)
        self.observed.pop(sandbox_id,None)
        self.write('sandbox_pool',self.entries)

    @recording.pool_operation
    def failed_entry(self, sandbox_id, workspace_id=None, corrupt=None, rotated=None, stalled=None, group=None):
        entry=next((e for e in [*self.entries,*self.failed] if e['sandbox_id']==sandbox_id),
                   {'sandbox_id':sandbox_id,'workspace_id':workspace_id})
        entry['state']='retiring' if rotated else 'failed'
        if self.group_limits and not entry.get('group'):
            entry['group'] = self.host_group(group) or next(name for name,limit in self.group_limits.items() if limit)
        if rotated:entry['rotated']=rotated
        if corrupt:entry['corrupt']=corrupt
        if stalled:entry['stalled']=stalled
        if entry not in self.failed:self.failed.append(entry)
        self.write('sandbox_pool_cleanup',self.failed)
        self.drop(sandbox_id)
        # Health coalesces replayable progress at the end of the pass. Its
        # forced pre-retirement barrier below still precedes every CMA write.
        if not health_io():self.ledger.save()
        return entry

    def observe_live(self, rows, *, live_only=False):
        now=self.ledger.tasks.clock()
        tick=getattr(self.ledger,'tick',None)
        pending=tick.pending.get('pool-health',[]) if tick else ()
        for entry in self.entries:
            if any(live_reference(r,entry) for r in rows):entry['idle_since']=now
            elif not live_only and entry['sandbox_id'] not in pending:
                entry.setdefault('idle_since',now)  # Legacy entries start a full grace period.
        self.write('sandbox_pool',self.entries)

    @recording.pool_operation
    def assigned(self, entry):
        # Called with the task's provisioning reservation in the same ledger
        # checkpoint, before CMA creation. Replaying that creation adds nothing.
        if self.memory:self.memory.assigned(entry)
        entry['agents_placed']+=1
        self.write('sandbox_pool',self.entries)

    def rotate_empty(self, entry, rows, now):
        """Retire an empty surplus Sandbox only once its whole group has been idle.

        Each configured group keeps its last healthy Sandbox continuously.
        Ordinary retirement (idle or paused) of a surplus Sandbox waits until
        the group has had no work for the idle period; running Agents are
        never stopped. Corrupt, stalled, failed and removed-group Sandboxes
        follow their own paths.
        """
        if any(live_reference(r,entry) for r in rows):return False
        group = entry.get('group') if self.kind_groups else None
        if group is not None and not self.group_limits.get(group):
            self.failed_entry(entry['sandbox_id'], entry.get('workspace_id'), rotated='group-removed')
            return True
        if self.last_healthy(entry):return False
        if self.busy(group, rows):
            entry['idle_since']=now  # The group's idle period restarts.
            return False
        # Keep usable capacity across empty ticks while the account cannot
        # create a replacement.
        if (entry.get('state') == 'active' and not entry.get('intent') and
                self.capacity_blocked(rows, group)):
            return False
        reason=('paused' if entry.get('state')=='paused' else
                'idle' if entry.get('state') in {'active','pausing'} else None)
        if not reason or now-entry['idle_since']<self.idle_seconds:return False
        self.failed_entry(entry['sandbox_id'],entry.get('workspace_id'),rotated=reason)
        return True

    def last_healthy(self, entry):
        """Whether entry is the Sandbox its configured group keeps continuously.

        The pipeline is continuous (owner decision 2026-11-26), so idleness, an
        empty queue or a pause never retires a group's last healthy Sandbox.
        The group keeps its first healthy Sandbox. A peer counts only once this
        pass has observed it healthy: its saved state may predate a failure
        found later in the same pass. Without configured groups nothing is kept.
        """
        if not self.group_limits:return False
        for peer in self.entries:
            if peer is entry:return True
            if (peer.get('group')==entry.get('group') and peer.get('state') in HEALTHY and
                    (self.observed.get(peer['sandbox_id']) or {}).get('status') in HEALTHY):
                return False
        return True

    def busy(self, group, rows):
        """Whether the group has work, whatever the admission switches say.

        Any queued, provisioning, admitting or running row of the group counts,
        including a creation still waiting for its first Workspace, and so does
        a pending review. The coordinator pause, kind enablement and the hosted
        review switch govern admission only; they never make a group idle.
        Placement can fall behind for longer than the idle grace (2026-11-23: the
        advance stage ran out of tick budget). Once the quota evidence expired,
        the notes group's only Sandbox was rotated 'idle' beside 258 queued
        tasks and the account could not create a replacement.
        """
        mine=[r for r in rows if not local_queued(r,self.kind_groups) and self.sandbox_group(r)==group]
        if any(r['state']=='queued' or r['state'] in ACTIVE for r in mine):return True
        from .control import workflow
        from .independent_review import effect_started, pending_effect
        from .tasks import reviewable, review_current, matches_workflow
        current_hashes = {}
        def review_pending(row):
            if reviewable(row):return not effect_started(row, self.ledger.tasks)
            if not pending_effect(row, self.ledger.tasks) or not review_current(row, row['request']['workflow_hash']):
                return False
            kind = row['kind']
            if kind not in current_hashes:current_hashes[kind] = workflow(kind)
            return not matches_workflow(row, current_hashes[kind])
        return any(review_pending(r) for r in mine)

    def cleanup_entry(self, cma, entry, status, rows, now):
        sandbox_id=entry['sandbox_id']
        cleanup=entry.get('cleanup') or {}
        # Rotation and stalled runtimes use the same durable retirement path
        # as failed/corrupt Sandboxes, even while CMA still reports active.
        # A failed/rotated cleanup entry may already have sent Sandbox DELETE;
        # CMA then reports `retiring` while the old Agent inventory is still
        # present. Reconcile that inventory again. `cleanup_error` is a stale
        # read/transport marker, not proof that retirement is in flight.
        requests=entry.get('cleanup_intent',{}).get('agent_requests')
        unresolved_agents=bool(requests) or any(not a.get('deleted') for a in cleanup.get('agent_cleanup',[]))
        dead=((status=='retired' and unresolved_agents) or status=='failed' or (bool(entry.get('corrupt')) and status=='active') or
               ((bool(entry.get('stalled')) or bool(entry.get('rotated'))) and
                status not in {'retired'}) or
               (entry in self.failed and entry.get('state') in {'failed','retiring'} and
                status not in {'retired'}))
        if dead and not any(live_reference(r,entry) for r in rows):
            if entry.get('lifecycle_stall') and status!='retired' and not entry['lifecycle_stall']['retire_allowed']:return
            with unit(self.ledger,'pool-health',sandbox_id) as ready:
                if not ready:
                    check_health_io()
                    return
                check_health_io()
                entry.setdefault('cleanup_intent',{'key':'outreach-pool-retire-'+sandbox_id})
                self.write('sandbox_pool_cleanup',self.failed)
                key=entry['cleanup_intent']['key']+('-ack-'+entry['operator_check_acknowledged']
                    if entry.get('operator_check_acknowledged') else '')
                health_checkpoint(cma_journal.checkpoint,self.ledger,'pool-retire',key,sandbox_id=sandbox_id)
                budget=self.agent_cleanup_remaining
                previous=deepcopy(cleanup)
                if requests:
                    previous=sandbox_lifecycle.native('resume-agent-requests',cleanup=previous,requests=requests)
                if entry.get('lifecycle_stall'):previous['require_retire_action']=True
                result=cma.retire_sandbox(None,sandbox_id,key,
                    previous,dead_ok=True,
                    finished=ledger_agents(rows),max_agent_deletions=budget,
                    sweep_owned=True,task_ids={r['id'] for r in rows},now=now)
                check_health_io()
                entry['cleanup']=result
                entry['cleanup_intent'].pop('agent_requests',None)
                if entry['cleanup'].get('sandbox_transport_error'):
                    detail=entry['cleanup']['sandbox_transport_error'].get('error','transport failure')
                    self.errors.append({'sandbox_id':sandbox_id,'error':str(detail)[:300]})
                    self.write('sandbox_pool_errors',self.errors)
                processed=entry['cleanup'].pop('_agent_deletions',None)
                if processed is None:
                    processed=min(budget,len(entry['cleanup'].get('agent_cleanup',[])))
                self.agent_cleanup_remaining=max(0,self.agent_cleanup_remaining-int(processed or 0))
                entry['cleanup'].setdefault('agent_sweep_version',AGENT_SWEEP_VERSION)
                entry['cleanup_checked_at']=now
                entry.pop('cleanup_error',None)
                if entry['cleanup'].get('operator_check'):
                    entry['operator_check']=entry['cleanup']['operator_check']
                    checks=self.read('sandbox_pool_operator_checks') or []
                    checks=[item for item in checks if item.get('sandbox_id')!=sandbox_id or
                            item.get('check',{}).get('kind')=='cma-sandbox-replacement']
                    checks.append({'sandbox_id':sandbox_id,'check':entry['operator_check']})
                    self.write('sandbox_pool_operator_checks',checks)
                else:
                    entry.pop('operator_check',None)
                    checks=self.read('sandbox_pool_operator_checks') or []
                    checks=[item for item in checks if item.get('sandbox_id')!=sandbox_id or
                            item.get('check',{}).get('kind')=='cma-sandbox-replacement']
                    self.write('sandbox_pool_operator_checks',checks)
        elif status not in {'failed','retiring'} and not dead and not cleanup.get('operator_check'):
            self.write('sandbox_retired_'+sandbox_id,entry)
            self.failed.remove(entry)

    def error(self, sandbox_id, exc):
        self.errors.append({'sandbox_id':sandbox_id,'error':type(exc).__name__+': '+str(exc)[:300]})
        self.write('sandbox_pool_errors',self.errors)

    @recording.pool_operation
    def health(self, cma, *, rows=None):
        self.available.clear();self.observed.clear();self.errors=[]
        self.agent_cleanup_remaining=AGENT_CLEANUP_PER_TICK
        rows=self.ledger.tasks.all() if rows is None else rows
        budget=PoolHealthIO(self.ledger,getattr(self,'lifecycle_config',None))
        old_errors=self.read('sandbox_pool_errors') if budget.tick else []
        # Local work restarts the idle grace even if the first unit is denied.
        # A later CMA timeout must roll back only provider-dependent changes.
        self.observe_live(rows,live_only=budget.tick is not None)
        # Failed entries remain on a cleanup list until their last Agent retires
        # and Sandbox retirement is observed. This also replays a lost DELETE.
        entries={e['sandbox_id']:e for e in [*self.entries,*self.failed]}
        now=self.ledger.tasks.clock()
        for sandbox_id,entry in units(self.ledger,'pool-health',entries.items(),key=lambda r:r[0],timed=False):
            cleanup=entry.get('cleanup') or {}
            if (entry in self.failed and (entry.get('operator_check') or cleanup.get('operator_check'))
                    and now-entry.get('cleanup_checked_at',0)<RETAINED_RECHECK_SECONDS):
                # An operator check is an explicit pause between slow health
                # rechecks. Keep the retired or foreign-work entry visible;
                # the signed acknowledgement can clear it immediately.
                continue
            if (entry in self.failed and cleanup.get('reason') and not cleanup.get('sandbox_retired')
                    and not cleanup.get('owned_agents_pending') and not cleanup.get('operator_check')
                    and not cleanup.get('sandbox_delete_requested')
                    and not cleanup.get('agent_inventory_pending')
                    and cleanup.get('agent_sweep_version')==AGENT_SWEEP_VERSION
                    and not entry.get('cleanup_error')
                    and now-entry.get('cleanup_checked_at',0)<RETAINED_RECHECK_SECONDS):
                continue
            with budget.unit(sandbox_id) as ready:
                if not ready:continue
                if budget.tick:
                    before=deepcopy(entry)
                    active,failed=self.entries.copy(),self.failed.copy()
                    replacements=self.ledger.tasks.db.execute(
                        "SELECT payload FROM pipeline_state WHERE key='sandbox_pool_replacements'").fetchone()
                self._health_entry(cma,entry,rows,now,bounded=budget.tick is not None)
            if budget.tick and budget.timed_out:
                if budget.write_started:
                    # A keyed effect may already be in flight. Keep its saved
                    # reservation out of admission and never infer its outcome.
                    self.agent_cleanup_remaining=0
                    if budget.agent_requests:
                        entry['cleanup_intent'].setdefault('agent_requests',{}).update(budget.agent_requests)
                    # The final snapshot reads SQLite. Persist the handles
                    # before another unit can abort the pass.
                    self.write('sandbox_pool',self.entries)
                    self.write('sandbox_pool_cleanup',self.failed)
                elif entry!=before or self.entries!=active or self.failed!=failed:
                    # A stalled read writes nothing. Avoid journalling another
                    # copy of the entire pool for every unanswered GET.
                    replacement=entry in self.failed and entry in active and entry.get('lifecycle_stall',{}).get('broken')
                    entry.clear();entry.update(before)
                    self.entries[:],self.failed[:]=active,failed
                    if replacement and replacements:
                        self.ledger.tasks.db.execute(
                            "UPDATE pipeline_state SET payload=? WHERE key='sandbox_pool_replacements'",
                            (replacements[0],))
                    elif replacement:
                        self.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key='sandbox_pool_replacements'")
                    self.write('sandbox_pool',self.entries)
                    self.write('sandbox_pool_cleanup',self.failed)
        self.write('sandbox_pool',self.entries)
        self.write('sandbox_pool_cleanup',self.failed)
        if budget.tick:
            # Sample before later pause/revive transitions share this lane.
            deferred=budget.tick.pending.get('pool-health',[])
            self.errors.extend(e for e in old_errors if e['sandbox_id'] in deferred)
        self.write('sandbox_pool_errors',self.errors)
        if budget.tick:
            streaks=self.read('sandbox_pool_health_streaks')
            if deferred or streaks:
                checks=self.read('sandbox_pool_operator_checks')
                update=sandbox_lifecycle.native('health-deferrals',deferred=deferred,
                                                streaks=streaks,checks=checks)
                self.write('sandbox_pool_health_streaks',update['streaks'])
                if update['checks']!=checks:self.write('sandbox_pool_operator_checks',update['checks'])
                if update['diagnostic']:journal_diagnostic(update['diagnostic'])
        if self.memory and not budget.tick:self.memory.observe(self.entries,cma,rows,self.observed)
        # This debounced progress save is optional. The coordinator's forced
        # final checkpoint runs outside the health I/O window.
        with budget.unit() as ready:
            if ready:health_checkpoint(self.ledger.save)

    def _health_entry(self, cma, entry, rows, now, bounded):
        sandbox_id=entry['sandbox_id']
        status=None  # A failed GET must not reuse another Sandbox's observation.
        try:
            sandbox=health_request(cma.request,'/api/v1/sandboxes/'+sandbox_id)
            status=sandbox.get('status')
            observed=sandbox_lifecycle.observe(entry,sandbox,now,getattr(self,'lifecycle_config',{}))
            check_health_io()
            if bounded and entry in self.entries:
                observed.setdefault('idle_since',now)
            if observed is not entry:
                entry.clear();entry.update(observed)
            if entry in self.entries and entry.get('lifecycle_stall',{}).get('broken'):
                replacements=sandbox_lifecycle.native('replacement',
                    replacements=self.read('sandbox_pool_replacements'),entry=entry)
                check_health_io()
                self.write('sandbox_pool_replacements',replacements)
                entry=self.failed_entry(sandbox_id,entry.get('workspace_id'),
                                        stalled=entry['lifecycle_stall']['reason'])
            elif status in {'retired','retiring','failed'}:
                if status=='failed':entry=self.failed_entry(sandbox_id,entry.get('workspace_id'))
                else:self.drop(sandbox_id)
                self.write('sandbox_pool_cleanup',self.failed)
                if not bounded:self.ledger.save()
            elif entry in self.entries:
                self.observed[sandbox_id]=sandbox
                intent=entry.get('intent',{})
                if ((intent.get('action')=='pause' and status=='paused') or
                        (intent.get('action')=='revive' and status in {'active','paused'})):
                    # CMA can auto-pause again before our next tick sees active.
                    # A paused observation needs a fresh revive key either way.
                    entry.pop('intent')
                    intent={}
                entry['state']=('pausing' if intent['action']=='pause' else 'reviving') if intent else status
                if entry['state'] in HEALTHY:entry.pop('unhealthy_since',None)
                else:entry.setdefault('unhealthy_since',now)
                if (entry['state'] not in HEALTHY and not intent and
                        now-entry['unhealthy_since']>=RETIRE_STALLED_SECONDS and
                        not any(live_reference(r,entry) for r in rows)):
                    entry['stalled']=status
                    entry=self.failed_entry(sandbox_id,entry.get('workspace_id'))
                if entry in self.entries:self.rotate_empty(entry,rows,now)
                if entry in self.entries and status=='active' and not intent:
                    self.available.add(sandbox_id)
            if entry in self.failed:
                self.cleanup_entry(cma,entry,status,rows,now)
            elif bounded and self.memory and entry in self.entries:
                self.memory.observe([entry],cma,rows,{sandbox_id:sandbox})
        except Exception as exc:
            # An unavailable health read cannot justify replacement or reuse.
            self.available.discard(sandbox_id)
            self.observed.pop(sandbox_id,None)
            raise_health_timeout(exc)
            if entry in self.failed:
                cleanup=entry.get('cleanup')
                if not isinstance(cleanup,dict):cleanup={};entry['cleanup']=cleanup
                if status=='retiring' and not cleanup.get('sandbox_delete_error'):
                    cleanup['sandbox_delete_requested']=True
                entry['cleanup_error']=type(exc).__name__+': '+str(exc)[:300]
            self.error(sandbox_id,exc)

    @recording.pool_operation
    def transition(self, cma, entry, action):
        sandbox_id=entry['sandbox_id'];sandbox=self.observed[sandbox_id]
        if sandbox_id in self.attempted:return
        if sandbox.get('lifecycle',{}).get(action,{}).get('allowed') is False:return
        # A lost response is reconciled by health's GET before replaying the
        # original key. Never reverse an unfinished action or pause live work.
        intent=entry.get('intent')
        if intent and intent['action']!=action:return
        if action=='pause' and any(live_reference(r,entry) for r in self.ledger.tasks.all()):return
        # Share health's lane so next tick's reconciliation consumes deferred
        # lifecycle work even if the transition is no longer needed.
        with unit(self.ledger,'pool-health',sandbox_id,action) as ready:
            if not ready:return
            self.attempted.add(sandbox_id)
            if not intent:
                number=entry.get('lifecycle_sequence',0)+1
                entry['lifecycle_sequence']=number
                intent={'action':action,'key':f'outreach-pool-{action}-{sandbox_id}-{number}'}
                entry['intent']=intent
            entry['state']='pausing' if action=='pause' else 'reviving'
            self.available.discard(sandbox_id)
            self.write('sandbox_pool',self.entries)
            cma_journal.checkpoint(self.ledger,action,intent['key'],sandbox_id=sandbox_id)
            try:
                result=cma.request('/api/v1/sandboxes/'+sandbox_id+'/'+action,'POST',None,intent['key'])
                if action=='pause' and result.get('status')=='paused':
                    entry['state']='paused';entry.pop('intent')
                # A revive response can be a cached view: only a later GET may
                # open admission, even when this POST reports active.
            except Exception as exc:
                reason=str(exc)
                if getattr(exc,'code',None)==409:
                    if hasattr(exc,'read'):reason+=' '+exc.read().decode(errors='replace')
                    if any(code in reason for code in ('sandbox_lifecycle_busy','sandbox_not_active','sandbox_not_paused')):
                        # A definite refusal has no side effect. GET again next
                        # tick before a fresh numbered attempt; conflicts and
                        # uncertain failures retain the original intent/key.
                        entry.pop('intent');entry['state']=sandbox.get('status')
                self.error(sandbox_id,exc)
            else:
                if action=='revive':
                    try:self.wait_for_revive(cma,entry)
                    except Exception as exc:self.error(sandbox_id,exc)
            self.write('sandbox_pool',self.entries)
            self.ledger.save()

    def wait_for_revive(self,cma,entry):
        wait=min(60,getattr(self,'revive_wait_seconds',60))
        if not wait:return
        now,remaining=revive_poll_time(self.ledger)
        deadline=now+min(wait,remaining) if remaining is not None else now+wait
        while now<deadline and (remaining is None or remaining>0):
            # Bound the request and its retries by the poll/tick deadline too.
            from .tick import artifact_io_budget
            with artifact_io_budget(time.monotonic,time.monotonic()+min(
                    max(0,deadline-now),remaining if remaining is not None else wait)):
                sandbox=cma.request('/api/v1/sandboxes/'+entry['sandbox_id'])
            self.observed[entry['sandbox_id']]=sandbox
            if sandbox.get('status')=='active':
                entry.pop('intent',None);entry['state']='active'
                self.available.add(entry['sandbox_id'])
                return
            now,remaining=revive_poll_time(self.ledger)
            if now+5>=deadline or (remaining is not None and remaining<=5):break
            revive_poll_sleep(5)
            now,remaining=revive_poll_time(self.ledger)

    @recording.pool_operation
    def idle(self, cma, *, rows=None):
        rows=self.ledger.tasks.all() if rows is None else rows
        self.observe_live(rows)
        now=self.ledger.tasks.clock()
        for entry in list(self.entries):
            sandbox_id=entry['sandbox_id'];sandbox=self.observed.get(sandbox_id)
            if sandbox and self.rotate_empty(entry,rows,now):
                try:self.cleanup_entry(cma,entry,sandbox.get('status'),rows,now)
                except Exception as exc:
                    entry['cleanup_error']=type(exc).__name__+': '+str(exc)[:300]
                    self.error(sandbox_id,exc)
        self.write('sandbox_pool',self.entries)  # Restarted group idle periods.
        self.write('sandbox_pool_cleanup',self.failed)
        self.ledger.save()

    def report_agents(self, rows):
        from .sandbox_memory import report_pool_agents
        report_pool_agents(rows, self.entries)

    def load(self, entry, rows):
        if self.memory or getattr(self,'group_hosts',{}) or getattr(self,'group_caps',{}):
            from .sandbox_memory import live_agents
            return live_agents(rows, entry)
        return sum(live_reference(row, entry) for row in rows)

    def admission_limit(self, entry, rows):
        from .independent_review import runs, live
        occupied=sum(any(live(run) and references(run,entry) for run in runs(row)) for row in rows)
        limit = self.memory.admission_limit(entry, rows) if self.memory else self.agents_per_sandbox
        return min(limit, limit-self.reserve_review_slots+occupied)

    @recording.pool_operation
    def slot(self, row=None, *, cma=None, rows=None):
        if local_queued(row, self.kind_groups):return False, None
        rows=self.ledger.tasks.all() if rows is None else rows
        if self.memory:self.memory.observe(self.entries,cma,rows,self.observed)
        allowed,entry,sleeping=self.slot_decision(row,rows)
        if sleeping and cma is not None and self.observed[sleeping['sandbox_id']].get('status')=='paused':
            self.transition(cma,sleeping,'revive')
            allowed,entry,_=self.slot_decision(row,rows)
        return allowed,entry

    def can_admit(self, row, rows):
        """Read health's slot decision without observation, revival or creation."""
        return self.slot_decision(row,rows)[0]

    def slot_decision(self, row, rows):
        if local_queued(row, self.kind_groups):return False, None, None
        group = self.group(row)
        if self.group_limits and group not in self.group_limits:
            return False, None, None
        host = self.host_group(group)
        entries = [e for e in self.entries if e.get('group') == host] if self.group_limits else self.entries
        # Every healthy Sandbox admits up to its limit, however many Agents it
        # has already hosted.
        candidates=[(self.load(entry,rows),index,entry)
                    for index,entry in enumerate(entries)
                    if entry['sandbox_id'] in self.available]
        candidates=[candidate for candidate in candidates if candidate[0]<self.admission_limit(candidate[2],rows)
                    and self.group_room(group,candidate[2],rows)]
        if candidates:
            return True,min(candidates,key=lambda candidate:candidate[:2])[2],None
        # Only a pending first Workspace in this group serializes its creation.
        pending = [r for r in rows if self.creation_waiting(r)]
        waiting = any(self.sandbox_group(r) == host for r in pending)
        can_create = (not waiting and len(entries) < self.group_limits.get(host, self.max_sandboxes)
                      and self.can_create_within_pool(entries, rows, pending))
        replacements=self.read('sandbox_pool_replacements')
        if can_create and replacements:
            can_create=sandbox_lifecycle.native('create-due', replacements=replacements,
                                                group=host,now=self.ledger.tasks.clock())
        for entry in entries:
            if (entry['sandbox_id'] in self.observed and
                    self.load(entry,rows)<self.admission_limit(entry,rows) and
                    self.group_room(group,entry,rows) and
                    entry.get('state') in {'paused','pausing','reviving'}):
                return False,None,entry  # Sleeping/in-flight capacity reserves its place in the pool.
        return can_create, None, None

    def can_create_within_pool(self, entries, rows, pending):
        now=self.ledger.tasks.clock()
        if any(e['sandbox_id'] not in self.observed or
               (e.get('state') not in HEALTHY and now-e.get('unhealthy_since',now)<STALLED_SECONDS)
               for e in entries):
            return False
        # Legacy one-task Sandboxes still count against the same quota until
        # their tasks finish and retire them.
        pooled={e['sandbox_id'] for e in [*self.entries,*self.failed]}
        legacy={r['data']['owned_sandbox_id'] for r in rows
                if r['data'].get('owned_sandbox_id') and r['data']['owned_sandbox_id'] not in pooled
                and not r['data'].get('pool_sandbox_id')
                and not r['data'].get('cleanup',{}).get('sandbox_retired')
                and (r['state'] in ACTIVE or (r['data'].get('agent_id') and not r['data'].get('cleanup',{}).get('deleted')))}
        # A pending first Workspace in another group can consume a global
        # reservation, without serializing this group's Workspace creation.
        active_ids = {e['sandbox_id'] for e in self.entries}
        creating = sum(r['data'].get('sandbox_id') not in active_ids for r in pending)
        return len(self.entries) + len(legacy) + creating < self.max_sandboxes

    @recording.pool_operation
    def remember(self, sandbox_id, workspace_id, row):
        entry={'sandbox_id':sandbox_id,'workspace_id':workspace_id,'created_by_task':row['id'],
               'state':'active','idle_since':self.ledger.tasks.clock(),'agents_placed':1}
        group = self.sandbox_group(row)
        if self.group_limits or group:
            entry['group'] = group or next(name for name,limit in self.group_limits.items() if limit)
        if not any(e['sandbox_id']==sandbox_id for e in self.entries):
            if self.memory:self.memory.assigned(entry)
            self.entries.append(entry)
            self.write('sandbox_pool',self.entries)
            if row['data'].get('create_key'):
                cma_journal.checkpoint(self.ledger,'pool-owner',row['data']['create_key'],row,sandbox_id=sandbox_id)
            else:
                self.ledger.save(force=True)
        self.available.add(sandbox_id)
        self.observed[sandbox_id]={'status':'active'}

    def owned_sandbox(self, data):
        owned=data.get('owned_sandbox_id')
        if data.get('pool_sandbox_id') or any(e['sandbox_id']==owned for e in self.entries):
            return None
        return owned
