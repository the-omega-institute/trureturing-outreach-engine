"""Mechanical SQLite/evidence adapter to Rust's owner-draft policy."""
from collections import defaultdict, deque
import json
import sys
from urllib.error import HTTPError
from .note_chain import call_native
from .queue import canonical, digest, require
from . import recheck

RECOVERY_LIMIT = 4
RECOVERY_LANE = 'held-owner-draft'
RECEIPT_READ_LIMIT = 8
INPUT_BOUND = 32 * 1024 * 1024
PREFIX = 'A newer incoming message from '
CLAIM_PREFIX = 'A newer incoming message claimed by task '
SUFFIX = ' in another conversation requires a new reply/review'


def _request(operation, evidence):
    return {'schema': 'outreach.owner-drafts.v1', 'operation': operation, **evidence}


def native(operation, *args, **evidence):
    return call_native(_request(operation, evidence), *args,
                       program='outreach-creation-recovery', label='Owner-draft', input_bound=INPUT_BOUND)


class MailboxUnavailable(RuntimeError):
    pass


def _observe_close(mailbox, remote_id, internet_id):
    if mailbox is None:
        raise MailboxUnavailable('Owner-draft mailbox read failed')
    try:
        owner = mailbox.verify_owner()
        sent = mailbox.sent_message_by_internet_id(internet_id)
        try:
            draft = mailbox.message(remote_id)
        except HTTPError as exc:
            if exc.code != 404:
                raise
            absent = True
        else:
            folder = mailbox.drafts_folder_id()
            require(folder and draft['parentFolderId'] and draft['id'] == remote_id,
                    'Incomplete draft observation')
            absent = draft['parentFolderId'] != folder
        fields = ('internetMessageId','sentDateTime','isDraft','from','conversationId','toRecipients','ccRecipients')
        return {'owner': owner, 'absent': absent,
                'sent': {k: sent[k] for k in fields if k in sent} if sent is not None else None}
    except Exception as exc:
        raise MailboxUnavailable('Owner-draft mailbox read failed: ' + type(exc).__name__) from exc


def _close_history(tasks, task_id, remote_id, revision):
    """Project only ledger identities and times for the native close policy."""
    from .draft_status import inventory

    history = {}
    observations = inventory(tasks)
    observation = observations.get(task_id) if isinstance(observations, dict) else None
    if isinstance(observation, dict):
        history['draft_observation'] = {k: observation.get(k) for k in ('remote_id', 'draft_saved_at')}
    tables = {r[0] for r in tasks.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if 'attempts' in tables:
        history['attempts'] = [dict(r) for r in tasks.db.execute(
            'SELECT item,key FROM attempts WHERE item=?', (task_id,))]
    if 'events' in tables:
        history['events'] = [{**dict(r), 'data': json.loads(r['data'])} for r in tasks.db.execute("""
            SELECT item,action,at,json_object('key',json_extract(data,'$.key'),
                   'draft_id',json_extract(data,'$.draft_id')) AS data
            FROM events WHERE item=? AND action IN ('send-call','send-aborted') AND json_valid(data)
            ORDER BY seq
        """, (task_id,))]
    history['task_events'] = [{**dict(r), 'data': {'draft_receipt': {'remote_id': remote_id}}}
                              for r in tasks.db.execute("""
        SELECT id,revision,at FROM task_events
        WHERE id=? AND revision<=? AND json_extract(data,'$.draft_receipt.remote_id')=?
        ORDER BY revision,seq LIMIT 1
    """, (task_id, revision, remote_id))]
    return history


def close(tasks, value, secret, mailbox):
    """Read only after authorization, then bind the observations to the same revision."""
    require(isinstance(value, dict) and isinstance(value.get('task_id'), str), 'Invalid owner-draft close request')
    event = digest(value)

    def plan(**observations):
        seen = tasks.db.execute('SELECT 1 FROM control_events WHERE id=?', (event,)).fetchone()
        row = tasks.get(value['task_id'])
        result = native('close', envelope=value, key=secret, row=row, seen=bool(seen), **observations)
        require('error' not in result, result.get('error'))
        return row, result

    _, target = plan()
    if target.get('replay'):
        return
    observed = _observe_close(mailbox, target['remote_id'], target['internet_id'])
    with tasks.tx():
        if target['needs_history']:
            observed.update(_close_history(tasks, value['task_id'], target['remote_id'], value['revision']))
        row, result = plan(observed=observed, now=tasks.clock())
        if result.get('replay'):
            return
        require(result['state'] == 'superseded' and set(result['edit']) == {'superseded_by','owner_draft_close'},
                'Invalid owner-draft close edit')
        tasks._update(row['id'], row['revision'], result['state'], {**row['data'], **result['edit']})
        tasks.db.execute('INSERT INTO control_events VALUES(?,?)', (event, canonical(value)))


def context_rows(tasks, kind='reply'):
    # Filter in SQLite before decoding, hashing or serializing task payloads.
    rows = tasks.db.execute("""
        SELECT json_extract(data,'$.draft_receipt') AS receipt,
               COALESCE(NULLIF(json_extract(data,'$.packet_override'),'{}'),
                        json_extract(data,'$.result.packet')) AS packet
        FROM tasks WHERE kind=? AND state='owner-draft'
          AND json_type(data,'$.draft_receipt.remote_id')='text'
          AND json_extract(data,'$.draft_receipt.remote_id')<>''
          AND json_type(data,'$.draft_receipt.conversationId')='text'
          AND json_extract(data,'$.draft_receipt.conversationId')<>''
          AND COALESCE(json_extract(data,'$.sent_receipt'),0) IN (0,'', '{}','[]')
          AND COALESCE(json_extract(data,'$.stale_draft_conflict'),0) IN (0,'', '{}','[]')
        ORDER BY rowid
    """, (kind,))
    result = []
    for row in rows:
        receipt, packet = json.loads(row['receipt']), json.loads(row['packet'] or 'null')
        if not isinstance(packet, dict):
            continue
        result.append({'receipt': {k: receipt[k] for k in
            ('remote_id','conversationId','content_hash','saved_at','createdDateTime','sentDateTime') if k in receipt},
            'packet_hash': digest(packet), 'sender': packet.get('sender'),
            'recipients': sorted({a.strip().casefold() for a in packet.get('to', []) + packet.get('cc', []) if a.strip()})})
    return result


def _inbound_targets(tasks):
    """Index all open claimants, including ones outside a snapshot's batch."""
    from .thread_staging import INBOUND_STATES, inbound_tasks, normalize_message_id

    def field(key):
        return f"""CASE WHEN json_type(data,'$.thread_inputs.{key}') IS NOT NULL
                    THEN json_extract(data,'$.thread_inputs.{key}')
                    ELSE json_extract(request,'$.inputs.{key}') END"""

    targets = tasks.db.execute(f"""
        SELECT id,kind,state,
          json_object('workflow_hash',json_extract(request,'$.workflow_hash'),
              'owner',json_extract(request,'$.owner'),'inputs',json_object(
              'thread_id',{field('thread_id')},'latest_inbound_message_id',{field('latest_inbound_message_id')},
              'reply_source_direction',{field('reply_source_direction')},
              'thread_record',CASE WHEN json_type(request,'$.inputs.thread_record')='object' THEN
                  json_object('id',json_extract(request,'$.inputs.thread_record.id'),
                    'correspondent',json_object('email',
                      json_extract(request,'$.inputs.thread_record.correspondent.email')),
                    'co_correspondents',json((SELECT json_group_array(json_object('email',json_extract(c.value,'$.email')))
                      FROM json_each(request,'$.inputs.thread_record.co_correspondents') AS c WHERE c.type='object'
                      AND json_type(request,'$.inputs.thread_record.co_correspondents')='array')),
                    'mail_match',json_object('emails',json_extract(request,'$.inputs.thread_record.mail_match.emails')))
                  END,
              'thread_ref',json_object('thread_id',json_extract(request,'$.inputs.thread_ref.thread_id'),
                  'internetMessageIds',
                  json_extract(request,'$.inputs.thread_ref.internetMessageIds')))) AS request,
          '{{}}' AS data
        FROM tasks WHERE kind='reply' ORDER BY rowid DESC
    """)
    projected, decisions, history = set(), set(), set()
    open_ids, rows = defaultdict(list), deque()
    for position, target in enumerate(targets):
        row = tasks._decode(target)
        inputs = row['request']['inputs']
        unfinished = row['state'] in INBOUND_STATES
        resolved = isinstance(inputs['thread_id'], str) and inputs['thread_id'].strip()
        # Index even hydrated and terminal replacements that have no message
        # to project. Registry IDs and Graph thread IDs are separate domains.
        owner = row['request']['owner']
        registry = inputs['thread_ref']['thread_id'] or (inputs['thread_record'] or {}).get('id')
        newest = True
        if all(isinstance(v, str) and v.strip() for v in (owner, registry)):
            newest = (owner, registry) not in history
            history.add((owner, registry))
        historical = (not resolved and inputs['thread_record'] is not None
                      and (unfinished or (row['state'] == 'failed' and newest)))
        if not historical:
            inputs.pop('thread_record')
            inputs['thread_ref'].pop('thread_id')
            row['request'].pop('owner')
        if row['state'] != 'no-reply':
            row['request'].pop('workflow_hash')
        if unfinished:
            ids = set(inbound_tasks([row]))
            if not historical and not inputs['thread_ref']['internetMessageIds']:
                inputs.pop('thread_ref')
            for identity in ids:
                open_ids[identity].append((position, row))
        else:
            latest = normalize_message_id(inputs['latest_inbound_message_id'])
            ids = {latest} if latest else set()
            if row['state'] == 'failed' and not resolved:
                refs = inputs['thread_ref']['internetMessageIds']
                if isinstance(refs, list):
                    ids.update(filter(None, map(normalize_message_id, refs)))
            else:
                inputs.pop('thread_ref')
        # Keep one reviewed target even behind a restage so Rust can attribute
        # the withheld release. Never load all obsolete reports for the ID.
        decision = row['state'] == 'no-reply' and not ids <= decisions
        if decision:
            decisions.update(ids)
        # Keep open rows in physical order too. An older duplicate can
        # exclude a snapshot even if the newer claimant is superseded.
        if ids <= projected and not historical and not decision and not (unfinished and ids):
            continue
        projected.update(ids)
        rows.append(row)
    return rows, open_ids


def _target_field(key, suffix=''):
    """Match newer_reply's hydrated, frozen and packet precedence, including explicit nulls."""
    return f"""CASE WHEN json_type(data,'$.thread_inputs.{key}') IS NOT NULL
                    THEN json_extract(data,'$.thread_inputs.{key}{suffix}')
               WHEN json_type(request,'$.inputs.{key}') IS NOT NULL
                    THEN json_extract(request,'$.inputs.{key}{suffix}')
               WHEN json_type(data,'$.packet_override')='object'
                    AND json_extract(data,'$.packet_override')<>'{{}}'
                    THEN json_extract(data,'$.packet_override.{key}{suffix}')
               ELSE json_extract(data,'$.result.packet.{key}{suffix}') END"""


def _target_observation():
    return f"""json_object('message_id',{_target_field('mailbox_observation', '.message_id')},
                          'at',{_target_field('mailbox_observation', '.at')})"""


def _inbound_rows(tasks, targets):
    # Project only the binding fields and message metadata. Hash the original
    # result before trimming it, even if a single report exceeds the wire bound.
    evidence = f"""
        SELECT json_extract(data,'$.result') AS result,
          {_target_observation()} AS observation,
          json_object('review',json_object(
              'verdict',json_extract(data,'$.review.verdict'),
              'binding',json_object('task_id',json_extract(data,'$.review.binding.task_id'),
                  'workflow_hash',json_extract(data,'$.review.binding.workflow_hash'),
                  'result_hash',json_extract(data,'$.review.binding.result_hash')),
              'rebind_workflow_hash',json_extract(data,'$.review.rebind_workflow_hash')),
              'workflow_binding',json_object('workflow_hash',json_extract(data,'$.workflow_binding.workflow_hash'),
                  'legacy_hash',json_extract(data,'$.workflow_binding.legacy_hash'))) AS binding,
          (SELECT json_group_array(json_object(
              'internetMessageId',json_extract(m.value,'$.internetMessageId'),
              'conversationId',json_extract(m.value,'$.conversationId'),
              'receivedDateTime',json_extract(m.value,'$.receivedDateTime'),
              'sentDateTime',json_extract(m.value,'$.sentDateTime'),
              'from',json_object('emailAddress',json_object('address',json_extract(m.value,'$.from.emailAddress.address'))),
              'isDraft',json_extract(m.value,'$.isDraft'),'folder',json_extract(m.value,'$.folder')))
           FROM json_each(CASE
             WHEN json_type(data,'$.thread_inputs.thread')='array' THEN json_extract(data,'$.thread_inputs.thread')
             WHEN json_type(data,'$.thread_inputs.thread') IS NULL AND json_type(request,'$.inputs.thread')='array'
             THEN json_extract(request,'$.inputs.thread') ELSE '[]' END) AS m WHERE m.type='object') AS thread
        FROM tasks WHERE id=? AND json_extract(data,'$.result.outcome')='no-reply'
    """
    # Do not retain projected snapshots from already processed batches.
    while targets:
        row = targets.popleft()
        if row['state'] == 'no-reply':
            record = tasks.db.execute(evidence, (row['id'],)).fetchone()
            if record:
                result = json.loads(record['result'])
                row['result_digest'] = digest(result)
                row['data'] = {**json.loads(record['binding']), 'result': {'outcome': result['outcome']}}
                row['request']['inputs']['thread'] = json.loads(record['thread'])
                observation = json.loads(record['observation'])
                if observation['message_id']:
                    row['request']['inputs']['mailbox_observation'] = observation
        yield row


def _inbound_batches(tasks, targets):
    # Reserve room for the envelope and repeated newer or open IDs.
    rows, size = [], 0
    for row in _inbound_rows(tasks, targets):
        cost = len(json.dumps(row, ensure_ascii=True)) + 1
        if rows and size + cost > INPUT_BOUND // 2:
            yield rows
            rows, size = [], 0
        rows.append(row)
        size += cost
    if rows:
        yield rows


def _open_evidence(tasks, row):
    """Supply newer_reply's fallback target without copying a packet or thread body."""
    if row['data']:
        return
    # The selected message can be absent from the later snapshot when a
    # staged task claims several IDs. Preserve its own dated evidence too.
    target = tasks.db.execute(f"""
        WITH target AS (SELECT {_target_field('thread_id')} AS conversation,
            {_target_field('latest_inbound_message_id')} AS latest, {_target_field('thread')} AS messages,
            {_target_field('reply_source_direction')} AS direction,
            {_target_field('converted_firstcontact')} IS NOT NULL AS converted,
            {_target_observation()} AS observation FROM tasks WHERE id=?)
        SELECT json_object('thread_id',conversation,'latest_inbound_message_id',latest,
            'reply_source_direction',direction,'converted_firstcontact',CASE WHEN converted THEN 1 END,
            'mailbox_observation',CASE WHEN json_extract(observation,'$.message_id') IS NOT NULL
                THEN json(observation) END,
            'thread',json((SELECT json_group_array(json_object(
                'internetMessageId',latest,'conversationId',conversation,
                'receivedDateTime',json_extract(m.value,'$.receivedDateTime'),
                'sentDateTime',json_extract(m.value,'$.sentDateTime'),'isDraft',json_extract(m.value,'$.isDraft')))
                FROM json_each(messages) AS m WHERE m.type='object'
                AND json_extract(m.value,'$.internetMessageId')=latest
                AND json_extract(m.value,'$.conversationId')=conversation)))
        FROM target
    """, (row['id'],)).fetchone()
    # Keep packet-only fields out of the effective input IDs used for claims.
    inputs = row['request']['inputs']
    for key in ('thread_id', 'latest_inbound_message_id', 'reply_source_direction'):
        if inputs.get(key) is None:
            inputs.pop(key, None)
    row['data']['packet_override'] = {k: v for k, v in json.loads(target[0]).items()
                                      if k not in inputs and v not in (None, [])}


def _inbound_results(tasks, rows, workflow, open_ids, claimed):
    """Repeat only the claims that can affect this batch of reviews."""
    from .thread_staging import normalize_message_id
    candidates, snapshots = set(), set()
    for row in rows:
        if row['state'] == 'no-reply' and row['data']:
            inputs = row['request']['inputs']
            latest = normalize_message_id(inputs['latest_inbound_message_id'])
            candidates.add(latest)
            snapshots.update({normalize_message_id(m['internetMessageId']) for m in inputs['thread']} - {latest})
    newer = {key: claimed[key] for key in claimed.keys() & (candidates | snapshots)}
    batch = {row['id'] for row in rows}
    extra = {}
    for identity in snapshots - newer.keys():
        for position, row in open_ids.get(identity, ()):
            _open_evidence(tasks, row)
            if row['id'] not in batch:
                # Only its original batch needs the owner and participants.
                inputs = row['request']['inputs'].copy()
                inputs.pop('thread_record', None)
                extra[position] = {**row, 'request': {'inputs': inputs}}
    remaining = deque(extra[key] for key in sorted(extra))
    operation = 'handled-inbound-batch'
    while True:
        evidence = dict(rows=rows[::-1], workflow=workflow, newer=newer.copy(), open=[])
        if remaining:
            budget = INPUT_BOUND - len(canonical(_request(operation, evidence)).encode())
            while remaining:
                cost = len(canonical(remaining[0]).encode()) + (1 if evidence['open'] else 0)
                if cost > budget:
                    break
                evidence['open'].append(remaining.popleft())
                budget -= cost
            if remaining and len(rows) > 1:
                for row in rows:
                    yield from _inbound_results(tasks, [row], workflow, open_ids, claimed)
                return
            require(evidence['open'], 'Owner-draft input exceeds bound')
        result = native(operation, **evidence)
        if not remaining:
            # Repeated inputs are not new claims in the ledger walk.
            for identity in newer:
                result['claimed'].pop(identity, None)
            yield result
            return
        # One snapshot can have more open claimants than fit in one call.
        # Keep Rust's vetoes local to that snapshot; older exact decisions
        # must still be evaluated in their original physical order.
        for messages in (result['blocked'] or {}).values():
            newer.update(messages)


def inbound_context(tasks, owner, recipients):
    """Run the same newest-first Rust walk across bounded SQLite projections."""
    from .control import workflow
    if not tasks.db.execute("SELECT 1 FROM tasks WHERE kind='reply' AND state='no-reply' LIMIT 1").fetchone():
        return {}
    current = workflow('reply')
    targets, open_ids = _inbound_targets(tasks)
    claimed, handled, blocked, unresolved = {}, {}, {}, {}
    fallback = None
    for rows in _inbound_batches(tasks, targets):
        for result in _inbound_results(tasks, rows, current, open_ids, claimed):
            for key, task in result['claimed'].items():
                claimed.setdefault(key, task)
            fallback = fallback or result['unaddressed_owners'].get(owner)
            for recipient in recipients.intersection(result['recipients']):
                unresolved.setdefault(recipient, result['recipients'][recipient])
            for thread, messages in result['handled'].items():
                handled.setdefault(thread, {}).update(messages)
            for thread, messages in (result['blocked'] or {}).items():
                blocked.setdefault(thread, {}).update(messages)
    context = {}
    if blocked:
        context['blocked_inbound'] = blocked
    if handled:
        context['handled_inbound'] = handled
        if fallback:
            for recipient in recipients:
                unresolved.setdefault(recipient, fallback)
        if unresolved:
            context['unresolved_reply_recipients'] = unresolved
    return context


def handled_inbound(tasks):
    """Message decisions alone, for comparison with the native full-ledger walk."""
    return inbound_context(tasks, None, set()).get('handled_inbound', {})


def recovery_binding(row):
    return {'revision': row['revision'], 'hold_reason': row['data']['hold_reason']}


def newer_elsewhere(reason):
    return reason.startswith((PREFIX, CLAIM_PREFIX)) and reason.endswith(SUFFIX)


def changed_claim(row, reason):
    old = row['data'].get('hold_reason', '')
    return (old != reason and newer_elsewhere(reason)
            and (reason.startswith(CLAIM_PREFIX) or old.startswith(CLAIM_PREFIX)))


def defer_held(tasks, row):
    reason = row['data'].get('hold_reason', '')
    if (row['kind']=='reply' and row['state']=='held'
            and row['data'].get('hold_kind')=='delivery-terminal'
            and newer_elsewhere(reason)):
        key = 'recheck:' + RECOVERY_LANE + ':' + row['id']
        saved = tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?', (key,)).fetchone()
        schedule_row = {'revision': row['revision'], 'data': {'hold_reason': reason}}
        value = native('defer', row=schedule_row, saved=json.loads(saved[0]) if saved else None, now=tasks.clock())
        tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)', (key, canonical(value)))


def clear_departed(tasks):
    tasks.db.execute("""DELETE FROM pipeline_state
        WHERE key GLOB 'recheck:held-owner-draft:*'
          AND NOT EXISTS (SELECT 1 FROM tasks WHERE state='held'
                         AND key='recheck:held-owner-draft:' || id)""")


def held_rows(tasks):
    return (tasks._decode(r) for r in tasks.db.execute("""
        SELECT rowid AS queue_order,* FROM tasks WHERE kind='reply' AND state='held'
          AND json_extract(data,'$.hold_kind')='delivery-terminal'
          AND (substr(json_extract(data,'$.hold_reason'),1,?)=?
               OR substr(json_extract(data,'$.hold_reason'),1,?)=?)
          AND substr(json_extract(data,'$.hold_reason'),-?)=? ORDER BY rowid
    """, (len(PREFIX), PREFIX, len(CLAIM_PREFIX), CLAIM_PREFIX, len(SUFFIX), SUFFIX)))


def peers(tasks):
    return [dict(r) for r in tasks.db.execute("""
        SELECT id,kind,state,
          COALESCE(NULLIF(CASE WHEN json_type(data,'$.thread_inputs.thread_id') IS NOT NULL
                     THEN json_extract(data,'$.thread_inputs.thread_id')
                     ELSE json_extract(request,'$.inputs.thread_id') END,''),
                   json_extract(data,'$.packet_override.thread_id'),
                   json_extract(data,'$.result.packet.thread_id')) AS thread_id,
          CASE WHEN json_type(data,'$.thread_inputs.automation_parent') IS NOT NULL
               THEN json_extract(data,'$.thread_inputs.automation_parent.task_id')
               ELSE json_extract(request,'$.inputs.automation_parent.task_id') END AS automation_parent
        FROM tasks ORDER BY rowid
    """)]


def select(tasks, config, rows):
    from .control import workflow
    ids = {r['id'] for r in rows}
    attempts = ([dict(a) for a in tasks.db.execute('SELECT item FROM attempts') if a['item'] in ids]
                if tasks.db.execute("SELECT 1 FROM sqlite_master WHERE name='attempts'").fetchone() else [])
    result=native('recover', rows=rows, config=config, workflows={'reply': workflow('reply')},
                  attempts=attempts, peers=peers(tasks))
    require(isinstance(result,dict) and isinstance(result.get('edits'),list)
            and isinstance(result.get('faults'),list),'Invalid owner-draft recovery selection')
    return result


def fault(task_id, error_type):
    # IDs are immutable task identifiers, not message content; escape controls.
    print('Owner-draft recovery ' + json.dumps(task_id, ensure_ascii=True) + ' ' + error_type,
          file=sys.stderr)


def recovery_listing(tasks, config):
    """Read-only eligibility inventory; fresh Graph coverage remains a live gate."""
    rows = list(held_rows(tasks))
    paused = bool(config.get('paused'))
    enabled = bool(config.get('kinds', {}).get('reply'))
    # Inspect policy candidates even when execution is disabled. This grants no
    # permit and never updates tasks, schedules, or the journal.
    inspection_config = {**config, 'paused': False, 'kinds': {**config.get('kinds', {}), 'reply': True}}
    edits=[]
    for start in range(0,len(rows),RECOVERY_LIMIT):
        result = select(tasks, inspection_config, rows[start:start+RECOVERY_LIMIT])
        edits.extend(result['edits'])
        for error in result['faults']:
            fault(error['id'], error['type'])
    selected = {e['id'] for e in edits}
    quarantined = {r[0] for r in tasks.db.execute(
        "SELECT json_extract(payload,'$.task_id') FROM pipeline_state WHERE key GLOB 'send-journal-quarantine:*'")}
    result = []
    for row in rows:
        quarantine = row['id'] in quarantined or bool(row['data'].get('send_journal_quarantine'))
        eligible = row['id'] in selected and not quarantine
        due = recheck.due(tasks, RECOVERY_LANE, row['id'], recovery_binding(row))
        result.append({'task_id': row['id'], 'revision': row['revision'], 'eligible': eligible,
                       'quarantined': quarantine, 'due': due,
                       'recoverable_now': eligible and due and not paused and enabled,
                       'next_at': recheck.next_at(tasks, RECOVERY_LANE, row['id'], recovery_binding(row))})
    return {'paused': paused, 'reply_enabled': enabled, 'rows': result}
