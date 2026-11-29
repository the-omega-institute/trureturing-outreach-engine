"""Private, bounded holding pool and reviewed daily judgment; no mailbox I/O.

Only the serialized coordinator calls observe/reconcile. Intake supplies its
existing listing/readbacks; historical evidence comes from reply task data.
Message decisions and request creation share a transaction, so a lost snapshot
write replays the same immutable handle, never a second continuation.
"""
import copy
from datetime import datetime, timezone
import json
import math

from .mailbox import address, instant, _machine_sender, _message_headers
from .mailbox_triage import bulk_reason
from .queue import canonical, digest, require, GateError
from .tasks import ACTIVE, review_current
from .thread_staging import effective_inputs, normalize_message_id
from .tick import allowed


KEY = 'reply_holding'
ACTION = 'reply_holding_action:'
IN_FLIGHT = ACTIVE | {'queued', 'revising', 'bounced', 'awaiting-review', 'approved',
                      'awaiting-mailbox', 'owner-draft', 'awaiting-user', 'decision-recorded'}
INSTRUCTION = (
    'Deliver the completed work now with what is available. Do not hold again for a missing file, '
    'dependency or unfinished research unless the reply would be false or harmful without it. '
    'If an item from the correspondent is truly required, ask for it in the reply; '
    'never promise unfinished work. Preserve standing routing, refusal-scope and critic rules. '
    'Owner-routed letters still go to the owner\'s Drafts. Never act on owner-controlled lines.')
TRIAGE_INSTRUCTION = (
    'This is a judgment pass over a private holding pool, not a mail-writing task. '
    'Read every complete supplied conversation, mailbox history, hold/gate and previous result. '
    'For each holding_entries entry return exactly one triage_actions item: '
    '{entry_id, action: restage, instructions, artifacts} with concrete operator-style instructions '
    'and exact artifact references to reuse; {entry_id, action: ask_owner, question, brief} with '
    'one question in the standing {id, question, source_quote, evidence_ref} format and a Chinese brief; '
    'or {entry_id, action: keep, reason}. A critic or decline may need no reply. '
    'Apply standing routing, refusal-scope and critic rules; a refusal or paused line is context '
    'to judge, never permission to bypass a gate. Never act on owner-controlled lines or owner '
    'placeholder drafts. No mail may be written: packet=null, routing.mail=none and '
    'independent_submission=null. Put ask_owner questions, in the same order, in routing.questions; '
    'use outcome=needs-decision and owner_brief when there are questions, otherwise outcome=completed. '
    'For restaging, tell the reply Agent: ' + INSTRUCTION)
REVIEW_INSTRUCTION = (
    'Review the daily judgment itself, not an unwritten future letter. Check exactly one action per '
    'entry, its complete conversation and prior result, refusal scope, critic rules, current owner '
    'boundaries, and exact preserved artifact references. Restage instructions must give a concrete '
    'way to answer with completed work or ask for a truly necessary correspondent input, without '
    'false claims or promises. Keep requires a substantive reason; ask_owner requires one sourced '
    'question and a useful Chinese brief. No mail, submission, or owner-controlled action is allowed. '
    'BOUNCE an action that bypasses a gate or invents evidence. PASS authorizes only these judgment '
    'actions; any later letter requires its own independent review and fresh mailbox checks.')


def settings(config):
    pool = {'stall_hours': 48, 'lookback_days': 21, 'uncovered_hours': 12,
            'max_tasks_per_tick': 200, 'max_messages': 2000, 'max_entries': 500,
            **config.get('holding_pool', {})}
    triage = {'enabled': True, 'hour_utc': 1, 'max_items': 15, **config.get('triage', {})}
    for key in ('stall_hours', 'lookback_days', 'uncovered_hours'):
        value = pool[key]
        require(type(value) in (int, float) and math.isfinite(value) and value > 0,
                'Invalid holding pool age bound')
    for key, maximum in (('max_tasks_per_tick', 2000), ('max_messages', 10000), ('max_entries', 2000)):
        require(type(pool[key]) is int and 1 <= pool[key] <= maximum, 'Invalid holding pool work bound')
    require(type(triage['enabled']) is bool, 'Invalid triage enabled flag')
    require(type(triage['hour_utc']) is int and 0 <= triage['hour_utc'] <= 23, 'Invalid triage UTC hour')
    require(type(triage['max_items']) is int and 1 <= triage['max_items'] <= 100, 'Invalid triage item bound')
    return pool, triage


def _read(tasks, key, default=None):
    row = tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?', (key,)).fetchone()
    return json.loads(row[0]) if row else copy.deepcopy(default)


def _write(tasks, key, value):
    tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)', (key, canonical(value)))


def counts(tasks):
    state = _read(tasks, KEY, {})
    return {key: int(state.get('counts', {}).get(key, 0)) for key in (
        'stalled_conversations', 'pool_entries', 'uncovered_messages', 'uncovered_gated_messages',
        'triage_tasks_staged', 'escalations_staged', 'owner_visible_escalations')}


def owner_escalations(tasks):
    return [json.loads(row[0])['owner_escalation'] for row in tasks.db.execute(
        "SELECT payload FROM pipeline_state WHERE key LIKE ? AND "
        "json_type(payload,'$.owner_escalation')='object' ORDER BY key", (ACTION + '%',))]


def _stamp(message):
    value = message.get('sentDateTime') or message.get('receivedDateTime') or message.get('date') or message.get('createdDateTime')
    try:
        return instant(value).timestamp() if value else None
    except (ValueError, TypeError):
        return None


def _merge(state, messages, config, now, *, task_evidence=False):
    pool, _ = settings(config)
    account = config.get('mailbox', {}).get('account', '').casefold()
    cached = state.setdefault('messages', {})
    for message in messages:
        conversation = message.get('conversationId')
        identity = normalize_message_id(message.get('internetMessageId'))
        cache_key = identity or ('draft:' + digest([conversation, message['id']])
                                 if message.get('isDraft') and message.get('id') else None)
        stamp = _stamp(message)
        if not conversation or not cache_key or stamp is None or stamp > now.timestamp():
            continue
        # Intake history is a safety net, not a second unbounded mailbox archive.
        if not task_evidence and not message.get('isDraft') and now.timestamp() - stamp > pool['lookback_days'] * 86400:
            continue
        value = copy.deepcopy(message)
        if value.get('direction') == 'outgoing' and not address(value.get('from', {})):
            value['from'] = {'emailAddress': {'address': account}}
        if value.get('direction') == 'incoming' and not address(value.get('from', {})):
            correspondents = [a for a in value.get('addresses', []) if a != account]
            if len(correspondents) == 1:
                value['from'] = {'emailAddress': {'address': correspondents[0]}}
        if identity:
            value['internetMessageId'] = identity
        old = cached.get(cache_key, {})
        cached[cache_key] = {**old, **value, '_task_evidence': task_evidence or old.get('_task_evidence', False)}
    cached = {key: value for key, value in cached.items() if value.get('_task_evidence') or value.get('isDraft') or
              now.timestamp() - _stamp(value) <= pool['lookback_days'] * 86400}
    # Keep at least the latest message per conversation before older context.
    ordered = sorted(cached, key=lambda key: (_stamp(cached[key]), key), reverse=True)
    latest, context, seen = [], [], set()
    for key in ordered:
        conversation = cached[key]['conversationId']
        (context if conversation in seen else latest).append(key)
        seen.add(conversation)
    state['messages'] = {key: cached[key] for key in (latest + context)[:pool['max_messages']]}


def observe(ledger, messages, config, *, now=None, complete_thread=False):
    """Reuse a successful intake listing/readback; never call a mailbox adapter."""
    now = now or datetime.now(timezone.utc)
    state = _read(ledger.tasks, KEY, {})
    if complete_thread:
        conversations = {message.get('conversationId') for message in messages} - {None}
        state['messages'] = {key: message for key, message in state.get('messages', {}).items()
                             if not message.get('isDraft') or message.get('conversationId') not in conversations}
    _merge(state, messages, config, now)
    _write(ledger.tasks, KEY, state)


def _scan(ledger, state, config, now):
    limit = settings(config)[0]['max_tasks_per_tick']
    cursor = state.get('scan_cursor', 0)
    selected = list(ledger.tasks.db.execute(
        "SELECT rowid,id FROM tasks WHERE kind='reply' AND rowid>? ORDER BY rowid LIMIT ?", (cursor, limit)))
    if not selected and cursor:
        selected = list(ledger.tasks.db.execute(
            "SELECT rowid,id FROM tasks WHERE kind='reply' ORDER BY rowid LIMIT ?", (limit,)))
    for seq, task_id in selected:
        if not allowed(ledger, 'reply-holding', 'scan-' + task_id):
            break
        row = ledger.tasks.get(task_id)
        inputs = effective_inputs(row)
        history = row['data'].get('mailbox_history') or {}
        messages = [*inputs.get('thread', []), *history.get('messages', []),
                    *history.get('latest_sent', {}).values()]
        observation = inputs.get('mailbox_observation') or {}
        if observation.get('at') and inputs.get('thread_id'):
            messages.append({'conversationId': inputs['thread_id'],
                             'internetMessageId': inputs.get('latest_inbound_message_id'),
                             'receivedDateTime': observation['at'],
                             'from': {'emailAddress': {'address': observation.get('email', '')}}})
        receipt = row['data'].get('sent_receipt') or {}
        if receipt.get('at') and inputs.get('thread_id'):
            at = receipt['at']
            if type(at) in (int, float):
                at = datetime.fromtimestamp(at, timezone.utc).isoformat()
            messages.append({'conversationId': inputs['thread_id'],
                             'internetMessageId': receipt.get('internetMessageId'), 'sentDateTime': at,
                             'from': {'emailAddress': {'address': config.get('mailbox', {}).get('account', '')}}})
        _merge(state, messages, config, now, task_evidence=True)
        state['scan_cursor'] = seq


def _human(message, account):
    sender = address(message.get('from', {}))
    return bool(sender and sender != account and not message.get('isDraft') and
                not _machine_sender(sender) and not bulk_reason(sender, _message_headers(message)))


def _matching(tasks, conversation, identity):
    # Include every task state: no-reply and failed still reference their inbound.
    marks = ','.join('?' for _ in IN_FLIGHT)
    return list(tasks.db.execute(f"""
        SELECT id,state,MAX(state IN ({marks})) OVER () AS busy FROM tasks WHERE kind='reply' AND (
          json_extract(request,'$.inputs.thread_id')=? OR
          json_extract(data,'$.thread_inputs.thread_id')=? OR
          json_extract(data,'$.result.packet.thread_id')=? OR
          trim(json_extract(request,'$.inputs.latest_inbound_message_id'),'<> ')=? OR
          trim(json_extract(data,'$.thread_inputs.latest_inbound_message_id'),'<> ')=? OR
          EXISTS(SELECT 1 FROM json_each(request,'$.inputs.thread_ref.internetMessageIds') WHERE trim(value,'<> ')=?))
        ORDER BY rowid DESC LIMIT 1
    """, (*sorted(IN_FLIGHT), conversation, conversation, conversation, *([identity.strip('<> ')] * 3))))


def _covered(tasks, identity):
    return tasks.db.execute("""
        SELECT 1 FROM tasks WHERE kind='reply' AND (
          trim(json_extract(request,'$.inputs.latest_inbound_message_id'),'<> ')=? OR
          trim(json_extract(data,'$.thread_inputs.latest_inbound_message_id'),'<> ')=? OR
          trim(json_extract(data,'$.result.packet.latest_inbound_message_id'),'<> ')=? OR
          EXISTS(SELECT 1 FROM json_each(request,'$.inputs.thread_ref.internetMessageIds') WHERE trim(value,'<> ')=?)) LIMIT 1
    """, (identity.strip('<> '),) * 4).fetchone() is not None


def _boundaries(root, row, thread, tasks):
    """Use the same owner and conversation gates as inbound staging."""
    from .automation import owner_gate, owner_participant_gate
    from .draft_status import PLACEHOLDER
    from .thread_staging import gate
    from .draft_status import inventory
    from .registry import people
    from .firstcontact_history import _body_text
    participants = {address(value) for message in thread for value in
                    [message.get('from', {}), *message.get('toRecipients', []), *message.get('ccRecipients', [])]} - {''}
    request = row['request'] if row else {'owner': 'holding-pool', 'inputs': {}}
    owners = {request['owner'], *request['inputs'].get('owner_ids', [])}
    # Intake enforces these record flags even when decisions.json is absent.
    for person in people(root):
        if (participants.intersection(person['emails']) or
                owners.intersection({person['id'], *(record['id'] for record in person['records'])})):
            if any(record.get('owner_controlled') or record.get('hub', {}).get('owner_controlled')
                   for record in person['records']):
                return 'excluded', 'Owner-controlled conversation'
    try:
        owner_gate(request, root)
        owner_participant_gate(participants, root)
    except GateError as exc:
        return 'excluded', str(exc)
    conversations = {message.get('conversationId') for message in thread} - {None}
    if any(message.get('isDraft') and PLACEHOLDER.search(_body_text(
            message.get('body', {}).get('content') or message.get('bodyPreview') or '',
            message.get('body', {}).get('contentType', '').casefold() == 'html')) for message in thread):
        return 'excluded', 'Owner placeholder draft'
    if any(value.get('has_placeholder') and value.get('draft_status') == 'present' and
           value.get('draft_conversation') in conversations for value in inventory(tasks).values()):
        return 'excluded', 'Owner placeholder draft'
    if row:
        data = row['data']
        drafts = (data.get('mailbox_history') or {}).get('drafts', [])
        if (data.get('has_placeholder') or data.get('draft_observation', {}).get('has_placeholder') or
                any(PLACEHOLDER.search(draft.get('body_excerpt') or '') for draft in drafts)):
            return 'excluded', 'Owner placeholder draft'
    snapshot = {**(effective_inputs(row) if row else {}), 'thread': thread}
    try:
        gate(request, root, resolved=snapshot)
    except GateError as exc:
        if str(exc).startswith('Owner-controlled'):
            return 'excluded', str(exc)
        return 'gated', str(exc)
    record = snapshot.get('thread_record')
    if record:
        from .thread_staging import thread_record
        if any(item.get('stage', '').casefold() == 'paused' for item in (record, thread_record(root, record['id']))):
            return 'gated', 'Historical thread is paused'
    return 'open', ''


def _continuation(tasks, task_id):
    """Follow registered repins/revisions without inventing a new recovery handle."""
    seen = set()
    while task_id not in seen and len(seen) < 32:
        seen.add(task_id)
        row = tasks.get(task_id)
        successor = row['data'].get('successor') or row['data'].get('continuation_id')
        if not successor or row['state'] not in {'superseded', 'revising'}:
            return row
        task_id = successor
    return None


def _pool(ledger, state, config, root, now, *, answer_parent=None):
    pool, _ = settings(config)
    tasks = ledger.tasks
    account = config.get('mailbox', {}).get('account', '').casefold()
    conversations = {}
    for message in state.get('messages', {}).values():
        conversations.setdefault(message['conversationId'], []).append(message)
    entries, stalled, uncovered, gated = [], 0, 0, 0
    complete = True
    for conversation, thread in conversations.items():
        if not allowed(ledger, 'reply-holding', digest(conversation)):
            complete = False
            break
        inbound = [message for message in thread if _human(message, account)]
        if not inbound:
            continue
        latest = max(inbound, key=lambda message: (_stamp(message), message['internetMessageId']))
        identity = latest['internetMessageId']
        matching = _matching(tasks, conversation, identity)
        row = tasks.get(matching[0]['id']) if matching else None
        if row:
            # The rotating history scan must not delay fresh participant/answer checks.
            combined = {normalize_message_id(message.get('internetMessageId')) or message.get('id'): message for message in thread}
            for message in effective_inputs(row).get('thread', []):
                identity_key = normalize_message_id(message.get('internetMessageId'))
                if (message.get('conversationId') == conversation and _stamp(message) is not None and
                        (identity_key or message.get('isDraft'))):
                    combined[identity_key or message.get('id')] = message
            thread = list(combined.values())
            inbound = [message for message in thread if _human(message, account)]
            if not inbound:
                continue
            latest = max(inbound, key=lambda message: (_stamp(message), message['internetMessageId']))
            if latest['internetMessageId'] != identity:
                identity = normalize_message_id(latest['internetMessageId'])
                matching = _matching(tasks, conversation, identity)
                row = tasks.get(matching[0]['id']) if matching else None
        age = (now.timestamp() - _stamp(latest)) / 3600
        sent = [_stamp(message) for message in thread if not message.get('isDraft') and
                (address(message.get('from', {})) == account or message.get('direction') == 'outgoing')]
        if sent and max(sent) >= _stamp(latest):
            continue
        boundary, gate = _boundaries(root, row, thread, tasks)
        covered = _covered(tasks, identity)
        safety_net = not covered and pool['uncovered_hours'] <= age <= pool['lookback_days'] * 24
        for message in inbound:
            message_age = (now.timestamp() - _stamp(message)) / 3600
            if (pool['uncovered_hours'] <= message_age <= pool['lookback_days'] * 24 and
                    not _covered(tasks, message['internetMessageId'])):
                if boundary != 'open':
                    gated += 1
                else:
                    uncovered += 1
        if boundary == 'excluded':
            continue
        result = (row or {}).get('data', {}).get('result') or {}
        previous_id = normalize_message_id(effective_inputs(row).get('latest_inbound_message_id')) if row else None
        recovering = (row or {}).get('data', {}).get('recovery', {}).get('status') in {
            'retry-scheduled', 'retrying', 'lookup-pending'}
        same_no_reply = result.get('outcome') == 'no-reply' and previous_id == identity
        terminal = row and not recovering and not same_no_reply and (row['state'] in {'held', 'failed'} or
                           (row['state'] == 'no-reply' and previous_id != identity))
        is_stalled = bool(age >= pool['stall_hours'] and terminal)
        if matching and matching[0]['busy']:
            continue
        if is_stalled:
            stalled += 1
        if not is_stalled and not (safety_net and boundary == 'open'):
            continue
        entry_id = digest(identity)
        decision = _read(tasks, ACTION + entry_id, {})
        answered_question = (decision.get('action') == 'ask_owner' and answer_parent is not None and
                             decision.get('triage_task_id') == answer_parent)
        if decision and not answered_question:
            if decision['action'] == 'restage' and not decision.get('owner_escalation'):
                child = _continuation(tasks, decision['task_id'])
                if child and child['state'] in {'held', 'failed'}:
                    reason = child['data'].get('reason') or (child['data'].get('result') or {}).get('report') or 'Recovery exhausted'
                    decision['owner_escalation'] = {'task_id': child['id'], 'age_hours': round(age, 2),
                        'reason': reason, 'since': now.isoformat(), 'entry_id': entry_id}
                    _write(tasks, ACTION + entry_id, decision)
            continue
        inputs = effective_inputs(row) if row else {}
        if row and row['data'].get('carried_user_answers'):
            inputs['user_answers'] = [*inputs.get('user_answers', []), *row['data']['carried_user_answers']]
        source_inputs = {key: inputs[key] for key in (
            'owner_ids', 'user_decision_ever', 'user_answers', 'user_decisions', 'thread_record',
            'prior_context', 'mailbox_observation', 'thread_id', 'latest_inbound_message_id',
            'checkpoint_artifacts') if key in inputs}
        entry = {'entry_id': entry_id, 'message_id': identity, 'conversation': conversation,
                 'task_id': row['id'] if row else None, 'owner': row['owner'] if row else None,
                 'age_hours': round(age, 2), 'received_at': latest.get('receivedDateTime') or latest.get('date'),
                 'hold_reason': (row or {}).get('data', {}).get('reason') or result.get('report') or 'Uncovered incoming message',
                 'gate': gate, 'artifacts': result.get('artifacts', []), 'previous_result': result or None,
                 'thread': thread, 'mailbox_history': (row or {}).get('data', {}).get('mailbox_history'),
                 'source_inputs': source_inputs, 'source_hash': digest(result)}
        for artifact in inputs.get('checkpoint_artifacts', []):
            if artifact not in entry['artifacts']:
                entry['artifacts'] = [*entry['artifacts'], artifact]
        entries.append(entry)
    entries.sort(key=lambda entry: (-entry['age_hours'], entry['entry_id']))
    state['pool'] = entries[:pool['max_entries']]
    state['counts'] = {**counts(tasks), 'stalled_conversations': stalled, 'pool_entries': len(state['pool']),
                       'uncovered_messages': uncovered, 'uncovered_gated_messages': gated}
    return complete


def validate_actions(result, row):
    """The ordinary result/review binding includes every action and its sources."""
    entries = {entry['entry_id']: entry for entry in row['request']['inputs']['holding_entries']}
    actions = result.get('triage_actions')
    require(isinstance(actions, list) and len(actions) == len(entries), 'Triage needs exactly one action per entry')
    seen, questions = set(), []
    for action in actions:
        require(isinstance(action, dict), 'Invalid triage action')
        key = action.get('entry_id')
        require(isinstance(key, str) and key in entries and key not in seen, 'Unknown or duplicate triage entry')
        seen.add(key)
        verdict = action.get('action')
        base = {'entry_id', 'action'}
        if verdict == 'restage':
            require(set(action) == base | {'instructions', 'artifacts'} and
                    isinstance(action['instructions'], str) and action['instructions'].strip(), 'Restage needs concrete instructions')
            require(isinstance(action['artifacts'], list) and all(a in entries[key]['artifacts'] for a in action['artifacts']),
                    'Triage may only reuse exact preserved artifacts')
        elif verdict == 'ask_owner':
            require(set(action) == base | {'question', 'brief'} and isinstance(action['brief'], str) and action['brief'].strip(),
                    'Ask-owner needs one question and a brief')
            questions.append(action['question'])
        else:
            require(verdict == 'keep' and set(action) == base | {'reason'} and
                    isinstance(action['reason'], str) and action['reason'].strip(), 'Keep needs a reason')
    route = result.get('routing') or {}
    require(isinstance(route, dict) and route.get('mail') == 'none' and route.get('independent_submission') is None and result['packet'] is None,
            'Triage has no mail or submission authority')
    require(route.get('questions') == questions, 'Triage questions must match the per-entry actions')
    require(result['outcome'] == ('needs-decision' if questions else 'completed'), 'Triage action outcome mismatch')


def parent_gate(request, parent):
    from .control import workflow
    require(request['kind'] == 'reply' and parent['kind'] == 'research' and
            parent['request']['inputs'].get('kind_tag') == 'triage' and
            parent['data'].get('triage_applied') is True and review_current(parent, workflow('research')),
            'Holding continuation needs the exact current triage PASS')
    inputs = request['inputs']
    key = inputs.get('holding_entry_id')
    action = next((action for action in parent['data']['result']['triage_actions']
                   if action['entry_id'] == key and action['action'] == 'restage'), None)
    entry = next((entry for entry in parent['request']['inputs']['holding_entries'] if entry['entry_id'] == key), None)
    require(action is not None and entry is not None and
            inputs.get('checkpoint_artifacts') == action['artifacts'] and
            inputs.get('previous_result') == entry['previous_result'],
            'Holding continuation must preserve its reviewed action and source')


def _apply(ledger, state, config, root, revision, now):
    from .control import workflow
    from .pipeline import request
    from .thread_staging import build_inbound_request, require_uncovered_inbound
    from .automation import parent_gate
    from .registry import people
    tasks = ledger.tasks
    selected = list(tasks.db.execute("""
        SELECT id FROM tasks WHERE kind='research' AND json_extract(request,'$.inputs.kind_tag')='triage'
          AND json_extract(data,'$.triage_applied') IS NULL
          AND state IN ('approved','awaiting-user','handoff-ready','verified') ORDER BY rowid LIMIT ?
    """, (settings(config)[0]['max_tasks_per_tick'],)))
    for task_id, in selected:
        if not allowed(ledger, 'reply-holding', task_id):
            break
        row = tasks.get(task_id)
        if not review_current(row, workflow('research')):
            continue
        result = row['data']['result']
        validate_actions(result, row)
        parent_gate(row['request'], tasks)
        parent = row['request']['inputs'].get('automation_parent') or {}
        answer_parent = parent.get('task_id') if parent.get('purpose') == 'user-answer' else None
        # Rebuild boundaries and current inbound identities immediately before effects.
        if not _pool(ledger, state, config, root, now, answer_parent=answer_parent):
            break
        current = {entry['entry_id']: entry for entry in state['pool']}
        entries = {entry['entry_id']: entry for entry in row['request']['inputs']['holding_entries']}
        with tasks.tx():
            for action in result['triage_actions']:
                key = action['entry_id']
                entry = current.get(key)
                frozen = entries[key]
                if not entry or entry['task_id'] != frozen['task_id'] or entry['source_hash'] != frozen['source_hash']:
                    continue
                verdict = action['action']
                decision = {'action': verdict, 'triage_task_id': row['id'], 'task_id': entry['task_id'],
                            'reason': action.get('reason') or action.get('brief') or action.get('instructions')}
                if verdict == 'restage':
                    if entry['gate'] or not config.get('kinds', {}).get('reply'):
                        continue
                    instructions = (f'The correspondent has waited {entry["age_hours"] / 24:.1f} days. '
                                    + INSTRUCTION + '\nReviewed triage instructions: ' + action['instructions'])
                    source = entry['source_inputs']
                    registered = {person['id'] for person in people(root)}
                    owner = entry['owner'] if entry['owner'] in registered else next(
                        (owner for owner in source.get('owner_ids', []) if owner in registered), None)
                    value = build_inbound_request(entry['message_id'], owner, instructions, root, revision)
                    inputs = value['inputs']
                    inputs.update(thread_id=entry['conversation'], holding_entry_id=key,
                                  previous_result=entry['previous_result'], checkpoint_artifacts=action['artifacts'],
                                  automation_parent={'task_id': row['id'], 'result_hash': digest(result),
                                                     'purpose': 'holding-restage'},
                                  user_decision_ever=bool(source.get('user_decision_ever')),
                                  user_answers=[*source.get('user_answers', []),
                                                *row['request']['inputs'].get('user_answers', [])])
                    for field in ('thread_record', 'prior_context', 'user_decisions'):
                        if field in source:
                            inputs[field] = copy.deepcopy(source[field])
                    # A stable per-message identity survives repins, retries and daily task changes.
                    value = request('reply', {'holding_message': key}, value['owner'], inputs, revision)
                    require_uncovered_inbound(value, tasks)
                    tasks._add(value)
                    decision['task_id'] = value['id']
                elif verdict == 'ask_owner':
                    decision['question_id'] = action['question']['id']
                _write(tasks, ACTION + key, decision)
            tasks._update(row['id'], row['revision'], row['state'], {**row['data'], 'triage_applied': True})
        ledger.save()


def reconcile(ledger, config, root, *, revision=None, now=None):
    from .location import source_head
    from .pipeline import request
    tasks = ledger.tasks
    now = now or datetime.now(timezone.utc)
    pool, triage = settings(config)
    state = _read(tasks, KEY, {})
    _scan(ledger, state, config, now)
    _pool(ledger, state, config, root, now)
    enabled = (not config['paused'] and config.get('automation', {}).get('enabled') and triage['enabled'])
    if enabled:
        revision = revision or source_head()
        _apply(ledger, state, config, root, revision, now)
        _pool(ledger, state, config, root, now)
        day = now.astimezone(timezone.utc).date().isoformat()
        active = tasks.db.execute("""
            SELECT 1 FROM tasks WHERE kind='research' AND json_extract(request,'$.inputs.kind_tag')='triage'
              AND state IN ('queued','provisioning','admitting','running','admission-unknown','provision-unknown',
                            'credit-wait','bounced','awaiting-review','approved')
              AND json_extract(data,'$.triage_applied') IS NULL LIMIT 1
        """).fetchone()
        if (state['pool'] and now.astimezone(timezone.utc).hour >= triage['hour_utc'] and
                state.get('last_day') != day and not active and config.get('kinds', {}).get('research') and
                config.get('kinds', {}).get('reply') and allowed(ledger, 'reply-holding', 'daily-triage')):
            entries = state['pool'][:triage['max_items']]
            value = request('research', {'kind_tag': 'triage', 'day': day}, 'holding-pool-triage',
                            {'automation_contract': 1, 'kind_tag': 'triage', 'holding_entries': entries,
                             'instructions': TRIAGE_INSTRUCTION}, revision)
            with tasks.tx():
                tasks._add(value)
                state['last_day'] = day
                _write(tasks, KEY, state)
            ledger.save()
    # Public summaries contain only these counters; details stay in the ledger/work view.
    restaged, owner_visible = tasks.db.execute("""
        SELECT coalesce(sum(json_extract(payload,'$.action')='restage'),0),
               coalesce(sum(json_extract(payload,'$.action')='ask_owner' OR
                            json_type(payload,'$.owner_escalation')='object'),0)
        FROM pipeline_state WHERE key LIKE ?
    """, (ACTION + '%',)).fetchone()
    state['counts'].update(
        triage_tasks_staged=tasks.db.execute("SELECT count(*) FROM tasks WHERE kind='research' "
            "AND json_extract(request,'$.inputs.kind_tag')='triage'").fetchone()[0],
        escalations_staged=restaged, owner_visible_escalations=owner_visible)
    _write(tasks, KEY, state)
    ledger.save()
    return counts(tasks)
