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
from pathlib import Path
import sqlite3
import tempfile

from .mailbox import address, instant, _machine_sender
from .queue import canonical, digest, require
from .tasks import ACTIVE
from .thread_staging import effective_inputs, normalize_message_id


KEY = 'reply_holding'
ACTION = 'reply_holding_action:'
REFERENCE_INSTRUCTION = (
    'For every offloaded input, download its private Release asset by release_tag and asset; '
    'verify bytes and SHA-256 before reading it. Replace the stub with fields[field] from that JSON. '
    'Read all referenced conversation and result evidence completely before judging or replying.')
IN_FLIGHT = ACTIVE | {'queued', 'revising', 'bounced', 'awaiting-review', 'approved',
                      'awaiting-mailbox', 'owner-draft', 'awaiting-user', 'decision-recorded'}
INSTRUCTION = (
    'Deliver the completed work now with what is available. Do not hold again for a missing file, '
    'dependency or unfinished research unless the reply would be false or harmful without it. '
    'If an item from the correspondent is truly required, ask for it in the reply; '
    'never promise unfinished work. Preserve standing routing, refusal-scope and critic rules. '
    'Owner-routed letters still go to the owner\'s Drafts. Never act on owner-controlled lines. '
    + REFERENCE_INSTRUCTION)
OBSERVATION_DEFERRAL_LIMIT = 3
TRIAGE_APPLICATION_ATTEMPTS = 3
TRIAGE_CONSECUTIVE_HOLDS = 2


class _ApplySliceExhausted(Exception):
    """Roll back only the current item when its dedicated slice ends."""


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
    'actions; any later letter requires its own independent review and fresh mailbox checks. '
    + REFERENCE_INSTRUCTION)


def review_context(row):
    if row['kind'] == 'research' and row['request']['inputs'].get('kind_tag') == 'triage':
        return {'holding_triage': {'judgment': TRIAGE_INSTRUCTION, 'review': REVIEW_INSTRUCTION}}
    return {}


def settings(config):
    pool = {'stall_hours': 48, 'lookback_days': 21, 'uncovered_hours': 12,
            'max_entries': 500,
            **config.get('holding_pool', {})}
    triage = {'enabled': False, 'hour_utc': 1, 'max_items': 15, **config.get('triage', {})}
    for key in ('stall_hours', 'lookback_days', 'uncovered_hours'):
        value = pool[key]
        require(type(value) in (int, float) and math.isfinite(value) and value > 0,
                'Invalid holding pool age bound')
    for key, maximum in (('max_entries', 2000),):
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
    saved = state.get('counts', {})
    inventory = {'stalled_conversations', 'pool_entries', 'uncovered_messages', 'uncovered_gated_messages'}
    stale = saved.get('stale')
    return {key: (None if ((stale and key != 'phase_incomplete') or
                          (key in inventory and saved.get('phase_incomplete') and key not in saved))
                  else int(saved.get(key, 0))) for key in (
        'stalled_conversations', 'pool_entries', 'uncovered_messages', 'uncovered_gated_messages',
        'triage_tasks_staged', 'escalations_staged', 'owner_visible_escalations', 'phase_incomplete')}


def owner_escalations(tasks):
    return [json.loads(row[0])['owner_escalation'] for row in tasks.db.execute(
        "SELECT payload FROM pipeline_state WHERE key LIKE ? AND "
        "json_type(payload,'$.owner_escalation')='object' AND coalesce(json_extract(payload,'$.resolved'),0)=0 ORDER BY key", (ACTION + '%',))]


def _stamp(message):
    value = message.get('sentDateTime') or message.get('receivedDateTime') or message.get('date') or message.get('createdDateTime')
    try:
        return instant(value).timestamp() if value else None
    except (ValueError, TypeError):
        return None


def isolate(ledger, callback, *args, **kwargs):
    """Holding maintenance must never interrupt intake, Sent recording or a tick."""
    try:
        return callback(*args, **kwargs)
    except Exception as exc:
        _error(ledger, exc)
        try:
            state = _read(ledger.tasks, KEY, {})
            state.setdefault('counts', {})['phase_incomplete'] = 1
            _write(ledger.tasks, KEY, state)
        except Exception:
            # Error isolation must also contain a failed diagnostic write. The
            # original connector error remains the useful public signal.
            pass
        return None


def _error(ledger, exc):
    ledger.connector_errors.append({'connector': 'reply-holding', 'error': type(exc).__name__})


def _ready(ledger):
    # This optional dedicated phase must not set Tick.exhausted: rotation owns
    # that flag and its resume handle. Keep our own explicit incomplete status.
    tick = getattr(ledger, 'tick', None)
    return tick is None or tick.clock() < tick.limit()


def _sent(state, messages, account, now):
    latest = state.setdefault('latest_sent', {})
    if not account:
        return
    for message in messages:
        conversation, stamp = message.get('conversationId'), _stamp(message)
        if (conversation and stamp is not None and stamp <= now.timestamp() and not message.get('isDraft') and
                (message.get('direction') == 'outgoing' or address(message.get('from', {})) == account)):
            latest[conversation] = max(latest.get(conversation, 0), stamp)


def observe(ledger, messages, config, *, now=None, complete_thread=False):
    """Retain only a monotone conversation -> Sent time watermark, without bodies."""
    state = _read(ledger.tasks, KEY, {})
    _sent(state, [*state.pop('messages', {}).values(), *messages],
          config.get('mailbox', {}).get('account', '').casefold(),
          now or datetime.now(timezone.utc))
    # Migrate the former message archive on the first observation or reconcile.
    state.pop('scan_cursor', None)
    state['pool'] = [{key: entry.get(key) for key in ('entry_id', 'message_id', 'conversation', 'task_id')}
                     for entry in state.get('pool', [])]
    _write(ledger.tasks, KEY, state)


def _index(ledger, state, config, now):
    """One projection over every task: all kinds cover, replies own conversations.

    Large results and resolved threads stay in SQLite until the latest terminal
    reply of a conversation is actually needed. No per-message task-table scan.
    """
    latest, busy, covered, inflight_messages = {}, {}, {}, set()
    account = config.get('mailbox', {}).get('account', '').casefold()
    for row in ledger.tasks.db.execute("""
        SELECT id,kind,state,
          json_extract(request,'$.inputs.thread_id','$.inputs.latest_inbound_message_id',
                               '$.inputs.thread_ref.internetMessageIds') AS refs,
          json_extract(data,'$.thread_inputs.thread_id','$.thread_inputs.latest_inbound_message_id',
                            '$.result.packet.thread_id','$.result.packet.latest_inbound_message_id',
                            '$.sent_receipt','$.mailbox_history.latest_sent', '$.continuation_id') AS evidence
        FROM tasks ORDER BY rowid
    """):
        if not _ready(ledger):
            return None
        conversation, identity, ids = json.loads(row['refs'])
        resolved_conversation, resolved_identity, packet_conversation, packet_identity, receipt, sent, continuation = json.loads(row['evidence'])
        in_flight = row['state'] in IN_FLIGHT and not (row['state'] == 'revising' and continuation)
        for value in [identity, resolved_identity, packet_identity, *(ids or [])]:
            if value := normalize_message_id(value):
                covered[value] = row['id']
                if row['kind'] == 'reply' and in_flight:
                    inflight_messages.add(value)
        if row['kind'] != 'reply':
            continue
        conversations = {conversation, resolved_conversation, packet_conversation} - {None, ''}
        for conversation in conversations:
            latest[conversation] = {'id': row['id'], 'state': row['state']}
            if in_flight:
                busy[conversation] = row['id']
            if receipt and receipt.get('at'):
                at = receipt['at']
                if type(at) in (int, float):
                    at = datetime.fromtimestamp(at, timezone.utc).isoformat()
                _sent(state, [{'conversationId': conversation, 'date': at, 'direction': 'outgoing'}], account, now)
        _sent(state, [dict(message, direction='outgoing') for message in (sent or {}).values()], account, now)
    return {'latest': latest, 'busy': busy, 'covered': covered, 'inflight_messages': inflight_messages}


def _human(message, account, triage):
    from .mailbox import inbound_excluded, _delivery_failure
    sender = address(message.get('from', {}))
    return bool(account and sender and sender != account and not message.get('isDraft') and
                not _machine_sender(sender) and not _delivery_failure(message) and not inbound_excluded(message, triage, editorial=True))


def _history_message(message, account):
    """resolve_reply writes participants, recipients and direction, not from."""
    value = dict(message)
    if not address(value.get('from', {})):
        # Prefer the non-recipient sender in a multi-party thread. If that
        # leaves nobody, a sole external participant may have CC'd themselves.
        external = set(value.get('participants', [])) - {account}
        others = external - set(value.get('recipients', [])) or external
        sender = account if value.get('direction') == 'outgoing' else next(iter(others)) if len(others) == 1 else ''
        value['from'] = {'emailAddress': {'address': sender}}
    if not value.get('receivedDateTime'):
        value['receivedDateTime'] = value.get('date')
    value.setdefault('toRecipients', [{'emailAddress': {'address': a}} for a in value.get('recipients', [])])
    return value


def _boundary_view(root, tasks, triage):
    """Snapshot registry/owner gates once for this serialized phase."""
    from pathlib import Path
    from .draft_status import inventory
    from .registry import name_key
    path = Path(root) / 'tables/decisions.json'
    names = {name.casefold() for name in json.loads(path.read_text()).get('owner_controlled_threads', [])} if path.exists() else set()
    controlled_addresses, controlled_owners = set(), set()
    for person in triage.persons:
        if person['name'].casefold() in names or any(
                r.get('owner_controlled') or r.get('hub', {}).get('owner_controlled') for r in person['records']):
            controlled_addresses.update(person['emails'])
            controlled_owners.update({person['id'], *(r['id'] for r in person['records'])})
    refused = {email for refusal in triage.refusals for email in refusal['emails']}
    for person in triage.persons:
        if refused.intersection(person['emails']):
            refused.update(person['emails'])
    path = Path(root) / 'tables/threads.json'
    records = {record['id']: record for record in json.loads(path.read_text())['lines']} if path.exists() else {}
    return {'controlled_addresses': controlled_addresses, 'controlled_owners': controlled_owners,
            'refused': refused, 'refused_names': {name_key(r['name']) for r in triage.refusals},
            'records': records, 'drafts': list(inventory(tasks).values())}


def _boundaries(row, thread, view):
    """Evaluate the existing staging boundaries against one private snapshot."""
    from .draft_status import PLACEHOLDER
    from .firstcontact_history import _body_text
    from .registry import name_key
    inputs = effective_inputs(row) if row else {}
    context = inputs.get('prior_context', [])
    threads = [thread]
    if isinstance(context, list):
        threads += [c['thread'] for c in context if isinstance(c, dict) and 'thread' in c]
        threads.append([c for c in context if isinstance(c, dict) and 'thread' not in c])
    participants = {address(value) for messages in threads for message in messages for value in
                    [message.get('from', {}), *message.get('toRecipients', []), *message.get('ccRecipients', [])]} - {''}
    owners = {(row or {}).get('owner'), *inputs.get('owner_ids', [])}
    if participants.intersection(view['controlled_addresses']) or owners.intersection(view['controlled_owners']):
        return 'excluded', 'Owner-controlled conversation'
    conversations = {message.get('conversationId') for message in thread} - {None}
    if any(message.get('isDraft') and PLACEHOLDER.search(_body_text(
            message.get('body', {}).get('content') or message.get('bodyPreview') or message.get('body_excerpt') or '',
            message.get('body', {}).get('contentType', '').casefold() == 'html')) for message in thread):
        return 'excluded', 'Owner placeholder draft'
    if any(value.get('has_placeholder') and value.get('draft_status') == 'present' and
           value.get('draft_conversation') in conversations for value in view['drafts']):
        return 'excluded', 'Owner placeholder draft'
    data = (row or {}).get('data', {})
    if (data.get('has_placeholder') or data.get('draft_observation', {}).get('has_placeholder') or
            any(PLACEHOLDER.search(draft.get('body_excerpt') or '') for draft in (data.get('mailbox_history') or {}).get('drafts', []))):
        return 'excluded', 'Owner placeholder draft'
    if participants.intersection(view['refused']):
        return 'gated', 'Current conversation has an active table-3 refusal'
    record = inputs.get('thread_record')
    if record:
        if record['id'] not in view['records']:
            return 'gated', 'Unknown historical thread'
        for item in (record, view['records'][record['id']]):
            stage = item.get('stage', '').casefold()
            if stage in {'closed', 'declined', 'stopped', 'cancelled', 'paused'}:
                return 'gated', 'Historical thread is ' + stage
            for person in [item.get('correspondent', {}), *item.get('co_correspondents', [])]:
                if person.get('email') and (person['email'].strip().casefold() in view['refused'] or
                        name_key(person.get('name', '')) in view['refused_names']):
                    return 'gated', 'Historical thread blocked by active table-3 refusal'
            if set(item.get('mail_match', {}).get('emails', [])).intersection(view['refused']):
                return 'gated', 'Historical thread blocked by active table-3 refusal'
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


def _close_question(tasks, decision):
    """Close only this conversation's owner question, preserving result binding."""
    if decision.get('action') != 'ask_owner' or not decision.get('question_id'):
        return
    row = tasks.get(decision['triage_task_id'])
    if row['state'] != 'awaiting-user':
        return
    closed = sorted({*row['data'].get('resolved_holding_questions', []), decision['question_id']})
    questions = row['data']['result']['routing']['questions']
    all_closed = all(question['id'] in closed for question in questions)
    data = {**row['data'], 'resolved_holding_questions': closed}
    if all_closed:
        data['user_question_closed'] = {'reason': 'answered-by-mail',
            'evidence': {'source': 'holding-sent-watermark', 'conversation_id': decision['conversation']}}
    tasks._update(row['id'], row['revision'], 'answered-by-mail' if all_closed else row['state'], data)


def _pool(ledger, state, config, root, now, sent=(), *, failed=None):
    from .mailbox_triage import Triage
    from .mailbox import (UNREGISTERED, UNSUPPORTED_ATTACHMENTS, UNRESOLVABLE_INBOUND,
                          _has_registry_history)
    pool, _ = settings(config)
    tasks = ledger.tasks
    account = config.get('mailbox', {}).get('account', '').casefold()
    # Recover old cached Sent observations once, then discard the archive.
    _sent(state, state.pop('messages', {}).values(), account, now)
    state.pop('scan_cursor', None)
    state['pool'] = [{key: entry.get(key) for key in ('entry_id', 'message_id', 'conversation', 'task_id')}
                     for entry in state.get('pool', [])]
    index = _index(ledger, state, config, now)
    if index is None:
        return None
    mailbox = _read(tasks, 'mailbox', {})
    triage = Triage(root, config, (), account, sent)
    boundaries = _boundary_view(root, tasks, triage)
    conversations = {}
    no_task = {normalize_message_id(item.get('internetMessageId')) for item in mailbox.get('no_task', {}).values()}
    for message in mailbox.get('unmapped', []):
        conversation = message.get('conversationId')
        if conversation:
            conversations.setdefault(conversation, []).append(message)
    # SQL selects terminal reply tasks; each is judged from its own effective
    # thread inputs, never from another task's merged conversation snapshot.
    candidates = {row['id'] for row in tasks.db.execute(
        "SELECT id FROM tasks WHERE kind='reply' AND state IN ('held','failed','no-reply')")}
    for conversation, reference in index['latest'].items():
        if reference['id'] in candidates:
            conversations.setdefault(conversation, [])
    decisions = {key[len(ACTION):]: json.loads(payload) for key, payload in tasks.db.execute(
        'SELECT key,payload FROM pipeline_state WHERE key LIKE ?', (ACTION + '%',))}
    prior_answers = {}
    for decision in decisions.values():
        if decision.get('action') in {'retry', 'ask_owner'} and not decision.get('resolved'):
            conversation = decision.get('conversation')
            prior_answers.setdefault(conversation, []).append(decision)
    entries, stalled, uncovered, gated = [], 0, 0, 0
    failed = set() if failed is None else failed
    incomplete = False
    for conversation, observed in conversations.items():
        if not _ready(ledger):
            return None
        before = (len(entries), stalled, uncovered, gated)
        try:
            with tasks.tx():
                if conversation in index['busy']:
                    continue
                reference = index['latest'].get(conversation)
                row = tasks.get(reference['id']) if reference and reference['id'] in candidates else None
                inputs = effective_inputs(row) if row else {}
                history = (row or {}).get('data', {}).get('mailbox_history') or {}
                thread = [*[_history_message(m, account) for m in history.get('messages', [])
                            if m.get('conversationId') == conversation], *inputs.get('thread', []), *observed]
                combined = {}
                for message in thread:
                    key = normalize_message_id(message.get('internetMessageId')) or message.get('id')
                    if key and message.get('conversationId') == conversation and _stamp(message) is not None:
                        combined[key] = {**combined.get(key, {}), **message}
                thread = list(combined.values())
                _sent(state, thread, account, now)
                inbound = [message for message in thread if _human(message, account, triage) and
                           normalize_message_id(message.get('internetMessageId')) and _stamp(message) <= now.timestamp()]
                if not inbound:
                    continue
                latest = max(inbound, key=lambda m: (_stamp(m), m['internetMessageId']))
                identity = normalize_message_id(latest['internetMessageId'])
                if identity in no_task or identity in index['inflight_messages']:
                    continue
                age = (now.timestamp() - _stamp(latest)) / 3600
                if state.get('latest_sent', {}).get(conversation, 0) >= _stamp(latest):
                    continue
                boundary, gate = _boundaries(row, thread, boundaries)
                def eligible(message):
                    mid = normalize_message_id(message.get('internetMessageId'))
                    reason = message.get('intake_reason')
                    if (mid in index['covered'] or mid in no_task or reason in
                            {UNREGISTERED, UNSUPPORTED_ATTACHMENTS, *UNRESOLVABLE_INBOUND} or message.get('attachment_issues')):
                        return False
                    # Intake retained these rows before establishing a registered Sent
                    # relationship. Classification alone cannot grant that authority.
                    person = triage.by_address.get(address(message.get('from', {})))
                    linked = (message.get('category') == 'linked-reply' and
                              message.get('category_reason') == 'Linked to our Sent message' and
                              message.get('contact_id') in triage.by_id)
                    if not linked and not (person and (_has_registry_history(person) or conversation in state.get('latest_sent', {}))):
                        return False
                    message_age = (now.timestamp() - _stamp(message)) / 3600
                    return pool['uncovered_hours'] <= message_age <= min(pool['lookback_days'] * 24, 14 * 24)
                for message in inbound:
                    if eligible(message):
                        if boundary == 'open': uncovered += 1
                        else: gated += 1
                observation = {
                    'email': address(latest.get('from', {})),
                    'at': latest.get('receivedDateTime') or latest.get('date'),
                    'message_id': identity,
                }
                if boundary == 'excluded' or conversation in index['busy']:
                    continue
                result = (row or {}).get('data', {}).get('result') or {}
                previous_id = normalize_message_id(inputs.get('latest_inbound_message_id'))
                recovering = (row or {}).get('data', {}).get('recovery', {}).get('status') in {
                    'retry-scheduled', 'retrying', 'lookup-pending'}
                terminal = row and not recovering and not (result.get('outcome') == 'no-reply' and previous_id == identity)
                is_stalled = bool(terminal and age >= pool['stall_hours'])
                if is_stalled: stalled += 1
                if not is_stalled and not (eligible(latest) and boundary == 'open'):
                    continue
                key = digest({'conversation': conversation, 'message_id': identity})
                decision = copy.deepcopy(decisions.get(key, {}))
                if decision.get('conversation') != conversation:
                    decision = {}
                if decision.get('application_holds') and decision.get('application_source_hash') != digest(result):
                    # New evidence gets a fresh judgment and its own hold bound.
                    decision = {k: v for k, v in decision.items() if k not in {
                        'application_holds', 'application_source_hash', 'owner_escalation'}}
                    decision['action'] = 'retry'
                    _write(tasks, ACTION + key, decision)
                inputs['user_answers'] = _merge_answers(inputs.get('user_answers', []), *(
                    prior.get('user_answers', []) for prior in prior_answers.get(conversation, [])
                    if prior.get('inbound_at', 0) <= _stamp(latest)))
                if decision.get('action') == 'restage' and not decision.get('owner_escalation'):
                    child = _continuation(tasks, decision['task_id'])
                    if child and child['state'] in {'held', 'failed'}:
                        reason = child['data'].get('reason') or (child['data'].get('result') or {}).get('report') or 'Recovery exhausted'
                        decision['owner_escalation'] = {'task_id': child['id'], 'age_hours': round(age, 2),
                            'reason': reason, 'since': now.isoformat(), 'entry_id': key}
                        _write(tasks, ACTION + key, decision)
                if decision and decision.get('action') not in {'ask_owner', 'retry'}:
                    continue
                if row and row['data'].get('carried_user_answers'):
                    inputs['user_answers'] = [*inputs.get('user_answers', []), *row['data']['carried_user_answers']]
                inputs['user_answers'] = _merge_answers(inputs.get('user_answers', []), decision.get('user_answers', []))
                source = {k: inputs[k] for k in ('owner_ids', 'user_decision_ever', 'user_answers', 'user_decisions',
                    'thread_record', 'prior_context', 'mailbox_observation', 'thread_id', 'latest_inbound_message_id',
                    'checkpoint_artifacts') if k in inputs}
                artifacts = list(result.get('artifacts', []))
                for artifact in inputs.get('checkpoint_artifacts', []):
                    if artifact not in artifacts: artifacts.append(artifact)
                entries.append({'entry_id': key, 'message_id': identity, 'conversation': conversation,
                    'task_id': row['id'] if row else None, 'owner': row['owner'] if row else None,
                    'age_hours': round(age, 2), 'received_at': latest.get('receivedDateTime') or latest.get('date'),
                    'hold_reason': (row or {}).get('data', {}).get('reason') or result.get('report') or 'Uncovered incoming message',
                    'gate': gate, 'artifacts': artifacts, 'previous_result': result or None,
                    'thread': thread, 'mailbox_history': history or None, 'source_inputs': source,
                    # These small fields remain inline when the larger source
                    # input object is moved to a private content-addressed asset.
                    'mailbox_observation': observation,
                    'thread_id': inputs.get('thread_id') or conversation,
                    'source_hash': digest(result), 'decision': decision})
        except Exception as exc:
            del entries[before[0]:]
            _, stalled, uncovered, gated = before
            incomplete = True
            failed.add(conversation)
            _error(ledger, exc)
    # A newer Sent retires questions and repeat-hold escalations permanently.
    for key, decision in decisions.items():
        sent = state.get('latest_sent', {}).get(decision.get('conversation'), 0)
        if sent > decision.get('inbound_at', float('inf')) and not decision.get('resolved'):
            try:
                with tasks.tx():
                    _close_question(tasks, decision)
                    decision['resolved'] = True
                    decision.pop('owner_escalation', None)
                    _write(tasks, ACTION + key, decision)
            except Exception as exc:
                incomplete = True
                _error(ledger, exc)
    entries.sort(key=lambda entry: (-entry['age_hours'], entry['entry_id']))
    state['counts'] = {**counts(tasks), 'stalled_conversations': stalled,
                      'uncovered_messages': uncovered, 'uncovered_gated_messages': gated, 'phase_incomplete': int(incomplete)}
    return entries


def _entry_map(entries):
    indexed = {entry['entry_id']: entry for entry in entries}
    require(len(indexed) == len(entries), 'Duplicate holding entry ID')
    return indexed


def validate_actions(result, row):
    """The ordinary result/review binding includes every action and its sources."""
    entries = _entry_map(row['request']['inputs']['holding_entries'])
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
    applied = parent['data'].get('triage_applied') is True
    if 'triage_applied_entries' in parent['data']:
        entries = parent['data']['triage_applied_entries']
        applied = isinstance(entries, list) and request['inputs'].get('holding_entry_id') in entries
    require(request['kind'] == 'reply' and parent['kind'] == 'research' and
            parent['request']['inputs'].get('kind_tag') == 'triage' and
            applied and _passed(parent),
            'Holding continuation needs the exact triage PASS')
    inputs = request['inputs']
    key = inputs.get('holding_entry_id')
    action = next((action for action in parent['data']['result']['triage_actions']
                   if action['entry_id'] == key and action['action'] == 'restage'), None)
    entry = next((entry for entry in parent['request']['inputs']['holding_entries'] if entry['entry_id'] == key), None)
    require(action is not None and entry is not None and
            inputs.get('checkpoint_artifacts') == action['artifacts'] and
            inputs.get('previous_result') == entry['previous_result'],
            'Holding continuation must preserve its reviewed action and source')


def _passed(row):
    review = row['data'].get('review') or {}
    binding = review.get('binding') or {}
    return (review.get('verdict') == 'PASS' and binding.get('task_id') == row['id'] and
            binding.get('result_hash') == digest(row['data'].get('result')))


def _answer_context(row, tasks):
    """Select each asking ancestor's own decision before combining entry answers.

    Continuation inputs contain answers for the whole triage. Question IDs can
    repeat in a later task, so those accumulated inputs cannot establish scope.
    The validated parent chain binds the asking task and its original decision;
    that task's ask_owner action binds the conversation, entry and question ID.
    """
    ancestors, answered, scoped = set(), [], {}
    seen = set()
    while row['id'] not in seen:
        seen.add(row['id'])
        link = row['request']['inputs'].get('automation_parent') or {}
        if link.get('purpose') not in {'user-answer', 'revision', 'guard-continuation'}:
            break
        ancestors.add(link['task_id'])
        row = tasks.get(link['task_id'])
        answered.append(row)
    for ancestor in reversed(answered):
        decision = ancestor['data'].get('user_decision')
        if not decision:
            continue
        entries = _entry_map(ancestor['request']['inputs']['holding_entries'])
        for action in ancestor['data'].get('result', {}).get('triage_actions', []):
            if action.get('action') == 'ask_owner':
                key = action['entry_id']
                scope = (entries[key]['conversation'], key)
                own = _own_answers([decision], {action['question']['id']})
                scoped[scope] = _merge_answers(scoped.get(scope, []), own)
    return ancestors, scoped


def _own_answers(answers, question_ids):
    """Derived answer context is unsigned; the original signed decision stays intact."""
    if isinstance(question_ids, str):
        question_ids = {question_ids}
    selected = []
    for answer in answers:
        values = answer.get('answers')
        if isinstance(values, list):
            values = [item for item in values if item.get('id') in question_ids]
        elif isinstance(values, dict):
            values = {key: value for key, value in values.items() if key in question_ids}
        else:
            continue
        if values:
            selected.append({**{k: v for k, v in answer.items() if k != 'signature'}, 'answers': values})
    return selected


def _merge_answers(*groups):
    values = {}
    for group in groups:
        for answer in group:
            values[digest(answer)] = answer
    return list(values.values())


def _set_decision(entry, decision):
    entry['decision'] = decision
    source = entry['source_inputs']
    source['user_answers'] = _merge_answers(source.get('user_answers', []), decision.get('user_answers', []))


def _sync_decision(current, key, decision):
    if key in current and current[key]['conversation'] == decision['conversation']:
        _set_decision(current[key], decision)
    if decision.get('action') in {'retry', 'ask_owner'}:
        # A newer inbound may already be pooled in this sweep. Carry answers
        # immediately so its immutable daily request includes the release.
        for entry in current.values():
            if not entry['decision'] and entry['conversation'] == decision['conversation']:
                source = entry['source_inputs']
                source['user_answers'] = _merge_answers(source.get('user_answers', []), decision.get('user_answers', []))


def _freeze_entries(ledger, entries):
    """Publish complete evidence once; requests and held prompts carry references."""
    _entry_map(entries)
    fields = {}
    frozen = copy.deepcopy(entries)
    for entry in frozen:
        for field in ('thread', 'previous_result', 'mailbox_history', 'source_inputs'):
            fields[entry['entry_id'] + '.' + field] = entry[field]
        if len(entry['hold_reason']) > 500:
            fields[entry['entry_id'] + '.hold_reason'] = entry['hold_reason']
            entry['hold_reason'] = entry['hold_reason'][:500]
    raw = canonical({'fields': fields}).encode()
    sha = digest({'fields': fields})
    meta = {'offloaded': True, 'release_tag': 'outreach-holding-' + sha[:32],
            'asset': 'holding-inputs-' + sha + '.json', 'bytes': len(raw), 'sha256': sha}
    # Preserve before registering the request. A retry uses the same asset
    # name and verifies its digest through the existing immutable Release port.
    with tempfile.TemporaryDirectory(dir=ledger.folder) as folder:
        path = Path(folder) / meta['asset']
        path.write_bytes(raw)
        ledger.releases.preserve_task(path, meta['release_tag'])
    for entry in frozen:
        for field in ('thread', 'previous_result', 'mailbox_history', 'source_inputs', 'hold_reason'):
            key = entry['entry_id'] + '.' + field
            if key in fields:
                entry[field if field != 'hold_reason' else 'hold_reason_ref'] = {**meta, 'field': key}
    return frozen


def _record_item(tasks, row, key, status, *, closed=()):
    """The item marker and its effects commit together, including parent authority."""
    data = copy.deepcopy(row['data'])
    items = data.setdefault('triage_items', {})
    items[key] = status
    data['triage_applied_entries'] = sorted(k for k, item in items.items() if item['state'] == 'applied')
    for field, item_field in (('triage_observation_deferrals', 'observation_deferrals'),
                              ('triage_application_attempts', 'application_attempts'),
                              ('triage_slice_rollbacks', 'slice_rollbacks')):
        maximum = max((item.get(item_field, 0) for item in items.values()), default=0)
        if maximum: data[field] = maximum
        else: data.pop(field, None)
    errors = [item['application_error'] for item in items.values() if item.get('application_error')]
    if errors: data['triage_application_error'] = errors[-1]
    else: data.pop('triage_application_error', None)
    keys = {entry['entry_id'] for entry in row['request']['inputs']['holding_entries']}
    settled = keys <= items.keys() and all(items[k]['state'] != 'pending' for k in keys)
    held = [item for item in items.values() if item['state'] == 'held']
    state = row['state']
    if settled:
        data['triage_application_finished'] = True
        if not held:
            data['triage_applied'] = True
        elif state == 'approved':
            # Only approved work occupies the daily slot. Awaiting-user,
            # handoff-ready and verified work retain their existing surfaces.
            state = 'held'
            data['reason'] = held[0]['reason']
    if closed:
        resolved = sorted({*data.get('resolved_holding_questions', []), *closed})
        data['resolved_holding_questions'] = resolved
        questions = data['result']['routing']['questions']
        if questions and all(q['id'] in resolved for q in questions):
            state = 'question-closed'
            data['user_question_closed'] = {'reason': 'triage source no longer current',
                                           'evidence': {'source': 'holding-inventory'}}
    if data != row['data'] or state != row['state']:
        return tasks._update(row['id'], row['revision'], state, data)
    return row


def _current_source(current, key, frozen):
    entry = current.get(key)
    if entry and entry['conversation'] == frozen['conversation']:
        return entry['source_inputs']
    return None


def _release_source(tasks, frozen, source_inputs):
    """Read real task/decision answers when the frozen source is an asset stub.

    The source task retains its original inputs; carried answers are retained in
    unresolved conversation decisions. Neither requires downloading evidence.
    """
    source = source_inputs if source_inputs is not None else frozen.get('source_inputs', {})
    answers = []
    if source.get('offloaded'):
        if frozen.get('task_id'):
            row = tasks.get(frozen['task_id'])
            inputs = effective_inputs(row)
            if inputs.get('thread_id') == frozen['conversation']:
                answers = _merge_answers(inputs.get('user_answers', []), row['data'].get('carried_user_answers', []))
    else:
        answers = source.get('user_answers', [])
    for payload, in tasks.db.execute("""
        SELECT payload FROM pipeline_state WHERE key LIKE ?
          AND json_extract(payload,'$.conversation')=?
          AND json_extract(payload,'$.action') IN ('retry','ask_owner')
          AND coalesce(json_extract(payload,'$.resolved'),0)=0
          AND coalesce(json_extract(payload,'$.inbound_at'),0)<=? ORDER BY key
    """, (ACTION + '%', frozen['conversation'], instant(frozen['received_at']).timestamp())):
        answers = _merge_answers(answers, json.loads(payload).get('user_answers', []))
    return answers


def _owner_escalation(frozen, key, reason, now, *, task_id=None, answers=()):
    item = {'task_id': task_id or frozen['task_id'], 'entry_id': key,
            'conversation': frozen['conversation'], 'message_id': frozen['message_id'],
            'mailbox_observation': copy.deepcopy(frozen.get('mailbox_observation') or {}),
            'age_hours': round((now.timestamp() - instant(frozen['received_at']).timestamp()) / 3600, 2),
            'reason': reason, 'since': now.isoformat()}
    if answers:
        item['user_answers'] = copy.deepcopy(answers)
    return item


def _release_answers(tasks, row, key, frozen, context, source_inputs=None, *, superseded=False, now=None):
    """Return an answered held item to judgment without reopening its questions."""
    ancestors, scoped = context
    previous = _read(tasks, ACTION + key, {})
    if previous and previous.get('conversation') != frozen['conversation']:
        return None
    own = _merge_answers(_release_source(tasks, frozen, source_inputs),
                         scoped.get((frozen['conversation'], key), []))
    if previous and not (previous.get('action') == 'retry' or
                         (previous.get('action') == 'ask_owner' and previous.get('triage_task_id') in ancestors)):
        # A competing judgment cannot silently consume an answered item. Only
        # this conversation's source or asking chain can authorize its retry.
        if not superseded or not own:
            return None
        if previous.get('action') == 'restage':
            # This child owns the deterministic reply ID. A later answer must
            # stay visible without reopening daily attempts to reuse that ID.
            child = tasks.get(previous['task_id']) if previous.get('task_id') else None
            given = {digest(answer) for answer in
                     ((child or {}).get('request', {}).get('inputs', {}).get('user_answers') or [])}
            missing = [answer for answer in own if digest(answer) not in given]
            if missing:
                escalation = previous.get('owner_escalation') or _owner_escalation(
                    frozen, key, 'Owner answer arrived after a competing restage',
                    now or datetime.now(timezone.utc), task_id=previous.get('task_id'))
                escalation['user_answers'] = _merge_answers(escalation.get('user_answers', []), missing)
                previous['owner_escalation'] = escalation
                previous['user_answers'] = _merge_answers(previous.get('user_answers', []), missing)
                _write(tasks, ACTION + key, previous)
            return previous
    own = _merge_answers(own, previous.get('user_answers', []))
    if not own:
        return None
    decision = {**previous, 'action': 'retry', 'triage_task_id': row['id'],
                'task_id': frozen['task_id'], 'conversation': frozen['conversation'],
                'inbound_at': instant(frozen['received_at']).timestamp(),
                'reason': 'Answered triage item held; return to judgment',
                'user_answers': own}
    decision.pop('question_id', None)
    decision.pop('question_ids', None)
    _write(tasks, ACTION + key, decision)
    return decision


def _hold_unanswered(tasks, row, key, frozen, reason, now):
    """Bound holds across daily requests, keyed by the unchanged source result."""
    previous = _read(tasks, ACTION + key, {})
    if previous and (previous.get('conversation') != frozen['conversation'] or
                     previous.get('action') not in {'retry'}):
        return None
    holds = (previous.get('application_holds', 0)
             if previous.get('application_source_hash') == frozen['source_hash'] else 0) + 1
    decision = {'action': 'keep' if holds >= TRIAGE_CONSECUTIVE_HOLDS else 'retry',
                'triage_task_id': row['id'], 'task_id': frozen['task_id'],
                'conversation': frozen['conversation'],
                'inbound_at': instant(frozen['received_at']).timestamp(), 'reason': reason,
                'application_source_hash': frozen['source_hash'], 'application_holds': holds}
    if holds >= TRIAGE_CONSECUTIVE_HOLDS:
        decision['owner_escalation'] = _owner_escalation(frozen, key, reason, now)
    _write(tasks, ACTION + key, decision)
    return decision


def _defer_item(tasks, row, key, action, frozen, context, *, now, source_inputs=None, observation=False, exc=None):
    old = row['data'].get('triage_items', {}).get(key, {})
    status = {'state': 'pending', **old}
    if observation:
        field, limit = 'observation_deferrals', OBSERVATION_DEFERRAL_LIMIT
        reason = 'Holding observation failed after bounded deferrals'
        transient = True
    else:
        field, limit = ('slice_rollbacks' if isinstance(exc, _ApplySliceExhausted) else 'application_attempts'), TRIAGE_APPLICATION_ATTEMPTS
        transient = isinstance(exc, (OSError, TimeoutError, ConnectionError, sqlite3.OperationalError, _ApplySliceExhausted))
        reason = ('Holding application slice exhausted after bounded rollbacks' if isinstance(exc, _ApplySliceExhausted)
                  else 'Holding application failed: ' + type(exc).__name__)
        if not isinstance(exc, _ApplySliceExhausted):
            status['application_error'] = type(exc).__name__
        status.pop('observation_deferrals', None)
    status[field] = min(limit, old.get(field, 0) + 1)
    # Open reviewed questions remain answerable and retryable, even when the
    # observation or application keeps failing. They never occupy the slot.
    open_question = row['state'] == 'awaiting-user' and action.get('action') == 'ask_owner'
    if not open_question and (not transient or status[field] >= limit):
        status.update(state='held', reason=reason)
        decision = _release_answers(tasks, row, key, frozen, context, source_inputs, now=now)
        if decision is not None and action.get('action') == 'restage':
            holds = (decision.get('application_holds', 0)
                     if decision.get('application_source_hash') == frozen['source_hash'] else 0) + 1
            decision.update(application_source_hash=frozen['source_hash'], application_holds=holds)
            if holds >= TRIAGE_CONSECUTIVE_HOLDS:
                decision['owner_escalation'] = _owner_escalation(
                    frozen, key, reason, now, answers=decision['user_answers'])
            _write(tasks, ACTION + key, decision)
        if decision is None and action.get('action') == 'restage':
            try:
                decision = _hold_unanswered(tasks, row, key, frozen, reason, now)
            except Exception as hold_exc:
                # A failed decision write was rolled back with the item. Its
                # diagnostic must still settle this row and release the slot.
                status['application_error'] = type(hold_exc).__name__
    else:
        decision = None
    _record_item(tasks, row, key, status)
    return decision


def _invalid_request(tasks, row, exc):
    """Quarantine a malformed immutable row without stopping unrelated work."""
    reason = 'Invalid holding request: ' + str(exc)[:300]
    with tasks.tx():
        tasks._update(row['id'], row['revision'], 'held' if row['state'] == 'approved' else row['state'], {
            **row['data'], 'triage_request_error': reason, 'triage_application_error': reason,
            'triage_application_finished': True, 'reason': reason})


def _apply_action(tasks, row, entry, frozen, action, context, registered_people, root, revision):
    from .pipeline import request
    from .thread_staging import build_inbound_request
    key = action['entry_id']
    previous = entry['decision']
    ancestors, scoped = context
    if previous and previous.get('conversation') != entry['conversation']:
        return None
    if previous and not (previous.get('action') == 'retry' or
                         (previous.get('action') == 'ask_owner' and previous.get('triage_task_id') in ancestors)):
        return None
    answers = _merge_answers(entry['source_inputs'].get('user_answers', []),
                             previous.get('user_answers', []), scoped.get((entry['conversation'], key), []))
    verdict = action['action']
    decision = {'action': verdict, 'triage_task_id': row['id'], 'task_id': entry['task_id'],
                'conversation': entry['conversation'], 'inbound_at': instant(entry['received_at']).timestamp(),
                'reason': action.get('reason') or action.get('brief') or action.get('instructions')}
    if answers: decision['user_answers'] = answers
    if verdict == 'restage':
        if entry['gate']:
            decision.update(action='keep', reason=entry['gate'])
        else:
            instructions = (f'The correspondent has waited {entry["age_hours"] / 24:.1f} days. '
                            + INSTRUCTION + '\nReviewed triage instructions: ' + action['instructions'])
            source = entry['source_inputs']
            registered = {person['id'] for person in registered_people}
            owner = entry['owner'] if entry['owner'] in registered else next(
                (owner for owner in source.get('owner_ids', []) if owner in registered), None)
            value = build_inbound_request(entry['message_id'], owner, instructions, root, revision,
                                          registry_people=registered_people)
            inputs = value['inputs']
            inputs.update(thread_id=entry['conversation'], holding_entry_id=key,
                          previous_result=frozen['previous_result'], checkpoint_artifacts=action['artifacts'],
                          automation_parent={'task_id': row['id'], 'result_hash': digest(row['data']['result']),
                                             'purpose': 'holding-restage'},
                          user_decision_ever=bool(source.get('user_decision_ever')), user_answers=answers)
            for field in ('thread_record', 'prior_context', 'user_decisions'):
                if field in source: inputs[field] = copy.deepcopy(source[field])
            value = request('reply', {'holding_message': key}, value['owner'], inputs, revision)
            tasks._add(value)
            decision['task_id'] = value['id']
    elif verdict == 'ask_owner':
        decision['question_id'] = action['question']['id']
    _write(tasks, ACTION + key, decision)
    return decision


def _apply(ledger, entries, config, root, revision, now, *, failed=()):
    from .automation import parent_gate
    from .registry import people
    tasks = ledger.tasks
    current = _entry_map(entries)
    complete = True
    # A worker/reviewer can hold an answer continuation before application, and
    # older snapshots may already contain a triage held by whole-task rollback.
    for task_id, in list(tasks.db.execute("""
        SELECT id FROM tasks WHERE kind='research'
          AND (state IN ('held','failed') OR (state='bounced' AND
               coalesce(json_extract(request,'$.inputs.review_revisions'),0)+1>?))
          AND json_extract(request,'$.inputs.kind_tag')='triage'
          AND json_array_length(request,'$.inputs.user_answers')>0
          AND coalesce(json_extract(data,'$.triage_answers_released'),0)=0
          AND json_extract(data,'$.triage_answer_release_error') IS NULL ORDER BY rowid
    """, (config.get('automation', {}).get('max_revisions', 3),))):
        if not _ready(ledger): return False
        released = {}
        chain_valid = False
        try:
            row = tasks.get(task_id)
            parent_gate(row['request'], tasks)
            context = _answer_context(row, tasks)
            chain_valid = True
            with tasks.tx():
                for source in row['request']['inputs']['holding_entries']:
                    key = source['entry_id']
                    if row['data'].get('triage_items', {}).get(key, {}).get('state') in {'applied', 'skipped'}:
                        continue
                    decision = _release_answers(tasks, row, key, source, context,
                                                _current_source(current, key, source), now=now)
                    if decision: released[key] = decision
                tasks._update(row['id'], row['revision'], row['state'], {
                    **row['data'], 'triage_answers_released': True,
                    'reason': row['data'].get('reason') or 'Answered holding triage held; return to judgment'})
        except Exception as exc:
            complete = False
            _error(ledger, exc)
            if not chain_valid and isinstance(exc, (ValueError, KeyError, TypeError)):
                # An invalid immutable chain cannot heal on another sweep.
                # Keep the original request and a durable failure reason.
                with tasks.tx():
                    tasks._update(row['id'], row['revision'], row['state'], {
                        **row['data'],
                        'triage_answer_release_error': 'Invalid holding answer chain: ' + str(exc)[:300]})
                ledger.save()
            continue
        for key, decision in released.items():
            _sync_decision(current, key, decision)
        ledger.save()
    selected = list(tasks.db.execute("""
        SELECT id FROM tasks WHERE kind='research' AND json_extract(request,'$.inputs.kind_tag')='triage'
          AND json_extract(data,'$.triage_applied') IS NULL
          AND coalesce(json_extract(data,'$.triage_application_finished'),0)=0
          AND state IN ('approved','awaiting-user','handoff-ready','verified') ORDER BY rowid
    """))
    registered_people = people(root)
    for task_id, in selected:
        if not _ready(ledger): return False
        row = tasks.get(task_id)
        if not _passed(row): continue
        result = row['data']['result']
        try:
            frozen = _entry_map(row['request']['inputs']['holding_entries'])
        except (ValueError, KeyError, TypeError) as exc:
            complete = False
            _error(ledger, exc)
            _invalid_request(tasks, row, exc)
            ledger.save()
            continue
        context = (set(), {})
        try:
            validate_actions(result, row)
            parent_gate(row['request'], tasks)
            context = _answer_context(row, tasks)
        except Exception as exc:
            complete = False
            _error(ledger, exc)
            with tasks.tx():
                for key, source in frozen.items():
                    row = tasks.get(task_id)
                    if row['data'].get('triage_items', {}).get(key, {}).get('state') in {'applied', 'skipped', 'held'}:
                        continue
                    decision = _defer_item(tasks, row, key, {}, source, context,
                                           now=now, source_inputs=_current_source(current, key, source), exc=exc)
                    if decision: _sync_decision(current, key, decision)
            ledger.save()
            continue
        for action in result['triage_actions']:
            row = tasks.get(task_id)
            key = action['entry_id']
            if row['data'].get('triage_items', {}).get(key, {}).get('state') in {'applied', 'skipped', 'held'}:
                continue
            if action['action'] == 'restage' and not config.get('kinds', {}).get('reply'):
                continue
            if not _ready(ledger):
                ledger.save()
                return False
            try:
                decision = None
                with tasks.tx():
                    if frozen[key]['conversation'] in failed:
                        decision = _defer_item(tasks, row, key, action, frozen[key], context,
                                               now=now, source_inputs=_current_source(current, key, frozen[key]), observation=True)
                        complete = False
                    else:
                        entry = current.get(key)
                        matching = (entry and entry['conversation'] == frozen[key]['conversation'] and
                                    entry['task_id'] == frozen[key]['task_id'] and
                                    entry['source_hash'] == frozen[key]['source_hash'])
                        if matching:
                            decision = _apply_action(tasks, row, entry, frozen[key], action, context,
                                                     registered_people, root, revision)
                        if not _ready(ledger): raise _ApplySliceExhausted
                        closed = [action['question']['id']] if decision is None and action['action'] == 'ask_owner' else []
                        _record_item(tasks, row, key, {'state': 'applied' if decision else 'skipped'}, closed=closed)
                        if decision is None:
                            decision = _release_answers(tasks, row, key, frozen[key], context,
                                                        _current_source(current, key, frozen[key]),
                                                        superseded=bool(matching), now=now)
                if decision: _sync_decision(current, key, decision)
            except Exception as exc:
                complete = False
                if not isinstance(exc, _ApplySliceExhausted): _error(ledger, exc)
                with tasks.tx():
                    decision = _defer_item(tasks, tasks.get(task_id), key, action, frozen[key], context,
                                           now=now, source_inputs=_current_source(current, key, frozen[key]), exc=exc)
                if decision: _sync_decision(current, key, decision)
                if isinstance(exc, _ApplySliceExhausted):
                    ledger.save()
                    return False
        ledger.save()
    return complete


def _open_owner_conversations(tasks, *, visible_only=False, visible_questions=None):
    """Protect newer inbound too, including questions not yet applied per item."""
    conversations = set()
    for task_id, in list(tasks.db.execute("""
        SELECT id FROM tasks WHERE kind='research' AND state IN ('awaiting-user','decision-recorded')
          AND json_extract(request,'$.inputs.kind_tag')='triage'
    """)):
        row = tasks.get(task_id)
        if visible_only and row['state'] != 'awaiting-user':
            continue
        data = row['data']
        try:
            entries = row['request']['inputs']['holding_entries']
            # Legacy duplicate IDs are ambiguous across conversations. Protect
            # every matching conversation while counting the actual question once.
            protected = set()
            for action in data.get('result', {}).get('triage_actions', []):
                if (action.get('action') != 'ask_owner' or
                        action['question']['id'] in data.get('resolved_holding_questions', [])):
                    continue
                protected.update(entry['conversation'] for entry in entries
                                 if entry['entry_id'] == action['entry_id'])
                if visible_questions is not None and row['state'] == 'awaiting-user':
                    visible_questions.add((task_id, action['question']['id']))
            try:
                _entry_map(entries)
            except ValueError as exc:
                if not data.get('triage_request_error'):
                    _invalid_request(tasks, row, exc)
        except (ValueError, KeyError, TypeError) as exc:
            if not data.get('triage_request_error'):
                _invalid_request(tasks, row, exc)
            continue
        conversations.update(protected)
    return conversations


def _pending_entries(entries, open_questions, limit):
    return [entry for entry in entries if entry['conversation'] not in open_questions and
            (not entry['decision'] or (entry['decision'].get('action') == 'retry' and
                                       not entry['decision'].get('owner_escalation')))][:limit]


def reconcile(ledger, config, root, *, revision=None, now=None, sent=()):
    from .location import source_head
    from .pipeline import request
    tasks = ledger.tasks
    now = now or datetime.now(timezone.utc)
    pool, triage = settings(config)
    state = _read(tasks, KEY, {})
    enabled = (not config['paused'] and config.get('automation', {}).get('enabled') and triage['enabled'])
    if not enabled:
        # Inventory counters describe a disabled feature's last run and must
        # never look current in the owner view.
        stale = {'stale': True, 'phase_incomplete': 0}
        if state.get('counts') != stale:
            state['counts'] = stale
            _write(tasks, KEY, state)
            ledger.save()
        return counts(tasks)
    state.setdefault('counts', {})['stale'] = False
    failed = set()
    entries = _pool(ledger, state, config, root, now, sent() if callable(sent) else sent, failed=failed)
    if entries is None:
        state.setdefault('counts', {})['phase_incomplete'] = 1
        _write(tasks, KEY, state)
        ledger.save()
        return counts(tasks)
    if enabled:
        revision = revision or source_head()
        if not _apply(ledger, entries, config, root, revision, now, failed=failed):
            state['counts']['phase_incomplete'] = 1
        if not _ready(ledger):
            state['counts']['phase_incomplete'] = 1
        day = now.astimezone(timezone.utc).date().isoformat()
        scheduled = tasks.db.execute("""
            SELECT 1 FROM tasks WHERE kind='research' AND json_extract(request,'$.inputs.kind_tag')='triage'
              AND (json_extract(request,'$.inputs.triage_day')=? OR id=?) LIMIT 1
        """, (day, 'research-' + digest({'kind_tag': 'triage', 'day': day})[:32])).fetchone()
        active = tasks.db.execute("""
            SELECT 1 FROM tasks WHERE kind='research' AND json_extract(request,'$.inputs.kind_tag')='triage'
              AND state IN ('queued','provisioning','admitting','running','admission-unknown','provision-unknown',
                            'credit-wait','bounced','awaiting-review','approved')
              AND json_extract(data,'$.triage_applied') IS NULL
              AND (state!='bounced' OR
                   coalesce(json_extract(request,'$.inputs.review_revisions'),0)+1<=?) LIMIT 1
        """,
            (config.get('automation', {}).get('max_revisions', 3),)).fetchone()
        visible_questions = set()
        open_questions = _open_owner_conversations(tasks, visible_questions=visible_questions)
        pending = _pending_entries(entries, open_questions, pool['max_entries'])
        if (pending and now.hour >= triage['hour_utc'] and not scheduled and not active and
                config.get('kinds', {}).get('research') and config.get('kinds', {}).get('reply') and _ready(ledger)):
            selected = [{k: v for k, v in entry.items() if k != 'decision'} for entry in pending[:triage['max_items']]]
            selected = _freeze_entries(ledger, selected)
            value = request('research', {'kind_tag': 'triage', 'day': day}, 'holding-pool-triage',
                            {'automation_contract': 1, 'kind_tag': 'triage', 'triage_day': day,
                             'holding_entries': selected, 'instructions': TRIAGE_INSTRUCTION}, revision)
            with tasks.tx(): tasks._add(value)
            ledger.save()
    # Pool state carries references only. Full evidence belongs to source tasks
    # and the immutable reviewed request, never a second mutable thread cache.
    pending = _pending_entries(entries, open_questions, pool['max_entries'])
    state['pool'] = [{key: entry[key] for key in ('entry_id', 'message_id', 'conversation', 'task_id')} for entry in pending]
    restaged, owner_visible = tasks.db.execute("""
        SELECT coalesce(sum(json_extract(payload,'$.action')='restage'),0),
               coalesce(sum((json_type(payload,'$.owner_escalation')='object') AND
                            coalesce(json_extract(payload,'$.resolved'),0)=0),0)
        FROM pipeline_state WHERE key LIKE ?
    """, (ACTION + '%',)).fetchone()
    state['counts'].update(pool_entries=len(pending),
        triage_tasks_staged=tasks.db.execute("SELECT count(*) FROM tasks WHERE kind='research' "
            "AND json_extract(request,'$.inputs.kind_tag')='triage'").fetchone()[0],
        escalations_staged=restaged,
        owner_visible_escalations=owner_visible + len(visible_questions))
    _write(tasks, KEY, state)
    ledger.save()
    return counts(tasks)
