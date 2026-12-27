"""Serialized ledger adapter for the native held-first-contact policy."""
import json
import subprocess

from .location import paper_held_mode, source_head
from .note_chain import call_native
from .queue import GateError, canonical, digest, require
from .registry import gate_reads, read
from .thread_staging import build_request
from .tick import unit

MODE_HOLD = 'paper-held-mode-hold'
RECIPIENT_BLOCK = 'Paper-held recipient '
THREAD_DISENGAGED = 'thread-disengaged'
INSTRUCTIONS = (
    'Deliver the verified result in inputs.converted_firstcontact to the authors of its '
    'source paper in this existing research thread. Address the recorded To authors and '
    'copy the recorded Cc coauthors. Use the recorded To and Cc plan in place of '
    'the ordinary reply-all rule when drafting and reviewing this conversion. Recall our '
    'earlier letter in one sentence and give the readable proof in the body. Apply the '
    'first-contact content and credit rules. Introduce Mathesis at most once per correspondent.'
)
SOURCE_SENTENCE = (
    ' In a separate sentence, introduce trureturing as our AI orchestration system that '
    'connects knowledge and state that this result came from it.'
)
EXCLUDED_CC_SENTENCE = (
    ' You may credit coauthors in inputs.converted_firstcontact.excluded_cc by name in the body. '
    'Do not address or copy them. Keep their addresses and exclusion reasons out of the letter.'
)


def _native(**fields):
    return call_native({'schema': 'outreach.paper-held.v1', **fields},
                       program='outreach-creation-recovery', label='Paper-held conversion')


def _tables(root):
    tables = {}
    for table in ('contacts', 'threads', 'refusals', 'decisions'):
        try:
            tables[table] = read(root, table)
        except FileNotFoundError:
            if table not in {'threads', 'decisions'}:
                raise
    return tables


def _pending_packets(tasks, exclude=''):
    if not tasks.db.execute("SELECT 1 FROM sqlite_master WHERE name='attempts'").fetchone():
        return []
    rows = tasks.db.execute("""
        SELECT versions.packet FROM attempts JOIN items ON items.id=attempts.item
        JOIN versions ON versions.item=items.id AND versions.version=items.version
        WHERE attempts.status IN ('sending', 'unknown', 'accepted') AND attempts.item<>?
    """, (exclude,))
    packets = [json.loads(packet) for packet, in rows]
    return [{key: packet.get(key, []) for key in ('to', 'cc')} for packet in packets]


def mode_hold(row, config):
    return (row['request']['inputs'].get('converted_firstcontact') is not None
            and paper_held_mode(config) == 'hold')


def resume_queued(ledger, config):
    if config['paused'] or not config['kinds'].get('reply') or paper_held_mode(config) != 'thread-reply':
        return
    tasks = ledger.tasks
    ids = tasks.db.execute("""
        SELECT id FROM tasks WHERE kind='reply' AND state='held'
        AND json_extract(data,'$.reason')=?
        AND json_extract(data,'$.hold_kind') IS NULL
        AND json_type(request,'$.inputs.converted_firstcontact')='object'
        ORDER BY rowid
    """, (MODE_HOLD,)).fetchall()
    for task_id, in ids:
        row = tasks.get(task_id)
        data = dict(row['data'])
        del data['reason']
        tasks.update(task_id, row['revision'], 'queued', data)
    if ids:
        ledger.save()


def check_added(converted, added, root, *, phase, config=None, tasks=None, task_id='', problem_ids=(),
                participants=(), source_recipients=(), superseded_to=None):
    answer = _native(phase=phase, converted=converted, added=sorted(added), tables=_tables(root),
                     superseded_to=superseded_to,
                     participants=sorted(participants), source_recipients=source_recipients,
                     config=config, problem_ids=list(problem_ids), pending_packets=_pending_packets(tasks, task_id) if tasks else [])
    require('error' not in answer, answer.get('error'))
    return answer['keys']


def preflight_predecessors(converted, root):
    answer = _native(phase='predecessors', converted={'to': converted['to']},
                     tables={key: read(root, key) for key in ('contacts', 'refusals')})
    require('error' not in answer, answer.get('error'))
    return answer['predecessors']


def mailbox_context(converted, root, *, hydration=False):
    """Project live registry evidence for this read only, never into the staged request."""
    answer = _native(phase='bounce-context' if hydration else 'mailbox-context',
                     converted={key: converted[key] for key in ('to', 'cc')},
                     tables={key: read(root, key) for key in ('contacts', 'refusals')})
    require('error' not in answer, answer.get('error'))
    context = answer['context']
    if hydration:
        return context
    return {key: context[key] for key in ('to_predecessors', 'bounce_context')}


def without_delivery_failures(messages, account, context, *, hydration=False):
    """Ask the native classifier once per batch, keeping attachments out of the request."""
    if hydration:
        if not messages or not context or not context.get('unavailable'):
            return messages
    elif isinstance(context, dict) and context.get('reply_refusals') == [] and not context.get('unavailable'):
        # Only an explicitly empty refusal list permits skipping the native write check.
        return messages
    fields = ('from', 'toRecipients', 'ccRecipients', 'isDraft', 'internetMessageHeaders', 'dsn_fields', 'body')
    projected = [{key: m[key] for key in fields if key in m} for m in messages]
    answer = _native(phase='hydration-failures' if hydration else 'delivery-failures',
                     account=account, bounce_context=context, messages=projected)
    require('error' not in answer, answer.get('error'))
    failures = answer.get('failures')
    require(isinstance(failures, list) and len(failures) == len(messages)
            and all(type(flag) is bool for flag in failures), 'Invalid delivery-failure classification')
    return [m for m, failed in zip(messages, failures) if not failed]


def recipient_exception(converted, packet, anchor, participants, predecessors):
    answer = _native(phase='preflight', converted={key: converted[key] for key in ('to', 'cc')},
                     packet={key: packet[key] for key in ('to', 'cc')}, anchor=sorted(anchor),
                     participants=sorted(participants), predecessors=predecessors)
    require('error' not in answer, answer.get('error'))
    return answer['exception']


def check_thread(thread):
    answer = _native(phase='thread', thread=thread)
    require('error' not in answer, answer.get('error'))


def packet_recipients(plan, packet):
    require(all(set(packet[field]) == set(plan[field]) for field in ('to', 'cc')),
            RECIPIENT_BLOCK + 'To/Cc differ from the converted author plan. Use the planned To and Cc.')


def delivery_keys(row, packet, policy, config, root, tasks):
    converted = row['request']['inputs'].get('converted_firstcontact')
    if converted is None:
        return []
    exception = policy.get('recipient_exception') or {}
    return check_added(converted, exception.get('added', ()), root, phase='delivery',
                       superseded_to=exception.get('superseded_to'),
                       config=config, tasks=tasks, task_id=row['id'], problem_ids=packet['problem_ids'])


def _reply_projection(row):
    def target(inputs):
        if not isinstance(inputs, dict):
            return {}
        thread = inputs.get('thread')
        return {**{key: inputs[key] for key in ('thread_id', 'thread_ref', 'user_decision_ever', 'latest_inbound_message_id',
                                                'latest_sent_message_id') if key in inputs},
                'thread': [{'internetMessageId': message.get('internetMessageId')}
                           for message in (thread if isinstance(thread, list) else ())
                           if isinstance(message, dict)]}

    inputs = row['request']['inputs']
    data = row['data']
    request_inputs = target(inputs)
    for key in ('thread_record', 'converted_firstcontact'):
        if key in inputs:
            request_inputs[key] = inputs[key]
    receipt = data.get('draft_receipt')
    # Preserve receipt presence for supersession without trusting malformed identity data.
    draft_receipt = None if receipt is None else {}
    if isinstance(receipt, dict):
        draft_receipt = {'conversationId': receipt.get('conversationId')}
    result = data.get('result')
    return {'id': row['id'], 'revision': row['revision'], 'state': row['state'], 'request': {'inputs': request_inputs},
            'data': {'reason': data.get('reason'), 'thread_inputs': target(data.get('thread_inputs')),
                     **{key: data[key] for key in ('affected_addresses', 'hold_reason') if key in data},
                     'packet_override': target(data.get('packet_override')),
                     'result': {'packet': target(result.get('packet') if isinstance(result, dict) else None)},
                     'sent_receipt': bool(data.get('sent_receipt')),
                     'owner_draft_close': data.get('owner_draft_close'),
                     'draft_receipt': draft_receipt,
                     'stale_draft_replacement': data.get('stale_draft_replacement'),
                     'superseded_by': data.get('superseded_by')}}


def _supersede_held(ledger, config, tables, held, revision):
    from .send_journal import entries
    tasks = ledger.tasks
    with tasks.tx():
        replies = {}
        linked = {task_id for task_id, in tasks.db.execute("""
            SELECT json_extract(data,'$.successor') FROM tasks
            WHERE kind='firstcontact' AND state='superseded'
        """)}
        for task_id, in held:
            row = tasks.get(task_id)
            plan = row['request']['inputs']['converted_firstcontact']
            # Preserve evidence keys, including empty receipts, without passing their contents.
            data = dict.fromkeys(row['data'])
            data['hold_kind'] = row['data'].get('hold_kind')
            data['hold_reason'] = row['data'].get('hold_reason')
            recipients = {key: plan.get(key) for key in ('to', 'cc')}
            replies[task_id] = {'id': task_id, 'revision': row['revision'], 'state': row['state'],
                                'has_predecessor': task_id in linked,
                                'delivery_attempted': tasks.delivery_attempted(task_id), 'data': data,
                                'request': {'inputs': {'converted_firstcontact': recipients}}}
        fields = dict(phase='supersede', config=config, tables=tables, converted_replies=list(replies.values()),
                      journal_entries=[entry for _, entry in entries(ledger)])
        # Cache only a successful empty result, under the same writer snapshot.
        # Journal barriers, attempts and predecessor links can change without a reply revision.
        key = 'paper-held-supersessions:v1'
        binding = canonical(digest([revision, fields]))
        saved = tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?', (key,)).fetchone()
        if saved and saved[0] == binding:
            return []
        edits = _native(**fields)
        if edits == []:
            tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)', (key, binding))
        for edit in edits:
            old = tasks.get(edit['id'])
            require(old['state'] == 'held' and old['revision'] == edit['revision'] == replies[old['id']]['revision']
                    and set(edit['supersede']) == {'reason', 'affected_addresses'}, 'Invalid paper-held supersession')
            tasks._update(old['id'], old['revision'], 'superseded', {**old['data'], **edit['supersede']})
    return [edit['id'] for edit in edits]


def _firstcontact_ids(tasks, attempt_filter):
    return tasks.db.execute(f"""
        SELECT id FROM tasks WHERE kind='firstcontact' AND
          (state='held' OR (state='superseded' AND EXISTS (
            SELECT 1 FROM tasks AS reply WHERE reply.id=json_extract(tasks.data,'$.successor')
            AND reply.state='superseded'
            AND json_type(reply.request,'$.inputs.converted_firstcontact')='object')))
          AND (json_extract(data,'$.reason')='paper-author-already-contacted'
               OR json_extract(data,'$.reason') GLOB 'First-contact index gate refused *')
          {attempt_filter}
          AND json_extract(data,'$.draft_intent') IS NULL
          AND json_extract(data,'$.draft_receipt') IS NULL
          AND json_extract(data,'$.sent_receipt') IS NULL
        ORDER BY rowid
    """).fetchall()


def convert(ledger, config, root, revision, *, reply_budget=None):
    if (paper_held_mode(config) != 'thread-reply' or config['paused']
            or not config['kinds'].get('reply') or not config['kinds'].get('firstcontact')):
        return []
    tasks = ledger.tasks
    attempt_filter = ('AND NOT EXISTS (SELECT 1 FROM attempts WHERE item=tasks.id)'
                      if tasks.db.execute("SELECT 1 FROM sqlite_master WHERE name='attempts'").fetchone()
                      else '')
    held = tasks.db.execute("""
        SELECT id FROM tasks WHERE kind='reply' AND state='held'
        AND json_type(request,'$.inputs.converted_firstcontact')='object' ORDER BY rowid
    """).fetchall()
    ids = [] if held or reply_budget == 0 else _firstcontact_ids(tasks, attempt_filter)
    if not held and not ids:
        return []
    with unit(ledger, 'advance', 'paper-held-conversion') as ready, gate_reads({}):
        if not ready:
            return []
        superseded, rows, edits = [], [], []
        try:
            revision = revision or source_head()
            if held:
                registry = {key: read(root, key) for key in ('contacts', 'refusals')}
                superseded = _supersede_held(ledger, config, registry, held, revision)
                # Read predecessors after the writer advances their revisions. Only staging needs a slot.
                if reply_budget != 0:
                    ids = _firstcontact_ids(tasks, attempt_filter)
            if ids:
                tables = _tables(root)
                # Reconsider a failed staging gate when its inputs change.
                binding = digest([tables, revision])
                rows = [tasks.get(rec[0]) for rec in ids]
                for row in rows:
                    row['staging_blocked'] = row['data'].get('paper_held_staging_binding') == binding
                attempts = (tasks.db.execute("SELECT item FROM attempts WHERE status IN "
                                             "('sending','unknown','accepted','verified')")
                            if attempt_filter else ())
                send_pending = {item for item, in attempts}
                replies, converted = [], []
                for task_id, in tasks.db.execute("SELECT id FROM tasks WHERE kind='reply' ORDER BY rowid"):
                    reply = _reply_projection(tasks.get(task_id))
                    if reply['request']['inputs'].get('converted_firstcontact') is not None:
                        converted.append({**reply, 'send_pending': task_id in send_pending})
                    else:
                        replies.append(reply)
                edits = _native(phase='stage', config=config, tables=tables, rows=rows, budget=reply_budget,
                                replies=replies, converted_replies=converted,
                                pending_packets=_pending_packets(tasks))
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            ledger.connector_errors.append({'connector': 'paper-held conversion', 'error': type(exc).__name__})
        revisions = {row['id']: row['revision'] for row in rows}
        changed = set()
        for edit in edits:
            old = tasks.get(edit['id'])
            require(old['revision'] == edit['revision'] == revisions.get(old['id'])
                    and old['state'] in {'held', 'superseded'}, 'Stale paper-held selection')
            selection = edit['selection']
            outcome = selection if isinstance(selection, str) else None
            if outcome is None:
                try:
                    changed.update(_stage(tasks, old, selection, revisions, root, revision))
                except GateError as exc:
                    outcome = 'thread-gate-blocked: ' + str(exc)
                except (OSError, TypeError, ValueError, KeyError) as exc:
                    outcome = 'row-error: ' + (str(exc) or type(exc).__name__)
            if outcome is not None:
                data = {**old['data'], 'paper_held_conversion': outcome}
                data.pop('paper_held_staging_binding', None)
                if outcome.startswith('thread-gate-blocked: '):
                    data['paper_held_staging_binding'] = binding
                if data != old['data']:
                    with tasks.tx():
                        tasks._update(old['id'], old['revision'], old['state'], data, event_reason=outcome)
                    changed.add(old['id'])
        if changed or superseded:
            ledger.save()
        return superseded + [row['id'] for row in rows if row['id'] in changed]


def _stage(tasks, old, selection, revisions, root, revision):
    successor = selection.get('successor')
    request = None
    if successor is None:
        converted = selection['converted_firstcontact']
        instructions = INSTRUCTIONS + SOURCE_SENTENCE if converted['cc'] else INSTRUCTIONS
        if converted.get('excluded_cc'):
            instructions += EXCLUDED_CC_SENTENCE
        request = build_request(selection['thread_id'], 'reply', instructions, root, revision)
        lineage = [old['id'], selection['thread_id']]
        if previous := old['data'].get('successor'):
            lineage.append(previous)
        successor = request['id'] = 'reply-' + digest(lineage)[:32]
        request['inputs']['converted_firstcontact'] = converted
        if selection.get('user_decision_ever'):
            request['inputs']['user_decision_ever'] = True
    staged = []
    with tasks.tx():
        if request is not None:
            answers = []
            for source in selection.get('carry_from', ()):
                previous = tasks.get(source['id'])
                require(previous['revision'] == source['revision'] and previous['state'] == 'superseded'
                        and previous['kind'] == 'reply', 'Stale paper-held answer source')
                answers.extend(previous['request']['inputs'].get('user_answers') or [])
                answers.extend(previous['data'].get('carried_user_answers') or [])
            tasks._add(request)
            if answers:
                tasks._carry_user_answers(tasks.get(successor), answers)
        reply_state = tasks.get(successor)['state']
        for prior in selection['predecessors']:
            predecessor = tasks.get(prior['id'])
            require(prior['revision'] == revisions[prior['id']]
                    and predecessor['state'] in {'held', 'superseded'}, 'Stale paper-held predecessor')
            data = {**predecessor['data'], 'successor': successor}
            if not data.get('paper_held_conversion', '').startswith('row-error:'):
                data['paper_held_conversion'] = 'staged'
            data.pop('paper_held_staging_binding', None)
            data.pop('paper_held_reply_outcome', None)
            event = 'Paper-held first contact converted to a thread reply'
            if reply_state in {'no-reply', 'failed', 'owner-discarded'}:
                data['paper_held_reply_outcome'] = reply_state
                event = 'Paper-held reply ended ' + reply_state
            tasks._update(predecessor['id'], predecessor['revision'], 'superseded', data,
                          event_reason=event)
            staged.append(predecessor['id'])
    return staged
