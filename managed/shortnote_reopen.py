"""SQLite adapter for the signed short-note reopen policy."""
import json
import re
import subprocess
import tempfile

from . import send_journal
from .note_chain import _attachment, _descriptors, _fields, _packet, call_native
from .queue import canonical, digest, require

ARTIFACT_PREFIX = 'shortnote-reopen-artifacts:'


class Retryable(ValueError):
    """The signed control stays pending until the evidence can be reconciled."""


def native(operation, **evidence):
    result = call_native({'schema': 'outreach.shortnote-reopen.v1', 'operation': operation, **evidence},
                         program='outreach-creation-recovery', label='Short-note reopen',
                         input_bound=224 * 1024 * 1024)
    if isinstance(result, dict):
        if result.get('retryable'):
            raise Retryable(result['error'])
        require('error' not in result, result.get('error'))
    return result


def mail_packets(row):
    data = row['data']
    result = data['result'] if isinstance(data.get('result'), dict) else {}
    intent = data.get('draft_revision_intent')
    return (data.get('packet_override') or result.get('packet') or {},
            intent.get('packet') if isinstance(intent, dict) else None)


def project(row, *, attachments=True):
    inputs = row['request']['inputs']
    projected = _fields(row, ('id', 'kind', 'state', 'owner', 'revision'))
    id_fields = ('id', 'result_id', 'result_ids', 'problem_id', 'problem_ids')
    fields = _fields(inputs, (*id_fields, 'automation_parent', 'note_sources', 'selected_inputs'))
    if 'selected_inputs' in fields:
        fields['selected_inputs'] = _descriptors(fields['selected_inputs'])
    fields['pipeline'] = _fields(inputs.get('pipeline'), (*id_fields, 'note_task_id', 'note_result_hash'))
    fields['result'] = _fields(inputs.get('result'), id_fields)
    if isinstance(inputs.get('note'), dict):
        fields['note'] = _fields(inputs['note'], ('task_id',))
        projected['_embedded_note_hash'] = digest(inputs['note'])
    projected['request'] = {'inputs': fields}
    original = row['data']
    data = projected['data'] = _fields(original, (
        'draft_intent', 'draft_receipt', 'sent_receipt', 'mathesis_delivery', 'note_chain',
        'publication_loop', 'doi', 'public_record', 'publication_receipt', 'draft_revision_intent'))
    result = original['result'] if isinstance(original.get('result'), dict) else {}
    data['result'] = _fields(result, ('note_sources', 'doi', 'public_record'))
    if row['kind'] == 'mathesis':
        execution = ('agent_id', 'owned_sandbox_id', 'pool_sandbox_id', 'cleanup')
        data.update(_fields(original, execution))
        for key in ('operation_id', 'response_id', 'create_body', 'create_key', 'command_key',
                    'response_text', 'prompt', 'review'):
            if key in original:
                data[key] = None
        if 'result' not in original:
            data.pop('result')
        if isinstance(original.get('execution_history'), list):
            data['execution_history'] = [_fields(item, execution) for item in original['execution_history']]
    if isinstance(original.get('thread_inputs'), dict) and 'selected_inputs' in original['thread_inputs']:
        data['thread_inputs'] = {'selected_inputs': _descriptors(original['thread_inputs']['selected_inputs'])}
    if row['kind'] in {'reply', 'firstcontact'}:
        packet, replacement = mail_packets(row)
        data['result']['packet'] = _packet(packet, reply=attachments, receipt=False)
        if isinstance(intent := original.get('draft_revision_intent'), dict) and intent:
            data['draft_revision_intent'] = {'packet': _packet(replacement, reply=attachments, receipt=False)}
    return projected


def configured_limit(config):
    """Pass missing settings through to the native BOUNCE gate."""
    settings = config.get('automation') if isinstance(config, dict) else None
    return settings.get('max_revisions') if isinstance(settings, dict) else None


def preflight(ledger, value, secret, *, config=None):
    tasks = ledger.tasks
    seen = tasks.db.execute('SELECT 1 FROM control_events WHERE id=?', (digest(value),)).fetchone()
    evidence = {'max_revisions': configured_limit(config)}
    if not seen and isinstance(value.get('task_id'), str):
        evidence['row'] = tasks.get(value['task_id'])
        rows = tasks.of_kinds('shortnote', 'mathesis', 'reply', 'firstcontact')
        evidence['rows'] = [project(row, attachments=False) for row in rows]
        tables = {r[0] for r in tasks.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table, columns in (('attempts', 'item,status'), ('items', 'id,state')):
            evidence[table] = [dict(r) for r in tasks.db.execute(f'SELECT {columns} FROM {table}')] if table in tables else []
        evidence['states'] = [{'key': r[0], 'payload': json.loads(r[1])} for r in tasks.db.execute(
            "SELECT key,payload FROM pipeline_state WHERE key LIKE 'publication-selection:%' OR key='sandbox_pool'")]
        evidence['journals'] = [entry for _, entry in send_journal.entries(ledger)]
    plan = native('plan', envelope=value, key=secret, seen=bool(seen), **evidence)
    if plan.get('replay'):
        return plan
    # Let the native policy refuse stale controls and unreconciled executions
    # before decoding any historical mail attachments. A bounced note must
    # also be checked for links even though it won't create an attachment hold.
    if evidence['row']['data']['result'].get('artifacts') and any(
            isinstance(packet, dict) and packet.get('attachments')
            for row in rows if row['kind'] in {'reply', 'firstcontact'}
            for packet in mail_packets(row)):
        evidence['rows'] = [project(row) for row in rows]
        plan = native('plan', envelope=value, key=secret, seen=False, **evidence)
    inventory = getattr(ledger.releases, 'send_journal_assets', None)
    if plan.get('mail_linked'):
        if not callable(inventory):
            raise Retryable('Mail delivery journal is unavailable')
        from .control import input_identity
        known = set(ledger.ingestion_receipts())
        known.update(input_identity(entry['asset']) for entry in evidence['journals']
                     if entry.get('resolution') == 'retired')
        try:
            unseen = any(input_identity(asset) not in known for asset in inventory())
        except (OSError, RuntimeError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as exc:
            raise Retryable('Mail delivery journal is unavailable') from exc
        if unseen:
            raise Retryable('Mail delivery journal needs reconciliation before reopening')
    identities = plan.get('publication_identities', [])
    if artifact := plan.get('publication_artifact'):
        from .publication import download
        try:
            with tempfile.TemporaryDirectory() as folder:
                raw = download(evidence['row'], artifact['name'], folder, ledger.releases).read_bytes().decode()
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
            raise Retryable('Short-note publication evidence is unavailable') from exc
        metadata = native('publication-identity', artifact=artifact, raw=raw)
        if metadata not in identities:
            identities.append(metadata)
    if identities:
        from .publication import notes, Publications
    for metadata in identities:
        try:
            github = Publications(ledger.releases.repo)
            release = github.release(notes.w.tag_for(metadata['id']))
            if release and 'id' in release:
                raw = github.run('api', '--paginate', '--slurp',
                                 f'repos/{github.repo}/releases/{release["id"]}/assets?per_page=100')
                pages = json.loads(raw)
                if not isinstance(pages, list) or any(not isinstance(page, list) for page in pages):
                    raise Retryable('Short-note publication evidence is unavailable')
                release = {**release, 'assets': [asset for page in pages for asset in page]}
        except (OSError, RuntimeError, ValueError, AttributeError, subprocess.SubprocessError) as exc:
            raise Retryable('Short-note publication evidence is unavailable') from exc
        native('public-release', metadata=metadata, release=release)
    return plan


def ingest(ledger, value, secret, *, config=None):
    require(isinstance(value, dict), 'Invalid short-note reopen request')
    tasks = ledger.tasks
    with tasks.tx():
        plan = preflight(ledger, value, secret, config=config)
        if plan.get('replay'):
            return
        event = digest(value)
        if plan['artifacts']['sha256']:
            tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                             (ARTIFACT_PREFIX + event, canonical(plan['artifacts'])))
        row = tasks.get(value['task_id'])
        tasks._review_transition(row, {**row['data'], 'review': plan['review']}, value, event)
        for edit in plan['mathesis']:
            child = tasks.get(edit['id'])
            data = {**child['data'], **edit['data']}
            data.pop('mathesis_delivery', None)
            tasks._update(child['id'], child['revision'], 'superseded', data)
        for task_id in plan['mail']:
            mail = tasks.get(task_id)
            tasks._update(task_id, mail['revision'], 'held', {**mail['data'], 'reason': plan['mail_hold']})


def attachment_gate(tasks, packet):
    if not packet.get('attachments'):
        return
    states = [{'key': key, 'payload': json.loads(payload)} for key, payload in tasks.db.execute(
        'SELECT key,payload FROM pipeline_state WHERE key GLOB ?', (ARTIFACT_PREFIX + '*',))]
    if not states:
        return
    attachments = [_attachment(item) for item in packet['attachments']]
    hashes = [item['content_sha256'] for item in attachments if isinstance(item, dict)
              and 'content_b64' not in item and isinstance(item.get('content_sha256'), str)
              and re.fullmatch(r'[0-9a-f]{64}', item['content_sha256'])]
    matching = set(hashes).intersection(sha for state in states for sha in state['payload']['sha256'])
    if not matching and len(hashes) == len(attachments):
        return
    rows = [row for row in tasks.of_kinds('shortnote')
            if row['state'] in {'approved', 'handoff-ready', 'verified'}]
    native('attachment-gate', packet={'attachments': attachments}, states=states, rows=rows)
