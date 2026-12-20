"""SQLite adapter for the signed short-note reopen policy."""
import json
import subprocess
import tempfile

from . import send_journal
from .note_chain import _attachment, _fields, call_native
from .queue import digest, require


def native(operation, **evidence):
    result = call_native({'schema': 'outreach.shortnote-reopen.v1', 'operation': operation, **evidence},
                         program='outreach-creation-recovery', label='Short-note reopen',
                         input_bound=224 * 1024 * 1024)
    if isinstance(result, dict):
        require('error' not in result, result.get('error'))
    return result


def project(row):
    inputs = row['request']['inputs']
    projected = _fields(row, ('id', 'kind', 'state', 'owner', 'revision'))
    id_fields = ('id', 'result_id', 'result_ids', 'problem_id', 'problem_ids')
    fields = _fields(inputs, (*id_fields, 'automation_parent', 'note_sources'))
    fields['pipeline'] = _fields(inputs.get('pipeline'), (*id_fields, 'note_task_id', 'note_result_hash'))
    fields['result'] = _fields(inputs.get('result'), id_fields)
    if isinstance(inputs.get('note'), dict):
        fields['note'] = _fields(inputs['note'], ('task_id',))
        projected['_embedded_note_hash'] = digest(inputs['note'])
    projected['request'] = {'inputs': fields}
    original = row['data']
    data = projected['data'] = _fields(original, (
        'draft_intent', 'draft_receipt', 'sent_receipt', 'mathesis_delivery', 'note_chain',
        'publication_loop', 'doi', 'public_record', 'publication_receipt'))
    result = original.get('result') or {}
    data['result'] = _fields(result, ('note_sources', 'doi', 'public_record'))
    if row['kind'] in {'reply', 'firstcontact'}:
        packet = original.get('packet_override') or result.get('packet') or {}
        data['result']['packet'] = {'attachments': [_attachment(a) for a in packet.get('attachments', [])]}
    return projected


def preflight(ledger, value, secret):
    tasks = ledger.tasks
    seen = tasks.db.execute('SELECT 1 FROM control_events WHERE id=?', (digest(value),)).fetchone()
    evidence = {}
    if not seen and isinstance(value.get('task_id'), str):
        evidence['row'] = tasks.get(value['task_id'])
        evidence['rows'] = [project(row) for row in tasks.of_kinds('shortnote', 'mathesis', 'reply', 'firstcontact')]
        tables = {r[0] for r in tasks.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table, columns in (('attempts', 'item,status'), ('items', 'id,state')):
            evidence[table] = [dict(r) for r in tasks.db.execute(f'SELECT {columns} FROM {table}')] if table in tables else []
        evidence['states'] = [{'key': r[0], 'payload': json.loads(r[1])} for r in tasks.db.execute(
            "SELECT key,payload FROM pipeline_state WHERE key LIKE 'publication-selection:%'")]
        evidence['journals'] = [entry for _, entry in send_journal.entries(ledger)]
    plan = native('plan', envelope=value, key=secret, seen=bool(seen), **evidence)
    inventory = getattr(ledger.releases, 'send_journal_assets', None)
    if plan.get('mail_linked') and callable(inventory):
        from .control import input_identity
        known = set(ledger.ingestion_receipts())
        known.update(input_identity(entry['asset']) for entry in evidence['journals']
                     if entry.get('resolution') == 'retired')
        try:
            unseen = any(input_identity(asset) not in known for asset in inventory())
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            raise ValueError('Mail delivery journal is unavailable') from exc
        require(not unseen, 'Mail delivery journal needs reconciliation before reopening')
    if artifact := plan.get('publication_artifact'):
        from .publication import download, notes, Publications
        try:
            with tempfile.TemporaryDirectory() as folder:
                raw = download(evidence['row'], artifact['name'], folder, ledger.releases).read_bytes().decode()
            metadata = native('publication-identity', artifact=artifact, raw=raw)
            release = Publications(ledger.releases.repo).release(notes.w.tag_for(metadata['id']))
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            raise ValueError('Short-note publication evidence is unavailable') from exc
        native('public-release', metadata=metadata, release=release)
    return plan


def ingest(ledger, value, secret):
    require(isinstance(value, dict), 'Invalid short-note reopen request')
    tasks = ledger.tasks
    with tasks.tx():
        plan = preflight(ledger, value, secret)
        if plan.get('replay'):
            return
        row = tasks.get(value['task_id'])
        tasks._review_transition(row, {**row['data'], 'review': plan['review']}, value, digest(value))
        for edit in plan['mathesis']:
            child = tasks.get(edit['id'])
            data = {**child['data'], **edit['data']}
            data.pop('mathesis_delivery', None)
            tasks._update(child['id'], child['revision'], 'superseded', data)
        for task_id in plan['mail']:
            mail = tasks.get(task_id)
            tasks._update(task_id, mail['revision'], 'held', {**mail['data'], 'reason': plan['mail_hold']})
