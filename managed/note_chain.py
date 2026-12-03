"""Mechanical coordinator adapter for the native direct-note reducer.

Selection, gates, version ownership, reservations and recovery are Rust decisions.
The only existing Python validation boundary is short_notes.workflow.prepare.
"""
import base64
import json
import os
from pathlib import Path
import subprocess
import tempfile

from .location import ENGINE_ROOT
from .queue import canonical, digest, require
from . import recording
from .tick import units, allowed

SCHEMA = 'outreach.note-chain.v1'
# Two reviewed files plus their public readbacks, each at the existing 30 MiB
# limit, require 160 MiB of base64 before snapshot and evidence overhead.
MAX_JSON = 224 * 1024 * 1024


def native(request):
    raw = canonical(request)
    require(len(raw.encode()) <= MAX_JSON, 'Note-chain input exceeds bound')
    result = subprocess.run([str(ENGINE_ROOT / 'rust/target/release/outreach-note-chain')],
                            input=raw, text=True, capture_output=True, timeout=30, check=True)
    require(len(result.stdout.encode()) <= 32 * 1024 * 1024, 'Note-chain response exceeds bound')
    value = json.loads(result.stdout)
    require(isinstance(value, dict) and value.get('schema') == SCHEMA
            and value.get('snapshot_hash') == digest(request['snapshot'])
            and isinstance(value.get('edits'), list)
            and (value.get('effect') is None or isinstance(value['effect'], dict))
            and (value.get('reservation') is None or isinstance(value['reservation'], dict)),
            'Invalid native note-chain response')
    require(set(value) == {'schema', 'snapshot_hash', 'edits', 'reservation', 'effect', 'reason'}
            and isinstance(value['reason'], str), 'Invalid native note-chain response fields')
    rows = {row['id']: row for row in request['snapshot']['rows']}
    changed = set()
    for change in value['edits']:
        require(isinstance(change, dict) and set(change) == {'id', 'revision', 'state', 'data'}
                and change['id'] in rows and change['id'] not in changed
                and type(change['revision']) is int and change['revision'] == rows[change['id']]['revision']
                and isinstance(change['state'], str) and isinstance(change['data'], dict),
                'Invalid native task edit')
        changed.add(change['id'])
    reservation = value['reservation']
    if reservation is not None:
        require(set(reservation) == {'key', 'value'} and isinstance(reservation['key'], str)
                and reservation['key'].startswith('mathesis-collection:')
                and isinstance(reservation['value'], dict), 'Invalid native reservation')
    effect = value['effect']
    if effect is not None:
        require(not value['edits'] and reservation is None and set(effect) == {'kind', 'payload'}
                and effect['kind'] in {'download', 'validate-package', 'post', 'readback'},
                'Invalid native effect')
        payload = effect['payload']
        row = rows[request['task_id']]
        if effect['kind'] == 'download':
            require(isinstance(payload, list) and all(a in row['data']['result']['artifacts']
                    and Path(a['name']).name == a['name'] for a in payload), 'Invalid native download')
        else:
            require(isinstance(payload, dict), 'Invalid native effect payload')
        if effect['kind'] in {'post', 'readback'}:
            frozen = row['data'].get('mathesis_delivery', {}).get('envelope')
            require(isinstance(frozen, dict) and payload == (frozen if effect['kind'] == 'post' else frozen['metadata']),
                    'Native effect differs from frozen intent')
        if effect['kind'] == 'post':
            require(request.get('saved', {}).get('snapshot_hash') == value['snapshot_hash'],
                    'Native POST lacks saved snapshot acknowledgement')
    return value


def snapshot(ledger, config, root):
    from .policy import policy_text
    root = Path(root)
    tables = {name: json.loads((root / 'tables' / (name + '.json')).read_bytes())
              for name in ('decisions', 'results', 'contacts', 'threads', 'refusals')}
    tables['author_policy'] = json.loads(policy_text('managed/submission/author-policy.json', data_root=root))
    states = [{'key': key, 'payload': json.loads(payload)}
              for key, payload in ledger.tasks.db.execute('SELECT key,payload FROM pipeline_state ORDER BY key')]
    return {'config': config, 'rows': ledger.tasks.all(), 'tables': tables,
            'ledger_tables': {'pipeline_state': {'rows': states}},
            'reservations': {r['key']: r['payload'] for r in states if r['key'].startswith('mathesis-collection:')}}


def apply(ledger, config, root, request, response):
    """All returned edits share one snapshot/revision compare-and-swap."""
    require(response['snapshot_hash'] == digest(request['snapshot']), 'Mismatched native snapshot')
    with ledger.tasks.tx():
        require(digest(snapshot(ledger, config, root)) == response['snapshot_hash'], 'Stale note-chain snapshot')
        for change in response['edits']:
            current = ledger.tasks.get(change['id'])
            require(current['revision'] == change['revision'], 'Stale note-chain task revision')
            ledger.tasks._update(current['id'], change['revision'], change['state'], change['data'])
        reservation = response['reservation']
        if reservation is not None:
            ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                    (reservation['key'], canonical(reservation['value'])))
    # A no-op save may acknowledge an already closed identical generation.
    ledger.save(force=True)
    require(ledger.saved_version == ledger.version() and isinstance(ledger.snapshot, dict),
            'Missing forced snapshot acknowledgement')


def execute(effect, ledger, resources, observation, folder, client):
    """Execute precisely the requested I/O and return observations, never policy."""
    kind, payload = effect['kind'], effect['payload']
    if kind == 'download':
        with tempfile.TemporaryDirectory(prefix='note-chain-download-', dir=folder) as temp:
            for descriptor in payload:
                ledger.releases.run('release', 'download', descriptor['release_tag'], '--repo',
                                    ledger.releases.repo, '--pattern', descriptor['name'], '--dir', temp)
                raw = (Path(temp) / descriptor['name']).read_bytes()
                require(len(raw) <= 30 * 1024 * 1024, 'Observed artifact exceeds bound')
                resources[digest(descriptor)] = base64.b64encode(raw).decode()
    elif kind == 'validate-package':
        from scripts.short_notes import workflow
        with tempfile.TemporaryDirectory(prefix='note-chain-validate-', dir=folder) as temp:
            directory = Path(temp)
            (directory / 'metadata.json').write_text(canonical(payload['metadata']))
            for key, name in (('pdf', 'note.pdf'), ('source', 'source.zip')):
                (directory / name).write_bytes(base64.b64decode(resources[digest(payload[key])], validate=True))
            workflow.prepare(directory / 'metadata.json', directory / 'note.pdf', directory / 'source.zip', directory / 'prepared')
        observation['validated_package'] = digest(payload)
    elif kind == 'post':
        with tempfile.TemporaryDirectory(prefix='note-chain-post-', dir=folder) as temp:
            paths = {}
            for key in ('pdf', 'source'):
                paths[key] = Path(temp) / payload[key]['name']
                paths[key].write_bytes(base64.b64decode(resources[digest(payload[key])], validate=True))
            observation['receipt'] = client.deliver_pre_reviewed(payload['metadata'], paths['pdf'], paths['source'])
    elif kind == 'readback':
        work, version = payload['work_id'], payload['version']
        observation['paper'] = client.collected(work, version)
        for key in ('pdf', 'source'):
            raw = client.collected_file(work, version, key)
            require(len(raw) <= 30 * 1024 * 1024, 'Public readback exceeds bound')
            resources['public:' + key] = base64.b64encode(raw).decode()
    else:
        raise ValueError('Unknown native note-chain effect')


def advance(ledger, config, root, folder, client=None, secret=None):
    switches = config.get('note_chain', {})
    if switches.get('enabled') is not True or switches.get('mathesis') is not True:
        return
    secret = secret or os.environ.get('OUTREACH_REVIEW_KEY', '')
    rows = [r for r in ledger.tasks.all() if r['kind'] == 'shortnote']
    for row in units(ledger, 'note-chain', rows, key=lambda r: r['id']):
        resources, observation = {}, {}
        try:
            # Each bounded continuation returns to Rust after every observation
            # or saved edit. A crash needs only the durable ledger to resume.
            for _ in range(12):
                if not allowed(ledger, 'note-chain', row['id']):
                    break
                state = snapshot(ledger, config, root)
                request = {'schema': SCHEMA, 'task_id': row['id'], 'snapshot': state,
                           'resources': resources, 'observation': observation, 'secret': secret}
                if ledger.saved_version == ledger.version() and isinstance(ledger.snapshot, dict):
                    request['saved'] = {'snapshot_hash': digest(state), 'generation': ledger.generation,
                                        'sha256': ledger.snapshot['sha256']}
                result = native(request)
                if result['edits'] or result['reservation'] is not None:
                    require(result['effect'] is None, 'Native edits must precede effects')
                    apply(ledger, config, root, request, result)
                    continue
                effect = result['effect']
                if effect is None:
                    if result.get('reason') not in {'disabled', 'delivered', ''}:
                        ledger.connector_errors.append({'connector': 'note-chain', 'task_id': row['id'],
                                                        'reason': result['reason']})
                    break
                # Revalidate the snapshot immediately before executing the effect.
                require(digest(snapshot(ledger, config, root)) == result['snapshot_hash'], 'Stale note-chain effect')
                if effect['kind'] in {'post', 'readback'} and client is None:
                    from .mathesis import Mathesis
                    client = recording.adapter('mathesis', Mathesis(os.environ.get('MATHESIS_ACCESS_TOKEN') or os.environ.get('CMA_ACCESS_TOKEN')))
                if effect['kind'] in {'post', 'readback'}:
                    client.verify_owner()
                try:
                    execute(effect, ledger, resources, observation, folder, client)
                except Exception as error:
                    from urllib.error import HTTPError
                    # HTTP status is an observation; Rust decides its consequence.
                    if isinstance(error, HTTPError) and effect['kind'] == 'post' and error.code == 409:
                        observation['post_http_status'] = error.code
                        continue
                    raise
        except Exception as error:
            # Existing intent and receipt survive all transport/save failures.
            ledger.connector_errors.append({'connector': 'note-chain', 'task_id': row['id'],
                                            'error': type(error).__name__})
