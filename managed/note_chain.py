"""Mechanical coordinator adapter for the native direct-note reducer.

Selection, gates, version ownership, reservations and recovery are Rust decisions.
The only existing Python validation boundary is short_notes.workflow.prepare.
"""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from .location import ENGINE_ROOT
from .queue import canonical, digest, require
from . import recording
from .tick import Tick, units, allowed, phase, artifact_io_budget, artifact_io_timeout

SCHEMA = 'outreach.note-chain.v1'
# Two reviewed files plus their public readbacks, each at the existing 30 MiB
# limit, require 160 MiB of base64 before snapshot and evidence overhead.
MAX_JSON = 224 * 1024 * 1024
POLICY = ENGINE_ROOT / 'rust/crates/outreach-core/src/note_chain/policy.json'


def owns(row):
    """Match Rust's exact result/workflow claim, including during disablement."""
    claim = row['data'].get('note_chain', {})
    return (row['kind'] == 'shortnote' and isinstance(claim, dict) and claim.get('schema') == SCHEMA
            and claim.get('workflow_hash') == row['request'].get('workflow_hash')
            and claim.get('result_hash') == digest(row['data'].get('result')))


def call_native(request, *args, program='outreach-note-chain', timeout=30):
    raw = canonical(request)
    require(len(raw.encode()) <= MAX_JSON, 'Note-chain input exceeds bound')
    result = subprocess.run([str(ENGINE_ROOT / 'rust/target/release' / program), *args],
                            input=raw, text=True, capture_output=True, timeout=artifact_io_timeout(timeout), check=True)
    require(len(result.stdout.encode()) <= 32 * 1024 * 1024, 'Note-chain response exceeds bound')
    return json.loads(result.stdout)


def native(request):
    value = call_native(request)
    require(isinstance(value, dict) and value.get('schema') == SCHEMA
            and value.get('snapshot_hash') == digest(request['snapshot'])
            and isinstance(value.get('edits'), list)
            and (value.get('effect') is None or isinstance(value['effect'], dict))
            and (value.get('reservation') is None or isinstance(value['reservation'], dict)),
            'Invalid native note-chain response')
    require(set(value) == {'schema', 'snapshot_hash', 'edits', 'reservation', 'effect', 'reason', 'blocked', 'shadow'}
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
    blocked = value['blocked']
    if blocked is not None:
        require(isinstance(blocked, dict) and set(blocked) == {'key', 'value'}
                and blocked['key'] == 'note-chain-blocked:' + request['task_id']
                and isinstance(blocked['value'], dict) and not value['edits']
                and reservation is None and value['effect'] is None, 'Invalid native blocked record')
    if request['snapshot']['config'].get('note_chain', {}).get('mathesis') == 'shadow':
        require(not value['edits'] and reservation is None
                and (value['effect'] is None or value['effect']['kind'] in {'download', 'rescope', 'validate-package'}),
                'Shadow attempted a task edit or delivery effect')
    shadow = value['shadow']
    if shadow is not None:
        require(isinstance(shadow, dict) and set(shadow) == {'note_id', 'outcome', 'reason', 'work_id', 'version', 'predecessor', 'envelope'}
                and shadow['outcome'] in {'would-deliver', 'refused', 'claimed', 'deferred'}
                and shadow['reason'] in {'', 'privacy', 'prior-work', 'joint-work', 'family-hold', 'publication-decision',
                    'deliver-mode', 'owner-authorship', 'existing-executor', 'review-binding', 'validation', 'observation-unavailable'}
                and all(shadow[k] is None or isinstance(shadow[k], str) and 0 < len(shadow[k]) <= 200
                        and all(c.isascii() and (c.isalnum() or c in '._:-') for c in shadow[k])
                        for k in ('note_id', 'work_id'))
                and all(shadow[k] is None or type(shadow[k]) is int and shadow[k] > 0 for k in ('version', 'predecessor'))
                and (shadow['envelope'] is None or isinstance(shadow['envelope'], dict)), 'Invalid native shadow summary')
    effect = value['effect']
    if effect is not None:
        require(not value['edits'] and reservation is None and set(effect) == {'kind', 'payload'}
                and effect['kind'] in {'download', 'rescope', 'validate-package', 'post', 'readback', 'save', 'queue-public-link'},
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
        if effect['kind'] == 'save':
            require(payload == {}, 'Invalid native save')
        if effect['kind'] == 'rescope':
            require(set(payload) == {'id', 'identifiers', 'work_id'} and payload['id'] == row['id']
                    and isinstance(payload['work_id'], str) and payload['work_id']
                    and isinstance(payload['identifiers'], list)
                    and all(isinstance(i, str) and i for i in payload['identifiers']), 'Invalid native rescope')
        if effect['kind'] == 'queue-public-link':
            delivery = row['data']['mathesis_delivery']
            require(payload == {'envelope': delivery['envelope'], 'receipt': delivery['receipt']},
                    'Native link differs from frozen intent')
        if effect['kind'] in {'post', 'queue-public-link'}:
            require(request.get('saved', {}).get('snapshot_hash') == value['snapshot_hash'],
                    'Native POST lacks saved snapshot acknowledgement')
    return value


def snapshot(ledger, config, root, scope=None, engine_revision=None):
    from .policy import policy_text
    from .location import source_head
    root = Path(root)
    if scope is None:
        tables = {name: json.loads((root / 'tables' / (name + '.json')).read_bytes())
                  for name in ('decisions', 'results', 'contacts', 'refusals')}
        tables['author_policy'] = json.loads(policy_text('managed/submission/author-policy.json', data_root=root))
        rows = ledger.tasks.of_kinds('shortnote', 'mathesis', 'reply')
    else:
        require(table_hashes(root) == scope['table_hashes'], 'Note-chain policy tables changed; rescope next tick')
        tables = scope['tables']
        # Earlier notes in this same tick may just have selected a predecessor.
        # Load those handles as well, retaining physical ledger creation order.
        selected = set(scope['rows'])
        selected.update(row['id'] for row in ledger.tasks.db.execute("""SELECT id FROM tasks
            WHERE json_type(data, '$.mathesis_delivery')='object' AND
            (? IS NOT NULL AND (json_extract(data, '$.mathesis_delivery.envelope.metadata.work_id')=?
             OR json_extract(data, '$.mathesis_delivery.collection_envelope.metadata.work_id')=?))""",
            (scope.get('work_id'), scope.get('work_id'), scope.get('work_id'))))
        rows = sorted((ledger.tasks.get(task_id) for task_id in selected), key=lambda r: r['queue_order'])
    states = [{'key': key, 'payload': json.loads(payload)}
              for key, payload in ledger.tasks.db.execute("""SELECT key,payload FROM pipeline_state
              WHERE key LIKE 'note-coverage:%' OR key LIKE 'mathesis-collection:%'
              OR key LIKE 'note-chain-blocked:%' ORDER BY key""")]
    reservations = {r['key']: r['payload'] for r in states if r['key'].startswith('mathesis-collection:')}
    if scope is not None:
        target = next(r for r in rows if r['id'] == scope['id'])
        metadata = target['data'].get('mathesis_delivery', {}).get('envelope', {}).get('metadata', {})
        if metadata:
            key = 'mathesis-collection:' + digest([metadata[k] for k in ('producer', 'work_id', 'version')])
            reservations = {key: reservations[key]} if key in reservations else {}
    value = {'config': config, 'engine_revision': engine_revision or source_head(ENGINE_ROOT), 'rows': rows, 'tables': tables,
            'ledger_tables': {'pipeline_state': {'rows': [r for r in states if r['key'].startswith('note-coverage:')
                and (scope is None or r['key'] in scope['state_keys'])]}},
            'reservations': reservations,
            'blocked': {r['key'].removeprefix('note-chain-blocked:'): r['payload'] for r in states
                        if r['key'].startswith('note-chain-blocked:') and (scope is None or r['key'] == 'note-chain-blocked:' + scope['id'])}}
    if scope is not None:
        value['scope'] = {'identifiers': scope['identifiers'], 'work_id': scope.get('work_id')}
    return value


def table_hashes(root):
    """Guard the projection's input files without retransmitting private tables."""
    import hashlib
    from .policy import policy_text
    paths = [Path(root) / 'tables' / (name + '.json') for name in ('decisions', 'results', 'contacts', 'refusals')]
    return [hashlib.sha256(path.read_bytes()).hexdigest() for path in paths] + [
        digest(policy_text('managed/submission/author-policy.json', data_root=root))]


def apply(ledger, config, root, request, response, scope=None):
    """All returned edits share one snapshot/revision compare-and-swap."""
    require(response['snapshot_hash'] == digest(request['snapshot']), 'Mismatched native snapshot')
    with ledger.tasks.tx():
        require(digest(snapshot(ledger, config, root, scope, request['snapshot']['engine_revision'])) == response['snapshot_hash'], 'Stale note-chain snapshot')
        for change in response['edits']:
            current = ledger.tasks.get(change['id'])
            require(current['revision'] == change['revision'], 'Stale note-chain task revision')
            ledger.tasks._update(current['id'], change['revision'], change['state'], change['data'])
        for record in (response['reservation'], response['blocked']):
            if record is not None:
                ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                        (record['key'], canonical(record['value'])))
    if response['edits'] or response['reservation'] is not None:
        # Only delivery intent needs a durable acknowledgement before effects.
        # Cache loss costs recomputation; the ordinary final save persists it.
        ledger.save(force=True)
        require(ledger.saved_version == ledger.version() and isinstance(ledger.snapshot, dict),
                'Missing forced snapshot acknowledgement')


def execute(effect, ledger, resources, observation, folder, client, root=None, note_gh=None):
    """Execute precisely the requested I/O and return observations, never policy."""
    kind, payload = effect['kind'], effect['payload']
    if kind == 'save':
        ledger.save(force=True)
        require(ledger.saved_version == ledger.version() and isinstance(ledger.snapshot, dict),
                'Missing forced snapshot acknowledgement')
    elif kind == 'queue-public-link':
        from .pre_reviewed import queue_public_link
        observation['public_link'] = queue_public_link(payload['envelope'], payload['receipt'], root, note_gh)
    elif kind == 'download':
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
            try:
                workflow.prepare(directory / 'metadata.json', directory / 'note.pdf', directory / 'source.zip', directory / 'prepared')
            except ValueError:
                observation['rejected_package'] = digest(payload)
                return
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


def advance(ledger, config, root, folder, client=None, secret=None, note_gh=None):
    switches = config.get('note_chain', {})
    if switches.get('enabled') is not True or switches.get('mathesis') not in (True, 'shadow'):
        return
    try:
        # Read the Rust policy before launching its helper so even --policy is
        # bounded by the allowance. A stale binary must not extend this slice.
        seconds = json.loads(POLICY.read_text())['budget_seconds']
    except Exception as error:
        ledger.connector_errors.append({'connector': 'note-chain', 'error': type(error).__name__})
        print('note-chain-unavailable ' + type(error).__name__, file=sys.stderr, flush=True)
        return
    outer = getattr(ledger, 'tick', None)
    tick = outer or Tick(seconds=seconds)
    previous = tick.current
    rotation = tick.exhausted, tick.resume
    tick.reserve('note-chain', seconds, dedicated=True, hold=False)
    tick.current = 'note-chain'
    tick.stage_started['note-chain'] = tick.clock()
    ledger.tick = tick
    try:
        try:
            with artifact_io_budget(tick.clock, tick.limit()):
                policy = call_native({}, '--policy')
            require(policy['budget_seconds'] == seconds, 'Note-chain policy differs from native helper')
        except Exception as error:
            ledger.connector_errors.append({'connector': 'note-chain', 'error': type(error).__name__})
            print('note-chain-unavailable ' + type(error).__name__, file=sys.stderr, flush=True)
            return
        with phase(ledger, 'note-chain'):
            _advance(ledger, config, root, folder, client, secret, note_gh)
    except Exception as error:
        ledger.connector_errors.append({'connector': 'note-chain', 'error': type(error).__name__})
    finally:
        tick.current = previous
        # This optional allowance owns its pending work, not starvation
        # rotation. A later legacy stage must still record its own exhaustion.
        tick.exhausted, tick.resume = rotation
        tick.finished.add('note-chain')
        if outer is None:
            del ledger.tick


def _advance(ledger, config, root, folder, client=None, secret=None, note_gh=None):
    switches = config.get('note_chain', {})
    shadow = switches.get('mathesis') == 'shadow'
    shadow_records = []
    def record_shadow(value):
        if value is None:
            return False
        shadow_records.append(value)
        return True
    secret = secret or os.environ.get('OUTREACH_REVIEW_KEY', '')
    tick = ledger.tick
    # One native planning call per tick. Rust selects candidates and the gate
    # dependency closure; each continuation sends only its selected rows/tables.
    try:
        hashes = table_hashes(root)
        with artifact_io_budget(tick.clock, tick.limit()):
            value = call_native({'snapshot': snapshot(ledger, config, root), 'secret': secret}, '--plan')
        require(value.get('schema') == SCHEMA and isinstance(value.get('plans'), list), 'Invalid native note-chain plan')
        scopes = value['plans']
        completed = value['completed']
        require(type(completed) is int and completed >= 0, 'Invalid native completed count')
    except Exception as error:
        ledger.connector_errors.append({'connector': 'note-chain', 'error': type(error).__name__})
        print('note-chain-unavailable ' + type(error).__name__, file=sys.stderr, flush=True)
        return
    for scope in units(ledger, 'note-chain', scopes, key=lambda r: r['id'], timed=False):
        scope['table_hashes'] = hashes
        resources, observation, acknowledged = {}, {}, False
        shadow_done = False
        deferred = False
        try:
            # Each bounded continuation returns to Rust after every observation
            # or saved edit. A crash needs only the durable ledger to resume.
            for _ in range(16):
                if not allowed(ledger, 'note-chain', scope['id']):
                    deferred = True
                    break
                state = snapshot(ledger, config, root, scope)
                request = {'schema': SCHEMA, 'task_id': scope['id'], 'snapshot': state,
                           'resources': resources, 'observation': observation, 'secret': secret}
                if acknowledged and ledger.saved_version == ledger.version() and isinstance(ledger.snapshot, dict):
                    request['saved'] = {'snapshot_hash': digest(state), 'generation': ledger.generation,
                                        'sha256': ledger.snapshot['sha256']}
                with artifact_io_budget(tick.clock, tick.limit()):
                    result = native(request)
                if result['blocked'] is not None:
                    if shadow:
                        shadow_done = record_shadow(result['shadow'])
                    apply(ledger, config, root, request, result, scope)
                    if not shadow:
                        ledger.connector_errors.append({'connector': 'note-chain', 'task_id': scope['id'], 'reason': result['reason']})
                    break
                if result['edits'] or result['reservation'] is not None:
                    require(result['effect'] is None, 'Native edits must precede effects')
                    apply(ledger, config, root, request, result, scope)
                    acknowledged = True
                    continue
                effect = result['effect']
                if effect is None:
                    if shadow:
                        shadow_done = record_shadow(result['shadow'])
                    if not shadow and result.get('reason') not in {'disabled', 'delivered', '', 'blocked unchanged'}:
                        ledger.connector_errors.append({'connector': 'note-chain', 'task_id': scope['id'],
                                                        'reason': result['reason']})
                    break
                # Revalidate the snapshot immediately before executing the effect.
                require(digest(snapshot(ledger, config, root, scope)) == result['snapshot_hash'], 'Stale note-chain effect')
                if not allowed(ledger, 'note-chain', scope['id']):
                    deferred = True
                    break
                if effect['kind'] == 'rescope':
                    with artifact_io_budget(tick.clock, tick.limit()):
                        value = call_native({'snapshot': snapshot(ledger, config, root), 'secret': secret,
                                             'scope': effect['payload']}, '--rescope')
                    require(value.get('schema') == SCHEMA and isinstance(value.get('plans'), list)
                            and len(value['plans']) == 1 and value['plans'][0]['id'] == scope['id'],
                            'Invalid native note-chain rescope')
                    scope = {**value['plans'][0], 'table_hashes': hashes}
                    acknowledged = False
                    continue
                if effect['kind'] in {'post', 'readback'} and client is None:
                    from .mathesis import Mathesis
                    client = recording.adapter('mathesis', Mathesis(os.environ.get('MATHESIS_ACCESS_TOKEN') or os.environ.get('CMA_ACCESS_TOKEN')))
                if effect['kind'] in {'post', 'readback'}:
                    client.verify_owner()
                try:
                    with artifact_io_budget(tick.clock, tick.limit()):
                        execute(effect, ledger, resources, observation, folder, client, root, note_gh)
                    if effect['kind'] == 'save':
                        acknowledged = True
                except Exception as error:
                    if shadow:
                        observation['unavailable'] = True
                        ledger.connector_errors.append({'connector': 'note-chain', 'task_id': scope['id'], 'error': type(error).__name__})
                        continue
                    from urllib.error import HTTPError
                    # HTTP status is an observation; Rust decides its consequence.
                    if isinstance(error, HTTPError) and effect['kind'] == 'post' and error.code == 409:
                        observation['post_http_status'] = error.code
                        continue
                    raise
        except Exception as error:
            # Existing intent and receipt survive all transport/save failures.
            ledger.connector_errors.append({'connector': 'note-chain', 'task_id': scope['id'],
                                            'error': type(error).__name__})
            if not allowed(ledger, 'note-chain', scope['id']):
                deferred = True
        if shadow and not shadow_done and not deferred:
            # Mechanical failure/deferral telemetry, never a policy fallback or
            # an effect authorization. Every planned candidate gets one line.
            # The Rust report normalizes this raw ID with the reducer's rule.
            record_shadow({'note_id': scope['id'], 'outcome': 'refused', 'reason': 'observation-unavailable',
                           'work_id': None, 'version': None, 'predecessor': None, 'envelope': None})

    if shadow and (scopes or completed):
        # Reuse the existing private run-artifact upload and bounded retention.
        # Envelopes contain descriptors only; downloaded file bytes stay local.
        from . import run_log
        # Reporting must still account for expired candidates. Give its local
        # reduction and private upload a fresh, equally bounded I/O window.
        with artifact_io_budget(tick.clock, tick.clock() + tick.reserves['note-chain']):
            report = call_native({'planned': [scope['id'] for scope in scopes], 'candidates': shadow_records,
                                  'completed': completed}, '--report')
            line = 'note-chain-shadow ' + canonical(report['counts'])
            print(line, file=sys.stderr, flush=True)
            emit = run_log.OUTPUT.get()
            if emit is not None:
                emit(line)
            with tempfile.TemporaryDirectory(prefix='note-chain-shadow-', dir=folder) as temp:
                path = Path(temp) / run_log.log_name()
                path.write_text(canonical(report['artifact']))
                try:
                    run_log._upload(path, False)
                except Exception as error:
                    ledger.connector_errors.append({'connector': 'note-chain-shadow-artifact', 'error': type(error).__name__})


def refusal_counts(tasks):
    records = [{'row': tasks.get(row['id']), 'cache': json.loads(row['payload'])}
               for row in tasks.db.execute("""SELECT tasks.id, pipeline_state.payload FROM pipeline_state
                   JOIN tasks ON pipeline_state.key='note-chain-blocked:' || tasks.id
                   WHERE tasks.kind='shortnote' AND json_extract(pipeline_state.payload, '$.shadow.outcome')='refused'""")]
    # Status must also work after disabling the optional chain. The coordinator
    # already builds this shared read-only policy bridge on every tick.
    return call_native({'schema': 'outreach.note-chain-status.v1', 'cached': records},
                       program='outreach-creation-recovery') if records else {}


def build_if_enabled(config):
    if config.get('note_chain', {}).get('enabled') is True and config['note_chain'].get('mathesis') in (True, 'shadow'):
        subprocess.run(['cargo', 'build', '--locked', '--release', '--bin', 'outreach-note-chain'],
                       cwd=ENGINE_ROOT / 'rust', check=True)


if __name__ == '__main__':
    import sys
    from .location import DATA_ROOT, load_config
    require(sys.argv[1:] == ['build-if-enabled'], 'Unknown note-chain command')
    build_if_enabled(load_config(DATA_ROOT))
