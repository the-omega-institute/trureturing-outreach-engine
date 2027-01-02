"""Project ledger evidence for the native source-note planner. No provider reads."""
import argparse
from contextlib import closing
import json
import re
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

from .note_chain import call_native, _equality_hash
from .queue import canonical, digest, require
from .tasks import WORKFLOW_CHANGED


RETAINED_REASONS = frozenset({
    'started', 'execution-evidence', 'result-or-review', 'delivery-evidence', 'task-history',
    'parent-state', 'lineage', 'source-missing', 'source-changed', 'kind-not-eligible',
})
SUPERSEDED_BY_NEWER = 'Superseded by newer work for the same owner and result'
PLANNER_ERRORS = (OSError, subprocess.SubprocessError, ValueError, TypeError, KeyError)
INVENTORY_ERRORS = PLANNER_ERRORS + (AttributeError, sqlite3.Error, RecursionError, OverflowError)


class WorkflowPlanUnavailable(Exception):
    """A hold recheck failed before the writer could authorize an edit."""


def shortnote_request_row(row):
    inputs = row['request']['inputs']
    keys = ('result_id', 'problem_id', 'id', 'result_ids', 'problem_ids')
    projected = {key: inputs[key] for key in (*keys, 'sent_revision_result_id') if key in inputs}
    for key in ('pipeline', 'result', 'problem', 'result_problem'):
        record = inputs.get(key)
        if isinstance(record, dict):
            projected[key] = {field: record[field] for field in keys if field in record}
    if 'result' in projected:
        problem = inputs['result'].get('problem')
        if isinstance(problem, dict):
            projected['result']['problem'] = {field: problem[field] for field in keys if field in problem}
    return {**{key: row[key] for key in ('id', 'kind', 'owner')}, 'request': {'inputs': projected}}


def shortnote_request_inputs(tasks, request):
    """Freeze sibling context at request creation. A retry inherits the original snapshot."""
    inputs = {**request['inputs']}
    inputs.pop('sibling_notes', None)
    try:
        existing = tasks.db.execute('SELECT request FROM tasks WHERE id=?', (request['id'],)).fetchone()
        if existing:
            old = json.loads(existing[0])['inputs']
            if 'sibling_notes' in old:
                inputs['sibling_notes'] = old['sibling_notes']
        else:
            snapshot = _shortnote_siblings(tasks, request)
            require(isinstance(snapshot, list) and len(snapshot) <= 30, 'Invalid short-note siblings')
            canonical(snapshot).encode()
            inputs['sibling_notes'] = snapshot
    except INVENTORY_ERRORS:
        print('shortnote-siblings unavailable=1', file=sys.stderr, flush=True)
    return inputs


def _shortnote_siblings(tasks, request):
    from .pipeline import note_coverage
    from .note_revisions import source_links

    def parents(row, result):
        require(all(isinstance(record.get('note_sources', []), list)
                    for record in (row['request']['inputs'], result)), 'Malformed short-note sources')
        return [link['task_id'] for link in source_links(row)]

    current = {'id': request['id'], 'kind': request['kind'], 'owner': request['owner'],
               'request': request, 'data': {}}
    rows = []
    for row in tasks.of_kinds('shortnote'):
        data = row['data']
        result = data.get('result') or {}
        headline = result.get('headline', '')
        require(isinstance(headline, str), 'Malformed short-note headline')
        rows.append({**shortnote_request_row(row), 'state': row['state'], 'updated': row['updated'],
                     'parents': parents(row, result),
                     'reviewed': list(note_coverage([row], tasks)),
                     'data': {'shortnote_problem_ids': data.get('shortnote_problem_ids'),
                              'continuation_id': data.get('continuation_id'),
                              'result': {'headline': headline[:200]}}})
    return call_native({'schema': 'outreach.shortnote-siblings.v1', 'tasks': rows,
                        'task': {**shortnote_request_row(current), 'parents': parents(current, {})}},
                       program='outreach-creation-recovery', label='Short-note siblings')


def sibling_inventory(tasks, task_id):
    """Optional context for both dispatch paths, including after Agent creation."""
    try:
        inventory = _sibling_inventory(tasks, task_id)
        require(isinstance(inventory, dict) and isinstance(inventory.get('scope'), str)
                and isinstance(inventory.get('entries'), list) and type(inventory.get('omitted')) is int
                and all(isinstance(e, dict) and type(e.get('replaceable')) is bool
                        for e in inventory['entries']), 'Invalid sibling inventory')
        # Check the exact prompt encoding here, including non-finite JSON numbers.
        canonical(inventory).encode()
        return inventory
    except INVENTORY_ERRORS:
        print('sibling-inventory unavailable=1', file=sys.stderr, flush=True)
        return {'scope': 'unavailable', 'entries': [], 'omitted': 0}


def note_bindings(tasks, task_id):
    """Project ledger evidence only; native selection never populates caches."""
    try:
        inventory = _note_bindings(tasks, task_id)
        require(isinstance(inventory, dict) and isinstance(inventory.get('scope'), str)
                and isinstance(inventory.get('entries'), list)
                and type(inventory.get('omitted')) is int and inventory['omitted'] >= 0
                and all(isinstance(e, dict) and isinstance(e.get('task_id'), str)
                        and (isinstance(e.get('result_hash'), str) or isinstance(e.get('reason'), str))
                        for e in inventory['entries']),
                'Invalid note bindings')
        canonical(inventory).encode()
        return inventory
    except INVENTORY_ERRORS:
        print('note-bindings unavailable=1', file=sys.stderr, flush=True)
        return {'scope': 'unavailable', 'entries': [], 'omitted': 0}


def _note_bindings(tasks, task_id):
    from .note_revisions import source_links

    def fields(value, keys):
        return {key: value[key] for key in keys if key in value} if isinstance(value, dict) else {}

    def note_inputs(inputs):
        def links(value):
            # Retain a countable marker for bad elements without projecting
            # arbitrary strings or other private content to the native port.
            return [fields(link, ('task_id', 'result_hash')) if isinstance(link, dict) else None
                    for link in value] if isinstance(value, list) else []

        return {**fields(inputs, ('owner_ids',)),
                'note_sources': links(inputs.get('note_sources')),
                'pipeline': fields(inputs.get('pipeline'), ('note_task_id', 'note_result_hash'))}

    ids = ('result_id', 'problem_id', 'id', 'result_ids', 'problem_ids')
    task = tasks.db.execute("""SELECT id,kind,owner,
        CASE WHEN kind='reply' THEN json_remove(request,'$.inputs.converted_firstcontact')
             ELSE request END AS request,
        CASE WHEN kind='reply' AND json_type(request,'$.inputs.converted_firstcontact')='object'
             THEN json_object('pipeline', json_extract(request,'$.inputs.converted_firstcontact.pipeline'),
                              'note_sources', json_extract(request,'$.inputs.converted_firstcontact.note_sources'))
             END AS converted_inputs,
        CASE WHEN json_valid(data) THEN data -> '$.result.note_sources' END AS result_sources
        FROM tasks WHERE id=?""", (task_id,)).fetchone()
    require(task is not None, 'Missing note bindings task')
    current = {**{key: task[key] for key in ('id', 'kind', 'owner')},
               'request': json.loads(task['request']),
               'data': {'result': {'note_sources': json.loads(task['result_sources'])
                                  if task['result_sources'] is not None else []}}}
    if task['converted_inputs'] is not None:
        current['request']['inputs']['converted_firstcontact'] = json.loads(task['converted_inputs'])

    def sources(row):
        parent = row['request']['inputs'].get('automation_parent')
        return [{**fields(link, ('task_id', 'result_hash')),
                 **({'automation_parent': True} if link is parent else {})}
                for link in source_links(row)]

    current_sources = sources(current)
    rows, skipped_ids = [], []
    skipped = 0
    # Extract only the evidence needed by the port, not task history, prompts,
    # artifact bodies, envelopes or correspondence from the control snapshot.
    for item in tasks.db.execute("""
            WITH evidence AS (
                SELECT *, CASE WHEN COALESCE(json_type(data,'$.mathesis_delivery.collection_envelope'), 'null') != 'null'
                          THEN data -> '$.mathesis_delivery.collection_envelope'
                          ELSE data -> '$.mathesis_delivery.envelope' END AS envelope
                FROM (SELECT id,kind,owner,state,revision,updated,request,
                             CASE WHEN json_valid(data) THEN data END AS data
                      FROM tasks WHERE kind IN ('shortnote','mathesis')))
            SELECT id,kind,owner,state,revision,updated,request,json_type(data) AS data_type,
                   data -> '$.result' AS result, data -> '$.review' AS review,
                   data -> '$.publication_loop' AS publication,
                   json_object(
                       'phase', json_extract(data,'$.mathesis_delivery.phase'),
                       'origin', json_extract(envelope,'$.metadata.origin'),
                       'record', json_extract(envelope,'$.metadata.review.record'),
                       'envelope', json_object(
                           'result_hash', json_extract(envelope,'$.result_hash'),
                           'metadata', json_object(
                               'doi', json_extract(envelope,'$.metadata.doi'),
                               'title', json_extract(envelope,'$.metadata.title'),
                               'paper', json_object(
                                   'doi', json_extract(envelope,'$.metadata.paper.doi'),
                                   'title', json_extract(envelope,'$.metadata.paper.title')))),
                       'collected_paper', json_object(
                           'doi', json_extract(data,'$.mathesis_delivery.collected_paper.doi'),
                           'title', json_extract(data,'$.mathesis_delivery.collected_paper.title')),
                       'receipt', json_object('publication', json_object(
                           'doi', json_extract(data,'$.mathesis_delivery.receipt.publication.doi'),
                           'title', json_extract(data,'$.mathesis_delivery.receipt.publication.title')))) AS delivery
            FROM evidence ORDER BY id"""):
        try:
            request = json.loads(item['request'])
            result = json.loads(item['result']) if item['result'] is not None else {}
            review = json.loads(item['review']) if item['review'] is not None else {}
            require(item['data_type'] == 'object' and isinstance(request['inputs'], dict)
                    and isinstance(result, dict) and isinstance(review, dict)
                    and isinstance(result.get('headline', ''), str)
                    and not isinstance(review.get('reviewer'), (dict, list)), 'Malformed note binding evidence')
            row = {**{key: item[key] for key in ('id', 'kind', 'owner', 'state', 'revision', 'updated')},
                   'request': request, 'data': {'result': result}}
            delivery = json.loads(item['delivery'])
            envelope = delivery.get('envelope') or {}
            metadata = envelope.get('metadata') or {}
            publication = json.loads(item['publication']) if item['publication'] else {}
            projected = {**{key: row[key] for key in ('id', 'kind', 'owner', 'state', 'revision', 'updated')},
                         'request': {'workflow_hash': request['workflow_hash'],
                                     'inputs': {**shortnote_request_row(row)['request']['inputs'],
                                                **fields(request['inputs'], ('note_round', 'owner_ids'))}},
                         '_note_chain_projection': {'result_hash': digest(result)},
                         'data': {'publication_loop': fields(publication, ids),
                                  'mathesis_delivery': {'envelope': {'metadata': {
                                      'origin': fields(delivery.get('origin'), ids),
                                      'review': {'record': fields(delivery.get('record'), ids)}}}},
                                  'result': {**fields(result, ('outcome', 'headline')),
                                             **({'formalization_gaps': None} if 'formalization_gaps' in result else {}),
                                             **({'value_assessment': fields(result['value_assessment'], ('verdict',))}
                                                if 'value_assessment' in result else {})},
                                  'review': {**fields(review, ('verdict', 'reviewer')),
                                             'binding': fields(review.get('binding'), ('task_id', 'workflow_hash', 'result_hash'))}},
                         'sources': sources(row),
                         'publication': fields(publication, ('result_hash', 'doi', 'title')),
                         'delivery': {'phase': delivery.get('phase'),
                                      'envelope': {'result_hash': envelope.get('result_hash'),
                                                   'metadata': {**fields(metadata, ('doi', 'title')),
                                                                'paper': fields(metadata.get('paper'), ('doi', 'title'))}},
                                      'collected_paper': fields(delivery.get('collected_paper'), ('doi', 'title')),
                                      'receipt': {'publication': fields((delivery.get('receipt') or {}).get('publication'),
                                                                        ('doi', 'title'))}}}
            canonical(projected).encode()
            rows.append(projected)
        except (AttributeError, KeyError, TypeError, ValueError, RecursionError, OverflowError):
            skipped += 1
            if item['kind'] == 'shortnote':
                skipped_ids.append(item['id'])
    # Filter by the reply correspondent before reading any first-contact data.
    # owner_ids on a first contact are its registered recipients; reply thread
    # participant lists cannot establish that this correspondent received it.
    if current['kind'] == 'reply':
        for item in tasks.db.execute("""
                WITH candidates AS MATERIALIZED (
                    SELECT id FROM tasks
                    WHERE (kind='reply' AND owner=:owner AND
                        json_type(CASE WHEN json_valid(request) THEN request END,
                                  '$.inputs.converted_firstcontact')='object')
                       OR (kind='firstcontact' AND (owner=:owner OR EXISTS (
                          SELECT 1 FROM json_each(CASE WHEN json_valid(request) THEN request END,
                                                  '$.inputs.owner_ids')
                          WHERE type='text' AND value=:owner))))
                SELECT id,kind,owner,
                       json_object('owner_ids', json_extract(request,'$.inputs.owner_ids'),
                           'note_sources', json_extract(request,'$.inputs.note_sources'),
                           'pipeline', json_extract(request,'$.inputs.pipeline'),
                           'converted_firstcontact',
                               CASE WHEN json_type(request,'$.inputs.converted_firstcontact')='object'
                                    THEN json_object(
                                        'pipeline', json_extract(request,'$.inputs.converted_firstcontact.pipeline'),
                                        'note_sources', json_extract(request,'$.inputs.converted_firstcontact.note_sources'))
                                    END) AS inputs,
                       json_object('sent_receipt', json_object(
                               'remote_id', json_extract(data,'$.sent_receipt.remote_id'),
                               'evidence_ref', json_extract(data,'$.sent_receipt.evidence_ref')),
                           'result', json_object('note_sources', json_extract(data,'$.result.note_sources'))) AS evidence
                FROM (SELECT id,kind,owner,
                             CASE WHEN json_valid(request) THEN request END AS request,
                             CASE WHEN json_valid(data) THEN data END AS data
                      FROM tasks JOIN candidates USING(id))""", {'owner': current['owner']}):
            inputs = json.loads(item['inputs'])
            evidence = json.loads(item['evidence'])
            rows.append({**{key: item[key] for key in ('id', 'kind', 'owner')},
                         'request': {'inputs': {**note_inputs(inputs),
                             'converted_firstcontact': note_inputs(inputs['converted_firstcontact'])
                                 if isinstance(inputs['converted_firstcontact'], dict) else None}},
                         'data': {'sent_receipt': evidence['sent_receipt'],
                                  'result': note_inputs(evidence['result'])}})
    projected_current = shortnote_request_row(current)
    converted = current['request']['inputs'].get('converted_firstcontact')
    if current['kind'] == 'reply' and isinstance(converted, dict):
        projected_current['request']['inputs']['converted_firstcontact'] = note_inputs(converted)
    inventory = call_native({'schema': 'outreach.note-bindings.v1',
                             'task': {**projected_current,
                                      'sources': current_sources,
                                      'malformed_source_ids': skipped_ids},
                             'tasks': rows, 'skipped': skipped},
                            program='outreach-creation-recovery', label='Note bindings')
    skipped = inventory.pop('skipped', 0)
    if skipped:
        print(f'note-bindings skipped={skipped}', file=sys.stderr, flush=True)
    return inventory


def _sibling_inventory(tasks, task_id):
    """Read ledger evidence only. Never populate the coverage cache during dispatch."""
    from .location import settings
    from .pipeline import note_coverage, replaceable_note
    from .note_revisions import source_links

    def fields(value, keys):
        return {k: value[k] for k in keys if k in value} if isinstance(value, dict) else {}

    def coordinates(value):
        keys = ('arxiv', 'arxiv_id', 'source_arxiv', 'oeis', 'oeis_id', 'doi', 'source_doi', 'posing_source_url',
                'source_url', 'paper_id', 'posing_source_id')
        result = fields(value, keys)
        for name in ('source', 'posing_source'):
            source = value.get(name) if isinstance(value, dict) else None
            if isinstance(source, str):
                result[name] = source
            elif isinstance(source, dict):
                result[name] = fields(source, (*keys, 'url', 'id'))
        return result

    def record(value):
        return {**fields(value, ('result_id', 'problem_id', 'id', 'result_ids', 'problem_ids')),
                **coordinates(value)}

    def evidence(value):
        # validate_result records headline/report text, never embedded metadata
        # or artifact bodies. Match Rust's 2048-character limit + one lookahead.
        projected = {key: value[key][:2049] for key in ('headline', 'report', 'outcome')
                     if isinstance(value, dict) and isinstance(value.get(key), str)}
        # Mechanical mirror of evidence.rs opening(): only the first sentence
        # of report crosses the port; headline retains its bounded prefix.
        report = projected.get('report', '')
        abbreviations = ('cf.', 'e.g.', 'i.e.', 'et al.', 'prof.', 'dr.', 'resp.', 'thm.',
                         'prop.', 'eq.', 'p.', 'pp.', 'sec.', 'fig.', 'lemma.', 'vs.')
        for match in re.finditer(r'[.!?](?=[^\S\x1c-\x1f]|$)', report[:2048]):
            end = match.end()
            # The lookahead character may be just outside the 2048-char prefix.
            if end < len(report) and (not report[end].isspace() or report[end] in '\x1c\x1d\x1e\x1f'):
                continue
            prefix = report[:end]
            abbreviation = prefix.endswith('.') and any(
                prefix[-len(a):].lower() == a and
                (len(prefix) == len(a) or not prefix[-len(a)-1].isalpha()) for a in abbreviations)
            initial = (prefix.endswith('.') and len(prefix) >= 2 and 'A' <= prefix[-2] <= 'Z'
                       and (len(prefix) == 2 or not prefix[-3].isalpha()))
            if not abbreviation and not initial:
                projected['report'] = prefix
                break
        return projected

    # The current ledger records no DOI; retain this public-only allowlist for
    # future version and concept DOI readbacks, mirrored by Rust's citation().
    citation_fields = ('title', 'version', 'revision', 'version_date', 'publication_date', 'date',
                       'version_doi', 'doi', 'concept_doi', 'conceptdoi', 'url')

    def public_metadata(value):
        return fields(value, citation_fields)

    def details(item, request, handles):
        inputs = request['inputs']
        data = {key: json.loads(item[key]) for key in
                ('result', 'review', 'publication_loop', 'mathesis_delivery') if item[key] is not None}
        if (not isinstance(inputs.get('result', {}), dict)
                or not isinstance(inputs.get('pipeline', {}), dict)
                or not isinstance(inputs.get('automation_parent', {}), dict)
                or not isinstance(inputs.get('note_sources', []), list)
                or any(not isinstance(value, dict) for value in data.values())):
            raise ValueError('Malformed sibling evidence')
        delivery = data.get('mathesis_delivery', {})
        envelope = delivery.get('collection_envelope', delivery.get('envelope', {}))
        metadata = envelope.get('metadata', {})
        if not isinstance(metadata, dict) or (envelope and not metadata):
            raise ValueError('Malformed sibling metadata')
        row = {**{key: item[key] for key in ('id', 'kind', 'owner', 'state')}, 'request': request, 'data': data}
        receipt = delivery.get('receipt') or {}
        publication = receipt.get('publication')
        collected = delivery.get('collected_paper')
        if not isinstance(collected, dict):
            collected = {}
        return {
            'replaceable': replaceable_note({**row, 'data': handles}),
            'parents': [link['task_id'] for link in source_links(row)],
            'reviewed': list(note_coverage([row], tasks)),
            'data': {**handles, **({'result': evidence(data['result'])} if 'result' in data else {})},
            'publication': {**fields(data.get('publication_loop'), ('phase', 'problem_ids')),
                            **public_metadata(data.get('publication_loop'))},
            'delivery': {'phase': delivery.get('phase'),
                         'version': receipt.get('version'),
                         'receipt': fields(receipt, ('schema', 'status', 'work_id', 'version', 'public_path',
                                                    'pdf_sha256', 'source_sha256')),
                         'publication': fields(publication, ('id', 'public', 'state', *citation_fields)),
                         'collected_paper': {
                             **fields(collected, ('id', 'published_on', *citation_fields)),
                             'versions': [fields(version, ('published_on', *citation_fields))
                                          for version in collected.get('versions', [])
                                          if isinstance(version, dict)]
                             if isinstance(collected.get('versions'), list) else []},
                         'metadata': {**public_metadata(metadata),
                                      'paper': public_metadata(metadata.get('paper'))},
                         'origin': fields(metadata.get('origin'), ('problem_ids',)),
                         'record': fields((metadata.get('review') or {}).get('record'), ('problem_ids',))},
        }

    malformed = (AttributeError, KeyError, TypeError, ValueError, RecursionError, OverflowError)

    def project(item):
        row = {key: item[key] for key in ('id', 'kind', 'state', 'revision')}
        if item['kind'] not in ('shortnote', 'mathesis'):
            # A continuation can be registered by a different task kind.
            return {**row, 'data': {'continuation_id': json.loads(item['continuation_id'])}}
        request = json.loads(item['request'])
        inputs = request['inputs']
        if not isinstance(inputs, dict):
            raise ValueError('Missing sibling inputs')
        # Keep key presence, even null intents, without projecting private bodies.
        handles = dict.fromkeys(json.loads(item['data_keys']))
        if item['workflow_changed']:
            handles['reason'] = WORKFLOW_CHANGED
        if item['continuation_id'] is not None:
            handles['continuation_id'] = json.loads(item['continuation_id'])
        result = inputs.get('result')
        if not isinstance(result, dict):
            result = {}
        link = inputs.get('pipeline')
        projected = {**record(inputs), **fields(inputs, ('sent_revision_result_id', 'note_round')),
                     **{k: None for k in ('note_sources', 'automation_parent') if k in inputs},
                     'result': {**evidence(result), **record(result)}, 'problem': record(inputs.get('problem')),
                     'result_problem': record(result.get('problem')), 'upstream': coordinates(result.get('upstream'))}
        if 'previous_result' in inputs:
            projected['previous_result'] = evidence(inputs['previous_result'])
        if isinstance(link, dict):
            projected['pipeline'] = {**record(link), **fields(link, ('scenario', 'source_identity'))}
        row.update(owner=item['owner'], request={'inputs': projected}, data=handles)
        try:
            # Keep immutable request links even when later result/delivery
            # evidence is malformed. They identify a skipped publication's line.
            row['parents'] = [link['task_id'] for link in source_links({
                'request': request, 'data': {}})]
            row.update(details(item, request, handles))
        except malformed:
            # Keep the recoverable IDs and source coordinates, never infer a PASS.
            row.update(replaceable=False, minimal=True)
        return row

    projected = []
    skipped_tasks = []

    def skipped_task(item):
        # Recover only existing identity fields. Rust groups missing evidence
        # with its result line; an unreadable request stays a distinct unknown.
        request = {}
        try:
            request = json.loads(item['request'])
        except (TypeError, ValueError, RecursionError):
            pass
        inputs = request.get('inputs') if isinstance(request, dict) else None
        try:
            parents = [link['task_id'] for link in source_links({
                'request': {'inputs': inputs if isinstance(inputs, dict) else {}}, 'data': {}})]
        except malformed:
            parents = []
        return {**fields(dict(item), ('id', 'kind', 'owner', 'state')), 'parents': parents,
                'request': {'inputs': shortnote_request_row({
                    'id': item['id'], 'kind': item['kind'], 'owner': item['owner'],
                    'request': {'inputs': inputs if isinstance(inputs, dict) else {}}})['request']['inputs']}}
    for item in tasks.db.execute("""
            WITH ledger AS (
                SELECT rowid AS seq, id, kind, owner, state, revision, request,
                       CASE WHEN json_valid(data) THEN data END AS data FROM tasks)
            SELECT id, kind, owner, state, revision, request, json_type(data) AS data_type,
                   json_extract(data,'$.reason') = ? AS workflow_changed,
                   (SELECT json_group_array(key) FROM json_each(t.data)) AS data_keys,
                   data -> '$.result' AS result, data -> '$.review' AS review,
                   data -> '$.publication_loop' AS publication_loop,
                   data -> '$.mathesis_delivery' AS mathesis_delivery,
                   data -> '$.continuation_id' AS continuation_id
            FROM ledger t WHERE data IS NULL OR kind IN ('shortnote','mathesis')
                OR json_type(data,'$.continuation_id') = 'text' ORDER BY seq""", (WORKFLOW_CHANGED,)):
        if item['data_type'] is None:
            if item['state'] != 'superseded':
                skipped_tasks.append(skipped_task(item))
            continue
        try:
            if item['data_type'] != 'object':
                raise ValueError('Malformed sibling data')
            projected.append(project(item))
        except malformed:
            if item['state'] != 'superseded':
                skipped_tasks.append(skipped_task(item))
    sources, posing = [], {}
    for rid, identity, payload in tasks.db.execute('SELECT result_id,identity,payload FROM pipeline_sources'):
        if not rid:
            continue
        sources.append({'result_id': rid, 'identity': identity})
        try:
            source = json.loads(payload)
        except (TypeError, ValueError, RecursionError):
            continue
        if not isinstance(source, dict):
            continue
        posing[rid] = [coordinates(source), coordinates(source.get('problem')), coordinates(source.get('upstream'))]
    inventory = call_native({'schema': 'outreach.sibling-inventory.v1', 'task_id': task_id,
                             'mathesis_base_url': settings('mathesis').get('base_url', ''),
                             'tasks': projected, 'sources': sources, 'posing': posing, 'skipped_tasks': skipped_tasks,
                             **_evidence(tasks.db, projected, advisory=True)}, program='outreach-creation-recovery',
                            label='Sibling inventory')
    skipped = inventory.pop('skipped', 0)
    if skipped:
        print(f'sibling-inventory skipped={skipped}', file=sys.stderr, flush=True)
    return inventory


def _data(data):
    # Preserve key presence even for null intents. No private bodies cross the port.
    fields = dict.fromkeys(data)
    for key in ('continuation_id', 'execution_restart'):
        if key in data:
            fields[key] = data[key]
    if data.get('reason') == WORKFLOW_CHANGED:
        fields['reason'] = WORKFLOW_CHANGED
    return fields


def _row(row, parents):
    inputs = row['request']['inputs']
    ids = ('id', 'result_id', 'result_ids', 'problem_id', 'problem_ids')
    fields = {k: inputs[k] for k in (*ids, 'note_round', 'note_value_uplifts', 'automation_parent')
              if k in inputs}
    if 'pipeline' in inputs:
        link = inputs['pipeline']
        fields['pipeline'] = ({k: link[k] for k in (*ids, 'scenario', 'source_identity',
                               'note_task_id', 'note_result_hash') if k in link} if isinstance(link, dict) else link)
    if isinstance(inputs.get('result'), dict):
        fields['result'] = {k: inputs['result'][k] for k in ids if k in inputs['result']}
    fields.update({k: None for k in ('sent_revision_result_id', 'previous_result') if k in inputs})
    if 'note_sources' in inputs:
        fields['note_sources'] = inputs['note_sources']
    request = {k: row['request'][k] for k in ('id', 'kind', 'workflow_hash')}
    request['inputs'] = fields
    if row['id'] in parents or row['data'].get('reason') == WORKFLOW_CHANGED:
        hashes = request['_note_chain_projection'] = {}
        if 'previous_result' in inputs:
            hashes['previous_result_equality_hash'] = _equality_hash(inputs['previous_result'])
        if isinstance(inputs.get('note'), dict) and 'task_id' in inputs['note']:
            fields['note'] = {'task_id': inputs['note']['task_id']}
            hashes['note_hash'] = digest(inputs['note'])
    projected = {**{k: row[k] for k in ('id', 'kind', 'owner', 'state', 'revision')},
                 'request': request, 'data': _data(row['data'])}
    if row['id'] in parents:
        data = row['data']
        result = data.get('result')
        projected['_note_chain_projection'] = {
            'result_hash': digest(result), 'result_equality_hash': _equality_hash(result)}
        if isinstance(result, dict):
            trimmed = {k: result[k] for k in ('outcome',) if k in result}
            if 'value_assessment' in result:
                trimmed['value_assessment'] = {'verdict': (result['value_assessment'] or {}).get('verdict')}
            if 'formalization_gaps' in result:
                trimmed['formalization_gaps'] = None
            projected['data']['result'] = trimmed
        for key, keys in (('review', ('verdict',)), ('note_chain', ('schema', 'workflow_hash', 'result_hash'))):
            if isinstance(data.get(key), dict):
                projected['data'][key] = {k: data[key][k] for k in keys if k in data[key]}
        if isinstance(data.get('review'), dict) and isinstance(data['review'].get('binding'), dict):
            binding = data['review']['binding']
            projected['data']['review']['binding'] = {
                k: binding[k] for k in ('task_id', 'workflow_hash', 'result_hash') if k in binding}
    return projected


def _parents(rows):
    # Hash untrimmed results only for dependencies of exact workflow holds.
    by_id = {r['id']: r for r in rows}
    pending = [r for r in rows if r['state'] == 'held' and r['data'].get('reason') == WORKFLOW_CHANGED]
    parents = set()
    while pending:
        inputs = pending.pop()['request']['inputs']
        links = [inputs.get('automation_parent'), inputs.get('note')]
        if isinstance(inputs.get('note_sources'), list):
            links.extend(inputs['note_sources'])
        ids = [link.get('task_id') for link in links if isinstance(link, dict)]
        if isinstance(inputs.get('pipeline'), dict):
            ids.append(inputs['pipeline'].get('note_task_id'))
        for key in ids:
            if isinstance(key, str) and key in by_id and key not in parents:
                parents.add(key)
                pending.append(by_id[key])
    return parents


def _evidence(db, rows, *, advisory=False):
    def event_data(raw):
        try:
            return _data(json.loads(raw))
        except (AttributeError, TypeError, ValueError, RecursionError):
            if not advisory:
                raise
            # A non-object fails Rust preflight for this task alone.
            return None

    inspect = [r['id'] for r in rows if r['state'] in ('queued', 'held', 'revising') and r['revision'] > 1]
    events = db.execute("""SELECT id,state,revision,data FROM task_events
        WHERE id IN (SELECT value FROM json_each(?)) ORDER BY seq""", (canonical(inspect),)) if inspect else ()
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    return {
        'events': [{'id': task, 'state': state, 'revision': revision, 'data': event_data(data)}
                   for task, state, revision, data in events],
        'items': [dict(r) for r in db.execute('SELECT id FROM items')] if 'items' in tables else [],
        'attempts': [dict(r) for r in db.execute('SELECT DISTINCT item FROM attempts')] if 'attempts' in tables else [],
    }


def plan(db, rows, sources, covered, *, resolved=None, backfill=(), auto_backfill=False,
         covered_tasks=None):
    parents = _parents(rows)
    rows = [_row(r, parents) for r in rows if r['kind'] in {'shortnote', 'mathesis'} or r['id'] in parents
            or r['data'].get('reason') == WORKFLOW_CHANGED or 'continuation_id' in r['data']]
    records = []
    for row in sources:
        record = {k: row[k] for k in ('result_id', 'identity', 'task_id')}
        if resolved is not None:
            record.update(resolved=row['result_id'] in resolved,
                          backfill=not row['baseline'] or auto_backfill or row['result_id'] in backfill)
        records.append(record)
    result = call_native({
        'schema': 'outreach.source-notes.v2',
        'tasks': rows,
        **_evidence(db, rows),
        'sources': records,
        'covered_tasks': [{'id': key, 'result_id': rid, 'successor': successor}
                          for key, (rid, successor) in (covered_tasks or {}).items()],
        'covered': {rid: [r['id'] for r in notes] for rid, notes in covered.items()},
    }, program='outreach-creation-recovery', label='Source notes')
    if resolved is not None:
        selected = result['covered_tasks']
        require(type(result['deferred']) is int and result['deferred'] >= 0
                and isinstance(result['plans'], dict) and isinstance(selected, list)
                and len(set(selected)) == len(selected)
                and all(key in covered_tasks for key in selected), 'Invalid source plan')
    return result


def workflow_holds(db, rows):
    if not any(r['state'] == 'held' and r['data'].get('reason') == WORKFLOW_CHANGED for r in rows):
        return set(), {}
    sources = db.execute('SELECT result_id,identity,task_id FROM pipeline_sources')
    result = plan(db, rows, sources, {})
    eligible, newer = result['workflow_holds'], result['workflow_successors']
    require(result['workflow_reason'] == SUPERSEDED_BY_NEWER
            and isinstance(eligible, list) and all(isinstance(k, str) for k in eligible)
            and isinstance(newer, dict) and all(isinstance(v, str) and v for v in newer.values())
            and not set(eligible).intersection(newer), 'Invalid workflow closure')
    return set(eligible), newer


def _inventory(db, row=None):
    # Within a writer transaction include later siblings, all registrations
    # and the full chain of parent references. Preserve physical arrival order.
    sql = """SELECT id,kind,owner,state,revision,request,data FROM tasks
             WHERE kind IN ('shortnote','mathesis') OR json_extract(data,'$.reason')=?
                OR json_type(data,'$.continuation_id') IS NOT NULL ORDER BY rowid"""
    params = (WORKFLOW_CHANGED,)
    if row is not None:
        sql = """WITH RECURSIVE parents(id) AS (
                     SELECT ? UNION
                     SELECT json_extract(t.request,'$.inputs.automation_parent.task_id')
                     FROM tasks t JOIN parents p ON t.id=p.id UNION
                     SELECT json_extract(t.request,'$.inputs.pipeline.note_task_id')
                     FROM tasks t JOIN parents p ON t.id=p.id UNION
                     SELECT json_extract(t.request,'$.inputs.note.task_id')
                     FROM tasks t JOIN parents p ON t.id=p.id UNION
                     SELECT json_extract(s.value,'$.task_id')
                     FROM tasks t JOIN parents p ON t.id=p.id, json_each(t.request,'$.inputs.note_sources') s
                     WHERE s.type='object')
                 SELECT id,kind,owner,state,revision,request,data FROM tasks
                 WHERE id IN parents OR (owner=? AND kind=?)
                    OR json_extract(data,'$.continuation_id')=? ORDER BY rowid"""
        params = (row['id'], row['owner'], row['kind'], row['id'])
    return [{**dict(r), 'request': json.loads(r['request']), 'data': json.loads(r['data'])}
            for r in db.execute(sql, params)]


def current_holds(db, row):
    """Refresh the affected line after another writer edit in this pass."""
    try:
        return workflow_holds(db, _inventory(db, row))
    except PLANNER_ERRORS:
        raise WorkflowPlanUnavailable from None


def resumable(db, row):
    """Recheck the single candidate inside the writer's transaction."""
    return row['id'] in current_holds(db, row)[0]


def supersede(tasks, row, successor):
    """Close one stale hold only while the same newer task still covers it."""
    with tasks.tx():
        current = tasks.get(row['id'])
        require(current['revision'] == row['revision'], 'Stale task writer')
        _, newer = current_holds(tasks.db, current)
        require(newer.get(row['id']) == successor and successor, 'Stale workflow successor')
        tasks._update(row['id'], row['revision'], 'superseded',
                      {**current['data'], 'reason': SUPERSEDED_BY_NEWER, 'successor': successor})
        tasks.db.execute('UPDATE pipeline_sources SET task_id=? WHERE task_id=?',
                         (successor, row['id']))


def apply(ledger, record, repair, request=None):
    """Return False without side effects if the snapshot no longer owns this link."""
    tasks = ledger.tasks
    with tasks.tx():
        # BEGIN IMMEDIATE keeps the observation valid through every task edit.
        current = tasks.db.execute('SELECT identity,task_id FROM pipeline_sources WHERE result_id=?',
                                   (record['result_id'],)).fetchone()
        if current is None or tuple(current) != (record['identity'], record['task_id']):
            return False
        if request is not None:
            tasks._add(request)
        successor = tasks.get(request['id'] if request is not None else repair['successor'])
        require(successor['kind'] == 'shortnote' and successor['state'] != 'superseded',
                'Invalid source successor')
        if not repair or not repair['covered']:
            link = successor['request']['inputs']['pipeline']
            require(link['scenario'] == 3 and link['result_id'] == record['result_id']
                    and link['source_identity'] == record['identity'], 'Wrong source successor')
        for edit in repair['retire'] if repair else ():
            old = tasks.get(edit['id'])
            require(old['id'] != successor['id'] and old['state'] in {'queued', 'held'}
                    and old['request']['inputs']['pipeline']['result_id'] == record['result_id'],
                    'Invalid source predecessor')
            data = {**old['data'], 'successor': successor['id'], 'reason': repair['reason']}
            if repair['covered']:
                data['covering_note_task_id'] = successor['id']
            tasks._update(old['id'], edit['revision'], 'superseded', data)
        if successor['id'] != record['task_id']:
            tasks.db.execute('UPDATE pipeline_sources SET task_id=? WHERE result_id=?',
                             (successor['id'], record['result_id']))
    ledger.save()
    return True


def dry_run(path):
    from .pipeline import note_coverage
    # Match outreach-ledger's snapshot contract. Tasks.__init__ would create
    # schema and compact events, while immutable SQLite ignores journal files.
    path = path.resolve(strict=True)
    require(not any(path.with_name(path.name + suffix).exists() for suffix in ('-wal', '-journal')),
            'Expected a standalone ledger snapshot')
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        rows = _inventory(db)
        sources = db.execute('SELECT result_id,identity,task_id FROM pipeline_sources').fetchall()
        counts = plan(db, rows, sources, note_coverage(rows, SimpleNamespace(db=db)))['counts']
    numeric = {'supersede_queued', 'supersede_held', 'protected_notes', 'stage_current',
               'relink_current', 'workflow_changed_eligible', 'workflow_changed_superseded',
               'workflow_changed_superseded_by_newer', 'workflow_changed_retained'}
    reasons = counts['workflow_changed_retained_reasons']
    require(set(counts) == numeric | {'workflow_changed_retained_reasons'}
            and all(type(counts[k]) is int and counts[k] >= 0 for k in numeric)
            and isinstance(reasons, dict) and reasons.keys() <= RETAINED_REASONS
            and all(type(n) is int and n > 0 for n in reasons.values())
            and sum(reasons.values()) == counts['workflow_changed_retained']
            and counts['workflow_changed_superseded_by_newer'] <= counts['workflow_changed_superseded'],
            'Invalid source counts')
    return counts


def command(argv):
    """Local inspection runs outside hosted logging, config and Release setup."""
    parser = argparse.ArgumentParser(prog='managed.control source-reconciliation',
                                     description='Count proposed source and workflow repairs offline.')
    parser.add_argument('--dry-run', action='store_true', required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        counts = dry_run(args.ledger)
    except (OSError, sqlite3.Error, subprocess.SubprocessError, KeyError, TypeError, ValueError):
        print('Source reconciliation unavailable. Check the snapshot and release helper.', file=sys.stderr)
        return 1
    print(canonical(counts))
