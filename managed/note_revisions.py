"""Reconcile short-note revisions with attachments on verified reply tasks."""
import base64
import binascii
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile

from .correspondence import problem_ids
from .mailbox import instant
from .queue import canonical, digest, require
from .tick import units

PURPOSE = 'merge-sent-revision'
DUPLICATE_REASON = 'Duplicate sent-revision merge of the same note'
READY_STATES = {'handoff-ready', 'verified'}
HEAD_STATES = READY_STATES | {'round-complete'}
NOTE_ROLES = {'note-pdf', 'note-tex', 'source-archive'}
HOLD_STATES = {'queued', 'credit-wait', 'awaiting-review', 'approved', 'handoff-ready', 'bounced'}
TEMPLATE_COMMENT_INSTRUCTION = (
    "Keep the template's typography and structure and remove its instruction comments "
    "(% lines telling you what to write) before delivering note.tex, or the presentation "
    "check will return it for revision."
)
LOCATOR_INSTRUCTION = (
    "Cite theorem, lemma, remark, figure, equation and page numbers as printed in the PDF of the "
    "cited version; arXiv's HTML rendering numbers proofs and equations differently."
)
OWN_UPSTREAM_CREDIT_INSTRUCTION = (
    'In a short note, before claiming an answer as new, search the public upstream repository '
    'the-omega-institute/trureturing at a pinned revision (filter its file tree, Lean files and Blueprint '
    "digests locally or read through the GitHub contents API by the source paper's title, problem or "
    "question number and the source author's surname; never put a personal name into an outside search "
    'engine) and our own published notes for an earlier answer to the same question or a special case, '
    'other than the upstream result and pinned Lean files this note presents. When one exists, credit it '
    'where the note uses it and in the prior-work paragraph: a trureturing answer by its pinned public '
    '.lean file link, declaration name and the date it first appeared upstream; a published note of ours '
    'by exact title, version, date and DOI, as for sibling notes. State precisely what this note adds. '
    'Such earlier answers of ours are not third-party prior work: keep them out of the structured '
    'prior_work_check and out of the title.'
)
ATTRIBUTION_INSTRUCTION = (
    "Credit each result, formula, construction and lemma the note does not prove itself to its "
    "original source at the place where the note uses it; standard textbook facts need no "
    "attribution. When a cited paper restates an earlier result with a citation, also cite the "
    "original after checking its bibliographic details. Cite our own earlier public notes and "
    "other public project documents the same way, never internal issues, pull requests or "
    "provenance pages. The title, abstract and metadata.json summary must not present earlier "
    "results as the note's own. Copy source titles exactly, and describe an untitled document "
    f"without inventing a title. {OWN_UPSTREAM_CREDIT_INSTRUCTION}"
)
PROBLEM_STATEMENT_INSTRUCTION = (
    "Before answering each problem listed in metadata.json problem_ids, state it in the note: "
    "quote the public source's wording with its locator, including each lettered part the note answers. "
    "Use only a short quotation from the source that posed the problem, never private correspondence. "
    "Every theorem, proposition and corollary statement must be readable on its own: define each "
    "notation, set and quantity it uses, and never refer to a part only by its letter."
)
SIBLING_INVENTORY_MARKER = "For short notes, check the sibling inventory."
SIBLING_INVENTORY_INSTRUCTION = (
    f"{SIBLING_INVENTORY_MARKER} The problems listed in this task's own request "
    "always belong to this task, even when listed with own_problem=true. Keep them in problem_ids. "
    "inputs.sibling_notes lists other note lines working on overlapping problems, so for any additional "
    "problem whose ID is another line's result ID, credit and cite that note without listing the ID "
    "in problem_ids or copying ledger states or line IDs into public files. "
    "If scope is not 'same source and input IDs' or omitted > 0, treat unlisted same-source problems "
    "as owned by another note. This includes 'input IDs only' and 'unavailable'. "
    "You may answer an additional sibling problem and list it in metadata.json problem_ids only if "
    "no other note covers it and every task for it is replaceable (replaceable=true), or if it has "
    "no task or coverage in a complete same-source inventory. "
    "If the inventory is unavailable, stick to this task's own problems. Never claim another note's "
    "answer as your result, even as a corollary. Cite another note only through its public published "
    "link. Never write inventory task IDs or ledger states into note.tex, metadata.json or any public file."
)
SIBLING_CITATION_INSTRUCTION = (
    "A published entry is our own earlier public note on the same source; when this note uses, extends "
    "or re-proves any of its results, cite it in the bibliography at the point of use by its exact title, "
    "version and date, using the entry's doi or else its public url, and do not present those results as new."
)


def sibling_inventory_prompt(inventory, original_scope=None):
    """Mechanical mirror of source_notes::siblings::prompt; byte parity tested.

    Evidence-derived sources support citations but retain conservative ownership.
    The original dispatch scope survives offloading of the inventory to a stub.
    """
    scope = original_scope if isinstance(original_scope, str) else inventory.get('scope', '')
    deferred = ''
    if scope in ('same source and input IDs', 'derived source and input IDs'):
        rule = SIBLING_CITATION_INSTRUCTION
    elif inventory.get('offloaded') is True and not scope:
        rule = ("Read the offloaded inventory's scope. For 'same source and input IDs' or "
                "'derived source and input IDs', apply the published-entry citation rule below.")
        deferred = '\n' + SIBLING_CITATION_INSTRUCTION
    else:
        rule = ('This inventory does not establish a shared source. Use public published links for entries '
                'you cite; the general attribution requirements still apply.')
    return ('\nCOORDINATOR-RESOLVED SIBLING INVENTORY (read-only ledger snapshot; request remains immutable):\n'
            + canonical(inventory) + '\nCURRENT SIBLING CITATION RULE (replaces only older sibling-citation wording; '
            'general attribution requirements still apply):\n' + rule + deferred + '\n'
            "If scope is not 'same source and input IDs' or omitted > 0, treat unlisted same-source problems "
            "as owned by another note. This includes 'derived source and input IDs', 'input IDs only' and 'unavailable'.\n")


INSTRUCTIONS = (
    'Merge the short-note head with the exact sent note revisions in selected_inputs. '
    'Keep every change sent to the correspondent and every addition on the short-note line, '
    'including prior-work findings and attribution. Make no new claims beyond the supplied versions. '
    'Keep the stable note ID and use a revision greater than both inputs and any existing public revision. '
    f'{TEMPLATE_COMMENT_INSTRUCTION} '
    f'{LOCATOR_INSTRUCTION} '
    f'{ATTRIBUTION_INSTRUCTION} '
    f'{PROBLEM_STATEMENT_INSTRUCTION} '
    f'{SIBLING_INVENTORY_INSTRUCTION} '
    'Return the complete rebuilt PDF and source, with a list in the private evidence of differences '
    'resolved and where each change appears. Carry forward the prior-work evidence and keep private '
    'correspondence and the difference list out of the public files. If the base has no prior-work '
    'check, perform the required check for the existing claims and their attribution.'
)


def result(row):
    return row['data'].get('result') or {}


def binding(row):
    return {'task_id': row['id'], 'result_hash': row.get('_note_chain_projection', {}).get('result_hash') or digest(result(row))}


def source_links(row):
    inputs = row['request']['inputs']
    links = [*inputs.get('note_sources', []), *result(row).get('note_sources', [])]
    pipeline = inputs.get('pipeline', {})
    if pipeline.get('note_task_id'):
        links.append({'task_id': pipeline['note_task_id'], 'result_hash': pipeline.get('note_result_hash')})
    if parent := inputs.get('automation_parent'):
        if parent.get('result_hash'):
            links.append(parent)
    return links


def note_files(row):
    return [a for a in result(row).get('artifacts', []) if a.get('role') in NOTE_ROLES]


def attachment_role(name):
    if re.match(r'^note(?:[._ -]|[0-9])', name, re.I):
        return {'.pdf': 'note-pdf', '.tex': 'note-tex', '.zip': 'source-archive'}.get(Path(name).suffix.lower())
    if re.fullmatch(r'source-v[1-9][0-9]*\.zip', name, re.I):
        return 'source-archive'
    return None


def strict_base64(encoded):
    """The same exact alphabet/padding contract on Python 3.12 and 3.15."""
    if not isinstance(encoded, str):
        raise TypeError('Attachment base64 must be a string')
    if not encoded.isascii():
        raise ValueError('Attachment base64 must be ASCII')
    if (len(encoded) % 4 or not re.fullmatch(r'[A-Za-z0-9+/]*={0,2}', encoded)
            or (encoded.endswith('==') and len(encoded.rstrip('=')) % 4 != 2)
            or (encoded.endswith('=') and not encoded.endswith('==') and len(encoded.rstrip('=')) % 4 != 3)):
        raise binascii.Error('Invalid attachment base64')
    return base64.b64decode(encoded, validate=True)


def attachment_fingerprint(item):
    try:
        raw = strict_base64(item['content_b64']) if 'content_b64' in item else None
    except (ValueError, TypeError):
        require(False, 'Invalid attachment base64')
    decoded = hashlib.sha256(raw).hexdigest() if raw is not None else None
    if 'content_sha256' in item:
        sha = item['content_sha256']
        require(isinstance(sha, str) and re.fullmatch(r'[0-9a-f]{64}', sha),
                'Invalid projected attachment digest')
        require(decoded is None or decoded == sha, 'Attachment digest differs from decoded bytes')
    else:
        require(decoded is not None, 'Missing attachment content')
        sha = decoded
    return sha, len(raw) if raw is not None else item.get('content_bytes')


def merge_identity(result_id, head, replies):
    return {'purpose': PURPOSE, 'result_id': result_id,
            'sources': [binding(head), *(binding(r) for r in replies)]}


def merge_task_id(result_id, head, replies):
    return 'shortnote-' + digest(merge_identity(result_id, head, replies))[:32]


def sources_key(head, replies):
    """One merge per note version pair: results sharing a note share it."""
    return canonical([binding(head), *(binding(r) for r in replies)])


def original_merge(row):
    """A staged merge. Its review, user-answer and guard continuations copy the
    same note_sources but carry their own automation_parent purpose."""
    return (Revisions.is_merge(row)
            and (row['request']['inputs'].get('automation_parent') or {}).get('purpose') == PURPOSE)


def merges_by_sources(rows):
    found = {}
    for row in rows.values():  # Ledger creation order: the earliest merge wins.
        if (row['kind'] == 'shortnote' and original_merge(row) and row['state'] != 'superseded'):
            found.setdefault(canonical(row['request']['inputs'].get('note_sources', [])), row['id'])
    return found


def parent_gate(request, tasks, reply):
    links = request['inputs'].get('note_sources', [])
    require(request['kind'] == 'shortnote' and len(links) >= 2 and links[1] == binding(reply),
            'Sent note merge needs exact source note and reply bindings')
    sources = []
    for index, link in enumerate(links):
        source = tasks.get(link['task_id'])
        sources.append(source)
        require(link == binding(source), 'Sent note merge source version changed')
        require((index == 0 and source['kind'] == 'shortnote')
                or (index > 0 and source['kind'] == 'reply' and source['state'] == 'verified'
                    and source['data'].get('sent_receipt')),
                'Sent note merge requires a short-note base and verified replies')
    return sources


class Revisions:
    def __init__(self, tasks, rows=None):
        if rows is None:
            rows = tasks.of_kinds('reply', 'shortnote', 'mathesis')
        self.rows = {r['id']: r for r in rows}
        self.ids = {r['id']: problem_ids(r) for r in rows if r['kind'] != 'reply'}
        self.files = {}
        self.shortnote_ids_by_sha = defaultdict(set)
        self.heads = {}
        self.sent = defaultdict(list)
        self.replies = {}
        self.attachments = {}
        for row in rows:
            if row['kind'] != 'shortnote':
                continue
            cached = tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',
                                      ('note-coverage:' + row['id'],)).fetchone()
            if cached:
                coverage = json.loads(cached[0])
                if coverage.get('result_hash') == binding(row)['result_hash']:
                    self.ids[row['id']].update(coverage.get('problem_ids', []))
            self.files[row['id']] = note_files(row)
            for a in self.files[row['id']]:
                self.shortnote_ids_by_sha[a['sha256']].update(self.ids[row['id']])
            if (row['state'] in HEAD_STATES and result(row).get('outcome') == 'completed'
                    and self.files[row['id']]):
                for result_id in self.ids[row['id']]:
                    self.heads[result_id] = row  # Tasks are in ledger creation order.
        for row in rows:
            if row['kind'] == 'reply' and row['state'] == 'verified':
                self.index_reply(row)
        for entries in self.sent.values():
            entries.sort(reverse=True)

    def sources(self, row):
        for link in source_links(row):
            parent = self.rows.get(link['task_id'])
            if (parent and parent['kind'] == 'shortnote'
                    and binding(parent)['result_hash'] == link.get('result_hash')):
                yield parent

    def index_reply(self, row):
        data = row['data']
        receipt = data.get('sent_receipt') or {}
        packet = data.get('packet_override') or result(row).get('packet') or {}
        if not receipt.get('remote_id') or not receipt.get('evidence_ref') or not packet.get('attachments'):
            return
        if receipt.get('content_hash') != (packet.get('_note_chain_sha256') or digest(packet)):
            return
        try:
            at = instant(receipt['at']).timestamp()
        except (KeyError, ValueError, TypeError, AttributeError):
            return
        inputs = row['request']['inputs']
        ids = problem_ids(row) | set(packet.get('problem_ids', []))
        selected = [*inputs.get('selected_inputs', []),
                    *data.get('thread_inputs', {}).get('selected_inputs', [])]
        known = {a['sha256']: a for a in selected if a.get('sha256') and a.get('release_tag')}
        known.update((a['sha256'], a) for a in note_files(row))
        source_ids = defaultdict(set)
        for parent in self.sources(row):
            for a in self.files[parent['id']]:
                known.setdefault(a['sha256'], a)
                source_ids[a['sha256']].update(self.ids[parent['id']])
        # A selected note input can establish the result even in a legacy packet
        # with no explicit problem IDs.
        for a in selected:
            tag = a.get('release_tag', '')
            if a.get('role') in NOTE_ROLES or attachment_role(a.get('name', '')):
                ids.update(self.ids.get(tag.removeprefix('outreach-task-'), set()))
                ids.update(self.shortnote_ids_by_sha[a.get('sha256')])
        attached = {}
        for item in packet['attachments']:
            sha, size = attachment_fingerprint(item)
            ref = known.get(sha, {})
            if size is None:
                size = ref.get('bytes')
            role = ref.get('role')
            if role not in NOTE_ROLES:
                role = attachment_role(item['name']) or attachment_role(ref.get('name', ''))
            if not role:
                continue
            if sha in known:
                source_ids[sha].update(self.shortnote_ids_by_sha[sha])
            attached[sha] = {**ref, 'role': role, 'sha256': sha, 'bytes': size}
            self.attachments[row['id'], sha] = item
        if not attached:
            return
        self.replies[row['id']] = row
        for result_id in ids.union(*(source_ids[sha] for sha in attached)):
            hashes = tuple(sha for sha in attached
                           if not source_ids[sha] or result_id in source_ids[sha])
            if hashes:
                self.sent[result_id].append((at, row['id'], hashes))
        self.files[row['id']] = list(attached.values())

    def incorporated(self, row):
        """Follow pinned short-note inputs, including earlier merged rounds."""
        hashes, seen, pending = set(), set(), [row]
        while pending:
            current = pending.pop()
            if current['id'] in seen:
                continue
            seen.add(current['id'])
            hashes.update(a['sha256'] for a in note_files(current))
            if current['kind'] == 'shortnote':
                hashes.update(a['sha256'] for a in current['request']['inputs'].get('selected_inputs', [])
                              if a.get('sha256') and a.get('release_tag'))
                for link in current['request']['inputs'].get('note_sources', []):
                    reply = self.replies.get(link['task_id'])
                    if reply and binding(reply) == link:
                        hashes.update(a['sha256'] for a in self.files[reply['id']])
            pending.extend(self.sources(current))
        return hashes

    def missing(self, result_id, row):
        sent = self.sent.get(result_id)
        if not sent:
            return []
        hashes = self.incorporated(row)
        missing = []
        for _, task_id, attachments in sent:
            if not hashes.issuperset(attachments):
                missing.append(self.replies[task_id])
                hashes.update(attachments)  # Distinct earlier sent versions only.
        return missing

    def divergences(self):
        for result_id, head in sorted(self.heads.items()):
            if replies := self.missing(result_id, head):
                yield result_id, head, replies

    def reason(self, row, extra_ids=()):
        ids = problem_ids(row) | set(extra_ids)
        for source in self.sources(row):
            ids.update(self.ids[source['id']])
        for result_id in sorted(ids & self.sent.keys()):
            head = self.heads.get(result_id)
            if head and (self.missing(result_id, head)
                         or (self.is_merge(head) and head['state'] not in READY_STATES)):
                return f'Sent note revision for {result_id} requires a handoff-ready merged short note'
            if missing := self.missing(result_id, row):
                return f'Stale note for {result_id} omits the verified sent revision from {missing[0]["id"]}'
        return None

    @staticmethod
    def is_merge(row):
        return bool(row['request']['inputs'].get('sent_revision_result_id'))

    def work(self):
        rows = []
        for result_id, head in sorted(self.heads.items()):
            replies = self.missing(result_id, head)
            if replies:
                base, reply = head, replies[0]
                task_id = (merges_by_sources(self.rows).get(sources_key(base, replies))
                           or merge_task_id(result_id, base, replies))
            elif self.is_merge(head) and head['state'] == 'round-complete':
                sources = head['request']['inputs']['note_sources']
                base, reply = self.rows[sources[0]['task_id']], self.replies[sources[1]['task_id']]
                task_id = head['id']
            else:
                continue
            merge_id = None
            seen = set()
            while task_id in self.rows and task_id not in seen:
                seen.add(task_id)
                merge_id = task_id
                row = self.rows[merge_id]
                successor = row['data'].get('continuation_id') or row['data'].get('successor')
                if not successor:
                    break
                task_id = successor
            rows.append({'result_id': result_id, 'head_task_id': base['id'],
                         'head_sha256': [a['sha256'] for a in self.files[base['id']]],
                         'reply_task_id': reply['id'],
                         'reply_sha256': [a['sha256'] for a in self.files[reply['id']]],
                         'merge_task_id': merge_id})
        return rows

    def selected_inputs(self, ledger, head, replies):
        selected = [a for a in result(head)['artifacts'] if a['role'] in NOTE_ROLES | {'evidence'}]
        for reply in replies:
            sent = self.files[reply['id']]
            for ref in sent:
                if not ref.get('release_tag'):
                    ref = self.preserve_attachment(ledger, reply, ref)
                selected.append(ref)
            if len([a for a in sent if a['role'] == 'note-pdf']) == 1:
                sources = [a for a in note_files(reply) if a['role'] != 'note-pdf']
                for role in ('note-tex', 'source-archive'):
                    matching = [a for a in sources if a['role'] == role]
                    if len(matching) == 1:
                        selected.extend(matching)
        return list({(a['release_tag'], a['name'], a['sha256']): a for a in selected}.values())

    def preserve_attachment(self, ledger, reply, ref):
        """Promote exact packet bytes when the reply did not return a separate asset."""
        from .control import verify_artifacts

        item = self.attachments[reply['id'], ref['sha256']]
        suffix = Path(item['name']).suffix.lower()
        ref = {**ref, 'release_tag': 'outreach-task-' + reply['id'],
               'name': 'sent-note-' + ref['sha256'] + suffix}
        with tempfile.TemporaryDirectory(prefix='sent-note-') as temp:
            path = Path(temp) / ref['name']
            path.write_bytes(strict_base64(item['content_b64']))
            ledger.releases.preserve_task(path, ref['release_tag'])
            verify_artifacts({'artifacts': [ref]}, ledger.releases, temp)
        return ref


def gate(row, tasks, extra_ids=()):
    if row['kind'] in {'mathesis', 'shortnote'}:
        reason = Revisions(tasks).reason(row, extra_ids)
        require(reason is None, reason)


def hold_stale(ledger, revisions):
    rows = [r for r in revisions.rows.values() if r['kind'] == 'mathesis' and r['state'] in HOLD_STATES]
    for row in units(ledger, 'sent-revision-holds', rows):
        if reason := revisions.reason(row):
            ledger.tasks.update(row['id'], row['revision'], 'held',
                                {**row['data'], 'reason': reason, 'hold_kind': 'sent-note-revision'})
            ledger.save()


def dedupe(ledger, revisions):
    """Supersede unstarted duplicate merges of the same note version pair."""
    from .tasks import unstarted
    revive_continuations(ledger, revisions)
    keep = merges_by_sources(revisions.rows)
    for row in list(revisions.rows.values()):
        if (row['kind'] == 'shortnote' and original_merge(row) and row['state'] == 'queued'
                and unstarted(row)):
            key = canonical(row['request']['inputs'].get('note_sources', []))
            if keep.get(key) not in (None, row['id']):
                updated = ledger.tasks.update(row['id'], row['revision'], 'superseded',
                                              {**row['data'], 'reason': DUPLICATE_REASON,
                                               'successor': keep[key]})
                revisions.rows[row['id']] = updated or ledger.tasks.get(row['id'])
                ledger.save()


def revive_continuations(ledger, revisions):
    """Requeue a merge's continuation that dedupe superseded as a duplicate of its
    own parent. The parent stays revising on that continuation_id and could never
    finish (2026-11-29 to 2026-12-05, before dedupe compared original merges only)."""
    from .tasks import unstarted
    for row in list(revisions.rows.values()):
        if (row['kind'] != 'shortnote' or row['state'] != 'superseded' or not Revisions.is_merge(row)
                or original_merge(row) or row['data'].get('reason') != DUPLICATE_REASON
                or not unstarted(row)):
            continue
        parent = revisions.rows.get((row['request']['inputs'].get('automation_parent') or {}).get('task_id'))
        if (not parent or parent['state'] != 'revising'
                or parent['data'].get('continuation_id') != row['id']
                or row['data'].get('successor') != parent['id']):
            continue
        data = {k: v for k, v in row['data'].items() if k not in {'reason', 'successor'}}
        updated = ledger.tasks.update(row['id'], row['revision'], 'queued', data)
        revisions.rows[row['id']] = updated or ledger.tasks.get(row['id'])
        ledger.save()


def stage(ledger, revisions, revision, budget):
    from .pipeline import request

    dedupe(ledger, revisions)
    staged = merges_by_sources(revisions.rows)
    for result_id, head, replies in units(ledger, 'sent-revision-merges', list(revisions.divergences()),
                                          key=lambda item: item[0]):
        task_id = merge_task_id(result_id, head, replies)
        if sources_key(head, replies) in staged:
            continue
        identity = merge_identity(result_id, head, replies)
        if task_id in revisions.rows:
            old = revisions.rows[task_id]
            if old['state'] != 'superseded' or old['data'].get('reason') == DUPLICATE_REASON:
                continue
            # Superseded by an older rule (e.g. note coverage): stage afresh.
            identity = {**identity, 'restaged_from': task_id}
            task_id = 'shortnote-' + digest(identity)[:32]
            if task_id in revisions.rows:
                continue
        if not budget:
            break
        budget -= 1
        inputs = head['request']['inputs']
        try:
            selected = revisions.selected_inputs(ledger, head, replies)
        except (OSError, RuntimeError, ValueError) as error:
            print(f'Sent note revision {result_id}: artifact preservation failed ({type(error).__name__})',
                  file=sys.stderr)
            continue
        merge = {key: inputs[key] for key in ('pipeline', 'result', 'owner_ids', 'recorded_contacts',
                                              'joint_work', 'authorship') if key in inputs}
        merge.update(sent_revision_result_id=result_id, problem_ids=sorted(revisions.ids[head['id']]),
                     automation_parent={**binding(replies[0]), 'purpose': PURPOSE},
                     note_sources=identity['sources'],
                     selected_inputs=selected, previous_result=result(head), note_round='uplift',
                     instructions=INSTRUCTIONS)
        ledger.tasks.add(request('shortnote', identity, head['owner'], merge, revision, tasks=ledger.tasks))
        staged[sources_key(head, replies)] = task_id
        ledger.save()
    return budget
