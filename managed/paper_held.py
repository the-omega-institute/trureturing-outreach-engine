"""Serialized ledger adapter for the native held-first-contact policy."""
import subprocess

from .location import paper_held_mode, source_head
from .note_chain import call_native
from .queue import GateError, digest, require
from .registry import gate_reads, read
from .thread_staging import build_request
from .tick import unit

INSTRUCTIONS = (
    'Deliver the verified result in inputs.converted_firstcontact to the authors of its '
    'source paper in this existing research thread. Address the recorded To authors and '
    'copy the recorded Cc coauthors, preserving required reply-all participants. Recall our '
    'earlier letter in one sentence and give the readable proof in the body. Apply the '
    'first-contact content and credit rules, omitting the standard trureturing opening '
    'because this thread already introduced us. Introduce Mathesis at most once per correspondent.'
)


def convert(ledger, config, root, revision, *, reply_budget=None):
    if (paper_held_mode(config) != 'thread-reply' or config['paused']
            or not config['kinds'].get('reply') or reply_budget == 0):
        return []
    tasks = ledger.tasks
    attempt_filter = ('AND NOT EXISTS (SELECT 1 FROM attempts WHERE item=tasks.id)'
                      if tasks.db.execute("SELECT 1 FROM sqlite_master WHERE name='attempts'").fetchone()
                      else '')
    ids = tasks.db.execute(f"""
        SELECT id FROM tasks WHERE kind='firstcontact' AND state='held'
          AND (json_extract(data,'$.reason')='paper-author-already-contacted'
               OR json_extract(data,'$.reason') GLOB 'First-contact index gate refused *')
          {attempt_filter}
          AND json_extract(data,'$.draft_intent') IS NULL
          AND json_extract(data,'$.draft_receipt') IS NULL
          AND json_extract(data,'$.sent_receipt') IS NULL
        ORDER BY rowid
    """).fetchall()
    if not ids:
        return []
    revision = revision or source_head()
    updated = []
    with unit(ledger, 'advance', 'paper-held-conversion') as ready, gate_reads({}):
        if not ready:
            return []
        try:
            tables = {}
            for table in ('contacts', 'threads', 'refusals', 'decisions'):
                try:
                    tables[table] = read(root, table)
                except FileNotFoundError:
                    if table not in {'threads', 'decisions'}:
                        raise
            # Reconsider a failed staging gate when its inputs change.
            binding = digest([tables, revision])
            busy_threads = [row[0] for row in tasks.db.execute("""
                SELECT json_extract(request,'$.inputs.thread_ref.thread_id') FROM tasks
                WHERE kind='reply' AND json_type(request,'$.inputs.converted_firstcontact')='object'
                  AND state NOT IN ('verified','no-reply','failed','superseded','owner-discarded',
                                    'answered-by-mail','question-closed','held')
            """)]
            rows = [tasks.get(rec[0]) for rec in ids]
            rows = [row for row in rows if row['data'].get('paper_held_staging_binding') != binding]
            if not rows:
                return []
            edits = call_native({'schema': 'outreach.paper-held.v1', 'config': config, 'tables': tables,
                                 'rows': rows, 'budget': reply_budget, 'busy_threads': busy_threads},
                                program='outreach-creation-recovery', label='Paper-held conversion')
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            ledger.connector_errors.append({'connector': 'paper-held conversion', 'error': type(exc).__name__})
            return []
        for edit in edits:
            old = tasks.get(edit['id'])
            require(old['revision'] == edit['revision'] and old['state'] == 'held', 'Stale paper-held selection')
            selection = edit['selection']
            request = None
            if isinstance(selection, str):
                outcome = selection
            else:
                try:
                    request = build_request(selection['thread_id'], 'reply', INSTRUCTIONS, root, revision)
                except GateError:
                    outcome = 'thread-gate-blocked'
                if request is not None:
                    request['id'] = 'reply-' + digest([old['id'], selection['thread_id']])[:32]
                    request['inputs']['converted_firstcontact'] = selection['converted_firstcontact']
                    outcome = 'staged'
            data = {**old['data'], 'paper_held_conversion': outcome}
            data.pop('paper_held_staging_binding', None)
            if outcome == 'thread-gate-blocked':
                data['paper_held_staging_binding'] = binding
            if data == old['data'] and request is None:
                continue
            # Intake and pipeline derivation use this same task staging path.
            # The predecessor and successor travel in a single ledger update.
            with tasks.tx():
                if request is None:
                    tasks._update(old['id'], old['revision'], 'held', data, event_reason=outcome)
                else:
                    tasks._add(request)
                    tasks._update(old['id'], old['revision'], 'superseded',
                                  {**data, 'successor': request['id']},
                                  event_reason='Paper-held first contact converted to a thread reply')
            updated.append(old['id'])
        if updated:
            ledger.save()
    return updated
