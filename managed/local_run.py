"""Local Codex execution; only the coordinator admits signed results to the ledger."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager
import copy
import fcntl
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time

from . import control
from .location import ENGINE_ROOT
from .process_groups import signal_group
from .thread_staging import effective_inputs
from .queue import canonical, digest, require
from .tasks import KINDS, local_restart, matches_workflow, unstarted


STAGED_RELEASE_INPUTS = """PRE-STAGED RELEASE INPUTS
[]
The listed private Release files are already present at their workspace paths.
Before any Release read, verify and use each listed file. Match the exact private
repository, tag and name to the task (asset on offload stubs). Require a regular
file, no links in the path, and recheck exact bytes and SHA-256 against both this
list and the request or verified offload. This satisfies all download instructions
below, including nested references. A listed file missing or failing verification
requires a "Source staging incomplete:" hold. Never include inputs in deliverables.
"""
LOCAL_RUNTIME = """LOCAL RUNTIME:
You run locally, with the same task/result contract as CMA below.
""" + STAGED_RELEASE_INPUTS
REMOTE_RUNTIME = "REMOTE CODEX RUNTIME:\n" + STAGED_RELEASE_INPUTS
LOCAL_OUTPUT = """Never search for credentials or read the review key.
Write selected outputs below deliverables/ and the exact final result JSON required
by the contract below to result.json. Do not sign or stage control/review assets,
send or publicly publish; the host preserves selected artifacts after you finish.

"""
# Mirror outreach_core::inputs_bundle::{CAP, SAME_MACHINE_RELEASE_CAP}, respectively.
REMOTE_RELEASE_BUDGET = '8 MiB'
LOCAL_RELEASE_BUDGET = '1 GiB'
PREAMBLE = LOCAL_RUNTIME + f"""Read historical pins through the named repository's Git
trees and Contents APIs, using the existing gh session. This replaces CMA's NyxID
GitHub connection instructions. Use gh to download only Release inputs absent
from this list, including those outside the shared {LOCAL_RELEASE_BUDGET} staging budget.
""" + LOCAL_OUTPUT

NYXID_READS = """Use the existing NyxID GitHub connection for GitHub API reads. Follow all pinned
commit, tree, blob and workflow checks below. For Contents use this GET request.
{route} "repos/$repo/contents/$path?ref=$sha"{via} --output json
Only for Release inputs absent from this list (including files that did not
fit the shared {budget} staging budget),
use the selected proxy connection and the staging failure rules below.
{route} "repos/$repo/releases/tags/$release_tag"{via} --output json
Select the exact asset by name from the private repository's Release. Use its
numeric asset_id and a new scratch file inside this workspace. A redirect with
no bytes is a failed read. Every proxy asset read requires --stream.
An asset read without --stream is invalid, even for JSON or text.
{route} "repos/$repo/releases/assets/$asset_id"{via} -H "Accept: application/octet-stream" --stream > "$scratch"
Verify the exact byte size and SHA-256 before use. Do not follow redirects,
use browser download URLs or read raw credentials. If bytes are unavailable
apply the staging failure rules below.
"""

MATHESIS_HANDOFF = """When a Mathesis handoff reuses the approved note PDF and source
archive unchanged, make an exception and copy those staged files byte for byte
into deliverables/ under the names the workflow specifies and check that each
copy's SHA-256 matches the listed input hash.
If the task's revision rule requires a repack, follow that rule instead.
"""

NATIVE = ENGINE_ROOT / 'rust/target/release/outreach-local-run'
KEYCHAIN_RESTART_STATUS = 75
LOCAL_STATES = ('queued', 'credit-wait')


class ReleaseInputError(RuntimeError):
    """Bounded native Release staging failure."""


class CleanupUnconfirmed(RuntimeError):
    """The original reservation still needs reconciliation."""


def print_cleanup(error):
    message = error.args[0] if error.args and isinstance(error.args[0], str) else ''
    line = message.splitlines()[0] if message else ''
    if re.fullmatch(r'Remote cleanup unconfirmed for [A-Za-z0-9_.-]{1,120}-r[0-9]+(?:\. [A-Za-z ,.-]{1,200})?', line):
        print(line, file=sys.stderr)
    for remaining in error.args[1:]:
        if isinstance(remaining, str) and re.fullmatch(r'Remote cleanup unconfirmed for [A-Za-z0-9_.-]{1,120}-r[0-9]+', remaining):
            print(remaining, file=sys.stderr)


def exit_cleanup(error):
    print_cleanup(error)
    raise SystemExit(2) from None


# Local runs need network for gh/Release reads (selected attachments, pinned
# sources); without it they hold for "unread inputs". The result must match the
# CMA result contract exactly: extra or missing top-level keys fail staging.
RUN_INSTRUCTION=('Read prompt.txt in full and execute that task. Save the final result to result.json. '
                 'Before finishing, re-read the result contract in prompt.txt and check result.json '
                 'against it: exactly the required and permitted top-level keys, no additional keys '
                 '(for example no user_decision_ever at the top level), and every nested object in '
                 'the exact documented shape (registry_patch keeps all its keys, using null for absent '
                 'new_contact/alias_of). Fix any mismatch before you stop.')

def _configured_local(row, config):
    kinds = ((config or {}).get('sandbox_pool') or {}).get('local_kinds')
    return isinstance(kinds, list) and row['kind'] in kinds


def executable(row, *, config=None):
    """Allow unstarted work and locally routed prompt-only restarts."""
    if row['state'] not in LOCAL_STATES:
        return False
    return unstarted(row) or (local_restart(row) and _configured_local(row, config))


def _restart_sessions(row, config):
    """Project only admitted local sessions, never their prompts or results."""
    history = row['data'].get('execution_history')
    if not isinstance(history, list) or not _configured_local(row, config) or not local_restart(row):
        return []
    return [item['local_session_id'] for item in history
            if isinstance(item, dict) and item.get('executor') == 'local-codex'
            and isinstance(item.get('local_session_id'), str) and item['local_session_id']]


def legacy_shortnote(row):
    return (row['state'] in LOCAL_STATES and row['kind'] == 'shortnote'
            and 'policy_revision' not in row['request'])


def awaiting_repin(rows, tasks):
    legacy = [r for r in rows if legacy_shortnote(r)]
    if not legacy:
        return set()
    try:
        if not control.current_policy_revision():
            return set()
    except (ValueError, OSError, subprocess.SubprocessError):
        # A missing private checkout must not invalidate the entire snapshot.
        return {r['id'] for r in legacy}
    waiting = set()
    for row in legacy:
        try:
            # Without the ledger we cannot rule out prior execution or delivery.
            if tasks is None or tasks.legacy_source_pin_status(row, cached=True) in (
                    'eligible-queued', 'task-history', 'successor-live'):
                waiting.add(row['id'])
        except (ValueError, OSError, subprocess.SubprocessError):
            waiting.add(row['id'])
    return waiting


def failed_local(row):
    recovery = row.get('data', {}).get('recovery') or {}
    return row['state'] == 'failed' and recovery.get('suggested_exit') == 'local-codex'


def failed_execution_identity(row):
    """The original CMA lifecycle handles bound into a local takeover."""
    return {key: row['data'][key] for key in
            ('agent_id', 'operation_id', 'response_id', 'create_key', 'command_key')
            if key in row['data']}


def target(rows, task_id, takeover=False, *, tasks=None, config=None):
    # A named run may start at a revising parent or an ineligible task. Look
    # up each link without applying the pool's state or kind restrictions.
    lookup = tasks.find if rows is None else {r['id']: r for r in rows}.get
    row = lookup(task_id)
    require(row is not None, 'Unknown task')
    if takeover:
        require(failed_local(row), 'Task is not failed with suggested exit local-codex')
        require(not row['data'].get('agent_id') or control.agent_retired(row['data']),
                'Local takeover refused while the original CMA Agent may still execute')
        return row
    seen = set()
    while row['state'] == 'revising':
        seen.add(row['id'])
        child = row['data'].get('continuation_id')
        require(child not in seen, 'Continuation cycle')
        row = lookup(child) if isinstance(child, str) else None
        require(row is not None, 'Revision has no queued continuation')
    require(executable(row, config=config), 'Local execution is unavailable. CMA may already have admitted this task')
    require(not awaiting_repin([row], tasks),
            'Legacy shortnote source pin; wait for coordinator re-pin')
    return row


def _ordered(rows, kinds, created):
    created = created or {}

    def key(row):
        kind = row['kind']
        if kind in {'reply', 'research', 'firstcontact'}:
            tier = 0
        elif kind in {'mathesis', 'submission'}:
            tier = 1
        elif kind == 'shortnote' and row['request']['inputs'].get('note_round') != 'draft':
            tier = 2
        else:
            tier = 3
        return tier, created.get(row['id'], row['updated']), row['id']

    return sorted((r for r in rows if kinds is None or r['kind'] in kinds), key=key)


def selection(rows, kinds=None, created=None, *, tasks=None, config=None):
    candidates = [r for r in rows if executable(r, config=config) and (kinds is None or r['kind'] in kinds)]
    waiting = awaiting_repin(candidates, tasks)
    return _ordered((r for r in candidates if r['id'] not in waiting), None, created)


def failed_local_selection(rows, kinds=None, created=None):
    return _ordered(filter(failed_local, rows), kinds, created)


def workspace(row, root=control.ROOT):
    root = Path(root)
    index = json.loads((root / 'tables/workspaces.json').read_text())
    mail = (root / index['workspace_root']).resolve()
    for entry in index['workspaces']:
        if row['owner'] == entry['id'] or row['owner'] in entry.get('contact_ids', []):
            return (root / entry['path']).resolve()
    contacts = json.loads((root / 'tables/contacts.json').read_text())['contacts']
    for contact in contacts:
        if contact['id'] == row['owner']:
            for path in contact.get('hub', {}).get('workspace_paths', []):
                candidate = (root / path).resolve()
                if candidate.is_relative_to(mail):
                    return candidate
    return mail / 'outreach-maintenance'


def gates(row, tasks, result=None):
    """The same source, parent, ownership and thread gates as CMA results."""
    from .automation import parent_gate, paper_gate, owner_gate
    from .pipeline import source_gate
    from . import note_closure
    from .thread_staging import gate
    require(matches_workflow(row, control.workflow(row['kind'])), 'Workflow changed; wait for coordinator re-pin')
    source_gate(row['request'], tasks, control.ROOT)
    note_closure.source_gate(row['request'], tasks, result)
    parent_gate(row['request'], tasks)
    paper_gate(row['request'], control.ROOT)
    owner_gate(row['request'], control.ROOT)
    from .firstcontact_history import paper_contact_hold, PAPER_CONTACT_REASON
    require(paper_contact_hold(row, control.ROOT) is None, PAPER_CONTACT_REASON)
    control.firstcontact_gate(row['request'], control.ROOT)
    gate(row['request'], control.ROOT, row['data'].get('thread_inputs'))


def prepare(row, ledger, config, mailbox=None, *, fresh_process_on_invalid_record=False):
    """Hydrate missing private context in memory, without writing the restored DB."""
    from . import firstcontact_history
    from .thread_staging import resolve
    row = copy.deepcopy(row)
    inputs = row['request']['inputs']
    data = row['data']
    thread = (row['kind'] in {'reply', 'research'} and inputs.get('thread_ref')
              and not inputs.get('thread') and not data.get('thread_inputs'))
    history = row['kind'] in {'reply', 'firstcontact'} and not data.get('mailbox_history')
    if thread or history:
        if mailbox is None:
            from .affairs import _live_mailbox
            mailbox = _live_mailbox(control.ROOT, config,
                                    fresh_process_on_invalid_record=fresh_process_on_invalid_record)
        if thread:
            data['thread_inputs'] = resolve(row, mailbox, ledger, control.ROOT)
        if history:
            mailbox.begin_history_tick()
            data['mailbox_history'] = firstcontact_history.snapshot(ledger.tasks.clock)
            resolver = firstcontact_history.resolve_reply if row['kind'] == 'reply' else firstcontact_history.resolve
            resolver(row, mailbox, ledger, control.ROOT, data['mailbox_history'])
    gates(row, ledger.tasks)
    if row['kind'] == 'shortnote':
        from .source_notes import sibling_inventory
        data['sibling_inventory'] = sibling_inventory(ledger.tasks, row['id'])
    if row['kind'] in {'reply', 'firstcontact', 'mathesis'}:
        from .source_notes import note_bindings
        data['note_bindings'] = note_bindings(ledger.tasks, row['id'])
    return row


def prompt(row, config, capacity, remote=None):
    handoff = MATHESIS_HANDOFF if row['kind'] == 'mathesis' else ''
    if remote or row['request'].get('policy_revision'):
        github = dict(config.get('github') or {})
        service = (remote or {}).get('github_connection') or github.get('service')
        if service:
            require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]*', service), 'Invalid GitHub connection')
            if github.get('service') != service:
                # A user_service_id selects credentials for its original slug.
                github.pop('user_service_id', None)
            github['service'] = service
        via = ' --via-service "$user_service_id"' if github.get('user_service_id') else ''
        task = control.task_prompt(row, github if via else None, capacity)
        # Reuse CMA's default connection and exact read routes. Substitute
        # only its three command lines, never any serialized task input.
        command = re.compile(r'^nyxid proxy request (\S+) ("repos/\$repo/(?:commits|git)/[^"]+")'
                             r' --via-service "\$user_service_id" --output json$', re.MULTILINE)
        default = command.search(task)
        require(default, 'Missing CMA GitHub read route')
        route = 'nyxid proxy request ' + (service or default.group(1))
        task, count = command.subn(lambda m: f'{route} {m.group(2)}{via} --output json', task, count=3)
        require(count == 3, 'Incomplete CMA GitHub read route')
        runtime = REMOTE_RUNTIME if remote else LOCAL_RUNTIME
        budget = REMOTE_RELEASE_BUDGET if remote else LOCAL_RELEASE_BUDGET
        reads = NYXID_READS.format(route=route, via=via, budget=budget)
        return runtime + reads + handoff + LOCAL_OUTPUT + task
    return PREAMBLE + handoff + control.task_prompt(row, config.get('github'), capacity)


class LocalArtifacts:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()

    def artifact(self, agent_id, name, size, sha):
        path = (self.directory / name).resolve()
        require(path.is_relative_to(self.directory / 'deliverables'), 'Local artifact escapes deliverables/')
        require(path.stat().st_size == size, 'Local artifact size mismatch')
        raw = path.read_bytes()
        require(hashlib.sha256(raw).hexdigest() == sha, 'Local artifact checksum mismatch')
        return raw


def preserve(result, row, releases, directory):
    result = copy.deepcopy(result)
    control.validate_result(result, row)
    # Check the same legacy metadata as verify_artifacts before any selected
    # bytes can occupy immutable Release names.
    from .publication import uses_legacy_metadata, reviewed_json, reviewed_metadata
    local = LocalArtifacts(directory)
    if row['kind'] == 'shortnote' and result['outcome'] == 'completed' and uses_legacy_metadata(result):
        for artifact in result['artifacts']:
            if artifact['name'] == 'metadata.json':
                if 'agent_path' in artifact:
                    raw = local.artifact('local-codex', artifact['agent_path'],
                                         artifact['bytes'], artifact['sha256'])
                else:
                    with tempfile.TemporaryDirectory(prefix='metadata-', dir=directory) as temp:
                        raw = control.read_release_artifact(releases, artifact, temp)
                reviewed_metadata(reviewed_json(raw))
    control.verify_artifacts(result, releases, directory, local, 'local-codex',
                             shortnote=row['kind']=='shortnote', request=row['request'])
    control.validate_result(result, row, allow_packet_artifact=False)
    return result


def ingest(ledger, envelope, secret, *, config=None):
    """Called exclusively by Ledger.ingest in the serialized Actions tick."""
    config = config or {}
    fields = {'schema_version', 'task_id', 'request_hash', 'task_revision', 'executor',
              'session_id', 'result', 'signature', 'context'}
    takeover_fields = {'takeover', 'failed_execution'}
    require(isinstance(envelope, dict) and
            (set(envelope) == fields or set(envelope) == fields | takeover_fields),
            'Invalid local result envelope')
    takeover = envelope.get('takeover', False)
    if takeover:
        require(envelope.get('takeover') is True and isinstance(envelope.get('failed_execution'), dict),
                'Invalid local takeover binding')
    else:
        require('takeover' not in envelope and 'failed_execution' not in envelope,
                'Invalid local takeover binding')
    require(bool(secret), 'Local result verification key is not configured')
    signed = {k: v for k, v in envelope.items() if k != 'signature'}
    expected = hmac.new(secret.encode(), canonical(signed).encode(), hashlib.sha256).hexdigest()
    require(isinstance(envelope['signature'], str) and hmac.compare_digest(expected, envelope['signature']),
            'Local result signature failed')
    require(envelope['schema_version'] == 1 and envelope['executor'] == 'local-codex'
            and isinstance(envelope['session_id'], str) and envelope['session_id'].strip(),
            'Invalid local executor/session identity')
    require(isinstance(envelope['task_id'], str) and isinstance(envelope['request_hash'], str)
            and type(envelope['task_revision']) is int and envelope['task_revision'] > 0,
            'Invalid local task identity/revision')
    event_id = digest(envelope)
    tasks = ledger.tasks
    if tasks.db.execute('SELECT 1 FROM control_events WHERE id=?', (event_id,)).fetchone():
        return tasks.get(envelope['task_id'])
    row = tasks.get(envelope['task_id'])
    require(row['request_hash'] == envelope['request_hash'], 'Local result request hash is stale')
    # A failed row keeps receiving cleanup bookkeeping (Agent retirement,
    # recovery notes) while it runs locally, which bumps its revision. A
    # takeover is bound by the failed execution identity instead.
    require(takeover or row['revision'] == envelope['task_revision'], 'Local result task revision is stale')
    if takeover:
        require(failed_local(row), 'Local takeover admission rejected: task is no longer eligible')
        require(envelope['failed_execution'] == failed_execution_identity(row),
                'Local takeover failed execution identity is stale')
        require(not row['data'].get('agent_id') or control.agent_retired(row['data']),
                'Local takeover admission rejected: original CMA Agent may still execute')
    else:
        require(executable(row, config=config), 'Local result admission rejected: task already started or has a result')
    context = envelope['context']
    require(isinstance(context, dict) and set(context) <= {'thread_inputs', 'mailbox_history'},
            'Invalid local execution context')
    require(all(isinstance(v, dict) and (k not in row['data'] or row['data'][k] == v)
                for k, v in context.items()), 'Local context cannot replace coordinator evidence')
    data = {**row['data'], **context}
    candidate = {**row, 'data': data}
    result = copy.deepcopy(envelope['result'])
    control.validate_result(result, candidate, allow_packet_artifact=False)
    gates(candidate, tasks, result)
    require(all('agent_path' not in a for a in result['artifacts']), 'Local result needs preserved Release artifacts')
    presentation = {}
    control.verify_artifacts(result, ledger.releases, ledger.folder, shortnote=row['kind']=='shortnote',
                             presentation=presentation, request=row['request'])
    data['result'] = result
    with tasks.tx():
        # Compare again at the actual ledger write boundary.
        current = tasks.get(row['id'])
        if takeover:
            require(current['revision'] == row['revision'] and failed_local(current),
                    'Local takeover admission raced coordinator')
            require(envelope['failed_execution'] == failed_execution_identity(current),
                    'Local takeover execution identity changed')
            require(not current['data'].get('agent_id') or control.agent_retired(current['data']),
                    'Local takeover admission raced original CMA execution')
        else:
            require(current['revision'] == row['revision'] and executable(current, config=config),
                    'Local result admission raced CMA')
        state = control.collected_state(data, presentation, tasks, current)
        data.update(executor='local-codex', local_session_id=envelope['session_id'])
        if takeover:
            data['local_takeover'] = True
            data['failed_execution'] = envelope['failed_execution']
        tasks._update(row['id'], row['revision'], state, data)
        tasks.db.execute('INSERT INTO control_events VALUES(?,?)', (event_id, canonical(envelope)))
    return tasks.get(row['id'])


POLISH = """Final language pass on one outgoing email.
Read context.json (the complete correspondence: thread_inputs and mailbox_history),
prompt.txt (the task) and result.json (the draft; packet.body is the letter).
Rewrite packet.body as one coherent letter that reads naturally after the whole
thread: when it covers several points, open with one framing sentence, then follow
a logical order with smooth transitions instead of a stack of separate paragraphs.
Match the register and forms of address used in this thread; keep it light,
friendly and concise rather than stiffly academic. Write plainly: do not use em
dashes or en dashes as sentence punctuation (use a comma, a period or "and"
instead); hyphens inside words and minus signs in formulas are fine. Keep every fact, number,
formula, link, attachment mention, commitment and scope statement exactly; add
no new claims; keep the salutation; {ending}
Write only the new body text to polish/body.txt and a two-line change note to polish/notes.txt.
"""


ENDINGS = {
    'reply': 'end with "Best regards," followed by "{signoff}" and no affiliation lines.',
    # The first-contact review gate requires the configured closing and signature verbatim.
    'firstcontact': 'keep the closing invitation sentence, the two closing paragraphs after it and the '
                    'signature block exactly as in the draft, including its affiliation line.',
}


def closing_guard(kind, original, polished, packet=None, row=None):
    """A first contact whose draft passes the body gate must still pass it after polishing."""
    if kind != 'firstcontact':
        return None
    # Preserve any passing current draft, and also protect a valid in-flight
    # draft whose older opening or closing would already fail today's review.
    checks = [{}]
    if row is not None and control.older_firstcontact(row):
        checks.append({'older': row})
    for options in checks:
        try:
            control.firstcontact_review_body_gate(original, packet, **options)
        except ValueError:
            continue
        try:
            control.firstcontact_review_body_gate(polished, packet, **options)
        except ValueError as exc:
            return str(exc)
    return None


def env_without_review_key():
    return {k: v for k, v in os.environ.items()
            if k not in {'OUTREACH_REVIEW_KEY', 'OUTREACH_REVIEW_KEY_FILE', 'GITHUB_ACTIONS'}}


POLISH_TIMEOUT = 20 * 60


def check_cancelled(cancel):
    if cancel is not None and cancel.exists():
        raise ValueError('Local Codex interrupted')


def sweep_local_group(pgid, reaped):
    try:
        signal_group(pgid, signal.SIGTERM)
    except ProcessLookupError:
        if reaped:
            return  # The group is gone and its ID can be reused.
    except PermissionError:
        pass
    # EPERM can reflect a zombie leader on macOS. Only ESRCH confirms
    # that the group disappeared and its number may be reused.
    deadline = time.monotonic() + 1
    while True:
        try:
            signal_group(pgid, 0)
        except ProcessLookupError:
            return
        except PermissionError:
            pass
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(0.05, remaining))
    try:
        signal_group(pgid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def wait_local(process, pid_file, timeout, cancel):
    deadline = None if timeout is None else time.monotonic() + timeout
    pgid = process.pid  # start_new_session=True
    try:
        pid_file.write_text(str(pgid) + '\n')
        while True:
            check_cancelled(cancel)
            remaining = 0.2 if deadline is None else deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(process.args, timeout)
            try:
                code = process.wait(timeout=min(0.2, remaining))
                break
            except subprocess.TimeoutExpired:
                continue
    except BaseException:
        try:
            sweep_local_group(pgid, reaped=process.returncode is not None)
        finally:
            process.wait()
        raise
    # A successful leader can leave a background child holding the flock.
    sweep_local_group(pgid, reaped=True)
    return code


def polish_guard(original, polished):
    """Every link and attachment-like token of the draft must survive polishing."""
    import re
    tokens = set(re.findall(r'https?://\S+', original)) | set(re.findall(r'\b[\w.-]+\.(?:pdf|zip|lean|tex)\b', original))
    missing = sorted(t.rstrip('.,;)') for t in tokens if t.rstrip('.,;)') not in polished)
    return missing


def polish(result, directory, env, kind='reply', cancel=None, row=None):
    """Last step for every letter: one Codex pass over the full thread context."""
    packet = result.get('packet')
    if result.get('outcome') != 'completed' or not isinstance(packet, dict) or not packet.get('body'):
        return result
    directory = Path(directory)
    out = directory / 'polish' / 'body.txt'
    if not out.exists():
        (directory / 'polish').mkdir(exist_ok=True)
        signoff = ' and '.join(control.settings('identity')['first_names'])
        ending = ENDINGS.get(kind, ENDINGS['reply']).format(signoff=signoff)
        (directory / 'polish' / 'brief.txt').write_text(POLISH.format(ending=ending))
        with (directory / 'polish' / 'codex.jsonl').open('a') as log:
            check_cancelled(cancel)
            process = subprocess.Popen(['codex', 'exec', '-s', 'workspace-write', '--skip-git-repo-check',
                                        '-c', 'approval_policy="never"',
                                        '-c', 'sandbox_workspace_write.network_access=true', '--json',
                                        'Read polish/brief.txt and follow it.'],
                                       cwd=directory, stdin=subprocess.DEVNULL, stdout=log,
                                       stderr=subprocess.STDOUT, env=env, start_new_session=True)
            try:
                code = wait_local(process, directory / 'polish' / 'pid', POLISH_TIMEOUT, cancel)
            except subprocess.TimeoutExpired:
                # An overloaded upstream can keep Codex reconnecting long after
                # body.txt is written.
                code = -9
            if not out.exists():
                (directory / 'polish' / 'skipped.txt').write_text(
                    'Codex polish failed (exit ' + str(code) + '); original body kept.\n')
                return result
    body = out.read_text().strip('\n')
    missing = polish_guard(packet['body'], body)
    if not body.strip() or missing:
        (directory / 'polish' / 'skipped.txt').write_text('Guard kept the original body; missing: ' +
                                                         ', '.join(missing) + '\n')
        return result
    closing = closing_guard(kind, packet['body'], body, packet, row)
    if closing:
        (directory / 'polish' / 'skipped.txt').write_text('Guard kept the original body; ' + closing + '\n')
        return result
    result = copy.deepcopy(result)
    result['packet']['body'] = body
    result['report'] = (result.get('report') or '') + '\n\nFinal language pass: Codex polished the letter over the full thread context.'
    return result


def normalize_result(raw, row, directory, cancel):
    """Apply local decisions once per remote download, before any upload."""
    if isinstance(raw.get('packet'), dict):
        allowed = {'schema_version', 'kind', 'sender', 'to', 'cc', 'subject', 'body',
                   'problem_ids', 'attachments', 'thread_id', 'latest_inbound_message_id',
                   'user_decision_ever'}
        raw['packet'] = {k: v for k, v in raw['packet'].items() if k in allowed}
    # A registered sender needs no alias or new-contact proposal; the
    # coordinator rejects either one, which used to fail the whole staging.
    patch = raw.get('registry_patch')
    if isinstance(patch, dict) and (patch.get('alias_of') is not None or patch.get('new_contact') is not None):
        from .registry import people
        observation = effective_inputs(row).get('mailbox_observation', {})
        sender = observation.get('email') if isinstance(observation, dict) else None
        if sender and any(sender.casefold() in p['emails'] for p in people(control.ROOT)):
            if 'alias_of' in patch: patch['alias_of'] = None
            patch['new_contact'] = None
    if row['kind'] in {'reply', 'firstcontact'}:
        raw = polish(raw, directory, env_without_review_key(), row['kind'], cancel, row)
    return raw


def native_package(directory, action, **fields):
    response = subprocess.run([str(NATIVE)], cwd=directory, env=env_without_review_key(),
                              input=canonical({'action': action, **fields}) + '\n', text=True, capture_output=True)
    require(response.returncode == 0, 'Package repair preparation failed')
    return json.loads(response.stdout)


def native_with_inputs(request, row, repo, launch, attempt):
    local = request['action'] == 'stage-local-inputs'
    fields = ('thread_inputs', 'mailbox_history', 'sibling_inventory', 'note_bindings', 'prompt_offload')
    request.update(release_repo=repo, release_inputs=[
        row['request']['inputs'], *(row['data'].get(key) for key in fields)])
    payload = canonical(request)
    # Every descriptor, including an offload stub, has this key. Skip the
    # helper when it is absent. Rust alone selects and validates the files.
    if local and '"release_tag":' not in payload:
        return
    try:
        process = subprocess.run([str(NATIVE)], input=payload + '\n', text=True,
                                 capture_output=True, **launch)
    except OSError:
        if not local:
            raise
        attempt['stage'] = 'inputs'
        raise ReleaseInputError('Cannot start outreach-local-run for Release input staging') from None
    if process.returncode == 3 or (local and process.returncode):
        attempt['stage'] = 'inputs'
        # Only exit 3 carries the native helper's bounded ReleaseFailure.
        lines = (process.stderr or '').strip().splitlines() if process.returncode == 3 else []
        raise ReleaseInputError(lines[-1].strip() if lines else 'Release input staging failed')
    if process.returncode == 0 and process.stdout:
        try:
            native_output = json.loads(process.stdout)
        except (ValueError, RecursionError):
            native_output = {}
        count = native_output.get('over_cap') if isinstance(native_output, dict) else None
        if type(count) is int and count > 0:
            print(f'Release inputs over-cap={count}', file=sys.stderr)
    return process


def launch_codex(row, directory, remote, timeout, cancel, lock, attempt, *, repair_seed=None,
                 session=None, repair=None, release_repo=None):
    attempt['stage'] = 'remote'
    check_cancelled(cancel)
    events = directory / 'codex.jsonl'
    cmd = ['codex', 'exec', '-s', 'workspace-write', '--skip-git-repo-check',
           '-c', 'approval_policy="never"', '-c', 'sandbox_workspace_write.network_access=true']
    launch = dict(cwd=directory, env=env_without_review_key(), pass_fds=(lock.fileno(),),
                  start_new_session=True)
    if remote:
        cmd.extend(['-c', 'model_reasoning_effort=' + remote['reasoning_effort']])
        request = {**remote, 'action': 'run', 'argv': cmd + ['--json', RUN_INSTRUCTION],
                   'timeout': timeout, 'repair_seed': repair_seed}
        process = native_with_inputs(request, row, release_repo, launch, attempt)
        if process.returncode == 2:
            message = (process.stderr or '').strip()
            if not message.startswith('Remote cleanup unconfirmed for '):
                message = f"Remote cleanup unconfirmed for {row['id']}-r{row['revision']}"
            raise CleanupUnconfirmed(message)
        require(process.returncode == 0, process.stderr.strip() or 'Remote executor failed')
    else:
        # Manuscript diagnostics include private, potentially long excerpts.
        # Keep them in the freshly rebuilt task prompt, outside process argv.
        if repair and '\n' in repair:
            prompt_file = directory / 'prompt.txt'
            require(not prompt_file.is_symlink(), 'Unsafe Codex prompt')
            with prompt_file.open('a', encoding='utf-8') as output:
                output.write('\n\n' + repair + '\n')
            repair = 'Read the package repair at the end of prompt.txt and correct the deliverables and result.json.'
        # Only the split-policy preamble keeps CMA's NyxID GitHub reads.
        if row['request'].get('policy_revision'):
            state = Path.home() / '.nyxid'
            if profile := os.environ.get('NYXID_PROFILE'):
                require(profile not in {'.', '..'} and '/' not in profile, 'Invalid NyxID profile')
                state = state / 'profiles' / profile
            roots = json.dumps([str(state)], ensure_ascii=False).replace('\x7f', r'\u007f')
            cmd.extend(['-c', 'sandbox_workspace_write.writable_roots=' + roots])
        request = {'action': 'stage-local-inputs', 'cancel': str(cancel) if cancel else None, 'timeout': timeout}
        deadline = time.monotonic() + timeout if timeout is not None else None
        try:
            native_with_inputs(request, row, release_repo, launch, attempt)
        finally:
            check_cancelled(cancel)
        if deadline is not None:
            timeout = deadline - time.monotonic()
            require(timeout > 0, 'Local Codex timed out')
        with events.open('a') as output, (directory / 'codex.stderr.log').open('a') as errors:
            argv = cmd + ['--json', RUN_INSTRUCTION] if repair is None else (
                cmd + ['resume', '--json', '--skip-git-repo-check', '--', session, repair])
            process = subprocess.Popen(argv, stdin=subprocess.DEVNULL,
                                       stdout=output, stderr=errors, **launch)
            try:
                code = wait_local(process, directory / 'pid', timeout, cancel)
            except subprocess.TimeoutExpired:
                raise ValueError('Local Codex timed out') from None
            require(code == 0, 'Codex failed; inspect the private run logs')


def execute(row, releases, directory, config, capacity, takeover=False, remote=None, timeout=None, cancel=None,
            attempt=None, resume_only=False):
    # Each pool job owns its stage until the future completes. Keep the
    # original exception (especially CleanupUnconfirmed) intact for callers.
    if attempt is None:
        attempt = {}
    attempt['stage'] = 'prepare'
    require(row['id'] not in {'', '.', '..'} and Path(row['id']).name == row['id'], 'Unsafe local task directory')
    if remote:
        require(re.fullmatch(r'[A-Za-z0-9_.-]{1,120}', row['id']), 'Invalid remote task identity')
        if remote.get('cancel'):
            cancel = Path(remote['cancel'])
    check_cancelled(cancel)
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / '.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('A local executor is already running this task') from None
        binding = {'task_id': row['id'], 'request_hash': row['request_hash'], 'task_revision': row['revision']}
        if takeover:
            require(failed_local(row), 'Task is not failed with suggested exit local-codex')
            require(not row['data'].get('agent_id') or control.agent_retired(row['data']),
                    'Local takeover refused while the original CMA Agent may still execute')
            binding.update(takeover=True, failed_execution=failed_execution_identity(row))
        path = directory / 'binding.json'
        result_path = directory / 'result.json'
        if remote and (directory / 'remote-reservation.json').exists():
            attempt['stage'] = 'remote'
            recovered = subprocess.run([str(NATIVE)], cwd=directory, env=env_without_review_key(),
                                       input=canonical({**remote, 'action': 'recover', 'binding': binding}) + '\n',
                                       pass_fds=(lock.fileno(),), start_new_session=True,
                                       text=True, capture_output=True)
            if recovered.returncode == 2:
                message = (recovered.stderr or '').strip()
                if not message.startswith('Remote cleanup unconfirmed for '):
                    message = f"Remote cleanup unconfirmed for {row['id']}-r{row['revision']}"
                raise CleanupUnconfirmed(message)
            require(recovered.returncode == 0, recovered.stderr.strip() or 'Remote executor failed')
            attempt['stage'] = 'prepare'
        if resume_only:
            require(result_path.is_file(), 'Remote result identity changed')
        staged = directory / 'staged.json'
        if remote and result_path.exists():
            require(path.is_file(), 'Remote result binding is missing')
        if (result_path.exists() or staged.exists()) and local_restart(row) and _configured_local(row, config):
            require(path.is_file(), 'Local restart binding is missing')
        if path.exists() and json.loads(path.read_text()) != binding:
            # The scheduler's check is advisory. Recheck the archived session
            # under the same lock as recovery, execution and staging.
            sessions = [] if resume_only else _restart_sessions(row, config)
            require(sessions, 'Run directory belongs to an obsolete task revision')
            request = {'action': 'prepare-restart', **binding, 'restart_sessions': sessions}
            prepared = subprocess.run([str(NATIVE)], cwd=directory, env=env_without_review_key(),
                                      input=canonical(request) + '\n', pass_fds=(lock.fileno(),),
                                      text=True, capture_output=True)
            require(prepared.returncode == 0 and not path.exists(),
                    'Run directory belongs to an obsolete task revision')
        if not path.exists():
            path.write_text(canonical(binding))
        if staged.exists():
            return json.loads(staged.read_text())
        def package_prompt(action, **fields):
            if row['kind'] == 'shortnote' and row['request']['inputs'].get('note_round') != 'draft':
                fields['workflow'] = control.shortnote_workflow(row['request'])
            return native_package(directory, action, **fields)

        retry = (package_prompt('package-retry')
                 if remote and row['kind'] == 'shortnote' and not resume_only
                 and (directory / 'attempts').exists() else None)
        context_keys = ('thread_inputs', 'mailbox_history')
        context = {k: row['data'][k] for k in context_keys if k in row['data']}
        context_path = directory / 'context.json'
        if context_path.exists() and (result_path.exists() or retry):
            # Resume: the draft was written against the stored context; a fresh
            # mailbox snapshot always differs in its fetch time. The coordinator's
            # save-time preflight still rejects a draft overtaken by newer mail.
            context = json.loads(context_path.read_text())
        else:
            context_path.write_text(canonical(context))
        prompt_path = directory / 'prompt.txt'

        def write_prompt(task):
            require(not prompt_path.is_symlink(), 'Unsafe Codex prompt')
            text = prompt(task, config, capacity, remote)
            if retry:
                text += '\n\n' + retry['prompt'] + '\n'
            prompt_path.write_text(text)

        if retry or not result_path.exists() or not prompt_path.exists():
            write_prompt(row)
        if row['kind'] == 'firstcontact' and not prompt_path.is_symlink():
            # Keep the original compose context for local checks only. The
            # immutable request and the signed result context stay unchanged.
            row = {**row, 'data': {**row['data'], 'prompt': prompt_path.read_text()}}
        events = directory / 'codex.jsonl'
        deadline = time.monotonic() + timeout if not remote and timeout is not None else None
        if retry or not result_path.exists():
            launch_codex(row, directory, remote, timeout, cancel, lock, attempt,
                         repair_seed=retry['seed'] if retry else None,
                         release_repo=releases.repo)
        from .publication import InvalidPackage
        repaired = False
        while True:
            attempt['stage'] = 'parse'
            check_cancelled(cancel)
            session = None
            for line in events.read_text().splitlines():
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if event.get('type') == 'thread.started':
                    session = event.get('thread_id')
            require(isinstance(session, str) and session.strip(), 'Missing Codex session id in private run log')
            raw = json.loads(result_path.read_text())
            packet = raw.get('packet')
            if isinstance(packet, dict) and set(packet) == {'artifact'}:
                # Some runs write the letter to deliverables/<file> and reference it.
                artifact = (directory / 'deliverables' / packet['artifact']).resolve()
                require(artifact.is_relative_to(directory.resolve() / 'deliverables'), 'Packet escapes deliverables/')
                raw['packet'] = json.loads(artifact.read_text())
            source = digest(raw) if remote else None
            parsed = directory / 'parsed.json'
            cached = remote and parsed.exists()
            if cached:
                require(parsed.is_file() and not parsed.is_symlink(), 'Unsafe result cache')
                raw = json.loads(parsed.read_text())
            else:
                raw = normalize_result(raw, row, directory, cancel)
            check_cancelled(cancel)
            identity = {**binding, 'session_id': session, 'context': context}
            if remote:
                binding_request = {'action': 'bind-result', 'digest': digest({**identity, 'result': raw}),
                                   'source': source}
                if not cached:
                    binding_request['parsed'] = canonical(raw)
                checked = subprocess.run([str(NATIVE)], cwd=directory, env=env_without_review_key(),
                                         input=canonical(binding_request) + '\n', text=True, capture_output=True)
                require(checked.returncode == 0, checked.stderr.strip() or 'Remote result identity changed')
            attempt['stage'] = 'preserve'
            try:
                result = preserve(raw, row, releases, directory)
            except InvalidPackage as error:
                if remote or repaired or not NATIVE.is_file():
                    raise
                message = str(error)[:1024].encode('ascii', 'replace').decode()
                repair = package_prompt('package-repair-prompt', message=message)
                # A saved draft can predate the manifest. Resume with its own
                # context in both the prompt and the native staging request.
                data = {k: v for k, v in row['data'].items() if k not in context_keys}
                data.update((k, context[k]) for k in context_keys if k in context)
                repair_row = {**row, 'data': data}
                write_prompt(repair_row)
                remaining = None if deadline is None else deadline - time.monotonic()
                require(remaining is None or remaining > 0, 'Local Codex timed out')
                repaired = True
                launch_codex(repair_row, directory, remote, remaining, cancel, lock, attempt,
                             session=session, repair=repair, release_repo=releases.repo)
                continue
            break
        attempt['stage'] = 'stage'
        envelope = control.sign_review({'schema_version': 1, **identity, 'executor': 'local-codex',
                                        'result': result}, control.review_key())
        (directory / 'local-result.json').write_text(canonical(envelope))
        receipt = control.stage(envelope, 'local-result', releases, directory)
        staged.write_text(canonical(receipt))
        return receipt


def remote_options(command):
    for flag, default in (('service', None), ('principal', None), ('root', '~/outreach-runs'),
                          ('reasoning-effort', 'high'), ('github-connection', None)):
        key = 'OUTREACH_REMOTE_' + flag.upper().replace('-', '_')
        command.add_argument('--remote-' + flag, default=os.environ.get(key, default), help='Environment ' + key)
    command.add_argument('--timeout-seconds', '--timeout', type=int,
                         default=os.getenv('OUTREACH_CODEX_TIMEOUT_SECONDS'),
                         help='Main Codex time limit (default 10800 seconds remotely, unlimited locally)')
    command.add_argument('--remote-poll-seconds', type=int, default=os.getenv('OUTREACH_REMOTE_POLL_SECONDS', '30'))
    command.add_argument('--remote-min-interval-ms', type=int, default=os.getenv('OUTREACH_REMOTE_MIN_INTERVAL_MS', '500'))
    command.add_argument('--remote-cleanup-seconds', type=int, default=os.getenv('OUTREACH_REMOTE_CLEANUP_SECONDS', '600'))


@contextmanager
def options(args):
    if args.action == 'list':
        yield {}
        return
    require(args.timeout_seconds is None or args.timeout_seconds > 0, 'Invalid Codex timeout')
    opts = {'timeout': args.timeout_seconds} if args.timeout_seconds else {}
    with tempfile.TemporaryDirectory(prefix='outreach-cancel-') as folder:
        cancel = Path(folder) / 'stop'
        previous = {}
        interrupted = False
        def stop(sig, _frame):
            nonlocal interrupted
            if interrupted:
                signal.signal(sig, previous.pop(sig, signal.SIG_DFL))
                raise KeyboardInterrupt
            interrupted = True
            cancel.touch()
        try:
            if threading.current_thread() is threading.main_thread():
                for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
                    handler = signal.getsignal(sig)
                    if handler is not signal.SIG_IGN:
                        previous[sig] = handler
                        signal.signal(sig, stop)
            if args.action == 'run' and args.remote_service is None and args.remote_principal is None:
                yield {**opts, 'cancel': cancel}
                return
            require(all(s and s.strip() and not s.startswith('-') for s in (args.remote_service, args.remote_principal)),
                    'Specify both remote service and principal')
            require(args.remote_root, 'Missing remote root')
            require(args.remote_poll_seconds > 0, 'Invalid polling interval')
            require(0 < args.remote_min_interval_ms <= 60000, 'Invalid remote minimum interval')
            require(args.remote_cleanup_seconds > 0, 'Invalid remote cleanup timeout')
            require(re.fullmatch(r'[a-z]+', args.remote_reasoning_effort), 'Invalid remote reasoning effort')
            require(NATIVE.is_file(), 'Build outreach-local-run with cargo build --manifest-path rust/Cargo.toml '
                                      '--release --locked --bin outreach-local-run')
            yield {**opts, 'remote': {'service': args.remote_service, 'principal': args.remote_principal,
                                      'root': args.remote_root, 'reasoning_effort': args.remote_reasoning_effort,
                                      'github_connection': args.remote_github_connection,
                                      'min_interval_ms': args.remote_min_interval_ms,
                                      'cleanup_seconds': args.remote_cleanup_seconds,
                                      'poll_seconds': args.remote_poll_seconds, 'cancel': str(cancel)}}
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)


@contextmanager
def snapshot(releases, probe=None):
    from .operator_snapshot import read
    with tempfile.TemporaryDirectory(prefix='outreach-local-') as folder:
        ledger = read(releases, folder, probe)
        try:
            yield ledger
        finally:
            ledger.tasks.close()  # Never save, ingest or claim from this local copy.


def _creation_times(tasks, rows):
    if not rows:
        return {}
    # Bind one array so a large backlog cannot exceed SQLite's parameter limit.
    return dict(tasks.db.execute("""
        SELECT id, MIN(at) FROM task_events
        WHERE id IN (SELECT value FROM json_each(?)) GROUP BY id
    """, (canonical([r['id'] for r in rows]),)))


def _candidates(tasks, kinds, *, failed=False, config=None):
    rows = tasks.in_states(('failed',) if failed else LOCAL_STATES, kinds=kinds)
    created = _creation_times(tasks, rows)
    if failed:
        return failed_local_selection(rows, kinds, created)
    return selection(rows, kinds, created, tasks=tasks, config=config)


def _pool_selection(tasks, kinds, config=None):
    selected = {r['id']: r for r in _candidates(tasks, kinds, config=config)}
    # Rust reconciles reservations even for tasks that have left the queue
    # or are outside this pool's kinds. Only the binding is needed for those.
    current = {task_id: {'task_revision': revision, 'request_hash': request_hash}
               for task_id, revision, request_hash in tasks.db.execute(
                   'SELECT id, revision, request_hash FROM tasks ORDER BY rowid')}
    for task_id, row in selected.items():
        if sessions := _restart_sessions(row, config):
            current[task_id]['restart_sessions'] = sessions
    return selected, current


def failure_origin(error):
    """Read code metadata only, never traceback text, source lines or locals."""
    managed = Path(__file__).parent
    tb = error.__traceback__
    origin = None
    while tb is not None:
        code = tb.tb_frame.f_code
        path = Path(code.co_filename)
        if path.is_relative_to(managed) and code is not require.__code__:
            origin = f'{path.name}:{tb.tb_lineno} {code.co_name}'
        tb = tb.tb_next
    if origin and re.fullmatch(r'[a-z0-9_]{1,40}\.py:[0-9]{1,6} [A-Za-z_][A-Za-z0-9_]{0,63}', origin):
        return origin
    return None


def pool_adapter(args, kinds, releases, opts):
    """Serve Rust's snapshot and dispatch requests using existing local operations."""
    remote = {**opts['remote'], 'pool_worker': True}
    opts = {**opts, 'remote': remote}
    cancel = Path(remote['cancel'])
    settings = {**remote, 'action': 'pool', 'workspace': str(args.workspace),
                'min_parallel': args.min_parallel, 'max_parallel': args.max_parallel,
                'min_free_percent': args.min_free_percent, 'dispatch_feedback': True}
    jobs = {}
    failed = []
    remaining = set()
    keychain_stop = False

    def failure(key, error):
        stage = 'cleanup' if isinstance(error, CleanupUnconfirmed) else key['stage']
        name = type(error).__name__
        if not re.fullmatch(r'[A-Z][a-zA-Z0-9]{0,63}', name):
            name = 'Exception'
        fields = {'stage': stage, 'exception_class': name}
        if origin := failure_origin(error):
            fields['origin'] = origin
        graph_access = origin and re.fullmatch(r'credentials\.py:[0-9]+ graph_access', origin)
        if graph_access and name == 'KeychainError':
            status = getattr(error, 'exit_status', None)
            if type(status) is int and -(2**31) <= status < 2**31:
                fields['keychain_status'] = status
        if graph_access and name == 'GateError':
            code = getattr(error, 'msal_error', None)
            if isinstance(code, str) and re.fullmatch(r'[a-z_]{1,64}', code):
                fields['msal_error'] = code
        if (cancel.exists() and not isinstance(error, CleanupUnconfirmed) and
                error.args[:1] in (('Remote run interrupted',), ('Local Codex interrupted',))):
            print(canonical({'task_id': key['id'], 'revision': key['revision'], **fields}), flush=True)
            return
        # No exception formatting, subprocess argv, response bodies or
        # tracebacks in the log. Rust projects a bounded private reason.
        if graph_access and name != 'GateError':
            message = ''
        elif isinstance(error, json.JSONDecodeError):
            message = f'Invalid JSON at line {error.lineno} column {error.colno}'
        else:
            message = getattr(error, 'github_diagnostic', None) or (error.args[0] if error.args else '')
        # The scheduler pipe is UTF-8. Even a surrogate-escaped filename
        # from an exception must not break reporting for the rest of a batch.
        message = message[:1024].encode('utf-8', 'replace').decode() if isinstance(message, str) else ''
        failed.append({**key, **fields, 'message': message})
        log = {'task_id': key['id'], 'revision': key['revision'], **fields}
        if stage == 'preserve' and name == 'InvalidPackage':
            log['message'] = 'Short-note package validation failed'
        fallback = getattr(error, 'keychain_fallback', None)
        feedback = None
        if stage == 'prepare' and graph_access and name == 'KeychainError' and fallback in (
                'timeout', 'exit', 'invalid_output'):
            log['fallback'] = fallback
            feedback = {**key, **fields, 'fallback': fallback}
        print(canonical(log), flush=True)
        return feedback

    def collect(wait=False):
        staged = 0
        for task_id, (key, job) in list(jobs.items()):
            if wait or job.done():
                del jobs[task_id]
                error = job.exception()
                if error is None:
                    staged += 1
                else:
                    if isinstance(error, CleanupUnconfirmed):
                        remaining.add(f"{task_id}-r{key['revision']}")
                    failure(key, error)
        return staged

    def serve(workers, scheduler):
        nonlocal failed, keychain_stop
        def send(message):
            print(canonical(message), file=scheduler.stdin, flush=True)
        try:
            send(settings)
            for request in scheduler.stdout:
                require(json.loads(request) == 'snapshot', 'Unexpected pool request')
                staged = collect()
                with ExitStack() as stack:
                    selected = {}
                    current = {}
                    ok = None
                    if len(jobs) < args.max_parallel and not cancel.exists():
                        try:
                            ledger = stack.enter_context(snapshot(releases))
                            config = control.load_config(control.ROOT)
                            capacity = control.oracle_capacity_snapshot(ledger.tasks)
                            selected, current = _pool_selection(ledger.tasks, kinds, config)
                            ok = True
                        except Exception:
                            ok = False
                    ordered = [{'id': key, 'revision': row['revision']} for key, row in selected.items()]
                    send({'ordered': ordered, 'current': current, 'active': list(jobs), 'staged': staged,
                          'failed': failed, 'snapshot_ok': ok})
                    del ordered, current
                    failed = []
                    step = json.loads(scheduler.stdout.readline())
                    remaining.clear()
                    remaining.update(item['run'] for item in step['status'].get('unresolved', []))
                    print(canonical(step['status']), flush=True)
                    for task_id in step['start']:
                        if cancel.exists():
                            break
                        key = {'id': task_id, 'revision': selected[task_id]['revision'], 'stage': 'prepare'}
                        try:
                            row = prepare(selected[task_id], ledger, config, fresh_process_on_invalid_record=True)
                            if cancel.exists():
                                break
                            key['stage'] = 'remote'
                            job = workers.submit(execute, row, releases, args.workspace / 'local-runs' / task_id,
                                                 config, capacity, attempt=key,
                                                 resume_only=task_id in step.get('resume', ()), **opts)
                            jobs[task_id] = (key, job)
                        except Exception as exc:
                            feedback = failure(key, exc)
                            if feedback is not None and step.get('dispatch_feedback') is True:
                                send(feedback)
                                keychain_stop = json.loads(scheduler.stdout.readline()) is True
                                if keychain_stop:
                                    cancel.touch()
                                    break
                    del selected  # Release unassigned payloads before waiting for the next poll.
                    if keychain_stop:
                        break
                    if step.get('dispatch_feedback') is True:
                        send(None)
            require(scheduler.wait() == 0, 'Native pool scheduler failed')
        finally:
            cancel.touch()

    try:
        with ThreadPoolExecutor(max_workers=args.max_parallel) as workers, \
             subprocess.Popen([str(NATIVE)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                              start_new_session=True, env=env_without_review_key()) as scheduler:
            serve(workers, scheduler)
    finally:
        # A scheduler or pipe failure can race a worker's cleanup response.
        collect(wait=True)
        try:
            # Include sweeps and workers that finished after the last snapshot.
            request = {**remote, 'action': 'record-failures', 'workspace': str(args.workspace),
                       'outstanding': True, 'failed': failed}
            process = subprocess.run([str(NATIVE)], input=canonical(request) + '\n', text=True,
                                     capture_output=True, env=env_without_review_key())
            if process.returncode == 0:
                unresolved = json.loads(process.stdout)
                remaining.clear()
                remaining.update(item['run'] for item in unresolved)
                if unresolved:
                    print(canonical({'unresolved': unresolved}), file=sys.stderr)
            elif keychain_stop:
                print('Could not record final pool failures', file=sys.stderr)
            elif not remaining:
                require(False, 'Could not record final pool failures')
        finally:
            if remaining:
                error = CleanupUnconfirmed(*(f'Remote cleanup unconfirmed for {name}' for name in sorted(remaining)))
                if not keychain_stop:
                    raise error
                print_cleanup(error)
    if keychain_stop:
        from .credentials import INVALID_KEYCHAIN_RECORD
        print(f'Pool restarting after Graph Keychain error {INVALID_KEYCHAIN_RECORD} on two tasks within ten minutes.',
              file=sys.stderr, flush=True)
        raise SystemExit(KEYCHAIN_RESTART_STATUS)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    kinds_help = ('Comma-separated task kinds. Priority goes to reply/research/firstcontact, '
                  'then mathesis/submission, then non-draft shortnote rounds, '
                  'then drafts and all other kinds. Oldest first within each tier.')
    listing = commands.add_parser('list')
    listing.add_argument('--kinds', help=kinds_help)
    listing.add_argument('--failed-local', action='store_true',
                         help="List failed tasks whose recovery suggests local-codex takeover")
    unresolved = commands.add_parser('list-unresolved', help='Inspect local remote reservations without contacting the host')
    unresolved.add_argument('--workspace', required=True, type=Path)
    remote_options(unresolved)
    run = commands.add_parser('run')
    run.add_argument('--task', required=True, action='append', help='Task or revising parent ID; repeat for a batch')
    run.add_argument('--workspace', type=Path, help='Override the person workspace containing local-runs/')
    run.add_argument('--parallel', type=int, default=1)
    run.add_argument('--takeover', action='store_true',
                     help='Take over a failed task whose recovery suggests local-codex')
    remote_options(run)
    pool = commands.add_parser('pool', help='Continuously run eligible tasks with a remote Codex pool')
    pool.add_argument('--kinds', required=True, help=kinds_help)
    pool.add_argument('--workspace', required=True, type=Path)
    pool.add_argument('--min-parallel', type=int, default=5)
    pool.add_argument('--max-parallel', type=int, default=16)
    pool.add_argument('--min-free-percent', type=int, default=35)
    remote_options(pool)
    args = parser.parse_args(argv)
    if args.action == 'list-unresolved':
        request = dict(action=args.action, workspace=str(args.workspace), service=args.remote_service or '',
                       principal=args.remote_principal or '', root=args.remote_root)
        process = subprocess.run([str(NATIVE)], input=canonical(request) + '\n', text=True,
                                 capture_output=True, env=env_without_review_key())
        require(process.returncode == 0, 'Could not list local reservations')
        for item in json.loads(process.stdout):
            print(item['run'], item['reason'], sep='\t')
        return
    kinds = set(args.kinds.split(',')) if args.action != 'run' and args.kinds else None
    require(kinds is None or kinds <= KINDS, 'Unknown task kind')
    if args.action == 'run':
        require(args.parallel > 0, '--parallel must be positive')
    if args.action == 'pool':
        require(kinds and 0 < args.min_parallel <= args.max_parallel, 'Invalid pool kinds or parallel limits')
        require(0 <= args.min_free_percent <= 100, 'Invalid free memory threshold')
    with options(args) as opts:
        if args.action == 'pool':
            return pool_adapter(args, kinds, control.Releases(), opts)
        return list_or_run(args, kinds, opts)


def list_or_run(args, kinds, opts):
    releases = control.Releases()
    config = None
    if args.action == 'run':
        config = control.load_config(control.ROOT)
    elif not args.failed_local:
        try:
            config = control.load_config(control.ROOT)
        except FileNotFoundError:
            # An offline list without routing configuration can still show unstarted work.
            config = {}
    failed = False
    cleanup_error = None
    def targets(tasks):
        selected = {}
        for task_id in args.task:
            row = target(None, task_id, args.takeover, tasks=tasks, config=config)
            selected[row['id']] = row
        return list(selected.values())
    with snapshot(releases, targets if args.action == 'run' else None) as ledger:
        if args.action == 'list':
            for row in _candidates(ledger.tasks, kinds, failed=args.failed_local, config=config):
                if args.failed_local:
                    recovery = row['data'].get('recovery') or {}
                    print(row['id'], row['kind'], recovery.get('error_class', ''),
                          recovery.get('reason', row['data'].get('reason', '')), sep='\t')
                else:
                    print(row['id'], row['kind'], row['owner'], row['state'], sep='\t')
            return
        selected = targets(ledger.tasks)
        capacity = control.oracle_capacity_snapshot(ledger.tasks)
        prepared = []
        candidates = (selected if args.takeover else
                      selection(selected, created=_creation_times(ledger.tasks, selected),
                                tasks=ledger.tasks, config=config))
        for row in candidates:
            try:
                prepared.append(prepare(row, ledger, config))
            except Exception as exc:
                failed = True
                print(canonical({'task_id': row['id'], 'error': str(exc)[:300]}))
    with ThreadPoolExecutor(max_workers=args.parallel) as pool:
        execute_args = {'takeover': args.takeover} if args.takeover else {}
        execute_args.update(opts)
        jobs = {pool.submit(execute, row, releases,
                            (args.workspace or workspace(row)) / 'local-runs' / row['id'], config, capacity,
                            **execute_args): row['id']
                for row in prepared}
        for job in as_completed(jobs):
            try:
                print(canonical({'task_id': jobs[job], **job.result()}))
            except CleanupUnconfirmed as exc:
                cleanup_error = cleanup_error or exc
            except Exception as exc:
                failed = True
                print(canonical({'task_id': jobs[job], 'error': str(exc)[:300]}))
    if cleanup_error is not None:
        exit_cleanup(cleanup_error)
    if failed:
        raise SystemExit(1)


if __name__ == '__main__':
    try:
        main()
    except CleanupUnconfirmed as exc:
        exit_cleanup(exc)
