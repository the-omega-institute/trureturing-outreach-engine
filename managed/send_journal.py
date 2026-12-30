"""Release/SQLite adapter for the Rust mail journal reducer.

The serialized coordinator is the only writer. Native validation failures never
fall back to an in-memory acknowledgement.
"""
import json
import subprocess
import tempfile
import time
from .note_chain import call_native
from .queue import canonical, require

RECEIPT_IO_SECONDS = 5  # Mirrored by Rust; includes upload and independent GET.


def journal_receipt_io_seconds(receipt_bytes):
    mib = 1024 * 1024
    return RECEIPT_IO_SECONDS + (receipt_bytes + mib - 1) // mib


def native(operation, *, _timeout=30, **values):
    return call_native({'schema': 'outreach.send-journal.v1', 'operation': operation, **values},
                       program='outreach-creation-recovery', timeout=_timeout)


def checkpoint(ledger, queue, item, phase):
    require(getattr(ledger, '_send_journal_base', False), 'Journal base was not admitted')
    deadline = time.monotonic() + RECEIPT_IO_SECONDS
    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:raise TimeoutError('Journal I/O deadline')
        return left
    prepared = native('prepare', _timeout=remaining(), task=ledger.tasks.get(item), item=_item(queue, item),
                      attempt=dict(queue.db.execute('SELECT * FROM attempts WHERE item=?', (item,)).fetchone()),
                      phase=phase, at=queue.clock(), reservations=[r[0] for r in queue.db.execute(
                          'SELECT token FROM reservations WHERE item=? ORDER BY token', (item,))])
    observed = ledger.releases.send_checkpoint(prepared['receipt'], timeout=remaining())
    require(native('verify', **prepared, readback=observed['readback']) is True, 'Journal not verified')
    ledger.receipt_input(observed['asset'])


def entries(ledger):
    return [(r[0], json.loads(r[1])) for r in ledger.tasks.db.execute(
        "SELECT key,payload FROM pipeline_state WHERE key LIKE 'send-journal-quarantine:%' "
        "OR key LIKE 'send-journal-resolved:%'")]


def replay(ledger):
    if not callable(getattr(ledger.releases, 'send_journal_assets', None)):return True
    from .control import input_identity, workflow
    from .queue import Queue
    known = ledger.ingestion_receipts()
    records = entries(ledger)
    retired = {input_identity(e['asset']) for _, e in records if e.get('resolution') == 'retired'}
    # Quarantines are retried, including original handles missing from inventory.
    try:assets = {input_identity(a): a for a in ledger.releases.send_journal_assets()}
    except Exception:return False
    for key, entry in records:
        if key.startswith('send-journal-quarantine:'):
            assets.setdefault(input_identity(entry['asset']), entry['asset'])
    active = {input_identity(e['asset']) for k,e in records if k.startswith('send-journal-quarantine:')}
    pending = [a for identity, a in assets.items() if (identity not in known or identity in active) and identity not in retired]
    if not pending:return True
    queue = Queue(ledger.tasks.path, {k: workflow(k) for k in ('firstcontact', 'reply')},
                  connection=ledger.tasks.db)
    try:
        receipts = []
        with tempfile.TemporaryDirectory(dir=ledger.folder) as temp:
            for asset in pending:
                # Provider and local file I/O errors are availability failures.
                # No absence decision or mailbox effect can follow this tick.
                try:
                    path = ledger.releases.download(asset['name'], temp)
                    raw = path.read_bytes(); path.unlink()
                except Exception:return False
                receipt = None
                try:
                    raw = raw.decode('utf-8'); receipt = json.loads(raw)
                    require(native('verify', name=asset['name'], receipt=receipt, readback=raw) is True,
                            'Journal restore mismatch')
                    receipts.append((asset, receipt))
                except (ValueError, subprocess.CalledProcessError):
                    quarantine(ledger, asset, receipt)
                except (OSError, subprocess.TimeoutExpired):return False
        receipts.sort(key=lambda pair: (pair[1]['at'], pair[1]['phase'] == 'send-call'))
        for asset, receipt in receipts:
            try:
                item = receipt['task_id']
                with queue._tx():
                    present = queue.db.execute('SELECT 1 FROM items WHERE id=?', (item,)).fetchone()
                    attempt = queue.db.execute('SELECT * FROM attempts WHERE item=?', (item,)).fetchone()
                    plan = native('replay', name=asset['name'], receipt=receipt, task=ledger.tasks.get(item),
                                  item=_item(queue, item) if present else None,
                                  attempt=dict(attempt) if attempt else None, events=queue.events(item))
                    _apply(queue, plan)
            except (ValueError, subprocess.CalledProcessError):
                quarantine(ledger, asset, receipt, validated=True)
            else:
                # Commit transitions before recording coverage.
                with ledger.tasks.tx():
                    _settle(ledger, asset, 'Receipt loaded and replayed', at=receipt['at'], replayed_task=item)
                    ledger.receipt_input(asset)
        return True
    finally:queue.close()


def _settle(ledger, asset, reason, *, at, task_id=None, replayed_task=None):
    from .control import input_identity
    records = entries(ledger)
    for key, entry in records:
        if not key.startswith('send-journal-quarantine:') or input_identity(entry['asset']) != input_identity(asset):continue
        item = task_id if task_id is not None else (replayed_task or entry.get('task_id'))
        row = ledger.tasks.db.execute('SELECT id FROM tasks WHERE id=?', (item,)).fetchone()
        task = ledger.tasks.get(item) if row else None
        remaining = any(k != key and k.startswith('send-journal-quarantine:') and e.get('task_id') == item
                        for k, e in records)
        plan = native('checked-settle' if task_id is not None else 'settle', entry=entry, task=task, task_id=item, retired=task_id is not None,
                      remaining=remaining, reason=reason, at=at)
        if task_id is not None:
            require('plan' in plan, plan.get('error','Journal resolution refused'))
            plan=plan['plan']
        ledger.tasks.db.execute('DELETE FROM pipeline_state WHERE key=?', (key,))
        ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
            (key.replace('send-journal-quarantine:', 'send-journal-resolved:'), canonical(plan['payload'])))
        if task:
            ledger.tasks.db.execute('UPDATE tasks SET state=?,data=? WHERE id=?',
                                   (plan['state'], canonical(plan['data']), item))


def resolve(ledger, value, secret):
    """Apply an immutable signed retirement in the serialized coordinator only."""
    from .queue import digest
    authorization=native('authorize-resolution', value=value, secret=secret)
    require(authorization['valid'], authorization.get('error','Journal resolution refused'))
    if value.get('schema_version') == 2:
        from .scenario_contract import dump
        event=digest(value)
        with ledger.tasks.tx():
            if ledger.tasks.db.execute('SELECT 1 FROM control_events WHERE id=?',(event,)).fetchone():return
            entry=dict(entries(ledger)).get(value.get('key'))
            require(entry is not None,'Journal quarantine changed')
            result=native('operator-resolution',value=value,secret=secret,entry=entry,tables=dump(ledger.tasks),at=ledger.tasks.clock())
            require('plan' in result,result.get('error','Journal resolution refused'))
            plan=result['plan']
            ledger.tasks.db.execute('DELETE FROM pipeline_state WHERE key=?',(value['key'],))
            ledger.tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',
                (value['key'].replace('send-journal-quarantine:','send-journal-resolved:'),canonical(plan['payload'])))
            for row in plan['tasks']:
                ledger.tasks.db.execute('UPDATE tasks SET state=?,data=? WHERE id=?',(row['state'],canonical(row['data']),row['id']))
            ledger.tasks.db.execute('INSERT INTO control_events VALUES(?,?)',(event,canonical(value)))
        return
    event = digest(value)
    with ledger.tasks.tx():
        if ledger.tasks.db.execute('SELECT 1 FROM control_events WHERE id=?', (event,)).fetchone():return
        entry = dict(entries(ledger)).get(value['key'])
        require(value['key'].startswith('send-journal-quarantine:') and entry is not None
                and digest(entry) == value['entry_hash'], 'Journal quarantine changed')
        _settle(ledger, entry['asset'], value['reason'], at=ledger.tasks.clock(), task_id=value['task_id'])
        ledger.tasks.db.execute('INSERT INTO control_events VALUES(?,?)', (event, canonical(value)))


def quarantine(ledger, asset, receipt, *, validated=False):
    task_id = receipt.get('task_id') if validated and isinstance(receipt, dict) else None
    if not isinstance(task_id, str):task_id = None
    row = ledger.tasks.db.execute('SELECT id FROM tasks WHERE id=?', (task_id,)).fetchone()
    task = ledger.tasks.get(task_id) if row else None
    plan = native('quarantine', observed={'name':asset['name'], 'asset':asset, 'receipt':receipt,
                                        'validated':validated}, task=task)
    with ledger.tasks.tx():
        ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                               (plan['key'], canonical(plan['payload'])))
        if task:
            ledger.tasks.db.execute("UPDATE tasks SET state='held',data=? WHERE id=?",
                                   (canonical(plan['data']), task_id))


def _item(queue, item):
    return {k:v for k,v in queue.get(item).items() if k != 'packet'}


def _apply(queue, plan):
    r = plan['receipt']; item = r['task_id']; version = r['packet_version']
    if plan['create']:
        queue.db.execute("INSERT INTO items(id,state,version,kind) VALUES(?,'sending',?,?)",
                         (item, version, plan['packet']['kind']))
        queue.db.execute('INSERT INTO versions VALUES(?,?,?,?,?)',
                         (item, version, r['packet_hash'], r['workflow_hash'], canonical(plan['packet'])))
        queue.db.execute('INSERT INTO reviews VALUES(?,?,?)', (item, version, canonical(plan['review'])))
    if plan['attempt']:
        queue.db.execute("INSERT INTO attempts(item,key,transport,status,calls,policy_revision,authority) "
                         "VALUES(?,?,'microsoft-graph','sending',?,0,'{}')", (item, r['attempt_key'], r['calls']))
    if plan['advance']:
        queue.db.execute("UPDATE attempts SET calls=?,status='sending' WHERE item=?", (r['calls'], item))
        queue.db.execute("UPDATE items SET state='sending' WHERE id=?", (item,))
    for token in r['reservations']:
        old = queue.db.execute('SELECT item FROM reservations WHERE token=?', (token,)).fetchone()
        require(old is None or old[0] == item, 'Journal reservation conflict')
        queue.db.execute('INSERT OR IGNORE INTO reservations VALUES(?,?)', (token, item))
    if plan['intent']:
        queue.db.execute('INSERT INTO events(at,item,action,data) VALUES(?,?,?,?)',
                         (r['at'], item, 'send-intent', canonical({'key':r['attempt_key'],
                          'tracks_send_call':True, 'journal':True})))
    if plan['event'] and r['phase']=='send-call':
        queue.db.execute('INSERT INTO events(at,item,action,data) VALUES(?,?,?,?)',
                         (r['at'], item, 'send-call', canonical({'key': r['attempt_key'],
                          'tracks_send_call': True, 'journal': True})))
    if plan['uncertain']:
        queue.db.execute("UPDATE items SET state='send-unknown',reason='Durable send-call journal' WHERE id=?", (item,))
        queue.db.execute("UPDATE attempts SET status='unknown',locator='Durable send-call journal' WHERE item=?", (item,))


def force(ledger):
    used = getattr(ledger, '_delivery_forced_saves', 0)
    reserve = int(not getattr(ledger, '_send_journal_base', False)
                  and not getattr(ledger, '_send_journal_saving_base', False))
    require(native('capacity', used=used, needed=1, reserve=reserve) is True,
            'Delivery checkpoint budget exhausted; defer safely')
    ledger._delivery_forced_saves = used + 1


def admit(ledger, *, base=False):
    receipts = getattr(ledger, '_send_journal_receipts', 0)
    if base and not native('receipt-capacity', used=receipts):return False
    if base and getattr(ledger, '_send_journal_base', False):
        ledger._send_journal_receipts = receipts + 2
        return True
    used = getattr(ledger, '_delivery_forced_saves', 0)
    reserve = int(not base and not getattr(ledger, '_send_journal_base', False))
    if not native('capacity', used=used, needed=1, reserve=reserve):return False
    if base:
        ledger.releases.require_private()
        ledger._send_journal_saving_base = True
        try:ledger.save(force=True)
        finally:ledger._send_journal_saving_base = False
        ledger._send_journal_base = True
        ledger._send_journal_receipts = receipts + 2
    return True
