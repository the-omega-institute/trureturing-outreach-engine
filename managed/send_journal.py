"""Release/SQLite adapter for the Rust mail journal reducer.

The serialized coordinator is the only writer. Native validation failures never
fall back to an in-memory acknowledgement.
"""
import json
import tempfile
from .note_chain import call_native
from .queue import canonical, require


def native(operation, **values):
    return call_native({'schema': 'outreach.send-journal.v1', 'operation': operation, **values},
                       program='outreach-creation-recovery')


def checkpoint(ledger, queue, item, phase):
    if not getattr(ledger, '_send_journal_base', False):
        ledger.releases.require_private()
        ledger.save(force=True)
        ledger._send_journal_base = True
    prepared = native('prepare', task=ledger.tasks.get(item), item=_item(queue, item),
                      attempt=dict(queue.db.execute('SELECT * FROM attempts WHERE item=?', (item,)).fetchone()),
                      phase=phase, at=queue.clock(), reservations=[r[0] for r in queue.db.execute(
                          'SELECT token FROM reservations WHERE item=? ORDER BY token', (item,))])
    observed = ledger.releases.send_checkpoint(prepared['receipt'])
    require(native('verify', **prepared, readback=observed['readback']) is True, 'Journal not verified')
    ledger.receipt_input(observed['asset'])


def replay(ledger):
    if not callable(getattr(ledger.releases, 'send_journal_assets', None)):return
    from .control import input_identity, workflow
    from .queue import Queue
    known = ledger.ingestion_receipts()
    pending = [a for a in ledger.releases.send_journal_assets() if input_identity(a) not in known]
    if not pending:return
    queue = Queue(ledger.tasks.path, {k: workflow(k) for k in ('firstcontact', 'reply')})
    try:
        receipts = []
        with tempfile.TemporaryDirectory(dir=ledger.folder) as temp:
            for asset in pending:
                path = ledger.releases.download(asset['name'], temp)
                raw = path.read_text(); path.unlink(); receipt = json.loads(raw)
                require(native('verify', name=asset['name'], receipt=receipt, readback=raw) is True,
                        'Journal restore mismatch')
                receipts.append((asset, receipt))
        receipts.sort(key=lambda pair: (pair[1]['at'], pair[1]['phase'] == 'send-call'))
        with queue._tx():
            for asset, receipt in receipts:
                item = receipt['task_id']
                present = queue.db.execute('SELECT 1 FROM items WHERE id=?', (item,)).fetchone()
                attempt = queue.db.execute('SELECT * FROM attempts WHERE item=?', (item,)).fetchone()
                plan = native('replay', name=asset['name'], receipt=receipt, task=ledger.tasks.get(item),
                              item=_item(queue, item) if present else None,
                              attempt=dict(attempt) if attempt else None, events=queue.events(item))
                _apply(queue, plan)
        # Separate SQLite connections: commit transitions before coverage. A
        # crash between them replays the same idempotent transition.
        for asset, _ in receipts:ledger.receipt_input(asset)
    finally:queue.close()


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
    require(native('force', used=used) is True, 'Delivery checkpoint budget exhausted; defer safely')
    ledger._delivery_forced_saves = used + 1
