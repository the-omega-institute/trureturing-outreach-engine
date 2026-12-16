"""SQLite and Release adapter for the native CMA journal."""
from .note_chain import call_native
from .queue import require


def valid_pointer(pointer):
    return (isinstance(pointer, dict) and type(pointer.get('schema_version')) is int
            and pointer['schema_version'] == (2 if 'cma_journal' in pointer else 1))


def native(operation, pointer, *args, **values):
    return call_native({'schema':'outreach.cma-journal.v1', 'operation':operation,
                        'pointer':pointer, **values}, *args,
                       program='outreach-creation-recovery', label='CMA journal')


def restore(ledger, pointer):
    assets = native('inventory', pointer)
    for asset in assets:
        ledger.releases.download(asset['name'], ledger.folder)
    require(native('restore', pointer, str(ledger.folder)) is True, 'CMA replay failed')
    for asset in assets:
        (ledger.folder / asset['name']).unlink()


# Capture only primary keys. Keep the first precondition and read the final
# opaque SQLite text once, even for tasks updated many times during collection.
TRACK = """
CREATE TEMP TABLE cma_changes(kind, id, revision, hash);
CREATE TEMP TRIGGER cma_task AFTER UPDATE ON main.tasks
WHEN OLD.id=NEW.id AND OLD.rowid=NEW.rowid BEGIN
  INSERT INTO cma_changes VALUES('task',OLD.id,OLD.revision,OLD.request_hash); END;
CREATE TEMP TRIGGER cma_event AFTER INSERT ON main.task_events BEGIN
  INSERT INTO cma_changes VALUES('event',NEW.seq,NULL,NULL); END;
CREATE TEMP TRIGGER cma_insert AFTER INSERT ON main.pipeline_state BEGIN
  INSERT INTO cma_changes VALUES('state',NEW.key,NULL,NULL); END;
CREATE TEMP TRIGGER cma_update AFTER UPDATE ON main.pipeline_state WHEN OLD.key=NEW.key BEGIN
  INSERT INTO cma_changes VALUES('state',NEW.key,NULL,NULL); END;
CREATE TEMP TRIGGER cma_delete AFTER DELETE ON main.pipeline_state BEGIN
  INSERT INTO cma_changes VALUES('state',OLD.key,NULL,NULL); END;
"""


class Journal:
    def __init__(self, ledger):
        ledger.tasks.db.executescript(TRACK)
        self.pointer = None

    def mark(self, ledger, pointer):
        db = ledger.tasks.db
        self.version = self.observe(ledger)
        self.offset = db.execute('SELECT coalesce(max(rowid),0) FROM cma_changes').fetchone()[0]
        self.pointer = pointer

    @staticmethod
    def observe(ledger):
        return (*ledger.version(), ledger.tasks.db.execute('PRAGMA main.schema_version').fetchone()[0])

    def delta(self, ledger):
        db = ledger.tasks.db
        require(not db.in_transaction, 'Uncommitted CMA checkpoint')

        def rows(query):
            return [dict(row) for row in db.execute(query, (self.offset,))]
        return {
            'tasks': rows("""SELECT t.*,c.revision AS old_revision,c.hash AS old_hash
                FROM cma_changes c JOIN tasks t ON t.id=c.id WHERE c.rowid IN
                (SELECT min(rowid) FROM cma_changes WHERE rowid>? AND kind='task' GROUP BY id)
                ORDER BY c.rowid"""),
            'events': rows("""SELECT e.* FROM cma_changes c JOIN task_events e ON e.seq=c.id
                WHERE c.rowid>? AND c.kind='event' ORDER BY e.seq"""),
            'state': rows("""SELECT DISTINCT c.id AS key,p.payload FROM cma_changes c
                LEFT JOIN pipeline_state p ON p.key=c.id WHERE c.rowid>? AND c.kind='state'
                ORDER BY c.id"""),
        }

    def checkpoint(self, ledger, intent):
        current = None
        if 'task_id' in intent:
            row = ledger.tasks.get(intent['task_id'])
            current = {k:row[k] for k in ('id','revision','request_hash')}
            require(current['revision'] == intent['revision']
                    and current['request_hash'] == intent['request_hash'], 'CMA intent changed')
        if self.pointer is None:
            return ledger.save(force=True)
        end = self.observe(ledger)
        if end == self.version:
            return False
        delta = self.delta(ledger)
        counts = dict(ledger.tasks.db.execute(
            'SELECT kind,count(*) FROM cma_changes WHERE rowid>? GROUP BY kind', (self.offset,)))
        receipt = native('prepare', self.pointer, start=self.version, end=end,
                         counts=counts, delta=delta, intent=intent, current=current)
        if receipt is None:
            return ledger.save(force=True)
        try:
            observed = ledger.releases.cma_checkpoint(receipt)
            pointer = native('commit', self.pointer, receipt=receipt, **observed)
            ledger.releases.pointer(pointer, ledger.folder)
            ledger.receipt_input(observed['asset'])
            self.mark(ledger, pointer)
        except Exception:
            # A lost acknowledgement may have published this very chain.
            # Replace it with the same local state before allowing the call.
            return ledger.save(force=True)


def checkpoint(ledger, action, key, row=None, **fields):
    journal = getattr(ledger, '_cma_journal', None)
    if not isinstance(journal, Journal):
        return ledger.save(force=True)
    if row is not None:
        fields.update(task_id=row['id'], revision=row['revision'], request_hash=row['request_hash'])
    return journal.checkpoint(ledger, dict(action=action, key=key, **fields))
