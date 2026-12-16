"""SQLite and Release adapter for the native ledger journal."""
import sys
import time

from . import run_log
from .note_chain import call_native
from .queue import require
from .tick import measure


def valid_pointer(pointer):
    return (isinstance(pointer, dict) and type(pointer.get('schema_version')) is int
            and pointer['schema_version'] == (2 if 'cma_journal' in pointer else 1))


def native(operation, pointer, *args, **values):
    return call_native({'schema':'outreach.cma-journal.v1', 'operation':operation,
                        'pointer':pointer, **values}, *args,
                       program='outreach-creation-recovery', label='CMA journal')


def restore(ledger, pointer):
    start = time.monotonic()
    assets = []
    try:
        assets = native('inventory', pointer)
        ledger.releases.download_chain(pointer, ledger.folder)
        require(native('restore', pointer, str(ledger.folder)) is True, 'CMA replay failed')
    finally:
        seconds = time.monotonic() - start
        print(f'tick-phase journal-restore {seconds:.3f}s units={len(assets)}', file=sys.stderr, flush=True)
        run_log.phase_timing('journal-restore', seconds, len(assets))
        for asset in assets:
            (ledger.folder / asset['name']).unlink(missing_ok=True)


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
    def __init__(self, ledger, release):
        ledger.tasks.db.executescript(TRACK)
        self.pointer = None
        self.absorbed = []
        self.created = 0
        self.initial = sum(a['name'].startswith('cma-journal-') for a in (release or {}).get('assets', []))
        self.deleted_start = getattr(ledger.releases, 'journal_deleted', 0)

    def finish(self, ledger):
        releases = ledger.releases
        remaining = None
        if self.absorbed:
            try:
                remaining = releases.prune_absorbed(self.absorbed)
            except Exception as exc:
                print('connector-error journal-prune '+type(exc).__name__, file=sys.stderr)
        deleted = getattr(releases, 'journal_deleted', 0) - self.deleted_start
        if remaining is None:
            remaining = max(0, self.initial + self.created - deleted)
        run_log.journal_assets(self.created, deleted, remaining)

    def mark(self, ledger, pointer):
        db = ledger.tasks.db
        if self.pointer and pointer['schema_version'] == 1:
            self.absorbed.extend(self.pointer.get('cma_journal', []))
        self.version = ledger.version()
        self.offset = db.execute('SELECT coalesce(max(rowid),0) FROM cma_changes').fetchone()[0]
        self.pointer = pointer

    def delta(self, ledger):
        db = ledger.tasks.db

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

    def prepare(self, ledger, end, cma):
        counts = dict(ledger.tasks.db.execute(
            'SELECT kind,count(*) FROM cma_changes WHERE rowid>? GROUP BY kind', (self.offset,)))
        return native('prepare' if cma else 'prepare-generic', self.pointer,
                      start=self.version, end=end, counts=counts, delta=self.delta(ledger),
                      **(cma or {}))

    def publish(self, ledger, end, cma):
        try:
            receipt = self.prepare(ledger, end, cma)
        except Exception:
            if cma:  # Native intent validation errors must stop the effect.
                raise
            return False
        if receipt is None:
            return False
        try:
            with measure(ledger, 'snapshot-journal'):
                observed = ledger.releases.cma_checkpoint(receipt)
                self.created += 1
                pointer = native('commit', self.pointer, receipt=receipt, **observed)
                ledger.releases.pointer(pointer, ledger.folder)
                ledger.receipt_input(observed['asset'])
                self.mark(ledger, pointer)
            return True
        except Exception:
            # A lost acknowledgement may have published this very chain.
            # Replace it with the same local state before allowing the call.
            return False


def checkpoint(ledger, action, key, row=None, **fields):
    journal = getattr(ledger, '_cma_journal', None)
    if not isinstance(journal, Journal):
        return ledger.save(force=True)
    current = None
    if row is not None:
        actual = ledger.tasks.get(row['id'])
        current = {k:actual[k] for k in ('id','revision','request_hash')}
        require(current['revision'] == row['revision']
                and current['request_hash'] == row['request_hash'], 'CMA intent changed')
        fields.update(task_id=row['id'], revision=row['revision'], request_hash=row['request_hash'])
    return ledger.save(force=True, cma=dict(intent=dict(action=action, key=key, **fields),
                                             current=current))
