"""SQLite and Release adapter for the native ledger journal."""
import json
import re
import sys
import time

from . import run_log
from .note_chain import call_native
from .queue import canonical, require
from .tick import measure, raise_health_timeout


def valid_pointer(pointer):
    return (isinstance(pointer, dict) and type(pointer.get('schema_version')) is int
            and pointer['schema_version'] == (2 if 'cma_journal' in pointer else 1))


def native(operation, pointer, *args, **values):
    return call_native({'schema':'outreach.cma-journal.v1', 'operation':operation,
                        'pointer':pointer, **values}, *args,
                       program='outreach-creation-recovery', label='CMA journal',
                       diagnostic=prepared_diagnostic)


def prepared_diagnostic(line):
    # Native stderr may contain other failures. Forward only the content-free
    # warning grammar; the bound and table accounting remain Rust decisions.
    if re.fullmatch(r'journal-receipt-large bytes=[0-9]+ bound=[0-9]+ largest_table=[a-z_]+', line):
        run_log.journal_diagnostic(line)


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


def track(db, reported):
    tables = {name:[r[1] for r in db.execute('SELECT * FROM pragma_table_xinfo(?)', (name,))]
              for name, in db.execute("SELECT name FROM pragma_table_list WHERE schema='main' AND type='table'")}
    plan = native('tracking', {'schema_version':1}, tables=tables)
    db.executescript(plan['sql'])
    for name in plan['incompatible']:
        if name not in reported:
            run_log.journal_diagnostic(f'journal-untracked-table {name} incompatible-columns')
            reported.add(name)


def cma_row(*values):
    try:
        return canonical(values)
    except (TypeError, ValueError):
        # A JSON string cannot collide with a row array or SQL NULL (absent side).
        return '"unserializable"'


class Journal:
    def __init__(self, ledger, release):
        db = ledger.tasks.db
        # SQLite json_array can round binary64 timestamps. Use the same
        # round-trip representation as the native adapter's JSON input.
        db.create_function('cma_row', -1, cma_row)
        db.execute('CREATE TEMP TABLE cma_changes(kind, prior, value)')
        self.reported = set()
        track(db, self.reported)
        self.schema = ledger.version()[2]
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

    def mark(self, ledger, pointer, expected=None):
        db = ledger.tasks.db
        version = ledger.version()
        if expected is not None:
            require(version == expected, 'Ledger changed during publication')
        if self.schema != version[2]:
            # Queue tables can be created lazily. Start tracking new tables
            # only after the schema change has reached a full snapshot.
            track(db, self.reported)
            require(ledger.version() == version, 'Ledger changed during publication')
            self.schema = version[2]
        db.execute('DELETE FROM temp.cma_changes')
        if self.pointer and pointer['schema_version'] == 1:
            self.absorbed.extend(self.pointer.get('cma_journal', []))
        # Only the TEMP delete is covered after the check. Leave any later
        # external commit visible to the next data_version comparison.
        self.version = (db.total_changes, *version[1:])
        self.pointer = pointer
        return self.version

    def prepare(self, ledger, end, cma):
        changes = [{'table':kind, 'old':json.loads(old) if old else None,
                    'new':json.loads(new) if new else None}
                   for kind,old,new in ledger.tasks.db.execute(
                       'SELECT kind,prior,value FROM temp.cma_changes ORDER BY rowid')]
        return native('prepare' if cma else 'prepare-generic', self.pointer,
                      start=self.version, end=end, delta={'rows':changes}, **(cma or {}))

    def publish(self, ledger, end, cma):
        """Return None after durable publication, otherwise the full-save reason."""
        try:
            receipt = self.prepare(ledger, end, cma)
        except Exception as exc:
            raise_health_timeout(exc)
            if cma:  # Native intent validation errors must stop the effect.
                raise
            return 'publication-failure prepare'
        if isinstance(receipt, str):
            return receipt
        stage = 'upload'
        try:
            with measure(ledger, 'snapshot-journal'):
                observed = ledger.releases.cma_checkpoint(receipt)
                self.created += 1
                stage = 'verify'
                pointer = native('commit', self.pointer, receipt=receipt, **observed)
                stage = 'pointer'
                ledger.releases.pointer(pointer, ledger.folder)
                stage = 'receipt'
                require(ledger.version() == end, 'Ledger changed during publication')
                ledger.receipt_input(observed['asset'])
                self.mark(ledger, pointer)
            return None
        except Exception as exc:
            raise_health_timeout(exc)
            # A lost acknowledgement may have published this very chain.
            # Replace it with the same local state before allowing the call.
            return 'publication-failure ' + stage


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
