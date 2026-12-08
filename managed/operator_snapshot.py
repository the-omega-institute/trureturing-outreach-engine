"""Mechanical Release/SQLite adapter for the Rust operator read planner.

An optional probe observes only the target's admission in the downloaded copy,
using the operation's existing gates. It raises ValueError/KeyError for missing
target state and has no external effects. Neither this copy nor a successful
probe authorizes coordinator ingest.
"""
from .note_chain import call_native


def plan(operation, **observations):
    return call_native({'schema': 'outreach.operator-snapshot.v1',
                        'operation': operation, **observations},
                       program='outreach-creation-recovery')


def read(releases, folder, probe=None):
    from .control import Ledger
    ledger = Ledger(releases, folder, operator_read=True)
    try:
        accepted = True
        if probe is not None and ledger.operator_committed:
            try:
                probe(ledger.tasks)
            except (ValueError, KeyError):
                accepted = False
        if not plan('probe', committed=ledger.operator_committed, accepted=accepted):
            return ledger
    except BaseException:
        ledger.tasks.close()
        raise
    ledger.tasks.close()
    # Closing the last SQLite connection checkpoints/removes its WAL. Each
    # acquisition has an isolated temporary folder; never replace a live DB.
    (ledger.folder / 'state.sqlite3').unlink()
    return Ledger(releases, folder)
