"""Synthetic SQLite receipt replay for language-neutral recovery scenarios."""
from pathlib import Path
from types import SimpleNamespace

from managed import send_journal
from managed.queue import canonical


def replay(case, ledger):
    observations = case['journal_receipts']
    class Releases:
        def send_journal_assets(self):
            return [{'name':entry['name']} for entry in observations]

        def download(self, name, folder):
            entry = next(entry for entry in observations if entry['name'] == name)
            path = Path(folder) / name
            path.write_text(entry.get('raw', canonical(entry['receipt'])))
            return path

    # Coverage is verified separately against real Release IDs in the managed
    # journal tests. These cases exercise independent SQLite/model transitions.
    local = SimpleNamespace(tasks=ledger.tasks, folder=ledger.folder, releases=Releases(),
                            ingestion_receipts=lambda: {}, receipt_input=lambda asset: None)
    send_journal.replay(local)
