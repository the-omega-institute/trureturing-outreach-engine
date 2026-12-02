-- managed/tasks.py:332-347. Fence metadata deliberately lives outside this DB.
CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, request TEXT NOT NULL,
  request_hash TEXT NOT NULL, owner TEXT NOT NULL, kind TEXT NOT NULL,
  state TEXT NOT NULL, revision INTEGER NOT NULL, data TEXT NOT NULL,
  updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS task_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL, state TEXT NOT NULL, revision INTEGER NOT NULL,
  at REAL NOT NULL, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS control_events(id TEXT PRIMARY KEY, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS input_asset_receipts(identity TEXT PRIMARY KEY, generation INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS pipeline_sources(result_id TEXT PRIMARY KEY,
  identity TEXT NOT NULL, payload TEXT NOT NULL, baseline INTEGER NOT NULL, task_id TEXT);
CREATE TABLE IF NOT EXISTS pipeline_state(key TEXT PRIMARY KEY, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS task_migrations(name TEXT PRIMARY KEY, phase TEXT NOT NULL);
