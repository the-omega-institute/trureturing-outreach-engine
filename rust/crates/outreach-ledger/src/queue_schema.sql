-- managed/queue.py:178-202; initialized only when a supplied model includes items.
CREATE TABLE IF NOT EXISTS items (
 id TEXT PRIMARY KEY, state TEXT NOT NULL, version INTEGER NOT NULL,
 kind TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS versions (
 item TEXT NOT NULL REFERENCES items(id), version INTEGER NOT NULL,
 hash TEXT NOT NULL, workflow TEXT NOT NULL, packet TEXT NOT NULL,
 PRIMARY KEY(item,version));
CREATE TABLE IF NOT EXISTS research (
 item TEXT NOT NULL, version INTEGER NOT NULL, report TEXT NOT NULL,
 PRIMARY KEY(item,version), FOREIGN KEY(item,version) REFERENCES versions(item,version));
CREATE TABLE IF NOT EXISTS reviews (
 item TEXT NOT NULL, version INTEGER NOT NULL, envelope TEXT NOT NULL,
 PRIMARY KEY(item,version), FOREIGN KEY(item,version) REFERENCES versions(item,version));
CREATE TABLE IF NOT EXISTS policies (kind TEXT PRIMARY KEY, revision INTEGER NOT NULL, snapshot TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS attempts (
 item TEXT PRIMARY KEY REFERENCES items(id), key TEXT UNIQUE NOT NULL,
 transport TEXT NOT NULL, status TEXT NOT NULL, calls INTEGER NOT NULL,
 policy_revision INTEGER NOT NULL, authority TEXT NOT NULL,
 locator TEXT NOT NULL DEFAULT '', readback TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS reservations (
 token TEXT PRIMARY KEY, item TEXT NOT NULL REFERENCES items(id));
CREATE TABLE IF NOT EXISTS events (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL, item TEXT NOT NULL,
 action TEXT NOT NULL, data TEXT NOT NULL);
