//! SQLite persistence only. Core supplies validated task transitions; this module
//! owns transactions, schema, byte encoding, backups and the generation fence.
use crate::{Error, Result, read_tables};
use outreach_canon::{Value, canonical, digest, sha256};
use rusqlite::{
    Connection, OptionalExtension, backup::Backup, params_from_iter, types::Value as Sql,
};
use std::{
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    time::Duration,
};

pub struct Writer {
    db: Connection,
    path: PathBuf,
    // Keep a stable sidecar inode: file locking the database itself conflicts
    // with SQLite byte-range locks on macOS. The sidecar is never unlinked.
    _lock: File,
}
impl Writer {
    /// The coordinator must also hold its existing Actions concurrency group.
    /// Python does not participate in this OS lock; mixed live writers are forbidden.
    pub fn open(path: &Path, summarize: fn(&Value) -> Value) -> Result<Self> {
        if !path.exists() {
            OpenOptions::new().write(true).create_new(true).open(path)?;
        }
        let absolute = path.canonicalize()?;
        #[cfg(unix)]
        let lock_path = {
            use std::os::unix::fs::MetadataExt;
            let metadata = fs::metadata(&absolute)?;
            // A private lock namespace supplied by the database's parent. A
            // hard-link alias in another directory is refused below.
            ensure(metadata.nlink() == 1, "Ledger has hard-link aliases")?;
            let mut name = absolute.as_os_str().to_os_string();
            name.push(".writer-lock");
            PathBuf::from(name)
        };
        #[cfg(not(unix))]
        let lock_path = {
            let mut name = absolute.as_os_str().to_os_string();
            name.push(".writer-lock");
            PathBuf::from(name)
        };
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        lock.try_lock()
            .map_err(|_| Error::Snapshot("Ledger writer already active".into()))?;
        let db = Connection::open(&absolute)?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;")?;
        db.execute_batch(include_str!("schema.sql"))?;
        let mut writer = Self {
            db,
            path: absolute,
            _lock: lock,
        };
        writer.compact_events(summarize)?;
        Ok(writer)
    }
    fn compact_events(&mut self, summarize: fn(&Value) -> Value) -> Result<()> {
        let phase: Option<String> = self
            .db
            .query_row(
                "SELECT phase FROM task_migrations WHERE name='compact-task-events-v1'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if phase.as_deref() == Some("done") {
            return Ok(());
        }
        if phase.is_none() {
            let tx = self
                .db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let rows = {
                let mut stmt = tx.prepare("SELECT seq,data FROM task_events ORDER BY seq")?;
                stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
                    .collect::<std::result::Result<Vec<_>, _>>()?
            };
            for (seq, raw) in rows {
                let compact = canonical(&summarize(&outreach_canon::parse(&raw)?))?;
                if compact != raw {
                    tx.execute("UPDATE task_events SET data=? WHERE seq=?", (&compact, seq))?;
                }
            }
            tx.execute(
                "INSERT INTO task_migrations VALUES('compact-task-events-v1','vacuum')",
                [],
            )?;
            tx.commit()?;
        }
        self.db.execute_batch(
            "VACUUM; UPDATE task_migrations SET phase='done' WHERE name='compact-task-events-v1';",
        )?;
        Ok(())
    }
    pub fn version(&self) -> Result<String> {
        // Same-connection changes plus writes through a second Queue connection.
        Ok(format!(
            "{}:{}",
            self.db.total_changes(),
            self.db
                .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))?
        ))
    }
    pub fn tables(&self) -> Result<Value> {
        read_tables(&self.db)
    }
    /// Apply a validated core transaction atomically. The complete base digest
    /// includes queue/reservation writes, not just task revisions. No SQL escape
    /// hatch is exposed. A stale base can never erase a second connection's work.
    pub fn apply(&mut self, expected: &str, tables: &Value) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.pragma_update(None, "defer_foreign_keys", true)?;
        let before = read_tables(&tx)?;
        ensure(digest(&before)? == expected, "Stale task writer")?;
        if tables.get("items").is_some() {
            tx.execute_batch(include_str!("queue_schema.sql"))?;
        }
        let schema = read_tables(&tx)?;
        let supplied = tables.as_object().ok_or("Invalid ledger tables")?;
        ensure(
            supplied.len() == schema.as_object().ok_or("Invalid ledger schema")?.len(),
            "Ledger table set changed",
        )?;
        // sqlite_sequence must be restored after AUTOINCREMENT inserts.
        let names: Vec<_> = supplied
            .keys()
            .filter(|n| n.as_str() != "sqlite_sequence")
            .chain(supplied.keys().filter(|n| n.as_str() == "sqlite_sequence"))
            .collect();
        for name in names {
            let table = &tables[name];
            ensure(
                table["columns"] == schema[name]["columns"],
                "Ledger columns changed",
            )?;
            ensure(
                table["primary_key"] == schema[name]["primary_key"]
                    || (name == "sqlite_sequence"
                        && table["primary_key"] == Value::Array(vec!["name".into()])),
                "Ledger primary key changed",
            )?;
            if name != "sqlite_sequence"
                && before.get(name).is_some()
                && rows_equal(&before[name], table)
            {
                continue;
            }
            let columns = schema[name]["columns"]
                .as_array()
                .ok_or("Unknown ledger table")?;
            apply_table(&tx, name, &before[name], table, columns)?;
        }
        let invalid: i64 =
            tx.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
                r.get(0)
            })?;
        ensure(invalid == 0, "Ledger foreign key violation")?;
        tx.commit()?;
        Ok(())
    }
    /// Closed SQLite backup, identical file format to Tasks.snapshot. No VACUUM
    /// on ordinary saves and no filesystem copy of an open SQLite connection.
    pub fn snapshot(&self, directory: &Path) -> Result<Snapshot> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("snapshot.lock"))?;
        lock.try_lock()
            .map_err(|_| Error::from("Snapshot backup already active"))?;
        let temporary = directory.join("next.sqlite3");
        if temporary.try_exists()? {
            let metadata = fs::symlink_metadata(&temporary)?;
            ensure(
                !metadata.file_type().is_symlink() && temporary.canonicalize()? != self.path,
                "Snapshot output aliases the ledger",
            )?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                ensure(
                    metadata.nlink() == 1,
                    "Snapshot output has hard-link aliases",
                )?;
            }
            // Only a reproducible unfinished backup lives under this reserved
            // name; the exclusive writer and snapshot locks exclude live use.
            fs::remove_file(&temporary)?;
        }
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        drop(file);
        let result = (|| {
            let mut target = Connection::open(&temporary)?;
            // A single all-pages step cannot busy-loop indefinitely.
            ensure(
                matches!(
                    Backup::new(&self.db, &mut target)?.step(-1)?,
                    rusqlite::backup::StepResult::Done
                ),
                "Snapshot backup busy",
            )?;
            target.close().map_err(|(_, e)| Error::Sql(e))?;
            File::open(&temporary)?.sync_all()?;
            let bytes = fs::read(&temporary)?;
            let sha = sha256(&bytes);
            let name = format!("state-{sha}.sqlite3");
            let path = directory.join(&name);
            if path.exists() {
                ensure(
                    fs::read(&path)? == bytes,
                    "Existing immutable asset differs",
                )?;
                fs::remove_file(&temporary)?;
            } else {
                fs::rename(&temporary, &path)?;
            }
            Ok(Snapshot {
                name,
                sha256: sha,
                path,
            })
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }
}
pub struct Snapshot {
    pub name: String,
    pub sha256: String,
    pub path: PathBuf,
}
fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
pub(crate) fn ensure(ok: bool, message: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::Snapshot(message.into()))
    }
}
fn encode(table: &str, column: &str, value: &Value) -> Result<Sql> {
    if [
        "request",
        "data",
        "payload",
        "packet",
        "receipt",
        "evidence",
        "response",
        "snapshot",
        "envelope",
        "authority",
        "readback",
    ]
    .contains(&column)
    {
        // Opaque empty readback is the queue's historical SQL default. All other
        // JSON strings must be quoted, especially pipeline_state string digests.
        if table == "attempts" && column == "readback" && value == "" {
            return Ok(Sql::Text(String::new()));
        }
        return Ok(Sql::Text(canonical(value)?));
    }
    Ok(match value {
        Value::Null => Sql::Null,
        Value::String(v) => Sql::Text(v.clone()),
        Value::Bool(v) => Sql::Integer(i64::from(*v)),
        Value::Number(n) => {
            if let Some(n) = n.as_i64() {
                Sql::Integer(n)
            } else {
                ensure(
                    n.as_str().contains(['.', 'e', 'E']),
                    "SQLite integer out of range",
                )?;
                Sql::Real(
                    n.as_f64()
                        .filter(|v| v.is_finite())
                        .ok_or("SQLite number out of range")?,
                )
            }
        }
        Value::Object(v) if v.len() == 1 && v.contains_key("$sqlite_blob") => {
            let raw = v["$sqlite_blob"].as_str().ok_or("Invalid SQLite blob")?;
            ensure(raw.len().is_multiple_of(2), "Invalid SQLite blob")?;
            Sql::Blob(
                raw.as_bytes()
                    .chunks(2)
                    .map(|c| {
                        std::str::from_utf8(c)
                            .ok()
                            .and_then(|s| u8::from_str_radix(s, 16).ok())
                            .ok_or(Error::from("Invalid SQLite blob"))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        _ => return Err("Invalid SQLite scalar".into()),
    })
}

fn rows_equal(before: &Value, after: &Value) -> bool {
    let (Some(old), Some(new), Some(columns)) = (
        before["rows"].as_array(),
        after["rows"].as_array(),
        before["columns"].as_array(),
    ) else {
        return false;
    };
    old.len() == new.len()
        && old.iter().zip(new).all(|(a, b)| {
            columns
                .iter()
                .all(|c| c.as_str().is_some_and(|c| a[c] == b[c]))
                && b.get("_replay_raw_data")
                    .is_none_or(|raw| a.get("_replay_raw_data") == Some(raw))
        })
}

fn apply_table(
    db: &Connection,
    name: &str,
    before: &Value,
    after: &Value,
    columns: &[Value],
) -> Result<()> {
    use std::collections::{BTreeMap, BTreeSet};
    let quoted = quote(name);
    let cols = columns
        .iter()
        .map(|v| v.as_str().ok_or("Invalid column"))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let rows = after["rows"].as_array().ok_or("Invalid ledger rows")?;
    let sql = format!(
        "INSERT INTO {quoted} (rowid,{}) VALUES (?,{})",
        cols.iter().map(|c| quote(c)).collect::<Vec<_>>().join(","),
        vec!["?"; cols.len()].join(",")
    );
    if name == "sqlite_sequence" {
        // Inserting AUTOINCREMENT events can change this table before its turn.
        // Never lower its high-water marks, including by omitting a sequence.
        let desired = rows
            .iter()
            .map(|row| {
                cols.iter()
                    .map(|col| encode(name, col, row.get(*col).ok_or("Missing ledger cell")?))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let current = {
            let mut statement =
                db.prepare("SELECT name,seq FROM sqlite_sequence ORDER BY rowid")?;
            statement
                .query_map([], |r| Ok(vec![r.get::<_, Sql>(0)?, r.get::<_, Sql>(1)?]))?
                .collect::<std::result::Result<Vec<_>, _>>()?
        };
        if desired == current {
            return Ok(());
        }
        ensure(
            current.iter().all(|old| {
                desired.iter().any(|new| new[0] == old[0])
                    && desired.iter().filter(|new| new[0] == old[0]).all(|new| {
                        matches!((&new[1], &old[1]), (Sql::Integer(a), Sql::Integer(b)) if a >= b)
                    })
            }),
            "Ledger sequence cannot decrease",
        )?;
        db.execute("DELETE FROM sqlite_sequence", [])?;
        let insert = format!(
            "INSERT INTO sqlite_sequence ({}) VALUES ({})",
            cols.iter().map(|c| quote(c)).collect::<Vec<_>>().join(","),
            vec!["?"; cols.len()].join(",")
        );
        for cells in desired {
            db.execute(&insert, params_from_iter(cells))?;
        }
        return Ok(());
    }
    let primary = after["primary_key"]
        .as_array()
        .ok_or("Missing primary key")?;
    ensure(!primary.is_empty(), "Missing primary key")?;
    let key = |row: &Value| -> Result<String> {
        canonical(&Value::Array(
            primary
                .iter()
                .map(|c| {
                    row.get(c.as_str().ok_or("Invalid primary key")?)
                        .cloned()
                        .ok_or_else(|| Error::from("Missing primary key cell"))
                })
                .collect::<Result<Vec<_>>>()?,
        ))
        .map_err(Error::from)
    };
    let mut old_keys = BTreeMap::new();
    let previous = before["rows"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    for (index, row) in previous.iter().enumerate() {
        ensure(
            old_keys.insert(key(row)?, index).is_none(),
            "Duplicate ledger primary key",
        )?;
    }
    let mut new_keys = BTreeSet::new();
    for row in rows {
        ensure(new_keys.insert(key(row)?), "Duplicate ledger primary key")?;
    }
    let mut stmt = db.prepare(&format!("SELECT rowid,* FROM {quoted} ORDER BY rowid"))?;
    let raw = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                (1..=cols.len())
                    .map(|i| r.get::<_, Sql>(i))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    ensure(raw.len() == previous.len(), "Ledger row set changed")?;
    let integer_key: bool = if primary.len() == 1 {
        db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name=? AND upper(type)='INTEGER' AND pk=1)",(name,primary[0].as_str().ok_or("Invalid primary key")?),|r|r.get(0))?
    } else {
        false
    };
    let mut maximum = raw.iter().map(|(id, _)| *id).max().unwrap_or(0);
    for (old, index) in &old_keys {
        if !new_keys.contains(old) {
            db.execute(
                &format!("DELETE FROM {quoted} WHERE rowid=?"),
                [raw[*index].0],
            )?;
        }
    }
    let update = format!(
        "UPDATE {quoted} SET {} WHERE rowid=?",
        cols.iter()
            .map(|c| format!("{}=?", quote(c)))
            .collect::<Vec<_>>()
            .join(",")
    );
    let mut last = None;
    for row in rows {
        let old = old_keys.get(&key(row)?).copied();
        let cells = cols
            .iter()
            .enumerate()
            .map(|(i, col)| {
                let value = row.get(*col).ok_or("Missing ledger cell")?;
                if *col == "data"
                    && name == "task_events"
                    && let Some(text) = row.get("_replay_raw_data").and_then(Value::as_str)
                {
                    ensure(
                        outreach_canon::parse(text)? == *value,
                        "Invalid event raw data",
                    )?;
                    return Ok(Sql::Text(text.into()));
                }
                if let Some(index) = old.filter(|index| previous[*index][*col] == *value) {
                    return Ok(raw[index].1[i].clone());
                }
                encode(name, col, value)
            })
            .collect::<Result<Vec<_>>>()?;
        // Keep existing rowids and raw bytes. Reinsert only a row which the
        // supplied model explicitly moved behind a newly appended row.
        let keep = old.filter(|index| last.is_none_or(|last| raw[*index].0 > last));
        let rowid = if let Some(index) = keep {
            if cells != raw[index].1 {
                let mut parameters = cells;
                parameters.push(Sql::Integer(raw[index].0));
                db.execute(&update, params_from_iter(parameters))?;
            }
            raw[index].0
        } else {
            if let Some(index) = old {
                db.execute(
                    &format!("DELETE FROM {quoted} WHERE rowid=?"),
                    [raw[index].0],
                )?;
            }
            let rowid = if integer_key {
                row[primary[0].as_str().ok_or("Invalid primary key")?]
                    .as_i64()
                    .ok_or("Invalid integer primary key")?
            } else {
                maximum.checked_add(1).ok_or("SQLite rowid out of range")?
            };
            ensure(
                last.is_none_or(|last| rowid > last),
                "Ledger integer row order changed",
            )?;
            maximum = maximum.max(rowid);
            let mut parameters = vec![Sql::Integer(rowid)];
            parameters.extend(cells);
            db.execute(&sql, params_from_iter(parameters))?;
            rowid
        };
        last = Some(rowid);
    }
    Ok(())
}
