use super::{
    format::{Index, MAX_ROW, Record, parse_segment},
    scan::{Cell, Change, Manifest, Schema, quote, scan, sqlite_checks},
    store::Storage,
};
use crate::{Result, writer::ensure};
use outreach_canon::sha256;
use rusqlite::{
    Connection, params_from_iter,
    types::{ToSqlOutput, ValueRef},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    path::Path,
};

impl rusqlite::ToSql for Cell {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(match self {
            Self::Null => ValueRef::Null,
            Self::Integer(n) => ValueRef::Integer(*n),
            Self::Real(n) => ValueRef::Real(f64::from_bits(*n)),
            Self::Text(b) => ValueRef::Text(b),
            Self::Blob(b) => ValueRef::Blob(b),
        }))
    }
}
fn reset(db: &Connection, schema: &Schema) -> Result<()> {
    db.pragma_update(None, "encoding", &schema.encoding)?;
    db.pragma_update(None, "user_version", schema.user_version)?;
    db.pragma_update(None, "application_id", schema.application_id)?;
    let mut existing=db.prepare("SELECT type,name FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY CASE type WHEN 'trigger' THEN 0 WHEN 'view' THEN 1 WHEN 'index' THEN 2 ELSE 3 END")?
        .query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<std::result::Result<Vec<_>,_>>()?;
    for (kind, name) in existing.drain(..) {
        db.execute(&format!("DROP {kind} {}", quote(&name)), [])?;
    }
    if schema.columns.contains_key("sqlite_sequence") {
        // SQLite creates this system table only through AUTOINCREMENT DDL below.
        if db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='sqlite_sequence'",
            [],
            |r| r.get::<_, i64>(0),
        )? > 0
        {
            db.execute("DELETE FROM sqlite_sequence", [])?;
        }
    }
    for e in &schema.entries {
        if e[0] == "table" && !e[1].starts_with("sqlite_") {
            db.execute(&e[3], [])?;
        }
    }
    if schema.columns.contains_key("sqlite_sequence")
        && db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='sqlite_sequence'",
            [],
            |r| r.get::<_, i64>(0),
        )? == 0
    {
        // sqlite_sequence outlives the last AUTOINCREMENT table in a source DB.
        // Create it through legal SQLite DDL, never writable_schema.
        let mut bootstrap = "ledger_sequence_bootstrap".to_owned();
        while schema.columns.contains_key(&bootstrap) {
            bootstrap.push('_');
        }
        db.execute(
            &format!(
                "CREATE TABLE {}(id INTEGER PRIMARY KEY AUTOINCREMENT)",
                quote(&bootstrap)
            ),
            [],
        )?;
        db.execute(&format!("DROP TABLE {}", quote(&bootstrap)), [])?;
    }
    // No data-changing triggers are installed until all layers are applied.
    Ok(())
}
fn apply(db: &Connection, schema: &Schema, change: Change) -> Result<()> {
    let (table, rowid) = match &change {
        Change::Upsert(r) => (&r.table, r.rowid),
        Change::Tombstone(t, id) => (t, *id),
    };
    let columns = schema.columns.get(table).ok_or("Unknown row table")?;
    db.execute(
        &format!("DELETE FROM {} WHERE rowid=?", quote(table)),
        [rowid],
    )?;
    if let Change::Upsert(row) = change {
        ensure(
            row.values.len() == columns.len(),
            "Row column count mismatch",
        )?;
        let sql = format!(
            "INSERT OR REPLACE INTO {} (rowid,{}) VALUES ({})",
            quote(&row.table),
            columns
                .iter()
                .map(|c| quote(c))
                .collect::<Vec<_>>()
                .join(","),
            vec!["?"; columns.len() + 1].join(",")
        );
        let values = std::iter::once(Cell::Integer(row.rowid))
            .chain(row.values)
            .collect::<Vec<_>>();
        db.execute(&sql, params_from_iter(&values))?;
    }
    Ok(())
}
/// Rebuild a fresh DB. A stable local lock excludes concurrent restores; the
/// visible target is touched only after independent root/SQLite validation.
pub fn restore(store: &mut impl Storage, index: &Index, directory: &Path) -> Result<Manifest> {
    rebuild(store, index, directory, None)
}
/// Validate frozen new material without publishing it. Reused content must be
/// read from the store; a stale local copy cannot mask corruption there.
pub(crate) fn validate_staged(
    store: &mut impl Storage,
    index: &Index,
    directory: &Path,
    spool: &Path,
    staged: &BTreeSet<String>,
) -> Result<Manifest> {
    rebuild(store, index, directory, Some((spool, staged)))
}
fn material(
    store: &mut impl Storage,
    name: &str,
    staged: Option<(&Path, &BTreeSet<String>)>,
) -> Result<Vec<u8>> {
    if let Some((spool, names)) = staged
        && names.contains(name)
    {
        Ok(fs::read(spool.join(name))?)
    } else {
        store.read(name)
    }
}
fn no_sidecars(directory: &Path) -> Result<()> {
    for suffix in ["-journal", "-wal", "-shm"] {
        match fs::symlink_metadata(directory.join(format!("state.sqlite3{suffix}"))) {
            Ok(_) => return Err("SQLite restore sidecar present".into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
fn rebuild(
    store: &mut impl Storage,
    index: &Index,
    directory: &Path,
    staged: Option<(&Path, &BTreeSet<String>)>,
) -> Result<Manifest> {
    // Public typed callers receive the same validation as wire decoders.
    Index::parse(&index.bytes()?)?;
    fs::create_dir_all(directory)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("restore.lock"))?;
    lock.try_lock().map_err(|_| "Restore already active")?;
    no_sidecars(directory)?;
    let next = directory.join("state.next.sqlite3");
    let target = directory.join("state.sqlite3");
    // A crashed reconstruction can leave a hot journal or WAL side files.
    // This whole temporary database is disposable under the restore lock;
    // only sidecars belonging to the visible target require recovery.
    for suffix in ["", "-journal", "-wal", "-shm"] {
        match fs::remove_file(directory.join(format!("state.next.sqlite3{suffix}"))) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&next)?;
    store.boundary("restore:file-created")?;
    let mut db = Connection::open(&next)?;
    db.execute_batch(
        "PRAGMA synchronous=FULL; PRAGMA foreign_keys=OFF; PRAGMA trusted_schema=OFF;",
    )?;
    // A schema reset contains every final row. Verify the complete advertised
    // closure, then start from the last reset so removed system tables cannot
    // survive a schema replacement in SQLite's reserved namespace.
    for r in index.closure() {
        r.verify(&material(store, &r.name, staged)?)?;
    }
    let start = index
        .layers
        .iter()
        .rposition(|l| l.reset)
        .ok_or("Missing base reset")?;
    let mut final_schema = None;
    let mut sequence_rows = BTreeMap::new();
    for layer in &index.layers[start..] {
        let tx = db.transaction()?;
        let mut schema = None;
        let mut fragment = Vec::new();
        let mut total = 0;
        let mut fragment_digest = None;
        let mut fragment_number = 0;
        let mut seen = BTreeSet::new();
        if layer.reset {
            sequence_rows.clear();
        }
        for reference in &layer.segments {
            let b = material(store, &reference.name, staged)?;
            reference.verify(&b)?;
            store.boundary("restore:segment-verified")?;
            for record in parse_segment(&b)? {
                let record = if let Record::Fragment {
                    digest,
                    number,
                    total: t,
                    offset,
                    bytes,
                } = record
                {
                    ensure(
                        offset == fragment.len()
                            && number == fragment_number
                            && (offset == 0
                                || (total == t && fragment_digest.as_ref() == Some(&digest))),
                        "Unordered row fragments",
                    )?;
                    total = t;
                    fragment_digest = Some(digest);
                    fragment_number += 1;
                    ensure(total <= MAX_ROW, "Row too large")?;
                    fragment.extend(bytes);
                    if fragment.len() < total {
                        continue;
                    }
                    ensure(
                        fragment_digest.as_ref() == Some(&sha256(&fragment)),
                        "Row fragment digest mismatch",
                    )?;
                    // Oversized rows are decoded directly after their framing;
                    // every fragment has already passed its own segment digest.
                    let mut d = super::format::Decoder(&fragment);
                    ensure(d.byte()? == 1, "Only rows may be fragmented")?;
                    let row = super::scan::Row::decode(d.bytes()?)?;
                    ensure(d.0.is_empty(), "Trailing fragment data")?;
                    fragment.clear();
                    total = 0;
                    fragment_digest = None;
                    fragment_number = 0;
                    Record::Change(Change::Upsert(row))
                } else {
                    ensure(fragment.is_empty(), "Interrupted row fragments")?;
                    record
                };
                match record {
                    Record::Schema(s) => {
                        ensure(schema.is_none() && seen.is_empty(), "Repeated/late schema")?;
                        ensure(s.digest()? == layer.schema_digest, "Schema digest mismatch")?;
                        if layer.reset {
                            reset(&tx, &s)?;
                        } else {
                            ensure(
                                final_schema.as_ref() == Some(&s),
                                "Schema change without reset",
                            )?;
                        }
                        schema = Some(s);
                    }
                    Record::Change(c) => {
                        let s = schema.as_ref().ok_or("Missing layer schema")?;
                        let key = match &c {
                            Change::Upsert(r) => (r.table.clone(), r.rowid),
                            Change::Tombstone(t, id) => (t.clone(), *id),
                        };
                        ensure(seen.insert(key.clone()), "Duplicate row operation")?;
                        if key.0 == "sqlite_sequence" {
                            match c {
                                Change::Upsert(r) => {
                                    sequence_rows.insert(r.rowid, r);
                                }
                                Change::Tombstone(_, id) => {
                                    sequence_rows.remove(&id);
                                }
                            }
                        } else {
                            apply(&tx, s, c)?;
                        }
                    }
                    Record::Fragment { .. } => unreachable!(),
                }
            }
        }
        ensure(fragment.is_empty(), "Incomplete row fragments")?;
        let s = schema.ok_or("Missing schema")?;
        // AUTOINCREMENT inserts can advance sequence values. Restore the exact
        // final system rows after user rows, including deleted sequence entries.
        if s.columns.contains_key("sqlite_sequence") {
            tx.execute("DELETE FROM sqlite_sequence", [])?;
            for row in sequence_rows.values() {
                apply(&tx, &s, Change::Upsert(row.clone()))?;
            }
        }
        tx.commit()?;
        // Explicit indexes/views/triggers are deferred until final replay. The
        // independent root below checks their exact definitions as well.
        final_schema = Some(s);
        store.boundary("restore:layer-applied")?;
    }
    let schema = final_schema.ok_or("Missing base schema")?;
    // SQLite permits forward references between views. All views must exist
    // before INSTEAD OF triggers are created on them.
    for kind in ["index", "view", "trigger"] {
        for e in &schema.entries {
            if e[0] == kind && !e[3].is_empty() {
                db.execute(&e[3], [])?;
            }
        }
    }
    store.boundary("restore:schema-applied")?;
    sqlite_checks(&db)?;
    store.boundary("restore:sqlite-checked")?;
    let manifest = scan(&mut db)?;
    ensure(
        manifest.root == index.root(),
        "Reconstructed logical root mismatch",
    )?;
    store.boundary("restore:root-checked")?;
    db.close().map_err(|(_, e)| crate::Error::Sql(e))?;
    File::open(&next)?.sync_all()?;
    store.boundary("restore:file-synced")?;
    no_sidecars(directory)?;
    fs::rename(next, target)?;
    File::open(directory)?.sync_all()?;
    store.boundary("restore:renamed")?;
    Ok(manifest)
}
