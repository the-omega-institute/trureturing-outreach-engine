use super::{
    format::Index,
    scan::{Cell, Change, Manifest, Schema, quote, sqlite_checks},
    store::Storage,
};
use crate::{Result, writer::ensure};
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
    restore_with_options(store, index, directory, &index.admission.options())
}
pub fn restore_with_options(
    store: &mut impl Storage,
    index: &Index,
    directory: &Path,
    options: &super::spool::Options,
) -> Result<Manifest> {
    restore_cached(store, index, directory, &directory.join("cache"), options)
}
pub(crate) fn restore_cached(
    store: &mut impl Storage,
    index: &Index,
    directory: &Path,
    cache: &Path,
    options: &super::spool::Options,
) -> Result<Manifest> {
    rebuild(store, index, directory, cache, None, options)
}
/// New material is byte-verified from the spool; reused bytes use the verified
/// cache after the caller checks the index chain and fresh listing metadata.
pub(crate) fn validate_staged(
    store: &mut impl Storage,
    index: &Index,
    directory: &Path,
    spool: &Path,
    staged: &BTreeSet<String>,
    options: &super::spool::Options,
) -> Result<Manifest> {
    rebuild(
        store,
        index,
        directory,
        &spool.join("cache"),
        Some((spool, staged)),
        options,
    )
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
    cache: &Path,
    staged: Option<(&Path, &BTreeSet<String>)>,
    options: &super::spool::Options,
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
    let schema = &index.schema;
    // Set the main database encoding before even temporary schema DDL: SQLite
    // otherwise fixes a new database's encoding at UTF-8.
    reset(&db, schema)?;
    db.execute_batch("PRAGMA temp_store=FILE; PRAGMA cache_size=-256; CREATE TEMP TABLE replay(id INTEGER PRIMARY KEY,image BLOB);")?;
    let mut sequence_rows = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for partition in &index.partitions {
        if partition.base.is_empty() && partition.delta.is_empty() {
            continue;
        }
        db.execute("DELETE FROM replay", [])?;
        for (base, refs) in [(true, &partition.base), (false, &partition.delta)] {
            if refs.is_empty() {
                continue;
            }
            let tx = db.transaction()?;
            let mut operations = BTreeSet::new();
            super::codec::visit(
                store,
                refs,
                schema,
                cache,
                staged,
                options.memory_ceiling,
                |c| {
                    let (table, id) = match &c {
                        Change::Upsert(r) => (&r.table, r.rowid),
                        Change::Tombstone(t, id) => (t, *id),
                    };
                    ensure(table == &partition.table, "Cross-table partition row")?;
                    ensure(operations.insert(id), "Duplicate row operation")?;
                    match c {
                        Change::Upsert(r) => {
                            ensure(
                                super::routing::bucket(&r, schema, &index.extra_tables)?
                                    == partition.bucket,
                                "Misrouted partition row",
                            )?;
                            tx.execute(
                                "INSERT OR REPLACE INTO replay VALUES(?,?)",
                                rusqlite::params![id, r.encode()],
                            )?;
                        }
                        Change::Tombstone(_, id) => {
                            ensure(!base, "Base contains tombstone")?;
                            ensure(
                                tx.execute("DELETE FROM replay WHERE id=?", [id])? == 1,
                                "Tombstone absent from base",
                            )?;
                        }
                    }
                    Ok(())
                },
            )?;
            tx.commit()?;
            store.boundary("restore:layer-applied")?;
        }
        let tx = db.transaction()?;
        {
            let mut statement = tx.prepare("SELECT image FROM replay ORDER BY id")?;
            let mut query = statement.query([])?;
            while let Some(row) = query.next()? {
                let b: Vec<u8> = row.get(0)?;
                let r = super::scan::Row::decode_bounded(&b, options.memory_ceiling)?;
                ensure(
                    seen.insert((r.table.clone(), r.rowid)),
                    "Duplicate effective partition row",
                )?;
                if r.table == "sqlite_sequence" {
                    sequence_rows.insert(r.rowid, r);
                } else {
                    apply(&tx, schema, Change::Upsert(r))?;
                }
            }
        }
        tx.commit()?;
    }
    if schema.columns.contains_key("sqlite_sequence") {
        db.execute("DELETE FROM sqlite_sequence", [])?;
        for row in sequence_rows.into_values() {
            apply(&db, schema, Change::Upsert(row))?;
        }
    }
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
    let manifest = super::scan::walk(
        &mut db,
        false,
        options.memory_ceiling,
        options.manifest_limit,
        |_, _, _| Ok(()),
    )?;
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
