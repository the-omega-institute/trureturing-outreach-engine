use super::format::{Decoder, put_bytes, put_u64};
use crate::{Result, writer::ensure};
use outreach_canon::{Value, canonical, sha256};
use rusqlite::{Connection, types::ValueRef};
use std::collections::BTreeMap;

/// The same conservative admission charge applies before copying source cells
/// and before allocating decoded cells. This is not a whole-save RSS estimate.
pub fn row_charge(image_bytes: usize, cells: usize) -> Result<usize> {
    cells
        .checked_mul(std::mem::size_of::<Cell>())
        .and_then(|n| n.checked_add(image_bytes))
        .and_then(|n| n.checked_add(64))
        .ok_or_else(|| "Memory accounting overflow".into())
}
pub fn row_limit(ceiling: usize) -> usize {
    ceiling / 4
}
pub fn metadata_charge(name: &str) -> usize {
    512 + name.len() * 4
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schema {
    /// Ordered sqlite_schema entries: type, name, table, SQL (including NULL).
    pub entries: Vec<[String; 4]>,
    pub columns: BTreeMap<String, Vec<String>>,
    pub user_version: i32,
    pub application_id: i32,
    pub encoding: String,
}
impl Schema {
    pub fn value(&self) -> Value {
        Value::Array(vec![
            Value::Array(
                self.entries
                    .iter()
                    .map(|e| Value::Array(e.iter().map(|s| s.as_str().into()).collect()))
                    .collect(),
            ),
            Value::Object(
                self.columns
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            Value::Array(v.iter().map(|s| s.as_str().into()).collect()),
                        )
                    })
                    .collect(),
            ),
            super::format::object([
                ("user_version", self.user_version.into()),
                ("application_id", self.application_id.into()),
                ("encoding", self.encoding.as_str().into()),
            ]),
        ])
    }
    pub fn parse(v: &Value) -> Result<Self> {
        let a = v.as_array().ok_or("Invalid schema")?;
        ensure(a.len() == 3, "Invalid schema fields")?;
        let header = a[2].as_object().ok_or("Invalid database header")?;
        ensure(header.len() == 3, "Invalid database header fields")?;
        let user_version = a[2]["user_version"]
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .ok_or("Invalid user_version")?;
        let application_id = a[2]["application_id"]
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .ok_or("Invalid application_id")?;
        let encoding = a[2]["encoding"]
            .as_str()
            .ok_or("Invalid encoding")?
            .to_owned();
        ensure(
            matches!(encoding.as_str(), "UTF-8" | "UTF-16le" | "UTF-16be"),
            "Unsupported database encoding",
        )?;
        let mut entries = Vec::new();
        for e in a[0].as_array().ok_or("Invalid schema entries")? {
            let e = e.as_array().ok_or("Invalid schema entry")?;
            ensure(e.len() == 4, "Invalid schema entry fields")?;
            let mut row = [const { String::new() }; 4];
            for (i, v) in e.iter().enumerate() {
                row[i] = v.as_str().ok_or("Invalid schema string")?.into();
            }
            ensure(
                matches!(row[0].as_str(), "table" | "index" | "view" | "trigger"),
                "Unsupported schema object",
            )?;
            if !row[3].is_empty() {
                let sql = row[3].trim_start().to_ascii_uppercase();
                let prefix = format!("CREATE {} ", row[0].to_ascii_uppercase());
                ensure(
                    sql.starts_with(&prefix)
                        || (row[0] == "index" && sql.starts_with("CREATE UNIQUE INDEX ")),
                    "Invalid schema DDL",
                )?;
            }
            entries.push(row);
        }
        ensure(entries.windows(2).all(|w| w[0] < w[1]), "Unordered schema")?;
        let mut columns = BTreeMap::new();
        for (name, v) in a[1].as_object().ok_or("Invalid schema columns")? {
            let c = v
                .as_array()
                .ok_or("Invalid column list")?
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(String::from)
                        .ok_or_else(|| "Invalid column".into())
                })
                .collect::<Result<Vec<_>>>()?;
            ensure(!c.is_empty(), "Empty column list")?;
            columns.insert(name.clone(), c);
        }
        let tables: Vec<_> = entries
            .iter()
            .filter(|e| e[0] == "table")
            .map(|e| &e[1])
            .collect();
        ensure(
            tables.len() == columns.len() && tables.iter().all(|n| columns.contains_key(*n)),
            "Schema table mismatch",
        )?;
        Ok(Self {
            entries,
            columns,
            user_version,
            application_id,
            encoding,
        })
    }
    pub fn digest(&self) -> Result<String> {
        Ok(sha256(canonical(&self.value())?.as_bytes()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    Null,
    Integer(i64),
    Real(u64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub table: String,
    pub rowid: i64,
    pub values: Vec<Cell>,
}
impl Row {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        put_bytes(&mut b, self.table.as_bytes());
        b.extend(self.rowid.to_be_bytes());
        put_u64(&mut b, self.values.len() as u64);
        for v in &self.values {
            match v {
                Cell::Null => b.push(0),
                Cell::Integer(n) => {
                    b.push(1);
                    b.extend(n.to_be_bytes());
                }
                Cell::Real(n) => {
                    b.push(2);
                    put_u64(&mut b, *n);
                }
                Cell::Text(s) => {
                    b.push(3);
                    put_bytes(&mut b, s);
                }
                Cell::Blob(s) => {
                    b.push(4);
                    put_bytes(&mut b, s);
                }
            }
        }
        b
    }
    pub fn decode(b: &[u8]) -> Result<Self> {
        Self::decode_bounded(b, usize::MAX)
    }
    pub(crate) fn decode_bounded(b: &[u8], ceiling: usize) -> Result<Self> {
        let mut d = Decoder(b);
        let table = d.string()?;
        let rowid = d.u64()? as i64;
        let n = d.u64()?;
        ensure(n <= d.0.len() as u64, "Invalid cell count")?;
        ensure(
            row_charge(
                b.len(),
                usize::try_from(n).map_err(|_| "Invalid cell count")?,
            )? <= row_limit(ceiling),
            "Decoded row exceeds memory ceiling",
        )?;
        let mut values = Vec::new();
        for _ in 0..n {
            values.push(match d.byte()? {
                0 => Cell::Null,
                1 => Cell::Integer(d.u64()? as i64),
                2 => {
                    let bits = d.u64()?;
                    ensure(!f64::from_bits(bits).is_nan(), "NaN SQL real")?;
                    Cell::Real(bits)
                }
                3 => Cell::Text(d.bytes()?.to_vec()),
                4 => Cell::Blob(d.bytes()?.to_vec()),
                _ => return Err("Unknown cell encoding".into()),
            });
        }
        ensure(d.0.is_empty(), "Trailing row bytes")?;
        Ok(Self {
            table,
            rowid,
            values,
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Upsert(Row),
    Tombstone(String, i64),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub schema: Schema,
    pub schema_digest: String,
    pub rows: BTreeMap<(String, i64), String>,
    pub table_roots: BTreeMap<String, String>,
    pub root: String,
}
#[derive(Clone, Debug)]
pub struct Diff {
    pub manifest: Manifest,
    pub reset: bool,
    pub changes: Vec<Change>,
}

pub(crate) fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// One transaction covers schema, every row and sequence high-water marks.
/// No connection-local dirty flag, trigger, timestamp or core JSON digest is used.
pub(crate) fn walk(
    db: &mut Connection,
    checked: bool,
    ceiling: usize,
    manifest_limit: usize,
    mut visit: impl FnMut(&Schema, Row, &str) -> Result<()>,
) -> Result<Manifest> {
    let tx = db.transaction()?;
    if checked {
        sqlite_checks(&tx)?;
    }
    let entries = tx.prepare("SELECT type,name,tbl_name,coalesce(sql,'') FROM sqlite_schema ORDER BY type,name,tbl_name,coalesce(sql,'')")?
        .query_map([], |r| Ok([r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?]))?
        .collect::<std::result::Result<Vec<[String; 4]>,_>>()?;
    let mut schema = Schema {
        entries,
        columns: BTreeMap::new(),
        user_version: tx.query_row("PRAGMA user_version", [], |r| r.get(0))?,
        application_id: tx.query_row("PRAGMA application_id", [], |r| r.get(0))?,
        encoding: tx.query_row("PRAGMA encoding", [], |r| r.get(0))?,
    };
    let mut rows = BTreeMap::new();
    let mut table_roots = BTreeMap::new();
    for entry in &schema.entries {
        if entry[0] != "table" {
            continue;
        }
        let name = &entry[1];
        let quoted = quote(name);
        let columns = tx
            .prepare(&format!("PRAGMA table_xinfo({quoted})"))?
            .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(6)?)))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        // Current real schema uses ordinary rowid tables. Fail explicitly on a
        // new unsupported layout, rather than silently omitting hidden values.
        ensure(
            columns.iter().all(|(_, h)| *h == 0),
            "Generated/hidden columns unsupported",
        )?;
        ensure(
            !columns.iter().any(|(n, _)| {
                ["rowid", "_rowid_", "oid"]
                    .iter()
                    .any(|r| n.eq_ignore_ascii_case(r))
            }),
            "Shadowed rowid unsupported",
        )?;
        ensure(
            !name.starts_with("sqlite_") || name == "sqlite_sequence",
            "Unsupported SQLite internal table",
        )?;
        schema
            .columns
            .insert(name.clone(), columns.into_iter().map(|(n, _)| n).collect());
    }
    let schema_digest = schema.digest()?;
    let mut metadata = 0usize;
    for name in schema.columns.keys() {
        let quoted = quote(name);
        let mut roots = Vec::new();
        put_bytes(&mut roots, name.as_bytes());
        let mut statement = tx.prepare(&format!("SELECT rowid,* FROM {quoted} ORDER BY rowid"))?;
        let mut query = statement.query([])?;
        while let Some(row) = query.next()? {
            // Bound retained row images before copying SQLite's borrowed cells.
            // Manifest bookkeeping is charged conservatively as well.
            metadata = metadata
                .checked_add(metadata_charge(name))
                .ok_or("Memory accounting overflow")?;
            ensure(
                metadata <= manifest_limit,
                "Capture metadata exceeds manifest limit",
            )?;
            let mut image_bytes = 24 + name.len();
            for i in 1..=schema.columns[name].len() {
                image_bytes = image_bytes
                    .checked_add(match row.get_ref(i)? {
                        ValueRef::Text(v) | ValueRef::Blob(v) => v.len() + 9,
                        ValueRef::Null => 1,
                        _ => 9,
                    })
                    .ok_or("Memory accounting overflow")?;
            }
            ensure(
                row_charge(image_bytes, schema.columns[name].len())? <= row_limit(ceiling),
                "Capture row exceeds memory ceiling",
            )?;
            let mut values = Vec::new();
            for i in 1..=schema.columns[name].len() {
                values.push(match row.get_ref(i)? {
                    ValueRef::Null => Cell::Null,
                    ValueRef::Integer(n) => Cell::Integer(n),
                    ValueRef::Real(n) => Cell::Real(n.to_bits()),
                    ValueRef::Text(s) => Cell::Text(s.to_vec()),
                    ValueRef::Blob(s) => Cell::Blob(s.to_vec()),
                });
            }
            let r = Row {
                table: name.clone(),
                rowid: row.get(0)?,
                values,
            };
            let digest = sha256(&r.encode());
            roots.extend(r.rowid.to_be_bytes());
            put_bytes(&mut roots, digest.as_bytes());
            rows.insert((name.clone(), r.rowid), digest.clone());
            visit(&schema, r, &digest)?;
        }
        table_roots.insert(name.clone(), sha256(&roots));
    }
    let mut root = Vec::new();
    put_bytes(&mut root, schema_digest.as_bytes());
    for (table, digest) in &table_roots {
        put_bytes(&mut root, table.as_bytes());
        put_bytes(&mut root, digest.as_bytes());
    }
    tx.commit()?;
    Ok(Manifest {
        schema,
        schema_digest,
        rows,
        table_roots,
        root: sha256(&root),
    })
}
pub fn scan(db: &mut Connection) -> Result<Manifest> {
    walk(db, false, usize::MAX, usize::MAX, |_, _, _| Ok(()))
}
/// Admission checks run in the same read transaction as the source snapshot.
pub(crate) fn sqlite_checks(db: &Connection) -> Result<()> {
    let checks = db
        .prepare("PRAGMA integrity_check")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    ensure(checks == ["ok"], "SQLite integrity_check failed")?;
    let foreign: i64 = db.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
        r.get(0)
    })?;
    ensure(foreign == 0, "SQLite foreign_key_check failed")
}
/// In-memory diagnostic diff for synthetic scan tests. Persistence uses the
/// disk-backed Capture and its explicit admission budget instead.
pub fn diff(db: &mut Connection, base: Option<&Manifest>) -> Result<Diff> {
    // Final images and the manifest must come from the same source transaction.
    let mut images = Vec::new();
    let manifest = walk(db, true, usize::MAX, usize::MAX, |schema, r, digest| {
        if base.is_none_or(|b| {
            b.schema != *schema
                || b.rows.get(&(r.table.clone(), r.rowid)).map(String::as_str) != Some(digest)
        }) {
            images.push(r);
        }
        Ok(())
    })?;
    let reset = base.is_none_or(|b| b.schema_digest != manifest.schema_digest);
    let mut changes = Vec::new();
    for row in images {
        let key = (row.table.clone(), row.rowid);
        if reset || base.is_none_or(|b| b.rows.get(&key) != manifest.rows.get(&key)) {
            changes.push(Change::Upsert(row));
        }
    }
    if !reset && let Some(base) = base {
        for (table, rowid) in base.rows.keys() {
            if !manifest.rows.contains_key(&(table.clone(), *rowid)) {
                changes.push(Change::Tombstone(table.clone(), *rowid));
            }
        }
    }
    Ok(Diff {
        manifest,
        reset,
        changes,
    })
}
