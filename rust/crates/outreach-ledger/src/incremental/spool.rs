//! Disk-backed frozen row images and cumulative comparison, with configurable
//! capture/encode admission limits; not a whole-save memory or RSS bound.
use super::{
    codec,
    format::{CHUNK, Index, MAX_ROW, Partition, Reference, SEGMENT, frame, put_bytes, put_u64},
    routing,
    scan::{self, Change, Manifest},
    store::Storage,
};
use crate::{Result, writer::ensure};
use outreach_canon::{canonical, sha256};
use rusqlite::{Connection, params};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

pub const DEFAULT_CEILING: usize = 256 * 1024 * 1024;
// Measured bookkeeping ~=82 MB for 147,970 rows. 256 MiB supplies >3x
// that allowance, independently of row/encode admission (about 31 extra weeks
// at the observed task_events weekly row-growth proxy).
pub const DEFAULT_MANIFEST_LIMIT: usize = 256 * 1024 * 1024;
// Measured hourly proxy / four saves ~= 1.19 MB; the 1 MiB floor avoids
// repeatedly rebasing tiny streams. A quarter-base cap limits amplification.
pub const REWRITE_FLOOR_BYTES: i64 = 1024 * 1024;
pub const REWRITE_FLOOR_ROWS: i64 = 64;
pub const SOFT_CLOSURE_SEGMENTS: usize = 144;
pub const SOFT_INDEX_BYTES: usize = 56 * 1024;
#[derive(Clone, Debug)]
pub struct Options {
    pub memory_ceiling: usize,
    pub manifest_limit: usize,
    pub extra_tables: BTreeSet<String>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            memory_ceiling: DEFAULT_CEILING,
            manifest_limit: DEFAULT_MANIFEST_LIMIT,
            extra_tables: BTreeSet::new(),
        }
    }
}
impl Options {
    pub(crate) fn admission(&self) -> super::format::Admission {
        super::format::Admission {
            memory_ceiling: self.memory_ceiling,
            manifest_limit: self.manifest_limit,
        }
    }
}
#[derive(Clone, Debug)]
pub struct Utilisation {
    pub manifest_bytes: usize,
    pub manifest_limit: usize,
    pub largest_row_charge: usize,
    pub row_limit: usize,
    pub closure_segments: usize,
    pub closure_limit: usize,
    pub index_bytes: usize,
    pub index_limit: usize,
    pub capacity_warning: Option<&'static str>,
}
impl Utilisation {
    pub fn manifest_fraction(&self) -> f64 {
        self.manifest_bytes as f64 / self.manifest_limit as f64
    }
    pub fn row_fraction(&self) -> f64 {
        self.largest_row_charge as f64 / self.row_limit as f64
    }
    pub fn early_warning(&self) -> bool {
        self.manifest_fraction() >= 0.6
            || self.row_fraction() >= 0.6
            || self.closure_fraction() >= 0.6
            || self.index_fraction() >= 0.6
            || self.capacity_warning.is_some()
    }
    pub fn closure_fraction(&self) -> f64 {
        self.closure_segments as f64 / self.closure_limit as f64
    }
    pub fn index_fraction(&self) -> f64 {
        self.index_bytes as f64 / self.index_limit as f64
    }
    pub(crate) fn record_index(&mut self, index: &Index) -> Result<()> {
        self.closure_segments = index.closure().count();
        self.index_bytes = index.encoded()?.len();
        Ok(())
    }
}
pub(crate) struct Capture {
    db: Connection,
    path: PathBuf,
    pub manifest: Manifest,
    pub utilisation: Utilisation,
    ceiling: usize,
}
impl Drop for Capture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}
impl Capture {
    pub fn new(source: &mut Connection, directory: &Path, options: &Options) -> Result<Self> {
        ensure(
            options.memory_ceiling >= 64 * 1024,
            "Memory ceiling too small",
        )?;
        let path = directory.join("capture.sqlite3");
        // Disposable, never a pending input: the immutable spool is the retry input.
        for suffix in ["", "-journal", "-wal", "-shm"] {
            let _ = fs::remove_file(directory.join(format!("capture.sqlite3{suffix}")));
        }
        let mut db = Connection::open(&path)?;
        db.execute_batch("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE; PRAGMA cache_size=-256;
        CREATE TABLE current(table_name TEXT,bucket INTEGER,id INTEGER,digest TEXT,image BLOB,PRIMARY KEY(table_name,bucket,id));
        CREATE TABLE base(table_name TEXT,bucket INTEGER,id INTEGER,digest TEXT,image BLOB,PRIMARY KEY(table_name,bucket,id));")?;
        let tx = db.transaction()?;
        ensure(options.manifest_limit > 0, "Manifest limit too small")?;
        let mut largest_row_charge = 0;
        let manifest = scan::walk(
            source,
            true,
            options.memory_ceiling,
            options.manifest_limit,
            |schema, row, digest| {
                let bucket = routing::bucket(&row, schema, &options.extra_tables)?;
                let image = row.encode();
                largest_row_charge =
                    largest_row_charge.max(scan::row_charge(image.len(), row.values.len())?);
                ensure(image.len() + 9 <= MAX_ROW, "Row too large")?;
                tx.execute(
                    "INSERT INTO current VALUES(?,?,?,?,?)",
                    params![row.table, bucket as i64, row.rowid, digest, image],
                )?;
                Ok(())
            },
        )?;
        routing::partitions(&manifest.schema, &options.extra_tables)?;
        tx.commit()?;
        let utilisation = Utilisation {
            manifest_bytes: manifest
                .rows
                .keys()
                .map(|(t, _)| scan::metadata_charge(t))
                .sum(),
            manifest_limit: options.manifest_limit,
            largest_row_charge,
            row_limit: scan::row_limit(options.memory_ceiling),
            closure_segments: 0,
            closure_limit: SOFT_CLOSURE_SEGMENTS,
            index_bytes: 0,
            index_limit: SOFT_INDEX_BYTES,
            capacity_warning: None,
        };
        Ok(Self {
            db,
            path,
            manifest,
            utilisation,
            ceiling: options.memory_ceiling,
        })
    }
    pub fn build(
        &mut self,
        store: &mut impl Storage,
        old: Option<&Index>,
        directory: &Path,
        extras: &BTreeSet<String>,
    ) -> Result<(Vec<Partition>, Vec<Reference>)> {
        let mut partitions = Vec::new();
        let mut staged = Vec::new();
        let schema = &self.manifest.schema;
        let old = old.filter(|i| i.schema == *schema && i.extra_tables == *extras);
        for (table, bucket) in routing::partitions(schema, extras)? {
            self.db.execute("DELETE FROM base", [])?;
            let previous = old.and_then(|i| {
                i.partitions
                    .iter()
                    .find(|p| p.table == table && p.bucket == bucket)
            });
            if let Some(p) = previous {
                let tx = self.db.transaction()?;
                codec::visit(
                    store,
                    &p.base,
                    schema,
                    &directory.join("cache"),
                    None,
                    self.ceiling,
                    |c| {
                        let Change::Upsert(r) = c else {
                            return Err("Base contains tombstone".into());
                        };
                        ensure(
                            r.table == table && routing::bucket(&r, schema, extras)? == bucket,
                            "Misrouted base row",
                        )?;
                        let image = r.encode();
                        tx.execute(
                            "INSERT INTO base VALUES(?,?,?,?,?)",
                            params![table, bucket as i64, r.rowid, sha256(&image), image],
                        )?;
                        Ok(())
                    },
                )?;
                tx.commit()?;
            }
            let (base_rows, base_bytes): (i64, i64) = self.db.query_row(
                "SELECT count(*),coalesce(sum(length(image)+9),0) FROM base",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let delta_query = "SELECT c.id,c.image FROM current c LEFT JOIN base b ON b.table_name=c.table_name AND b.bucket=c.bucket AND b.id=c.id WHERE c.table_name=?1 AND c.bucket=?2 AND (b.id IS NULL OR b.digest!=c.digest) UNION ALL SELECT b.id,NULL FROM base b LEFT JOIN current c ON c.table_name=b.table_name AND c.bucket=b.bucket AND c.id=b.id WHERE c.id IS NULL ORDER BY 1";
            let (rows, bytes): (i64, i64) = self.db.query_row(
                &format!(
                    "SELECT count(*),coalesce(sum(CASE WHEN image IS NULL THEN 25+length(CAST(?1 AS BLOB)) ELSE length(image)+9 END),0) FROM ({})",
                    delta_query.replace("c.id,c.image", "c.id,c.image AS image")
                ),
                params![table, bucket as i64],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let rewrite = previous.is_none()
                || bytes > REWRITE_FLOOR_BYTES.max(base_bytes / 4)
                || rows > REWRITE_FLOOR_ROWS.max(base_rows / 4);
            let (base, delta) = if rewrite {
                let refs = self.encode(
                    "SELECT id,image FROM current WHERE table_name=?1 AND bucket=?2 ORDER BY id",
                    &table,
                    bucket,
                    directory,
                    store,
                )?;
                staged.extend(refs.clone());
                (refs, vec![])
            } else {
                let refs = if rows == 0 {
                    vec![]
                } else {
                    self.encode(delta_query, &table, bucket, directory, store)?
                };
                if refs.iter().map(|r| r.bytes).sum::<u64>()
                    > REWRITE_FLOOR_BYTES.max(base_bytes / 4) as u64
                {
                    // Headers/fragments count toward the actual wire-byte bound.
                    let base = self.encode(
                        "SELECT id,image FROM current WHERE table_name=?1 AND bucket=?2 ORDER BY id",
                        &table, bucket, directory, store,
                    )?;
                    staged.extend(base.clone());
                    (base, vec![])
                } else {
                    staged.extend(refs.clone());
                    (previous.ok_or("Missing partition base")?.base.clone(), refs)
                }
            };
            partitions.push(Partition {
                table,
                bucket,
                base,
                delta,
            });
        }
        staged.sort_by(|a, b| a.name.cmp(&b.name));
        staged.dedup_by(|a, b| a.name == b.name);
        Ok((partitions, staged))
    }
    /// Soft closure pressure overrides byte/row thresholds when base-only
    /// material fits. An infeasible soft bound warns without repeated rewrites.
    /// Each iteration
    /// eliminates the largest remaining delta stream; hard admission is checked
    /// only after no further rebasing can help.
    pub fn rebase_to_fit(
        &mut self,
        index: &mut Index,
        directory: &Path,
        store: &mut impl Storage,
    ) -> Result<Vec<Reference>> {
        let mut staged = Vec::new();
        let mut base_only = index.clone();
        for p in &mut base_only.partitions {
            p.delta.clear();
        }
        if base_only.closure().count() > SOFT_CLOSURE_SEGMENTS
            || base_only.encoded()?.len() > SOFT_INDEX_BYTES
        {
            self.utilisation.capacity_warning =
                Some("Base-only material exceeds soft capacity; fallback rebasing skipped");
            ensure(
                index.closure().count() <= super::format::MAX_CLOSURE_SEGMENTS
                    && index.encoded()?.len() <= super::format::MAX_INDEX,
                "Ledger capacity exceeded; base-only material cannot meet soft limits",
            )?;
            index.bytes()?;
            return Ok(staged);
        }
        while index.closure().count() > SOFT_CLOSURE_SEGMENTS
            || index.encoded()?.len() > SOFT_INDEX_BYTES
        {
            let Some(position) = index
                .partitions
                .iter()
                .enumerate()
                .filter(|(_, p)| !p.delta.is_empty())
                .max_by_key(|(_, p)| p.delta.len())
                .map(|(i, _)| i)
            else {
                break;
            };
            let p = &mut index.partitions[position];
            p.base = self.encode(
                "SELECT id,image FROM current WHERE table_name=?1 AND bucket=?2 ORDER BY id",
                &p.table,
                p.bucket,
                directory,
                store,
            )?;
            p.delta.clear();
            staged.extend(p.base.clone());
        }
        index.bytes()?;
        Ok(staged)
    }
    fn encode(
        &self,
        sql: &str,
        table: &str,
        bucket: u64,
        directory: &Path,
        store: &mut impl Storage,
    ) -> Result<Vec<Reference>> {
        let count: i64 = self.db.query_row(
            &format!("SELECT count(*) FROM ({sql})"),
            params![table, bucket as i64],
            |r| r.get(0),
        )?;
        if count == 0 {
            return Ok(vec![]);
        }
        let mut writer = Segments::new(directory, self.ceiling, store);
        let schema_frame = frame(0, canonical(&self.manifest.schema.value())?.as_bytes());
        ensure(
            schema_frame.len() + SEGMENT.len() <= self.ceiling / 10,
            "Schema exceeds memory ceiling",
        )?;
        writer.push(schema_frame)?;
        let mut statement = self.db.prepare(sql)?;
        let mut query = statement.query(params![table, bucket as i64])?;
        while let Some(row) = query.next()? {
            let id: i64 = row.get(0)?;
            let image: Option<Vec<u8>> = row.get(1)?;
            let f = if let Some(b) = image {
                frame(1, &b)
            } else {
                let mut b = Vec::new();
                put_bytes(&mut b, table.as_bytes());
                b.extend(id.to_be_bytes());
                frame(2, &b)
            };
            writer.push(f)?;
        }
        writer.finish()
    }
}
struct Segments<'a, S> {
    store: &'a mut S,
    directory: &'a Path,
    buffer: Vec<u8>,
    limit: usize,
    refs: Vec<Reference>,
}
impl<'a, S: Storage> Segments<'a, S> {
    fn new(directory: &'a Path, ceiling: usize, store: &'a mut S) -> Self {
        Self {
            store,
            directory,
            buffer: SEGMENT.to_vec(),
            limit: CHUNK.min(ceiling / 10),
            refs: vec![],
        }
    }
    fn flush(&mut self) -> Result<()> {
        if self.buffer.len() == SEGMENT.len() {
            return Ok(());
        }
        let r = Reference::new(&self.buffer, false);
        let path = self.directory.join(&r.name);
        self.store.boundary("save:segment-before-write")?;
        if super::material::local_read(&path, &r)?.is_none() {
            super::material::replace(self.directory, &r.name, &self.buffer)?;
        }
        self.store.boundary("save:segment-written")?;
        self.refs.push(r);
        self.buffer = SEGMENT.to_vec();
        Ok(())
    }
    fn push(&mut self, f: Vec<u8>) -> Result<()> {
        // Wire fragments are only for rows exceeding the wire chunk ceiling.
        // The admitted row allowance bounds ordinary frames even with a small
        // budget. Flush at row boundaries; oversized wire rows get fragments.
        if f.len() + SEGMENT.len() > CHUNK {
            ensure(f[0] == 1 && f.len() <= MAX_ROW, "Oversized non-row record")?;
            self.flush()?;
            let digest = sha256(&f);
            let max = CHUNK - SEGMENT.len() - 9 - 64 - 24;
            for (number, bytes) in f.chunks(max).enumerate() {
                let mut b = digest.as_bytes().to_vec();
                put_u64(&mut b, number as u64);
                put_u64(&mut b, f.len() as u64);
                put_u64(&mut b, (number * max) as u64);
                b.extend(bytes);
                self.buffer.extend(frame(3, &b));
                self.flush()?;
            }
        } else {
            if self.buffer.len() + f.len() > self.limit {
                self.flush()?;
            }
            self.buffer.extend(f);
            if self.buffer.len() >= self.limit {
                self.flush()?;
            }
        }
        Ok(())
    }
    fn finish(mut self) -> Result<Vec<Reference>> {
        self.flush()?;
        Ok(self.refs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::incremental::store::DirectoryStore;
    #[test]
    fn corrupt_existing_spool_is_replaced_by_verified_atomic_write() {
        let temp = tempfile::tempdir().unwrap();
        let spool = temp.path().join("spool");
        fs::create_dir(&spool).unwrap();
        let mut store = DirectoryStore::open(&temp.path().join("store")).unwrap();
        let record = frame(2, b"synthetic");
        let mut writer = Segments::new(&spool, DEFAULT_CEILING, &mut store);
        writer.push(record.clone()).unwrap();
        let original = writer.finish().unwrap();
        fs::write(spool.join(&original[0].name), b"corrupt").unwrap();
        // A prior crash's incomplete temp file never becomes a cache hit.
        fs::write(spool.join("material.next"), b"partial").unwrap();
        let mut writer = Segments::new(&spool, DEFAULT_CEILING, &mut store);
        writer.push(record).unwrap();
        assert_eq!(writer.finish().unwrap(), original);
        original[0]
            .verify(&fs::read(spool.join(&original[0].name)).unwrap())
            .unwrap();
        assert!(!spool.join("material.next").exists());
    }
}
