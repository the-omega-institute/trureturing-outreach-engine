use super::scan::{Change, Row, Schema};
use crate::{Result, writer::ensure};
use outreach_canon::{Value, canonical, parse_unique, sha256};
use std::collections::BTreeSet;

pub const SEGMENT: &[u8] = b"outreach-ledger-segment-v1\0";
pub const INDEX: &str = "outreach-ledger-index-v2";
pub const POINTER: &str = "outreach-ledger-partitions-v2";
pub const CHUNK: usize = 8 * 1024 * 1024;
pub const MAX_INDEX: usize = 64 * 1024;
pub const MAX_CLOSURE_SEGMENTS: usize = 160;
pub const MAX_ROW: usize = 256 * 1024 * 1024;
pub(crate) fn put_u64(b: &mut Vec<u8>, n: u64) {
    b.extend(n.to_be_bytes());
}
pub(crate) fn put_bytes(b: &mut Vec<u8>, s: &[u8]) {
    put_u64(b, s.len() as u64);
    b.extend(s);
}
pub(crate) struct Decoder<'a>(pub &'a [u8]);
impl<'a> Decoder<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure(n <= self.0.len(), "Truncated segment")?;
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().map_err(|_| "Invalid integer")?,
        ))
    }
    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = usize::try_from(self.u64()?).map_err(|_| "Invalid length")?;
        self.take(n)
    }
    pub fn string(&mut self) -> Result<String> {
        Ok(std::str::from_utf8(self.bytes()?)
            .map_err(|_| "Invalid UTF-8")?
            .into())
    }
}
pub(crate) fn object<const N: usize>(v: [(&str, Value); N]) -> Value {
    Value::Object(v.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
fn fields(v: &Value, names: &[&str]) -> Result<()> {
    let o = v.as_object().ok_or("Expected object")?;
    ensure(
        o.len() == names.len() && names.iter().all(|n| o.contains_key(*n)),
        "Unknown/missing fields",
    )
}
fn text(v: &Value) -> Result<String> {
    Ok(v.as_str().ok_or("Expected string")?.into())
}
fn number(v: &Value) -> Result<u64> {
    v.as_u64().ok_or_else(|| "Expected unsigned integer".into())
}
fn hash(v: &Value) -> Result<String> {
    let s = text(v)?;
    ensure(valid_hash(&s), "Invalid SHA-256")?;
    Ok(s)
}
fn valid_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(crate) fn decode_json(b: &[u8]) -> Result<Value> {
    Ok(parse_unique(
        std::str::from_utf8(b).map_err(|_| "Invalid UTF-8")?,
    )?)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reference {
    pub name: String,
    pub sha256: String,
    pub bytes: u64,
}
impl Reference {
    pub fn new(bytes: &[u8], index: bool) -> Self {
        let sha256 = sha256(bytes);
        let name = if index {
            format!("ledger-index-{sha256}.json")
        } else {
            format!("ledger-segment-{sha256}.bin")
        };
        Self {
            name,
            sha256,
            bytes: bytes.len() as u64,
        }
    }
    pub fn value(&self) -> Value {
        object([
            ("name", self.name.as_str().into()),
            ("sha256", self.sha256.as_str().into()),
            ("bytes", self.bytes.into()),
        ])
    }
    pub fn parse(v: &Value, index: bool) -> Result<Self> {
        fields(v, &["name", "sha256", "bytes"])?;
        let r = Self {
            name: text(&v["name"])?,
            sha256: hash(&v["sha256"])?,
            bytes: number(&v["bytes"])?,
        };
        let expected = if index {
            format!("ledger-index-{}.json", r.sha256)
        } else {
            format!("ledger-segment-{}.bin", r.sha256)
        };
        ensure(
            r.name == expected
                && r.bytes > 0
                && r.bytes
                    <= if index {
                        MAX_INDEX as u64
                    } else {
                        CHUNK as u64
                    },
            "Unsafe reference or size",
        )?;
        Ok(r)
    }
    pub fn verify(&self, b: &[u8]) -> Result<()> {
        ensure(
            b.len() as u64 == self.bytes && sha256(b) == self.sha256,
            "Material digest/length mismatch",
        )
    }
}
/// Exactly one immutable base and one cumulative delta per table/bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partition {
    pub table: String,
    pub bucket: u64,
    pub base: Vec<Reference>,
    pub delta: Vec<Reference>,
}
impl Partition {
    fn value(&self) -> Value {
        object([
            ("table", self.table.as_str().into()),
            ("bucket", self.bucket.into()),
            (
                "base",
                Value::Array(self.base.iter().map(Reference::value).collect()),
            ),
            (
                "delta",
                Value::Array(self.delta.iter().map(Reference::value).collect()),
            ),
        ])
    }
    fn parse(v: &Value) -> Result<Self> {
        fields(v, &["table", "bucket", "base", "delta"])?;
        let refs = |v: &Value| -> Result<Vec<Reference>> {
            v.as_array()
                .ok_or("Invalid references")?
                .iter()
                .map(|r| Reference::parse(r, false))
                .collect()
        };
        Ok(Self {
            table: text(&v["table"])?,
            bucket: number(&v["bucket"])?,
            base: refs(&v["base"])?,
            delta: refs(&v["delta"])?,
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
/// Writer admission limits travel with the immutable index, so a default reader
/// can reconstruct a checkpoint admitted with nondefault limits.
pub struct Admission {
    pub memory_ceiling: usize,
    pub manifest_limit: usize,
}
impl Admission {
    pub(crate) fn value(&self) -> Value {
        object([
            ("ceiling", (self.memory_ceiling as u64).into()),
            ("manifest_limit", (self.manifest_limit as u64).into()),
        ])
    }
    pub(crate) fn parse(v: &Value) -> Result<Self> {
        fields(v, &["ceiling", "manifest_limit"])?;
        let admission = Self {
            memory_ceiling: usize::try_from(number(&v["ceiling"])?)
                .map_err(|_| "Invalid ceiling")?,
            manifest_limit: usize::try_from(number(&v["manifest_limit"])?)
                .map_err(|_| "Invalid manifest limit")?,
        };
        ensure(
            admission.memory_ceiling >= 65536 && admission.manifest_limit > 0,
            "Invalid admission limits",
        )?;
        Ok(admission)
    }
    pub(crate) fn options(&self) -> super::spool::Options {
        super::spool::Options {
            memory_ceiling: self.memory_ceiling,
            manifest_limit: self.manifest_limit,
            ..Default::default()
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    pub generation: u64,
    pub run: String,
    pub parent: String,
    pub schema: Schema,
    pub logical_root: String,
    /// Explicit supplemental single-stream tables for synthetic schema tests.
    /// Default capture rejects any table outside the measured registry.
    pub extra_tables: BTreeSet<String>,
    pub admission: Admission,
    pub partitions: Vec<Partition>,
}
impl Index {
    pub(crate) fn encoded(&self) -> Result<Vec<u8>> {
        Ok(canonical(&object([
            ("format", INDEX.into()),
            ("routing", super::routing::ROUTING.into()),
            ("generation", self.generation.into()),
            ("run", self.run.as_str().into()),
            ("parent", self.parent.as_str().into()),
            ("schema", self.schema.value()),
            ("root", self.logical_root.as_str().into()),
            ("admission", self.admission.value()),
            (
                "extra_tables",
                Value::Array(
                    self.extra_tables
                        .iter()
                        .map(|s| s.as_str().into())
                        .collect(),
                ),
            ),
            (
                "partitions",
                Value::Array(self.partitions.iter().map(Partition::value).collect()),
            ),
        ]))?
        .into_bytes())
    }
    pub fn bytes(&self) -> Result<Vec<u8>> {
        let b = self.encoded()?;
        Self::parse(&b)?;
        Ok(b)
    }
    pub fn parse(b: &[u8]) -> Result<Self> {
        ensure(b.len() <= MAX_INDEX, "Index exceeds 64 KiB")?;
        let v = decode_json(b)?;
        fields(
            &v,
            &[
                "format",
                "routing",
                "generation",
                "run",
                "parent",
                "schema",
                "root",
                "admission",
                "extra_tables",
                "partitions",
            ],
        )?;
        ensure(
            v["format"] == INDEX && v["routing"] == super::routing::ROUTING,
            "Unknown index/routing format",
        )?;
        let extra = v["extra_tables"].as_array().ok_or("Invalid extra tables")?;
        let extra_tables: BTreeSet<_> = extra.iter().map(text).collect::<Result<_>>()?;
        ensure(extra_tables.len() == extra.len(), "Duplicate extra table")?;
        let index = Self {
            generation: number(&v["generation"])?,
            run: text(&v["run"])?,
            parent: hash(&v["parent"])?,
            schema: Schema::parse(&v["schema"])?,
            logical_root: hash(&v["root"])?,
            admission: Admission::parse(&v["admission"])?,
            extra_tables,
            partitions: v["partitions"]
                .as_array()
                .ok_or("Invalid partitions")?
                .iter()
                .map(Partition::parse)
                .collect::<Result<_>>()?,
        };
        ensure(
            index.generation > 0 && !index.run.is_empty(),
            "Invalid index identity",
        )?;
        let expected = super::routing::partitions(&index.schema, &index.extra_tables)?;
        ensure(
            index
                .partitions
                .iter()
                .map(|p| (p.table.clone(), p.bucket))
                .collect::<Vec<_>>()
                == expected,
            "Invalid partition registry/order",
        )?;
        let mut unique = BTreeSet::new();
        ensure(
            index.closure().count() <= MAX_CLOSURE_SEGMENTS,
            "Closure exceeds segment limit",
        )?;
        for p in &index.partitions {
            for stream in [&p.base, &p.delta] {
                unique.clear();
                for r in stream {
                    ensure(unique.insert(&r.name), "Duplicate segment reference")?;
                }
            }
        }
        Ok(index)
    }
    pub fn root(&self) -> &str {
        &self.logical_root
    }
    pub fn closure(&self) -> impl Iterator<Item = &Reference> {
        let mut seen = BTreeSet::new();
        self.partitions
            .iter()
            .flat_map(|p| p.base.iter().chain(&p.delta))
            .filter(move |r| seen.insert(&r.name))
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Root {
    pub generation: u64,
    pub run: String,
    pub index: Reference,
}
impl Root {
    fn value(&self) -> Value {
        object([
            ("generation", self.generation.into()),
            ("run", self.run.as_str().into()),
            ("index", self.index.value()),
        ])
    }
    fn parse(v: &Value) -> Result<Self> {
        fields(v, &["generation", "run", "index"])?;
        let r = Self {
            generation: number(&v["generation"])?,
            run: text(&v["run"])?,
            index: Reference::parse(&v["index"], true)?,
        };
        ensure(r.generation > 0 && !r.run.is_empty(), "Invalid root")?;
        Ok(r)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pointer {
    pub current: Root,
    pub history: Vec<Root>,
}
impl Pointer {
    pub(crate) fn history_for(&self, run: &str) -> Vec<Root> {
        let mut history: Vec<_> = self
            .history
            .iter()
            .filter(|r| r.run != run)
            .cloned()
            .collect();
        if self.current.run != run {
            history.insert(0, self.current.clone());
        }
        history.truncate(2);
        history
    }
    pub fn bytes(&self) -> Result<Vec<u8>> {
        let b = canonical(&object([
            ("schema_version", 2.into()),
            ("format", POINTER.into()),
            ("current", self.current.value()),
            (
                "run_history",
                Value::Array(self.history.iter().map(Root::value).collect()),
            ),
        ]))?
        .into_bytes();
        Self::parse(&b)?;
        Ok(b)
    }
    pub fn parse(b: &[u8]) -> Result<Self> {
        ensure(b.len() <= MAX_INDEX, "Pointer too large")?;
        let v = decode_json(b)?;
        fields(&v, &["schema_version", "format", "current", "run_history"])?;
        ensure(
            v["schema_version"] == 2 && v["format"] == POINTER,
            "Unknown ledger pointer (v1 is not supported)",
        )?;
        let current = Root::parse(&v["current"])?;
        let history = v["run_history"]
            .as_array()
            .ok_or("Invalid history")?
            .iter()
            .map(Root::parse)
            .collect::<Result<Vec<_>>>()?;
        ensure(history.len() <= 2, "Too many historical roots")?;
        let mut previous_generation = current.generation;
        let mut runs = BTreeSet::from([current.run.clone()]);
        for r in &history {
            ensure(
                r.generation < previous_generation && runs.insert(r.run.clone()),
                "Invalid historical root order",
            )?;
            previous_generation = r.generation;
        }
        Ok(Self { current, history })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Record {
    Schema(Schema),
    Change(Change),
    Fragment {
        digest: String,
        number: usize,
        total: usize,
        offset: usize,
        bytes: Vec<u8>,
    },
}
pub(crate) fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut b = vec![tag];
    put_bytes(&mut b, body);
    b
}
pub fn parse_segment(b: &[u8]) -> Result<Vec<Record>> {
    let mut records = Vec::new();
    visit_segment(b, usize::MAX, |r| {
        records.push(r);
        Ok(())
    })?;
    Ok(records)
}
pub(crate) fn visit_segment(
    b: &[u8],
    ceiling: usize,
    mut visit: impl FnMut(Record) -> Result<()>,
) -> Result<()> {
    ensure(
        b.len() <= CHUNK && b.starts_with(SEGMENT),
        "Unknown/oversized segment format",
    )?;
    let mut d = Decoder(&b[SEGMENT.len()..]);
    let mut count = 0;
    while !d.0.is_empty() {
        let tag = d.byte()?;
        let payload = d.bytes()?;
        count += 1;
        visit(match tag {
            0 => Record::Schema(Schema::parse(&decode_json(payload)?)?),
            1 => Record::Change(Change::Upsert(Row::decode_bounded(payload, ceiling)?)),
            2 => {
                let mut p = Decoder(payload);
                let table = p.string()?;
                let rowid = p.u64()? as i64;
                ensure(p.0.is_empty(), "Trailing tombstone bytes")?;
                Record::Change(Change::Tombstone(table, rowid))
            }
            3 => {
                let mut p = Decoder(payload);
                let digest = std::str::from_utf8(p.take(64)?)
                    .map_err(|_| "Invalid fragment digest")?
                    .to_owned();
                ensure(valid_hash(&digest), "Invalid fragment digest")?;
                let number = usize::try_from(p.u64()?).map_err(|_| "Fragment number")?;
                let total = usize::try_from(p.u64()?).map_err(|_| "Fragment length")?;
                let offset = usize::try_from(p.u64()?).map_err(|_| "Fragment offset")?;
                ensure(
                    total > CHUNK - SEGMENT.len()
                        && total <= MAX_ROW
                        && !p.0.is_empty()
                        && offset.checked_add(p.0.len()).is_some_and(|n| n <= total),
                    "Invalid row fragment",
                )?;
                Record::Fragment {
                    digest,
                    number,
                    total,
                    offset,
                    bytes: p.0.to_vec(),
                }
            }
            _ => return Err("Unknown record format".into()),
        })?;
    }
    ensure(count > 0, "Empty segment")
}
