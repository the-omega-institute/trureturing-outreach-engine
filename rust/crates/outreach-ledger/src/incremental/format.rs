use super::scan::{Change, Diff, Row, Schema};
use crate::{Result, writer::ensure};
use outreach_canon::{Value, canonical, parse_unique, sha256};
use std::collections::BTreeSet;

pub const SEGMENT: &[u8] = b"outreach-ledger-segment-v1\0";
pub const INDEX: &str = "outreach-ledger-index-v1";
pub const POINTER: &str = "outreach-ledger-segments-v1";
pub const CHUNK: usize = 8 * 1024 * 1024;
pub const MAX_INDEX: usize = 64 * 1024;
pub const MAX_CLOSURE_SEGMENTS: usize = 160;
// Admission rebuilds a full base before these soft bounds are reached. A base
// itself may exceed a soft bound, but must fit every hard wire-format limit.
pub const REBASE_INDEX_BYTES: usize = 48 * 1024;
pub const REBASE_LAYERS: usize = 64;
pub const REBASE_SEGMENTS: usize = 128;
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layer {
    pub reset: bool,
    pub before: Option<String>,
    pub root: String,
    pub schema_digest: String,
    pub segments: Vec<Reference>,
}
impl Layer {
    fn value(&self) -> Value {
        object([
            ("reset", self.reset.into()),
            (
                "before",
                self.before
                    .as_deref()
                    .map(Value::from)
                    .unwrap_or(Value::Null),
            ),
            ("root", self.root.as_str().into()),
            ("schema_digest", self.schema_digest.as_str().into()),
            (
                "segments",
                Value::Array(self.segments.iter().map(Reference::value).collect()),
            ),
        ])
    }
    fn parse(v: &Value) -> Result<Self> {
        fields(v, &["reset", "before", "root", "schema_digest", "segments"])?;
        let segments = v["segments"]
            .as_array()
            .ok_or("Invalid segments")?
            .iter()
            .map(|v| Reference::parse(v, false))
            .collect::<Result<Vec<_>>>()?;
        ensure(!segments.is_empty(), "Empty layer")?;
        let unique: BTreeSet<_> = segments.iter().map(|r| &r.name).collect();
        ensure(
            unique.len() == segments.len(),
            "Duplicate segment reference",
        )?;
        Ok(Self {
            reset: v["reset"].as_bool().ok_or("Invalid reset")?,
            before: if v["before"].is_null() {
                None
            } else {
                Some(hash(&v["before"])?)
            },
            root: hash(&v["root"])?,
            schema_digest: hash(&v["schema_digest"])?,
            segments,
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    pub generation: u64,
    pub run: String,
    pub parent: String,
    pub layers: Vec<Layer>,
}
impl Index {
    pub(crate) fn encoded(&self) -> Result<Vec<u8>> {
        Ok(canonical(&object([
            ("format", INDEX.into()),
            ("generation", self.generation.into()),
            ("run", self.run.as_str().into()),
            ("parent", self.parent.as_str().into()),
            (
                "layers",
                Value::Array(self.layers.iter().map(Layer::value).collect()),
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
        fields(&v, &["format", "generation", "run", "parent", "layers"])?;
        ensure(v["format"] == INDEX, "Unknown index format")?;
        let layers = v["layers"]
            .as_array()
            .ok_or("Invalid layers")?
            .iter()
            .map(Layer::parse)
            .collect::<Result<Vec<_>>>()?;
        ensure(
            !layers.is_empty() && layers[0].reset && layers[0].before.is_none(),
            "Missing base",
        )?;
        ensure(
            layers.iter().map(|l| l.segments.len()).sum::<usize>() <= MAX_CLOSURE_SEGMENTS,
            "Closure exceeds segment limit",
        )?;
        for pair in layers.windows(2) {
            ensure(
                pair[1].before.as_ref() == Some(&pair[0].root),
                "Broken layer root chain",
            )?;
        }
        let generation = number(&v["generation"])?;
        let run = text(&v["run"])?;
        ensure(generation > 0 && !run.is_empty(), "Invalid index identity")?;
        Ok(Self {
            generation,
            run,
            parent: hash(&v["parent"])?,
            layers,
        })
    }
    pub fn root(&self) -> &str {
        &self.layers.last().expect("validated index").root
    }
    pub fn closure(&self) -> impl Iterator<Item = &Reference> {
        self.layers.iter().flat_map(|l| &l.segments)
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
fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut b = vec![tag];
    put_bytes(&mut b, body);
    b
}
pub fn parse_segment(b: &[u8]) -> Result<Vec<Record>> {
    ensure(
        b.len() <= CHUNK && b.starts_with(SEGMENT),
        "Unknown/oversized segment format",
    )?;
    let mut d = Decoder(&b[SEGMENT.len()..]);
    let mut records = Vec::new();
    while !d.0.is_empty() {
        let tag = d.byte()?;
        let payload = d.bytes()?;
        records.push(match tag {
            0 => Record::Schema(Schema::parse(&decode_json(payload)?)?),
            1 => Record::Change(Change::Upsert(Row::decode(payload)?)),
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
        });
    }
    ensure(!records.is_empty(), "Empty segment")?;
    Ok(records)
}
pub type EncodedAssets = Vec<(Reference, Vec<u8>)>;

pub fn encode_diff(diff: &Diff, before: Option<String>) -> Result<(Layer, EncodedAssets)> {
    let mut frames = vec![frame(
        0,
        canonical(&diff.manifest.schema.value())?.as_bytes(),
    )];
    for c in &diff.changes {
        frames.push(match c {
            Change::Upsert(r) => frame(1, &r.encode()),
            Change::Tombstone(t, id) => {
                let mut b = Vec::new();
                put_bytes(&mut b, t.as_bytes());
                b.extend(id.to_be_bytes());
                frame(2, &b)
            }
        });
    }
    let mut chunks = Vec::new();
    let mut current = SEGMENT.to_vec();
    for f in frames {
        if f.len() + SEGMENT.len() > CHUNK {
            ensure(f[0] == 1 && f.len() <= MAX_ROW, "Oversized non-row record")?;
            if current.len() > SEGMENT.len() {
                chunks.push(current);
                current = SEGMENT.to_vec();
            }
            let digest = sha256(&f);
            let max = CHUNK - SEGMENT.len() - 9 - 64 - 8 - 16;
            for (i, part) in f.chunks(max).enumerate() {
                let mut body = Vec::new();
                body.extend(digest.as_bytes());
                put_u64(&mut body, i as u64);
                put_u64(&mut body, f.len() as u64);
                put_u64(&mut body, (i * max) as u64);
                body.extend(part);
                let mut b = SEGMENT.to_vec();
                b.extend(frame(3, &body));
                chunks.push(b);
            }
        } else {
            if current.len() + f.len() > CHUNK {
                chunks.push(current);
                current = SEGMENT.to_vec();
            }
            current.extend(f);
        }
    }
    if current.len() > SEGMENT.len() {
        chunks.push(current);
    }
    let assets: Vec<_> = chunks
        .into_iter()
        .map(|b| (Reference::new(&b, false), b))
        .collect();
    let layer = Layer {
        reset: diff.reset,
        before,
        root: diff.manifest.root.clone(),
        schema_digest: diff.manifest.schema_digest.clone(),
        segments: assets.iter().map(|(r, _)| r.clone()).collect(),
    };
    Ok((layer, assets))
}
