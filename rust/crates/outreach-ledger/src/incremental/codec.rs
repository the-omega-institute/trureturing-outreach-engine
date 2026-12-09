//! One segment / one fragmented row at a time; never collect a stream's rows.
use super::{
    format::{Decoder, MAX_ROW, Record, Reference, visit_segment},
    material,
    scan::{Change, Row, Schema},
    store::Storage,
};
use crate::{Result, writer::ensure};
use outreach_canon::sha256;
use std::{collections::BTreeSet, path::Path};
pub(crate) fn visit(
    store: &mut impl Storage,
    refs: &[Reference],
    schema: &Schema,
    cache: &Path,
    staged: Option<(&Path, &BTreeSet<String>)>,
    ceiling: usize,
    mut change: impl FnMut(Change) -> Result<()>,
) -> Result<()> {
    let mut fragment = Vec::new();
    let mut identity = None;
    let mut number = 0;
    let mut total = 0;
    let mut has_schema = false;
    for r in refs {
        ensure(
            r.bytes <= super::format::CHUNK.min(super::scan::row_limit(ceiling)) as u64,
            "Segment exceeds memory ceiling",
        )?;
        let b = material::read(store, r, cache, staged)?;
        store.boundary("restore:segment-verified")?;
        visit_segment(&b, ceiling, |record| {
            let record = match record {
                Record::Fragment {
                    digest,
                    number: n,
                    total: t,
                    offset,
                    bytes,
                } => {
                    ensure(
                        t <= MAX_ROW && t <= super::scan::row_limit(ceiling),
                        "Fragment exceeds memory ceiling",
                    )?;
                    ensure(
                        offset == fragment.len()
                            && n == number
                            && (offset == 0 || (total == t && identity.as_ref() == Some(&digest))),
                        "Unordered row fragments",
                    )?;
                    total = t;
                    identity = Some(digest);
                    number += 1;
                    fragment.extend(bytes);
                    if fragment.len() < total {
                        return Ok(());
                    }
                    ensure(
                        identity.as_ref() == Some(&sha256(&fragment)),
                        "Row fragment digest mismatch",
                    )?;
                    let mut d = Decoder(&fragment);
                    ensure(d.byte()? == 1, "Only rows may be fragmented")?;
                    let row = Row::decode_bounded(d.bytes()?, ceiling)?;
                    ensure(d.0.is_empty(), "Trailing fragment data")?;
                    fragment.clear();
                    identity = None;
                    number = 0;
                    total = 0;
                    Record::Change(Change::Upsert(row))
                }
                r => {
                    ensure(fragment.is_empty(), "Interrupted row fragments")?;
                    r
                }
            };
            match record {
                Record::Schema(s) => {
                    ensure(!has_schema && &s == schema, "Repeated/mismatched schema")?;
                    has_schema = true;
                }
                Record::Change(c) => {
                    ensure(has_schema, "Missing stream schema")?;
                    change(c)?;
                }
                Record::Fragment { .. } => unreachable!(),
            }
            Ok(())
        })?;
    }
    ensure(fragment.is_empty(), "Incomplete row fragments")?;
    ensure(refs.is_empty() || has_schema, "Missing schema")
}
