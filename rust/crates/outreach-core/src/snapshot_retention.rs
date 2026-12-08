//! Read grace supplements the committed snapshot chain without changing it.
use crate::{Value, gates::stamp};
use std::collections::BTreeSet;

pub const SNAPSHOT_READ_GRACE_SECONDS: f64 = 1200.0;
pub const SNAPSHOT_READ_GRACE_MAX_EXTRA: usize = 6;

/// Provider timestamps and wall time are observations supplied by the adapter.
/// Missing/unparseable dates (and future dates) receive no grace. Protected
/// snapshots do not consume the extra allowance; ties use descending names.
/// The age ceiling is not a lease: six 45-second saves span about 270 seconds.
/// Ordinary operator downloads use the committed chain instead of these extras.
pub fn read_grace<'a>(
    rows: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
    protected: &BTreeSet<String>,
    now: f64,
) -> BTreeSet<String> {
    let mut recent = rows
        .into_iter()
        .filter(|(name, _)| !protected.contains(*name))
        .filter_map(|(name, created)| {
            let at = stamp(&Value::String(created?.into()))?;
            (0.0..=SNAPSHOT_READ_GRACE_SECONDS)
                .contains(&(now - at))
                .then_some((at, name))
        })
        .collect::<Vec<_>>();
    recent.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| b.1.cmp(a.1)));
    recent
        .into_iter()
        .take(SNAPSHOT_READ_GRACE_MAX_EXTRA)
        .map(|(_, name)| name.to_owned())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn python_retention_vectors() {
        let data = outreach_canon::parse(include_str!("../../../vectors/snapshot_retention.json"))
            .unwrap();
        for vector in data["vectors"].as_array().unwrap() {
            let protected = vector["protected"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            let rows = vector["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| (row[1].as_str().unwrap(), row[2].as_str()));
            let actual = read_grace(rows, &protected, vector["now"].as_f64().unwrap());
            let expected = vector["grace"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            assert_eq!(actual, expected, "{vector:?}");
        }
    }
}
