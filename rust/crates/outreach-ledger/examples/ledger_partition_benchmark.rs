//! Synthetic counts, framed-byte totals and maximum row sizes reproduce the
//! aggregate measurement. No private schema values or row images are used.
use outreach_ledger::incremental::{
    Checkpoints, load_index,
    mock_transport::{Counters, MockTransport},
    restore::restore,
    store::DirectoryStore,
};
use rusqlite::Connection;
use std::{fs, time::Instant};
#[allow(clippy::disallowed_methods, reason = "Benchmark monotonic clock port")]
fn clock() -> Instant {
    Instant::now()
}
// table, rows, aggregate row-frame bytes, largest row-frame bytes.
const TABLES: &[(&str, usize, usize, usize)] = &[
    ("attempts", 179, 153523, 866),
    ("control_events", 2637, 27916039, 1290210),
    ("events", 1659, 728779, 1649),
    ("input_asset_receipts", 33, 7722, 234),
    ("items", 179, 23897, 163),
    ("pipeline_sources", 2690, 2380432, 2908),
    ("pipeline_state", 4912, 8072127, 4531244),
    ("policies", 2, 430, 219),
    ("research", 179, 29575, 242),
    ("reservations", 580, 94029, 163),
    ("reviews", 179, 185059, 1624),
    ("task_events", 125077, 56653477, 969),
    ("task_migrations", 2, 163, 83),
    ("tasks", 9481, 420996084, 24832092),
    ("versions", 179, 48895885, 24656772),
];
fn transport(
    path: &std::path::Path,
) -> Result<MockTransport<DirectoryStore>, Box<dyn std::error::Error>> {
    Ok(MockTransport::new(
        DirectoryStore::open(path)?,
        32,
        1000,
        200,
        39,
        21600,
    )?)
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let mut source = Connection::open(temp.path().join("source"))?;
    source.execute_batch("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;")?;
    for &(table, count, total, max) in TABLES {
        let key = if table == "versions" { "item" } else { "id" };
        source.execute(
            &format!("CREATE TABLE {table}({key} TEXT,payload BLOB)"),
            [],
        )?;
        let tx = source.transaction()?;
        {
            let mut insert = tx.prepare(&format!("INSERT INTO {table} VALUES(?,zeroblob(?))"))?;
            // Exactly the measured frame total and largest frame, with a uniform
            // remainder. The real p50/p95 skew and foreign-key graph are not modeled.
            for i in 0..count {
                let id = format!("s{i:06}");
                let row_bytes = if i == 0 {
                    max
                } else {
                    (total - max) / (count - 1) + usize::from(i <= (total - max) % (count - 1))
                };
                let overhead = 42 + table.len() + id.len();
                insert.execute((&id, (row_bytes - overhead) as i64))?;
            }
        }
        tx.commit()?;
    }
    // Legal creation of the persistent sequence table with the measured two rows.
    source.execute_batch("CREATE TABLE sequence_bootstrap(id INTEGER PRIMARY KEY AUTOINCREMENT);DROP TABLE sequence_bootstrap;INSERT INTO sqlite_sequence VALUES('events',1659),('task_events',125077);")?;
    let mut c = Checkpoints::open(
        transport(&temp.path().join("store"))?,
        &temp.path().join("writer"),
    )?;
    let start = clock();
    let first = c.save(&mut source, "synthetic")?;
    let first_save = start.elapsed().as_secs_f64();
    println!(
        "writer_initial seconds={first_save:.6} download_bytes={} reads={} upload_bytes={} uploads={} pages={}",
        c.store.counters.downloaded_bytes,
        c.store.counters.downloads,
        c.store.counters.uploaded_bytes,
        c.store.counters.uploads,
        c.store.counters.pages
    );
    let usage = c.utilisation().ok_or("Missing admission usage")?;
    println!(
        "admission manifest_bytes={} manifest_limit={} manifest_fraction={:.6} largest_row_charge={} row_limit={} row_fraction={:.6} closure_segments={} closure_limit={} closure_fraction={:.6} index_bytes={} index_limit={} index_fraction={:.6} capacity_warning={:?} early_warning={}",
        usage.manifest_bytes,
        usage.manifest_limit,
        usage.manifest_fraction(),
        usage.largest_row_charge,
        usage.row_limit,
        usage.row_fraction(),
        usage.closure_segments,
        usage.closure_limit,
        usage.closure_fraction(),
        usage.index_bytes,
        usage.index_limit,
        usage.index_fraction(),
        usage.capacity_warning,
        usage.early_warning()
    );
    let before = load_index(&mut c.store, &first.current)?;
    let full_bytes: u64 = before.closure().map(|r| r.bytes).sum();
    let base_segments = before.closure().count();
    // Release the exclusive directory lease before each independent reader.
    drop(c);
    let mut cold = Vec::new();
    for trial in 0..3 {
        let mut reader = transport(&temp.path().join("store"))?;
        let directory = temp.path().join(format!("reader-{trial}"));
        reader.counters = Counters::default();
        let start = clock();
        let index = load_index(&mut reader, &first.current)?;
        restore(&mut reader, &index, &directory)?;
        println!(
            "cold_trial={} seconds={:.6} bytes={} requests={} pages={}",
            trial + 1,
            start.elapsed().as_secs_f64(),
            reader.counters.downloaded_bytes,
            reader.counters.downloads,
            reader.counters.pages
        );
        cold.push(start.elapsed().as_secs_f64());
    }
    let mut c = Checkpoints::open(
        transport(&temp.path().join("store"))?,
        &temp.path().join("writer"),
    )?;
    // Four-save/hour scenario: about a quarter of the 4.76 MB/hour proxy.
    // 27 average task rows ~= 1.13 MB; three average event rows ~= 1.4 KB.
    source.execute(
        "UPDATE tasks SET payload=CAST(payload AS TEXT)||'x' WHERE rowid BETWEEN 2 AND 28",
        [],
    )?;
    source.execute(
        "UPDATE task_events SET payload=CAST(payload AS TEXT)||'x' WHERE rowid BETWEEN 2 AND 4",
        [],
    )?;
    c.store.counters = Counters::default();
    let start = clock();
    let changed = c.save(&mut source, "synthetic")?;
    let save = start.elapsed().as_secs_f64();
    let uploads = c.store.counters.uploaded_bytes;
    println!(
        "writer_small_change seconds={save:.6} download_bytes={} reads={} upload_bytes={} uploads={} pages={}",
        c.store.counters.downloaded_bytes,
        c.store.counters.downloads,
        uploads,
        c.store.counters.uploads,
        c.store.counters.pages
    );
    c.store.counters = Counters::default();
    c.save(&mut source, "synthetic")?;
    println!(
        "writer_noop download_bytes={} reads={} upload_bytes={} uploads={} pages={}",
        c.store.counters.downloaded_bytes,
        c.store.counters.downloads,
        c.store.counters.uploaded_bytes,
        c.store.counters.uploads,
        c.store.counters.pages
    );
    let after = load_index(&mut c.store, &changed.current)?;
    let rewritten = before
        .partitions
        .iter()
        .zip(&after.partitions)
        .filter(|(a, b)| a.base != b.base)
        .count();
    let deltas = after
        .partitions
        .iter()
        .filter(|p| !p.delta.is_empty())
        .count();
    drop(c);
    let mut warm = Vec::new();
    for trial in 0..3 {
        let mut reader = transport(&temp.path().join("store"))?;
        reader.counters = Counters::default();
        let start = clock();
        let index = load_index(&mut reader, &changed.current)?;
        restore(
            &mut reader,
            &index,
            &temp.path().join(format!("reader-{trial}")),
        )?;
        println!(
            "small_change_trial={} seconds={:.6} bytes={} requests={} pages={}",
            trial + 1,
            start.elapsed().as_secs_f64(),
            reader.counters.downloaded_bytes,
            reader.counters.downloads,
            reader.counters.pages
        );
        warm.push(start.elapsed().as_secs_f64());
    }
    let mut reader = transport(&temp.path().join("store"))?;
    reader.counters = Counters::default();
    let start = clock();
    let index = load_index(&mut reader, &changed.current)?;
    restore(&mut reader, &index, &temp.path().join("changed-cold"))?;
    println!(
        "changed_full_download seconds={:.6} bytes={} requests={} pages={}",
        start.elapsed().as_secs_f64(),
        reader.counters.downloaded_bytes,
        reader.counters.downloads,
        reader.counters.pages
    );
    drop(reader);
    // These owned reader caches have completed their measured trials. Remove
    // them before creating another full writer workspace on a small local disk.
    for name in ["reader-0", "reader-1", "reader-2", "changed-cold"] {
        fs::remove_dir_all(temp.path().join(name))?;
    }
    let start = clock();
    let mut cold_writer = Checkpoints::open(
        transport(&temp.path().join("store"))?,
        &temp.path().join("cold-writer"),
    )?;
    let open_seconds = start.elapsed().as_secs_f64();
    let open_counters = cold_writer.store.counters.clone();
    // One additional row change after the 30-row trial above; this run starts
    // with a fresh application workspace, as a hosted writer would.
    source.execute(
        "UPDATE tasks SET payload='cold-writer-change' WHERE rowid=29",
        [],
    )?;
    cold_writer.store.counters = Counters::default();
    let start = clock();
    cold_writer.save(&mut source, "synthetic")?;
    let cold_save_seconds = start.elapsed().as_secs_f64();
    let counters = &cold_writer.store.counters;
    println!(
        "writer_cold open_seconds={open_seconds:.6} open_download_bytes={} open_reads={} open_pages={} first_save_seconds={cold_save_seconds:.6} first_save_download_bytes={} first_save_reads={} first_save_pages={} upload_bytes={} uploads={} total_download_bytes={}",
        open_counters.downloaded_bytes,
        open_counters.downloads,
        open_counters.pages,
        counters.downloaded_bytes,
        counters.downloads,
        counters.pages,
        counters.uploaded_bytes,
        counters.uploads,
        open_counters.downloaded_bytes + counters.downloaded_bytes
    );
    cold.sort_by(f64::total_cmp);
    warm.sort_by(f64::total_cmp);
    println!(
        "database_bytes={} rows={} row_frame_bytes={} base_segments={} index_bytes={} closure_after={} delta_partitions={} rewritten_partitions={} first_save_seconds={:.6} small_save_seconds={:.6} upload_bytes={} cold_median_seconds={:.6} small_change_median_seconds={:.6} full_segment_bytes={}",
        fs::metadata(temp.path().join("source"))?.len(),
        147970,
        TABLES.iter().map(|t| t.2).sum::<usize>() + 131,
        base_segments,
        first.current.index.bytes,
        after.closure().count(),
        deltas,
        rewritten,
        first_save,
        save,
        uploads,
        cold[1],
        warm[1],
        full_bytes
    );
    Ok(())
}
