//! Synthetic only. Temporary database and backups are removed on exit.
//! cargo run --locked --offline --release -p outreach-ledger --example ledger_scan_benchmark
use outreach_ledger::incremental::scan::scan;
use rusqlite::{
    Connection,
    backup::{Backup, StepResult},
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::Read,
    time::Instant,
};

// This executable supplies the benchmark's monotonic clock. The scan itself
// does not read a clock; GC receives time/lifetime inputs through its port.
#[allow(clippy::disallowed_methods, reason = "Benchmark monotonic clock port")]
fn clock() -> Instant {
    Instant::now()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().join("synthetic.sqlite3");
    let mut db = Connection::open(&path)?;
    db.execute_batch(include_str!("../src/schema.sql"))?;
    db.execute_batch(include_str!("../src/queue_schema.sql"))?;
    let payload = "x".repeat(65536);
    let tx = db.transaction()?;
    {
        let mut insert = tx.prepare(
            "INSERT INTO tasks VALUES(?,'{}','digest','operator','research','new',1,?,1.25)",
        )?;
        for i in 0..8500 {
            insert.execute((format!("synthetic-{i:05}"), &payload))?;
        }
    }
    tx.commit()?;
    let bytes = fs::metadata(&path)?.len();
    let mut scans = Vec::new();
    let mut backups = Vec::new();
    let mut checks = [Vec::new(), Vec::new()];
    for trial in 0..3 {
        // Alternate check order on this unchanged synthetic database so the
        // second pragma does not consistently benefit from the first's reads.
        let mut check_seconds = [0.0; 2];
        for i in [trial % 2, 1 - trial % 2] {
            let start = clock();
            let result = db
                .prepare(["PRAGMA integrity_check", "PRAGMA quick_check"][i])?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(result, ["ok"]);
            check_seconds[i] = start.elapsed().as_secs_f64();
            checks[i].push(check_seconds[i]);
        }
        let start = clock();
        let manifest = scan(&mut db)?;
        let scan_seconds = start.elapsed().as_secs_f64();
        let start = clock();
        let backup_path = temporary.path().join("backup.sqlite3");
        let mut target = Connection::open(&backup_path)?;
        assert!(matches!(
            Backup::new(&db, &mut target)?.step(-1)?,
            StepResult::Done
        ));
        target.close().map_err(|(_, e)| e)?;
        File::open(&backup_path)?.sync_all()?;
        let mut file = File::open(&backup_path)?;
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 1024 * 1024];
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
        let _hash = hash.finalize();
        let backup_seconds = start.elapsed().as_secs_f64();
        println!(
            "trial={} database_bytes={} rows={} integrity_check_seconds={:.6} quick_check_seconds={:.6} scan_digest_seconds={:.6} backup_sha256_seconds={:.6}",
            trial + 1,
            bytes,
            manifest.rows.len(),
            check_seconds[0],
            check_seconds[1],
            scan_seconds,
            backup_seconds
        );
        scans.push(scan_seconds);
        backups.push(backup_seconds);
        fs::remove_file(backup_path)?;
    }
    scans.sort_by(f64::total_cmp);
    backups.sort_by(f64::total_cmp);
    for check in &mut checks {
        check.sort_by(f64::total_cmp);
    }
    println!(
        "median_integrity_check_seconds={:.6} median_quick_check_seconds={:.6} check_ratio={:.6} median_scan_digest_seconds={:.6} median_backup_sha256_seconds={:.6} ratio={:.6}",
        checks[0][1],
        checks[1][1],
        checks[1][1] / checks[0][1],
        scans[1],
        backups[1],
        scans[1] / backups[1]
    );
    Ok(())
}
