//! Engine-specific analytical-snapshot conversion, measured separately from common SQL.
use opendb::{AccessPath, Database, Error, Result};
use std::{path::Path, time::Instant};
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 1 {
        return Err(Error::Invalid("usage: compare_bench <existing.odb>".into()));
    }
    let path = Path::new(&args[0]);
    let before = std::fs::metadata(path)?.len();
    let pipeline = Instant::now();
    let mut db = Database::open(path)?;
    let open = pipeline.elapsed().as_secs_f64();
    let start = Instant::now();
    db.refresh_column_snapshot("events")?;
    let conversion = start.elapsed().as_secs_f64();
    let start = Instant::now();
    let result = db.execute("SELECT country,COUNT(*) FROM events GROUP BY country", &[])?;
    if !matches!(result.access_path, Some(AccessPath::ColumnSnapshot { .. })) {
        return Err(Error::Invalid("column snapshot was not selected".into()));
    }
    let validation = start.elapsed().as_secs_f64();
    let start = Instant::now();
    db.close()?;
    let close = start.elapsed().as_secs_f64();
    let total = pipeline.elapsed().as_secs_f64();
    let after = std::fs::metadata(path)?.len();
    println!(
        "{{\"engine\":\"OpenDB\",\"mode\":\"snapshot_conversion\",\"open_seconds\":{open},\"snapshot_seconds\":{conversion},\"validation_seconds\":{validation},\"total_seconds\":{total},\"close_seconds\":{close},\"before_bytes\":{before},\"after_bytes\":{after}}}"
    );
    Ok(())
}
