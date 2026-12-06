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
    let probe_start = Instant::now();
    let probe = db.execute("SELECT country,COUNT(*) FROM events GROUP BY country", &[])?;
    let (conversion, validation, access_path) =
        if matches!(probe.access_path, Some(AccessPath::Analytics { .. })) {
            (0.0, probe_start.elapsed().as_secs_f64(), "analytics")
        } else {
            let start = Instant::now();
            db.refresh_column_snapshot("events")?;
            let conversion = start.elapsed().as_secs_f64();
            let start = Instant::now();
            let result = db.execute("SELECT country,COUNT(*) FROM events GROUP BY country", &[])?;
            if !matches!(
                result.access_path,
                Some(AccessPath::ColumnSnapshot { .. } | AccessPath::Analytics { .. })
            ) {
                return Err(Error::Invalid("column snapshot was not selected".into()));
            }
            (conversion, start.elapsed().as_secs_f64(), "column_snapshot")
        };
    let start = Instant::now();
    db.close()?;
    let close = start.elapsed().as_secs_f64();
    let total = pipeline.elapsed().as_secs_f64();
    let after = std::fs::metadata(path)?.len();
    println!(
        "{{\"engine\":\"OpenDB\",\"mode\":\"snapshot_conversion\",\"access_path\":\"{access_path}\",\"open_seconds\":{open},\"snapshot_seconds\":{conversion},\"validation_seconds\":{validation},\"total_seconds\":{total},\"close_seconds\":{close},\"before_bytes\":{before},\"after_bytes\":{after}}}"
    );
    Ok(())
}
