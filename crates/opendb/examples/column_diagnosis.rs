//! Single-process component diagnostic, not a three-engine performance result.
use opendb::{
    Aggregate, ColumnSnapshot, Compare, Database, Error, HashAggregate, PageStore, Predicate,
    Result, Value,
};
use std::{hint::black_box, path::Path, time::Instant};
struct Read<'a>(&'a mut Database);
impl PageStore for Read<'_> {
    fn read_page(&mut self, id: u64) -> Result<opendb::Page> {
        self.0.read_page(id)
    }
    fn write_page(&mut self, _: &opendb::Page) -> Result<()> {
        unreachable!()
    }
    fn allocate_page(&mut self) -> Result<u64> {
        unreachable!()
    }
    fn sync(&mut self) -> Result<()> {
        unreachable!()
    }
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 2 {
        return Err(Error::Invalid("column_diagnosis <new-file> <rows>".into()));
    }
    let path = Path::new(&args[0]);
    let count: i64 = args[1].parse().map_err(|_| Error::Invalid("rows".into()))?;
    let mut db = Database::create(path)?;
    db.execute("CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,country TEXT,metric BIGINT,month INTEGER NOT NULL)",&[])?;
    for start in (0..count).step_by(1000) {
        let rows = (start..(start + 1000).min(count))
            .map(|id| {
                vec![
                    Value::Integer(id),
                    Value::Integer(id % 5),
                    if id % 11 == 0 {
                        Value::Null
                    } else {
                        Value::Text(["US", "CN", "DE", "UZ"][(id % 4) as usize].into())
                    },
                    if id % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(id % 97)
                    },
                    Value::Integer(id % 12),
                ]
            })
            .collect::<Vec<_>>();
        db.insert_batch("events", &rows)?;
    }
    let start = Instant::now();
    let snapshot = db.refresh_column_snapshot("events")?;
    let construction = start.elapsed().as_secs_f64();
    db.close()?;
    let mut db = Database::open(path)?;
    let start = Instant::now();
    let mut cursor = snapshot.cursor();
    let mut batches = Vec::new();
    while let Some(batch) = cursor.next_batch(&mut Read(&mut db))? {
        batches.push(batch);
    }
    let decode = start.elapsed().as_secs_f64();
    let predicate = Predicate::Compare {
        column: 1,
        op: Compare::Eq,
        value: Value::Integer(2),
    };
    let mut filtering = Vec::new();
    let mut grouping = Vec::new();
    let mut distinct = Vec::new();
    let mut bounds = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        let mut selected = 0;
        for b in &batches {
            selected += opendb_executor::filter(b, Some(&predicate))?.len();
        }
        black_box(selected);
        filtering.push(start.elapsed().as_secs_f64());
        let start = Instant::now();
        let mut agg = HashAggregate::new(
            vec![2],
            vec![
                Aggregate::CountStar,
                Aggregate::Count { column: 3 },
                Aggregate::CountDistinct { column: 3 },
                Aggregate::SumInteger { column: 3 },
            ],
            16 * 1024 * 1024,
        )?;
        for b in &batches {
            agg.consume(b, Some(&predicate))?;
        }
        black_box(agg.finish()?);
        grouping.push(start.elapsed().as_secs_f64());
        let start = Instant::now();
        let mut agg = HashAggregate::new(
            vec![],
            vec![
                Aggregate::CountStar,
                Aggregate::CountDistinct { column: 3 },
                Aggregate::SumInteger { column: 3 },
            ],
            16 * 1024 * 1024,
        )?;
        for b in &batches {
            agg.consume(b, Some(&predicate))?;
        }
        black_box(agg.finish()?);
        distinct.push(start.elapsed().as_secs_f64());
        let start = Instant::now();
        for b in &batches {
            black_box(b.columns()[0].integer_bounds()?);
        }
        bounds.push(start.elapsed().as_secs_f64());
    }
    let sql = "SELECT country,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE website=2 GROUP BY country ORDER BY country NULLS FIRST";
    let mut scans = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        black_box(db.execute(sql, &[])?);
        scans.push(start.elapsed().as_secs_f64());
    }
    db.execute("UPDATE events SET metric=17 WHERE id=2", &[])?;
    let mut overlays = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        black_box(db.execute(sql, &[])?);
        overlays.push(start.elapsed().as_secs_f64());
    }
    let start = Instant::now();
    let refreshed: ColumnSnapshot = db.refresh_column_snapshot("events")?;
    let maintenance = start.elapsed().as_secs_f64();
    black_box(refreshed);
    db.check()?;
    db.close()?;
    println!(
        "{{\"kind\":\"single-process diagnostic only, not final performance evidence\",\"rows\":{count},\"construction_seconds\":{construction},\"uncached_crc_decode_seconds\":{decode},\"filter_seconds\":{filtering:?},\"group_seconds\":{grouping:?},\"distinct_seconds\":{distinct:?},\"bounds_seconds\":{bounds:?},\"sql_group_seconds\":{scans:?},\"overlay_group_seconds\":{overlays:?},\"refresh_one_update_seconds\":{maintenance}}}"
    );
    Ok(())
}
