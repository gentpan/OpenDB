//! Read-only cache capacity diagnosis; not a three-engine performance comparison.
use opendb::{ColumnSnapshot, Database, PageStore, QueryOptions, Result, Value};
use std::time::Instant;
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
    let path = std::env::args().nth(1).expect("existing database copy");
    let mut db = Database::open(&path)?;
    let table = db
        .tables()
        .find(|t| t.schema.name == "events")
        .unwrap()
        .clone();
    let snapshot = table.column_snapshot.unwrap();
    let snapshot = ColumnSnapshot {
        root: snapshot.root,
        table_id: table.id,
        revision: snapshot.revision,
    };
    let entries = snapshot.references(&mut Read(&mut db))?;
    let mut decoded = 0;
    let mut compact = 0;
    let mut columns = vec![0; table.schema.columns.len()];
    for entry in &entries {
        let batch = entry.segment.load(&mut Read(&mut db))?;
        decoded += batch.retained_bytes();
        let cached = batch.cache_compacted()?;
        compact += cached.retained_bytes() + 256;
        for (i, c) in cached.columns().iter().enumerate() {
            columns[i] += c.retained_bytes();
        }
    }
    println!(
        "{{\"kind\":\"single-engine diagnostic\",\"segments\":{},\"decoded_charge\":{decoded},\"compact_charge\":{compact},\"column_charge\":{columns:?}}}",
        entries.len()
    );
    db.close()?;
    for budget in [64, 128] {
        let mut db = Database::open(&path)?;
        db.set_column_cache_budget(budget * 1024 * 1024);
        let queries = [
            ("SELECT COUNT(DISTINCT visitor_id) FROM events", vec![]),
            (
                "SELECT COUNT(*),COUNT(DISTINCT visitor_id),SUM(duration_ms) FROM events WHERE website=? AND event_ts>=? AND event_ts<?",
                vec![
                    Value::Integer(0),
                    Value::Integer(1761955200000 + 5 * 86400000 + 1800000),
                    Value::Integer(1761955200000 + 7 * 86400000 + 1800000),
                ],
            ),
        ];
        for round in 0..4 {
            for (q, (sql, args)) in queries.iter().enumerate() {
                let stmt = db.prepare(sql)?;
                let start = Instant::now();
                let rows = db.execute_prepared_with_options(
                    &stmt,
                    args,
                    QueryOptions {
                        memory_budget: 64 * 1024 * 1024,
                        ..Default::default()
                    },
                )?;
                std::hint::black_box(rows);
                println!(
                    "{{\"budget_mib\":{budget},\"round\":{round},\"query\":{q},\"seconds\":{}}}",
                    start.elapsed().as_secs_f64()
                );
            }
        }
        db.close()?;
    }
    Ok(())
}
