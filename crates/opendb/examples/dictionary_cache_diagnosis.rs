//! Dictionary-cache charge and single-process components; not final performance.
use opendb::{
    Aggregate, ColumnSnapshot, Database, Error, HashAggregate, Page, PageStore, QueryOptions,
    Result,
};
use std::{hint::black_box, time::Instant};
struct Read<'a>(&'a mut Database);
impl PageStore for Read<'_> {
    fn read_page(&mut self, id: u64) -> Result<Page> {
        self.0.read_page(id)
    }
    fn write_page(&mut self, _: &Page) -> Result<()> {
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
    let path = std::env::args()
        .nth(1)
        .ok_or_else(|| Error::Invalid("web_cache_diagnosis <snapshot database>".into()))?;
    let mut db = Database::open(path)?;
    let table = db
        .tables()
        .find(|t| t.schema.name == "events")
        .unwrap()
        .clone();
    let published = table.column_snapshot.as_ref().unwrap();
    let snapshot = ColumnSnapshot {
        root: published.root,
        table_id: table.id,
        revision: published.revision,
    };
    let mut cursor = snapshot.cursor();
    let mut retained = 0usize;
    let mut encoded = 0usize;
    let mut compacted_charge = 0usize;
    let mut segments = 0;
    let mut batches = Vec::new();
    let mut charges = Vec::new();
    while let Some(batch) = cursor.next_batch(&mut Read(&mut db))? {
        retained += batch.retained_bytes() + 256;
        let bytes = batch.encode()?.len() + 256;
        encoded += bytes;
        charges.push((batch.retained_bytes() + 256, bytes));
        segments += 1;
        compacted_charge += batch.cache_compacted()?.retained_bytes() + 256;
        batches.push(batch);
    }
    let mut uv = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        let mut agg = HashAggregate::new(
            vec![],
            vec![Aggregate::CountDistinct { column: 2 }],
            64 * 1024 * 1024,
        )?;
        for b in &batches {
            agg.consume(b, None)?;
        }
        black_box(agg.finish()?);
        uv.push(start.elapsed().as_secs_f64());
    }
    drop(batches);
    let mut scan = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        black_box(db.execute_with_options(
            "SELECT COUNT(DISTINCT visitor_id) FROM events",
            &[],
            QueryOptions {
                memory_budget: 64 * 1024 * 1024,
                ..Default::default()
            },
        )?);
        scan.push(start.elapsed().as_secs_f64());
    }
    println!(
        "{{\"kind\":\"single-process component diagnostic\",\"segments\":{segments},\"retained_charge\":{retained},\"canonical_charge\":{encoded},\"compacted_charge\":{compacted_charge},\"uv_seconds\":{uv:?},\"scan_seconds\":{scan:?},\"charges\":{charges:?}}}"
    );
    db.close()
}
