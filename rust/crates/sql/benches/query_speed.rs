//! Prepared SQL over a captured partition, including opening and draining the Arrow cursor.
//! Run with `cargo bench --locked -p rtdb-sql --bench query_speed`.
//! Optional arguments after `--` are the row count, comma-separated cases and sample count.
//! Choose 10,000, 100,000 or 1,000,000 rows. The default insert batch holds up to 100,000 rows.
//! Add `--updates` to replace a tenth of the accounts or `--chunked` to commit every 1,000 inserts.
//! Use `--persisted` for Arrow files in an in-memory object store. Updates remain live above them.
//! Use `--indexed` to persist each trie with the native run index and physical IID blocks.
//! `--cold` opens a fresh buffer pool on those files before each sample, outside the timer.
//! `--prepare` includes parsing, planning and releasing a new prepared statement in each sample.
//! `--io` reports total transfers, bytes, page decodes and decoded hits across the timed samples.
//! The in-memory key lease clock stays at the snapshot cut throughout the benchmark.
//! CPU measures the calling thread only. Wall time includes work the query awaits on other threads.
use std::{collections::BTreeMap, hint::black_box, sync::Arc, time::Instant};

use rtdb_budget::memory::MemoryBudget;
use rtdb_domain::scope::ScopeFilter;
use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer, snapshot::Snapshot};
use rtdb_format::trie::TrieConfig;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::PrepareOptions;
use rtdb_storage_encoding::{
    id::TableRef,
    ordered::StructFields,
    position::{TransactionKey, TxId},
    value::Value,
};
use rtdb_unit_store::{
    cache::{BufferPool, ReadIo},
    unit_store::UnitStore,
};
use rtdb_value::{error::Result, time::Interval, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

fn balance(id: i64, rows: i64) -> i64 {
    id * 7919 % rows
}
// Use the same permutation as the point stream so the batch crosses the live update boundary at every scale.
fn probe_ids(rows: i64) -> impl Iterator<Item = i64> {
    (0..128).map(move |i| balance(i, rows))
}
fn region(id: i64) -> Value {
    Value::Utf8(format!("region-{}", id % 10))
}

struct Fixture {
    snapshot: Snapshot,
    store: Option<Arc<UnitStore>>,
    memory: Arc<MemoryBudget>,
    inserted_at: Timestamp,
    replaced: i64,
}

async fn fixture(
    rows: i64,
    updates: bool,
    chunked: bool,
    pages: Option<rtdb_query::test_storage::Pages>,
) -> Result<Fixture> {
    let memory = MemoryBudget::new(2 << 30);
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys())?;
    let table = TableRef::new("public", "accounts");
    let replaced = if updates { rows / 10 } else { 0 };
    let chunk = if chunked { 1000 } else { rows.min(100_000) };
    let store = pages.map(|_| rtdb_query::test_storage::fixed_lease_writer());
    let inserts = (0..rows).step_by(chunk as usize).map(|start| start..start + chunk);
    let corrections = (replaced > 0).then_some(0..replaced);
    for (commit, ids) in inserts.chain(corrections).enumerate() {
        let version = commit as i64 + 1;
        let tx = TransactionKey {
            tx_id: TxId(version),
            system_time: Timestamp(1000 + version),
        };
        let mut write = TransactionBuffer::new(state.value().snapshot(), tx, Arc::clone(&memory))?;
        for id in ids {
            let amount = if version <= rows / chunk && id < replaced {
                -1
            } else {
                balance(id, rows)
            };
            write.put_ref(
                &table,
                StructFields::from([
                    ("_id".into(), Value::I64(id)),
                    ("balance".into(), Value::I64(amount)),
                    ("region".into(), region(id)),
                ]),
                Interval::ALL,
            )?;
        }
        state.apply(&write.stage()?)?;
        if version == rows / chunk
            && let (Some(store), Some(pages)) = (&store, pages)
        {
            rtdb_query::test_storage::persist(&state, store, pages, false).await;
        }
    }
    Ok(Fixture {
        snapshot: state.value().snapshot(),
        store,
        memory,
        inserted_at: Timestamp(1000 + rows / chunk),
        replaced,
    })
}

struct Reader {
    context: Arc<QueryContext>,
    io: Option<Arc<ReadIo>>,
}

impl Fixture {
    fn open(&self, measure_io: bool) -> Result<Reader> {
        let clock = rtdb_effects::system::monotonic();
        let pool = match &self.store {
            Some(store) => BufferPool::new(Arc::clone(store), 256 << 20, clock),
            None => BufferPool::in_memory(16 << 20, clock),
        };
        let (pool, io) = if measure_io {
            let (pool, io) = pool.observe_io();
            (pool, Some(io))
        } else {
            (Arc::new(pool), None)
        };
        let database = DatabaseSnapshot::from_read(
            rtdb_fold_persisted::read::over_bare_snapshot(self.snapshot.clone()),
            pool,
            rtdb_query::open_source,
        );
        let catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), database)]))?;
        let context = QueryContext::new(
            catalog,
            Arc::clone(&self.memory),
            Timestamp(self.inserted_at.0 + 2),
            "UTC",
            ScopeFilter::Database,
            QueryOptions::default(),
            &CancellationToken::new(),
        )?;
        Ok(Reader { context, io })
    }
}

impl Reader {
    fn counts(&self) -> [u64; 4] {
        self.io.as_ref().map_or([0; 4], |io| {
            [
                io.transfers(),
                io.transferred_bytes(),
                io.page_decodes(),
                io.decoded_hits(),
            ]
        })
    }
}

fn prepare(context: &QueryContext, sql: &str) -> Result<PreparedQuery> {
    let statement = rtdb_sql::prepare_in(
        sql,
        &rtdb_xtql::Xtql,
        &context.catalog,
        &PrepareOptions::default(),
        &context.memory,
    )?;
    PreparedQuery::from_prepared_in(statement, &context.catalog, &context.memory)
}

async fn run(
    context: &Arc<QueryContext>,
    query: &PreparedQuery,
    parameters: Vec<Value>,
    mut capture: Option<&mut Vec<Vec<Value>>>,
) -> Result<usize> {
    let mut cursor = query.execute_columns(Arc::clone(context), parameters).await?;
    let mut rows = 0;
    while let Some(batch) = cursor.next_batch().await? {
        let batch = black_box(batch.as_record_batch());
        rows += batch.num_rows();
        if let Some(output) = capture.as_mut() {
            for row in 0..batch.num_rows() {
                output.push(
                    batch
                        .schema_ref()
                        .fields()
                        .iter()
                        .zip(batch.columns())
                        .map(|(field, array)| rtdb_columnar::read_value(field, array.as_ref(), row))
                        .collect::<Result<_>>()?,
                );
            }
        }
    }
    Ok(rows)
}

// Check values during warmup, outside the measured samples. Balances permute the IDs.
fn validate(name: &str, rows: &[Vec<Value>], scale: i64, lookup: i64, replaced: i64) {
    use Value::I64;
    let mut seen = std::collections::BTreeSet::new();
    for (index, row) in rows.iter().enumerate() {
        let i = index as i64;
        match (name, row.as_slice()) {
            ("point", [I64(id), label, I64(amount)]) => {
                assert_eq!((*id, *amount), (lookup, balance(lookup, scale)));
                assert_eq!(*label, region(lookup));
            }
            ("count" | "join", [I64(n)]) => assert_eq!(*n, scale),
            ("sum" | "valid" | "join_sum", [I64(n)]) => assert_eq!(*n, scale * (scale - 1) / 2),
            ("asof", [I64(n), I64(sum)]) => {
                assert_eq!(*n, scale);
                assert_eq!(
                    *sum,
                    (replaced..scale).map(|id| balance(id, scale)).sum::<i64>() - replaced
                );
            }
            ("history", [I64(n), I64(sum)]) => {
                assert_eq!(*n, scale + replaced);
                assert_eq!(*sum, scale * (scale - 1) / 2 - replaced);
            }
            ("join_ids", [I64(n)]) => assert_eq!(
                *n,
                probe_ids(scale)
                    .map(|id| balance(balance(id, scale), scale))
                    .sum::<i64>()
            ),
            ("join_dup", [I64(n)]) => assert_eq!(*n, 2 * scale),
            ("group", [label, I64(n), I64(sum)]) => {
                let id = (0..10).find(|&id| region(id) == *label).unwrap();
                assert!(seen.insert(id));
                assert_eq!(*n, scale / 10);
                assert_eq!(*sum, (id..scale).step_by(10).map(|id| balance(id, scale)).sum::<i64>());
            }
            ("sort", [I64(id), label, I64(amount)]) => {
                assert_eq!(*label, region(*id));
                assert_eq!((*amount, balance(*id, scale)), (i, i));
            }
            ("window", [label, I64(id), I64(rank)]) => {
                assert!(seen.insert(*id));
                assert_eq!(*label, region(*id));
                let amount = balance(*id, scale);
                assert!(amount < 100);
                assert_eq!(*rank, amount / 10 + 1);
            }
            (_, [I64(id), I64(amount)]) => {
                assert!(seen.insert(*id));
                assert_eq!(*amount, balance(*id, scale));
                match name {
                    "range" => assert!((4567..4667).contains(id)),
                    "filter" => assert!((0..1000).contains(amount)),
                    "top" => assert_eq!(*amount, scale - i - 1),
                    "points" => assert!(probe_ids(scale).any(|wanted| wanted == *id)),
                    "limit" => assert!((0..scale).contains(id)),
                    _ => panic!("unexpected case {name}"),
                }
            }
            _ => panic!("unexpected {name} output {row:?}"),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args: Vec<_> = std::env::args().skip(1).collect();
    if !args.iter().any(|arg| arg == "--bench") {
        return Ok(());
    }
    let updates = args.iter().any(|arg| arg == "--updates");
    let chunked = args.iter().any(|arg| arg == "--chunked");
    let cold = args.iter().any(|arg| arg == "--cold");
    let replan = args.iter().any(|arg| arg == "--prepare");
    let measure_io = args.iter().any(|arg| arg == "--io");
    let indexed = args.iter().any(|arg| arg == "--indexed");
    let persisted = cold || indexed || args.iter().any(|arg| arg == "--persisted");
    args.retain(|arg| {
        !matches!(
            arg.as_str(),
            "--bench" | "--updates" | "--chunked" | "--persisted" | "--indexed" | "--cold" | "--prepare" | "--io"
        )
    });
    let scale = args.first().map_or(100_000, |arg| arg.parse::<i64>().unwrap());
    assert!(matches!(scale, 10_000 | 100_000 | 1_000_000));
    use rtdb_query::test_storage::Pages;
    let pages = persisted.then_some(if indexed { Pages::Indexed } else { Pages::Leaves });
    let input = fixture(scale, updates, chunked, pages).await?;
    let shared = input.open(measure_io)?;
    let effects = rtdb_effects::system::effects();
    let cpu_now = || effects.cpu().map(|meter| meter.thread_cpu()).transpose();
    let ids = probe_ids(scale).map(|id| id.to_string()).collect::<Vec<_>>().join(",");
    let points = format!("SELECT _id, balance FROM accounts WHERE _id IN ({ids})");
    let join_ids =
        format!("SELECT SUM(b.balance) FROM accounts a JOIN accounts b ON a.balance = b._id WHERE a._id IN ({ids})");
    let asof = format!(
        "SELECT COUNT(*), SUM(balance) FROM accounts FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.{:06}Z'",
        input.inserted_at.0
    );
    let cases = [
        ("point", "SELECT _id, region, balance FROM accounts WHERE _id = $1", 1),
        ("miss", "SELECT _id, balance FROM accounts WHERE _id = $1", 0),
        ("points", &points, 128),
        ("limit", "SELECT _id, balance FROM accounts LIMIT 10", 10),
        ("count", "SELECT COUNT(*) FROM accounts", 1),
        ("sum", "SELECT SUM(balance) FROM accounts", 1),
        (
            "range",
            "SELECT _id, balance FROM accounts WHERE _id >= 4567 AND _id < 4667",
            100,
        ),
        (
            "filter",
            "SELECT _id, balance FROM accounts WHERE balance BETWEEN 0 AND 999",
            1000,
        ),
        (
            "group",
            "SELECT region, COUNT(*), SUM(balance) FROM accounts GROUP BY region",
            10,
        ),
        (
            "top",
            "SELECT _id, balance FROM accounts ORDER BY balance DESC, _id LIMIT 100",
            100,
        ),
        (
            "sort",
            "SELECT _id, region, balance FROM accounts ORDER BY balance, _id",
            scale as usize,
        ),
        (
            "window",
            "SELECT region, _id, rn FROM (SELECT region, _id, ROW_NUMBER() OVER \
            (PARTITION BY region ORDER BY balance, _id) AS rn FROM accounts) w WHERE rn <= 10",
            100,
        ),
        (
            "join",
            "SELECT COUNT(*) FROM accounts a JOIN accounts b ON a.balance = b._id",
            1,
        ),
        (
            "join_sum",
            "SELECT SUM(b.balance) FROM accounts a JOIN accounts b ON a.balance = b._id",
            1,
        ),
        ("join_ids", &join_ids, 1),
        (
            "join_dup",
            "SELECT COUNT(*) FROM accounts a JOIN accounts b ON a.region = b.region WHERE a._id < 20",
            1,
        ),
        ("valid", "SELECT SUM(balance) FROM accounts FOR ALL VALID_TIME", 1),
        ("asof", &asof, 1),
        (
            "history",
            "SELECT COUNT(*), SUM(balance) FROM accounts FOR ALL SYSTEM_TIME",
            1,
        ),
    ];
    let mut measured = 0;
    for (name, sql, expected) in cases {
        if args
            .get(1)
            .is_some_and(|filter| !filter.split(',').any(|case| case == name))
        {
            continue;
        }
        let prepared = (!replan).then(|| prepare(&shared.context, sql)).transpose()?;
        let samples = args
            .get(2)
            .map_or(if matches!(name, "point" | "miss") { 1000 } else { 31 }, |arg| {
                arg.parse().unwrap()
            });
        assert!(samples > 0);
        let mut times = Vec::with_capacity(samples);
        let mut cpu_times = Vec::with_capacity(samples);
        let mut totals = [0u64; 4];
        measured += 1;
        for i in 0..samples + 4 {
            let fresh = cold.then(|| input.open(measure_io)).transpose()?;
            let reader = fresh.as_ref().unwrap_or(&shared);
            let lookup = balance(i as i64, scale);
            let args = match name {
                "point" => vec![Value::I64(lookup)],
                "miss" => vec![Value::I64(scale + i as i64)],
                _ => vec![],
            };
            let mut captured = Vec::new();
            let capture = i == 0 || (i < 4 && name == "point");
            let before = reader.counts();
            let cpu_start = cpu_now()?;
            let start = Instant::now();
            let rows = {
                let single;
                let query = match &prepared {
                    Some(query) => query,
                    None => {
                        single = prepare(&reader.context, sql)?;
                        &single
                    }
                };
                run(&reader.context, query, args, capture.then_some(&mut captured)).await?
            };
            let elapsed = start.elapsed();
            let cpu_end = cpu_now()?;
            assert_eq!(rows, expected, "{sql}");
            if capture {
                validate(name, &captured, scale, lookup, input.replaced);
            }
            if i >= 4 {
                for ((total, start), end) in totals.iter_mut().zip(before).zip(reader.counts()) {
                    *total += end - start;
                }
                times.push(elapsed);
                if let (Some(begin), Some(end)) = (cpu_start, cpu_end) {
                    cpu_times.push(end.saturating_sub(begin));
                }
            }
        }
        times.sort_unstable();
        cpu_times.sort_unstable();
        let cpu = cpu_times
            .get(samples / 2)
            .map_or_else(|| "n/a".to_string(), |t| format!("{:10.1} us", t.as_secs_f64() * 1e6));
        let mode = if cold { " cold=true" } else { "" };
        let index = if indexed { " indexed=true" } else { "" };
        let prepare = if replan { " prepare=true" } else { "" };
        let io = if measure_io {
            let [transfers, bytes, decodes, hits] = totals;
            format!(" transfers={transfers} bytes={bytes} decodes={decodes} hits={hits}")
        } else {
            String::new()
        };
        println!(
            "{scale:6} rows  updates={updates} chunked={chunked} persisted={persisted}  {name:8}  n={samples:4}  p50={:10.1} us  p95={:10.1} us  cpu50={cpu}{mode}{index}{prepare}{io}",
            times[samples / 2].as_secs_f64() * 1e6,
            times[(samples * 95).div_ceil(100) - 1].as_secs_f64() * 1e6
        );
    }
    assert!(measured > 0, "no matching benchmark");
    Ok(())
}
