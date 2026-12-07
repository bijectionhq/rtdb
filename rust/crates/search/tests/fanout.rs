//! How a Format 17 search lookup scales with the number of per-owner search `CowTree` objects read through node Residency.
//! Run with `cargo test --release -p rtdb-search --test fanout -- --ignored --nocapture`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::FundedBatch;
use rtdb_format::{batch::EventBatch, event::PageEvent};
use rtdb_search::{SearchReceipt, SearchSpec, build_packed_search_tree, read_term_postings};
use rtdb_store::ObjectStore as _;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_text::Analyzer;
use rtdb_unit_store::{ObjectStore, cache::BufferPool};
use rtdb_value::{
    id::{EntityId, Iid},
    ordered::OrderedMap,
    time::{EventHeader, EventOp, Interval},
    timestamp::Timestamp,
    value::Value,
};
use tokio_util::sync::CancellationToken;

const DOCUMENTS: usize = 2_000;
const VOCABULARY: usize = 2_000;

fn batch(seed: u64) -> FundedBatch {
    let mut state = seed;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize
    };
    let events: Vec<_> = (0..DOCUMENTS)
        .map(|document| {
            let body: String = (0..20)
                .map(|_| format!("w{}", next() % VOCABULARY))
                .collect::<Vec<_>>()
                .join(" ");
            let header = EventHeader {
                iid: Iid([(document / 8) as u8; 16]),
                system_from: Timestamp(-(document as i64)),
                valid_time: Interval::from(Timestamp(0)),
                op: EventOp::Put,
                position: None,
                commit_position: None,
            };
            let mut fields = OrderedMap::new();
            fields.insert("body".to_owned(), Value::Utf8(body));
            PageEvent::put(header, EntityId::Integer(document as i64), fields)
        })
        .collect();
    FundedBatch::admit_raw(EventBatch::from_events(&events).unwrap().into_record_batch(), &MemoryBudget::new(64 << 20)).unwrap()
}

async fn time_queries(
    store: Arc<dyn ObjectStore>,
    owners: &[(ObjectKey, SearchReceipt)],
    kept: usize,
) -> (Duration, Duration, usize) {
    let pool = Arc::new(BufferPool::new(store, kept, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(64 << 20);
    let mut pass = || async {
        let start = Instant::now();
        let mut matches = 0;
        for (key, receipt) in owners {
            if let Some(root) = &receipt.root
                && let Some((_, postings)) =
                    read_term_postings(&pool, key.clone(), root, 0, "w7", &memory)
                        .await
                        .unwrap()
            {
                matches += postings.len();
            }
        }
        (start.elapsed(), matches)
    };
    let (cold, found) = pass().await;
    let (warm, _) = pass().await;
    (cold, warm, found)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark: run explicitly to see its numbers"]
async fn match_cost_grows_with_the_number_of_search_files() {
    let columns = vec!["body".to_string()];
    let spec = SearchSpec {
        analyzer: Analyzer::Simple,
        history: false,
    }
    .encode();
    let memory = MemoryBudget::new(64 << 20);
    let (sample, _) = build_packed_search_tree(
        &columns,
        &spec,
        Analyzer::Simple,
        &[(0, batch(1))],
        &memory,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    println!(
        "one Format 17 search CowTree of {DOCUMENTS} documents: {} KiB",
        sample.len() / 1024
    );
    for count in [10, 100] {
        let memory_store = Arc::new(MemoryStore::default());
        let mut owners = Vec::with_capacity(count);
        for index in 0..count {
            let key = ObjectKey::new(format!(
                "tables/docs/artefacts/l00-rc-b{index:04}/search/d1/{index:032x}.17"
            ))
            .unwrap();
            let (bytes, receipt) = build_packed_search_tree(
                &columns,
                &spec,
                Analyzer::Simple,
                &[(0, batch(index as u64))],
                &memory,
                &CancellationToken::new(),
            )
            .await
            .unwrap();
            memory_store.put(&key, bytes.into()).await.unwrap();
            owners.push((key, receipt));
        }
        for kept in [256 << 20, 16 << 20] {
            let (cold, warm, found) = time_queries(memory_store.clone(), &owners, kept).await;
            println!(
                "{count:>6} {:>7}M cold={cold:>12.2?} warm={warm:>12.2?} matches={found}",
                kept >> 20
            );
        }
    }
}
