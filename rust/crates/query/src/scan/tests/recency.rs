
use rtdb_store::ObjectStore as _;
use super::{ScanCursor, absorbed_fixture_snapshot, descriptor_scan, live_table_with_values};
use rtdb_columnar::BatchCursor;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{event::StoredOperation, batch::build_event_batch, ipc::write_file, metadata::MetadataBuilder};
use rtdb_columnar::object_keys::TrieKey;
use rtdb_fold_persisted::catalog::CatalogTrie;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_plan::{Expr, TemporalFilter};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::object_store::ObjectStore;
use rtdb_value::{time::Interval, error::Result, ordered::StructFields, logical::TimeUnit, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value};

fn at(micros: i64) -> Expr {
    Expr::Literal(Value::Timestamp {
        value: micros,
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
}

#[tokio::test]
async fn recency_at_cut_keeps_the_compacted_historical_winner() -> Result<()> {
    let (state, table, mut events) = live_table_with_values([Value::I64(1)]);
    let mut historical = events.pop().unwrap();
    let superseded = Timestamp(86_400_000_000);
    historical.valid_time = Interval::from_micros(0, superseded.0 + 300)?;
    let current = rtdb_format::event::StoredEvent {
        system_from: superseded,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(1)),
            ("v".into(), Value::I64(2)),
        ])),
        ..historical.clone()
    };
    let mut tx = TransactionBuffer::new(
        state.snapshot(),
        TransactionKey {
            tx_id: TxId(1),
            system_time: superseded,
        },
        MemoryBudget::new(1 << 20),
    )?;
    tx.append(table.clone(), current.clone())?;
    state.apply(&tx.stage()?)?;

    let head = state.value();
    let slug = &head.table_catalog().entry(&table).unwrap().slug;
    let fields = head.live().tables()[&table].column_types();
    let store = Arc::new(MemoryStore::default());
    let mut tries = Vec::new();
    for (name, event) in [("l01-r19700102-b00", &historical), ("l01-rc-b00", &current)] {
        let trie: TrieKey = name.parse()?;
        let page = build_event_batch(std::slice::from_ref(event), Some(fields.clone()), None)?;
        let data = write_file(page.schema_ref(), std::slice::from_ref(&page))?;
        let mut builder = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
        builder.write_leaf(&page)?;
        let (metadata, summary) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
        store
            .put(
                &ObjectKey::new(slug.metadata_key(&trie))?,
                metadata.write()?.into(),
            )
            .await?;
        let addition = CatalogTrie::notification(trie.clone(), data.len() as i64, Some(summary))?;
        store
            .put(&ObjectKey::new(slug.data_key(&trie))?, data.into())
            .await?;
        tries.push(addition);
    }
    state.add_tries(&BTreeMap::from([(table.clone(), tries)]), superseded)?;
    let compacted = absorbed_fixture_snapshot(&state);
    assert!(compacted.segments(&table).is_empty());
    assert_eq!(compacted.trie_entries(&table).len(), 2);
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    for (cut, expected) in [(historical.system_from, 1), (superseded, 2)] {
        let snapshot = compacted.clone().with_system_time_cap(Some(cut))?;
        let (mut scan, mut execution, memory) =
            descriptor_scan(snapshot, table.clone(), Arc::clone(&storage));
        let analysis = crate::analysis::AnalysisNode::scan_for_test("xtdb", "public.docs", false, &memory);
        execution.analysis = Some(Arc::clone(&analysis));
        scan.valid_time = TemporalFilter::At(at(superseded.0 + 100));
        scan.system_time = TemporalFilter::At(at(superseded.0 + 200));
        let mut cursor = ScanCursor::open(scan, execution, None).await?;
        let page = cursor.next_batch().await?.unwrap();
        assert_eq!(page.len, 1);
        assert_eq!(page.columns[0].value(0)?, Value::I64(expected));
        assert!(cursor.next_batch().await?.is_none());
        assert_eq!(analysis.scan_counts().files_used, 1);
    }
    Ok(())
}
