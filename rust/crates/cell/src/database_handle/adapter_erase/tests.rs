#[allow(unused_imports)]
use std::{collections::BTreeSet, sync::{Arc, atomic::Ordering}};

#[allow(unused_imports)]
use rtdb_erasure::Collector;
#[allow(unused_imports)]
use rtdb_store::{ObjectRead, ObjectStore as _};
#[allow(unused_imports)]
use rtdb_testkit::memory_store::MemoryStore;
#[allow(unused_imports)]
use rtdb_tx::transact::{Cell as TxCell, Op, Receipt, Row, Transact, Window};
#[allow(unused_imports)]
use rtdb_unit_store::keyrings::UnitKeyrings;
#[allow(unused_imports)]
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    id::{EntityId, TableRef},
    ordered::StructFields,
    timestamp::Timestamp,
    value::Value,
};
use rtdb_writer::WriterHandle;
use uuid::Uuid;

use super::{EraseRecall, erase_rows, never_committed, recall_settled, record_attempt};
use crate::erasure_storage;

mod test_support {
    rtdb_testkit::writer_cell_fixture!(
        rtdb_testkit::log_cell::LogCell,
        || crate::DomainCollection(rtdb_erasure::ByReachability::without_retirement())
    );
}
#[allow(unused_imports)]
use test_support::{Cell, CHILD, DATABASE, OTHER, SIBLING};

rtdb_testkit::writer_case_helpers!();

mod cases;
mod source;
mod suspension;

#[tokio::test]
async fn database_handle_routes_adapter_erase_through_cell_boundary_and_bridge() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&writer, 1, b"subject").await;
    writer.transact(erasable(2)).await.unwrap();
    let handle = crate::database_handle::DatabaseHandle::open(writer);
    let erased = handle.erase_rows(adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert_eq!(erased.resolved, 1);
    let recalled = recall_settled(
        cell.storage.store().as_ref(),
        cell.storage.domain_name(),
        DATABASE,
        &adapter_erase(9, IssuerAndDescendants),
    ).await.unwrap();
    assert_eq!(recalled, EraseRecall::Settled(erased));
}
