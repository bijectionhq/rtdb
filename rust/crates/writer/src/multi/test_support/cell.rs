use crate::erasure_test::collection::Reclamation;

rtdb_testkit::writer_cell_fixture!(
    crate::log_cell::LogCell,
    crate::erasure_test::adapter_erase::OrderedAdapterErasure,
    crate::erasure_test::collection::ByReachability
);

/// Collects each database the tests name, one at a time, as the events a deployment wires do.
pub async fn collect_all(cell: &Cell) -> crate::erasure_test::collection::Collected {
    let mut collected = crate::erasure_test::collection::Collected::default();
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = Reclamation::over(&cell.storage).collect_db(&cell.logs.observer(db)).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
    }
    collected
}
