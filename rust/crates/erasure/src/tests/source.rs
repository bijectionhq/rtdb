use rtdb_tx::ingest::{IngestBatch, IngestRow, SourceStart, SourceWrite};
use rtdb_tx::transaction_api::settlement::Outcome;

use super::*;

rtdb_testkit::replay_source_fixture!();

#[tokio::test]
async fn a_replay_below_a_predicate_erase_drops_the_rows_it_matched_and_keeps_those_that_arrived_after() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let string = |id: &str| EntityId::String(id.into());
    let rows = vec![
        doc_of(0, string("sa"), "text", "a"),
        doc_of(1, string("sb"), "text", "b"),
        doc_of(2, string("x"), "text", "x"),
    ];
    let erase_s = async |parent: &mut MultiDatabase| {
        parent.apply_transaction(&erasable(8)).await.unwrap();
        let predicate = rtdb_tx::adapter_erase::EraseRows {
            selector: rtdb_tx::adapter_erase::EraseSelector::Predicate(
                rtdb_fold_core::erasure::ErasePredicate::over_keys([(
                    b"s".to_vec(),
                    Some(b"t".to_vec()),
                )])
                .unwrap(),
            ),
            ..adapter_erase(9, IssuerAndDescendants)
        };
        crate::passes::adapter_erase::erase_rows_direct(parent, predicate).await.unwrap();
    };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 2), erase_s, None).await;
    assert_eq!(visible_docs(&child).await, 1);

    let replay = vec![
        doc_of(0, string("sa"), "text", "a"),
        doc_of(1, string("sb"), "text", "b"),
        doc_of(2, string("x"), "text", "x"),
        doc_of(3, string("sc"), "text", "after"),
    ];
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: kafka_ff(None),
            rows: replay,
            quarantine: Vec::new(),
            end: at(0, 3),
        })
        .await
        .unwrap();
    assert_eq!(
        visible_docs(&child).await,
        2,
        "x and the row that arrived after the erase read; sa and sb stay erased"
    );
}
