//! The writer lifecycle over the scoped log: wake, park, failover, unmaterialized forks, loss successors and stops.

use rtdb_fold_persisted::durable_roots::ForkCut;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_value::error::AnomalyCategory;

use super::*;

mod stops;

#[tokio::test]
async fn park_cold_and_wake_preserves_rows_and_receipts() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let mut receipts = Vec::new();
    for row in 1..=3_u8 {
        cell.at(i64::from(row) * 1_000_000);
        receipts.push(writer.apply_transaction(&put(row, i64::from(row), "parked")).await.unwrap());
    }
    writer.seat_lifecycle().park_cold().await.unwrap();
    drop(writer);

    assert!(matches!(cell.logs.state(DATABASE).await.unwrap(), rtdb_log::State::Parked { .. }));

    let mut woken = cell.writer(DATABASE, 2).await;
    assert_eq!(visible_docs(&woken).await, 3);
    for committed in &receipts {
        let recorded = woken.writes().tx_status(&committed.key).await.unwrap();
        assert_eq!((&recorded.basis, &recorded.system_time, &recorded.outcome), (&committed.basis, &committed.system_time, &committed.outcome));
    }
    cell.at(4_000_000);
    woken.apply_transaction(&put(4, 4, "woken")).await.unwrap();
    assert_eq!(visible_docs(&woken).await, 4);
}

#[tokio::test]
async fn failover_replays_unflushed_committed_writes_and_fences_previous_writer() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    cell.at(1_000_000);
    let rooted = first.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    cell.at(2_000_000);
    let unflushed = first.apply_transaction(&put(2, 2, "unflushed")).await.unwrap();

    // Another node takes over while the first writer still holds its handle.
    let mut second = cell.writer(DATABASE, 2).await;
    assert_eq!(visible_docs(&second).await, 2);
    for committed in [&rooted, &unflushed] {
        let recorded = second.writes().tx_status(&committed.key).await.unwrap();
        assert_eq!((&recorded.basis, &recorded.system_time, &recorded.outcome), (&committed.basis, &committed.system_time, &committed.outcome));
    }

    cell.at(3_000_000);
    let refused = first.apply_transaction(&put(3, 3, "stale")).await.unwrap_err();
    assert_ne!(refused.category(), AnomalyCategory::Incorrect, "a deposed writer does not commit");
    second.apply_transaction(&put(4, 4, "live")).await.unwrap();
    assert_eq!(visible_docs(&second).await, 3);
}

#[tokio::test]
async fn an_unmaterialized_chain_can_fork_past_eight_and_keeps_its_depth_across_park() {
    let cell = Cell::new();
    let ids: Vec<Uuid> = (0..10_u128).map(|i| Uuid::from_u128(0x9000 + i)).collect();
    cell.create(ids[0]).await;
    let mut parent = cell.writer(ids[0], 1).await;
    cell.at(1_000_000);
    parent.apply_transaction(&put(1, 1, "lineage")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    let mut previous = parent;

    for depth in 1..ids.len() {
        let child = ids[depth];
        let basis = previous.forks().fork_root(child, ForkFrom::Head).await.unwrap();
        let birth = previous.forks().shared_birth(
            child, &basis, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
            rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()
                .over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
        ).await.unwrap();
        cell.logs.bear(child, &birth).await.unwrap();
        previous.seat_lifecycle().park_cold().await.unwrap();
        drop(previous);
        let mut next = cell.writer(child, 1).await;
        assert_eq!(next.state().transactions.head().meta.fork_depth(), depth as u32);
        assert_eq!(visible_docs(&next).await, 1);
        next.seat_lifecycle().park_cold().await.unwrap();
        drop(next);
        previous = cell.writer(child, 2).await;
        assert_eq!(previous.state().transactions.head().meta.fork_depth(), depth as u32);
    }
}

#[tokio::test]
async fn a_loss_successor_keeps_its_inherited_floor_after_prefix_disposal() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    cell.at(1_000_000);
    let kept = parent.apply_transaction(&put(1, 1, "survived")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    let published = parent.flush_read().job_root().expect("flushed root");
    let (at, root) = (published.through, published.digest);
    drop(parent);

    let lost = cell.logs.declare_loss(DATABASE, CHILD).await.unwrap();
    cell.logs.bear_fork(
        CHILD, DATABASE, at, root,
        ForkCut::DeclaredLoss { lost: DATABASE, inherited: None },
        rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
    ).await.unwrap();
    cell.logs.record_loss(lost).await.unwrap();

    let mut successor = cell.writer(CHILD, 2).await;
    assert_eq!(visible_docs(&successor).await, 1);
    let recorded = successor.writes().tx_status(&kept.key).await.unwrap();
    assert_eq!(recorded.basis, kept.basis);
    cell.at(2_000_000);
    successor.apply_transaction(&put(2, 2, "continued")).await.unwrap();
    successor.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert_eq!(visible_docs(&successor).await, 2);
}

#[tokio::test]
async fn a_keyed_retry_answers_after_flush_and_failover() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    cell.at(1_000_000);
    let committed = first.apply_transaction(&put(7, 7, "idempotent")).await.unwrap();
    first.flush_writer().flush().await.unwrap().expect("live rows are due");
    drop(first);

    let mut second = cell.writer(DATABASE, 2).await;
    let retried = second.apply_transaction(&put(7, 7, "idempotent")).await.unwrap();
    assert_eq!(retried.basis, committed.basis);
    assert_eq!(retried.system_time, committed.system_time);
    assert_eq!(visible_docs(&second).await, 1);
}
