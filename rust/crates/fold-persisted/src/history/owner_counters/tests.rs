use rtdb_typed::owner_counter::Key;
use rtdb_value::coord::DatabaseId;

use super::*;

const TENURE: Tenure = Tenure {
    database: DatabaseId([1; 16]),
    owner: 3,
    epoch: 5,
};

fn add(scope: u8, amount: u64) -> Add {
    Add {
        key: Key {
            window_end_micros: 10,
            scope: vec![scope],
        },
        close_at_micros: 20,
        amount,
    }
}

fn adds(adds: Vec<Add>) -> OwnerCounterEdit {
    OwnerCounterEdit {
        tenure: TENURE,
        decision: CounterDecision::Add(adds),
    }
}

fn settle(address: Address, revision: Version, outcome: Outcome) -> OwnerCounterEdit {
    OwnerCounterEdit {
        tenure: TENURE,
        decision: CounterDecision::Settle {
            settlement: Settlement {
                serving_owner: TENURE.owner,
                address,
                revision,
                outcome,
            },
            witnessed_lo: Timestamp(21),
        },
    }
}

#[test]
fn folds_a_batch_once_and_preserves_every_amount_at_a_restore_cap() {
    let mut counters = OwnerCounterSnapshot::default();
    counters
        .fold(&adds(vec![add(1, 3), add(1, 5)]), Timestamp(4), Version(1))
        .unwrap();
    counters
        .fold(&adds(vec![add(1, 7)]), Timestamp(5), Version(2))
        .unwrap();
    assert!(
        counters
            .page(TENURE, Version(2), Timestamp(19), Timestamp(30), None)
            .counters
            .is_empty()
    );
    assert_eq!(
        counters
            .page(TENURE, Version(2), Timestamp(20), Timestamp(30), None)
            .counters[0]
            .amount,
        15
    );
    let mut counters = OwnerCounterSnapshot::try_decode(&counters.encode().unwrap()).unwrap();
    counters.rewind(Version(1));
    assert_eq!(
        counters
            .page(TENURE, Version(2), Timestamp(20), Timestamp(30), None)
            .counters[0]
            .amount,
        8
    );
    assert!(
        counters
            .fold(&adds(vec![add(2, 1)]), Timestamp(10), Version(3))
            .is_err()
    );
}

#[test]
fn both_head_restore_paths_rewind_counters_to_the_selected_version() -> Result<()> {
    use crate::history::restore::Restore;
    use rtdb_value::coord::{Cut, TimedCut};

    let advance = |head: &DbHead, version, time| {
        head.advance(TimedCut {
            basis: Cut::new(TENURE.database.0, version),
            system_time: Timestamp(time),
        })
    };
    let first = advance(&DbHead::genesis(TENURE.database.0), 1, 4)?
        .with_owner_counter_edit(&adds(vec![add(1, 8)]))?;
    let head = advance(&first, 2, 5)?.with_owner_counter_edit(&adds(vec![add(1, 7), add(2, 3)]))?;
    let restore = Restore {
        position: 1,
        cap: Timestamp(4),
        marker_commit: Some(Timestamp(4 + 1_000)),
        at: 3,
        through: 2,
        root: [9; 32],
        kept: None,
        scope_change: None,
        previous_marker: None,
    };

    for restored in [
        head.restored(restore.clone())?,
        head.restored_global_replica(restore)?,
    ] {
        let page =
            restored.owner_counter_page(TENURE, Version(3), Timestamp(20), Timestamp(20), None);
        assert_eq!(page.counters.len(), 1);
        assert_eq!(page.counters[0].address.key, add(1, 8).key);
        assert_eq!(page.counters[0].revision, Version(1));
        assert_eq!(page.counters[0].amount, 8);
    }
    Ok(())
}

#[test]
fn a_later_deadline_does_not_defer_an_earlier_wake() {
    let mut counters = OwnerCounterSnapshot::default();
    let later = Add {
        close_at_micros: 30,
        ..add(2, 1)
    };
    counters
        .fold(&adds(vec![add(1, 1), later]), Timestamp(4), Version(1))
        .unwrap();
    let early = counters.page(TENURE, Version(1), Timestamp(19), Timestamp(20), None);
    assert_eq!(early.next_due_micros, Some(20));
    let due = counters.page(TENURE, Version(1), Timestamp(20), Timestamp(20), None);
    assert_eq!(due.counters.len(), 1);
    assert_eq!(due.next_due_micros, None);
}

#[test]
fn pages_past_a_parked_counter_and_refuses_stale_settlement_independently() {
    let mut counters = OwnerCounterSnapshot::default();
    let adds = adds((0..=PAGE_SIZE as u8).map(|key| add(key, 1)).collect());
    counters.fold(&adds, Timestamp(4), Version(1)).unwrap();
    let first = counters.page(TENURE, Version(1), Timestamp(20), Timestamp(30), None);
    assert_eq!(first.counters.len(), PAGE_SIZE);
    let a = &first.counters[0];
    let b = &first.counters[1];
    counters
        .fold(
            &settle(
                a.address.clone(),
                a.revision,
                Outcome::Park {
                    cause: "Unpriced".into(),
                },
            ),
            Timestamp(21),
            Version(2),
        )
        .unwrap();
    assert!(
        counters
            .fold(
                &settle(a.address.clone(), a.revision, Outcome::Retire),
                Timestamp(22),
                Version(3)
            )
            .is_err()
    );
    let wrong_revision = counters
        .fold(
            &settle(b.address.clone(), Version(2), Outcome::Retire),
            Timestamp(22),
            Version(3),
        )
        .unwrap_err();
    assert!(wrong_revision.is(&Kind::Incorrect(IncorrectKind::Invalid)));
    let retirement = settle(b.address.clone(), b.revision, Outcome::Retire);
    let section = rtdb_value::schema::Framed::encode(&retirement)
        .unwrap()
        .into_untyped();
    counters
        .fold(
            &section.decode::<OwnerCounterEdit>().unwrap(),
            Timestamp(22),
            Version(3),
        )
        .unwrap();
    assert_eq!(
        counters.0.histories[&b.address].images.last(),
        Some(&(Version(3), Image::Retired))
    );
    let final_page = counters.page(
        TENURE,
        Version(3),
        Timestamp(22),
        Timestamp(30),
        first.next.as_ref(),
    );
    assert_eq!(final_page.counters.len(), 1);
    assert!(final_page.next.is_none());
    assert_eq!(
        counters
            .page(TENURE, Version(3), Timestamp(22), Timestamp(30), None)
            .counters
            .len(),
        PAGE_SIZE - 2
    );
}
