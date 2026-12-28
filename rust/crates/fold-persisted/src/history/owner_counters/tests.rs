use rtdb_typed_model::owner_counter::Key;
use rtdb_storage_encoding::coord::DatabaseId;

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

const ACTOR: CounterActor = CounterActor::new([7; 32]);

fn adds(adds: Vec<Add>) -> OwnerCounterEdit {
    adds_of(ACTOR, adds)
}

fn adds_of(actor: CounterActor, adds: Vec<Add>) -> OwnerCounterEdit {
    OwnerCounterEdit {
        tenure: TENURE,
        decision: CounterDecision::Add { actor, adds },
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
fn a_head_restore_rewinds_counters_to_the_selected_version() -> Result<()> {
    use crate::history::restore::Restore;
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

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

        scope_change: None,
        previous_marker: None,
    };

    let restored = head.restored(restore)?;
    let page = restored.owner_counter_page(TENURE, Version(3), Timestamp(20), Timestamp(20), None);
    assert_eq!(page.counters.len(), 1);
    assert_eq!(page.counters[0].address.key, add(1, 8).key);
    assert_eq!(page.counters[0].revision, Version(1));
    assert_eq!(page.counters[0].amount, 8);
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
    let section = rtdb_storage_encoding::schema::Framed::encode(&retirement)
        .unwrap();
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

#[test]
fn an_actor_neither_raises_nor_blocks_the_counter_of_another() -> Result<()> {
    let stranger = CounterActor::new([8; 32]);
    let other_close = Add {
        close_at_micros: 30,
        ..add(1, 100)
    };
    let mut counters = OwnerCounterSnapshot::default();
    counters.fold(&adds_of(stranger, vec![other_close]), Timestamp(4), Version(1))?;
    counters.fold(&adds(vec![add(1, 3)]), Timestamp(5), Version(2))?;
    counters.fold(&adds(vec![add(1, 5)]), Timestamp(6), Version(3))?;
    let counters = OwnerCounterSnapshot::try_decode(&counters.encode()?)?;
    let page = counters.page(TENURE, Version(3), Timestamp(30), Timestamp(30), None);
    let amounts: Vec<_> = page
        .counters
        .iter()
        .map(|counter| (counter.address.actor, counter.amount))
        .collect();
    assert_eq!(amounts, [(ACTOR, 8), (stranger, 100)]);
    Ok(())
}

#[test]
fn a_counter_requires_the_whole_tenure_and_preserves_owner_zero() {
    use prost::Message;
    use crate::proto::OwnerCounterEdit as Wire;

    let mut edit = adds(vec![add(1, 3)]);
    edit.tenure = Tenure { database: DatabaseId([0xff; 16]), owner: 0, epoch: u64::MAX };
    let encoded = edit.encode().unwrap();
    assert_eq!(OwnerCounterEdit::try_decode(&encoded).unwrap(), edit);
    let mut wire = Wire::decode(encoded.as_slice()).unwrap();
    let tenure = wire.tenure.take().unwrap();
    assert!(OwnerCounterEdit::try_decode(&wire.encode_to_vec()).is_err());
    for bad in [
        rtdb_tx_contract::fold::CounterTenure { owner: None, ..tenure.clone() },
        rtdb_tx_contract::fold::CounterTenure { epoch: 0, ..tenure.clone() },
        rtdb_tx_contract::fold::CounterTenure { database: vec![0xff; 15], ..tenure.clone() },
        rtdb_tx_contract::fold::CounterTenure { database: vec![0xff; 17], ..tenure },
    ] {
        wire.tenure = Some(bad);
        assert!(OwnerCounterEdit::try_decode(&wire.encode_to_vec()).is_err());
    }
}

#[test]
fn settlements_keep_every_action_and_require_positive_retirement() {
    use rtdb_tx_contract::fold::owner_counter_settlement::Outcome as Wire;

    let address = Address { tenure: TENURE, actor: ACTOR, key: add(1, 3).key };
    for outcome in [
        Outcome::Retire,
        Outcome::Retry { delay_micros: MAX_RETRY_DELAY_MICROS, attempt: u32::MAX },
        Outcome::Park { cause: "déjà livré".into() },
    ] {
        let settlement = Settlement { serving_owner: 0, address: address.clone(), revision: Version(u64::MAX), outcome };
        let edit = settle(address.clone(), settlement.revision, settlement.outcome.clone());
        assert_eq!(OwnerCounterEdit::try_decode(&edit.encode().unwrap()).unwrap(), edit);
        let mut wire = encode_owner_counter_settlement(&settlement);
        assert_eq!(decode_owner_counter_settlement(wire.clone()).unwrap(), settlement);
        wire.outcome = Some(Wire::Retire(false));
        assert!(decode_owner_counter_settlement(wire.clone()).is_err());
        wire.outcome = None;
        assert!(decode_owner_counter_settlement(wire).is_err());
    }
}

#[test]
fn edit_envelopes_keep_every_add_or_a_single_witnessed_settlement() {
    use prost::Message;
    use crate::proto::OwnerCounterEdit as Wire;

    let batch = adds(vec![add(1, 3), add(2, 1), add(1, 3)]);
    let address = Address { tenure: TENURE, actor: ACTOR, key: add(1, 3).key };
    let retirement = settle(address, Version(1), Outcome::Retire);
    for edit in [&batch, &retirement] {
        assert_eq!(&OwnerCounterEdit::try_decode(&edit.encode().unwrap()).unwrap(), edit);
    }
    let mut wire = Wire::decode(retirement.encode().unwrap().as_slice()).unwrap();
    wire.adds = Wire::decode(batch.encode().unwrap().as_slice()).unwrap().adds;
    assert!(OwnerCounterEdit::try_decode(&wire.encode_to_vec()).is_err());
    wire.adds.clear();
    wire.witnessed_lo_micros = None;
    assert!(OwnerCounterEdit::try_decode(&wire.encode_to_vec()).is_err());
    assert!(OwnerCounterEdit::try_decode(&adds(vec![]).encode().unwrap()).is_err());
}

#[test]
fn a_counter_without_an_actor_does_not_decode() {
    let edit = adds(vec![add(1, 3)]);
    let mut wire = <crate::proto::OwnerCounterEdit as prost::Message>::decode(edit.encode().unwrap().as_slice()).unwrap();
    wire.actor = None;
    assert!(OwnerCounterEdit::try_decode(&prost::Message::encode_to_vec(&wire)).is_err());

    let mut counters = OwnerCounterSnapshot::default();
    counters.fold(&edit, Timestamp(4), Version(1)).unwrap();
    let mut wire = <crate::proto::OwnerCounterSnapshot as prost::Message>::decode(counters.encode().unwrap().as_slice()).unwrap();
    wire.counters[0].address.as_mut().unwrap().actor.clear();
    assert!(OwnerCounterSnapshot::try_decode(&prost::Message::encode_to_vec(&wire)).is_err());
}

#[test]
fn a_full_quota_refuses_a_new_counter_of_its_actor_alone() -> Result<()> {
    let scoped = |scope: usize| Add {
        key: Key {
            window_end_micros: 10,
            scope: scope.to_be_bytes().to_vec(),
        },
        ..add(0, 1)
    };
    let head = DbHead::genesis(TENURE.database.0).advance(rtdb_storage_encoding::coord::TimedCut {
        basis: rtdb_storage_encoding::coord::Cut::new(TENURE.database.0, 1),
        system_time: Timestamp(4),
    })?;
    let every = adds((0..MAX_ACTOR_COUNTERS).map(scoped).collect());
    head.require_owner_counter_room(&every)?;
    let full = head.with_owner_counter_edit(&every)?;
    let new = vec![scoped(MAX_ACTOR_COUNTERS)];
    let refused = full.require_owner_counter_room(&adds(new.clone())).unwrap_err();
    assert!(refused.is(&Kind::Busy(BusyKind::Busy)));
    full.require_owner_counter_room(&adds(vec![scoped(0)]))?;
    full.require_owner_counter_room(&adds_of(CounterActor::new([8; 32]), new.clone()))?;

    let page = full.owner_counter_page(TENURE, Version(1), Timestamp(21), Timestamp(30), None);
    let first = &page.counters[0];
    let settled = full
        .advance(rtdb_storage_encoding::coord::TimedCut {
            basis: rtdb_storage_encoding::coord::Cut::new(TENURE.database.0, 2),
            system_time: Timestamp(22),
        })?
        .with_owner_counter_edit(&settle(first.address.clone(), first.revision, Outcome::Retire))?;
    settled.require_owner_counter_room(&adds(new))
}

/// A caller asks for a retry thousands of years ahead, and the database changes its writer. Nobody would settle the counter in
/// time, so the next tenure may end it at once. The tenure that asked for the retry waits for it, and so does another retry.
#[test]
fn a_far_retry_keeps_no_counter_owed_under_the_next_tenure() -> Result<()> {
    let mut counters = OwnerCounterSnapshot::default();
    counters.fold(&adds(vec![add(1, 3)]), Timestamp(4), Version(1))?;
    let address = Address { tenure: TENURE, actor: ACTOR, key: add(1, 3).key };
    let far = settle(address.clone(), Version(1), Outcome::Retry { delay_micros: 1 << 60, attempt: 1 });
    assert!(DbHead::require_owner_counter_retry_bound(&far).is_err(), "a decision refuses it");
    let bound = settle(address.clone(), Version(1), Outcome::Retry { delay_micros: MAX_RETRY_DELAY_MICROS, attempt: 1 });
    DbHead::require_owner_counter_retry_bound(&bound)?;
    counters.fold(&far, Timestamp(21), Version(2))?;

    let later = |mut edit: OwnerCounterEdit| {
        edit.tenure.epoch += 1;
        edit
    };
    let settled = |outcome| settle(address.clone(), Version(2), outcome);
    assert!(counters.plan(&settled(Outcome::Retire), Timestamp(22)).is_err(), "the retry of this tenure is still to come");
    assert!(counters.plan(&later(settled(Outcome::Retry { delay_micros: 1, attempt: 2 })), Timestamp(22)).is_err());
    counters.plan(&later(settled(Outcome::Park { cause: "Unpriced".into() })), Timestamp(22))?;
    counters.fold(&later(settled(Outcome::Retire)), Timestamp(22), Version(3))?;
    assert!(counters.0.pending.is_empty(), "nothing is owed");
    Ok(())
}
