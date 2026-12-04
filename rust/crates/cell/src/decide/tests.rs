use super::*;

use rtdb_logkeeper::log::KeeperId;

fn key(n: u8) -> WriterKey { WriterKey([n; 32]) }

fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

fn root() -> Bytes { Bytes::from_static(b"root") }

fn cold(version: u64) -> Versioned {
    Versioned {
        version: HeadVersion(version),
        head: Head::Cold { root: root(), through: Lsn(3), chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0) },
    }
}

fn ended(successor: Option<(PoolId, DbId)>, lost: bool) -> Versioned {
    Versioned {
        version: HeadVersion(9),
        head: Head::End { end: Lsn(3), root: Some(root()), chain: [0; 32], basis: RootBasis::Empty, successor, lost, last_masking: Lsn(0) },
    }
}

fn pool_b() -> PoolId { PoolId::new("b").expect("pool id") }

fn evidence() -> LossEvidence {
    LossEvidence { keepers: vec![1, 2], terminated: vec!["i-1".into()], statement: "terminated".into(), confirmed: true }
}

#[test]
fn a_parked_head_is_acted_on_at_its_version_and_root() {
    assert_eq!(place(&cold(4), key(1)), Place::Parked { version: HeadVersion(4), root: root() });
}

#[test]
fn only_a_moved_end_names_the_pool_it_went_to() {
    let moved = ended(Some((pool_b(), db_id(db(1)))), false);
    assert_eq!(place(&moved, key(1)), Place::Ended { moved: Some(Pool::new("b")) });
    assert_eq!(place(&ended(Some((pool_b(), db_id(db(2)))), true), key(1)), Place::Ended { moved: None }, "a declared loss is not a move");
    assert_eq!(place(&ended(None, false), key(1)), Place::Ended { moved: None });
}

#[test]
fn a_wake_answers_without_sealing_when_another_node_writes_unless_it_fails_over() {
    assert_eq!(wake(&Place::Writer(key(2)), false), Wake::Answer(Outcome::Redirect { writer: key(2) }));
    assert_eq!(wake(&Place::Writer(key(2)), true), Wake::Seal);
    assert_eq!(wake(&Place::Here, false), Wake::Seal);
    assert_eq!(wake(&Place::Parked { version: HeadVersion(1), root: root() }, false), Wake::Seal);
    assert_eq!(wake(&Place::Ended { moved: Some(Pool::new("b")) }, true), Wake::Answer(Outcome::Elsewhere { pool: Pool::new("b") }));
    assert_eq!(wake(&Place::Ended { moved: None }, true), Wake::Answer(Outcome::Gone));
}

#[test]
fn a_refused_wake_redirects_to_a_live_writer_and_looks_again_otherwise() {
    let parked = Place::Parked { version: HeadVersion(1), root: root() };
    assert_eq!(wake_refused(&LogError::Fenced, &Place::Writer(key(2)), key(1)), WakeRefused::Answer(Outcome::Redirect { writer: key(2) }));
    assert_eq!(wake_refused(&LogError::NotWriter, &Place::Here, key(1)), WakeRefused::Answer(Outcome::Redirect { writer: key(1) }));
    assert_eq!(wake_refused(&LogError::Fenced, &parked, key(1)), WakeRefused::Again);
    assert_eq!(wake_refused(&LogError::Ended, &parked, key(1)), WakeRefused::Again);
    assert_eq!(wake_refused(&LogError::Unavailable, &parked, key(1)), WakeRefused::Fail);
}

#[test]
fn only_a_failover_gives_up_a_withdrawn_writer() {
    assert!(keeps_writer(false, true));
    assert!(keeps_writer(true, false));
    assert!(!keeps_writer(true, true));
}

#[test]
fn a_handoff_seals_only_the_head_it_was_handed() {
    assert!(!handed_off(&cold(4), HeadVersion(4), key(1)), "a parked head was not handed off");
    assert!(handoff_follows(&LogError::NotSilent { remaining_ms: 1 }));
    assert!(handoff_follows(&LogError::Moved { current: Box::new(cold(5)) }));
    assert!(!handoff_follows(&LogError::Unavailable));
}

#[test]
fn a_withdrawn_writer_is_dropped_rather_than_resealed() {
    assert_eq!(reseal(false, false), Reseal::Keep);
    assert_eq!(reseal(false, true), Reseal::Keep);
    assert_eq!(reseal(true, true), Reseal::Drop);
    assert_eq!(reseal(true, false), Reseal::Reseal);
}

#[test]
fn an_expired_park_retries_once_and_an_unsettled_one_seals_onward() {
    assert_eq!(park_refused(rtdb_log::SEGMENT_EXPIRED), ParkRefused::Again);
    assert_eq!(park_refused("rtdb/park-unsettled"), ParkRefused::SealOnward);
    assert_eq!(park_refused("rtdb.multi/log"), ParkRefused::Fail);
}

#[test]
fn an_unbound_timer_ends_only_a_parked_head() {
    assert_eq!(unbound(Some(&cold(4))), Unbound::End { version: HeadVersion(4), root: root() });
    assert_eq!(unbound(Some(&ended(None, false))), Unbound::Disposal);
    assert_eq!(unbound(Some(&ended(Some((pool_b(), db_id(db(1)))), false))), Unbound::Nothing);
    assert_eq!(unbound(None), Unbound::Nothing);
}

#[test]
fn a_planned_head_its_timer_ended_is_refused() {
    assert_eq!(unended("a", ended(None, false)).expect_err("ended").code, PLANNED_ENDED);
    assert!(unended("a", cold(1)).is_ok());
    assert!(ended_before_bind(None, HeadVersion(1)));
    assert!(ended_before_bind(Some(&cold(2)), HeadVersion(1)));
    assert!(!ended_before_bind(Some(&cold(1)), HeadVersion(1)));
}

#[test]
fn a_create_whose_head_moved_on_after_its_name_bound_is_still_decided() {
    assert!(!ended_by_bind(Some(&cold(2))), "a head woken and parked again is live");
    assert!(ended_by_bind(Some(&ended(None, false))));
    assert!(ended_by_bind(None));
}

#[test]
fn a_pool_move_adopts_only_an_end_that_names_this_pool_and_database() {
    let moved = ended(Some((pool_b(), db_id(db(1)))), false).head;
    let adopted = moved_in(moved.clone(), db(1), &Pool::new("a"), &Pool::new("b")).expect("moved in");
    assert_eq!(adopted.root, root());
    assert!(moved_in(moved.clone(), db(1), &Pool::new("a"), &Pool::new("c")).is_err(), "moved to another pool");
    assert!(moved_in(moved, db(2), &Pool::new("a"), &Pool::new("b")).is_err(), "another database");
    assert!(moved_in(ended(None, false).head, db(1), &Pool::new("a"), &Pool::new("b")).is_err(), "dropped, not moved");
}

#[test]
fn a_loss_of_a_parked_or_ended_head_is_refused_and_a_sealed_one_finishes() {
    let refused = |head: Head| match loss("a", db(1), head, db(2), &evidence()) {
        Loss::Refused(anomaly) => anomaly.code,
        other => panic!("{other:?}"),
    };
    assert_eq!(refused(cold(1).head), NOT_LOST);
    assert_eq!(refused(ended(None, false).head), "rtdb.multi/loss-not-hot");
    assert_eq!(loss("a", db(1), ended(Some((pool_b(), db_id(db(2)))), true).head, db(2), &evidence()), Loss::Declared);
    assert_eq!(refused(ended(Some((pool_b(), db_id(db(3)))), true).head), "rtdb.multi/loss-not-hot", "lost to another successor");
}

#[test]
fn a_loss_needs_two_named_members_confirmed_terminated() {
    assert!(evidence().is_complete());
    assert!(!LossEvidence { keepers: vec![1, 1], ..evidence() }.is_complete());
    assert!(!LossEvidence { confirmed: false, ..evidence() }.is_complete());
    assert!(!LossEvidence { statement: " ".into(), ..evidence() }.is_complete());
    let members = [1, 2, 3].map(|keeper| Member { keeper: KeeperId(keeper), zone: "z".into() });
    assert!(names_two(&members, &[1, 3, 9]));
    assert!(!names_two(&members, &[1, 9]));
    assert!(!sealed_by_quorum(&Predecessor::Empty, &[1, 2]));
}

#[test]
fn a_window_is_within_the_tier_cap() {
    assert!(check_history_window(Duration::ZERO).is_err());
    assert!(check_window(Tier::Free, Duration::from_secs(2 * 86_400)).is_err());
    assert!(check_window(Tier::Standard, Duration::from_secs(2 * 86_400)).is_ok());
    assert_eq!(create_window(Tier::Free, None).expect("default"), Tier::Free.default_history_window());
}

#[test]
fn a_loss_end_carries_its_evidence_and_continuation() {
    let Next::End { successor, lost: true, evidence: Some(_), root: None, .. } = lost(&evidence(), None) else { panic!("a whole loss") };
    assert_eq!(successor, None);
    let continued = Continued { successor: (pool_b(), db_id(db(2))), root: root(), durable: None };
    let Next::End { successor: Some(_), root: Some(_), lost: true, .. } = lost(&evidence(), Some(continued)) else { panic!("a continued loss") };
}

#[test]
fn a_pool_move_carries_the_sweeps_and_erasures_but_not_the_lifecycle_timers() {
    assert!(owed_after_move(DueKind::Sweep));
    assert!(owed_after_move(DueKind::Erasure));
    assert!(!owed_after_move(DueKind::Awake));
    assert!(!owed_after_move(DueKind::Dispose));
}
