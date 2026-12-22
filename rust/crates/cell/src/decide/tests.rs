use super::*;
use logkeeper_contract::DbId;

use logkeeper_contract::{KeeperId, Refusal};

fn key(n: u8) -> KeyDigest { [n; 32] }

fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

fn root() -> Bytes { Bytes::from_static(b"root") }

fn cold(version: u64) -> Versioned<Head> {
    Versioned {
        pool: logkeeper_testkit::test_pool("a"),
        version: HeadVersion(version),
        annex: Bytes::new(),
        value: Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(3), chain: [0; 32], last_masking: Lsn(0) }, root: root(), basis: RootBasis::Empty }),
    }
}

fn ended_by(cause: EndCause) -> Versioned<Head> {
    Versioned {
        pool: logkeeper_testkit::test_pool("a"),
        version: HeadVersion(9),
        annex: Bytes::new(),
        value: Head::End { end: Lsn(3), root: Some(root()), chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) },
    }
}

/// A lost or dropped `End` on this pool's log.
fn ended(successor: Option<(PoolId, DbId)>, lost: bool) -> Versioned<Head> {
    ended_by(if lost {
        EndCause::Lost { successor }
    } else {
        EndCause::Terminal { last: None, held: None, memo: Bytes::new() }
    })
}

fn db_id(db: Db) -> DbId { DbId(db.0.as_u128()) }

fn pool_b() -> PoolId { logkeeper_testkit::test_pool("b") }

fn evidence() -> LossEvidence {
    LossEvidence { keepers: vec![1, 2], replaced: Vec::new(), terminated: vec!["i-1".into()], statement: "terminated".into(), confirmed: true }
}

#[test]
fn a_parked_head_is_acted_on_at_its_version_and_root() {
    assert_eq!(place(&cold(4), key(1), &Pool::new("a")), Place::Parked { version: HeadVersion(4), root: root() });
}

#[test]
fn only_a_head_in_another_pool_redirects_the_old_pool() {
    let moved = Versioned { pool: pool_b(), ..cold(4) };
    assert_eq!(place(&moved, key(1), &Pool::new("a")), Place::Ended { moved: Some(Pool::new("b")) });
    assert_eq!(place(&ended(Some((pool_b(), db_id(db(2)))), true), key(1), &Pool::new("a")), Place::Ended { moved: None }, "a declared loss is not a move");
    assert_eq!(place(&ended(None, false), key(1), &Pool::new("a")), Place::Ended { moved: None });
    let decided = ended_by(EndCause::Terminal { last: None, held: None, memo: Bytes::from_static(b"decision") });
    assert_eq!(place(&decided, key(1), &Pool::new("a")), Place::Ended { moved: None }, "a terminal seal is not a move");
}

#[test]
fn a_wake_answers_without_sealing_when_another_node_writes_unless_it_fails_over() {
    assert_eq!(wake(&Place::Writer(key(2)), 1, Permit::Own), Wake::Answer(Outcome::Redirect { writer: key(2) }));
    assert_eq!(wake(&Place::Writer(key(2)), 1, Permit::Absent { version: 1, writer: key(2) }), Wake::Seal);
    assert_eq!(wake(&Place::Here, 1, Permit::Own), Wake::Seal);
    assert_eq!(wake(&Place::Parked { version: HeadVersion(1), root: root() }, 1, Permit::Own), Wake::Seal);
    assert_eq!(wake(&Place::Ended { moved: Some(Pool::new("b")) }, 1, Permit::Unborn { version: 1 }), Wake::Answer(Outcome::Elsewhere { pool: Pool::new("b") }));
    assert_eq!(wake(&Place::Ended { moved: None }, 1, Permit::Unborn { version: 1 }), Wake::Answer(Outcome::Gone));
}

#[test]
fn a_refused_wake_redirects_to_a_live_writer_and_looks_again_otherwise() {
    use crate::lifecycle::seats::seat_refused;
    let parked = Place::Parked { version: HeadVersion(1), root: root() };
    let fenced = seat_refused(db(1), Refusal::Fenced);
    let not_writer = seat_refused(db(1), Refusal::NotWriter);
    assert_eq!(wake_refused(&fenced, &Place::Writer(key(2)), 0), WakeRefused::Answer(Outcome::Redirect { writer: key(2) }));
    assert_eq!(wake_refused(&not_writer, &Place::Here, 0), WakeRefused::Again, "never a redirect to this node");
    assert_eq!(wake_refused(&fenced, &parked, 0), WakeRefused::Again);
    assert_eq!(wake_refused(&seat_refused(db(1), Refusal::Unreachable), &parked, 0), WakeRefused::Fail);
}

/// N-Q: a restarted node's wake of its own `Hot` head, refused `NotSilent`, waits out the keepers' report and seals
/// again, at most [`SILENCE_WAITS`] times; the same refusal on another node's head redirects to that live writer.
#[test]
fn a_wake_of_its_own_head_waits_out_not_silent_and_never_redirects_to_itself() {
    let silent = seat_refused_not_silent(900);
    let wait = logkeeper_contract::fence_retry_after(900);
    assert_eq!(wake_refused(&silent, &Place::Here, 0), WakeRefused::Wait(wait));
    assert_eq!(wake_refused(&silent, &Place::Here, SILENCE_WAITS - 1), WakeRefused::Wait(wait));
    assert_eq!(wake_refused(&silent, &Place::Here, SILENCE_WAITS), WakeRefused::Fail, "a live duplicate is answered, not waited on");
    assert_eq!(wake_refused(&silent, &Place::Writer(key(2)), 0), WakeRefused::Answer(Outcome::Redirect { writer: key(2) }));
    assert_eq!(wake_refused(&silent, &Place::Parked { version: HeadVersion(1), root: root() }, 0), WakeRefused::Again);
    for waited in 0..=SILENCE_WAITS {
        assert!(!matches!(wake_refused(&silent, &Place::Here, waited), WakeRefused::Answer(Outcome::Redirect { .. })));
    }
}

fn seat_refused_not_silent(remaining_ms: u64) -> Anomaly {
    crate::lifecycle::seats::seat_refused(db(1), Refusal::NotSilent { remaining_ms })
}

#[test]
fn only_a_failover_gives_up_a_withdrawn_writer() {
    assert!(keeps_writer(false, true));
    assert!(keeps_writer(true, false));
    assert!(!keeps_writer(true, true));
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
    assert_eq!(park_refused(&rtdb_log::errors::SEGMENT_EXPIRED.kind), ParkRefused::Again);
    assert_eq!(park_refused(&Kind::Busy(BusyKind::ParkUnsettled)), ParkRefused::SealOnward);
    assert_eq!(park_refused(&Kind::Busy(BusyKind::Busy)), ParkRefused::Fail, "a plain busy refusal is not an unsettled park");
    assert_eq!(park_refused(&Kind::Unavailable(UnavailableKind::Unavailable)), ParkRefused::Fail, "only an expired segment parks again");
}

#[test]
fn an_unbound_timer_ends_only_a_parked_head() {
    assert_eq!(unbound(Some(&cold(4))), Unbound::End { version: HeadVersion(4), through: Lsn(3) });
    assert_eq!(unbound(Some(&ended(None, false))), Unbound::Disposal);
    let decided = ended_by(EndCause::Terminal { last: None, held: None, memo: Bytes::from_static(b"decision") });
    assert_eq!(unbound(Some(&decided)), Unbound::Nothing, "a terminal seal's decision is disposed of only by its drop");
    assert_eq!(unbound(Some(&ended(Some((pool_b(), db_id(db(2)))), true))), Unbound::Nothing, "a declared loss is never disposed");
    assert_eq!(unbound(Some(&ended(None, true))), Unbound::Nothing);
    assert_eq!(unbound(None), Unbound::Nothing);
}

#[test]
fn a_planned_head_its_timer_ended_is_refused() {
    assert_eq!(unended("a", ended(None, false)).expect_err("ended").code, rtdb_cell_records::errors::PLANNED_ENDED);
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
fn a_loss_of_a_parked_or_ended_head_is_refused_and_a_sealed_one_finishes() {
    let refused = |head: Head| match loss("a", db(1), head, db(2), &evidence(), Replication::Standard) {
        Loss::Refused(anomaly) => anomaly.code.name,
        other => panic!("{other:?}"),
    };
    assert_eq!(refused(cold(1).value), rtdb_cell_records::errors::LOSS_REFUTED.name);
    assert_eq!(refused(ended(None, false).value), "rtdb.multi/loss-not-hot");
    assert_eq!(loss("a", db(1), ended(Some((pool_b(), db_id(db(2)))), true).value, db(2), &evidence(), Replication::Standard), Loss::Declared);
    assert_eq!(refused(ended(Some((pool_b(), db_id(db(3)))), true).value), "rtdb.multi/loss-not-hot", "lost to another successor");
}

#[test]
fn a_loss_needs_distinct_named_members_confirmed_terminated() {
    assert!(evidence().is_complete());
    assert!(LossEvidence { keepers: vec![1], ..evidence() }.is_complete(), "how many are a lost quorum is the replication's to say");
    assert!(!LossEvidence { keepers: vec![], ..evidence() }.is_complete());
    assert!(!LossEvidence { keepers: vec![1, 1], ..evidence() }.is_complete());
    assert!(!LossEvidence { confirmed: false, ..evidence() }.is_complete());
    assert!(!LossEvidence { statement: " ".into(), ..evidence() }.is_complete());
}

/// Whether the segment a loss names was sealed onward is Logkeeper's own loss cover over the predecessor's members, so
/// it follows the log's replication rather than a fixed pair.
#[test]
fn a_loss_naming_the_sealed_predecessors_quorum_was_sealed_onward_by_logkeepers_cover() {
    let member = |keeper, zone| logkeeper_contract::Member { keeper: KeeperId(keeper), zone: logkeeper_contract::Zone::new(zone).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(keeper)) };
    let sealed = |members: Vec<logkeeper_contract::Member>| Predecessor::Segment {
        id: SegmentId(9), base: Lsn(5), end: Lsn(10), header: Box::new(logkeeper_testkit::older_header(lost_db(), 5, members.clone())),
        members, chain: [6; 32], seal: None, fence: Default::default(), checkpoint: None,
    };
    let names = |keepers: &[u128]| LossEvidence { keepers: keepers.to_vec(), ..evidence() };
    let standard = sealed(vec![member(1, "a"), member(2, "b"), member(3, "c")]);
    assert!(sealed_by_quorum(&standard, &names(&[1, 3]), Replication::Standard));
    assert!(!sealed_by_quorum(&standard, &names(&[1, 9]), Replication::Standard), "one member is no quorum loss");
    assert!(!sealed_by_quorum(&standard, &names(&[1, 1]), Replication::Standard), "a repeated keeper counts once");
    let single = sealed(vec![member(1, "a")]);
    assert!(sealed_by_quorum(&single, &names(&[1]), Replication::LocalSingleKeeper), "a single keeper is its own quorum");
    assert!(!sealed_by_quorum(&single, &names(&[1]), Replication::Standard), "one member is no standard segment");
    assert!(!sealed_by_quorum(&Predecessor::Empty, &evidence(), Replication::Standard));
}

fn lost_db() -> logkeeper_contract::DbRef {
    logkeeper_contract::DbRef {
        cell: logkeeper_contract::CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("a"), db: DbId(1),
    }
}

/// A hot head on segment 8 over `members`, continuing segment 7, which a quorum of `before` sealed.
fn hot_after(before: &[u128], members: &[u128]) -> Head {
    let member = |keeper: &u128| logkeeper_contract::Member {
        keeper: KeeperId(*keeper), zone: logkeeper_contract::Zone::new(format!("zone-{keeper}")).unwrap(),
        store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(*keeper)),
    };
    let predecessor = Predecessor::Segment {
        id: SegmentId(7), base: Lsn(1), end: Lsn(10), members: before.iter().map(member).collect(), chain: [6; 32],
        seal: None, fence: Default::default(), checkpoint: None,
        header: Box::new(logkeeper_testkit::older_header(lost_db(), 1, before.iter().map(member).collect())),
    };
    let db = lost_db();
    let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
        writer_binding: logkeeper_testkit::unbound_writer(),
        format: logkeeper_contract::LOG_FORMAT,
        admission: 0, quiet_ms: 0,
        feed_key: logkeeper_contract::FeedKey::for_database(db.db),
        db,
        writer: key(1),
        writer_node: logkeeper_contract::NodeId(1),
        segment_key: logkeeper_contract::Signer::generate().unwrap().public_key(),
        base: Lsn(11),
        predecessor,
        members: members.iter().map(member).collect(),
        masking_base: Lsn(0),
        nonce: 1,
        last_allowed: Lsn(10 + logkeeper_contract::MAX_SEGMENT_RECORDS),
    });
    Head::Hot { segment: SegmentId(8), writer: key(1), genesis }
}

/// 13 F5-1: the hot segment's own members decide. A segment and the one before it often share their keepers, and a
/// cover of the predecessor must not refuse the real loss of the segment that continues it.
#[test]
fn a_loss_is_judged_over_the_hot_segment_before_its_predecessor() {
    let judge = |head: Head, keepers: &[u128], replication| {
        let evidence = LossEvidence { keepers: keepers.to_vec(), ..evidence() };
        loss("a", db(1), head, db(2), &evidence, replication)
    };
    let declared = |outcome: Loss| matches!(outcome, Loss::Declare { segment: SegmentId(8), .. });
    assert!(declared(judge(hot_after(&[1, 2, 3], &[1, 2, 3]), &[1, 2], Replication::Standard)), "both segments on the same keepers");
    assert!(declared(judge(hot_after(&[1], &[1]), &[1], Replication::LocalSingleKeeper)), "the single keeper carries every segment");
    assert_eq!(judge(hot_after(&[1, 2, 3], &[4, 5, 6]), &[1, 2], Replication::Standard), Loss::SealedOnward);
    for keepers in [&[1, 4][..], &[4], &[7, 8]] {
        match judge(hot_after(&[1, 2, 3], &[4, 5, 6]), keepers, Replication::Standard) {
            Loss::Refused(anomaly) => assert_eq!(anomaly.code, rtdb_cell_records::errors::LOSS_EVIDENCE, "{keepers:?}"),
            other => panic!("{keepers:?}: {other:?}"),
        }
    }
    assert!(matches!(judge(hot_after(&[1, 2, 3], &[1, 2, 3]), &[1], Replication::Standard), Loss::Refused(_)), "one of three is no lost quorum");
}

/// A sealed loss is admitted only under Logkeeper's certificate of exactly this loss: the admitted segment and its
/// members, the admitted head version, the operator's names, and a signed fence of every member they do not name.
/// Silence never stands in for a fence.
#[test]
fn a_declared_loss_is_admitted_only_under_its_own_certificate() {
    use logkeeper_contract::{FenceCertificate, LossCertificate, PositionState, SignedPosition, Zone};
    let Head::Hot { genesis, .. } = hot_after(&[1, 2, 3], &[1, 2, 3]) else { unreachable!() };
    let segment = SegmentRef::new(genesis.clone());
    let zone = |keeper: u128| Zone::new(format!("zone-{keeper}")).unwrap();
    let ids = logkeeper_testkit::TestIdentities::new();
    for keeper in 1..=3 {
        ids.issue(KeeperId(keeper), zone(keeper));
    }
    let fence = |keeper: u128, of: SegmentId| {
        SignedPosition::sign(
            &ids.issue(KeeperId(keeper), zone(keeper)), logkeeper_contract::StoreIncarnation::volatile(KeeperId(keeper)), of, PositionState::Fenced, Lsn(10),
            logkeeper_contract::chain_base(of), 1_000_000, logkeeper_contract::ClockBounds::DEFAULT, [0; 32],
        )
        .unwrap()
    };
    let certificate = |round: u64, evidence: &LossEvidence, fences: Vec<SignedPosition>| LossCertificate {
        segment: segment.id,
        round,
        members: genesis.members.clone(),
        evidence: log_evidence(evidence),
        fences: FenceCertificate { replies: fences },
    };
    let sealed = |certificate: LossCertificate| Head::End {
        end: Lsn(10), root: Some(root()), chain: [0; 32],
        basis: RootBasis::Lost { durable: DurablePoint::Empty, certificate },
        cause: EndCause::Lost { successor: None }, last_masking: Lsn(0),
    };
    let admit = |head: Head| certified_loss("a", db(1), &head, &genesis, HeadVersion(4), &evidence(), &ids);
    assert!(admit(sealed(certificate(4, &evidence(), vec![fence(3, segment.id)]))).is_ok());
    let refused = |head: Head| admit(head).unwrap_err().code;
    assert_eq!(refused(sealed(certificate(3, &evidence(), vec![fence(3, segment.id)]))), rtdb_cell_records::errors::LOSS_EVIDENCE, "another round");
    assert_eq!(refused(sealed(certificate(4, &evidence(), vec![]))), rtdb_cell_records::errors::LOSS_EVIDENCE, "silence is not a fence");
    assert_eq!(refused(sealed(certificate(4, &evidence(), vec![fence(3, SegmentId(7))]))), rtdb_cell_records::errors::LOSS_EVIDENCE, "another segment's fence");
    assert_eq!(
        refused(sealed(certificate(4, &evidence(), vec![fence(1, segment.id), fence(3, segment.id)]))),
        rtdb_cell_records::errors::LOSS_EVIDENCE,
        "a named keeper that signed refutes the attestation",
    );
    let replacement = SignedPosition::sign(
        &ids.issue(KeeperId(3), zone(3)), logkeeper_contract::StoreIncarnation(!3), segment.id, PositionState::Fenced, Lsn(10),
        logkeeper_contract::chain_base(segment.id), 1_000_000, logkeeper_contract::ClockBounds::DEFAULT, [0; 32],
    )
    .unwrap();
    assert_eq!(
        refused(sealed(certificate(4, &evidence(), vec![replacement]))),
        rtdb_cell_records::errors::LOSS_EVIDENCE,
        "a fence signed by a store that replaced the member's is no fence of the member",
    );
    let mut other_stores = certificate(4, &evidence(), vec![fence(3, segment.id)]);
    other_stores.members[0].store = logkeeper_contract::StoreIncarnation(!1);
    assert_eq!(
        refused(sealed(other_stores)),
        rtdb_cell_records::errors::LOSS_EVIDENCE,
        "a certificate over other stores than the lost segment named",
    );
    // The attestation accounts exactly the named members. No holder of the certificate counts a named member that returns
    // with its original store: a holder reads the lost segment only through the End, whose settlement answers Lost with
    // whether each claim survives the loss frontier (Logkeeper LostClaim::covered, law::claim_survives_loss).
    let admitted = certificate(4, &evidence(), vec![fence(3, segment.id)]);
    assert!(genesis.members[..2].iter().all(|member| admitted.evidence.names(member.keeper)), "the attestation names the lost members");
    assert!(!admitted.evidence.names(genesis.members[2].keeper), "the fenced member is not named");
    let other_names = LossEvidence { keepers: vec![1, 3], ..evidence() };
    assert_eq!(refused(sealed(certificate(4, &other_names, vec![fence(2, segment.id)]))), rtdb_cell_records::errors::LOSS_EVIDENCE, "another attestation");
    assert_eq!(refused(ended(None, true).value), rtdb_cell_records::errors::LOSS_EVIDENCE, "a loss without its certificate");
}

#[test]
fn a_loss_continues_only_a_durable_point_at_its_hot_frontier() {
    let code = |result: Result<()>| result.unwrap_err().code.name;
    // On the first segment nothing was sealed above the birth basis.
    assert!(loss_cover("a", db(1), &DurablePoint::Empty, Some(Lsn(1))).is_ok());
    // A segment based at 11 continues one a quorum sealed through 10: the empty birth basis would discard 1..10.
    assert_eq!(code(loss_cover("a", db(1), &DurablePoint::Empty, Some(Lsn(11)))), "rtdb.multi/loss-uncovered");
    // Over an End the seal already fixed the point.
    assert!(loss_cover("a", db(1), &DurablePoint::Empty, None).is_ok());
}

#[test]
fn a_window_is_within_the_history_policy_cap() {
    let restricted = HistoryPolicy::new(Duration::from_secs(86_400), Duration::from_secs(86_400)).unwrap();
    let default_policy = HistoryPolicy::default();
    assert!(check_history_window(Duration::ZERO).is_err());
    assert!(check_window(restricted, Duration::from_secs(2 * 86_400)).is_err());
    assert!(check_window(default_policy, Duration::from_secs(2 * 86_400)).is_ok());
    assert_eq!(create_window(restricted, None).expect("default"), restricted.default_window);
}

#[test]
fn a_loss_end_carries_its_evidence_and_continuation() {
    let Next::End(Ending::Lost { successor, evidence: _, durable: None }) = lost(&evidence(), None) else { panic!("a whole loss") };
    assert_eq!(successor, None);
    let continued = Continued::of(db(1), (pool_b(), db_id(db(2))), &DurablePoint::Empty, None, &RootBasis::Empty).unwrap();
    let Next::End(Ending::Lost { successor: Some(_), .. }) = lost(&evidence(), Some(continued)) else { panic!("a continued loss") };
}

/// The operator's statement speaks of single members of the segment before the lost one. When that segment is given up, the
/// End stands at its recorded end, above where the successor starts.
#[tokio::test]
async fn a_statement_about_the_replaced_segment_counts_for_each_named_member_alone() {
    use rtdb_log::unread::DestroyedStores as _;

    let Head::Hot { genesis, .. } = hot_after(&[1, 2, 3], &[4, 5, 6]) else { panic!("a hot head") };
    let naming = |replaced: &[u128]| LossEvidence { replaced: replaced.to_vec(), ..evidence() };
    let Predecessor::Segment { members, .. } = &genesis.predecessor else { panic!("a replaced segment") };
    for named in [&[][..], &[1, 2], &[3, 1, 2]] {
        assert!(naming(named).names_members_of(&genesis.predecessor), "{named:?}");
        for member in members {
            assert_eq!(naming(named).statement(member).await.unwrap().is_some(), named.contains(&member.keeper.0), "{named:?}");
        }
    }
    let unconfirmed = LossEvidence { confirmed: false, ..naming(&[1, 2, 3]) };
    assert_eq!(unconfirmed.statement(&members[0]).await.unwrap(), None);
    assert!(!naming(&[1, 2, 4]).names_members_of(&genesis.predecessor), "4 is a member of the lost segment only");
    assert!(!naming(&[1]).names_members_of(&Predecessor::Empty));
    assert!(!naming(&[1, 1]).is_complete());

    let end = genesis.replaced_end().unwrap();
    assert_eq!((end.through, end.has_root()), (Lsn(10), false));
    let continued = Continued::of(db(1), (pool_b(), db_id(db(2))), &DurablePoint::Empty, Some(end.clone()), &RootBasis::Empty).unwrap();
    let Next::End(Ending::Lost { durable: Some(durable), .. }) = lost(&naming(&[1, 2, 3]), Some(continued)) else { panic!("a loss at the recorded end") };
    assert_eq!(durable, end);
}

#[test]
fn a_drop_is_terminal_with_no_memo() {
    assert_eq!(end(Lsn(7)), Next::End(Ending::Terminal { expected_end: Lsn(7), memo: Bytes::new() }));
    assert!(dropped(&EndCause::Terminal { last: None, held: None, memo: Bytes::new() }));
    assert!(!dropped(&EndCause::Terminal { last: None, held: None, memo: Bytes::from_static(b"decision") }));
    assert!(!dropped(&EndCause::Lost { successor: None }));
}

/// SPEC §9.4 as RTDB's seal senders consume it (Logkeeper `Next::settle_unknown`): a lost seal is sent again only from
/// a head still at its expected version, lands only as the seal at exactly the next version that records its
/// transition, and is otherwise read again, never reported refused by its caller. The sender compares its own selection.
#[test]
fn an_unknown_seal_is_settled_by_its_exact_successor_version() {
    use logkeeper_contract::SealSettlement;
    let drop = end(Lsn(3));
    assert_eq!(drop.settle_unknown(HeadVersion(4), &cold(4), HeadVersion(4)), SealSettlement::Resend);
    // An End is final, so it is its own seal whatever `sealed_at` the sender read.
    assert_eq!(drop.settle_unknown(HeadVersion(8), &ended(None, false), HeadVersion(1)), SealSettlement::Landed);
    assert_eq!(end(Lsn(4)).settle_unknown(HeadVersion(8), &ended(None, false), HeadVersion(9)), SealSettlement::Moved,
        "another ending at the exact successor; the same one under another selected control is `seal_end`'s to refuse");
    assert_eq!(drop.settle_unknown(HeadVersion(4), &ended(None, false), HeadVersion(9)), SealSettlement::Moved,
        "an ending recorded past the seal's successor version is not this seal's, and this End never landed");
    assert_eq!(drop.settle_unknown(HeadVersion(4), &cold(6), HeadVersion(4)), SealSettlement::Reprepare,
        "only annex writes moved the predecessor");
    let wake = Next::Hot { checkpoint: None, last_allowed: None };
    assert_eq!(wake.settle_unknown(HeadVersion(4), &cold(4), HeadVersion(4)), SealSettlement::Resend);
    assert_eq!(wake.settle_unknown(HeadVersion(4), &cold(5), HeadVersion(5)), SealSettlement::Moved,
        "another act parked the head");
    // 13 N-N: a read below the predecessor decides nothing, not even for an End.
    assert_eq!(drop.settle_unknown(HeadVersion(8), &cold(7), HeadVersion(7)), SealSettlement::Stale);
    // A non-ending seal sealed over past its successor version may have landed: undecided, never a refusal.
    assert_eq!(wake.settle_unknown(HeadVersion(4), &cold(7), HeadVersion(6)), SealSettlement::Superseded);
}

/// 13 N-M as RTDB's End sender (`seal_end`) consumes it through Logkeeper `SealSends`: the first send is unknown, the
/// head still reads the predecessor (`Resend`), the delayed original lands, and the resend is refused `HeadMoved`. The
/// refusal is not the answer: the head is read again, and the End at exactly the next version settles it `Landed`.
#[tokio::test]
async fn a_refused_resend_after_an_unknown_end_is_settled_by_the_head() {
    use logkeeper_contract::{Refusal, SealSends, SealSettlement, UnknownCause, WriteError};
    let drop = end(Lsn(3));
    let mut sends = SealSends::default();
    let first = Err::<(), _>(WriteError::unknown(UnknownCause::Register));
    assert!(sends.send(std::future::ready(first)).await.is_err());
    let mut successor = sends;
    assert!(successor.in_doubt());
    assert_eq!(drop.settle_unknown(HeadVersion(8), &cold(8), HeadVersion(8)), SealSettlement::Resend);
    let landed = ended(None, false);
    let resend = Err::<(), _>(WriteError::Definite(Refusal::HeadMoved { current: Box::new(landed.clone()) }));
    assert!(successor.send(std::future::ready(resend)).await.is_err(), "a refusal of the resend speaks for the resend only");
    assert_eq!(drop.settle_unknown(HeadVersion(8), &landed, HeadVersion(8)), SealSettlement::Landed);
    // Control: with no send in doubt, the same refusal is this sender's answer.
    let fresh = Err::<(), _>(WriteError::Definite(Refusal::HeadMoved { current: Box::new(landed) }));
    assert!(matches!(SealSends::default().send(std::future::ready(fresh)).await, Ok(Err(Refusal::HeadMoved { .. }))));
}

#[test]
fn the_expected_time_holds_only_when_it_is_the_time_read_absence_included() {
    assert!(expected_time_holds(None, None), "a cut at which no batch assigned a time expects none");
    assert!(expected_time_holds(Some(700), Some(700)));
    assert!(!expected_time_holds(Some(700), None), "a time where none was assigned");
    assert!(!expected_time_holds(None, Some(700)), "no time where one was assigned");
    assert!(!expected_time_holds(Some(700), Some(701)));
}

#[test]
fn a_successor_passes_only_as_a_direct_fork_at_the_expected_cut() {
    let expected = Version(47);
    let forked = |at, as_of| ChildBirth::Forked { at, as_of };
    assert_eq!(successor_fork(forked(47, None), expected, Some(700)), SuccessorFork::At);
    assert_eq!(successor_fork(forked(47, Some(700)), expected, Some(700)), SuccessorFork::At, "as of the expected head's own time");
    assert_eq!(successor_fork(forked(47, Some(699)), expected, Some(700)), SuccessorFork::NotAt { fork: Some((47, Some(699))) },
        "as of a time before the expected head's misses what it recorded last");
    assert_eq!(successor_fork(forked(7, None), expected, Some(700)), SuccessorFork::NotAt { fork: Some((7, None)) }, "the physical terminal LSN cannot stand in for the selected version");
    assert_eq!(successor_fork(forked(49, None), expected, Some(700)), SuccessorFork::NotAt { fork: Some((49, None)) }, "a later fork");
    assert_eq!(successor_fork(ChildBirth::NotForked, expected, Some(700)), SuccessorFork::NotAt { fork: None });
    assert_eq!(successor_fork(ChildBirth::Unrecorded, expected, Some(700)), SuccessorFork::Unrecorded);

    assert_eq!(successor_fork(forked(47, Some(1)), expected, None), SuccessorFork::At, "no batch time for an as-of cut to miss");
    assert_eq!(successor_unrecorded(db(2)).category(), rtdb_value::error::AnomalyCategory::Unavailable, "retryable");
    assert_eq!(successor_unrecorded(db(2)).code, rtdb_cell_records::errors::TERMINAL_SUCCESSOR_UNRECORDED);
}

#[test]
fn quiet_window_requires_non_zero_keeper_limits() {
    let zero = rtdb_log::CellLimits::from_quiet_ms(0, 1, 1);
    assert!(QuietWindow::from_limits(zero, 500).is_err());
    let valid = rtdb_log::CellLimits::from_quiet_ms(5_000, 1, 1);
    assert_eq!(QuietWindow::from_limits(valid, 0).unwrap().duration(), Duration::from_micros(5_000_000 + rtdb_value::lapse::LEASE_PRECISION_US));
    assert_eq!(QuietWindow::from_limits(valid, 500).unwrap().duration(), Duration::from_micros(5_002_502 + rtdb_value::lapse::LEASE_PRECISION_US));
}

#[test]
fn a_quiet_window_leaves_a_declared_loss_room_to_answer() {
    assert!(QuietWindow::admit(Duration::from_millis(10_000)).is_ok(), "the cell module's default");
    assert!(QuietWindow::admit(Duration::from_millis(29_849)).is_ok());
    assert_eq!(QuietWindow::admit(Duration::from_millis(29_850)).unwrap_err().code, rtdb_cell_records::errors::QUIET_WINDOW);
    assert!(QuietWindow::admit(Duration::from_secs(60)).is_err(), "one wait would fit and two do not");
    assert!(QuietWindow::admit(Duration::from_millis(u64::MAX)).is_err());
}

/// Only an answer that says that the keepers supplied nothing lets the members be asked. Every other failure of the recovery
/// is refused as it is, and the operator tries again.
#[test]
fn only_keepers_that_gave_nothing_let_the_replaced_segment_be_judged() {
    let failed = |code| keepers_gave_nothing(&Anomaly::from_code(code, "the recovery failed"));
    assert!(failed(rtdb_log::errors::LOG_UNAVAILABLE));
    assert!(failed(rtdb_writer::errors::GENESIS_MISSING));
    for code in [
        rtdb_store::errors::OUTCOME_UNKNOWN, rtdb_log::errors::LOG_SCOPE, rtdb_log::errors::SEGMENT_KEY_UNAVAILABLE,
        rtdb_log::errors::REFUSED_BUSY, rtdb_log::errors::HEAD_MOVED, rtdb_writer::errors::LOSS_BOUNDARY_PENDING,
        rtdb_writer::errors::LOSS_BOUNDARY_AMBIGUOUS, rtdb_writer::errors::ROOT_OVERTAKEN,
    ] {
        assert!(!failed(code), "{}", code.name);
    }
    for refusal in [
        Refusal::StorageDenied { operation: logkeeper_contract::ObjectOperation::Get, object: "keys/a".into() }, Refusal::NotInScope, Refusal::KeyUnavailable,
    ] {
        assert!(!keepers_gave_nothing(&rtdb_log::log_error(refusal.clone())), "{refusal:?}");
    }
}

#[test]
fn a_replaced_segment_that_stands_names_the_keeper_that_keeps_it() {
    use rtdb_log::unread::UndecidedOn;

    let member = |keeper: u128| logkeeper_contract::Member {
        keeper: KeeperId(keeper), zone: logkeeper_contract::Zone::new("z").unwrap(),
        store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(keeper)),
    };
    let stands = |silent, answering| replaced_stands(db(1), &UndecidedOn::Members { silent, answering });
    let says = |anomaly: &Anomaly, keeper: u128| anomaly.message.as_deref().is_some_and(|text| text.contains(&format!("{keeper:032x}")));

    let refuted = stands(vec![member(0xa1)], vec![member(0xb2)]);
    assert_eq!(refuted.code, rtdb_cell_records::errors::LOSS_REFUTED);
    assert!(says(&refuted, 0xb2) && !says(&refuted, 0xa1), "the member that answered: {refuted:?}");
    let unnamed = stands(vec![member(0xa1)], vec![]);
    assert_eq!(unnamed.code, rtdb_cell_records::errors::LOSS_EVIDENCE);
    assert!(says(&unnamed, 0xa1));
}
