use logkeeper_contract::{
    BatchSeal, ClusterId, Digest32, KeeperId, LOG_FORMAT, LogId, LogRef, Lsn, Member, NodeId, Predecessor, SegmentGenesis, Signer, chain_base,
};

#[cfg(test)]
use logkeeper_contract::{FenceCertificate, SignedPosition, chain_link};
#[cfg(test)]
use logkeeper_testkit::TestIdentities;
#[cfg(test)]
use rtdb_log::segment_continuity::SegmentContinuation;
#[cfg(test)]
use rtdb_frame_evidence::writer_evidence::{BatchEnd, WriterSegment};
#[cfg(test)]
use rtdb_adapter_api::evidence::reply::CommitEvidence;

use super::*;

fn members() -> Vec<Member> {
    (1..=3).map(|n| Member { keeper: KeeperId(n), zone: logkeeper_contract::Zone::new(format!("euw1-az{n}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(n)) }).collect()
}

/// The first segment of a log, born on a root of which only the digest is known.
pub fn empty() -> Predecessor { Predecessor::Empty { opaque_root_digest: [0x2a; 32] } }

pub fn genesis(signer: &Signer, base: u64, predecessor: Predecessor) -> SegmentGenesis {
    logkeeper_testkit::bind_writer(SegmentGenesis {
        writer_binding: logkeeper_testkit::unbound_writer(),
        format: LOG_FORMAT,
        admission: 0, quiet_ms: 0,
        log_ref: LogRef { cluster: ClusterId::new("cell").unwrap(), owner: logkeeper_testkit::test_group("pool"), log: LogId(7) },
        feed_key: logkeeper_contract::FeedKey::for_log(LogId(7)),
        writer: [1; 32],
        writer_node: NodeId(1),
        segment_key: signer.public_key(),
        base: Lsn(base),
        predecessor,
        members: members(),
        nonce: 1,
            last_allowed: Lsn(base - 1 + logkeeper_contract::MAX_SEGMENT_RECORDS),
    })
}

#[cfg(test)]
fn leaves(from: Digest32, leaves: &[u8]) -> Digest32 {
    leaves.iter().fold(from, |chain, leaf| chain_link(&chain, &[*leaf; 32]))
}

/// The writer's seal of `genesis`'s batch `(previous_last, last]`, after the batch end whose chain is `previous`.
pub fn seal(
    signer: &Signer, genesis: &SegmentGenesis, previous_last: u64, last: u64, previous: Digest32, chain: Digest32, commit: u64,
) -> BatchSeal {
    BatchSeal::sign_batch(signer, genesis.id(), Lsn(last), Lsn(previous_last), previous, chain, [0; 32], Lsn(commit))
}

/// The Exact evidence of the frame at log position `at` in `genesis`'s batch `(previous_last, last]`: every frame of
/// the batch is home's committed frame at version `lsn + offset`, timed at that version.
pub fn sealed_frame(
    signer: &Signer, genesis: &SegmentGenesis, previous_last: u64, last: u64, at: u64, offset: i64,
) -> (proto::SealEvidence, proto::FrameEvidence) {
    decided_frame(signer, genesis, previous_last, last, at, offset, None)
}

/// The frame of [`sealed_frame`] as a log answers it.
pub fn frame_at(
    signer: &Signer, genesis: &SegmentGenesis, previous_last: u64, last: u64, at: u64, offset: i64,
) -> rtdb_log::sealed_frame::SealedFrame {
    framed(signer, genesis, previous_last, last, at, offset, None)
}

/// A decision opening of the right shape. It opens no commitment.
pub fn opening() -> proto::DecisionEvidence {
    proto::DecisionEvidence { salt: Bytes::from_static(&[4; 32]) }
}

/// [`sealed_frame`] of a batch whose every frame commits to `decision`.
pub fn decided_frame(
    signer: &Signer, genesis: &SegmentGenesis, previous_last: u64, last: u64, at: u64, offset: i64, decision: Option<[u8; 32]>,
) -> (proto::SealEvidence, proto::FrameEvidence) {
    let sealed = framed(signer, genesis, previous_last, last, at, offset, decision);
    (exact_evidence(&sealed.witness).unwrap(), frame_evidence(&sealed.frame).unwrap())
}

fn framed(
    signer: &Signer, genesis: &SegmentGenesis, previous_last: u64, last: u64, at: u64, offset: i64, decision: Option<[u8; 32]>,
) -> rtdb_log::sealed_frame::SealedFrame {
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment};
    use rtdb_log::{sealed_frame::SealedFrames, writer_seal::WriterSeal};

    let openings = (previous_last + 1..=last).map(|lsn| FrameOpening {
        header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(lsn as i64 + offset)),
            coordinates: FrameCoordinates::aligned(offset),
            digest: [lsn as u8; 32],
            commitment: decision.map(HeaderCommitment::Decision),
        }),
        record_leaf: [lsn as u8; 32],
    }).collect::<Vec<_>>();
    let commits = openings.iter().map(|opening| opening.commitment().unwrap()).collect::<Vec<_>>();
    let root = logkeeper_contract::plain_root(Lsn(previous_last + 1), commits.into_iter()).unwrap();
    let chain = chain_base(genesis.id());
    let batch = BatchSeal::sign_batch(signer, genesis.id(), Lsn(last), Lsn(previous_last), chain, chain, root, Lsn(last));
    SealedFrames::open(WriterSeal { genesis: genesis.clone(), seal: Some(batch) }, openings, logkeeper_contract::Replication::Standard).unwrap()
        .take(Lsn(at)).unwrap()
}

/// What a client holds of a reply: the evidence decoded against the genesis it already has, then verified.
#[cfg(test)]
fn received(evidence: &proto::SealEvidence, known: Option<&SegmentGenesis>) -> (SegmentGenesis, VerifiedSeal) {
    let (genesis, seal) = decode(evidence, known).unwrap();
    let verified = VerifiedSeal::verify(&genesis, &seal.expect("the evidence carries a seal")).unwrap();
    (genesis, verified)
}

#[cfg(test)]
fn without_genesis(mut evidence: proto::SealEvidence) -> proto::SealEvidence {
    evidence.genesis = Bytes::new();
    evidence
}

#[test]
fn backend_seals_are_signed_and_do_not_widen_their_segment() {
    let writer = Signer::generate().unwrap();
    let other = Signer::generate().unwrap();
    let segment = genesis(&writer, 1, empty());
    let seed = chain_base(segment.id());
    let limit = segment.last_allowed.0;
    for kind in [proto::SealKind::Exact, proto::SealKind::Covering] {
        let accepted = |signer, previous, commit| {
            let batch = seal(signer, &segment, 0, 2, previous, [7; 32], commit);
            let answer = seal_evidence(&segment, Some(&batch), kind);
            crate::protocol::fields::sealed(Some(&answer), 2).is_ok()
        };
        assert!(accepted(&writer, seed, limit));
        assert!(!accepted(&writer, seed, limit + 1));
        assert!(!accepted(&writer, [9; 32], 2));
        assert!(!accepted(&other, seed, 2));
    }
}

#[test]
fn a_client_verifies_a_chain_of_seals_across_two_batches_and_a_segment_roll() {
    let first_writer = Signer::generate().unwrap();
    let first = genesis(&first_writer, 1, empty());
    let base = chain_base(first.id());
    let two = leaves(base, &[1, 2]);
    let three = leaves(two, &[3]);
    let sealed_two = seal(&first_writer, &first, 0, 2, base, two, 2);
    let sealed_three = seal(&first_writer, &first, 2, 3, two, three, 3);

    let (held, floor) = received(&seal_evidence(&first, Some(&sealed_two), proto::SealKind::Covering), None);
    let (_, tip) = received(&without_genesis(seal_evidence(&first, Some(&sealed_three), proto::SealKind::Covering)), Some(&held));
    assert!(BatchEnd::genesis(&first).reaches(&[floor, tip], &tip.end()), "the segment's first batch names its chain base");
    assert!(floor.end().reaches(&[tip], &tip.end()), "the second batch names the first's chain as its previous");
    let resealed = VerifiedSeal::verify(&first, &seal(&first_writer, &first, 2, 3, two, three, 9)).unwrap();
    assert!(floor.end().reaches(&[tip, resealed], &tip.end()), "a later seal of the same batch extends it");
    assert!(!tip.end().reaches(&[resealed], &tip.end()), "a bare batch end carries no previous to check a re-signature against");
    assert!(BatchEnd::genesis(&first).reaches(&[floor, tip, resealed], &tip.end()), "a re-signature keeps its batch's span and previous");

    let identities = TestIdentities::new();
    let replies = first.members.iter().take(2).map(|member| {
        SignedPosition::sign(
            &identities.issue(member.keeper, member.zone.clone()),
            member.store,
            first.id(),
            logkeeper_contract::PositionState::Fenced,
            Lsn(3),
            three,
            0,
            logkeeper_contract::ClockBounds::DEFAULT,
            [0; 32],
        )
        .unwrap()
    }).collect();
    let second_writer = Signer::generate().unwrap();
    let second = genesis(&second_writer, 4, Predecessor::Segment {
        id: first.id(), base: Lsn(1), end: Lsn(3), members: members(), chain: three, seal: Some(sealed_three),
        fence: FenceCertificate { replies }, checkpoint: None, header: Box::new(first.header()),
    });
    let rolled = second.continuation_of(&first, Some(tip.seal()), Some(&identities)).unwrap();
    assert!(floor.end().reaches(&[tip], &rolled), "the floor's path reaches the end the successor continues");
    let four = leaves(chain_base(second.id()), &[4]);
    let (_, after_roll) = received(&seal_evidence(&second, Some(&seal(&second_writer, &second, 3, 4, chain_base(second.id()), four, 4)), proto::SealKind::Covering), None);
    assert!(BatchEnd::genesis(&second).reaches(&[after_roll], &after_roll.end()));
    assert_eq!(VerifiedSeal::verify(&second, &sealed_three), Err(SealVerificationError::BadSignature), "a seal verifies only under its own segment's writer key");
}

#[test]
fn an_equivocating_seal_is_detectable() {
    let writer = Signer::generate().unwrap();
    let segment = genesis(&writer, 1, empty());
    let base = chain_base(segment.id());
    let two = leaves(base, &[1, 2]);
    let floor = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 0, 2, base, two, 2)).unwrap();
    let three = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 3, two, leaves(two, &[3]), 3)).unwrap();
    let forked = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 3, two, leaves(two, &[30]), 3)).unwrap();
    assert!(three.equivocates_with(&forked), "one batch end under two chains");
    assert!(!floor.end().reaches(&[forked], &three.end()), "the forked seal leads elsewhere");

    let rewritten = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 5, two, leaves(two, &[31, 32, 33]), 5)).unwrap();
    assert!(three.equivocates_with(&rewritten), "a history rolled back to the floor and rewritten overlaps the batch it replaced");
    assert!(!three.end().reaches(&[rewritten], &rewritten.end()), "the rewrite does not extend the seal it replaced");

    let resealed = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 3, two, three.seal().chain, 8)).unwrap();
    assert!(!three.equivocates_with(&resealed), "a batch end sealed again at a higher commit is the same batch end");
    let restarted = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 3, base, three.seal().chain, 8)).unwrap();
    assert!(three.equivocates_with(&restarted), "a batch end sealed again under another previous chain");
    assert!(!BatchEnd::genesis(&segment).reaches(&[floor, three, restarted], &three.end()), "a re-signature keeps its batch's previous");
    let detached = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 3, 4, two, leaves(three.seal().chain, &[4]), 4)).unwrap();
    assert!(three.equivocates_with(&detached), "a batch starting where another ends names that end's chain");
    assert!(!floor.end().reaches(&[three, detached], &detached.end()));

    let forger = Signer::generate().unwrap();
    assert_eq!(VerifiedSeal::verify(&segment, &seal(&forger, &segment, 2, 3, two, leaves(two, &[3]), 3)), Err(SealVerificationError::BadSignature));
    assert!(three.committed());
    assert!(!VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 3, two, leaves(two, &[3]), 2)).unwrap().committed(), "an append's seal carries the commit before its batch");
}

#[test]
fn a_reseal_of_the_same_batch_end_under_another_previous_is_equivocation() {
    let writer = Signer::generate().unwrap();
    let segment = genesis(&writer, 1, empty());
    let base = chain_base(segment.id());
    let one = leaves(base, &[1]);
    let two = leaves(one, &[2]);
    let first = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 0, 1, base, one, 1)).unwrap();
    let original = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 1, 2, one, two, 2)).unwrap();
    let resealed = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 1, 2, one, two, 7)).unwrap();
    let rebased = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 1, 2, base, two, 7)).unwrap();
    assert!(resealed.seal().reseals(original.seal()) && !original.equivocates_with(&resealed), "a reseal keeps the original batch's previous");
    assert!(!rebased.seal().reseals(original.seal()), "base to A, A to B, then B resealed after base");
    assert!(original.equivocates_with(&rebased) && rebased.equivocates_with(&original), "one last under two previous chains");
    let start = BatchEnd::genesis(&segment);
    assert!(start.reaches(&[first, original, resealed], &original.end()));
    assert!(!start.reaches(&[first, original, rebased], &original.end()), "the rebased reseal does not extend the path");
}

#[test]
fn a_cut_inside_a_batch_has_the_exact_seal_of_that_batch_and_a_malformed_span_is_refused() {
    let writer = Signer::generate().unwrap();
    let prior_writer = Signer::generate().unwrap();
    let prior = genesis(&prior_writer, 1, empty());
    let prior_base = chain_base(prior.id());
    let prior_chain = leaves(prior_base, &[1, 2, 3]);
    let prior_seal = seal(&prior_writer, &prior, 0, 3, prior_base, prior_chain, 3);
    let identities = TestIdentities::new();
    let replies = prior.members.iter().take(2).map(|member| {
        SignedPosition::sign(&identities.issue(member.keeper, member.zone.clone()), member.store, prior.id(),
            logkeeper_contract::PositionState::Fenced, Lsn(3), prior_chain, 0, logkeeper_contract::ClockBounds::DEFAULT, [0; 32]).unwrap()
    }).collect();
    let segment = genesis(&writer, 4, Predecessor::Segment {
        id: prior.id(), base: Lsn(1), end: Lsn(3), header: Box::new(prior.header()), members: prior.members, chain: prior_chain,
        seal: Some(prior_seal), fence: FenceCertificate { replies }, checkpoint: None,
    });
    let start = chain_base(segment.id());
    let batch = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 3, 7, start, leaves(start, &[4, 5, 6, 7]), 7)).unwrap();
    assert!((4..=7).all(|cut| batch.holds(Lsn(cut))), "every position of the batch (3, 7] is held by its seal");
    assert!(!batch.holds(Lsn(3)) && !batch.holds(Lsn(8)), "the batch end before it and the next position are not");
    let (_, exact) = received(&seal_evidence(&segment, Some(batch.seal()), proto::SealKind::Exact), None);
    assert!(exact.holds(Lsn(5)), "a receipt for a cut at 5 verifies with its genesis alone");

    let evidence = seal_evidence(&segment, Some(batch.seal()), proto::SealKind::Exact);
    let admit = |db: u128| WriterSegment::decode_history("cell", db.to_be_bytes(), segment.id().0.to_be_bytes(), &evidence.genesis, &identities);
    let shared = admit(7).unwrap();
    assert!(shared.verify_exact(5, &evidence.seal).unwrap().commits_through(5));
    assert!(shared.verify_exact(3, &evidence.seal).is_err());
    assert!(shared.verify_exact(8, &evidence.seal).is_err());
    assert!(admit(8).is_err());

    assert!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 3, 3, start, start, 3)).is_ok(), "a beacon before the first batch is empty");
    assert_eq!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 5, 5, start, start, 5)), Err(SealVerificationError::BadSpan), "an empty batch past the first");
    assert_eq!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 7, start, start, 7)), Err(SealVerificationError::BadSpan), "a batch starting below the base");
    assert_eq!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 7, 5, start, start, 7)), Err(SealVerificationError::BadSpan), "a batch ending before it starts");
}

#[test]
fn the_genesis_before_feed_keys_is_refused() {
    let signer = Signer::from_seed(&[7; 32]);
    let current = genesis(&signer, 1, empty());
    let mut old = current.bytes();
    old[..2].copy_from_slice(&(LOG_FORMAT - 1).to_be_bytes());
    assert_eq!(SegmentGenesis::decode(&old), None);
    assert_eq!(SegmentGenesis::decode(&current.bytes()), Some(current));
}


pub fn created_birth_evidence(
    database: [u8; 16], writer_epoch: u64, pool: &str, cell: &str,
) -> proto::CreatedBirthEvidence {
    use rtdb_frame_evidence::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
    let signer = Signer::generate().unwrap();
    let mut genesis = genesis(&signer, 1, empty());
    genesis.log_ref = LogRef {
        cluster: ClusterId::new(cell).unwrap(),
        owner: logkeeper_testkit::test_group(pool),
        log: LogId(u128::from_be_bytes(database)),
    };
    genesis.feed_key = logkeeper_contract::FeedKey::for_log(genesis.log_ref.log);
    let genesis = logkeeper_testkit::bind_writer(genesis);
    let opening = FrameOpening {
        header: FrameHeader::Genesis { segment: genesis.id(),
            coordinates: Default::default(), digest: [3; 32],
            birth: Birth::Created { database: DatabaseId(database), writer_epoch: WriterEpoch(writer_epoch), lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
        },
        record_leaf: [5; 32],
    };
    let root = logkeeper_contract::plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
    let witness = WriterSeal { genesis, seal: Some(seal) };
    created_birth(&SealedBirth::from_batch(SealedFrames::open(witness, vec![opening], logkeeper_contract::Replication::Standard).unwrap()).unwrap()).unwrap()
}

pub fn birth_evidence(
    child: [u8; 16], parent: [u8; 16], position: u64, time_micros: Option<i64>, filter: Option<rtdb_history::fork_scope::ForkScopeFilter>,
) -> proto::ForkBirthEvidence {
    use rtdb_history::lineage::{ForkOrigin, ForkPoint};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
    use rtdb_history::lineage::fork_filter_digest;
    use rtdb_frame_evidence::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
    let signer = Signer::generate().unwrap();
    let mut genesis = genesis(&signer, 1, empty());
    genesis.log_ref.log = LogId(u128::from_be_bytes(child));
    genesis.feed_key = logkeeper_contract::FeedKey::for_log(genesis.log_ref.log);
    let genesis = logkeeper_testkit::bind_writer(genesis);
    let opening = FrameOpening {
        header: FrameHeader::Genesis { segment: genesis.id(),
            coordinates: Default::default(), digest: [3; 32],
            birth: Birth::Forked(ForkedBirth::new(DatabaseId(child), ForkOrigin::Branch {
                from: ForkPoint {
                    cut: TimedCut { basis: Cut::new(parent, position), system_time: time_micros.map_or(Timestamp::MIN, Timestamp) },
                    filter: filter.as_ref().map(|filter| fork_filter_digest(&[4; 32], filter).unwrap().into()),
                },
            }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap()),
        },
        record_leaf: [5; 32],
    };
    let root = logkeeper_contract::plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
    let witness = WriterSeal { genesis, seal: Some(seal) };
    fork_birth(&SealedBirth::from_batch(SealedFrames::open(witness, vec![opening], logkeeper_contract::Replication::Standard).unwrap()).unwrap()).unwrap()
}

#[test]
fn a_created_birth_evidence_binds_database_epoch_and_scope() {
    let created = created_birth_evidence([6; 16], 2, "p", "c");
    let wrapped = proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(created.clone())) };
    let (birth, genesis) = verify_birth(&wrapped).unwrap();
    let opened = birth.created().unwrap();
    assert_eq!(opened, (DatabaseId([6; 16]), WriterEpoch(2)));
    assert_eq!(birth.lineage_policy(), rtdb_history::lineage::LineagePolicy::Mutable);
    assert_eq!((genesis.log_ref.owner.group.as_str(), genesis.log_ref.cluster.as_str()), ("p", "c"));
    let written = segment_replication(&genesis);
    let under = |replication| verify_created_birth_with_replication(&created, replication).map(drop);
    assert_eq!((under(written), under(written.other())), (Ok(()), Err(SealRefused::OtherReplication)));
    let mut edited = created;
    let frame = edited.frame.as_mut().unwrap();
    let mut header = rtdb_frame_evidence::frame_header::FrameHeader::decode(&frame.header).unwrap();
    let rtdb_frame_evidence::frame_header::FrameHeader::Genesis { digest, .. } = &mut header else { panic!("genesis header") };
    digest[0] ^= 1;
    frame.header = header.encode().unwrap().into();
    assert!(matches!(verify_created_birth(&edited), Err(SealRefused::BadSignature)));
}

#[cfg(test)]
fn quorum_proof(trust: &TestIdentities, segment: &SegmentGenesis, at: Lsn, chain: Digest32) -> proto::CommitEvidence {
    use logkeeper_contract::{HeldVotes, PositionState, Stamps};
    use rtdb_frame_evidence::commit_proof::CommitProof;

    let stamps = segment.members.iter().take(2).map(|member| SignedPosition::sign(
        &trust.issue(member.keeper, member.zone.clone()), member.store, segment.id(), PositionState::Open, at, chain,
        0, logkeeper_contract::ClockBounds::DEFAULT, [0; 32],
    ).unwrap()).collect();
    let round = Stamps { segment: segment.id(), nonce: None, stamps };
    let held = HeldVotes::for_end(&round, &[], at, 2).unwrap();
    rtdb_adapter_api::evidence::commit::to_wire(&CommitProof { held: Some(held), ..Default::default() }).unwrap()
}

#[test]
fn an_applied_reply_is_refused_when_any_stated_part_differs_from_the_signed_outcome() {
    use rtdb_adapter_api::evidence::{reply::ReplyVerifier, request::DecisionRequest};
    use rtdb_typed::submit::{self as tx, decision};
    use {rtdb_value::{coord::{Cut, DatabaseId, LogCut, LogId}, timestamp::Timestamp}, rtdb_domain::retry_identity::RetryIdentity};

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, empty());
    let database = DatabaseId(segment.log_ref.log.0.to_be_bytes());
    let retry = RetryIdentity::perpetual([5; 16]).unwrap();
    let mut sent = proto::SubmitRequest {
        retry_identity: Some(rtdb_adapter_api::typed::retry_key_to_wire(&retry)), ..Default::default()
    };
    let request = DecisionRequest::submit(&sent).unwrap();
    sent.require_keeper_quorum = true;
    let strict = DecisionRequest::submit(&sent).unwrap();
    let (binding, principal) = (decision::Binding { salt: [4; 32], request: request.digest() }, [3; 32]);
    let cut = Cut::new(database.0, 2);
    let evidence = tx::Evidence::Applied {
        head: tx::Head { cut: LogCut { log: LogId::of(database), through: cut.version() }, time: Some(Timestamp(2)) },
        branch: tx::Branch::Primary, batch_digest: [9; 32],
        adds: vec![tx::AddResult { mutation_ordinal: 0, effective_delta: 5 }], condition_adds: vec![],
        row_deadlines: vec![tx::RowDeadlineEdited {
            mutation_ordinal: 1,
            address: tx::RowDeadlineAddress {
                key: tx::Key { table: rtdb_value::id::TableRef::new("app", "jobs"), bytes: Bytes::from_static(b"job") }, role: "wake".into(),
            },
            armed: Some(rtdb_history::row_deadline::Armed { at_micros: 7, event_id: uuid::Uuid::from_u128(1) }),
            minimum_arm: Some(tx::DeadlineMinimumArm::Absolute),
        }],
        cancelled: vec![], erasures: vec![[6; 16]], fences: vec![],
    };
    let signed = decision::commitment(
        &binding, &tx::receipt_key(&principal, &retry), &decision::Outcome::Applied { evidence: &evidence, admission: None },
    ).unwrap();
    let receipt = tx::AdapterReceipt {
        basis: cut, system_time: Timestamp(2), adapter: Some(evidence),
        reservation_guard: None, admission: None, decision: Some(binding), replayed: false,
    };
    let Ok(crate::protocol::SubmitResult::Applied(mut honest)) = crate::protocol::receipt_submit(database, &receipt)
        else { panic!("an applied receipt") };
    let (sealed, frame) = decided_frame(&signer, &segment, 0, 3, 2, 0, Some(signed));
    (honest.sealed, honest.frame) = (Some(sealed), Some(frame));

    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("cell", database.0, &trust);
    let check = |verifier: &ReplyVerifier<'_>, applied: &proto::Applied| verifier.applied(applied, &principal, &request);
    let writer = check(&verifier, &honest).unwrap();
    assert_eq!(writer.evidence(), CommitEvidence::CertifiedWriter);
    assert!(writer.keeper_quorum().is_err());
    assert_eq!(check(&verifier, &honest).unwrap().committed().unwrap().version, 2);

    let batch = decode(honest.sealed.as_ref().unwrap(), None).unwrap().1.unwrap();
    let mut held = honest.clone();
    held.commit = Some(quorum_proof(&trust, &segment, batch.last, batch.chain));
    assert!(verifier.applied(&honest, &principal, &strict).is_err());
    assert_eq!(verifier.applied(&held, &principal, &strict).unwrap().evidence(), CommitEvidence::KeeperQuorum);
    assert!(verifier.erased_late(
        &proto::ErasedLate { applied: Some(honest.clone()), acknowledge_by_micros: None }, &principal, &strict,
    ).is_err());
    let quorum = check(&verifier, &held).unwrap();
    assert_eq!(quorum.evidence(), CommitEvidence::KeeperQuorum);
    assert_eq!(quorum.keeper_quorum().unwrap().version, 2);
    let mut contradictory = honest.clone();
    contradictory.commit = Some(quorum_proof(&trust, &segment, batch.last, [9; 32]));
    assert!(check(&verifier, &contradictory).is_err(), "a writer commit cannot hide contradictory keeper votes");

    let early = BatchSeal::sign_batch(
        &signer, segment.id(), batch.last, batch.previous_last, batch.previous, batch.chain, batch.plain_root, Lsn(0),
    );
    let mut replay = honest.clone();
    replay.sealed = Some(seal_evidence(&segment, Some(&early), proto::SealKind::Exact));
    assert!(check(&verifier, &replay).is_err(), "a signature alone cannot establish an original");
    replay.replayed = true;
    let signed_only = check(&verifier, &replay).unwrap();
    assert_eq!(signed_only.evidence(), CommitEvidence::SignedOnly);
    assert_eq!(signed_only.opening().version, 2);
    assert!(signed_only.committed().is_err());
    assert!(check(&verifier, &replay).unwrap().keeper_quorum().is_err());
    assert!(verifier.applied(&replay, &principal, &strict).is_err());
    replay.commit = held.commit.clone();
    assert_eq!(check(&verifier, &replay).unwrap().keeper_quorum().unwrap().version, 2);

    let mut oversized = honest.clone();
    oversized.sealed.as_mut().unwrap().genesis = vec![0; rtdb_frame_evidence::certificate::MAX_GENESIS_BYTES + 1].into();
    assert!(check(&verifier, &oversized).is_err(), "a genesis past the bound is not decoded");
    assert!(verifier.applied(&honest, &principal, &DecisionRequest::detached([8; 32], retry.clone(), false)).is_err(), "another request under the same key");
    assert!(verifier.applied(&honest, &[2; 32], &request).is_err(), "another principal's decision");
    let other_key = RetryIdentity::perpetual([8; 16]).unwrap();
    assert!(verifier.applied(&honest, &principal, &DecisionRequest::detached(binding.request, other_key, false)).is_err(), "another retry key");
    assert!(check(&ReplyVerifier::new("other", database.0, &trust), &honest).is_err());
    let late = |applied: Option<proto::Applied>| verifier.erased_late(
        &proto::ErasedLate { applied, acknowledge_by_micros: Some(5) }, &principal, &request,
    );
    assert_eq!(late(Some(honest.clone())).unwrap().committed().unwrap().version, 2, "a late erase proves the same decision");
    assert_eq!(late(Some(held)).unwrap().keeper_quorum().unwrap().version, 2);
    assert!(late(None).is_err() && late(Some(proto::Applied { erasures: Vec::new(), ..honest.clone() })).is_err());
    let edits: [(&str, fn(&mut proto::Applied)); 9] = [
        ("arm", |applied| applied.took_alternative = true),
        ("digest", |applied| applied.batch_digest = Bytes::from_static(&[8; 32])),
        ("add", |applied| applied.adds[0].effective_delta = 6),
        ("deadline", |applied| applied.row_deadlines.clear()),
        ("erasure", |applied| applied.erasures.clear()),
        ("admission", |applied| applied.write_admission = Some(Default::default())),
        ("time", |applied| applied.cut.as_mut().unwrap().time_micros = Some(3)),
        ("salt", |applied| applied.decision.as_mut().unwrap().salt = Bytes::from_static(&[5; 32])),
        ("opening", |applied| applied.decision = None),
    ];
    for (part, edit) in edits {
        let mut forged = honest.clone();
        edit(&mut forged);
        assert!(check(&verifier, &forged).is_err(), "{part}");
    }
    let (sealed, frame) = sealed_frame(&signer, &segment, 0, 3, 2, 0);
    let unsigned = proto::Applied { sealed: Some(sealed), frame: Some(frame), ..honest };
    assert!(check(&verifier, &unsigned).is_err(), "a frame that commits to no decision");
}

#[test]
fn a_batch_counts_as_committed_only_under_a_signed_commit_that_reaches_it() {
    use rtdb_frame_evidence::{certificate::Invalid, commit_proof::CommitProof};

    let (signer, next_signer) = (Signer::generate().unwrap(), Signer::generate().unwrap());
    let segment = genesis(&signer, 1, empty());
    let trust = TestIdentities::new();
    let start = chain_base(segment.id());
    let (first, second, third) = (leaves(start, &[1, 2]), leaves(start, &[1, 2, 3]), leaves(start, &[1, 2, 3, 4]));
    let batch = |commit| seal(&signer, &segment, 0, 2, start, first, commit);
    let shown = |held: &BatchSeal, proof: &CommitProof| proof.verify(&segment, held, Lsn(2), &trust);
    let links = |links: Vec<BatchSeal>| CommitProof { links, ..Default::default() };

    assert_eq!(shown(&batch(2), &CommitProof::default()), Ok(CommitEvidence::CertifiedWriter));
    assert_eq!(shown(&batch(1), &CommitProof::default()), Ok(CommitEvidence::SignedOnly), "signed before its quorum");
    let later = seal(&signer, &segment, 2, 3, first, second, 2);
    let last = seal(&signer, &segment, 3, 4, second, third, 3);
    assert_eq!(shown(&batch(0), &links(vec![later])), Ok(CommitEvidence::CertifiedWriter));
    assert_eq!(shown(&batch(0), &links(vec![seal(&signer, &segment, 2, 3, first, second, 1), last])), Ok(CommitEvidence::CertifiedWriter));
    assert_eq!(shown(&batch(0), &links(vec![seal(&signer, &segment, 2, 3, first, second, 1)])), Ok(CommitEvidence::SignedOnly));
    assert_eq!(shown(&batch(0), &links(vec![last])), Err(Invalid::Seal), "a gap");
    assert_eq!(shown(&batch(0), &links(vec![seal(&signer, &segment, 2, 3, second, third, 2)])), Err(Invalid::Seal), "another chain");
    assert_eq!(shown(&batch(0), &links(vec![seal(&next_signer, &segment, 2, 3, first, second, 2)])), Err(Invalid::Seal), "another key");

    let header = segment.header();
    let checkpoint = logkeeper_contract::Checkpoint {
        log_ref: segment.log_ref.clone(), through: Lsn(2), chain: first, opaque_root_digest: logkeeper_contract::NO_ROOT,
        evidence: logkeeper_contract::CheckpointEvidence::Committed { genesis: header.clone(), batch_seal: batch(2) },
    };
    let next = genesis(&next_signer, 3, Predecessor::Checkpoint(Box::new(checkpoint.clone())));
    let continued = |next: &SegmentGenesis, commit| {
        let start = chain_base(next.id());
        CommitProof {
            links: vec![],
            held: None,
            successor: Some(Box::new((next.clone(), seal(&next_signer, next, 2, 3, start, leaves(start, &[5]), commit)))),
        }
    };
    assert_eq!(shown(&batch(0), &continued(&next, 3)), Ok(CommitEvidence::CertifiedWriter));
    assert_eq!(shown(&batch(0), &continued(&next, 2)), Err(Invalid::Seal), "the successor committed nothing");
    let elsewhere = genesis(&next_signer, 3, Predecessor::Checkpoint(Box::new(logkeeper_contract::Checkpoint { chain: second, ..checkpoint })));
    assert_eq!(shown(&batch(0), &continued(&elsewhere, 3)), Err(Invalid::Seal), "it continues another end");
    let proof = continued(&next, 3);
    let wire = rtdb_adapter_api::evidence::commit::to_wire(&proof);
    assert_eq!(rtdb_adapter_api::evidence::commit::from_wire(wire.as_ref()), Ok(proof));
}

#[test]
fn a_recorded_refusal_settles_only_the_request_it_answers() {
    use proto::refusal::{self, Reason, outside_window::Side};
    use rtdb_adapter_api::evidence::{reply::ReplyVerifier, request::DecisionRequest};
    use rtdb_typed::submit::{self as tx, decision};
    use {rtdb_value::coord::DatabaseId, rtdb_domain::retry_identity::RetryIdentity};

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, empty());
    let database = DatabaseId(segment.log_ref.log.0.to_be_bytes());
    let retry = RetryIdentity::perpetual([5; 16]).unwrap();
    let mut sent = proto::SubmitRequest {
        retry_identity: Some(rtdb_adapter_api::typed::retry_key_to_wire(&retry)), ..Default::default()
    };
    let request = DecisionRequest::submit(&sent).unwrap();
    sent.require_keeper_quorum = true;
    let strict = DecisionRequest::submit(&sent).unwrap();
    let (binding, principal) = (decision::Binding { salt: [4; 32], request: request.digest() }, [3; 32]);
    let signed = decision::commitment(
        &binding, &tx::receipt_key(&principal, &retry), &decision::Outcome::Refused(decision::RefusalClass::OutsideLate),
    ).unwrap();
    let (sealed, frame) = decided_frame(&signer, &segment, 0, 3, 2, 0, Some(signed));
    let window = |side: Side| Reason::OutsideWindow(refusal::OutsideWindow { side: side.into() });
    let cut = proto::Cut { database_id: Bytes::copy_from_slice(&database.0), position: Some(2), time_micros: Some(2) };
    let honest = proto::SubmitReply {
        database_id: Bytes::copy_from_slice(&database.0),
        outcome: Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::recorded(cut.clone(), window(Side::Late)))),
        refusal_evidence: Some(proto::RecordedRefusalEvidence { sealed: Some(sealed), frame: Some(frame), decision: Some(opening()), ..Default::default() }),
        ..Default::default()
    };
    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("cell", database.0, &trust);
    let check = |reply: &proto::SubmitReply| verifier.refused(reply, &principal, &request);
    let (class, opened) = check(&honest).unwrap();
    assert_eq!(opened.evidence(), CommitEvidence::CertifiedWriter);
    let mut held = honest.clone();
    held.refusal_evidence.as_mut().unwrap().commit = Some(quorum_proof(&trust, &segment, Lsn(3), chain_base(segment.id())));
    assert!(verifier.refused(&honest, &principal, &strict).is_err());
    assert_eq!(verifier.refused(&held, &principal, &strict).unwrap().1.evidence(), CommitEvidence::KeeperQuorum);
    assert_eq!(check(&held).unwrap().1.keeper_quorum().unwrap().version, 2);
    assert_eq!((class, opened.committed().unwrap().version), (decision::RefusalClass::OutsideLate, 2));
    assert!(verifier.refused(&honest, &principal, &DecisionRequest::detached([8; 32], retry.clone(), false)).is_err(), "another request under the same key");
    assert!(verifier.refused(&honest, &[2; 32], &request).is_err(), "another principal");
    assert!(verifier.refused(&honest, &principal, &DecisionRequest::detached(binding.request, RetryIdentity::perpetual([8; 16]).unwrap(), false)).is_err());
    let restated = |cut: proto::Cut, side| proto::SubmitReply {
        outcome: Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::recorded(cut, window(side)))), ..honest.clone()
    };
    assert!(check(&restated(cut.clone(), Side::Early)).is_err(), "another class");
    assert!(check(&restated(proto::Cut { position: Some(3), ..cut.clone() }, Side::Late)).is_err(), "another cut");
    let unrecorded = proto::Refusal { recorded_cut: None, ..proto::Refusal::recorded(cut, window(Side::Late)) };
    assert!(check(&proto::SubmitReply {
        outcome: Some(proto::submit_reply::Outcome::Refusal(unrecorded)), ..honest.clone()
    }).is_err());
    assert!(check(&proto::SubmitReply { refusal_evidence: None, ..honest }).is_err());
}

#[test]
fn an_erased_answer_proves_some_decision_and_never_whose_or_which() {
    use rtdb_adapter_api::evidence::reply::ReplyVerifier;

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, empty());
    let database = segment.log_ref.log.0.to_be_bytes();
    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("cell", database, &trust);
    let cut = |time_micros| proto::Cut { database_id: Bytes::copy_from_slice(&database), position: Some(2), time_micros };
    let reply = |answer: proto::AnswerErased| proto::SubmitReply {
        database_id: Bytes::copy_from_slice(&database), outcome: Some(proto::submit_reply::Outcome::AnswerErased(answer)), ..Default::default()
    };
    let (sealed, frame) = decided_frame(&signer, &segment, 0, 3, 2, 0, Some([8; 32]));
    let proved = proto::AnswerErased { cut: Some(cut(Some(2))), sealed: Some(sealed), frame: Some(frame), commit: None };
    let answer = verifier.erased(&reply(proved.clone())).unwrap();
    let signed = answer.signed.unwrap();
    assert_eq!((answer.rtdb_says_decided_at, signed.at().version, signed.evidence()), (2, 2, CommitEvidence::CertifiedWriter));
    let mut held = proved.clone();
    held.commit = Some(quorum_proof(&trust, &segment, Lsn(3), chain_base(segment.id())));
    let signed = verifier.erased(&reply(held)).unwrap().signed.unwrap();
    assert_eq!((signed.at().version, signed.evidence()), (2, CommitEvidence::KeeperQuorum));

    let bare = verifier.erased(&reply(proto::AnswerErased { cut: Some(cut(None)), ..Default::default() })).unwrap();
    assert_eq!(bare.rtdb_says_decided_at, 2);
    assert!(bare.signed.is_none(), "a position without a frame is RTDB's word alone");

    let (sealed, frame) = sealed_frame(&signer, &segment, 0, 3, 2, 0);
    let refused = [
        ("a frame that commits to no decision", proto::AnswerErased { sealed: Some(sealed), frame: Some(frame), ..proved.clone() }),
        ("a frame at another position", proto::AnswerErased { cut: Some(proto::Cut { position: Some(3), ..cut(Some(3)) }), ..proved.clone() }),
        ("a time the frame does not sign", proto::AnswerErased { cut: Some(cut(Some(9))), ..proved.clone() }),
        ("a time without its frame", proto::AnswerErased { cut: Some(cut(Some(2))), ..Default::default() }),
        ("a frame without its seal", proto::AnswerErased { sealed: None, ..proved.clone() }),
        ("no position", proto::AnswerErased::default()),
    ];
    for (part, answer) in refused {
        assert!(verifier.erased(&reply(answer)).is_err(), "{part}");
    }
    assert!(ReplyVerifier::new("other", database, &trust).erased(&reply(proved)).is_err());
    assert!(verifier.erased(&proto::SubmitReply { database_id: Bytes::copy_from_slice(&database), ..Default::default() }).is_err());
}

#[test]
fn an_answer_without_a_record_is_named_as_rtdbs_word_and_a_stripped_record_is_not() {
    use proto::{refusal::{Effect, Reason}, submit_reply::Outcome};
    use rtdb_adapter_api::evidence::reply::{ReplyVerifier, UnrecordedAnswer};

    let database = [7; 16];
    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("cell", database, &trust);
    let cut = proto::Cut { database_id: Bytes::copy_from_slice(&database), position: Some(5), time_micros: Some(5) };
    let reply = |outcome| proto::SubmitReply {
        database_id: Bytes::copy_from_slice(&database), outcome: Some(outcome), ..Default::default()
    };
    let refusal = |effect: Effect, appended_nothing| proto::Refusal {
        reason: Some(Reason::Unauthorized(Default::default())), effect: effect as i32, appended_nothing, ..Default::default()
    };
    let applied = proto::Applied { cut: Some(cut.clone()), ..Default::default() };
    let validated = proto::Validated { cut: Some(cut.clone()), took_alternative: Some(true) };
    for (outcome, expected) in [
        (Outcome::Refusal(proto::Refusal {
            reason: Some(Reason::AssertFailed(Default::default())), ..refusal(Effect::NotApplied, false)
        }), UnrecordedAnswer::RtdbSaysNotApplied),
        (Outcome::Refusal(refusal(Effect::NotApplied, false)), UnrecordedAnswer::MayHaveApplied),
        (Outcome::Refusal(refusal(Effect::MayHaveApplied, true)), UnrecordedAnswer::RtdbSaysNothingAppended),
        (Outcome::Refusal(refusal(Effect::MayHaveApplied, false)), UnrecordedAnswer::MayHaveApplied),
        (Outcome::Validated(validated.clone()), UnrecordedAnswer::RtdbSaysValidatedAt { position: 5, took_alternative: true }),
    ] {
        assert_eq!(verifier.unrecorded(&reply(outcome)).unwrap(), expected);
    }
    let elsewhere = proto::Cut { database_id: Bytes::from_static(&[8; 16]), ..cut.clone() };
    let late = applied.clone();
    for (part, outcome) in [
        ("a recorded refusal without its proof", Outcome::Refusal(proto::Refusal { recorded_cut: Some(cut.clone()), ..refusal(Effect::NotApplied, false) })),
        ("an unstated effect", Outcome::Refusal(refusal(Effect::Unspecified, false))),
        ("a definite refusal that also claims no append", Outcome::Refusal(refusal(Effect::NotApplied, true))),
        ("an applied batch without its proof", Outcome::Applied(proto::Applied { batch_digest: Bytes::from_static(&[1; 32]), ..applied.clone() })),
        ("an applied reply with its cut alone", Outcome::Applied(applied)),
        ("a validation in another database", Outcome::Validated(proto::Validated { cut: Some(elsewhere), ..validated })),
        ("a late erase", Outcome::ErasedLate(proto::ErasedLate { applied: Some(late), acknowledge_by_micros: Some(1) })),
        ("an erased answer", Outcome::AnswerErased(proto::AnswerErased { cut: Some(cut), ..Default::default() })),
    ] {
        assert!(verifier.unrecorded(&reply(outcome)).is_err(), "{part}");
    }
}

#[test]
fn the_record_of_a_page_stands_at_its_cut_under_a_certified_writer() {
    use proto::read_cut_evidence::{Anchor, Record};
    use rtdb_adapter_api::evidence::{certificate::{PageRecord, sealed_frame as opened}, reply::ReplyVerifier};

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, Predecessor::Empty);
    let database = segment.db.db.0.to_be_bytes();
    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("cell", database, &trust);
    let cut = |position, time_micros| proto::Cut { database_id: Bytes::copy_from_slice(&database), position: Some(position), time_micros };
    let page = |cut, evidence| proto::ReadPage { cut: Some(cut), evidence: Some(evidence), ..Default::default() };

    let (sealed, frame) = sealed_frame(&signer, &segment, 0, 3, 2, 0);
    let digest = opened(&sealed, &frame).unwrap().opening.header.digest();
    let evidence = proto::ReadCutEvidence {
        anchor: Some(Anchor::Record(Record { frame_digest: digest.to_vec().into() })), sealed: Some(sealed), frame: Some(frame),
        ..Default::default()
    };
    let shown = verifier.page_record(&page(cut(2, Some(2)), evidence.clone())).unwrap();
    assert_eq!(shown, PageRecord::Frame { digest, signs_time: true });
    for (part, cut) in [
        ("another position", cut(3, Some(2))), ("another time", cut(2, Some(3))), ("no time", cut(2, None)),
        ("another database", proto::Cut { database_id: Bytes::from_static(&[9; 16]), ..cut(2, Some(2)) }),
    ] {
        assert!(verifier.page_record(&page(cut, evidence.clone())).is_err(), "{part}");
    }
    let renamed = proto::ReadCutEvidence { anchor: Some(Anchor::Record(Record { frame_digest: vec![1; 32].into() })), ..evidence.clone() };
    assert!(verifier.page_record(&page(cut(2, Some(2)), renamed)).is_err(), "a digest of another record");
    assert!(ReplyVerifier::new("other", database, &trust).page_record(&page(cut(2, Some(2)), evidence)).is_err(), "another cell");

    let empty = proto::ReadCutEvidence { anchor: Some(Anchor::Genesis(proto::Empty {})), ..Default::default() };
    assert_eq!(verifier.page_record(&page(cut(0, None), empty.clone())).unwrap(), PageRecord::Empty);
    assert!(verifier.page_record(&page(cut(1, Some(1)), empty)).is_err(), "only the empty cut has no record");
    assert!(verifier.page_record(&proto::ReadPage { cut: Some(cut(0, None)), ..Default::default() }).is_err(), "a page without evidence");
}

#[test]
fn a_signed_cut_names_its_database_and_writer_and_reaches_only_a_committed_cut() {
    use rtdb_adapter_api::evidence::{cut::CutStanding, reply::ReplyVerifier};
    use rtdb_log::{sealed_frame::CommittedTip, writer_seal::WriterSeal};
    let signed_cut = |seal: &WriterSeal| {
        super::signed_cut(&CommittedTip { seal: seal.clone(), frame: None, through: rtdb_value::coord::Version(0) }).unwrap()
    };

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, empty());
    let database = segment.log_ref.log.0.to_be_bytes();
    let base = chain_base(segment.id());
    let cut = |position| proto::Cut { database_id: Bytes::copy_from_slice(&database), position: Some(position), time_micros: Some(1) };
    // The batch ends at 9 and the writer signed 7 as committed.
    let tip = WriterSeal { genesis: segment.clone(), seal: Some(seal(&signer, &segment, 0, 9, base, base, 7)) };
    let signed = signed_cut(&tip);
    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("cell", database, &trust);

    let shown = verifier.signed_cut(&signed, &cut(7), None).unwrap();
    assert_eq!((shown.standing, shown.committed), (CutStanding::Committed, Some(7)));
    assert_eq!((shown.segment.id(), shown.segment.database()), (segment.id().0.to_be_bytes(), database));
    assert!(verifier.signed_cut(&signed, &cut(8), None).is_err(), "a signed batch is not yet a committed one");
    assert!(verifier.signed_cut(&signed, &proto::Cut { database_id: Bytes::from_static(&[9; 16]), ..cut(7) }, None).is_err());
    assert!(ReplyVerifier::new("other", database, &trust).signed_cut(&signed, &cut(7), None).is_err(), "another cell");
    assert!(ReplyVerifier::new("cell", [9; 16], &trust).signed_cut(&signed, &cut(7), None).is_err(), "another database");

    let short = proto::SignedCut { genesis: Bytes::new(), ..signed.clone() };
    assert!(verifier.signed_cut(&short, &cut(7), None).is_err(), "the caller holds no genesis");
    assert!(verifier.signed_cut(&short, &cut(7), Some(&shown.segment)).is_ok());
    let other_signer = Signer::generate().unwrap();
    let other = genesis(&other_signer, 1, empty());
    let forged = seal(&other_signer, &other, 0, 9, chain_base(other.id()), chain_base(other.id()), 9);
    let forged = signed_cut(&WriterSeal { genesis: segment.clone(), seal: Some(forged) });
    assert!(verifier.signed_cut(&forged, &cut(7), None).is_err(), "another segment's writer");
    let held = verifier.signed_cut(&signed_cut(&WriterSeal { genesis: other, seal: None }), &cut(0), None).unwrap().segment;
    assert!(verifier.signed_cut(&short, &cut(7), Some(&held)).is_err(), "a genesis of another segment");

    let unsigned = WriterSeal { genesis: segment, seal: None };
    assert_eq!(exact_evidence(&tip).unwrap().kind(), proto::SealKind::Exact);
    assert!(exact_evidence(&unsigned).is_err(), "an unsigned segment proves no cut");
    let opened = signed_cut(&unsigned);
    let shown = verifier.signed_cut(&opened, &cut(0), None).unwrap();
    assert_eq!((shown.standing, shown.committed), (CutStanding::Opened, None));
    assert!(shown.committed().is_err(), "an opened segment shows no commit");
    assert!(verifier.signed_cut(&opened, &cut(1), None).is_err());
}

#[test]
fn a_signed_cut_of_an_imported_database_reaches_the_versions_its_frame_states() {
    use rtdb_adapter_api::evidence::reply::ReplyVerifier;

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, empty());
    let database = segment.log_ref.log.0.to_be_bytes();
    let cut = |position| proto::Cut { database_id: Bytes::copy_from_slice(&database), position: Some(position), time_micros: Some(1) };
    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("cell", database, &trust);
    let signed = |at, offset| {
        let (sealed, frame) = sealed_frame(&signer, &segment, 0, 9, at, offset);
        proto::SignedCut { segment_id: sealed.segment_id, genesis: sealed.genesis, seal: sealed.seal, frame: Some(frame) }
    };
    // Every frame of the batch states the same distance, so any of them opens the versions of both its ends.
    for at in [1, 9] {
        let shown = verifier.signed_cut(&signed(at, 100), &cut(109), None).unwrap();
        assert_eq!(shown.committed, Some(109));
        assert!(verifier.signed_cut(&signed(at, 100), &cut(110), None).is_err());
    }
    let bare = proto::SignedCut { frame: None, ..signed(9, 100) };
    assert!(verifier.signed_cut(&bare, &cut(10), None).is_err(), "positions alone reach no version above them");
    assert!(verifier.signed_cut(&bare, &cut(9), None).is_ok());

    let foreign = proto::SignedCut { frame: signed(9, 200).frame, ..signed(9, 100) };
    assert!(verifier.signed_cut(&foreign, &cut(9), None).is_err(), "a frame that the sealed batch does not hold");
    let unsealed = proto::SignedCut { seal: Bytes::new(), ..signed(9, 100) };
    assert!(verifier.signed_cut(&unsealed, &cut(0), None).is_err(), "a frame needs the seal of its batch");
}

#[test]
fn an_opened_database_is_refused_under_another_class_cell_or_writer_authority() {
    use rtdb_adapter_api::evidence::reply::ReplyVerifier;
    use rtdb_history::lineage::LineagePolicy;
    struct Refuses;
    impl logkeeper_contract::IdentityVerifier for Refuses {
        fn verify_identity(
            &self, _: logkeeper_contract::KeeperId, _: u64, _: logkeeper_contract::SignKind, _: &[u8], _: &logkeeper_contract::IdentitySignature,
        ) -> Option<logkeeper_contract::Zone> { None }
        fn verify_keeper_node(
            &self, _: logkeeper_contract::KeeperId, _: &ClusterId, _: u64, _: logkeeper_contract::SignKind, _: &[u8], _: &logkeeper_contract::IdentitySignature,
        ) -> bool { false }
        fn verify_caller(
            &self, _: u64, _: logkeeper_contract::SignKind, _: &[u8], _: &logkeeper_contract::IdentitySignature,
        ) -> Option<logkeeper_contract::Caller> { None }
        fn snapshot(&self) -> Option<std::sync::Arc<dyn logkeeper_contract::IdentityVerifier>> { None }
    }
    let birth = proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(created_birth_evidence([6; 16], 2, "p", "c"))) };
    let reply = |lineage_policy: proto::LineagePolicy, birth| proto::ServingScopeReply {
        database_id: Bytes::from_static(&[6; 16]), recovery_coverage: None, lineage_policy: Some(lineage_policy.into()), birth,
        audience_salt: Some(Bytes::from_static(&[0x5c; 32])),
        outcome: Some(proto::serving_scope_reply::Outcome::Scope(proto::ServingScope::placed(
            proto::ScopeRef { database_id: Bytes::from_static(&[6; 16]), writer_epoch: 2 }, "p", "c",
        ))),
    };
    let trust = TestIdentities::new();
    let verifier = ReplyVerifier::new("c", [6; 16], &trust);
    let honest = reply(proto::LineagePolicy::Mutable, Some(birth.clone()));
    let opened = verifier.lineage_policy(&honest, LineagePolicy::Mutable).unwrap();
    assert_eq!(opened.lineage_policy(), LineagePolicy::Mutable);
    let salt = rtdb_history::lineage::AudienceSalt::new([0x5c; 32]);
    assert!(opened.terms().admits(rtdb_history::lineage::Audience::Closed.digest(), salt), "the opener compares the audience it commissioned");
    assert!(!opened.terms().admits(rtdb_history::lineage::Audience::Open.digest(), salt));
    assert!(verifier.lineage_policy(&honest, LineagePolicy::Immutable).is_err());
    assert!(verifier.lineage_policy(&reply(proto::LineagePolicy::Immutable, Some(birth)), LineagePolicy::Immutable).is_err(), "the stated policy is not the signed one");
    assert!(verifier.lineage_policy(&reply(proto::LineagePolicy::Mutable, None), LineagePolicy::Mutable).is_err(), "a policy without its birth");
    assert!(ReplyVerifier::new("other", [6; 16], &trust).lineage_policy(&honest, LineagePolicy::Mutable).is_err());
    assert!(ReplyVerifier::new("c", [6; 16], &logkeeper_contract::NoneRetired::new(std::sync::Arc::new(Refuses))).lineage_policy(&honest, LineagePolicy::Mutable).is_err());
}

#[test]
fn a_birth_header_verifies_without_the_record_key_or_salt() {
    let receipt = birth_evidence([6; 16], [8; 16], 21, Some(77), Some(rtdb_history::fork_scope::ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap()));
    let opened = verify_fork_birth(&receipt).unwrap();
    let cut = opened.branch().unwrap();
    assert_eq!((opened.child().0, cut.cut.basis.database.0, cut.cut.basis.version.0, cut.time_micros()), ([6; 16], [8; 16], 21, Some(77)));
    let mut edited = receipt.clone();
    let frame = edited.frame.as_mut().unwrap();
    let mut header = rtdb_frame_evidence::frame_header::FrameHeader::decode(&frame.header).unwrap();
    let rtdb_frame_evidence::frame_header::FrameHeader::Genesis { digest, .. } = &mut header else { panic!("genesis header") };
    digest[0] ^= 1;
    frame.header = header.encode().unwrap().into();
    assert!(matches!(verify_fork_birth(&edited), Err(SealRefused::BadSignature)));
}

#[test]
fn a_fork_filter_opens_only_with_its_record_salt_and_canonical_selection() {
    use rtdb_history::fork_scope::ForkScopeFilter;

    let rows = || rtdb_value::id::TableRef::new("app", "rows");
    let patients = || rtdb_value::place::Selector::Places([b"patient".to_vec()].into());
    let filter = ForkScopeFilter::builder()
        .select_ids(rows(), patients(), b"100".to_vec(), Some(b"200".to_vec())).unwrap()
        .select_ids(rows(), patients(), b"400".to_vec(), None).unwrap()
        .build().unwrap();
    let evidence = birth_evidence([6; 16], [8; 16], 21, Some(77), Some(filter.clone()));
    let opening = proto::ForkFilterOpening { canonical_filter: filter.split_bytes().unwrap().into(), salt: vec![4; 32].into() };
    assert_eq!(verify_fork_filter_opening(&evidence, &opening).unwrap(), filter);
    let different_filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"patient-100").unwrap();
    let edited = proto::ForkFilterOpening { canonical_filter: different_filter.split_bytes().unwrap().into(), ..opening.clone() };
    assert_eq!(verify_fork_filter_opening(&evidence, &edited), Err(SealRefused::BadSignature));
    let edited = proto::ForkFilterOpening { salt: vec![5; 32].into(), ..opening };
    assert_eq!(verify_fork_filter_opening(&evidence, &edited), Err(SealRefused::BadSignature));
    let retired_single = proto::ForkFilterOpening {
        canonical_filter: br#"{"Prefix":[112,97,116,105,101,110,116]}"#.as_slice().into(),
        salt: vec![4; 32].into(),
    };
    assert_eq!(verify_fork_filter_opening(&evidence, &retired_single), Err(SealRefused::Malformed));
}


pub fn sealed_aligned_restore_entry(
    signer: &Signer,
    seg: &SegmentGenesis,
    fields: rtdb_frame_evidence::frame_header::RestoredControlFields,
    record_salt: [u8; 32],
) -> proto::SealedRestore {
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment, RestoredRecordOpening, restore_open_salt};

    let opening = RestoredRecordOpening { fields, salt: restore_open_salt(&record_salt) };
    let frame_opening = FrameOpening {
        header: FrameHeader::Continuing(ContinuingHeader {
            segment: seg.id(),
            idle_rounds: Vec::new(),
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::aligned_at(fields.marker_position, fields.marker_version).unwrap(),
            digest: [3; 32],
            commitment: Some(HeaderCommitment::Restore(opening.digest().unwrap())),
        }),
        record_leaf: [5; 32],
    };
    seal_restore_entry(signer, seg, frame_opening, opening)
}

fn seal_restore_entry(
    signer: &Signer, seg: &SegmentGenesis, frame_opening: rtdb_frame_evidence::frame_header::FrameOpening,
    opening: rtdb_frame_evidence::frame_header::RestoredRecordOpening,
) -> proto::SealedRestore {
    use rtdb_log::{sealed_frame::{FrameProof, SealedFrames, SealedRestore}, writer_seal::WriterSeal};

    let pos = opening.fields.marker_position.0;
    let root = logkeeper_contract::plain_root(Lsn(pos), [frame_opening.commitment().unwrap()].into_iter()).unwrap();
    let batch = BatchSeal::sign_batch(
        signer,
        seg.id(),
        Lsn(pos),
        Lsn(pos - 1),
        chain_base(seg.id()),
        [8; 32],
        root,
        Lsn(pos),
    );
    let witness = WriterSeal { genesis: seg.clone(), seal: Some(batch) };
    let frames = SealedFrames::open(witness.clone(), vec![frame_opening], logkeeper_contract::Replication::Standard).unwrap();
    let [frame] = <[FrameProof; 1]>::try_from(frames.into_parts().1).unwrap();
    let database_id = Bytes::copy_from_slice(&seg.log_ref.log.0.to_be_bytes());
    sealed_restore(&database_id, &SealedRestore { sealed: witness, frame, opening }).unwrap()
}

#[cfg(test)]
fn exact_floor_evidence(signer: &Signer, seg: &SegmentGenesis, floor_pos: u64) -> proto::RestorableFloor {
    use rtdb_frame_evidence::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::SealedFrames, writer_seal::WriterSeal};
    let database_id = Bytes::copy_from_slice(&seg.log_ref.log.0.to_be_bytes());
    let opening = FrameOpening {
        header: FrameHeader::Continuing(rtdb_frame_evidence::frame_header::ContinuingHeader {
            segment: seg.id(), idle_rounds: Vec::new(), time: rtdb_frame_evidence::frame_header::ContinuingTime::Untimed,
            coordinates: Default::default(), digest: [3; 32], commitment: None,
        }),
        record_leaf: [5; 32],
    };
    let at = Lsn(floor_pos);
    let root = logkeeper_contract::plain_root(at, [opening.commitment().unwrap()].into_iter()).unwrap();
    let batch = BatchSeal::sign_batch(signer, seg.id(), at, Lsn(floor_pos - 1), chain_base(seg.id()), [9; 32], root, at);
    let witness = WriterSeal { genesis: seg.clone(), seal: Some(batch) };
    let frame = SealedFrames::open(witness, vec![opening], logkeeper_contract::Replication::Standard).unwrap().take(at).unwrap();
    proto::RestorableFloor {
        cut: Some(proto::Cut { database_id, position: Some(floor_pos), time_micros: Some(floor_pos as i64) }),
        evidence: Some(proto::restorable_floor::Evidence::Exact(seal_evidence(seg, Some(&batch), proto::SealKind::Exact))),
        exact_frame: Some(frame_evidence(&frame.frame).unwrap()),
    }
}

#[test]
fn restore_chain_refuses_entry_after_birth_terminated_link() {
    use proto::restore_chain_page::End;
    use rtdb_frame_evidence::frame_header::RestoredControlFields;

    let writer = Signer::generate().unwrap();
    let seg = genesis(&writer, 1, empty());
    let db_id = seg.log_ref.log.0.to_be_bytes();

    let fields_a = RestoredControlFields {
        marker_position: Lsn(5),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let fields_b = RestoredControlFields {
        marker_position: Lsn(9),
        marker_version: rtdb_value::coord::Version(9),
        cap_position: rtdb_value::coord::Version(6),
        cap_time_micros: Some(6),
        previous_marker: None,
        restore_time_micros: Some(506),
    };
    let entry_a = sealed_aligned_restore_entry(&writer, &seg, fields_a, [0xa1; 32]);
    let entry_b = sealed_aligned_restore_entry(&writer, &seg, fields_b, [0xb2; 32]);

    let counterexample = proto::RestoreChainPage {
        entries: vec![entry_a.clone(), entry_b],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &counterexample, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromMarker(5), &counterexample, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_reply(&db_id, None, &counterexample, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );

    let single_birth = proto::RestoreChainPage {
        entries: vec![entry_a.clone()],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &single_birth, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Ok((vec![fields_a], VerifiedChainEnd::Birth)),
    );

    let birth_with_floor = proto::RestoreChainPage {
        entries: vec![entry_a.clone()],
        end: Some(End::Floor(exact_floor_evidence(&writer, &seg, 10))),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &birth_with_floor, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );

    let birth_with_next = proto::RestoreChainPage {
        entries: vec![entry_a],
        end: Some(End::NextMarker(1)),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &birth_with_next, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
}

#[test]
fn a_lineage_shows_no_restore_without_the_ones_between() {
    use rtdb_adapter_api::evidence::{lineage::LineageEvidence, reply::ReplyVerifier};
    use rtdb_frame_evidence::frame_header::RestoredControlFields;
    use rtdb_value::coord::Version;

    let writer = Signer::generate().unwrap();
    let seg = genesis(&writer, 1, empty());
    let id = seg.log_ref.log.0.to_be_bytes();
    let trust = TestIdentities::new();
    let fields = |marker, cap, previous: Option<u64>| RestoredControlFields {
        marker_position: Lsn(marker), marker_version: Version(marker), cap_position: Version(cap), cap_time_micros: None,
        previous_marker: previous.map(Version), restore_time_micros: Some(marker as i64),
    };
    let entry = |record| sealed_aligned_restore_entry(&writer, &seg, record, [7; 32]);
    let born = |cell| Some(proto::BirthEvidence {
        birth: Some(proto::birth_evidence::Birth::Created(created_birth_evidence(id, 1, "pool", cell))),
    });
    let (newest, middle, oldest) = (fields(12, 11, Some(10)), fields(10, 9, Some(7)), fields(7, 3, None));
    let read = |birth, restores: &[RestoredControlFields], floor| {
        let kept = LineageEvidence { birth, restores: restores.iter().map(|record| entry(*record)).collect(), floor };
        ReplyVerifier::new("cell", id, &trust).lineage(&kept)
    };

    let whole = read(born("cell"), &[newest, middle, oldest], None).unwrap();
    assert_eq!(whole.restores, [newest, middle, oldest]);
    assert_eq!((whole.birth.created().unwrap().0, whole.born_at), (rtdb_value::coord::DatabaseId(id), Version(1)));
    assert!(read(born("cell"), &[], None).unwrap().restores.is_empty());
    assert_eq!(read(born("cell"), &[newest, middle], Some(8)).unwrap().restores, [newest, middle]);

    assert!(read(born("cell"), &[newest, oldest], None).is_err(), "a restore is left out");
    assert!(read(born("cell"), &[newest, middle], None).is_err(), "the oldest restore is left out without a floor");
    assert!(read(born("cell"), &[newest, middle], Some(6)).is_err(), "the floor retains the restore that is left out");
    assert!(read(born("cell"), &[newest, middle, oldest], Some(8)).is_err(), "nothing lies before the first restore");
    assert!(read(born("cell"), &[fields(1, 0, None)], None).is_err(), "no restore precedes the birth");
    assert!(read(None, &[newest, middle, oldest], None).is_err());
    assert!(read(born("other"), &[newest, middle, oldest], None).is_err(), "another cell gave birth to it");

    let mut edited = LineageEvidence { birth: born("cell"), restores: vec![entry(oldest)], floor: None };
    edited.restores[0].opening = entry(fields(7, 4, None)).opening;
    assert!(ReplyVerifier::new("cell", id, &trust).lineage(&edited).is_err(), "the writer signed another cap");
}

fn birth_without_entries() -> proto::RestoreChainPage {
    proto::RestoreChainPage { entries: Vec::new(), end: Some(proto::restore_chain_page::End::Birth(proto::Empty {})) }
}

#[test]
fn reverse_pages_remember_nonadjacent_caps_and_commit_order() {
    use proto::restore_chain_page::End;
    use rtdb_frame_evidence::{frame_facts::AlignedFacts, frame_header::RestoredControlFields};
    use rtdb_value::coord::Version;

    let writer = Signer::generate().unwrap();
    let seg = genesis(&writer, 1, empty());
    let id = seg.log_ref.log.0.to_be_bytes();
    let fields = |marker, cap, previous: Option<u64>, time| RestoredControlFields {
        marker_position: Lsn(marker),
        marker_version: Version(marker),
        cap_position: Version(cap),
        cap_time_micros: None,
        previous_marker: previous.map(Version),
        restore_time_micros: Some(time),
    };
    let entry = |record, tag| sealed_aligned_restore_entry(&writer, &seg, record, [tag; 32]);
    let start = |cap| {
        let last = fields(12, cap, Some(10), 12);
        let page = proto::RestoreChainPage {
            entries: vec![entry(last, 12), entry(fields(10, 8, Some(7), 10), 10)],
            end: Some(End::NextMarker(7)),
        };
        let (_, end) = verify_restore_chain_page(
            &id, RestoreChainStart::FromHead(Some(&last)), &page, &AlignedFacts,
        ).unwrap();
        let VerifiedChainEnd::More(next) = end else { panic!("missing continuation") };
        assert_eq!(next.marker(), 7);
        next
    };
    let older = |time| proto::RestoreChainPage {
        entries: vec![entry(fields(7, 3, None, time), 7)],
        end: Some(End::Birth(proto::Empty {})),
    };
    let tail = older(7);
    let read = |next, page: &proto::RestoreChainPage| {
        verify_restore_chain_page(&id, RestoreChainStart::Continue(next), page, &AlignedFacts)
    };

    // Both adjacent pairs pass. The oldest interval hides 5 from the first page.
    assert!(verify_restore_chain_page(
        &id, RestoreChainStart::FromMarker(7), &tail, &AlignedFacts,
    ).is_ok());
    assert_eq!(read(start(5), &tail), Err(SealRefused::Discontinuous));
    let next = start(3);
    assert_eq!(read(next.clone(), &tail), Ok((vec![fields(7, 3, None, 7)], VerifiedChainEnd::Birth)));
    assert_eq!(read(next.clone(), &older(10)), Err(SealRefused::Discontinuous));
    let mut other = id;
    other[0] ^= 1;
    assert_eq!(
        verify_restore_chain_page(&other, RestoreChainStart::Continue(next.clone()), &tail, &AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&id[..15], RestoreChainStart::FromHead(None), &birth_without_entries(), &AlignedFacts),
        Err(SealRefused::Malformed),
    );
    let floor = |at| proto::RestoreChainPage {
        entries: Vec::new(),
        end: Some(End::Floor(exact_floor_evidence(&writer, &seg, at))),
    };
    assert_eq!(read(next.clone(), &floor(7)), Err(SealRefused::Discontinuous));
    assert_eq!(read(next.clone(), &floor(8)), Ok((Vec::new(), VerifiedChainEnd::Floor(8))));
    let stalled = proto::RestoreChainPage { entries: Vec::new(), end: Some(End::NextMarker(7)) };
    assert_eq!(read(next, &stalled), Err(SealRefused::Discontinuous));
}

#[test]
fn restore_chain_from_head_refuses_first_entry_differing_from_last_restore() {
    use proto::restore_chain_page::End;
    use rtdb_frame_evidence::frame_header::RestoredControlFields;

    let writer = Signer::generate().unwrap();
    let seg = genesis(&writer, 1, empty());
    let db_id = seg.log_ref.log.0.to_be_bytes();

    let first_fields = RestoredControlFields {
        marker_position: Lsn(4),
        marker_version: rtdb_value::coord::Version(4),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(7),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(4)),
        restore_time_micros: Some(505),
    };
    let first_entry = sealed_aligned_restore_entry(&writer, &seg, first_fields, [0xc1; 32]);
    let second_entry = sealed_aligned_restore_entry(&writer, &seg, second_fields, [0xc2; 32]);

    let full_page = proto::RestoreChainPage {
        entries: vec![second_entry, first_entry.clone()],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &full_page, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Ok((vec![second_fields, first_fields], VerifiedChainEnd::Birth)),
    );

    let older_first_page = proto::RestoreChainPage {
        entries: vec![first_entry],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &older_first_page, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(None), &older_first_page, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );

    let empty_birth = proto::RestoreChainPage {
        entries: Vec::new(),
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &empty_birth, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(None), &empty_birth, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Ok((Vec::new(), VerifiedChainEnd::Birth)),
    );

    let empty_above_last_floor = proto::RestoreChainPage {
        entries: Vec::new(),
        end: Some(End::Floor(exact_floor_evidence(&writer, &seg, 8))),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &empty_above_last_floor, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Ok((Vec::new(), VerifiedChainEnd::Floor(8))),
    );

    let empty_at_last_floor = proto::RestoreChainPage {
        entries: Vec::new(),
        end: Some(End::Floor(exact_floor_evidence(&writer, &seg, 7))),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &empty_at_last_floor, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromMarker(0), &empty_above_last_floor, &rtdb_frame_evidence::frame_facts::AlignedFacts),
        Err(SealRefused::Discontinuous),
    );
}

#[test]
fn keeper_votes_and_the_links_to_them_share_one_proof_limit() {
    use logkeeper_contract::{HeldVotes, PositionState, Stamps};
    use rtdb_frame_evidence::{certificate::Invalid, commit_proof::{CommitProof, MAX_LINKS, link_budget}};

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, empty());
    let trust = TestIdentities::new();
    let mut previous = chain_base(segment.id());
    let batches: Vec<_> = (1..=u64::try_from(MAX_LINKS + 2).unwrap()).map(|at| {
        let chain = leaves(previous, &[1]);
        let batch = seal(&signer, &segment, at - 1, at, previous, chain, 0);
        previous = chain;
        batch
    }).collect();
    let tip = batches.last().unwrap();
    let proof = |start: usize, split: usize| {
        let voted = &batches[split];
        let stamps = segment.members.iter().zip([voted, tip]).map(|(member, batch)| SignedPosition::sign(
            &trust.issue(member.keeper, member.zone.clone()), member.store, segment.id(), PositionState::Open,
            batch.last, batch.chain, 0, logkeeper_contract::ClockBounds::DEFAULT, [0; 32],
        ).unwrap()).collect();
        let round = Stamps { segment: segment.id(), nonce: None, stamps };
        let held = HeldVotes::for_end(&round, &batches[split + 1..], voted.last, 2).unwrap();
        CommitProof { links: batches[start + 1..split + 1].to_vec(), successor: None, held: Some(held) }
    };
    let decode = |proof: &CommitProof| {
        let (links, successor, seal, held) = proof.encode();
        CommitProof::decode(&links, &successor, &seal, &held)
    };
    for split in [1, MAX_LINKS] {
        let exact = proof(1, split);
        assert_eq!(link_budget(exact.held.as_ref()), Some(split - 1));
        assert_eq!(decode(&exact).unwrap().verify(&segment, &batches[1], batches[1].last, &trust), Ok(CommitEvidence::KeeperQuorum));
    }
    for split in [0, MAX_LINKS] {
        let over = proof(0, split);
        let origin = logkeeper_contract::SegmentRef::new(segment.clone());
        assert!(over.held.as_ref().unwrap().check(&origin, &batches[0], &over.links, &trust).is_some());
        assert_eq!(decode(&over), Err(Invalid::Malformed));
        assert_eq!(over.verify(&segment, &batches[0], batches[0].last, &trust), Err(Invalid::Malformed));
    }
}

#[test]
fn a_batch_counts_as_committed_under_the_votes_of_a_quorum_that_held_it() {
    use logkeeper_contract::{HeldVotes, PositionState, Stamps};
    use rtdb_frame_evidence::{certificate::Invalid, commit_proof::CommitProof};

    let signer = Signer::generate().unwrap();
    let segment = genesis(&signer, 1, empty());
    let trust = TestIdentities::new();
    let start = chain_base(segment.id());
    let (first, second) = (leaves(start, &[1, 2]), leaves(start, &[1, 2, 3]));
    let batch = seal(&signer, &segment, 0, 2, start, first, 0);
    let later = seal(&signer, &segment, 2, 3, first, second, 0);
    let vote = |member: &Member, segment: &SegmentGenesis, state, accepted, chain| SignedPosition::sign(
        &trust.issue(member.keeper, member.zone.clone()), member.store, segment.id(), state, Lsn(accepted), chain,
        0, logkeeper_contract::ClockBounds::DEFAULT, [0; 32],
    ).unwrap();
    let round = |stamps| Stamps { segment: segment.id(), nonce: None, stamps };
    let votes = |accepted, chain| {
        let stamps = segment.members.iter().take(2).map(|member| vote(member, &segment, PositionState::Open, accepted, chain)).collect();
        HeldVotes::for_end(&round(stamps), &[], Lsn(accepted), 2).unwrap()
    };
    let shown = |links: Vec<BatchSeal>, held: HeldVotes| {
        let (links, successor, seal, held) = CommitProof { links, successor: None, held: Some(held) }.encode();
        CommitProof::decode(&links, &successor, &seal, &held).unwrap().verify(&segment, &batch, Lsn(2), &trust)
    };

    assert_eq!(CommitProof::default().verify(&segment, &batch, Lsn(2), &trust), Ok(CommitEvidence::SignedOnly), "no signed commit reaches it");
    assert_eq!(shown(vec![], votes(2, first)), Ok(CommitEvidence::KeeperQuorum));
    assert_eq!(shown(vec![later], votes(3, second)), Ok(CommitEvidence::KeeperQuorum), "votes for a later batch hold this one");
    assert_eq!(shown(vec![], votes(3, second)), Err(Invalid::Seal), "the batch between is missing");
    assert_eq!(shown(vec![], votes(2, second)), Err(Invalid::Seal), "votes for another chain");
    let claimed = seal(&signer, &segment, 0, 2, start, first, 2);
    let invalid = CommitProof { held: Some(votes(2, second)), ..Default::default() };
    assert_eq!(invalid.verify(&segment, &claimed, Lsn(2), &trust), Err(Invalid::Seal),
        "a valid writer commit cannot hide contradictory keeper votes");
    let fenced = segment.members.iter().take(2).map(|member| vote(member, &segment, PositionState::Fenced, 2, first)).collect();
    assert_eq!(HeldVotes::for_end(&round(fenced), &[], Lsn(2), 2), None, "a fenced segment gives no set");
    assert_eq!(CommitProof::decode::<&[u8]>(&[], &[], &[], &[2]), Err(Invalid::Malformed));
}

#[cfg(test)]
mod birth_cut {
    use rtdb_adapter_api::evidence::{certificate::{ClientState, verify_birth_cut, verify_read_page}, reply::ReplyVerifier};
    use rtdb_frame_evidence::certificate::{ReadKind, Selection, Verdict};
    use rtdb_frame_evidence::frame_header::{FrameCoordinates, FrameHeader, FrameOpening};
    use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement, BirthTerms, ForkOrigin, ForkPoint, LossStart};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
    use super::*;

    const SOURCE: [u8; 16] = [8; 16];
    const ROOT: [u8; 32] = [9; 32];
    const VERSION: u64 = 40;
    const TIME: i64 = 77;

    fn child() -> DatabaseId { DatabaseId(LogId(7).0.to_be_bytes()) }

    fn terms() -> BirthTerms { BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32])) }

    fn point(source: [u8; 16]) -> ForkPoint {
        ForkPoint { cut: TimedCut { basis: Cut::new(source, VERSION), system_time: Timestamp(TIME) }, filter: None }
    }

    fn successor(source: [u8; 16]) -> ForkedBirth {
        ForkedBirth::new(child(), ForkOrigin::SucceedsLoss { lost: DatabaseId(source), start: LossStart::At(point(source)) }, terms()).unwrap()
    }

    fn branch() -> ForkedBirth { ForkedBirth::new(child(), ForkOrigin::Branch { from: point(SOURCE) }, terms()).unwrap() }

    fn import() -> ForkedBirth { ForkedBirth::imported(child(), DatabaseId(SOURCE), point(SOURCE), ROOT, terms()).unwrap() }

    /// The segment that a child begins on. Its genesis names the child's own birth root, and its first version follows the
    /// last one that the child inherits.
    fn forked_segment(signer: &Signer) -> SegmentGenesis {
        genesis(signer, 1, Predecessor::Empty { opaque_root_digest: ROOT })
    }

    /// `birth` as the frame `after` positions into its segment, alone in its batch.
    fn evidence(signer: &Signer, genesis: &SegmentGenesis, birth: ForkedBirth, offset: i64, after: u64) -> proto::ReadCutEvidence {
        let opening = FrameOpening {
            header: FrameHeader::Genesis {
                segment: genesis.id(), coordinates: FrameCoordinates::aligned(offset), digest: [3; 32], birth: Birth::Forked(birth),
            },
            record_leaf: [5; 32],
        };
        let at = Lsn(genesis.base.0 + after);
        let root = logkeeper_contract::plain_root(at, [opening.commitment().unwrap()].into_iter()).unwrap();
        let chain = chain_base(genesis.id());
        let batch = BatchSeal::sign_batch(signer, genesis.id(), at, Lsn(at.0 - 1), chain, chain, root, at);
        proto::ReadCutEvidence {
            anchor: Some(proto::read_cut_evidence::Anchor::Birth(proto::read_cut_evidence::Birth {
                frame_digest: Bytes::copy_from_slice(&opening.header.digest()),
            })),
            sealed: Some(seal_evidence(genesis, Some(&batch), proto::SealKind::Exact)),
            certificate: None,
            frame: Some(proto::FrameEvidence {
                header: opening.header.encode().unwrap().into(), record_leaf: Bytes::from_static(&[5; 32]),
                batch_index: 0, siblings: Vec::new(),
            }),
        }
    }

    fn cut(position: u64) -> proto::Cut {
        proto::Cut { database_id: Bytes::copy_from_slice(&child().0), position: Some(position), time_micros: Some(TIME) }
    }

    fn no_custody(position: u64) -> Option<proto::EdepEvidence> {
        use rtdb_adapter_api::evidence::edep;
        edep::encode(None, edep::Opening::SingleLog, position).unwrap()
    }

    fn page(evidence: proto::ReadCutEvidence, cut: proto::Cut) -> proto::ReadPage {
        proto::ReadPage { edep_evidence: no_custody(cut.position.unwrap()), cut: Some(cut), evidence: Some(evidence), ..Default::default() }
    }

    #[test]
    fn the_birth_record_opens_exactly_its_cut_and_returns_the_origin_and_the_root() {
        let signer = Signer::generate().unwrap();
        let (forked, first) = (forked_segment(&signer), genesis(&signer, 1, empty()));
        let trust = TestIdentities::new();
        for (segment, birth, offset) in [(&forked, successor(SOURCE), VERSION as i64), (&forked, branch(), VERSION as i64), (&first, import(), VERSION as i64)] {
            let evidence = evidence(&signer, segment, birth, offset, 0);
            let opened = verify_birth_cut(&evidence, &cut(VERSION), child().0).unwrap();
            assert_eq!((opened.birth, opened.root), (birth, Some(ROOT)));
            assert_eq!(ReplyVerifier::new("cell", child().0, &trust).birth_cut(&page(evidence.clone(), cut(VERSION))).unwrap(), opened);
            assert!(ReplyVerifier::new("other", child().0, &trust).birth_cut(&page(evidence.clone(), cut(VERSION))).is_err());
            assert!(crate::protocol::fields::read_provenance(&cut(VERSION), Some(&evidence), true).is_ok());
            for at in [VERSION - 1, VERSION + 1, 1, 0] {
                assert!(verify_birth_cut(&evidence, &cut(at), child().0).is_err(), "the record says nothing of version {at}");
                assert!(crate::protocol::fields::read_provenance(&cut(at), Some(&evidence), true).is_err());
            }
            let untimed = proto::Cut { time_micros: Some(TIME + 1), ..cut(VERSION) };
            assert!(verify_birth_cut(&evidence, &untimed, child().0).is_err(), "another time than the signed one");
        }
    }

    #[test]
    fn only_a_certified_sparse_birth_at_the_registry_cursor_skips_comparisons() {
        let signer = Signer::generate().unwrap();
        let trust = TestIdentities::new();
        let verifier = ReplyVerifier::new("cell", child().0, &trust);
        let root = VERSION + 100;
        let segment = forked_segment(&signer);
        let sparse = evidence(&signer, &segment, branch(), root as i64, 0);
        assert_eq!(verifier.registry_comparison_base(None, VERSION).unwrap(), VERSION);
        assert_eq!(verifier.registry_comparison_base(Some(&sparse), VERSION).unwrap(), root);
        for cursor in [0, VERSION] {
            let from = ForkPoint {
                cut: TimedCut {
                    basis: Cut::new(SOURCE, cursor),
                    system_time: if cursor == 0 { Timestamp::MIN } else { Timestamp(TIME) },
                },
                filter: Some(rtdb_history::lineage::FilterDigest([4; 32])),
            };
            let filtered = ForkedBirth::new(child(), ForkOrigin::Branch { from }, terms()).unwrap();
            let proof = evidence(&signer, &segment, filtered, root as i64, 0);
            assert_eq!(verifier.registry_comparison_base(Some(&proof), cursor).unwrap(), root);
        }
        for at in [0, VERSION - 1, VERSION + 1, root] {
            assert!(verifier.registry_comparison_base(Some(&sparse), at).is_err());
        }
        assert!(ReplyVerifier::new("other", child().0, &trust).registry_comparison_base(Some(&sparse), VERSION).is_err());
        assert!(ReplyVerifier::new("cell", SOURCE, &trust).registry_comparison_base(Some(&sparse), VERSION).is_err());
        let dense = evidence(&signer, &forked_segment(&signer), branch(), VERSION as i64, 0);
        assert!(verifier.registry_comparison_base(Some(&dense), VERSION).is_err());
        let imported = evidence(&signer, &genesis(&signer, 1, empty()), import(), VERSION as i64, 0);
        assert!(verifier.registry_comparison_base(Some(&imported), VERSION).is_err());
        let mut damaged = sparse;
        damaged.frame = None;
        assert!(verifier.registry_comparison_base(Some(&damaged), VERSION).is_err());
    }

    #[test]
    fn an_inherited_cut_lies_at_or_below_the_birth() {
        use rtdb_adapter_api::evidence::certificate::verify_inherited_cut;
        let signer = Signer::generate().unwrap();
        let first = genesis(&signer, 1, empty());
        let evidence = evidence(&signer, &first, import(), VERSION as i64, 0);
        for at in [1, VERSION - 1, VERSION] {
            assert!(verify_inherited_cut(&evidence, &cut(at), child().0).is_ok());
        }
        for at in [0, VERSION + 1] {
            assert!(verify_inherited_cut(&evidence, &cut(at), child().0).is_err());
        }
        assert!(verify_inherited_cut(&evidence, &cut(VERSION - 1), SOURCE).is_err());
    }

    /// Unrun. A successor answers for an erase of the database that was lost. The client takes the other name only with the signed
    /// birth that leads there.
    #[test]
    fn a_receipt_of_an_ancestor_is_taken_only_with_the_signed_birth_that_leads_there() {
        use rtdb_adapter_api::evidence::purge::{self, AcceptedAssurance};
        use rtdb_trust::capability::PoolSigner;
        let (signer, trust, pool) = (Signer::generate().unwrap(), TestIdentities::new(), PoolSigner::new(1, &[7; 32]));
        let birth = evidence(&signer, &forked_segment(&signer), successor(SOURCE), VERSION as i64, 0);
        let opened = |issuer: [u8; 16], position: u64, lineage: Vec<proto::ReadCutEvidence>| {
            let erasure = rtdb_typed::submit::erasure_id(position, 0);
            let mut receipt = proto::PurgeReceipt {
                erasure: Bytes::copy_from_slice(&erasure),
                erased: Some(proto::Cut { database_id: Bytes::copy_from_slice(&issuer), position: Some(position), time_micros: Some(TIME) }),
                ..Default::default()
            };
            purge::seal(&mut receipt, "cell", "pool", &pool).unwrap();
            let reply = proto::EraseStatusReply {
                database_id: Bytes::copy_from_slice(&child().0), issuer_lineage: lineage,
                outcome: Some(proto::erase_status_reply::Outcome::Purged(receipt)), ..Default::default()
            };
            ReplyVerifier::new("cell", child().0, &trust)
                .purged_erase(&reply, &erasure, "pool", &pool.slot(), AcceptedAssurance::Any).map(|(_, issuer)| issuer)
        };
        assert_eq!(opened(SOURCE, VERSION, vec![birth.clone()]).unwrap(), SOURCE);
        assert_eq!(opened(child().0, VERSION + 1, Vec::new()).unwrap(), child().0);
        assert!(opened(SOURCE, VERSION, Vec::new()).is_err(), "a name on the node's word");
        assert!(opened([6; 16], VERSION, vec![birth.clone()]).is_err(), "the birth names another source");
        assert!(opened(SOURCE, VERSION + 1, vec![birth.clone()]).is_err(), "a position after the birth");
        assert!(opened(SOURCE, VERSION, vec![birth.clone(), birth]).is_err(), "a birth of the wrong child");
    }

    #[test]
    fn a_birth_never_passes_for_a_record_of_its_cut() {
        let signer = Signer::generate().unwrap();
        let evidence = evidence(&signer, &forked_segment(&signer), successor(SOURCE), VERSION as i64, 0);
        let selection = Selection { tables: Vec::new(), windows: Vec::new() };
        let ordinary = |evidence: proto::ReadCutEvidence| verify_read_page(
            &page(evidence, cut(VERSION)), child().0, &selection, &ReadKind::Exact, &mut ClientState::default(),
        );
        assert!(ordinary(evidence.clone()).is_err(), "a caller that asks for a record gets no birth");
        let proto::read_cut_evidence::Anchor::Birth(birth) = evidence.anchor.clone().unwrap() else { unreachable!() };
        let relabelled = proto::ReadCutEvidence {
            anchor: Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record { frame_digest: birth.frame_digest })),
            ..evidence
        };
        assert!(ordinary(relabelled.clone()).is_err(), "nor under the name of a record");
        assert!(verify_birth_cut(&relabelled, &cut(VERSION), child().0).is_err());
        assert!(crate::protocol::fields::read_provenance(&cut(VERSION), Some(&relabelled), true).is_err());
    }

    /// The record is a frame of its own version, one above the cut it states, as a read and a page that end there name it.
    #[test]
    fn a_birth_record_is_the_frame_of_its_own_version_and_of_no_other() {
        let signer = Signer::generate().unwrap();
        let (forked, first) = (forked_segment(&signer), genesis(&signer, 1, empty()));
        let whole = Selection { tables: Vec::new(), windows: Vec::new() };
        let record = |mut evidence: proto::ReadCutEvidence| {
            use proto::read_cut_evidence::{Anchor, Record};
            let Some(Anchor::Birth(birth)) = evidence.anchor.take() else { panic!("a birth anchor") };
            evidence.anchor = Some(Anchor::Record(Record { frame_digest: birth.frame_digest }));
            evidence
        };
        let read = |evidence: &proto::ReadCutEvidence, at| verify_read_page(
            &page(evidence.clone(), cut(at)), child().0, &whole, &ReadKind::Exact, &mut ClientState::default(),
        );
        for (segment, birth, offset) in [(&forked, successor(SOURCE), VERSION as i64), (&forked, branch(), VERSION as i64), (&first, import(), VERSION as i64)] {
            let own = record(evidence(&signer, segment, birth, offset, 0));
            assert!(crate::protocol::fields::read_provenance(&cut(VERSION + 1), Some(&own), true).is_ok(), "what the server lets out");
            assert_eq!(read(&own, VERSION + 1).unwrap(), Some(Verdict::SingleLog { at: segment.base.0 }), "opens at the client");
            for at in [VERSION, VERSION + 2] {
                assert!(read(&own, at).is_err(), "the record is no frame of version {at}");
            }
            let end = |at| proto::RowChangePage {
                after: VERSION, through: Some(cut(at)), sealed: own.sealed.clone(), frame: own.frame.clone(),
                edep_evidence: no_custody(at), ..Default::default()
            };
            let change = |at| rtdb_adapter_api::evidence::certificate::verify_change_page(
                &end(at), child().0, VERSION, &whole, &mut ClientState::default(),
            );
            assert!(change(VERSION + 1).is_ok() && change(VERSION + 2).is_err());
        }
        let late = record(evidence(&signer, &forked, successor(SOURCE), VERSION as i64, 1));
        assert!(read(&late, VERSION + 2).is_err(), "a birth stands only at the start of its segment");
    }

    #[test]
    fn a_birth_of_another_source_database_origin_or_place_is_told_apart() {
        let signer = Signer::generate().unwrap();
        let segment = forked_segment(&signer);
        let opened = |birth| verify_birth_cut(&evidence(&signer, &segment, birth, VERSION as i64, 0), &cut(VERSION), child().0).unwrap();
        assert_eq!(opened(successor(SOURCE)).succeeds_loss().unwrap(), DatabaseId(SOURCE));
        assert_eq!(opened(successor([6; 16])).succeeds_loss().unwrap(), DatabaseId([6; 16]), "the caller compares the source it lost");
        assert!(opened(branch()).succeeds_loss().is_err(), "a branch does not stand in for a loss successor");

        let honest = evidence(&signer, &segment, successor(SOURCE), VERSION as i64, 0);
        let other = proto::Cut { database_id: Bytes::from_static(&SOURCE), ..cut(VERSION) };
        assert!(verify_birth_cut(&honest, &other, SOURCE).is_err(), "the source's own cut is not this record's");
        assert!(verify_birth_cut(&honest, &cut(VERSION), SOURCE).is_err());
        assert!(verify_birth_cut(&honest, &other, child().0).is_err());

        let late = evidence(&signer, &segment, successor(SOURCE), VERSION as i64, 1);
        assert!(verify_birth_cut(&late, &cut(VERSION), child().0).is_err(), "a birth is the first frame of its segment");
        let forger = Signer::generate().unwrap();
        assert!(verify_birth_cut(&evidence(&forger, &segment, successor(SOURCE), VERSION as i64, 0), &cut(VERSION), child().0).is_err());
        let first = genesis(&signer, 1, empty());
        assert!(verify_birth_cut(&evidence(&signer, &first, import(), 0, 0), &cut(VERSION), child().0).is_err(),
            "an import numbers its versions from its cut");
    }

    /// A lane that starts below the birth takes two inherited pages, then one of this database's own frames.
    #[test]
    fn a_lane_that_starts_below_the_birth_passes_it() {
        let signer = Signer::generate().unwrap();
        let segment = forked_segment(&signer);
        let birth = evidence(&signer, &segment, successor(SOURCE), VERSION as i64, 0);
        let trust = TestIdentities::new();
        let verifier = ReplyVerifier::new("cell", child().0, &trust);
        let interests = crate::protocol::interests::InterestIndex::<()>::default();
        let feed = |after| crate::protocol::decode::data::DecodedChangesOpen::try_from(&proto::ChangesOpen {
            database_id: Bytes::copy_from_slice(&child().0), after, require_seal_evidence: true, until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
        }).unwrap();
        let served = |page: &proto::RowChangePage, after| crate::verbs::data::change_page(page, &feed(after), after, None, &interests).is_ok();
        let ordinary = |page: &proto::RowChangePage, after| rtdb_adapter_api::evidence::certificate::verify_change_page(
            page, child().0, after, &Selection { tables: Vec::new(), windows: Vec::new() }, &mut ClientState::default(),
        ).is_ok();
        let inherited = |after, through| proto::RowChangePage {
            after, through: Some(cut(through)), inherited: Some(birth.clone()), edep_evidence: no_custody(through), ..Default::default()
        };
        for (after, through) in [(VERSION - 9, VERSION - 5), (VERSION - 5, VERSION)] {
            let page = inherited(after, through);
            assert!(served(&page, after));
            assert_eq!(verifier.inherited_page(&page, after).unwrap().succeeds_loss().unwrap(), DatabaseId(SOURCE));
            assert!(!ordinary(&page, after), "it does not pass for a sealed page");
            assert!(verifier.inherited_page(&page, after + 1).is_err(), "another resume position");
            let bare = proto::RowChangePage { inherited: None, ..page };
            assert!(!served(&bare, after) && !ordinary(&bare, after), "a page without evidence never leaves as a sealed one");
        }
        let past = inherited(VERSION, VERSION + 2);
        assert!(!served(&past, VERSION) && verifier.inherited_page(&past, VERSION).is_err(), "the record vouches for nothing above its cut");
        let late = proto::RowChangePage { through: Some(proto::Cut { time_micros: Some(TIME + 1), ..cut(VERSION) }), ..inherited(VERSION - 5, VERSION) };
        assert!(verifier.inherited_page(&late, VERSION - 5).is_err(), "at the birth cut the time is signed");

        let (sealed, frame) = sealed_frame(&signer, &segment, 1, 2, 2, VERSION as i64);
        let own = proto::RowChangePage {
            after: VERSION, through: Some(cut(VERSION + 2)), sealed: Some(sealed), frame: Some(frame),
            edep_evidence: no_custody(VERSION + 2), ..Default::default()
        };
        assert!(served(&own, VERSION));
        assert!(verifier.inherited_page(&own, VERSION).is_err());
        let both = proto::RowChangePage { inherited: Some(birth.clone()), ..own };
        assert!(!served(&both, VERSION) && !ordinary(&both, VERSION), "a page carries one kind of evidence");
    }

    #[test]
    fn a_page_states_the_time_that_its_frame_signs() {
        let signer = Signer::generate().unwrap();
        let segment = genesis(&signer, 1, empty());
        let (sealed, frame) = sealed_frame(&signer, &segment, 0, 3, 2, VERSION as i64);
        let header = rtdb_frame_evidence::frame_header::FrameHeader::decode(&frame.header).unwrap();
        let signed = header.system_time().unwrap().unwrap().0;
        let whole = Selection { tables: Vec::new(), windows: Vec::new() };
        let own = proto::ReadCutEvidence {
            sealed: Some(sealed), frame: Some(frame), ..crate::protocol::pages::cut_evidence(Some(header.digest()), None)
        };
        let at = |time_micros| proto::Cut { time_micros, ..cut(VERSION + 2) };
        let read = |time_micros| verify_read_page(
            &page(own.clone(), at(time_micros)), child().0, &whole, &ReadKind::Exact, &mut ClientState::default(),
        );
        let change = |time_micros| rtdb_adapter_api::evidence::certificate::verify_change_page(
            &proto::RowChangePage {
                after: VERSION, through: Some(at(time_micros)), sealed: own.sealed.clone(), frame: own.frame.clone(),
                edep_evidence: no_custody(VERSION + 2), ..Default::default()
            },
            child().0, VERSION, &whole, &mut ClientState::default(),
        );
        assert!(read(Some(signed)).is_ok() && change(Some(signed)).is_ok());
        for other in [None, Some(signed + 1), Some(signed - 1)] {
            assert!(read(other).is_err() && change(other).is_err(), "{other:?}");
        }
    }

    /// An import counts its versions on from its cut, so version 42 is its log position 2.
    #[test]
    fn an_import_proves_its_own_later_positions_by_version() {
        let signer = Signer::generate().unwrap();
        let segment = genesis(&signer, 1, empty());
        let (sealed, frame) = sealed_frame(&signer, &segment, 0, 3, 2, VERSION as i64);
        let digest = rtdb_frame_evidence::frame_header::FrameHeader::decode(&frame.header).unwrap().digest();
        let evidence = proto::ReadCutEvidence {
            sealed: Some(sealed), frame: Some(frame), ..crate::protocol::pages::cut_evidence(Some(digest), None)
        };
        let provenance = |position| crate::protocol::fields::read_provenance(&cut(position), Some(&evidence), true);
        assert!(provenance(VERSION + 2).is_ok());
        for wrong in [2, VERSION + 1, VERSION + 3] {
            assert!(provenance(wrong).is_err(), "the frame is not of version {wrong}");
        }
        let feed = proto::ChangesOpen {
            database_id: Bytes::copy_from_slice(&child().0), after: VERSION + 1, require_seal_evidence: true, until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
        };
        let feed = crate::protocol::decode::data::DecodedChangesOpen::try_from(&feed).unwrap();
        let interests = crate::protocol::interests::InterestIndex::<()>::default();
        let changes = |through| proto::RowChangePage {
            after: VERSION + 1, through: Some(cut(through)), sealed: evidence.sealed.clone(), frame: evidence.frame.clone(), ..Default::default()
        };
        crate::verbs::data::change_page(&changes(VERSION + 2), &feed, VERSION + 1, None, &interests).unwrap();
        assert!(crate::verbs::data::change_page(&changes(VERSION + 3), &feed, VERSION + 1, None, &interests).is_err());
    }
}

#[cfg(test)]
mod audited_page {
    use rtdb_adapter_api::{
        evidence::audit::{canonical_row_bytes, verify_audited_read_page},
        typed::rows::{ReadExtra, ReadExtras, encode},
    };
    use {rtdb_frame_evidence::{audit::{AuditScope, PUBLICATION_DIR_COMMITMENT_PREFIX, audit_dir_commitment, audit_page_leaf, audit_row_leaf, catalog_page_digest}, frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, audit_row_salt, hiding_digest, record_leaf}}, rtdb_history::merkle::{RangeProof, TreeRoot}};
    use rtdb_typed::model::{ColumnDef, ColumnType, Row, TableDef, TableName, ValidTime, Value};
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use proto::row_audit_proof::Source;

    const DATABASE: [u8; 16] = 7u128.to_be_bytes();

    fn wire(bytes: &[u8]) -> Bytes { Bytes::copy_from_slice(bytes) }

    /// The frame at `at`, alone in its batch, that seals `plaintext`.
    fn frame(signer: &Signer, segment: &SegmentGenesis, at: u64, salt: [u8; 32], plaintext: &[u8]) -> proto::owner_frame::Sealed {
        let opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader {
                segment: segment.id(), idle_rounds: Vec::new(), time: ContinuingTime::Committed(Timestamp(at as i64)),
                coordinates: FrameCoordinates::aligned(0), digest: hiding_digest(&salt, plaintext), commitment: None,
            }),
            record_leaf: record_leaf(&salt, plaintext),
        };
        let root = logkeeper_contract::plain_root(Lsn(at), std::iter::once(opening.commitment().unwrap())).unwrap();
        let chain = chain_base(segment.id());
        let batch = BatchSeal::sign_batch(signer, segment.id(), Lsn(at), Lsn(at - 1), chain, chain, root, Lsn(at));
        proto::owner_frame::Sealed {
            sealed: Some(seal_evidence(segment, Some(&batch), proto::SealKind::Exact)),
            frame: Some(proto::FrameEvidence {
                header: opening.header.encode().unwrap().into(), record_leaf: wire(&opening.record_leaf), batch_index: 0, siblings: Vec::new(),
            }),
        }
    }

    fn opening(salt: [u8; 32], plaintext: &[u8]) -> proto::AuditRecordOpening {
        proto::AuditRecordOpening { record_salt: wire(&salt), record_plaintext: wire(plaintext), commitment_offset: Some(4) }
    }

    fn tree(root: TreeRoot) -> Option<proto::AuditTreeRoot> { Some(proto::AuditTreeRoot { root: wire(&root.root), size: root.size }) }

    fn only(leaf: [u8; 32]) -> (TreeRoot, Option<proto::AuditRangeProof>) {
        let proof = RangeProof::prove(&[leaf], 0, 1).unwrap();
        let siblings = |hashes: &[[u8; 32]]| hashes.iter().map(|hash| wire(hash)).collect();
        (TreeRoot::of(&[leaf]), Some(proto::AuditRangeProof { first: proof.first, left: siblings(&proof.left), right: siblings(&proof.right) }))
    }

    fn rows(origin: u64) -> (Vec<u8>, proto::Answer) {
        let def = TableDef {
            table: TableName::new("app", "audited").unwrap(),
            columns: vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None }],
            valid_mode: true.into(), expires: true, indexes: Vec::new(), place_by: None,
        };
        let row = Row {
            id: vec![origin as u8], place: Vec::new(), units: Default::default(), valid: ValidTime { from: 1, to: None }, expires: None,
            columns: [("n".to_owned(), Value::Int64(42))].into(),
        };
        let bytes = canonical_row_bytes(&row, origin);
        let arrow_ipc = encode(&def, &[row], Some(ReadExtras::Rows(&[ReadExtra { origin, ..Default::default() }]))).unwrap();
        let rows = proto::answer::Rows { arrow_ipc, ..Default::default() };
        (bytes, proto::Answer { answer: Some(proto::answer::Answer::Rows(rows)), ..Default::default() })
    }

    /// A page at version 2 with a row that version 2 wrote and one of a file that version 1 published, each bound.
    fn page(signer: &Signer, segment: &SegmentGenesis) -> proto::ReadPage {
        let (live_bytes, live_answer) = rows(2);
        let (salt, row_salt) = ([5; 32], audit_row_salt(&[5; 32]));
        let (row_root, row_proof) = only(audit_row_leaf(&row_salt, 0, &live_bytes));
        let record = [b"row:".as_slice(), &row_root.root].concat();
        let origin = frame(signer, segment, 2, salt, &record);
        let live = proto::LiveRowProof {
            row_index: 0, row_salt: wire(&row_salt), row_root: tree(row_root), row_proof, origin_frame: Some(origin.clone()),
            record_opening: Some(opening(salt, &record)),
        };

        let (kept_bytes, kept_answer) = rows(1);
        let (page_salt, page_digest, dir_salt) = ([1; 32], [2; 32], [3; 32]);
        let (row_root, row_proof) = only(audit_row_leaf(&page_salt, 0, &kept_bytes));
        let (dir_tree, dir_proof) = only(audit_page_leaf(0, &page_digest, &page_salt, &row_root));
        let file = [PUBLICATION_DIR_COMMITMENT_PREFIX.as_slice(), &audit_dir_commitment(&dir_salt, &dir_tree)].concat();
        let table = catalog_page_digest(&file);
        let top = catalog_page_digest(&table);
        let top_digest = catalog_page_digest(&top);
        let record = [b"top:".as_slice(), &top_digest].concat();
        let persisted = proto::PageRowProof {
            row_index: 0, page_salt: wire(&page_salt), row_root: tree(row_root), row_proof, page_index: 0, page_digest: wire(&page_digest),
            dir_salt: wire(&dir_salt), dir_tree: tree(dir_tree), dir_proof,
            catalog_path: Some(proto::CatalogPathProof {
                file_descriptor_bytes: wire(&file), dir_commitment_offset: 0, leaf_page_bytes: wire(&file), file_in_leaf_offset: 0,
                table_page_bytes: wire(&table), leaf_digest_in_table_offset: 0, top_page_bytes: wire(&top), table_digest_in_top_offset: 0,
                top_digest: wire(&top_digest), root_publish_frame: Some(frame(signer, segment, 1, [6; 32], &record)),
                root_publish_opening: Some(opening([6; 32], &record)),
            }),
        };
        let proof = |answer_index, source| proto::RowAuditProof { answer_index, row_ordinal: 0, source: Some(source) };
        proto::ReadPage {
            cut: Some(proto::Cut { database_id: wire(&DATABASE), position: Some(2), time_micros: Some(2) }),
            answers: vec![live_answer, kept_answer],
            audit: Some(proto::ReadAuditEvidence {
                cut_frame: Some(origin), quorum_anchor: None,
                row_proofs: vec![proof(0, Source::Live(live)), proof(1, Source::Persisted(persisted))],
            }),
            ..Default::default()
        }
    }

    fn live(page: &mut proto::ReadPage) -> &mut proto::LiveRowProof {
        let Some(Source::Live(proof)) = &mut page.audit.as_mut().unwrap().row_proofs[0].source else { panic!("the first row is live") };
        proof
    }

    fn path(page: &mut proto::ReadPage) -> &mut proto::CatalogPathProof {
        let Some(Source::Persisted(proof)) = &mut page.audit.as_mut().unwrap().row_proofs[1].source else { panic!("the second row is stored") };
        proof.catalog_path.as_mut().unwrap()
    }

    #[test]
    fn an_audited_page_verifies_only_with_every_part_of_every_binding() {
        let signer = Signer::generate().unwrap();
        let trust = TestIdentities::new();
        let scope = AuditScope { cell: "cell", database: DATABASE, identities: &trust };
        let honest = page(&signer, &genesis(&signer, 1, empty()));
        let verified = verify_audited_read_page(&honest, scope).unwrap();
        assert_eq!((verified.cut_version, verified.writer, verified.quorum_holds_cut), (2, [1; 32], false));

        let refused = |lacks: &str, take: fn(&mut proto::ReadPage)| {
            let mut page = honest.clone();
            take(&mut page);
            assert!(verify_audited_read_page(&page, scope).is_err(), "{lacks}");
        };
        refused("the proofs", |page| page.audit = None);
        refused("the frame of the cut", |page| page.audit.as_mut().unwrap().cut_frame = None);
        refused("the opening of a live row", |page| live(page).record_opening = None);
        refused("the offset in it", |page| live(page).record_opening.as_mut().unwrap().commitment_offset = None);
        refused("the frame that published the root", |page| path(page).root_publish_frame = None);
        refused("its opening", |page| path(page).root_publish_opening = None);
        refused("the offset in that", |page| path(page).root_publish_opening.as_mut().unwrap().commitment_offset = None);
        refused("a row", |page| { page.answers.clear(); page.audit.as_mut().unwrap().row_proofs.clear(); });
        refused("the proof of a count", |page| page.answers.push(proto::Answer {
            answer: Some(proto::answer::Answer::Count(3)), ..Default::default()
        }));
        refused("the row that was proved", |page| page.answers[0] = rows(1).1);
    }

    #[test]
    fn an_audited_page_of_a_writer_that_nobody_certified_is_refused() {
        let attacker = Signer::generate().unwrap();
        let trust = TestIdentities::new();
        let own = SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(), ..genesis(&attacker, 1, empty())
        };
        let scope = AuditScope { cell: "cell", database: DATABASE, identities: &trust };
        assert!(verify_audited_read_page(&page(&attacker, &own), scope).is_err());
        assert!(verify_audited_read_page(&page(&attacker, &genesis(&attacker, 1, empty())), scope).is_ok(),
            "the same page under a certified writer");
    }
}

#[cfg(test)]
mod single_log_recovery {
    use rtdb_adapter_api::evidence::recovery_envelope::{
        RecoveryCertificateEnvelope, RecoveryPoint, RecoveryTrustRoots, verify_recovery_certificate,
    };
    use rtdb_frame_evidence::frame_header::{DecisionKind, FrameHeader, FrameOpening, LOCAL_CELL, LocalHeader, LocalPlace};
    use rtdb_log::{sealed_frame::SealedFrames, writer_seal::WriterSeal};
    use uuid::Uuid;

    use super::*;

    /// The first frame of the log of database 7 in `cell`, sealed by a writer that knows the commit of `commit`.
    fn envelope(cell: &str, kind: DecisionKind, ordinal: u32, commit: u64) -> RecoveryCertificateEnvelope {
        let signer = Signer::generate().unwrap();
        let mut segment = genesis(&signer, 1, empty());
        segment.log_ref.cluster = ClusterId::new(cell).unwrap();
        let segment = logkeeper_testkit::bind_writer(segment);
        let header = LocalHeader::new(
            segment.id(), Lsn(1), rtdb_value::coord::Version(1), ordinal, LocalPlace::Decision(kind), [8; 32],
        ).unwrap();
        let opening = FrameOpening { header: FrameHeader::Local(header), record_leaf: [1; 32] };
        let root = logkeeper_contract::plain_root(Lsn(1), std::iter::once(opening.commitment().unwrap())).unwrap();
        let chain = chain_base(segment.id());
        let batch = BatchSeal::sign_batch(&signer, segment.id(), Lsn(1), Lsn(0), chain, chain, root, Lsn(commit));
        let sealed = SealedFrames::open(
            WriterSeal { genesis: segment, seal: Some(batch) }, vec![opening], logkeeper_contract::Replication::Standard,
        ).unwrap().take(Lsn(1)).unwrap();
        let frame = proto::owner_frame::Sealed {
            sealed: Some(exact_evidence(&sealed.witness).unwrap()), frame: Some(frame_evidence(&sealed.frame).unwrap()),
            ..Default::default()
        };
        RecoveryCertificateEnvelope::single_log(&proto::SingleLogRecoveryProof { frame: Some(frame), commit: None })
    }

    #[test]
    fn a_single_log_certifies_the_version_of_its_committed_frame() {
        let trust = TestIdentities::new();
        let roots = |database| RecoveryTrustRoots::SingleLog { database: Uuid::from_u128(database), writers: &trust };
        let certified = envelope(LOCAL_CELL, DecisionKind::Submit, 0, 1);
        let recovered = verify_recovery_certificate(&certified, roots(7)).unwrap();
        assert_eq!(recovered.digest(), [8; 32]);
        assert_eq!(recovered.points(), [RecoveryPoint { database: Uuid::from_u128(7), position: 1, version: 1, time: None }]);

        assert!(verify_recovery_certificate(&certified, roots(8)).is_err(), "the log of another database");
        let hosted = envelope("cell", DecisionKind::Submit, 0, 1);
        assert!(verify_recovery_certificate(&hosted, roots(7)).is_err(), "a hosted Cell answers with its quorum");
        let stationary = envelope(LOCAL_CELL, DecisionKind::Register, 1, 1);
        assert!(verify_recovery_certificate(&stationary, roots(7)).is_err(), "a stationary decision made no version");
        let signed_only = envelope(LOCAL_CELL, DecisionKind::Submit, 0, 0);
        assert!(verify_recovery_certificate(&signed_only, roots(7)).is_err(), "a signature shows no commit");
    }

    #[test]
    fn a_single_log_never_stands_in_for_a_quorum() {
        let single = envelope(LOCAL_CELL, DecisionKind::Submit, 0, 1);
        let view = rtdb_adapter_api::cell::v1::CellRecoveryView::default();
        let refused = verify_recovery_certificate(&single, RecoveryTrustRoots::HostedQuorum { cell: LOCAL_CELL, view: &view }).unwrap_err();
        assert!(refused.to_string().contains("Downgrade"));
        assert!(single.open_hosted_quorum().is_err());
    }
}

#[test]
fn an_empty_point_has_exactly_one_encoding() {
    assert!(matches!(read_proof(&[0]), Some(DurablePoint::Empty)));
    for bytes in [&[][..], &[0, 0], &[1], &[2]] {
        assert!(read_proof(bytes).is_none());
    }
}

#[test]
fn parked_proof_requires_every_coordinate_and_a_root() {
    use seal_evidence_step::binds_parked_head;
    assert!(binds_parked_head(true, true, 7, 7, true, true));
    assert!(!binds_parked_head(false, true, 7, 7, true, true));
    assert!(!binds_parked_head(true, false, 7, 7, true, true));
    assert!(!binds_parked_head(true, true, 6, 7, true, true));
    assert!(!binds_parked_head(true, true, 7, 7, false, true));
    assert!(!binds_parked_head(true, true, 7, 7, true, false));
}
