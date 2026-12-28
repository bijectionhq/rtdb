use {logkeeper_contract::{Checkpoint, FenceCertificate, KeeperId, LOG_FORMAT, Lsn, Member, NodeId, SignedPosition, Signer, chain_base}, logkeeper_proto::SegmentRef};
use logkeeper_testkit::TestIdentities;
use uuid::Uuid;

use crate::{log_address::log_ref, memory::named};

use super::*;

struct Roll {
    prior: SegmentGenesis,
    next: SegmentGenesis,
    writer: Signer,
    held: BatchSeal,
    identities: TestIdentities,
}

impl Roll {
    fn new() -> Self {
        let writer = Signer::from_seed(&[1; 32]);
        let log_ref = log_ref(&named("cell", "pool").db(Uuid::from_u128(1)));
        let prior = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref,
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: writer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty { opaque_root_digest: [9; 32] },
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: logkeeper_contract::Zone::new(format!("euw1-az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) }).collect(),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        });
        let held = BatchSeal::sign_batch(&writer, prior.id(), Lsn(2), Lsn(1), [2; 32], [3; 32], [4; 32], Lsn(1));
        let final_seal = BatchSeal::sign_batch(&writer, prior.id(), held.last, held.previous_last,
            held.previous, held.chain, held.plain_root, held.last);
        let identities = TestIdentities::new();
        let end = BatchEnd { segment: prior.id(), last: held.last, chain: held.chain };
        let next = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            base: Lsn(3),
            predecessor: Predecessor::Segment {
                id: end.segment,
                base: prior.base,
                end: end.last,
                members: prior.members.clone(),
                chain: end.chain,
                seal: Some(final_seal),
                fence: fence(&identities, &prior, end),
                checkpoint: None,
                header: Box::new(prior.header()),
            },
            segment_key: Signer::from_seed(&[5; 32]).public_key(),
            nonce: 2,
            ..prior.clone()
        });
        Self { prior, next, writer, held, identities }
    }

    fn check(&self) -> Result<BatchEnd, ContinuityRefusal> {
        self.next.continuation_of(&self.prior, Some(&self.held), Some(&self.identities))
    }
}

#[test]
fn kept_seal_uses_the_batch_suffix_to_locate_the_complete_genesis() {
    use crate::writer_seal::WriterSeal;
    use logkeeper_contract::BATCH_SEAL_BYTES;

    let roll = Roll::new();
    let mut witness = WriterSeal { genesis: roll.prior, seal: None };
    assert!(witness.bytes().is_none());
    witness.seal = Some(roll.held);
    let wire = witness.bytes().unwrap();
    let genesis = witness.genesis.bytes();
    assert_eq!(wire.len(), genesis.len() + BATCH_SEAL_BYTES);
    assert_eq!(wire, [genesis.as_slice(), roll.held.bytes().as_slice()].concat());
    assert_eq!(WriterSeal::decode(&wire).as_ref(), Some(&witness));
    for n in 0..wire.len() {
        assert!(WriterSeal::decode(&wire[..n]).is_none());
    }
    assert!(WriterSeal::decode(&[wire.as_slice(), &[0]].concat()).is_none());
    assert!(WriterSeal::decode(&[wire.as_slice(), wire.as_slice()].concat()).is_none());
}

#[test]
fn genesis_authenticates_the_domain_and_refuses_prior_formats() {
    let genesis = Roll::new().prior;
    assert_eq!(genesis.format, LOG_FORMAT);
    assert_eq!(SegmentGenesis::decode(&genesis.bytes()), Some(genesis.clone()));
    let mut foreign = genesis.clone();
    foreign.log_ref.owner.scope = logkeeper_contract::ScopeId::new("foreign").unwrap();
    assert_ne!(genesis.id(), foreign.id());
    for format in 22..LOG_FORMAT {
        let previous = SegmentGenesis { format, ..genesis.clone() };
        assert!(SegmentGenesis::decode(&previous.bytes()).is_none());
    }
}

fn fence(identities: &TestIdentities, prior: &SegmentGenesis, end: BatchEnd) -> FenceCertificate {
    let replies = prior.members.iter().take(2).map(|member| {
        SignedPosition::sign(&identities.issue(member.keeper, member.zone.clone()), member.store, end.segment, logkeeper_contract::PositionState::Fenced, end.last, end.chain, 1_000, logkeeper_law::ClockBounds::DEFAULT, [0; 32]).unwrap()
    }).collect();
    FenceCertificate { replies }
}

#[test]
fn continuity_across_pools_requires_the_same_domain_and_each_writer_binding() {
    let mut roll = Roll::new();
    roll.next.log_ref.owner = logkeeper_testkit::test_group("after-move");
    assert_eq!(roll.check(), Err(ContinuityRefusal::MalformedGenesis));
    roll.next = logkeeper_testkit::bind_writer(roll.next);
    assert!(roll.check().is_ok());
    roll.next.log_ref.owner.scope = logkeeper_contract::ScopeId::new("other").unwrap();
    roll.next = logkeeper_testkit::bind_writer(roll.next);
    assert_eq!(roll.check(), Err(ContinuityRefusal::OtherPredecessor));
}

#[test]
fn another_log_is_refused_before_asking_for_a_verifier() {
    let mut roll = Roll::new();
    roll.next.log_ref.log = logkeeper_contract::LogId(2);
    assert_eq!(roll.next.continuation_of(&roll.prior, None, None), Err(ContinuityRefusal::OtherPredecessor));
}

#[test]
fn segment_continuity_accepts_a_fenced_reseal() {
    let roll = Roll::new();
    assert_eq!(roll.check(), Ok(BatchEnd { segment: roll.prior.id(), last: roll.held.last, chain: roll.held.chain }));
}

#[test]
fn writer_and_fence_evidence_stop_at_the_inclusive_segment_cutoff() {
    let roll = Roll::new();
    let segment = SegmentRef::new(roll.prior);
    let limit = segment.genesis.last_allowed;
    for last in [limit, Lsn(limit.0 + 1)] {
        let seal = BatchSeal::sign_batch(&roll.writer, segment.id, last, Lsn(last.0 - 1),
            [2; 32], [3; 32], [4; 32], last);
        let end = BatchEnd { segment: segment.id, last, chain: seal.chain };
        let certificate = fence(&roll.identities, &segment.genesis, end);
        let signed = VerifiedSeal::verify(&segment.genesis, &seal);
        let recovered = crate::fenced_end(&roll.identities, &segment, certificate);
        if last == limit {
            assert_eq!(signed.unwrap().end(), end);
            assert_eq!(recovered.unwrap(), (last, seal.chain));
        } else {
            assert_eq!(signed, Err(SealVerificationError::BadSpan));
            assert!(recovered.is_err());
        }
    }
}

#[test]
fn an_in_range_packet_or_beacon_cannot_report_a_commit_past_its_segment() {
    let roll = Roll::new();
    let id = roll.prior.id();
    let start = roll.prior.predecessor_end();
    let seed = chain_base(id);
    let limit = roll.prior.last_allowed;
    for (last, chain) in [(start, seed), (roll.held.last, roll.held.chain)] {
        let sign = |commit| BatchSeal::sign_batch(&roll.writer, id, last, start, seed, chain, [4; 32], commit);
        assert!(VerifiedSeal::verify(&roll.prior, &sign(limit)).is_ok());
        assert_eq!(VerifiedSeal::verify(&roll.prior, &sign(Lsn(limit.0 + 1))), Err(SealVerificationError::BadSpan));
    }
}

#[test]
fn a_first_packet_or_empty_beacon_cannot_replace_the_segment_seed() {
    let mut roll = Roll::new();
    let id = roll.prior.id();
    let start = roll.prior.predecessor_end();
    let seed = chain_base(id);
    let mut wrong = seed;
    wrong[0] ^= 1;
    for (previous, chain) in [(wrong, wrong), (seed, wrong)] {
        let beacon = BatchSeal::sign_batch(&roll.writer, id, start, start, previous, chain, [4; 32], start);
        assert_eq!(VerifiedSeal::verify(&roll.prior, &beacon), Err(SealVerificationError::BadSpan));
    }

    let close = |previous| BatchSeal::sign_batch(&roll.writer, id, roll.held.last, start,
        previous, roll.held.chain, roll.held.plain_root, roll.held.last);
    let Predecessor::Segment { seal, .. } = &mut roll.next.predecessor else { unreachable!() };
    *seal = Some(close(wrong));
    assert_eq!(roll.next.continuation_of(&roll.prior, None, Some(&roll.identities)), Err(ContinuityRefusal::BadSpan));
    let Predecessor::Segment { seal, .. } = &mut roll.next.predecessor else { unreachable!() };
    *seal = Some(close(seed));
    assert!(roll.next.continuation_of(&roll.prior, None, Some(&roll.identities)).is_ok());
}

#[test]
fn a_fence_cannot_borrow_the_cutoff_from_another_genesis() {
    let roll = Roll::new();
    let mut segment = SegmentRef::new(roll.prior);
    let end = BatchEnd { segment: segment.id, last: roll.held.last, chain: roll.held.chain };
    let certificate = fence(&roll.identities, &segment.genesis, end);
    segment.genesis.last_allowed = end.last;
    assert!(crate::fenced_end(&roll.identities, &segment, certificate).is_err());
}

#[test]
fn segment_continuity_refuses_an_unbound_writer_node() {
    let mut roll = Roll::new();
    roll.next.writer_node = NodeId(42);
    assert_eq!(roll.check(), Err(ContinuityRefusal::MalformedGenesis));
}

#[test]
fn segment_continuity_refuses_a_gap() {
    let mut roll = Roll::new();
    roll.next.base = Lsn(4);
    assert_eq!(roll.check(), Err(ContinuityRefusal::Gap));
}

#[test]
fn segment_continuity_refuses_a_different_roster_even_with_the_same_keeper_ids() {
    let mut roll = Roll::new();
    let Predecessor::Segment { members, .. } = &mut roll.next.predecessor else { unreachable!() };
    members[0].zone = logkeeper_contract::Zone::new("euw1-az9").unwrap();
    assert_eq!(roll.check(), Err(ContinuityRefusal::WrongMembers));
}

#[test]
fn segment_continuity_requires_a_quorum_at_the_recorded_end() {
    let mut roll = Roll::new();
    let Predecessor::Segment { fence, .. } = &mut roll.next.predecessor else { unreachable!() };
    fence.replies.truncate(1);
    assert_eq!(roll.check(), Err(ContinuityRefusal::Unfenced));
    assert_eq!(roll.next.continuation_of(&roll.prior, Some(&roll.held), None), Err(ContinuityRefusal::Unfenced));
}

#[test]
fn segment_continuity_does_not_count_a_fence_reply_certified_in_another_zone() {
    let mut roll = Roll::new();
    let Predecessor::Segment { fence, .. } = &mut roll.next.predecessor else { unreachable!() };
    let member = &roll.prior.members[0];
    let zone = logkeeper_contract::Zone::new("euw1-az9").unwrap();
    let signer = roll.identities.renew(member.keeper, zone.clone(), 1);
    let reply = &mut fence.replies[0];
    *reply = SignedPosition::sign(&signer, logkeeper_contract::StoreIncarnation::volatile_for(&signer), roll.prior.id(), logkeeper_contract::PositionState::Fenced, reply.accepted, reply.chain, 1_000, logkeeper_law::ClockBounds::DEFAULT, [0; 32]).unwrap();
    assert_eq!(reply.certified(roll.prior.id(), &roll.identities), Some(zone));
    assert_eq!(roll.check(), Err(ContinuityRefusal::Unfenced));
}

#[test]
fn segment_continuity_refuses_an_untrusted_writer_signature_despite_the_fence() {
    let mut roll = Roll::new();
    let Predecessor::Segment { seal, .. } = &mut roll.next.predecessor else { unreachable!() };
    seal.as_mut().unwrap().signature = roll.held.signature;
    assert_eq!(roll.check(), Err(ContinuityRefusal::BadSignature));
}

#[test]
fn segment_continuity_refuses_a_seal_for_a_different_chain_than_the_claimed_end() {
    let mut roll = Roll::new();
    let Predecessor::Segment { chain, .. } = &mut roll.next.predecessor else { unreachable!() };
    *chain = [7; 32];
    assert_eq!(roll.check(), Err(ContinuityRefusal::WrongEnd));
}

#[test]
fn segment_continuity_refuses_a_new_previous_chain_under_the_same_fenced_end() {
    let mut roll = Roll::new();
    roll.held = BatchSeal::sign_batch(&roll.writer, roll.prior.id(), roll.held.last, roll.held.previous_last,
        [7; 32], roll.held.chain, roll.held.plain_root, roll.held.commit);
    assert_eq!(roll.check(), Err(ContinuityRefusal::ResealMismatch));
}

#[test]
fn segment_continuity_waits_for_a_held_seal_behind_a_verified_end() {
    let mut roll = Roll::new();
    roll.held = BatchSeal::sign_batch(&roll.writer, roll.prior.id(), Lsn(1), Lsn(0),
        chain_base(roll.prior.id()), roll.held.previous, [4; 32], Lsn(1));
    assert_eq!(roll.check(), Err(ContinuityRefusal::HeldBehind));
}

#[test]
fn segment_continuity_accepts_an_empty_fenced_predecessor() {
    let mut roll = Roll::new();
    let end = BatchEnd::genesis(&roll.prior);
    roll.next.base = roll.prior.base;
    roll.next.predecessor = Predecessor::Segment {
        id: end.segment, base: roll.prior.base, end: end.last, members: roll.prior.members.clone(), chain: end.chain,
        seal: None, fence: fence(&roll.identities, &roll.prior, end), checkpoint: None,
        header: Box::new(roll.prior.header()),
    };
    roll.next = logkeeper_testkit::bind_writer(roll.next);
    assert_eq!(roll.next.continuation_of(&roll.prior, None, Some(&roll.identities)), Ok(end));

    // An authenticated empty beacon is not a packet closing a roll.
    let beacon = BatchSeal::sign_batch(&roll.writer, end.segment, end.last, end.last,
        end.chain, end.chain, [4; 32], end.last);
    let Predecessor::Segment { seal, .. } = &mut roll.next.predecessor else { unreachable!() };
    *seal = Some(beacon);
    assert_eq!(roll.next.continuation_of(&roll.prior, None, Some(&roll.identities)), Err(ContinuityRefusal::MalformedGenesis));
}

#[test]
fn segment_continuity_checks_a_parked_predecessors_fenced_checkpoint() {
    let mut roll = Roll::new();
    let end = BatchEnd { segment: roll.prior.id(), last: roll.held.last, chain: roll.held.chain };
    let segment = SegmentRef::new(roll.prior.clone());
    let checkpoint = Checkpoint::sealed(segment.genesis.header(), end.last, end.chain, [5; 32], fence(&roll.identities, &roll.prior, end), Some(roll.held));
    roll.next.predecessor = Predecessor::Checkpoint(Box::new(checkpoint));
    assert_eq!(roll.check(), Ok(end));

    let writer_checkpoint = Checkpoint::committed(segment.genesis.header(), end.last, end.chain, [5; 32],
        BatchSeal::sign_batch(&roll.writer, end.segment, end.last, roll.held.previous_last,
            roll.held.previous, end.chain, roll.held.plain_root, end.last));
    roll.next.predecessor = Predecessor::Checkpoint(Box::new(writer_checkpoint));
    assert_eq!(roll.check(), Err(ContinuityRefusal::Unfenced));
}

#[test]
fn a_bare_fence_is_neither_a_wake_nor_a_handover_checkpoint() {
    let mut roll = Roll::new();
    let end = BatchEnd { segment: roll.prior.id(), last: roll.held.last, chain: roll.held.chain };
    let bare = Checkpoint::sealed(roll.prior.header(), end.last, end.chain,
        logkeeper_contract::NO_ROOT, fence(&roll.identities, &roll.prior, end), Some(roll.held));
    bare.verify_evidence(&roll.identities).unwrap();

    let Predecessor::Segment { checkpoint, .. } = &mut roll.next.predecessor else { unreachable!() };
    *checkpoint = Some(Box::new(bare.clone()));
    roll.next = logkeeper_testkit::bind_writer(roll.next);
    assert_eq!(roll.check(), Err(ContinuityRefusal::MalformedGenesis));

    roll.next.predecessor = Predecessor::Checkpoint(Box::new(bare));
    roll.next = logkeeper_testkit::bind_writer(roll.next);
    assert_eq!(roll.check(), Err(ContinuityRefusal::MalformedGenesis));
}

#[test]
fn cold_install_matches_every_planned_coordinate() {
    let roll = Roll::new();
    let genesis = roll.prior;
    let last = genesis.last_allowed;
    let empty = genesis.predecessor.clone();
    assert!(matches_cold_install(&genesis, Lsn(1), last, &empty));
    assert!(!matches_cold_install(&genesis, Lsn(2), last, &empty));
    assert!(!matches_cold_install(&genesis, Lsn(1), Lsn(0), &empty));
    assert!(!matches_cold_install(&genesis, Lsn(1), last, &roll.next.predecessor));
    let other = Predecessor::Empty { opaque_root_digest: [8; 32] };
    assert!(!matches_cold_install(&genesis, Lsn(1), last, &other));
}
