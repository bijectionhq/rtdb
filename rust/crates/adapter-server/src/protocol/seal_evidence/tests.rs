use logkeeper_contract::{
    BatchSeal, CellId, DbId, DbRef, Digest32, FenceCertificate, KeeperId, LOG_FORMAT, Lsn, Member, NodeId, Predecessor, SegmentGenesis, SignedPosition, Signer, chain_base, chain_link,
};

use logkeeper_testkit::TestIdentities;
use rtdb_log::segment_continuity::SegmentContinuation;
use rtdb_history::writer_evidence::{BatchEnd, WriterSegment};

use super::*;

fn members() -> Vec<Member> {
    (1..=3).map(|n| Member { keeper: KeeperId(n), zone: logkeeper_contract::Zone::new(format!("euw1-az{n}")).unwrap() }).collect()
}

pub(crate) fn genesis(signer: &Signer, base: u64, predecessor: Predecessor) -> SegmentGenesis {
    let time_floor = predecessor.time_floor();
    SegmentGenesis {
        format: LOG_FORMAT,
        db: DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: DbId(7) },
        feed_key: logkeeper_contract::FeedKey::for_database(DbId(7)),
        writer: [1; 32],
        writer_node: NodeId(1),
        segment_key: signer.public_key(),
        base: Lsn(base),
        predecessor,
        members: members(),
        masking_base: Lsn(0),
        nonce: 1,
            last_allowed: Lsn(base - 1 + logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor,
    }
}

fn leaves(from: Digest32, leaves: &[u8]) -> Digest32 {
    leaves.iter().fold(from, |chain, leaf| chain_link(&chain, &[*leaf; 32]))
}

/// The writer's seal of `genesis`'s batch `(previous_last, last]`, after the batch end whose chain is `previous`.
pub(crate) fn seal(
    signer: &Signer, genesis: &SegmentGenesis, previous_last: u64, last: u64, previous: Digest32, chain: Digest32, commit: u64,
) -> BatchSeal {
    BatchSeal::sign_batch(signer, genesis.id(), Lsn(last), Lsn(previous_last), previous, chain, [0; 32], Lsn(commit))
}

/// The Exact evidence of the frame at log position `at` in `genesis`'s batch `(previous_last, last]`: every frame of
/// the batch is home's committed frame at version `lsn + offset`, timed at that version.
pub(crate) fn sealed_frame(
    signer: &Signer, genesis: &SegmentGenesis, previous_last: u64, last: u64, at: u64, offset: i64,
) -> (proto::SealEvidence, proto::FrameEvidence) {
    use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::SealedFrames, writer_seal::WriterSeal};

    let openings = (previous_last + 1..=last).map(|lsn| FrameOpening {
        header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(lsn as i64 + offset)),
            coordinates: FrameCoordinates::aligned(offset),
            digest: [lsn as u8; 32],
            commitment: None,
        }),
        record_leaf: [lsn as u8; 32],
    }).collect::<Vec<_>>();
    let commits = openings.iter().map(|opening| opening.commitment().unwrap()).collect::<Vec<_>>();
    let root = logkeeper_contract::plain_root(Lsn(previous_last + 1), commits.into_iter()).unwrap();
    let chain = chain_base(genesis.id());
    let batch = BatchSeal::sign_batch(signer, genesis.id(), Lsn(last), Lsn(previous_last), chain, chain, root, Lsn(last));
    let sealed = SealedFrames::open(WriterSeal { genesis: genesis.clone(), seal: Some(batch) }, openings).unwrap()
        .take(Lsn(at)).unwrap();
    (seal_evidence(genesis, Some(&batch), proto::SealKind::Exact), frame_evidence(&sealed.frame).unwrap())
}

/// What a client holds of a reply: the evidence decoded against the genesis it already has, then verified.
fn received(evidence: &proto::SealEvidence, known: Option<&SegmentGenesis>) -> (SegmentGenesis, VerifiedSeal) {
    let (genesis, seal) = decode(evidence, known).unwrap();
    let verified = VerifiedSeal::verify(&genesis, &seal.expect("the evidence carries a seal")).unwrap();
    (genesis, verified)
}

fn without_genesis(mut evidence: proto::SealEvidence) -> proto::SealEvidence {
    evidence.genesis = Bytes::new();
    evidence
}

#[test]
fn a_client_verifies_a_chain_of_seals_across_two_batches_and_a_segment_roll() {
    let first_writer = Signer::generate().unwrap();
    let first = genesis(&first_writer, 1, Predecessor::Empty);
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
        SignedPosition::sign(&identities.issue(member.keeper, member.zone.clone()), first.id(), logkeeper_contract::PositionState::Fenced, Lsn(3), three, 0, [0; 32]).unwrap()
    }).collect();
    let second_writer = Signer::generate().unwrap();
    let second = genesis(&second_writer, 4, Predecessor::Segment {
        id: first.id(), base: Lsn(1), end: Lsn(3), members: members(), chain: three, seal: Some(sealed_three),
        fence: FenceCertificate { replies }, checkpoint: None,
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
    let segment = genesis(&writer, 1, Predecessor::Empty);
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
    let segment = genesis(&writer, 1, Predecessor::Empty);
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
    let segment = genesis(&writer, 4, Predecessor::Empty);
    let start = chain_base(segment.id());
    let batch = VerifiedSeal::verify(&segment, &seal(&writer, &segment, 3, 7, start, leaves(start, &[4, 5, 6, 7]), 7)).unwrap();
    assert!((4..=7).all(|cut| batch.holds(Lsn(cut))), "every position of the batch (3, 7] is held by its seal");
    assert!(!batch.holds(Lsn(3)) && !batch.holds(Lsn(8)), "the batch end before it and the next position are not");
    let (_, exact) = received(&seal_evidence(&segment, Some(batch.seal()), proto::SealKind::Exact), None);
    assert!(exact.holds(Lsn(5)), "a receipt for a cut at 5 verifies with its genesis alone");

    let evidence = seal_evidence(&segment, Some(batch.seal()), proto::SealKind::Exact);
    let shared = WriterSegment::decode(7u128.to_be_bytes(), segment.id().0.to_be_bytes(), &evidence.genesis).unwrap();
    assert!(shared.verify_exact(5, &evidence.seal).unwrap().commits_through(5));
    assert!(shared.verify_exact(3, &evidence.seal).is_err());
    assert!(shared.verify_exact(8, &evidence.seal).is_err());
    assert!(WriterSegment::decode(8u128.to_be_bytes(), segment.id().0.to_be_bytes(), &evidence.genesis).is_err());

    assert!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 3, 3, start, start, 3)).is_ok(), "a beacon before the first batch is empty");
    assert_eq!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 5, 5, start, start, 5)), Err(SealVerificationError::BadSpan), "an empty batch past the first");
    assert_eq!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 2, 7, start, start, 7)), Err(SealVerificationError::BadSpan), "a batch starting below the base");
    assert_eq!(VerifiedSeal::verify(&segment, &seal(&writer, &segment, 7, 5, start, start, 7)), Err(SealVerificationError::BadSpan), "a batch ending before it starts");
}

#[test]
fn the_genesis_before_feed_keys_is_refused() {
    let signer = Signer::from_seed(&[7; 32]);
    let current = genesis(&signer, 1, Predecessor::Empty);
    let mut old = current.bytes();
    old[..2].copy_from_slice(&(LOG_FORMAT - 1).to_be_bytes());
    assert_eq!(SegmentGenesis::decode(&old), None);
    assert_eq!(SegmentGenesis::decode(&current.bytes()), Some(current));
}


pub(crate) fn created_birth_evidence(
    database: [u8; 16], writer_epoch: u64, pool: &str, cell: &str,
) -> proto::CreatedBirthEvidence {
    use rtdb_history::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
    let signer = Signer::generate().unwrap();
    let mut genesis = genesis(&signer, 1, Predecessor::Empty);
    genesis.db = DbRef {
        cell: CellId::new(cell).unwrap(),
        pool: logkeeper_testkit::test_pool(pool),
        db: DbId(u128::from_be_bytes(database)),
    };
    genesis.feed_key = logkeeper_contract::FeedKey::for_database(genesis.db.db);
    let opening = FrameOpening {
        header: FrameHeader::Genesis { segment: genesis.id(),
            coordinates: Default::default(), digest: [3; 32],
            birth: Birth::Created { database: DatabaseId(database), writer_epoch: WriterEpoch(writer_epoch) },
        },
        record_leaf: [5; 32],
    };
    let root = logkeeper_contract::plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
    let witness = WriterSeal { genesis, seal: Some(seal) };
    created_birth(&SealedBirth::from_batch(SealedFrames::open(witness, vec![opening]).unwrap()).unwrap()).unwrap()
}

pub(crate) fn birth_evidence(
    child: [u8; 16], parent: [u8; 16], position: u64, time_micros: Option<i64>, filter: Option<rtdb_history::fork_filter::ForkFilter>,
) -> proto::ForkBirthEvidence {
    use rtdb_history::lineage::{ForkOrigin, ForkPoint};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
    use rtdb_history::lineage::fork_filter_digest;
    use rtdb_history::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
    let signer = Signer::generate().unwrap();
    let mut genesis = genesis(&signer, 1, Predecessor::Empty);
    genesis.db.db = DbId(u128::from_be_bytes(child));
    genesis.feed_key = logkeeper_contract::FeedKey::for_database(genesis.db.db);
    let opening = FrameOpening {
        header: FrameHeader::Genesis { segment: genesis.id(),
            coordinates: Default::default(), digest: [3; 32],
            birth: Birth::Forked(ForkedBirth::new(DatabaseId(child), ForkOrigin::Branch {
                from: ForkPoint {
                    cut: TimedCut { basis: Cut::new(parent, position), system_time: time_micros.map_or(Timestamp::MIN, Timestamp) },
                    filter: filter.as_ref().map(|filter| fork_filter_digest(&[4; 32], filter).unwrap().into()),
                },
            }).unwrap()),
        },
        record_leaf: [5; 32],
    };
    let root = logkeeper_contract::plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
    let witness = WriterSeal { genesis, seal: Some(seal) };
    fork_birth(&SealedBirth::from_batch(SealedFrames::open(witness, vec![opening]).unwrap()).unwrap(), None).unwrap()
}

#[test]
fn a_fork_of_a_known_placed_cut_cannot_strip_the_parent_certificate() {
    use rtdb_adapter_api::evidence::certificate;
    use rtdb_adapter_api::evidence::certificate::ClientState;

    let child = [7; 16];
    let birth = birth_evidence(child, [3; 16], 20, Some(21), None);
    let mut state = ClientState::default();
    let opened = certificate::verify_fork_birth(&birth, child, &mut state).unwrap();
    assert_eq!(opened.branch().unwrap().cut.basis.position(), 20);
    assert_eq!(opened.branch().unwrap().cut.basis.database_id(), [3; 16]);
    state.history.placed_from = Some(10);
    let before = state.clone();
    assert_eq!(certificate::verify_fork_birth(&birth, child, &mut state).unwrap_err().code, certificate::CERTIFICATE_INVALID);
    assert_eq!(state.history, before.history);
}

#[test]
fn a_placed_parent_certificate_without_an_installed_verifier_is_refused_typed() {
    let child = [7; 16];
    let mut birth = birth_evidence(child, [3; 16], 20, Some(21), None);
    birth.parent_certificate = Some(placed_cut_certificate([3; 16], 20, rtdb_history::mark_fold::Incarnation::default()));
    assert!(matches!(verify_fork_birth(&birth, None), Err(SealRefused::UnsupportedExtension)));
    assert!(matches!(verify_fork_birth_with_genesis(&birth, None), Err(SealRefused::UnsupportedExtension)));
}

#[test]
fn a_created_birth_evidence_binds_database_epoch_and_scope() {
    let created = created_birth_evidence([6; 16], 2, "p", "c");
    let wrapped = proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(created.clone())) };
    let (birth, genesis) = verify_birth(&wrapped, Some(&rtdb_shard_proof::PlacedCutVerifier)).unwrap();
    let opened = birth.created().unwrap();
    assert_eq!(opened, (DatabaseId([6; 16]), WriterEpoch(2)));
    assert_eq!((genesis.db.pool.name.as_str(), genesis.db.cell.as_str()), ("p", "c"));
    let mut edited = created;
    let frame = edited.frame.as_mut().unwrap();
    let mut header = rtdb_history::frame_header::FrameHeader::decode(&frame.header).unwrap();
    let rtdb_history::frame_header::FrameHeader::Genesis { digest, .. } = &mut header else { panic!("genesis header") };
    digest[0] ^= 1;
    frame.header = header.encode().unwrap().into();
    assert!(matches!(verify_created_birth(&edited), Err(SealRefused::BadSignature)));
}

#[test]
fn a_birth_header_verifies_without_the_record_key_or_salt() {
    let receipt = birth_evidence([6; 16], [8; 16], 21, Some(77), Some(rtdb_history::fork_filter::ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap()));
    let opened = verify_fork_birth(&receipt, Some(&rtdb_shard_proof::PlacedCutVerifier)).unwrap();
    let cut = opened.branch().unwrap();
    assert_eq!((opened.child().0, cut.cut.basis.database.0, cut.cut.basis.version.0, cut.time_micros()), ([6; 16], [8; 16], 21, Some(77)));
    let mut edited = receipt.clone();
    let frame = edited.frame.as_mut().unwrap();
    let mut header = rtdb_history::frame_header::FrameHeader::decode(&frame.header).unwrap();
    let rtdb_history::frame_header::FrameHeader::Genesis { digest, .. } = &mut header else { panic!("genesis header") };
    digest[0] ^= 1;
    frame.header = header.encode().unwrap().into();
    assert!(matches!(verify_fork_birth(&edited, Some(&rtdb_shard_proof::PlacedCutVerifier)), Err(SealRefused::BadSignature)));
}

#[test]
fn a_fork_filter_opens_only_with_its_record_salt_and_canonical_selection() {
    use rtdb_history::fork_filter::{ForkFilter, ForkFilterEntry, ForkIdRange};
    let patients = || rtdb_value::place::Selector::Places([b"patient".to_vec()].into());
    let ids = |start: &[u8], end: Option<&[u8]>| Some(ForkIdRange::new(start.to_vec(), end.map(<[u8]>::to_vec)).unwrap());
    let filter = ForkFilter::new(vec![
        ForkFilterEntry::new(rtdb_value::id::TableRef::new("app", "rows"), patients(), ids(b"100", Some(b"200"))).unwrap(),
        ForkFilterEntry::new(rtdb_value::id::TableRef::new("app", "rows"), patients(), ids(b"400", None)).unwrap(),
    ]).unwrap();
    let evidence = birth_evidence([6; 16], [8; 16], 21, Some(77), Some(filter.clone()));
    let opening = proto::ForkFilterOpening { canonical_filter: filter.split_bytes().unwrap().into(), salt: vec![4; 32].into() };
    assert_eq!(verify_fork_filter_opening(&evidence, &opening, Some(&rtdb_shard_proof::PlacedCutVerifier)).unwrap(), filter);
    let different_filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"patient-100").unwrap();
    let edited = proto::ForkFilterOpening { canonical_filter: different_filter.split_bytes().unwrap().into(), ..opening.clone() };
    assert_eq!(verify_fork_filter_opening(&evidence, &edited, Some(&rtdb_shard_proof::PlacedCutVerifier)), Err(SealRefused::BadSignature));
    let edited = proto::ForkFilterOpening { salt: vec![5; 32].into(), ..opening };
    assert_eq!(verify_fork_filter_opening(&evidence, &edited, Some(&rtdb_shard_proof::PlacedCutVerifier)), Err(SealRefused::BadSignature));
    let retired_single = proto::ForkFilterOpening {
        canonical_filter: br#"{"Prefix":[112,97,116,105,101,110,116]}"#.as_slice().into(),
        salt: vec![4; 32].into(),
    };
    assert_eq!(verify_fork_filter_opening(&evidence, &retired_single, Some(&rtdb_shard_proof::PlacedCutVerifier)), Err(SealRefused::Malformed));
}

/// The signed `SucceedsLoss` birth of the loss successor `child`, its frame placed at the version `first` above its genesis base 1
/// (SHARD-v2 R60 RV2): `F′`, the first version of its own line.
fn succession_birth_evidence(child: [u8; 16], first: u64) -> proto::ForkBirthEvidence {
    use rtdb_history::frame_header::SuccessorGenesis;
    use rtdb_value::coord::Version;

    seal_succession_birth(child, |birth, segment| {
        rtdb_shard_proof::encode_successor_genesis(SuccessorGenesis {
            at: Lsn(1), first: Version(first), composed_root: [7; 32], birth,
        }, segment, [3; 32]).unwrap()
    }, Some(&rtdb_shard_proof::PlacedCutVerifier))
}

fn seal_succession_birth(
    child: [u8; 16],
    header: impl FnOnce(ForkedBirth, SegmentId) -> rtdb_history::frame_header::FrameHeader,
    verifier: Option<&'static dyn CutVerifier>,
) -> proto::ForkBirthEvidence {
    use rtdb_history::frame_header::FrameOpening;
    use rtdb_history::lineage::{ForkOrigin, ForkPoint, LossStart};
    use rtdb_log::{sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
    let signer = Signer::generate().unwrap();
    let mut genesis = genesis(&signer, 1, Predecessor::Empty);
    genesis.db.db = DbId(u128::from_be_bytes(child));
    genesis.feed_key = logkeeper_contract::FeedKey::for_database(genesis.db.db);
    let point = ForkPoint { cut: TimedCut { basis: Cut::new([1; 16], 2), system_time: Timestamp(20) }, filter: None };
    let birth = ForkedBirth::new(DatabaseId(child), ForkOrigin::SucceedsLoss {
        lost: DatabaseId([1; 16]), start: LossStart::At(point),
    }).unwrap();
    let opening = FrameOpening {
        header: header(birth, genesis.id()),
        record_leaf: [5; 32],
    };
    let root = logkeeper_contract::plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
    let witness = WriterSeal { genesis, seal: Some(seal) };
    fork_birth(&SealedBirth::from_batch(SealedFrames::open(witness, vec![opening]).unwrap()).unwrap(), verifier).unwrap()
}

#[test]
fn an_aligned_loss_successor_restore_chain_opens_its_exact_birth_without_an_extension() {
    use proto::restore_chain_page::End;
    use rtdb_history::{frame_facts::AlignedFacts, frame_header::{FrameCoordinates, FrameHeader, RestoredControlFields}};
    use rtdb_value::coord::Version;

    let signer = Signer::generate().unwrap();
    let seg = genesis(&signer, 1, Predecessor::Empty);
    let child = seg.db.db.0.to_be_bytes();
    let birth = seal_succession_birth(child, |birth, segment| FrameHeader::Genesis {
        segment, birth: Birth::Forked(birth),
        coordinates: FrameCoordinates::aligned_at(Lsn(1), Version(4)).unwrap(), digest: [3; 32],
    }, None);
    let fields = RestoredControlFields {
        marker_position: Lsn(6), marker_version: Version(9), cap_position: Version(6),
        cap_time_micros: Some(6), previous_marker: Some(Version(4)), restore_time_micros: Some(6),
    };
    let page_from_head = proto::RestoreChainPage {
        entries: vec![sealed_aligned_restore_entry(&signer, &seg, fields, [0xc3; 32])],
        end: Some(End::Succession(birth.clone())),
    };
    for facts in [&AlignedFacts as &dyn FrameFacts, &rtdb_shard_proof::PlacedFrameFacts] {
        assert_eq!(
            verify_restore_chain_page(&child, RestoreChainStart::FromHead(Some(&fields)), &page_from_head, None, facts),
            Ok((vec![fields], VerifiedChainEnd::Succession(4))),
        );
    }
    let page = proto::RestoreChainPage { entries: Vec::new(), end: Some(End::Succession(birth.clone())) };
    assert_eq!(
        verify_restore_chain_page(&child, RestoreChainStart::FromMarker(4), &page, None, &AlignedFacts),
        Ok((Vec::new(), VerifiedChainEnd::Succession(4))),
    );
    assert_eq!(verify_succession_birth(&child, &birth, &rtdb_shard_proof::PlacedFrameFacts), Ok(4));
    assert!(verify_restore_chain_page(&child, RestoreChainStart::FromMarker(5), &page, None, &AlignedFacts).is_err());
    assert!(verify_succession_birth(&[9; 16], &birth, &AlignedFacts).is_err());
}

#[test]
fn a_loss_successor_restore_chain_ends_at_its_signed_birth_at_its_first_version() {
    use proto::restore_chain_page::End;
    use rtdb_history::frame_header::RestoredControlFields;

    let writer = Signer::generate().unwrap();
    let seg = genesis(&writer, 1, Predecessor::Empty);
    let db_id = seg.db.db.0.to_be_bytes();
    let fields = RestoredControlFields {
        marker_position: Lsn(9),
        marker_version: rtdb_value::coord::Version(9),
        cap_position: rtdb_value::coord::Version(6),
        cap_time_micros: Some(6),
        previous_marker: Some(rtdb_value::coord::Version(4)),
        restore_time_micros: Some(6),
    };
    let entry = sealed_restore_entry(&writer, &seg, fields, [0xc3; 32]);
    let page = |end| proto::RestoreChainPage { entries: vec![entry.clone()], end: Some(end) };
    let succession = succession_birth_evidence(db_id, 4);
    assert_eq!(
        verify_succession_birth(&db_id, &succession, &rtdb_history::frame_facts::AlignedFacts),
        Err(SealRefused::UnsupportedExtension),
    );

    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields)), &page(End::Succession(succession.clone())), Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Ok((vec![fields], VerifiedChainEnd::Succession(4))),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromMarker(4), &proto::RestoreChainPage {
            entries: Vec::new(), end: Some(End::Succession(succession.clone())),
        }, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Ok((Vec::new(), VerifiedChainEnd::Succession(4))),
        "a page asked from F′ itself ends at the birth",
    );
    for (end, why) in [
        (End::Succession(succession_birth_evidence(db_id, 5)), "a successor birth at another first version"),
        (End::Succession(succession_birth_evidence([8; 16], 4)), "another database's successor birth"),
        (End::Succession(birth_evidence(db_id, [9; 16], 4, Some(4), None)), "a fork child's birth, which starts no line above"),
        (End::Birth(proto::Empty {}), "a plain birth after an entry that names a predecessor"),
    ] {
        assert_eq!(
            verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields)), &page(end), Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
            Err(SealRefused::Discontinuous),
            "{why}",
        );
    }
    assert_eq!(
        verify_restore_chain_reply(&db_id, None, &proto::RestoreChainPage { entries: Vec::new(), end: Some(End::Succession(succession)) },
            Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
        "a page read from the head with no entry never ends at a successor's birth",
    );
}

pub(crate) fn sealed_restore_entry(
    signer: &Signer,
    seg: &SegmentGenesis,
    fields: rtdb_history::frame_header::RestoredControlFields,
    record_salt: [u8; 32],
) -> proto::SealedRestore {
    use rtdb_history::frame_header::{FrameHeader, FrameOpening, RestoredRecordOpening, restore_open_salt};

    let opening = RestoredRecordOpening { fields, salt: restore_open_salt(&record_salt) };
    let frame_opening = FrameOpening {
        header: FrameHeader::decode(&rtdb_shard_proof::PlacedFrameHeader { segment: seg.id(),
            time: rtdb_shard_proof::PlacedTime::Untimed,
            coordinates: rtdb_history::frame_header::FrameCoordinates::aligned(
                i64::try_from(fields.marker_version.0).unwrap() - i64::try_from(fields.marker_position.0).unwrap(),
            ),
            digest: [3; 32],
            commitment: Some(rtdb_shard_proof::PlacedCommitment::Restore(opening.digest().unwrap())),
            placed: true,
        }.encode().unwrap()).unwrap(),
        record_leaf: [5; 32],
    };
    seal_restore_entry(signer, seg, frame_opening, opening)
}

pub(crate) fn sealed_aligned_restore_entry(
    signer: &Signer,
    seg: &SegmentGenesis,
    fields: rtdb_history::frame_header::RestoredControlFields,
    record_salt: [u8; 32],
) -> proto::SealedRestore {
    use rtdb_history::frame_header::{
        ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment,
        RestoredRecordOpening, restore_open_salt,
    };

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
    signer: &Signer, seg: &SegmentGenesis, frame_opening: rtdb_history::frame_header::FrameOpening,
    opening: rtdb_history::frame_header::RestoredRecordOpening,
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
    let frames = SealedFrames::open(witness.clone(), vec![frame_opening]).unwrap();
    let [frame] = <[FrameProof; 1]>::try_from(frames.frames).unwrap();
    let database_id = Bytes::copy_from_slice(&seg.db.db.0.to_be_bytes());
    sealed_restore(&database_id, &SealedRestore { sealed: witness, frame, opening }).unwrap()
}

fn exact_floor_evidence(signer: &Signer, seg: &SegmentGenesis, floor_pos: u64) -> proto::RestorableFloor {
    use rtdb_history::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::SealedFrames, writer_seal::WriterSeal};
    let database_id = Bytes::copy_from_slice(&seg.db.db.0.to_be_bytes());
    let opening = FrameOpening {
        header: FrameHeader::decode(&rtdb_shard_proof::PlacedFrameHeader { segment: seg.id(),
            time: rtdb_shard_proof::PlacedTime::Untimed, coordinates: Default::default(), digest: [3; 32], commitment: None, placed: true,
        }.encode().unwrap()).unwrap(),
        record_leaf: [5; 32],
    };
    let at = Lsn(floor_pos);
    let root = logkeeper_contract::plain_root(at, [opening.commitment().unwrap()].into_iter()).unwrap();
    let batch = BatchSeal::sign_batch(signer, seg.id(), at, Lsn(floor_pos - 1), chain_base(seg.id()), [9; 32], root, at);
    let witness = WriterSeal { genesis: seg.clone(), seal: Some(batch) };
    let frame = SealedFrames::open(witness, vec![opening]).unwrap().take(at).unwrap();
    proto::RestorableFloor {
        cut: Some(proto::Cut { database_id, position: floor_pos, time_micros: Some(floor_pos as i64) }),
        evidence: Some(proto::restorable_floor::Evidence::Exact(seal_evidence(seg, Some(&batch), proto::SealKind::Exact))),
        exact_frame: Some(frame_evidence(&frame.frame).unwrap()),
    }
}

#[test]
fn restore_chain_refuses_entry_after_birth_terminated_link() {
    use proto::restore_chain_page::End;
    use rtdb_history::frame_header::RestoredControlFields;

    let writer = Signer::generate().unwrap();
    let seg = genesis(&writer, 1, Predecessor::Empty);
    let db_id = seg.db.db.0.to_be_bytes();

    let fields_a = RestoredControlFields {
        marker_position: Lsn(5),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(2),
    };
    let fields_b = RestoredControlFields {
        marker_position: Lsn(9),
        marker_version: rtdb_value::coord::Version(9),
        cap_position: rtdb_value::coord::Version(6),
        cap_time_micros: Some(6),
        previous_marker: None,
        restore_time_micros: Some(6),
    };
    let entry_a = sealed_restore_entry(&writer, &seg, fields_a, [0xa1; 32]);
    let entry_b = sealed_restore_entry(&writer, &seg, fields_b, [0xb2; 32]);

    let counterexample = proto::RestoreChainPage {
        entries: vec![entry_a.clone(), entry_b],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &counterexample, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromMarker(5), &counterexample, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_reply(&db_id, None, &counterexample, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );

    let single_birth = proto::RestoreChainPage {
        entries: vec![entry_a.clone()],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &single_birth, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Ok((vec![fields_a], VerifiedChainEnd::Birth)),
    );

    let birth_with_floor = proto::RestoreChainPage {
        entries: vec![entry_a.clone()],
        end: Some(End::Floor(exact_floor_evidence(&writer, &seg, 10))),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &birth_with_floor, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );

    let birth_with_next = proto::RestoreChainPage {
        entries: vec![entry_a],
        end: Some(End::NextMarker(1)),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&fields_a)), &birth_with_next, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );
}

#[test]
fn restore_chain_from_head_refuses_first_entry_differing_from_last_restore() {
    use proto::restore_chain_page::End;
    use rtdb_history::frame_header::RestoredControlFields;

    let writer = Signer::generate().unwrap();
    let seg = genesis(&writer, 1, Predecessor::Empty);
    let db_id = seg.db.db.0.to_be_bytes();

    let first_fields = RestoredControlFields {
        marker_position: Lsn(4),
        marker_version: rtdb_value::coord::Version(4),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(2),
    };
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(7),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(4)),
        restore_time_micros: Some(1),
    };
    let first_entry = sealed_restore_entry(&writer, &seg, first_fields, [0xc1; 32]);
    let second_entry = sealed_restore_entry(&writer, &seg, second_fields, [0xc2; 32]);

    let full_page = proto::RestoreChainPage {
        entries: vec![second_entry, first_entry.clone()],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &full_page, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Ok((vec![second_fields, first_fields], VerifiedChainEnd::Birth)),
    );

    let older_first_page = proto::RestoreChainPage {
        entries: vec![first_entry],
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &older_first_page, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(None), &older_first_page, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );

    let empty_birth = proto::RestoreChainPage {
        entries: Vec::new(),
        end: Some(End::Birth(proto::Empty {})),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &empty_birth, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(None), &empty_birth, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Ok((Vec::new(), VerifiedChainEnd::Birth)),
    );

    let empty_above_last_floor = proto::RestoreChainPage {
        entries: Vec::new(),
        end: Some(End::Floor(exact_floor_evidence(&writer, &seg, 8))),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &empty_above_last_floor, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Ok((Vec::new(), VerifiedChainEnd::Floor(8))),
    );

    let empty_at_last_floor = proto::RestoreChainPage {
        entries: Vec::new(),
        end: Some(End::Floor(exact_floor_evidence(&writer, &seg, 7))),
    };
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromHead(Some(&second_fields)), &empty_at_last_floor, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );
    assert_eq!(
        verify_restore_chain_page(&db_id, RestoreChainStart::FromMarker(0), &empty_above_last_floor, Some(&rtdb_shard_proof::PlacedCutVerifier), &rtdb_shard_proof::PlacedFrameFacts),
        Err(SealRefused::Discontinuous),
    );
}

#[test]
fn a_delivered_feed_certificate_reuses_only_an_adjacent_verified_page() {
    use rtdb_adapter_api::evidence::certificate::{ClientState, PageCertificates, verify_wire};
    use rtdb_history::certificate::{ReadKind, Selection};
    use rtdb_adapter_api::data::v1::cut_certificate::Opening;

    fn placed(wire: &proto::CutCertificate) -> &proto::PlacedCutCertificate {
        let Some(Opening::CriticalPlaced(placed)) = &wire.opening else { panic!("expected placed evidence") };
        placed
    }

    let database = [9; 16];
    let certificate = |version| {
        let mut wire = placed_cut_certificate(database, version, rtdb_history::mark_fold::Incarnation::default());
        let Some(Opening::CriticalPlaced(placed)) = &mut wire.opening else { panic!("expected placed evidence") };
        placed.rows.truncate(1);
        placed.owners.truncate(1);
        placed.placement = None;
        wire
    };
    let mut pages = PageCertificates::new(Some(&rtdb_shard_proof::PlacedCutVerifier));
    let selection = Selection::default();
    let mut state = ClientState::with_verifier(&rtdb_shard_proof::PlacedCutVerifier, Default::default());
    let mut first = certificate(35);
    pages.reduce_feed(&mut first, 34).unwrap();
    assert!(placed(&first).judge.is_some());
    verify_wire(&first, database, 35, &selection, &ReadKind::Feed { after: 34 }, &mut state).unwrap();

    let mut second = certificate(36);
    pages.reduce_feed(&mut second, 35).unwrap();
    assert!(placed(&second).judge.is_none() && placed(&second).reuse_of.is_some());
    assert_eq!(placed(&second).reused_owners, [0]);
    let kind = ReadKind::Feed { after: 35 };
    assert!(verify_wire(&second, database, 36, &selection, &kind, &mut ClientState::with_verifier(&rtdb_shard_proof::PlacedCutVerifier, Default::default())).is_err());
    verify_wire(&second, database, 36, &selection, &kind, &mut state).unwrap();

    pages.at_boundary();
    let mut boundary = certificate(37);
    pages.reduce_feed(&mut boundary, 36).unwrap();
    assert!(placed(&boundary).judge.is_some() && placed(&boundary).reuse_of.is_none());
}

/// A full-coverage Mark in a physical batch whose LSN differs from the certified version and judge version.
pub(crate) fn placed_cut_certificate(
    database: [u8; 16], version: u64, incarnation: rtdb_history::mark_fold::Incarnation,
) -> proto::CutCertificate {
    use rtdb_history::{
        certificate::SealedFrame,
        frame_header::{ContinuingHeader, ContinuingTime, ControlCommitment, ControlKind, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment},
        mark_fold::{FoldLeaf, MarkFold, OwnerRow, PlacementLeaf, TrailKind, TrailLeaf, UndoneLeaf, tree_of},
        merkle::{Peaks, RangeProof},
    };
    use rtdb_shard_proof::{Certificate, HomeProof, OwnerEvidence, OwnerProof, PlacementProof, ProvenRow, TrailProof};

    fn prove<L: FoldLeaf>(leaves: &[L], first: u64, len: u64) -> RangeProof {
        RangeProof::prove(&leaves.iter().map(FoldLeaf::leaf).collect::<Vec<_>>(), first, len).unwrap()
    }

    let signer = Signer::from_seed(&[4; 32]);
    let mut seg = genesis(&signer, 1, Predecessor::Empty);
    seg.db.db = DbId(u128::from_be_bytes(database));
    let rows = [
        OwnerRow { shard: 0, database, epoch: 0, epoch_from: 0, fenced_through: 40, last_grant: 40 },
        OwnerRow { shard: 2, database: [2; 16], epoch: 1, epoch_from: 10, fenced_through: 40, last_grant: 40 },
    ];
    let tiling = [
        PlacementLeaf { start: 0, end: Some(1 << 63), shard: 0 },
        PlacementLeaf { start: 1 << 63, end: None, shard: 2 },
    ];
    let empty = rtdb_history::merkle::TreeRoot::empty();
    let trail = [TrailLeaf { version: 10, kind: TrailKind::Place, placement: tree_of(&tiling), tables: empty, owners: tree_of(&rows) }];
    let undone = if incarnation.marker_lsn == 0 { Vec::new() } else {
        vec![UndoneLeaf { cap_version: incarnation.cap_version, marker_version: incarnation.marker_version }]
    };
    let fold = MarkFold {
        w: 60, lease_v: 90, lease_t: 0, home_epoch: 7, placed_from: 10,
        tenures: empty, trail: Peaks::of(&[trail[0].leaf()]), owners: tree_of(&rows),
        segments: empty, tables: empty, incarnation, undone: tree_of(&undone), restoring: None,
    };
    let mark_lsn = Lsn(21);
    let opening = FrameOpening {
        header: FrameHeader::decode(&rtdb_shard_proof::PlacedFrameHeader { segment: seg.id(),
            time: rtdb_shard_proof::PlacedTime::Untimed,
            coordinates: FrameCoordinates::aligned(39),
            digest: [3; 32],
            placed: true,
            commitment: Some(rtdb_shard_proof::PlacedCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() })),
        }.encode().unwrap()).unwrap(),
        record_leaf: [5; 32],
    };
    let commitment = opening.commitment().unwrap();
    let root = logkeeper_contract::plain_root(mark_lsn, [commitment].into_iter()).unwrap();
    let chain = chain_base(seg.id());
    let seal = BatchSeal::sign_batch(&signer, seg.id(), mark_lsn, Lsn(20), chain, chain, root, mark_lsn);
    let path = logkeeper_contract::PlainBatch { seal, commits: vec![commitment] }.path(mark_lsn).unwrap();
    let frame = SealedFrame { genesis: seg, seal, opening, path };
    let certificate = Certificate {
        version,
        judge: HomeProof { frame, fold },
        at_version: TrailProof { leaves: trail.to_vec(), proof: prove(&trail, 0, 1) },
        tables: Vec::new(),
        placement: Some(PlacementProof { leaves: tiling.to_vec(), proof: prove(&tiling, 0, 2) }),
        owners: rows.iter().enumerate().map(|(index, row)| {
            let row = ProvenRow { row: *row, proof: prove(&rows, index as u64, 1) };
            OwnerProof { at_v: row.clone(), at_j: row, evidence: OwnerEvidence::Fenced }
        }).collect(),
        undone,
    };
    use rtdb_adapter_api::evidence::certificate::CutVerifier as _;
    rtdb_shard_proof::PlacedCutVerifier.encode(&certificate.evidence().unwrap()).unwrap()
}

/// Moved from adapter-api with the placed table-class decoder: a signed read selection reads a placed opening's positive
/// table classes only through the installed verifier.
#[test]
fn exact_point_footprint_refuses_a_signed_missing_key_or_different_cell_window() {
    use std::collections::{BTreeMap, BTreeSet};
    use rtdb_adapter_api::evidence::read_selection::{query_digest, seal, verify};
    use rtdb_adapter_api::typed;
    use rtdb_trust::capability::PoolSigner;
    use rtdb_typed::{model::TableName, read::{ReadBinding, RowCell}};
    use rtdb_value::cell::CellRange;
    use rtdb_typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect},
        model::Value, query::{Projection, Query, Shape}};

    let table = TableName::new("app", "rows").unwrap();
    let query = Query {
        predicate: Predicate {
            table: table.clone(), places: [b"tenant-a".to_vec()].into(),
            families: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"target".to_vec()) }),
        },
        shape: Shape::Rows { project: Projection::All, order: vec![], limit: 1, after: None },
        staged: Default::default(), section_after: None,
    };
    let request = [typed::query_to_wire(&query, None).unwrap()];
    let cut = rtdb_adapter_api::data::v1::Cut { database_id: bytes::Bytes::from_static(&[5; 16]), position: 7, time_micros: Some(42) };
    let signer = PoolSigner::new(1, &[7; 32]);
    let binding = ReadBinding {
        tables: BTreeMap::from([(table, 19)]),
        windows: vec![CellRange::new(1, Some(2)).unwrap()],
        row_cells: vec![RowCell { place: b"tenant-a".to_vec(), id: b"target".to_vec(), cell: 1 }],
    };
    let opening = |binding: &ReadBinding| {
        let mut proof = rtdb_adapter_api::data::v1::CutCertificate {
            version: 7,
            opening: Some(rtdb_adapter_api::data::v1::cut_certificate::Opening::CriticalPlaced(rtdb_adapter_api::data::v1::PlacedCutCertificate {
                tables: Some(rtdb_adapter_api::data::v1::TableProof {
                    classes: vec![rtdb_adapter_api::data::v1::table_proof::Class { oid: 19, run: Some(rtdb_adapter_api::data::v1::RangeProof {
                        leaves: vec![bytes::Bytes::copy_from_slice(&19u32.to_be_bytes())], ..Default::default()
                    }) }],
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        seal(&cut, &mut proof, query_digest(&request), std::slice::from_ref(binding), "cell", "pool", &signer).unwrap();
        let Err(uninstalled) = verify(&cut, &proof, &request, "cell", "pool", &signer.slot(), None) else {
            panic!("a placed proof requires the installed verifier");
        };
        assert_eq!(uninstalled.code, rtdb_adapter_api::evidence::certificate::UNSUPPORTED_CUT_EXTENSION);
        verify(&cut, &proof, &request, "cell", "pool", &signer.slot(), Some(&rtdb_shard_proof::PlacedCutVerifier))
    };
    assert!(opening(&binding).unwrap().cell_bound());
    assert!(opening(&ReadBinding { row_cells: vec![], ..binding.clone() }).is_err());
    assert!(opening(&ReadBinding { windows: vec![CellRange::ALL], ..binding }).is_err());
}
