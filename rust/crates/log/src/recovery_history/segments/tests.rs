use std::sync::atomic::{AtomicBool, Ordering};

use logkeeper::{MemoryRegisters, Objects, PortError};
use logkeeper_contract::{
    BatchSeal, BoxFuture, FeedKey, FenceCertificate, KeeperId, KeyDigest, LOG_FORMAT,
    Member, NodeId, PositionState, Record, SegmentGenesis, SignedPosition, Signer, Zone, chain_base, chain_fold, plain_root,
};
use logkeeper_proto::{Bucket, Condition, RegisterError, SegReply, SegRequest, SegState, Tag, Versioning};
use logkeeper_testkit::{MemorySegmentKeys, TestIdentities};
use uuid::Uuid;

use crate::{CellLimits, PoolLog, log_address::log_ref, memory::{KeeperCell, named}};

use super::*;

#[test]
fn chunk_boundaries_include_the_final_lsn_and_reject_invalid_extents() {
    let end = u64::MAX;
    let base = end - CHUNK_RECORDS;
    let ranges = chunks(Lsn(base), Lsn(end)).unwrap().collect::<Vec<_>>();
    assert_eq!(ranges, [(Lsn(base), Lsn(end - 1)), (Lsn(end), Lsn(end))]);
    assert!(chunks(Lsn(end), Lsn(end - 1)).unwrap().next().is_none());
    assert!(chunks(Lsn(end), Lsn(end - 2)).is_err());
    assert!(chunks(Lsn(0), Lsn(0)).is_err());
    assert!(chunks(Lsn(1), Lsn(crate::seal_pack::MAX_RECORDS + 1)).is_err());
    assert!(ship_step::exported(end, end, Some(end), Some(end), 1));
    assert!(!ship_step::exported(end, end, Some(end), Some(end), 2));
    assert!(!ship_step::exported(base, end - 1, Some(base), Some(end), 16));
    assert!(ship_step::exported(base, end - 1, Some(base), Some(end - 1), 16));
    assert!(!ship_step::exported(base, end - 1, Some(base), Some(end - 1), 15));
    assert!(ship_step::export_slot(base, 7, base + 7));
    assert!(!ship_step::export_slot(base, 7, base + 6));
    assert!(!ship_step::export_slot(base, 7, base + 8));
    assert!(ship_step::export_slot(end, 0, end));
    assert!(!ship_step::export_slot(end, 1, 0));
}

#[tokio::test]
async fn retirement_reserves_both_absent_and_occupied_names() {
    use rtdb_blob::error::Error;

    let history = RecoveryHistory::new(Arc::new(Archive(MemoryRegisters::new())));
    let copy = Bytes::from_static(b"sealed");
    for (name, occupied) in [("history/absent", false), ("history/occupied", true)] {
        let key = ObjectKey::new(name).unwrap();
        assert!(matches!(history.ship(&key, Bytes::new()).await, Err(Error::Unsent(_))));
        assert_eq!(history.read(&key).await.unwrap(), None);
        if occupied {
            history.ship(&key, copy.clone()).await.unwrap();
            history.ship(&key, copy.clone()).await.unwrap();
            assert_eq!(history.read(&key).await.unwrap(), Some(copy.clone()));
            assert!(matches!(history.ship(&key, Bytes::from_static(b"other")).await, Err(Error::ConflictingObject(_))));
        }
        history.retire(&key).await.unwrap();
        history.retire(&key).await.unwrap();
        assert!(matches!(history.read(&key).await, Err(Error::ErasedUnderView)));
        assert!(matches!(history.ship(&key, copy.clone()).await, Err(Error::ErasedUnderView)));
    }
}

struct Archive(MemoryRegisters);

impl Objects for Archive {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        self.0.get(key)
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        self.0.put_if(key, bytes, condition)
    }
}

impl Bucket for Archive {
    fn name(&self) -> &str { "recovery-history" }

    fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
        Box::pin(async { Ok(Versioning::Unversioned) })
    }

    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        panic!("segment shipping opens exact names")
    }
}

struct SealedKeeperRecords {
    segment: SegmentId,
    records: Vec<Record>,
    seal: BatchSeal,
    fault: Fault,
}

enum Fault {
    None,
    ReplaceFirst(KeeperId, Record),
    OmitSeal,
    ChangeLastCommit { seen: AtomicBool, resign: bool },
}

impl KeeperPort for SealedKeeperRecords {
    fn key(&self) -> KeyDigest { [2; 32] }
    fn node(&self) -> NodeId { NodeId(2) }

    fn sign(&self, _: logkeeper_contract::SignKind, _: &[u8])
        -> std::io::Result<logkeeper_contract::IdentitySignature>
    {
        Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "This read-only port does not sign"))
    }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async move {
            let SegRequest::Read { segment, from, max } = request else { panic!("shipping only reads") };
            assert_eq!(segment, self.segment);
            let accepted = Lsn(self.records.len() as u64);
            let offset = (from.0 - 1) as usize;
            let mut records = self.records.iter().skip(offset).take(max as usize).enumerate()
                .map(|(index, record)| (Lsn(from.0 + index as u64), record.clone())).collect::<Vec<_>>();
            let mut seals = Vec::new();
            if records.last().is_some_and(|(at, _)| *at == accepted) {
                seals.push(self.seal);
            }
            match &self.fault {
                Fault::None => {}
                Fault::ReplaceFirst(faulty, wrong) => {
                    if *faulty == keeper && from == Lsn(1) { records[0].1 = wrong.clone(); }
                }
                Fault::OmitSeal => seals.clear(),
                Fault::ChangeLastCommit { seen, resign } => {
                    if seen.swap(true, Ordering::SeqCst) {
                        let (at, record) = records.last_mut().unwrap();
                        assert_eq!(*at, accepted);
                        record.plain_commit[0] ^= 1;
                        if *resign {
                            let plain = plain_root(from, records.iter().map(|(_, record)| record.plain_commit)).unwrap();
                            seals[0] = BatchSeal::sign_batch(
                                &Signer::from_seed(&[1; 32]), segment, accepted, Lsn(0), chain_base(segment),
                                self.seal.chain, plain, accepted,
                            );
                        }
                    }
                }
            }
            Ok(SegReply::Records {
                state: SegState {
                    fencing: PositionState::Fenced, accepted, commit: accepted,
                    base: Lsn(1), tip: None, signed: None, stamp: None,
                },
                chain: chain_fold(chain_base(segment), &self.records[..offset]),
                records, seals, plain_prefix: self.records[..offset].iter().map(|r| r.plain_commit).collect(),
            })
        })
    }
}

struct ClosedFixture {
    segment: SegmentRef,
    successor: SegmentRef,
    records: Vec<Record>,
    identities: TestIdentities,
}

impl ClosedFixture {
    fn new() -> Self {
        let writer = Signer::from_seed(&[1; 32]);
        let log_ref = log_ref(&named("cell", "pool").db(Uuid::from_u128(1)));
        let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT, admission: 0, quiet_ms: 0, feed_key: FeedKey::for_log(log_ref.log), log_ref,
            writer: [1; 32], writer_node: NodeId(1), segment_key: writer.public_key(), base: Lsn(1),
            predecessor: Predecessor::Empty { opaque_root_digest: [9; 32] },
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) }).collect(),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        });
        let segment = SegmentRef::new(genesis.clone());
        let records = (1..=CHUNK_RECORDS + 1).map(|at| logkeeper_testkit::sealed_fixture(&at.to_be_bytes())).collect::<Vec<_>>();
        let end = Lsn(records.len() as u64);
        let previous = chain_base(segment.id);
        let chain = chain_fold(previous, &records);
        let plain = plain_root(Lsn(1), records.iter().map(|record| record.plain_commit)).unwrap();
        let seal = BatchSeal::sign_batch(&writer, segment.id, end, Lsn(0), previous, chain, plain, end);
        let identities = TestIdentities::new();
        let fence = FenceCertificate {
            replies: genesis.members.iter().take(2).map(|member| {
                SignedPosition::sign(&identities.issue(member.keeper, member.zone.clone()), member.store, segment.id, PositionState::Fenced, end, chain, 1_000, logkeeper_contract::ClockBounds::DEFAULT, [0; 32]).unwrap()
            }).collect(),
        };
        let predecessor = Predecessor::Segment {
            id: segment.id, base: genesis.base, end, members: genesis.members.clone(), chain,
            seal: Some(seal), fence, checkpoint: None, header: Box::new(genesis.header()),
        };
        let successor = SegmentRef::new(logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            base: Lsn(end.0 + 1),
            predecessor,
            nonce: 2,
            ..genesis
        }));
        Self { segment, successor, records, identities }
    }

    fn shipper(&self, archive: Arc<Archive>, records: Vec<Record>) -> SegmentShipper {
        self.shipper_with(archive, records, Fault::None)
    }

    fn shipper_with(&self, archive: Arc<Archive>, records: Vec<Record>, fault: Fault) -> SegmentShipper {
        let Predecessor::Segment { seal: Some(seal), .. } = &self.successor.genesis.predecessor else { unreachable!() };
        let port = Arc::new(SealedKeeperRecords { segment: self.segment.id, records, seal: *seal, fault });
        SegmentShipper::new(port, RecoveryHistory::new(archive))
    }
}

#[tokio::test]
async fn segment_shipping_checks_the_fence_and_preserves_exact_ciphertext() {
    let fixture = ClosedFixture::new();
    let archive = Arc::new(Archive(MemoryRegisters::new()));
    let keys = SegmentKeys::new(fixture.segment.log_ref().log, fixture.segment.id);
    let mut corrupted = fixture.records.clone();
    corrupted[0] = logkeeper_testkit::sealed_fixture(b"wrong");
    let shipper = fixture.shipper(archive.clone(), corrupted);
    assert!(shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.is_err());
    assert!(archive.get(keys.manifest().unwrap().as_str()).await.unwrap().is_none());
    assert!(archive.get(keys.chunk(Lsn(1)).unwrap().as_str()).await.unwrap().is_none());

    let shipper = fixture.shipper(archive.clone(), fixture.records.clone());
    shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap();
    let (tail, _) = archive.get(keys.chunk(Lsn(CHUNK_RECORDS + 1)).unwrap().as_str()).await.unwrap().unwrap();
    let last = fixture.records.last().unwrap();
    assert_eq!(&tail[4..36], &last.plain_commit);
    assert_eq!(&tail[36..], last.bytes.as_ref());
    assert!(archive.get(keys.manifest().unwrap().as_str()).await.unwrap().is_some());

    let fixture_end = fixture.successor.genesis.predecessor_end();
    assert!(shipper.retire(fixture.segment.log_ref(), fixture.segment.id, Lsn(1), fixture_end).await.unwrap());
    assert!(archive.get(keys.manifest().unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    assert!(archive.get(keys.chunk(Lsn(1)).unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    assert!(archive.get(keys.chunk(Lsn(CHUNK_RECORDS + 1)).unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    assert!(shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.is_err());
}

#[tokio::test]
async fn one_member_with_a_wrong_record_does_not_block_shipping() {
    let fixture = ClosedFixture::new();
    let mut wrong_commit = fixture.records[0].clone();
    wrong_commit.plain_commit[0] ^= 1;
    for wrong in [wrong_commit, logkeeper_testkit::sealed_fixture(b"wrong")] {
        for faulty in 1..=3 {
            let archive = Arc::new(Archive(MemoryRegisters::new()));
            let shipper = fixture.shipper_with(
                archive.clone(), fixture.records.clone(), Fault::ReplaceFirst(KeeperId(faulty), wrong.clone()),
            );
            shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap();
            let keys = SegmentKeys::new(fixture.segment.log_ref().log, fixture.segment.id);
            let (chunk, _) = archive.get(keys.chunk(Lsn(1)).unwrap().as_str()).await.unwrap().unwrap();
            assert_eq!(&chunk[4..36], &fixture.records[0].plain_commit);
        }
    }
}

#[tokio::test]
async fn one_batch_across_two_chunks_needs_signed_commitments_on_both_passes() {
    let fixture = ClosedFixture::new();
    let keys = SegmentKeys::new(fixture.segment.log_ref().log, fixture.segment.id);
    let tail = keys.chunk(Lsn(CHUNK_RECORDS + 1)).unwrap();
    let manifest = keys.manifest().unwrap();
    for fault in [
        Fault::OmitSeal,
        Fault::ChangeLastCommit { seen: AtomicBool::new(false), resign: false },
        Fault::ChangeLastCommit { seen: AtomicBool::new(false), resign: true },
    ] {
        let archive = Arc::new(Archive(MemoryRegisters::new()));
        let shipper = fixture.shipper_with(archive.clone(), fixture.records.clone(), fault);
        assert!(shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.is_err());
        assert!(archive.get(tail.as_str()).await.unwrap().is_none());
        assert!(archive.get(manifest.as_str()).await.unwrap().is_none());

        let retry = fixture.shipper(archive.clone(), fixture.records.clone());
        retry.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap();
        let (bytes, _) = archive.get(tail.as_str()).await.unwrap().unwrap();
        assert_eq!(&bytes[4..36], &fixture.records.last().unwrap().plain_commit);
    }
}

#[tokio::test]
async fn a_ciphertext_only_manifest_cannot_acknowledge_authenticated_shipping() {
    let fixture = ClosedFixture::new();
    let archive = Arc::new(Archive(MemoryRegisters::new()));
    let shipper = fixture.shipper(archive.clone(), fixture.records.clone());
    shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap();
    let manifest = SegmentKeys::new(fixture.segment.log_ref().log, fixture.segment.id).manifest().unwrap();
    let (bytes, _) = archive.get(manifest.as_str()).await.unwrap().unwrap();
    let mut old = Vec::from(b"rtdb/recovery-segment/v1\0".as_slice());
    old.extend_from_slice(bytes.strip_prefix(b"rtdb/recovery-segment/v2\0").unwrap());
    let prior = Arc::new(Archive(MemoryRegisters::new()));
    prior.put_if(manifest.as_str(), Bytes::from(old), Condition::Absent).await.unwrap();
    let shipper = fixture.shipper(prior, fixture.records.clone());
    assert!(shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.is_err());
}

#[tokio::test]
async fn retirement_reopens_at_the_first_unfinished_window_of_the_exact_extent() {
    let fixture = ClosedFixture::new();
    let archive = Arc::new(Archive(MemoryRegisters::new()));
    let reopen = || fixture.shipper(archive.clone(), fixture.records.clone());
    let db = fixture.segment.log_ref();
    let segment = fixture.segment.id;
    let keys = SegmentKeys::new(db.log, segment);
    let base = Lsn(u64::MAX - 2 * RETIRE_RECORDS);
    let end = Lsn(u64::MAX);

    assert!(!reopen().retire(db, segment, base, end).await.unwrap());
    let next = Lsn(base.0 + RETIRE_RECORDS);
    assert!(archive.get(keys.chunk(next).unwrap().as_str()).await.unwrap().is_none());
    assert!(archive.get(keys.retired_prefix(base, end, 0).unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    assert!(archive.get(keys.retired_prefix(base, Lsn(end.0 - 1), 0).unwrap().as_str()).await.unwrap().is_none());
    assert!(!reopen().retire(db, segment, base, end).await.unwrap());
    assert!(archive.get(keys.chunk(end).unwrap().as_str()).await.unwrap().is_none());
    assert!(reopen().retire(db, segment, base, end).await.unwrap());
    for (first, _) in chunks(base, end).unwrap() {
        assert!(archive.get(keys.chunk(first).unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    }
}

#[tokio::test]
async fn recovery_slots_retire_only_for_the_acknowledged_segment_and_database() {
    let fixture = ClosedFixture::new();
    let home = Arc::new(MemorySegmentKeys::new());
    let keeper = KeeperCell::new(std::time::Duration::from_millis(100), home.clone()).unwrap();
    let archive = Arc::new(Archive(MemoryRegisters::new()));
    let shipper = fixture.shipper(archive.clone(), fixture.records.clone());
    shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap();
    let segment = fixture.segment.id;
    let pool = PoolLog::new(Arc::new(keeper.handle(1)), keeper.verifier(), CellLimits::TEST_DEFAULT, keeper.scope())
        .with_recovery_history(shipper);
    let log = pool.database(Uuid::from_u128(fixture.segment.log_ref().log.0));
    let other = pool.database(Uuid::from_u128(2));
    let base = fixture.segment.genesis.base;
    let end = fixture.successor.genesis.predecessor_end();
    let keys = SegmentKeys::new(log.log_ref().log, segment);
    let manifest = keys.manifest().unwrap();
    let unrelated = SegmentKeys::new(other.log_ref().log, segment).manifest().unwrap();

    assert!(other.reconcile_segment_drop(segment).await.unwrap().is_none());
    assert!(log.reconcile_segment_drop(segment).await.unwrap().is_none());
    home.mark_unsettled_retirement(&log.log_ref(), segment);
    assert!(log.confirm_tombstoned_segment_drop(segment).await.unwrap().is_none());
    let denied = logkeeper_contract::SegmentKeyObservationError::Denied {
        operation: logkeeper_contract::ObjectOperation::Get,
        object: "secondary".into(),
    };
    home.set_observe_override(log.log_ref().log, segment, Some(Err(denied.clone())));
    let error = log.reconcile_segment_drop(segment).await.err().unwrap();
    assert_eq!(error, crate::log_error(denied.into()));
    home.set_observe_override(log.log_ref().log, segment, None);
    let acknowledgement = log.reconcile_segment_drop(segment).await.unwrap().unwrap();
    let refusal = other.retire_segment_recovery(acknowledgement, base, end).await.unwrap_err();
    assert_eq!(refusal.code, crate::log_error(Refusal::InvalidBasis).code);
    assert!(archive.get(unrelated.as_str()).await.unwrap().is_none());
    assert!(!archive.get(manifest.as_str()).await.unwrap().unwrap().0.is_empty());

    let acknowledgement = log.reconcile_segment_drop(segment).await.unwrap().unwrap();
    assert_eq!(log.retire_segment_recovery(acknowledgement, base, end).await.unwrap(), Some(segment));
    for key in [manifest, keys.chunk(base).unwrap(), keys.chunk(end).unwrap()] {
        assert!(archive.get(key.as_str()).await.unwrap().unwrap().0.is_empty());
    }
    assert!(archive.get(unrelated.as_str()).await.unwrap().is_none());
}

struct RefusingKeeperPort {
    replies: std::collections::HashMap<KeeperId, logkeeper_proto::SegRefusal>,
}

impl KeeperPort for RefusingKeeperPort {
    fn key(&self) -> KeyDigest { [2; 32] }
    fn node(&self) -> NodeId { NodeId(2) }

    fn sign(&self, _: logkeeper_contract::SignKind, _: &[u8])
        -> std::io::Result<logkeeper_contract::IdentitySignature>
    {
        Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "This read-only port does not sign"))
    }

    fn call(&self, keeper: KeeperId, _: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        let reply = self.replies.get(&keeper).cloned();
        Box::pin(async move {
            match reply {
                Some(refusal) => Ok(SegReply::Refused(refusal)),
                None => Err(PortError::Unreachable),
            }
        })
    }
}

#[tokio::test]
async fn segment_shipping_classifies_trimmed_corrupted_and_missing_replies_without_hiding_them() {
    use logkeeper_proto::SegRefusal;

    let fixture = ClosedFixture::new();
    let archive = Arc::new(Archive(MemoryRegisters::new()));

    for (third, expected) in [(None, Refusal::Unreachable), (Some(SegRefusal::Busy), Refusal::Busy)] {
        let mut replies = std::collections::HashMap::from([
            (KeeperId(1), SegRefusal::Fenced), (KeeperId(2), SegRefusal::Fenced),
        ]);
        if let Some(reply) = third { replies.insert(KeeperId(3), reply); }
        let shipper = SegmentShipper::new(Arc::new(RefusingKeeperPort { replies }), RecoveryHistory::new(archive.clone()));
        let error = shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap_err();
        assert_eq!(error.code, crate::log_error(expected).code);
        let manifest = SegmentKeys::new(fixture.segment.log_ref().log, fixture.segment.id).manifest().unwrap();
        assert!(archive.get(manifest.as_str()).await.unwrap().is_none());
    }

    // Uneven trim replies report Trimmed (mapped to REFUSED_NOT_FOUND / refusal) rather than Unreachable.
    let trimmed_port = Arc::new(RefusingKeeperPort {
        replies: [
            (KeeperId(1), SegRefusal::Trimmed { base: Lsn(5) }),
            (KeeperId(2), SegRefusal::Trimmed { base: Lsn(3) }),
        ].into_iter().collect(),
    });
    let trimmed = SegmentShipper::new(trimmed_port, RecoveryHistory::new(archive.clone()));
    let error = trimmed.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap_err();
    assert_eq!(error.code, crate::log_error(Refusal::Trimmed { base: Lsn(3) }).code);

    // One member's trim base is no floor, whichever member reports it.
    for keeper in 1..=3 {
        let port = Arc::new(RefusingKeeperPort {
            replies: [(KeeperId(keeper), SegRefusal::Trimmed { base: Lsn(5) })].into_iter().collect(),
        });
        let shipper = SegmentShipper::new(port, RecoveryHistory::new(archive.clone()));
        let error = shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap_err();
        assert_eq!(error.code, crate::log_error(Refusal::Unreachable).code);
    }

    // A quorum of failed checks condemns the segment. One member's does not.
    let Predecessor::Segment { seal: Some(batch_seal), .. } = &fixture.successor.genesis.predecessor else { unreachable!() };
    for vote in [SegRefusal::Forged, SegRefusal::WriterUnbound, SegRefusal::PlainRootMismatch { seal: *batch_seal }] {
        for (members, expected) in [(1, Refusal::Unreachable), (2, Refusal::Corrupted)] {
            let mismatch_port = Arc::new(RefusingKeeperPort {
                replies: (1..=members).map(|keeper| (KeeperId(keeper), vote.clone())).collect(),
            });
            let mismatch = SegmentShipper::new(mismatch_port, RecoveryHistory::new(archive.clone()));
            let error = mismatch.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap_err();
            assert_eq!(error.code, crate::log_error(expected).code);
        }
    }

    // Quorum NotInScope maps to NotInScope rather than Unreachable.
    let scope_port = Arc::new(RefusingKeeperPort {
        replies: [
            (KeeperId(1), SegRefusal::NotInScope),
            (KeeperId(2), SegRefusal::NotInScope),
        ].into_iter().collect(),
    });
    let out_of_scope = SegmentShipper::new(scope_port, RecoveryHistory::new(archive));
    let error = out_of_scope.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap_err();
    assert_eq!(error.code, crate::log_error(Refusal::NotInScope).code);
}
