use logkeeper::{MemoryRegisters, Objects, PortError};
use logkeeper_contract::{
    BatchSeal, BoxFuture, CellId, DbId, FeedKey, FenceCertificate, KeeperId, KeyDigest, LOG_FORMAT,
    Member, NoRoots, NodeId, PositionState, Record, SegmentGenesis, SignedPosition, Signer, Zone, chain_fold, plain_root,
};
use logkeeper_proto::{Bucket, Condition, RegisterError, SegState, Tag, Versioning};
use logkeeper_testkit::{MemorySegmentKeys, TestIdentities};
use uuid::Uuid;

use crate::{CellLimits, PoolLog, database_scope::{KeyTombstone, SegmentKeyReconciliation}, memory::KeeperCell};

use super::*;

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

    fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
        panic!("history retirement keeps the object name")
    }

    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        panic!("segment shipping opens exact names")
    }
}

struct AcknowledgedKey {
    db: DbId,
    segment: SegmentId,
}

impl SegmentKeyReconciliation for AcknowledgedKey {
    fn reconcile(&self, db: DbId, segment: SegmentId) -> BoxFuture<'_, KeyTombstone> {
        Box::pin(async move {
            if db == self.db && segment == self.segment { KeyTombstone::Retired } else { KeyTombstone::Pending }
        })
    }

    fn unretired(&self, _: DbId) -> BoxFuture<'_, rtdb_value::error::Result<Vec<SegmentId>>> {
        panic!("shipping a segment lists no keys")
    }
}

struct SealedKeeperRecords {
    segment: SegmentId,
    records: Vec<Record>,
    /// One member serves this first record in place of its own.
    faulty: Option<(KeeperId, Record)>,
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
            let records = self.records.iter().skip(offset).take(max as usize).enumerate()
                .map(|(index, record)| (Lsn(from.0 + index as u64), record.clone())).collect::<Vec<_>>();
            let records = match &self.faulty {
                Some((faulty, wrong)) if *faulty == keeper && from == Lsn(1) =>
                    records.into_iter().map(|(at, record)| (at, if at == Lsn(1) { wrong.clone() } else { record })).collect(),
                _ => records,
            };
            Ok(SegReply::Records {
                state: SegState {
                    fencing: PositionState::Fenced, accepted, commit: accepted, last_masking: Lsn(0),
                    base: Lsn(1), tip: None, signed: None, stamp: None,
                },
                chain: chain_fold(chain_base(segment), &self.records[..offset]),
                records, seals: Vec::new(), plain_prefix: Vec::new(),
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
        let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: DbId(1) };
        let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT, admission: 0, quiet_ms: 0, feed_key: FeedKey::for_database(db.db), db,
            writer: [1; 32], writer_node: NodeId(1), segment_key: writer.public_key(), base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) }).collect(),
            masking_base: Lsn(0), nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        });
        let segment = SegmentRef::new(genesis.clone());
        let records = (1..=CHUNK_RECORDS + 1).map(|at| logkeeper_testkit::sealed_fixture(false, &at.to_be_bytes())).collect::<Vec<_>>();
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
        let port = Arc::new(SealedKeeperRecords { segment: self.segment.id, records, faulty: None });
        SegmentShipper::new(port, RecoveryHistory::new(archive))
    }
}

#[tokio::test]
async fn segment_shipping_checks_the_fence_and_preserves_exact_ciphertext() {
    let fixture = ClosedFixture::new();
    let archive = Arc::new(Archive(MemoryRegisters::new()));
    let keys = SegmentKeys::new(fixture.segment.db(), fixture.segment.id);
    let mut corrupted = fixture.records.clone();
    corrupted[0] = logkeeper_testkit::sealed_fixture(false, b"wrong");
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
    shipper.retire(fixture.segment.db(), fixture.segment.id, Lsn(1), fixture_end).await.unwrap();
    assert!(archive.get(keys.manifest().unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    assert!(archive.get(keys.chunk(Lsn(1)).unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    assert!(archive.get(keys.chunk(Lsn(CHUNK_RECORDS + 1)).unwrap().as_str()).await.unwrap().unwrap().0.is_empty());
    assert!(shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.is_err());
}

#[tokio::test]
async fn one_member_with_a_wrong_record_does_not_block_shipping() {
    let fixture = ClosedFixture::new();
    for faulty in 1..=3 {
        let archive = Arc::new(Archive(MemoryRegisters::new()));
        let port = Arc::new(SealedKeeperRecords {
            segment: fixture.segment.id, records: fixture.records.clone(),
            faulty: Some((KeeperId(faulty), logkeeper_testkit::sealed_fixture(false, b"wrong"))),
        });
        let shipper = SegmentShipper::new(port, RecoveryHistory::new(archive.clone()));
        shipper.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap();
        let keys = SegmentKeys::new(fixture.segment.db(), fixture.segment.id);
        let (chunk, _) = archive.get(keys.chunk(Lsn(1)).unwrap().as_str()).await.unwrap().unwrap();
        assert_eq!(&chunk[4..36], &fixture.records[0].plain_commit);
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
    let pool = PoolLog::new(Arc::new(keeper.handle(1, Arc::new(NoRoots))), keeper.verifier(), CellLimits::TEST_DEFAULT, keeper.scope())
        .with_recovery_history(shipper)
        .with_segment_key_reconciliation(Arc::new(AcknowledgedKey { db: fixture.segment.db().db, segment }));
    let log = pool.database(Uuid::from_u128(fixture.segment.db().db.0));
    let other = pool.database(Uuid::from_u128(2));
    let base = fixture.segment.genesis.base;
    let end = fixture.successor.genesis.predecessor_end();
    let keys = SegmentKeys::new(&log.db, segment);
    let manifest = keys.manifest().unwrap();
    let unrelated = SegmentKeys::new(&other.db, segment).manifest().unwrap();

    assert!(other.reconcile_segment_drop(segment).await.is_none());
    assert!(log.reconcile_segment_drop(segment).await.is_none());
    home.mark_unsettled_retirement(&log.db, segment);
    assert!(log.reconcile_segment_drop(segment).await.is_none());
    logkeeper_contract::SegmentKeys::delete(home.as_ref(), &logkeeper_testkit::dead_key(&log.db, segment)).await.unwrap();
    let acknowledgement = log.reconcile_segment_drop(segment).await.unwrap();
    let refusal = other.retire_segment_recovery(acknowledgement, base, end).await.unwrap_err();
    assert_eq!(refusal.code, crate::log_error(Refusal::InvalidBasis).code);
    assert!(archive.get(unrelated.as_str()).await.unwrap().is_none());
    assert!(!archive.get(manifest.as_str()).await.unwrap().unwrap().0.is_empty());

    let acknowledgement = log.reconcile_segment_drop(segment).await.unwrap();
    assert_eq!(log.retire_segment_recovery(acknowledgement, base, end).await.unwrap(), segment);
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
async fn segment_shipping_classifies_trimmed_corrupted_and_missing_replies_without_masking() {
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
        let manifest = SegmentKeys::new(fixture.segment.db(), fixture.segment.id).manifest().unwrap();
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
    for (members, expected) in [(1, Refusal::Unreachable), (2, Refusal::Corrupted)] {
        let mismatch_port = Arc::new(RefusingKeeperPort {
            replies: (1..=members).map(|keeper| (KeeperId(keeper), SegRefusal::PlainRootMismatch { seal: *batch_seal })).collect(),
        });
        let mismatch = SegmentShipper::new(mismatch_port, RecoveryHistory::new(archive.clone()));
        let error = mismatch.ship_predecessor(&fixture.segment, &fixture.successor, &fixture.identities).await.unwrap_err();
        assert_eq!(error.code, crate::log_error(expected).code);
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
