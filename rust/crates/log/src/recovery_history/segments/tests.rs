use logkeeper::{MemoryRegisters, Objects, PortError};
use logkeeper_contract::{
    BatchSeal, BoxFuture, CellId, DbId, DomainId, FeedKey, FenceCertificate, KeeperId, KeyDigest, LOG_FORMAT,
    Member, NodeId, PoolId, PositionState, Record, SegmentGenesis, SignedPosition, Signer, Zone, chain_fold, plain_root,
};
use logkeeper_proto::{Bucket, Condition, Fencing, RegisterError, SegState, Tag, Versioning};
use logkeeper_testkit::TestIdentities;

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

struct SealedKeeperRecords {
    segment: SegmentId,
    records: Vec<Record>,
}

impl KeeperPort for SealedKeeperRecords {
    fn key(&self) -> KeyDigest { [2; 32] }
    fn node(&self) -> NodeId { NodeId(2) }

    fn call(&self, _: KeeperId, request: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async move {
            let SegRequest::Read { segment, from, max } = request else { panic!("shipping only reads") };
            assert_eq!(segment, self.segment);
            let accepted = Lsn(self.records.len() as u64);
            let offset = (from.0 - 1) as usize;
            let records = self.records.iter().skip(offset).take(max as usize).enumerate()
                .map(|(index, record)| (Lsn(from.0 + index as u64), record.clone())).collect();
            Ok(SegReply::Records {
                state: SegState {
                    fencing: Fencing::Fenced, accepted, commit: accepted, last_masking: Lsn(0),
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
        let db = DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap(), db: DbId(1) };
        let genesis = SegmentGenesis {
            domain: DomainId::new("domain").unwrap(), format: LOG_FORMAT, feed_key: FeedKey::for_database(db.db), db,
            writer: [1; 32], writer_node: NodeId(1), segment_key: writer.public_key(), base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap() }).collect(),
            masking_base: Lsn(0), nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
        };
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
                SignedPosition::sign(&identities.issue(member.keeper, member.zone.clone()), segment.id, PositionState::Fenced, end, chain, 1_000, [0; 32]).unwrap()
            }).collect(),
        };
        let successor = SegmentRef::new(SegmentGenesis {
            base: Lsn(end.0 + 1),
            predecessor: Predecessor::Segment {
                id: segment.id, base: genesis.base, end, members: genesis.members.clone(), chain,
                seal: Some(seal), fence, checkpoint: None,
            },
            nonce: 2,
            ..genesis
        });
        Self { segment, successor, records, identities }
    }

    fn shipper(&self, archive: Arc<Archive>, records: Vec<Record>) -> SegmentShipper {
        let port = Arc::new(SealedKeeperRecords { segment: self.segment.id, records });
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
