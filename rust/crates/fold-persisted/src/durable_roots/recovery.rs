//! Open a placed root over a verified chain of fenced segments.

use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{
    Head, HeadVersion, Lsn, Predecessor, Refusal, SegmentRef,
    Versioned, Writer, root_digest,
};
use rtdb_log::{DatabaseLog, log_anomaly, write_anomaly, segment_continuity::SegmentContinuation};
use rtdb_value::error::{Anomaly, Result};

use super::ColdImage;

/// A `Hot` head this node's CAS installed, with the capability to write its segment that the seal returned: the one
/// writer that appends to it.
pub struct Won {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
    /// The head's version after the CAS, which the writer's next seal expects.
    pub version: HeadVersion,
    /// The root the writer opens from: on a wake, the `Cold` head the CAS replaced; on a failover or a move, what
    /// [`Won::failover`] finds.
    pub root: ColdImage,
    /// The fenced segments that hold the records between `root` and the writer's segment, oldest first: empty on a wake.
    pub tail: Vec<SegmentRef>,
}

impl Won {
    /// The segment this writer alone appends to.
    pub fn segment(&self) -> &SegmentRef { self.writer.segment() }

    /// The `Won` of a failover, a move or a reseal onto new members, where the CAS that returned `won` and `writer`
    /// replaced a `Hot` head: walks the genesis predecessors from the genesis `won` carries down to the newest root
    /// object, and takes every fenced segment above that root as the tail. Each step checks the predecessor's
    /// final seal and quorum fence, and refuses `rtdb/predecessor-unsigned` otherwise.
    /// A walk that reaches the genesis of a woken root opens from that root's object. Refuses `rtdb/root-missing` when
    /// no root object covers the walk, and `rtdb/root-mismatch` when the object at the woken root's position is not
    /// the root its genesis names by digest. Refuses `rtdb/no-writer` unless `writer` writes the segment `won` names.
    pub async fn failover(log: DatabaseLog, writer: Box<dyn Writer>, store: &UnitStore, won: Versioned<Head>) -> Result<Self> {
        let Some(current) = won.value.segment() else { return Err(rtdb_log::no_writer()) };
        if current.id != writer.segment().id {
            return Err(rtdb_log::no_writer());
        }
        let (root, tail) = walk(&log, store, &current).await?;
        Ok(Self { log, writer, version: won.version, root, tail })
    }
}

/// The root a writer of `current` opens from and the fenced segments above it, oldest first ([`Won::failover`]).
pub async fn walk(log: &DatabaseLog, store: &UnitStore, current: &SegmentRef) -> Result<(ColdImage, Vec<SegmentRef>)> {
    walk_through(log, store, current, None).await
}

/// Opens the recorded prefix of an awake head, which ends at its genesis's predecessor.
pub async fn walk_recorded(log: &DatabaseLog, store: &UnitStore, current: &SegmentRef) -> Result<(ColdImage, Vec<SegmentRef>)> {
    walk_through(log, store, current, Some(current.genesis.predecessor_end())).await
}

/// Opens the newest published root at or below a checked settled suffix.
pub async fn walk_through(
    log: &DatabaseLog, store: &UnitStore, current: &SegmentRef, through: Option<Lsn>,
) -> Result<(ColdImage, Vec<SegmentRef>)> {
    let reads = log.segments.as_ref();
    let verifier = log.verifier.as_ref();
    let newest = super::newest_object_through(store, log.database(), through).await?;
    let mut tail = Vec::new();
    let mut segment = current.clone();
    let root = loop {
        let covering = newest.as_ref().filter(|image| image.through >= segment.genesis.predecessor_end());
        match (&segment.genesis.predecessor, covering) {
            (predecessor, Some(image)) => {
                if names(predecessor, image).is_some_and(|named| !named) {
                    return Err(Anomaly::from_code(crate::errors::ROOT_MISMATCH, "The root object is not the root the genesis continues"));
                }
                // The segments below the one this walk stops at are covered by the root but still in the head
                // chain. Each an earlier writer has not dropped (its K_S live, so its genesis and records still read)
                // joins the tail, so this writer's drop sweep deletes its K_S under the next covering checkpoint.
                // Both `Punctured` (K_S tombstone) and `NotFound` (keepers dropped the segment or K_S is absent)
                // mean the verified predecessor is already dropped; transient errors such as `Unreachable` keep it
                // in the tail so the next sweep still retries the drop.
                let mut above = segment.clone();
                while let Predecessor::Segment { .. } = &above.genesis.predecessor
                    && let Ok(Some(older)) = reads.predecessor(&above).await
                    && above.genesis.continuation_of(&older.genesis, None, Some(verifier)).is_ok()
                    && !matches!(reads.read(&older, older.genesis.base, 1).await, Err(Refusal::Punctured | Refusal::NotFound))
                {
                    tail.push(older.clone());
                    above = older;
                }
                break image.clone();
            }
            (Predecessor::Segment { .. }, None) => {
                let older = reads.predecessor(&segment).await.map_err(log_anomaly)?
                    .ok_or_else(|| Anomaly::from_code(crate::errors::GENESIS_MISSING, "A segment's predecessor has no genesis"))?;
                segment.genesis.continuation_of(&older.genesis, None, Some(verifier)).map_err(|reason| {
                    Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, "The segment's recorded predecessor evidence failed verification")
                        .with_context("reason", format!("{reason:?}").into())
                })?;
                tail.push(older.clone());
                segment = older;
            }
            // A database's birth root carries its window, so only its root object, written before its first append,
            // can stand for it.
            (Predecessor::Root { .. } | Predecessor::Checkpoint(_) | Predecessor::Empty, None) => {
                return Err(Anomaly::from_code(crate::errors::ROOT_MISSING, "The root a genesis continues has no root object"));
            }
        }
    };
    tail.reverse();
    Ok((root, tail))
}

/// A writer withdrawn from its database, with the capability to write its segment: what
/// its self-seal consumes.
pub struct Withdrawn {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
}

/// A self-seal that did not install a segment. `withdrawn` is the capability back when Logkeeper refused before it sent
/// any fence, so the old segment is still writable; `None` once it may have been fenced.
pub struct ResealRefused {
    pub anomaly: Anomaly,
    pub withdrawn: Option<Withdrawn>,
}

impl From<Anomaly> for ResealRefused {
    fn from(anomaly: Anomaly) -> Self { Self { anomaly, withdrawn: None } }
}

impl Withdrawn {
    /// The writer's self-seal (SPEC r4 Q1(a)): seals its segment onto fresh members and a fresh key through the
    /// capability, handing over `checkpoint`, the newest one a root object carries in that segment, and returns the
    /// `Won` a fresh database opens with.
    pub async fn reseal(self, store: &UnitStore) -> std::result::Result<Won, ResealRefused> {
        let checkpoint = match super::newest_checkpoint_in(store, self.log.database(), self.writer.segment().id).await {
            Ok(checkpoint) => checkpoint,
            Err(anomaly) => return Err(ResealRefused { anomaly, withdrawn: Some(self) }),
        };
        let Withdrawn { log, writer } = self;
        let writer = match writer.reseal(checkpoint).await {
            Ok(writer) => writer,
            Err(failed) => {
                let withdrawn = failed.writer.map(|writer| Withdrawn { log: log.clone(), writer });
                return Err(ResealRefused { anomaly: write_anomaly(failed.error), withdrawn });
            }
        };
        let won = log.head().await.map_err(log_anomaly)?;
        Ok(Won::failover(log, writer, store, won).await?)
    }
}

/// Whether the root `predecessor` wakes from is `image`: `None` when it names no root at `image`'s position.
fn names(predecessor: &Predecessor, image: &ColdImage) -> Option<bool> {
    match predecessor {
        Predecessor::Root { digest, through, .. } if *through == image.through => Some(root_digest(&image.root) == *digest),
        Predecessor::Checkpoint(checkpoint) if checkpoint.through == image.through => Some(checkpoint.names(&image.root)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use logkeeper_contract::{CellId, Head, HeadVersion, Lsn, Next, NodeId, NoRoots, Record, Scope, Sealed, Versioned, Writer as LogWriter};
    use logkeeper_testkit::MemoryLog;
    use rtdb_log::{CellLimits, DatabaseLog, PoolLog};
    use uuid::Uuid;

    use super::*;

    async fn wake_as(log: &DatabaseLog, expected: HeadVersion) -> (Versioned<Head>, Box<dyn LogWriter>) {
        match log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, expected, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap() {
            Sealed::Hot { head, writer } => (head, writer),
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }

    #[tokio::test]
    async fn offset_head_and_loss_births_record_the_checkpoint_version() {
        use crate::durable_roots::{ColdRoot, ForkCut, ForkRoot, RootBasis, RootRef, publication, put_birth_root};
        use rtdb_lineage::lineage;
        use rtdb_reclaim_ledger::collection::CollectionRecords;
        use rtdb_value::{coord::Version, timestamp::Timestamp};

        let [parent, child, successor] = [1, 2, 3].map(Uuid::from_u128);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap().identities();
        let scope = Scope { cell: CellId::new("test").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        ));
        let log = PoolLog::over(handle, world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope).database(parent);
        let store = rtdb_unit_store::memory::writer();
        let window = crate::meta::DEFAULT_HISTORY_WINDOW;
        let empty = ColdImage::empty(window).unwrap();
        put_birth_root(store.as_ref(), parent, &empty, None).await.unwrap();
        let created = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, empty.root)).await.unwrap();
        let (_, writer) = wake_as(&log, created.version).await;
        let physical = Lsn(7);
        let version = Version(47);
        writer.send(Lsn(1), (0..physical.0).map(|_| Record::plain(Bytes::from_static(b"record"), [0; 32])).collect())
            .unwrap().await.unwrap();
        let published = rtdb_catalog::publish::RootPublish {
            frontier: version, through: rtdb_value::coord::Lsn(physical.0), root: [3; 32],
            codec: 1, chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
            reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let root = RootRef { root_publish: published, through: physical, last_masking: Lsn(0), depth: 0 };
        let bytes = ColdRoot::Root(root.clone()).encode().unwrap();
        let checkpoint = writer.checkpoint(physical, logkeeper_contract::root_digest(&bytes), Lsn(0)).unwrap();
        publication::put_root(store.as_ref(), parent, 1, &root, checkpoint.clone()).await.unwrap();
        CollectionRecords::new(store.as_ref()).write_root_register(parent, 1, [(physical.0, [3; 32])], None).await.unwrap();
        let registered = crate::durable_roots::retained::RegisteredRetainedRoot::require(
            store.as_ref(), parent, physical, [3; 32],
        ).await.unwrap();
        let mut wrong = checkpoint.clone();
        wrong.root = [4; 32];
        assert_eq!(registered.open_checkpoint_basis(store.as_ref(), &wrong).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
        let fork = ForkRoot {
            parent, at: physical.0, root: [3; 32], cut: ForkCut::Head,
            depth: 1, window, birth_time: Timestamp(120), filtered: None, shared: None,
            custody_edep: None,
        };
        let basis = RootBasis::Fork { parent: Box::new(checkpoint), cap: physical };
        let head = ColdImage::of(&ColdRoot::Fork(fork.clone()), basis.clone()).unwrap();
        put_birth_root(store.as_ref(), child, &head, None).await.unwrap();
        assert_eq!(lineage::child_birth(store.as_ref(), parent, child).await.unwrap(),
            lineage::ChildBirth::Forked { at: version.0, as_of: None });
        let loss = ColdImage::of(&ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost: parent }, ..fork }), basis).unwrap();
        put_birth_root(store.as_ref(), successor, &loss, None).await.unwrap();
        assert_eq!(lineage::lineage(store.as_ref(), successor).await.unwrap().born_of.unwrap().source_through, version.0);

        CollectionRecords::new(store.as_ref()).write_root_register(parent, 1, [(8, [4; 32])], None).await.unwrap();
        put_birth_root(store.as_ref(), child, &head, None).await.unwrap();
        put_birth_root(store.as_ref(), successor, &loss, None).await.unwrap();
        let fresh = Uuid::from_u128(4);
        assert_eq!(put_birth_root(store.as_ref(), fresh, &head, None).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
    }

    #[tokio::test]
    async fn fold_recovery_refuses_a_continuation_without_a_quorum_fence() {
        let db = Uuid::from_u128(1);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = Scope { cell: CellId::new("test").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        ));
        let log = PoolLog::over(handle, world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope).database(db);
        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        crate::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, birth.root.clone())).await.unwrap();
        let (previous, writer) = wake_as(&log, created.version).await;
        writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"record"), [0; 32])]).unwrap().await.unwrap();
        let prior = previous.value.segment().unwrap();
        let (next, _writer) = wake_as(&log, previous.version).await;
        let successor = next.value.segment().unwrap();

        let (root, tail) = walk(&log, store.as_ref(), &successor).await.unwrap();
        assert_eq!(root, birth);
        assert_eq!(tail, vec![prior.clone()]);

        let mut genesis = successor.genesis;
        let Predecessor::Segment { fence, end, chain, .. } = &mut genesis.predecessor else { unreachable!() };
        fence.replies.truncate(1);
        assert_eq!(fence.check(&prior, log.verifier.as_ref()), Ok((*end, *chain, false)));
        let refused = walk(&log, store.as_ref(), &SegmentRef::new(genesis)).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb/predecessor-unsigned");
    }
}
