//! Open a placed root over a verified chain of fenced segments.

use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{
    Head, HeadVersion, Lsn, Predecessor, Refusal, SegmentRef,
    Versioned, Writer, root_digest,
};
use rtdb_log::{DatabaseLog, log_anomaly, write_anomaly, segment_continuity::SegmentContinuation};
use rtdb_value::error::{Anomaly, Result};

use rtdb_fold_persisted::durable_roots::{ColdImage, newest_object_through, publication::PublishedCheckpoint};

/// A `Hot` head this node's CAS installed, with the capability to write its segment that the seal returned: the one
/// writer that appends to it.
pub struct Won {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
    /// The head's version after the CAS. It is the writer's epoch only when the CAS began a tenure: a self-seal advances
    /// the version and keeps the epoch, which [`crate::pipeline::SeatLifecycle::open_writer`] reads from the head that
    /// names the segment.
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
    let newest = newest_object_through(store, log.database(), through).await?;
    let mut tail = Vec::new();
    let mut segment = current.clone();
    let root = loop {
        let covering = newest.as_ref().filter(|image| image.through >= segment.genesis.predecessor_end());
        match (&segment.genesis.predecessor, covering) {
            (predecessor, Some(image)) => {
                if names(predecessor, image).is_some_and(|named| !named) {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The root object is not the root the genesis continues"));
                }
                // The segments below the one this walk stops at are covered by the root but still in the head
                // chain. Each an earlier writer has not dropped (`K_S` not yet tombstoned) joins the tail, so this
                // writer's drop sweep deletes its `K_S` under the next covering checkpoint. Only a positive `K_S`
                // tombstone (`SegmentKeyError::Punctured`) proves a predecessor is already dropped; transient
                // keeper/key-home failures fail closed so an undropped segment is never forgotten.
                let mut above = segment.clone();
                while let Predecessor::Segment { id, .. } = &above.genesis.predecessor {
                    if log.segment_key_punctured(*id).await.map_err(log_anomaly)? {
                        break;
                    }
                    let older = match reads.predecessor(&above).await {
                        Ok(Some(older)) => older,
                        Ok(None) | Err(Refusal::NotFound | Refusal::Punctured) => break,
                        Err(error) => return Err(log_anomaly(error)),
                    };
                    above.genesis.continuation_of(&older.genesis, None, Some(verifier)).map_err(|reason| {
                        Anomaly::from_code(crate::errors::PREDECESSOR_UNSIGNED, "The segment's recorded predecessor evidence failed verification")
                            .with_context("reason", format!("{reason:?}").into())
                    })?;
                    tail.push(older.clone());
                    above = older;
                }
                break image.clone();
            }
            (Predecessor::Segment { .. }, None) => {
                let older = match reads.predecessor(&segment).await {
                    Ok(Some(older)) => older,
                    Ok(None) | Err(Refusal::NotFound | Refusal::Punctured) => {
                        return Err(Anomaly::from_code(
                            crate::errors::GENESIS_MISSING,
                            "A segment's predecessor has no readable genesis",
                        ));
                    }
                    Err(error) => return Err(log_anomaly(error)),
                };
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
    /// capability, handing over the checkpoint of the newest root published in that segment, and returns the
    /// `Won` a fresh database opens with.
    pub async fn reseal(self, store: &UnitStore) -> std::result::Result<Won, ResealRefused> {
        let published = match PublishedCheckpoint::newest_in(store, self.log.database(), self.writer.segment().id).await {
            Ok(published) => published,
            Err(anomaly) => return Err(ResealRefused { anomaly, withdrawn: Some(self) }),
        };
        let Withdrawn { log, writer } = self;
        let writer = match writer.reseal(published.map(PublishedCheckpoint::into_checkpoint)).await {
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
pub(crate) fn names(predecessor: &Predecessor, image: &ColdImage) -> Option<bool> {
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
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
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

    #[tokio::test]
    async fn fold_recovery_reports_missing_predecessor_as_genesis_missing_and_propagates_outage() {
        use logkeeper_testkit::{FaultLog, LogCall};

        let db = Uuid::from_u128(2);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = Scope { cell: CellId::new("test").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let log = PoolLog::over(
            Arc::clone(&faults), world.lock().unwrap().segment_keys(), verifier, CellLimits::TEST_DEFAULT, scope,
        ).database(db);
        let store = rtdb_unit_store::memory::writer();
        let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let created = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, birth.root.clone())).await.unwrap();
        let (previous, writer) = wake_as(&log, created.version).await;
        writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"record"), [0; 32])]).unwrap().await.unwrap();
        let (next, _writer) = wake_as(&log, previous.version).await;
        let successor = next.value.segment().unwrap();

        // Missing required predecessor genesis -> GENESIS_MISSING (never UNKNOWN_DATABASE).
        faults.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::NotFound));
        let missing = walk(&log, store.as_ref(), &successor).await.unwrap_err();
        assert_eq!(missing.code, crate::errors::GENESIS_MISSING);

        // Punctured required predecessor genesis -> GENESIS_MISSING.
        faults.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        let punctured = walk(&log, store.as_ref(), &successor).await.unwrap_err();
        assert_eq!(punctured.code, crate::errors::GENESIS_MISSING);

        // Unreachable required predecessor -> LOG_UNAVAILABLE (retryable).
        faults.inject(LogCall::Predecessor, logkeeper_contract::WriteError::Definite(Refusal::Unreachable));
        let unreachable = walk(&log, store.as_ref(), &successor).await.unwrap_err();
        assert_eq!(unreachable.code, rtdb_log::errors::LOG_UNAVAILABLE);
    }
}
