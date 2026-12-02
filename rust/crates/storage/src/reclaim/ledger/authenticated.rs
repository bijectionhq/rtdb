use std::{cmp::Reverse, num::NonZeroUsize, sync::Arc};

use bytes::{BufMut, Bytes, BytesMut};
use rtdb_format::keys::PhysicalObjectName;
use rtdb_reclaim::{
    Digest, Edge, Edges, Epoch, Grant, Incarnation, Name, Owner, Position, Reason, RecoveryEdges,
    Refusal, RootId, Settled, State,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::{CasOutcome, Ledger, LedgerSnapshot};
use crate::{
    Error, ObjectKey,
    reclaim::{
        image,
        names::{ObjectCoordinate, legacy_incarnation},
        trace::{CasObservation, observe_grant},
    },
    sealing::cipher::Cipher,
};

/// The authenticated state of one database's reclamation ledger.
pub struct ReclamationLedger {
    storage: Ledger,
    database: Incarnation,
    cipher: Arc<Cipher>,
}

/// A read of the reclamation state and erasure subrecord at the same CAS revision.
pub struct ReclamationSnapshot {
    storage: LedgerSnapshot,
    state: State,
    erasure: Bytes,
    cipher: Arc<Cipher>,
}

/// A confirmed checkpoint and its authenticated recovery closure at a replica cut.
pub struct RecoveryCheckpoint<'a> {
    /// Stable ordered identity from this checkpoint's applied history confirmation.
    pub id: u128,
    pub root: RootId,
    pub through: Position,
    pub cover: &'a (dyn RecoveryEdges + Sync),
}

/// Evidence that the writer epoch was installed in this database's ledger.
#[derive(Debug, Eq, PartialEq)]
pub struct InstalledEpoch {
    database: Incarnation,
    epoch: Epoch,
    revision: u64,
}

impl InstalledEpoch {
    pub fn database(&self) -> Incarnation {
        self.database
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }
}

/// A grant observed in a committed, authenticated ledger revision.
/// A collector mirrors it in history before deleting the physical object.
#[derive(Debug, Eq, PartialEq)]
pub struct CommittedGrant(Grant);

impl CommittedGrant {
    pub fn grant(&self) -> &Grant {
        &self.0
    }

    /// Resolves the canonical provider key from the grant's recorded identity.
    pub fn object_key(&self) -> crate::Result<ObjectKey> {
        ObjectCoordinate::from_grant(&self.0)
            .ok_or_else(|| Error::Closed("The grant does not address a stored object".into()))?
            .key()
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum GrantOutcome {
    Committed {
        revision: u64,
        grants: Vec<CommittedGrant>,
    },
    NoEligibleObjects,
    Conflict,
}

impl ReclamationLedger {
    /// Uses the incarnation's stable ledger cipher across writer turnover and data key erasure.
    pub fn new(storage: Ledger, database: Incarnation, cipher: Arc<Cipher>) -> Self {
        Self {
            storage,
            database,
            cipher,
        }
    }

    pub fn database(&self) -> Incarnation {
        self.database
    }

    pub async fn read(&self) -> Result<ReclamationSnapshot> {
        let storage = self.storage.read().await?;
        let sealed = storage
            .bytes()
            .ok_or_else(|| invalid("The database's reclamation ledger is missing"))?;
        let binding = associated(self.database, storage.revision());
        let plaintext = self.cipher.open(&binding, sealed).map_err(invalid)?;
        let (state, erasure) = decode(self.database, plaintext)?;
        Ok(ReclamationSnapshot {
            storage,
            state,
            erasure,
            cipher: Arc::clone(&self.cipher),
        })
    }

    /// Creates the ledger at the first installed epoch of a new incarnation.
    pub async fn initialize(&self, epoch: Epoch, erasure: Bytes) -> Result<InstalledEpoch> {
        let storage = self.storage.read().await?;
        if storage.bytes().is_some() {
            return Err(already_initialized());
        }
        let state = State::new(self.database);
        let installed = install_state(&state, epoch)?;
        let snapshot = ReclamationSnapshot {
            storage,
            state,
            erasure,
            cipher: Arc::clone(&self.cipher),
        };
        match snapshot.cas(installed, "install", &[]).await? {
            CasOutcome::Committed { revision } => Ok(InstalledEpoch {
                database: self.database,
                epoch,
                revision,
            }),
            CasOutcome::Conflict => Err(already_initialized()),
        }
    }

    pub async fn install(&self, epoch: Epoch) -> Result<InstalledEpoch> {
        loop {
            let snapshot = self.read().await?;
            let revision = if snapshot.state.epoch() == Some(epoch) {
                snapshot.revision()
            } else {
                let state = install_state(&snapshot.state, epoch)?;
                match snapshot.cas(state, "install", &[]).await? {
                    CasOutcome::Committed { revision } => revision,
                    CasOutcome::Conflict => continue,
                }
            };
            return Ok(InstalledEpoch {
                database: self.database,
                epoch,
                revision,
            });
        }
    }
}

fn install_state(state: &State, epoch: Epoch) -> Result<State> {
    rtdb_reclaim::install(state, epoch).map_err(refused)
}

fn refused(refusal: Refusal) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.storage/reclaim-ledger-refused",
        format!("The reclaim ledger refused the transition: {refusal:?}"),
    )
}

fn already_initialized() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.storage/reclaim-ledger-exists",
        "The reclamation ledger already exists for this incarnation",
    )
}

impl ReclamationSnapshot {
    pub fn state(&self) -> &State {
        &self.state
    }

    pub fn erasure(&self) -> &Bytes {
        &self.erasure
    }

    pub fn revision(&self) -> u64 {
        self.storage.revision()
    }

    pub fn pending_grants(&self) -> impl Iterator<Item = CommittedGrant> + '_ {
        self.state
            .pending_grants()
            .map(|grant| self.read_back_grant(grant))
    }

    pub fn retry_grant(&self, name: &Name) -> Option<CommittedGrant> {
        self.state
            .retry_grant(name)
            .map(|grant| self.read_back_grant(grant))
    }

    fn read_back_grant(&self, grant: Grant) -> CommittedGrant {
        observe_grant(&grant, self.revision());
        CommittedGrant(grant)
    }

    pub(in crate::reclaim) async fn register_allocation(
        self,
        name: PhysicalObjectName,
        digest: Digest,
        children: &[Edge],
        edges: &(dyn Edges + Sync),
    ) -> Result<CasOutcome> {
        let state = rtdb_reclaim::create(
            &self.state,
            edges,
            legacy_incarnation(name.incarnation),
            &ObjectCoordinate::Default(name).name(),
            digest,
            children,
        )
        .map_err(refused)?;
        self.cas(state, "allocate", &[]).await
    }

    pub(in crate::reclaim) async fn release_allocation(
        self,
        producer: Incarnation,
        name: PhysicalObjectName,
    ) -> Result<bool> {
        let name = ObjectCoordinate::Default(name).name();
        let state =
            rtdb_reclaim::release_allocation(&self.state, producer, &name).map_err(refused)?;
        if self.state == state {
            return Ok(true);
        }
        Ok(matches!(
            self.cas(state, "release_allocation", &[]).await?,
            CasOutcome::Committed { .. }
        ))
    }

    /// Records a newer applied head under the writer's publication lock.
    /// The caller folds the durable roots from the confirmed history before recording its head.
    pub async fn advance_head(
        self,
        epoch: Epoch,
        head: Position,
        edges: &(dyn Edges + Sync),
    ) -> Result<CasOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        let state = rtdb_reclaim::advance_head(installed, edges, head).map_err(refused)?;
        self.cas(state, "advance_head", &[]).await
    }

    /// Admits the replacement before dropping any older recovery roots in the same revision.
    /// The caller holds the writer publication lock and binds the ID, cut and authenticated cover to the same applied confirmation.
    pub async fn retain_checkpoint(
        self,
        epoch: Epoch,
        checkpoint: RecoveryCheckpoint<'_>,
        keep: NonZeroUsize,
        history: &(dyn Edges + Sync),
    ) -> Result<CasOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        if self
            .state
            .roots()
            .any(|(_, root)| root.owner == Owner::Recovery(checkpoint.id))
        {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.storage/reclaim-checkpoint-held",
                "The checkpoint already has an active recovery root",
            ));
        }
        let mut state = rtdb_reclaim::retain_recovery(
            installed,
            history,
            checkpoint.id,
            checkpoint.root,
            checkpoint.through,
            checkpoint.cover,
        )
        .map_err(refused)?;
        let mut checkpoints: Vec<_> = state
            .roots()
            .filter_map(|(id, root)| {
                let Owner::Recovery(checkpoint) = root.owner else {
                    return None;
                };
                Some((root.target.cuts?.first(), checkpoint, id))
            })
            .collect();
        checkpoints.sort_unstable_by_key(|&coordinate| Reverse(coordinate));
        let superseded = checkpoints.into_iter().skip(keep.get()).collect::<Vec<_>>();
        if superseded.iter().any(|&(_, _, id)| id == checkpoint.root) {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.storage/reclaim-checkpoint-stale",
                "The proposed checkpoint precedes the retained recovery set",
            ));
        }
        for (_, _, id) in superseded {
            state = rtdb_reclaim::release(&state, id, Reason::Released).map_err(refused)?;
        }
        self.cas(state, "retain_checkpoint", &[]).await
    }

    /// Commits grants against the supplied applied head.
    /// The writer holds its publication lock from the ledger and history reads through this CAS.
    pub async fn grant(
        self,
        epoch: Epoch,
        edges: &(dyn Edges + Sync),
        candidates: &[Name],
    ) -> Result<GrantOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        let (state, grants) = rtdb_reclaim::grant(installed, edges, candidates);
        if grants.is_empty() {
            return Ok(GrantOutcome::NoEligibleObjects);
        }
        match self.cas(state, "grant", &grants).await? {
            CasOutcome::Committed { revision } => Ok(GrantOutcome::Committed {
                revision,
                grants: grants.into_iter().map(CommittedGrant).collect(),
            }),
            CasOutcome::Conflict => Ok(GrantOutcome::Conflict),
        }
    }

    pub async fn settle(self, grant: &CommittedGrant, outcome: Settled) -> Result<CasOutcome> {
        let state = rtdb_reclaim::settle(&self.state, grant.grant(), outcome).map_err(refused)?;
        self.cas(state, "settle", std::slice::from_ref(grant.grant()))
            .await
    }

    async fn cas(self, state: State, change: &'static str, grants: &[Grant]) -> Result<CasOutcome> {
        let database = self.state.database();
        let revision = self.storage.next_revision()?;
        let binding = associated(database, revision);
        let plaintext = encode(&state, &self.erasure)?;
        let sealed = self.cipher.seal(&binding, &plaintext)?;
        let observation = rtdb_types::dst_trace::enabled().then(|| CasObservation {
            database,
            epoch: state.epoch(),
            head: state.head(),
            change,
            grants: grants.to_vec(),
        });
        self.storage.cas_observed(sealed, observation).await
    }
}

fn associated(database: Incarnation, revision: u64) -> String {
    format!(
        "rtdb.reclaim/ledger-v2/{}/{revision}",
        rtdb_types::dst_trace::hex(&database.0)
    )
}

fn encode(state: &State, erasure: &[u8]) -> Result<Bytes> {
    let state = image::encode(state)?;
    let mut buffer = BytesMut::new();
    buffer.put_u64(state.len() as u64);
    buffer.put_slice(&state);
    buffer.put_slice(erasure);
    Ok(buffer.freeze())
}

fn decode(database: Incarnation, plaintext: Bytes) -> Result<(State, Bytes)> {
    let size = plaintext
        .first_chunk::<8>()
        .copied()
        .map(u64::from_be_bytes)
        .and_then(|size| usize::try_from(size).ok())
        .and_then(|size| size.checked_add(8))
        .filter(|&end| end <= plaintext.len())
        .ok_or_else(|| invalid("The authenticated ledger has an invalid state extent"))?;
    let state = image::decode(database, &plaintext[8..size])?;
    Ok((state, plaintext.slice(size..)))
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.storage/reclaim-ledger-envelope", error.to_string())
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, ops::RangeInclusive};

    use rtdb_reclaim::{
        EdgeSet, Position, SourcePosition, SourceWatermarks, Src, create, release_allocation,
    };
    use rtdb_types::kernel::ObjectName;

    use super::*;
    use crate::{
        LocalStore, MemoryStore, ObjectStore,
        reclaim::{
            allocate::{AllocationWriter, CompletedFile},
            deletion::ReclamationDeleter,
        },
    };

    struct EmptyEdges;

    struct CheckpointEdges(Edge);

    impl RecoveryEdges for CheckpointEdges {
        fn cover_edges(&self) -> EdgeSet {
            EdgeSet::Known(vec![self.0.clone()])
        }
    }

    impl SourceWatermarks for EmptyEdges {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for EmptyEdges {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            static EMPTY_HEADS: BTreeMap<Src, SourcePosition> = BTreeMap::new();
            Some(&EMPTY_HEADS)
        }
    }

    #[tokio::test]
    async fn ledger_keeps_the_newest_confirmed_recovery_roots() {
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([3; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let writer = AllocationWriter::new(Arc::clone(&ledger), store);
        ledger.initialize(1, Bytes::new()).await.unwrap();
        ledger
            .read()
            .await
            .unwrap()
            .advance_head(1, 3, &EmptyEdges)
            .await
            .unwrap();
        let keep = super::super::DEFAULT_RECOVERY_ROOTS;
        let mut covers = Vec::new();
        for (coordinate, root, through) in [(1, 100, 1), (2, 90, 2), (3, 80, 2), (4, 70, 2)] {
            let allocation = writer
                .put_at(3, &EmptyEdges, &[], Bytes::from(vec![through as u8]))
                .await
                .unwrap();
            let cover = CheckpointEdges(Edge {
                name: ObjectCoordinate::Default(allocation.name).name(),
                digest: allocation.digest,
            });
            let checkpoint = RecoveryCheckpoint {
                id: coordinate,
                root: RootId(root),
                through,
                cover: &cover,
            };
            assert!(matches!(
                ledger
                    .read()
                    .await
                    .unwrap()
                    .retain_checkpoint(1, checkpoint, keep, &EmptyEdges)
                    .await
                    .unwrap(),
                CasOutcome::Committed { .. }
            ));
            writer.release(&allocation).await.unwrap();
            covers.push(cover);
        }
        let snapshot = ledger.read().await.unwrap();
        let revision = snapshot.revision();
        assert_eq!(
            snapshot
                .state()
                .roots()
                .map(|(id, _)| id)
                .collect::<Vec<_>>(),
            [RootId(70), RootId(80)]
        );
        for (id, through, code) in [
            (2, 2, "rtdb.storage/reclaim-checkpoint-stale"),
            (4, 2, "rtdb.storage/reclaim-checkpoint-held"),
        ] {
            let checkpoint = RecoveryCheckpoint {
                id,
                root: RootId(id + 10),
                through,
                cover: &covers[id as usize - 1],
            };
            let error = ledger
                .read()
                .await
                .unwrap()
                .retain_checkpoint(1, checkpoint, keep, &EmptyEdges)
                .await
                .unwrap_err();
            assert_eq!(error.code, code);
        }
        assert_eq!(ledger.read().await.unwrap().revision(), revision);
    }

    #[tokio::test]
    async fn allocation_writer_registers_distinct_names_for_equal_bytes() {
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let body = Bytes::from_static(b"same page bytes");
        assert!(
            writer
                .put_at(1, &EmptyEdges, &[], body.clone())
                .await
                .is_err()
        );
        assert!(store.list(None).await.unwrap().is_empty());
        assert_eq!(ledger.read().await.unwrap().revision(), 1);

        let first = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let second = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        assert_eq!(first.digest, second.digest);
        assert_ne!(first.name, second.name);
        assert_eq!(second.revision, first.revision + 1);
        let snapshot = ledger.read().await.unwrap();
        let allocations = snapshot.state().to_image().allocations;
        for allocated in [first, second] {
            let coordinate = ObjectCoordinate::Default(allocated.name);
            assert_eq!(
                allocations[&coordinate.name()].digest,
                Some(allocated.digest)
            );
            assert_eq!(store.get(&coordinate.key().unwrap()).await.unwrap(), body);
        }
    }

    #[tokio::test]
    async fn ledger_allocates_the_completed_file_at_its_bound_length_and_digest() {
        let objects: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let initialized = ledger.initialize(1, Bytes::new()).await.unwrap();
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&objects));
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("completed.arrow");
        let original = b"one immutable completed file";
        std::fs::write(&path, original).unwrap();
        let length = original.len() as u64;
        for invalid in [length - 1, length + 1] {
            let error = writer
                .put_file_at(
                    0,
                    &EmptyEdges,
                    &[],
                    CompletedFile {
                        path: &path,
                        length: invalid,
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(error.code, "rtdb.storage/allocation-file-length");
        }
        assert_eq!(
            ledger.read().await.unwrap().revision(),
            initialized.revision()
        );
        let stored = writer
            .put_file_at(
                0,
                &EmptyEdges,
                &[],
                CompletedFile {
                    path: &path,
                    length,
                },
            )
            .await
            .unwrap();
        std::fs::write(path, b"rewritten completed file").unwrap();
        let selected = ObjectCoordinate::Default(stored.name).key().unwrap();
        assert_eq!(stored.length, length);
        assert_eq!(
            stored.digest,
            rtdb_format::catalog::publication_digest(original)
        );
        assert_eq!(objects.get(&selected).await.unwrap().as_ref(), original);
    }

    #[tokio::test]
    async fn allocated_create_rejects_equal_bytes_at_an_existing_name() {
        let directory = tempfile::tempdir().unwrap();
        let stores: Vec<Arc<dyn ObjectStore>> = vec![
            Arc::new(MemoryStore::default()),
            Arc::new(LocalStore::open(directory.path()).unwrap()),
        ];
        #[cfg(feature = "remote")]
        let stores = {
            let mut stores = stores;
            stores.push(Arc::new(crate::remote::RemoteStore::new(
                Arc::new(object_store::memory::InMemory::new()),
                None,
            )));
            stores
        };
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let body = Bytes::from_static(b"identical");
        for store in stores {
            let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
            let name = PhysicalObjectName {
                incarnation: uuid::Uuid::from_bytes(writer.producer().0[16..].try_into().unwrap()),
                sequence: 0,
            };
            let key = ObjectCoordinate::Default(name).key().unwrap();
            store.put(&key, body.clone()).await.unwrap();
            let error = writer
                .put_at(0, &EmptyEdges, &[], body.clone())
                .await
                .unwrap_err();
            assert_eq!(error.code, "rtdb.storage/immutable-object-conflict");
            assert_eq!(store.get(&key).await.unwrap(), body);
        }
    }

    #[tokio::test]
    async fn delete_granted_retires_late_bytes_without_deleting_an_equal_allocation() {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(LocalStore::open(directory.path()).unwrap());
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::local(&local),
            Incarnation([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let store: Arc<dyn ObjectStore> = local;
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let body = Bytes::from_static(b"same page bytes");
        let first = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let second = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let retired = ObjectCoordinate::Default(first.name);
        let survivor = ObjectCoordinate::Default(second.name);
        let snapshot = ledger.read().await.unwrap();
        let released =
            release_allocation(snapshot.state(), writer.producer(), &retired.name()).unwrap();
        assert!(matches!(
            snapshot
                .cas(released, "release_allocation", &[])
                .await
                .unwrap(),
            CasOutcome::Committed { .. }
        ));
        let GrantOutcome::Committed { grants, .. } = ledger
            .read()
            .await
            .unwrap()
            .grant(1, &EmptyEdges, &[retired.name(), survivor.name()])
            .await
            .unwrap()
        else {
            panic!("the released allocation needs a committed grant");
        };
        let [grant] = grants.as_slice() else {
            panic!("only the released allocation is grantable");
        };
        assert_eq!(grant.object_key().unwrap(), retired.key().unwrap());
        let retired_key = retired.key().unwrap();
        let foreign = ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([5; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        );
        let other: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        other.put(&retired_key, body.clone()).await.unwrap();
        let other_deleter = ReclamationDeleter::new(&foreign, Arc::clone(&other));
        assert!(other_deleter.delete_grant(grant).await.is_err());
        assert_eq!(other.get(&retired_key).await.unwrap(), body);

        let deleter = ReclamationDeleter::new(&ledger, Arc::clone(&store));
        let deleted = deleter.delete_grant(grant).await.unwrap();
        assert!(matches!(
            ledger
                .read()
                .await
                .unwrap()
                .settle(grant, deleted)
                .await
                .unwrap(),
            CasOutcome::Committed { .. }
        ));
        store.put(&retired_key, body.clone()).await.unwrap();
        let snapshot = ledger.read().await.unwrap();
        assert_eq!(snapshot.pending_grants().count(), 0);
        let late = snapshot.retry_grant(&retired.name()).unwrap();
        deleter.delete_grant(&late).await.unwrap();
        assert!(matches!(
            store.get(&retired_key).await,
            Err(crate::Error::MissingObject(_))
        ));
        assert_eq!(store.get(&survivor.key().unwrap()).await.unwrap(), body);
    }

    #[tokio::test]
    async fn ledger_epoch_install_preserves_the_erasure_subrecord() {
        let ledger = ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([0xff; 32]),
            Arc::new(Cipher::new(&[0x42; 32]).unwrap()),
        );
        let erasure = Bytes::from_static(b"the erasure subrecord");
        assert!(ledger.install(6).await.is_err());
        let initial = ledger.initialize(6, erasure.clone()).await.unwrap();
        assert_eq!(initial.revision(), 1);
        assert!(ledger.initialize(7, Bytes::new()).await.is_err());
        let installed = ledger.install(7).await.unwrap();
        assert_eq!(installed.database(), Incarnation([0xff; 32]));
        assert_eq!(installed.epoch(), 7);
        assert_eq!(installed.revision(), 2);
        assert_eq!(ledger.install(7).await.unwrap(), installed);
        assert!(ledger.install(6).await.is_err());
        let snapshot = ledger.read().await.unwrap();
        assert_eq!(snapshot.erasure(), &erasure);
        assert!(snapshot.state().require_installed(7).is_ok());
    }

    #[tokio::test]
    async fn ledger_bytes_are_bound_to_the_database_and_revision() {
        let storage = Ledger::memory();
        let cipher = Arc::new(Cipher::new(&[3; 32]).unwrap());
        let first =
            ReclamationLedger::new(storage.clone(), Incarnation([1; 32]), Arc::clone(&cipher));
        first.initialize(1, Bytes::new()).await.unwrap();
        let other = ReclamationLedger::new(storage.clone(), Incarnation([2; 32]), cipher);
        assert!(other.read().await.is_err());

        let raw = storage.read().await.unwrap();
        let replay = raw.bytes().unwrap().clone();
        assert_eq!(
            raw.cas(replay).await.unwrap(),
            CasOutcome::Committed { revision: 2 }
        );
        assert!(first.read().await.is_err());
    }

    #[tokio::test]
    async fn ledger_reopens_with_the_same_grant_after_fencing_the_old_writer() {
        let database = Incarnation([0xff; 32]);
        let producer = Incarnation([0xfe; 32]);
        let object = Name::Obj(ObjectName {
            incarnation: producer,
            seq: u64::MAX - 1,
        });
        let directory = tempfile::tempdir().unwrap();
        let cipher = Arc::new(Cipher::new(&[5; 32]).unwrap());
        let open = || {
            let store = LocalStore::open(directory.path()).unwrap();
            ReclamationLedger::new(Ledger::local(&store), database, Arc::clone(&cipher))
        };
        let first = open();
        first.initialize(1, Bytes::new()).await.unwrap();
        let snapshot = first.read().await.unwrap();
        let allocated = create(
            snapshot.state(),
            &EmptyEdges,
            producer,
            &object,
            [0x42; 32],
            &[],
        )
        .unwrap();
        let released = release_allocation(&allocated, producer, &object).unwrap();
        assert_eq!(
            snapshot
                .cas(released, "release_allocation", &[])
                .await
                .unwrap(),
            CasOutcome::Committed { revision: 2 },
        );
        let GrantOutcome::Committed {
            revision: 3,
            grants,
        } = first
            .read()
            .await
            .unwrap()
            .grant(1, &EmptyEdges, &[object.clone()])
            .await
            .unwrap()
        else {
            panic!("the released object needs a committed grant");
        };
        let stale = first.read().await.unwrap();
        let successor = open();
        assert_eq!(successor.install(2).await.unwrap().revision(), 4);
        let old_state = stale.state().clone();
        assert_eq!(
            stale.cas(old_state, "stale_fixture", &[]).await.unwrap(),
            CasOutcome::Conflict
        );
        let recovered = successor.read().await.unwrap();
        assert!(recovered.state().require_installed(1).is_err());
        assert_eq!(recovered.pending_grants().collect::<Vec<_>>(), grants);
        assert_eq!(recovered.retry_grant(&object).as_ref(), grants.first());
    }
}
