//! The proof that the root behind a cut was read back.
//!
//! Logkeeper keeps the digest of a root and never resolves it. So before RTDB lets a checkpoint vouch for log records, it reads
//! the root object itself, and every call that lets records go or ends a log takes the value that says so.

use bytes::Bytes;
use logkeeper_contract::{BoxFuture, Checkpoint, Digest32, Lsn, ReadResult, Refusal, SealedCut, root_digest};
use rtdb_domain::placement::DbRef;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod proven_root_step;
use proven_root_step::ReadBack;

/// What a root object says of itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRoot {
    pub reference: Bytes,
    pub through: Lsn,
    pub chain: Digest32,
}

impl StoredRoot {
    fn cut(&self) -> SealedCut {
        SealedCut { through: self.through, chain: self.chain, opaque_root_digest: root_digest(&self.reference) }
    }
}

/// Reads root objects back. The resolver in `fold-persisted` implements it.
///
/// It answers `None` where no such object exists, and it has checked the basis of one that it returns. [`ProvenRoot`] compares
/// the digest, the position and the chain itself.
pub trait RootReadBack: Send + Sync {
    fn read_back<'a>(&'a self, db: &'a DbRef, cut: &'a SealedCut) -> BoxFuture<'a, ReadResult<Option<StoredRoot>>>;
}

/// The root of `cut` was read back from the store of `db`. A root object is never written again, so the proof stays good.
///
/// ```compile_fail,E0451
/// fn forge(db: rtdb_domain::placement::DbRef, cut: logkeeper_contract::SealedCut) -> rtdb_log::proven_root::ProvenRoot {
///     rtdb_log::proven_root::ProvenRoot { db, cut }
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProvenRoot {
    db: DbRef,
    cut: SealedCut,
}

impl ProvenRoot {
    /// Reads the root that `cut` of `db` names. [`Refusal::NotFound`] where no object is there, [`Refusal::Corrupted`] where it
    /// is another root, and [`Refusal::InvalidBasis`] for a cut that names none.
    pub async fn read_back(roots: &dyn RootReadBack, db: &DbRef, cut: SealedCut) -> ReadResult<Self> {
        if !Checkpoint::names_root(&cut.opaque_root_digest) { return Err(Refusal::InvalidBasis); }
        let stored = roots.read_back(db, &cut).await?;
        let same = stored.as_ref().is_some_and(|stored| stored.cut() == cut);
        match proven_root_step::judged(stored.is_some(), same) {
            ReadBack::Missing => Err(Refusal::NotFound),
            ReadBack::Other => Err(Refusal::Corrupted),
            ReadBack::Proven => Ok(Self { db: db.clone(), cut }),
        }
    }

    /// [`Self::read_back`] for the root that `checkpoint` names. It does not check the evidence of the checkpoint.
    pub async fn of_checkpoint(roots: &dyn RootReadBack, checkpoint: &Checkpoint) -> ReadResult<Self> {
        let db = crate::log_address::database(&checkpoint.log_ref).map_err(|_| Refusal::InvalidBasis)?;
        Self::read_back(roots, &db, cut_of(checkpoint)).await
    }

    pub fn cut(&self) -> &SealedCut { &self.cut }

    /// Whether this is the root that `checkpoint` names: of the same database, whatever pool holds it, and at the same cut.
    pub fn proves(&self, checkpoint: &Checkpoint) -> bool {
        proven_root_step::covers(crate::log_address::names(&checkpoint.log_ref, &self.db), cut_of(checkpoint) == self.cut)
    }

    /// `checkpoint` with this proof, where it proves it.
    pub fn rooted(&self, checkpoint: Checkpoint) -> Option<RootedCheckpoint> {
        proven_root_step::handed_on(self.proves(&checkpoint), checkpoint).map(RootedCheckpoint)
    }

    /// A proof that no store was asked for.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn assumed(db: DbRef, through: Lsn, chain: Digest32, reference: &[u8]) -> Self {
        Self { db, cut: SealedCut { through, chain, opaque_root_digest: root_digest(reference) } }
    }
}

fn cut_of(checkpoint: &Checkpoint) -> SealedCut {
    SealedCut { through: checkpoint.through, chain: checkpoint.chain, opaque_root_digest: checkpoint.opaque_root_digest }
}

/// A checkpoint that Logkeeper may take from RTDB: its root was read back, or it names none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootedCheckpoint(Checkpoint);

impl RootedCheckpoint {
    /// A checkpoint without a root, which leaves nothing to prove. `None` where it names one.
    pub fn rootless(checkpoint: Checkpoint) -> Option<Self> {
        proven_root_step::handed_on(!checkpoint.has_root(), checkpoint).map(Self)
    }

    pub fn checkpoint(&self) -> &Checkpoint { &self.0 }

    pub fn into_checkpoint(self) -> Checkpoint { self.0 }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{CheckpointEvidence, FenceCertificate, NO_ROOT, Signer};
    use uuid::Uuid;

    use super::*;
    use crate::memory::named;

    struct Holds(Option<StoredRoot>);

    impl RootReadBack for Holds {
        fn read_back<'a>(&'a self, _: &'a DbRef, _: &'a SealedCut) -> BoxFuture<'a, ReadResult<Option<StoredRoot>>> {
            Box::pin(std::future::ready(Ok(self.0.clone())))
        }
    }

    fn db(pool: &str, id: u128) -> DbRef { named("cell", pool).db(Uuid::from_u128(id)) }

    fn stored() -> StoredRoot { StoredRoot { reference: Bytes::from_static(b"root"), through: Lsn(3), chain: [4; 32] } }

    fn cut() -> SealedCut { SealedCut { through: Lsn(3), chain: [4; 32], opaque_root_digest: root_digest(b"root") } }

    fn checkpoint(db: &DbRef, cut: SealedCut) -> Checkpoint {
        let genesis = crate::seal_pack::tests::test_genesis(&Signer::from_seed(&[1; 32]), Lsn(1));
        Checkpoint {
            log_ref: crate::log_address::log_ref(db), through: cut.through, chain: cut.chain, opaque_root_digest: cut.opaque_root_digest,
            evidence: CheckpointEvidence::Sealed {
                genesis: genesis.header(), fence_certificate: FenceCertificate { replies: Vec::new() }, tip: None,
            },
        }
    }

    #[tokio::test]
    async fn a_root_is_proven_only_when_the_same_root_is_read_back() {
        let db = db("pool", 7);
        let read = |held| async move { ProvenRoot::read_back(&Holds(held), &self::db("pool", 7), cut()).await };
        assert_eq!(read(Some(stored())).await, Ok(ProvenRoot::assumed(db, Lsn(3), [4; 32], b"root")));
        assert_eq!(read(None).await, Err(Refusal::NotFound));
        for other in [
            StoredRoot { reference: Bytes::from_static(b"other"), ..stored() },
            StoredRoot { through: Lsn(4), ..stored() },
            StoredRoot { chain: [5; 32], ..stored() },
        ] {
            assert_eq!(read(Some(other)).await, Err(Refusal::Corrupted));
        }
    }

    #[tokio::test]
    async fn a_cut_without_a_root_is_never_proven() {
        let bare = SealedCut { opaque_root_digest: NO_ROOT, ..cut() };
        assert_eq!(ProvenRoot::read_back(&Holds(Some(stored())), &db("pool", 7), bare).await, Err(Refusal::InvalidBasis));
        let checkpoint = checkpoint(&db("pool", 7), bare);
        assert_eq!(ProvenRoot::of_checkpoint(&Holds(Some(stored())), &checkpoint).await, Err(Refusal::InvalidBasis));
    }

    #[tokio::test]
    async fn a_proof_covers_the_exact_checkpoint_of_its_own_database() {
        let db = self::db("pool", 7);
        let checkpoint = |db: &DbRef, cut| checkpoint(db, cut);
        let root = ProvenRoot::of_checkpoint(&Holds(Some(stored())), &checkpoint(&db, cut())).await.unwrap();
        assert!(root.proves(&checkpoint(&db, cut())));
        assert!(root.proves(&checkpoint(&self::db("other", 7), cut())), "a database keeps its roots when it moves to another pool");
        assert!(!root.proves(&checkpoint(&self::db("pool", 8), cut())));
        for other in [
            SealedCut { through: Lsn(4), ..cut() },
            SealedCut { chain: [5; 32], ..cut() },
            SealedCut { opaque_root_digest: root_digest(b"other"), ..cut() },
            SealedCut { opaque_root_digest: NO_ROOT, ..cut() },
        ] {
            assert!(!root.proves(&checkpoint(&db, other)));
            assert_eq!(root.rooted(checkpoint(&db, other)), None);
        }
        assert!(root.rooted(checkpoint(&db, cut())).is_some());
    }

    #[test]
    fn a_checkpoint_that_names_a_root_is_never_rootless() {
        let db = db("pool", 7);
        assert_eq!(RootedCheckpoint::rootless(checkpoint(&db, cut())), None);
        assert!(RootedCheckpoint::rootless(checkpoint(&db, SealedCut { opaque_root_digest: NO_ROOT, ..cut() })).is_some());
    }
}
