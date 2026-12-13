//! Passive staging directory and the ports that order its held publications.

use rtdb_typed::submit::{AdapterWriter, HistoryWindow, SubmitGrant};
use rtdb_tx::publication::{Part, PartKey, PublicationId};
use rtdb_value::{hash::Digest, labels::DecisionVisibility};

mod directory;
pub use directory::{Directory, Holding, PreparedStagePart, Reach, StagedPart, StagedUnitRemoval, manifest_across};

/// Where staged pages are allocated during one ordered staging edit, and how their keyring is published before any edit that
/// references them is ordered: the writer's own allocated-page port at N = 1, and the one the writer supplies through
/// [`crate::plane::Plane::publication`] to the shard runtime of a database of shards (SHARD-v2 R37).
#[async_trait::async_trait]
pub trait StagingPages: Send + Sync {
    /// The store the directory, its custody tree and the part bodies are allocated in, and any shard's objects read from.
    fn store(&self) -> &dyn rtdb_fold_persisted::cow_tree::AllocatedPageStore;

    /// Publishes the keyring of every page allocated through [`Self::store`]: called before the edit that references them is
    /// ordered, so a replay of the edit opens them.
    async fn finish(&self) -> rtdb_value::error::Result<()>;

    /// Retires the key custody of every protected payload this ground's database claimed that no root of `roots` references
    /// (R37): `roots` is every staging root that may hold a part, each owner's in a database of shards (SHARD-v2 R37, R57 §7),
    /// read once every edit home posted a seat was appended. Only an operation over writers at rest calls it, so no edit that
    /// names a claimed payload is in flight.
    async fn retire_unheld_payloads(&self, roots: &[rtdb_fold_persisted::history::StagingRoot]) -> rtdb_value::error::Result<()>;

    /// Proves that this exact protected payload's key is durably punctured in both regions.
    async fn staged_payload_retired(&self, page: &rtdb_format::cow_page::RootRef) -> rtdb_value::error::Result<bool>;
}

/// An in-memory page store, which publishes no keyring: the staging ground of tests.
#[async_trait::async_trait]
impl StagingPages for rtdb_fold_persisted::cow_tree::PackedPageStore {
    fn store(&self) -> &dyn rtdb_fold_persisted::cow_tree::AllocatedPageStore { self }

    async fn finish(&self) -> rtdb_value::error::Result<()> { Ok(()) }

    /// An in-memory store claims no key custody, so it holds no protected payload key to retire.
    async fn retire_unheld_payloads(&self, _roots: &[rtdb_fold_persisted::history::StagingRoot]) -> rtdb_value::error::Result<()> {
        Ok(())
    }

    async fn staged_payload_retired(&self, _page: &rtdb_format::cow_page::RootRef) -> rtdb_value::error::Result<bool> {
        Ok(false)
    }
}

/// Where a shard's staged publication parts are edited (SHARD-v2 R37, R57 §7): the pages a staging edit is allocated in, the
/// memory its page work is admitted under, and the staging stock it may charge, in bytes. The writer supplies one to the shard
/// runtime for each operation that stages, settles, abandons or hands off parts, and it serves that operation only.
#[derive(Clone)]
pub struct StagingGround {
    pub pages: std::sync::Arc<dyn StagingPages>,
    pub memory: std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    pub limit: u64,
}

impl StagingGround {
    /// The directory over this ground's pages.
    pub fn directory(&self) -> Directory<'_> { Directory::new(self.pages.store(), &self.memory) }
}

/// A staged-publication verb of a database of shards, which its writer runs through the shard runtime
/// ([`crate::plane::Plane::publication`]) once it has checked the caller's binding, the publication's database and key, and a
/// Publish retry or a completed key at home's receipt: each part lives at the owner of its cells (SHARD-v2 R37, R57 §7).
#[derive(Debug)]
pub enum PublicationOp {
    /// Stage `part` at `key`, replacing the part of digest `expected`; `protected` where it carries units.
    Stage { id: PublicationId, key: PartKey, expected: Option<Digest>, part: Part, protected: Option<ProtectedStage> },
    /// Abandon the publication at `manifest`, under a receipt retained until `expires_at`, judged at the keepers' witnessed
    /// lower bound `witnessed_lo`.
    Abandon { id: PublicationId, manifest: Digest, witnessed_lo: rtdb_value::timestamp::Timestamp, expires_at: rtdb_value::timestamp::Timestamp },
    /// Publish the parts named by `manifest`, with `tail`, as one decision; `expiry` is the caller's grant's, if it holds one.
    /// `turn` is the reservation turn the assembled decision is ordered by (SHARD-v2 R40): the owner or coordinator that decides
    /// it asks home's book, as it does for any turn-bearing decision, and the turn settles with the publication's receipt.
    Publish {
        id: PublicationId, manifest: Digest, tail: Option<Part>, within: Option<HistoryWindow>, visibility: DecisionVisibility,
        expiry: Option<rtdb_value::timestamp::Timestamp>, turn: rtdb_typed::reservation::Turn,
        custody_edep: Option<u64>,
        adoption: rtdb_typed::erase::binding::AdoptionEvidence,
    },
}

/// What the Stage of a part that carries units hands the shard runtime (SHARD-v2 R37, §5.1 K3, K9): the writer checked every
/// unit open under the chain's ledgers first, and the shard runtime attaches each unit at its anchor, at each cell its rows
/// write and at the cell the part is staged at, before it captures the part's decision fold set at the custodian and lands it.
#[derive(Debug)]
pub struct ProtectedStage {
    /// The units the part carries, as supplied: a refusal of one names it.
    pub units: std::collections::BTreeSet<Vec<u8>>,
    /// Each bound unit key at each cell its rows write.
    pub registrations: Vec<(rtdb_value::unit_digest::UnitAnchorKey, rtdb_value::cell::Cell)>,
    /// The minter's cell and exact digest for each unit in `registrations`.
    pub anchor_keys: Vec<rtdb_value::unit_digest::UnitAnchorKey>,
    /// The database's own erase-ledger mark the units were checked under, and the lineage's ledger mark.
    pub database_mark: Option<u64>,
    pub lineage: rtdb_fold_core::erasure::LedgerMark,
}

/// What a [`PublicationOp`] answers.
#[derive(Debug)]
pub enum PublicationAnswer {
    /// The part's digest and the manifest of the whole publication across its owners.
    Staged(StagedPart),
    /// The bytes the abandonment released across the owners.
    Abandoned(u64),
    /// The publication's receipt.
    Published(rtdb_tx::transact::Receipt),
}

/// Writer binding and scoped grant established by the adapter before enqueueing an operation.
#[derive(Clone, Copy, Debug)]
pub struct PublicationAdmission {
    pub writer: AdapterWriter,
    pub grant: Option<SubmitGrant>,
}
