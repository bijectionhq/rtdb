//! The fork family's closure a shard writer decides under (SHARD-v2 §12 as built, wave 46 R5b).
//!
//! An erase by unit closes the unit for the whole fork family through the family root's erase ledger, so a decision at
//! any shard of a forked or restored database must read that ledger, not only the markers and the shard ledger its own
//! stream holds. A shard writer holds a [`FamilyClosure`] over the database's [`ErasureReader`], the one reader home's
//! refresh fills, and:
//! - reads the chain's erasures as home last read them when it is built;
//! - re-reads them afresh before each batch and each cross-shard transaction, where its database's chain holds another
//!   ledger, as the unsharded writer does before a write decision (`ErasureWork::hold_family_closure`).
//!
//! A sharded member resolves each family erase once, on home, as a global record at a version `vg` of the one version
//! line (SHARD-v2 R5c, [`super::writer`]): home resolves before its batch, and a shard other than home refuses its
//! batch, retryably, until it has folded home's resolution ([`awaits_resolution`]). The same test is the seam a shard
//! follower's read-admission gate calls ([`FamilyClosure::require_resolved_at`]).
//!
//! The fresh read goes to the object store through the reader, as the unsharded path does, and never through home, so a
//! shard writer in another process reads the family root's ledger without home's process. Nothing here runs at N = 1:
//! no shard writer exists there.

use std::sync::Arc;

use rtdb_fold_core::erasure::{FamilyErase, LedgerMark, LineageErasures, PublicationAdmission, admit_publication};
use rtdb_fold_persisted::{history::ShardPlacement, ledger::erase_ledger::{AncestorMarks, ErasureReader}};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use uuid::Uuid;

/// Passive: where a shard writer reads its database's lineage erasures.
pub struct FamilyClosure {
    read: Option<FamilyRead>,
}

struct FamilyRead {
    reader: Arc<ErasureReader>,
    store: Arc<UnitStore>,
    database: Uuid,
    limit: u64,
}

impl FamilyClosure {
    /// The closure of `database`'s fork family, read through `reader` over `store`, whose erase ledgers cost at most
    /// `limit` bytes.
    pub fn over(reader: Arc<ErasureReader>, store: Arc<UnitStore>, database: Uuid, limit: u64) -> Arc<Self> {
        Arc::new(Self { read: Some(FamilyRead { reader, store, database, limit }) })
    }

    /// A database with no family: it reads no ledger and holds no closure. A shard writer built without a database
    /// around it (a model, a test) holds this one.
    pub fn alone() -> Arc<Self> { Arc::new(Self { read: None }) }

    /// The chain's erasures as the database last read them: what home's refresh left.
    pub fn current(&self) -> Arc<LineageErasures> {
        self.read.as_ref().map_or_else(LineageErasures::none, |read| read.reader.current())
    }

    /// The chain's erasures held before a decision: a database whose chain holds another ledger re-reads every other
    /// ledger's masking mark afresh, and the ledgers where a mark moved, so the decision reads every erase by unit the
    /// family root acknowledged before it (its entry is written and its mark raised ahead of the acknowledgement). A
    /// database whose chain is itself alone, once read, holds its closures in its own markers and reads nothing.
    ///
    /// The chain is the one home's refresh read, which names the ancestors and the lost ids the database succeeds; a
    /// reader that has read none yet takes it from `ancestors`, the ids the shard's fold metadata names.
    pub async fn hold(&self, ancestors: Vec<Uuid>) -> Result<Arc<LineageErasures>> {
        let Some(read) = &self.read else { return Ok(LineageErasures::none()) };
        let own = *read.database.as_bytes();
        let chain = match read.reader.read_mark() {
            Some(mark) if mark.0.iter().all(|(database, _)| *database == own) => return Ok(read.reader.current()),
            Some(mark) => mark.0.iter().map(|(database, _)| Uuid::from_bytes(*database)).collect(),
            None => rtdb_maintenance::jobs::lineage_chain(read.store.as_ref(), read.database, ancestors).await?,
        };
        read.reader.refresh(&chain, read.limit, AncestorMarks::Fresh).await
    }
}

/// Whether any of the family erases `owed` is one home has not resolved as far as `placement` has folded: a resolution
/// closes each unit it names in the erased-units ledger of every shard at its own version, so a unit still open there
/// is one whose resolution this placement map does not hold (SHARD-v2 R5c).
pub(super) fn awaits_resolution(owed: &[FamilyErase], placement: &ShardPlacement) -> bool {
    owed.iter().any(|erase| erase.units.iter().any(|unit| !placement.is_unit_erased(unit)))
}

/// The read-admission gate of a shard that serves reads without deciding writes, a follower's included (SHARD-v2 R5c):
/// refuses retryably, as [`FAMILY_ERASE_UNRESOLVED`](rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED), while `masks`, the member's
/// chain, holds a family erase whose resolution `placement`, the shard's folded map, does not hold yet, so no read shows
/// a version the resolution erases. Nothing at N = 1 and for a database with no family. The one test
/// [`FamilyClosure::require_resolved_at`] and a read's admission (`ReadAdmission::require_resolved_at`) share.
pub fn require_resolved_in(masks: &LineageErasures, placement: &ShardPlacement) -> Result<()> {
    if awaits_resolution(&masks.unresolved(), placement) {
        return Err(rtdb_value::error::Anomaly::from_code(rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED,
            "Home has not yet resolved an erase by unit this database's fork family root issued"));
    }
    Ok(())
}

impl FamilyClosure {
    /// [`require_resolved_in`] over the erasures this closure last read.
    pub fn require_resolved_at(&self, placement: &ShardPlacement) -> Result<()> {
        require_resolved_in(&self.current(), placement)
    }

    /// The newest entry of each ledger of the chain as the database last read it: the mark a router change is planned
    /// against (SHARD-v2 ix-routers). A closure with no family reads none.
    pub fn mark(&self) -> LedgerMark {
        self.read.as_ref().map_or_else(|| LedgerMark::empty(), |read| read.reader.mark())
    }

    /// Whether a ledger of the chain holds an entry newer than `planned` records, as the database last read it
    /// ([`FamilyClosure::hold`] reads afresh first): a change planned before that entry is planned again, so it never
    /// carries a model or a generation the entry erased (SHARD-v2 ix-routers, the ledger fence of the owner port).
    pub fn overtaken(&self, planned: &LedgerMark) -> bool {
        admit_publication(planned, &self.mark()) == PublicationAdmission::Overtaken
    }
}
