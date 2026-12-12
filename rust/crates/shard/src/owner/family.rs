//! The fork family's closure a shard writer decides under and every owner's read is admitted under (SHARD-v2 §12 as
//! built, wave 46 R5b, R52).
//!
//! An erase by unit closes the unit for the whole fork family through the family root's erase ledger, so a decision at
//! any shard of a forked or restored database must read that ledger, not only the markers and the shard ledger its own
//! stream holds. A shard writer holds a [`FamilyClosure`] over the database's [`ErasureReader`], the one reader home's
//! refresh fills, and:
//! - reads the chain's erasures as home last read them when it is built;
//! - re-reads them afresh before each batch and each cross-shard transaction, where its database's chain holds another
//!   ledger, as the unsharded writer does before a write decision (`ErasureWork::hold_family_closure`).
//!
//! **Read admission is the committed mask (R52).** A logical erase is one family-level mask commit: the issuer's ledger
//! entry under its masking mark. Every owner read the shard runtime serves is admitted under that committed mask, read
//! afresh at the family's publication boundary ([`FamilyClosure::admit`]), and applies it directly to the owner's state
//! ([`admit_owner`]): a version carrying a closed unit reads as a payload-free tombstone over its own valid-time slice in
//! rows, signed sections, ranked statistics and change pages alike, whether the owner holds it in its live rows, its own
//! files or a base it adopted by reference. No owner read waits for any member's resolution of the erase.
//!
//! No member resolves a family erase through home's stream (SHARD-v2 R52): no shard waits for one before its batch or its
//! flush, and a placed member, scoped from its first `Place`, resolves by its derived erase (§5.1 K12).
//!
//! The fresh read goes to the object store through the reader, as the unsharded path does, and never through home, so a
//! shard writer or reader in another process reads the family root's ledger without home's process. Nothing here runs
//! at N = 1: no shard writer and no shard reader exists there.

use std::sync::Arc;

use rtdb_fold_core::erasure::{LedgerMark, LineageErasures, PublicationAdmission, admit_publication};
use rtdb_fold_persisted::{head::HeadState, ledger::erase_ledger::{AncestorMarks, ErasureReader}};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use uuid::Uuid;

/// Passive: where a shard writer and the shard runtime's reads read their database's lineage erasures.
pub struct FamilyClosure {
    read: Option<FamilyRead>,
    /// The committed mask a follower's read was admitted under, which it has no ledger reader to read afresh
    /// ([`FamilyClosure::committed`]).
    committed: Option<Arc<LineageErasures>>,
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
        Arc::new(Self { read: Some(FamilyRead { reader, store, database, limit }), committed: None })
    }

    /// A database with no family: it reads no ledger and holds no closure. A shard writer built without a database
    /// around it (a model, a test) holds this one.
    pub fn alone() -> Arc<Self> { Arc::new(Self { read: None, committed: None }) }

    /// The closure a certified follower's reads of its owners are admitted under (SHARD-v2 R52, ix-placeset): the committed mask
    /// its own read admission took ([`rtdb_fold_core::erasure::LineageErasures`] read at the family's publication boundary), taken
    /// as is. A follower runs no writer and holds no ledger reader, so [`FamilyClosure::admit`] answers this mask; it writes
    /// nothing, so it never holds or fences.
    pub fn committed(masks: Arc<LineageErasures>) -> Arc<Self> { Arc::new(Self { read: None, committed: Some(masks) }) }

    /// The chain's erasures as the database last read them: what home's refresh left.
    pub fn current(&self) -> Arc<LineageErasures> {
        self.read.as_ref().map_or_else(LineageErasures::none, |read| read.reader.current())
    }

    pub(crate) async fn require_hold_admission(&self) -> Result<()> {
        let Some(read) = &self.read else { return Ok(()) };
        let root = rtdb_unit_store::crypt::lineage_secrets::lineage_of(read.store.as_ref(), read.database).await?;
        rtdb_unit_store::crypt::lineage::hold_fence::require_unfenced(read.store.as_ref(), root).await
    }

    pub(crate) async fn require_hold_turn(&self, id: [u8; 32], epoch: u64) -> Result<()> {
        use rtdb_unit_store::crypt::lineage::hold_fence::{fenced, require_erase_turn};

        let read = self.read.as_ref().ok_or_else(fenced)?;
        require_erase_turn(read.store.as_ref(), read.database, id, epoch).await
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
        if read.reader.read_mark().is_some_and(|mark| mark.0.iter().all(|(database, _)| *database == own)) {
            return Ok(read.reader.current());
        }
        read.refresh(ancestors).await
    }

    /// The committed family mask a read is admitted under (SHARD-v2 R52): every ledger of the chain, the database's own
    /// included, read afresh through its masking mark, the family's publication boundary, so a read admitted after an
    /// erase by unit was acknowledged anywhere in the family holds its closure. It never waits on a member's resolution:
    /// the mask applies to each owner's state directly ([`admit_owner`]). `ancestors` is as [`Self::hold`] takes it. A
    /// closure with no family admits none.
    pub async fn admit(&self, ancestors: Vec<Uuid>) -> Result<Arc<LineageErasures>> {
        let Some(read) = &self.read else {
            return Ok(self.committed.clone().unwrap_or_else(LineageErasures::none));
        };
        read.refresh(ancestors).await
    }

    /// The fence an owner's writes and flush take (SHARD-v2 R52, R53): the committed family mask read afresh at the family's
    /// publication boundary ([`Self::admit`]), with the ledger mark it was read at. A write decided under it, and a flush that
    /// masks its files under it, carry no closed unit, though the owner never folded the erase and no member resolved it.
    /// A closure with no family fences nothing.
    pub async fn fence(&self, ancestors: Vec<Uuid>) -> Result<MaskFence> {
        let Some(read) = &self.read else { return Ok(MaskFence { committed: LineageErasures::none(), mark: None }) };
        let committed = read.refresh(ancestors).await?;
        Ok(MaskFence { committed, mark: Some(read.reader.mark()) })
    }

    /// The newest entry of each ledger of the chain as the database last read it: the mark a router change is planned
    /// against (SHARD-v2 ix-routers). A closure with no family reads none.
    pub fn mark(&self) -> LedgerMark {
        self.read.as_ref().map_or_else(|| LedgerMark::empty(), |read| read.reader.mark())
    }

    /// Whether the database's chain holds a ledger other than its own (a fork member, a restore-chain incarnation), as the
    /// database last read it: such a chain's closures move with ledgers no grant reports, so a decision's fold set is read
    /// again at its append (SHARD-v2 §5.1 K9). A chain not yet read counts as one. A closure with no family has none.
    pub fn forked(&self) -> bool {
        let Some(read) = &self.read else { return false };
        let own = *read.database.as_bytes();
        read.reader.read_mark().is_none_or(|mark| mark.0.iter().any(|(database, _)| *database != own))
    }

    /// Whether a ledger of the chain holds an entry newer than `planned` records, as the database last read it
    /// ([`FamilyClosure::hold`] reads afresh first): a change planned before that entry is planned again, so it never
    /// carries a model or a generation the entry erased (SHARD-v2 ix-routers, the ledger fence of the owner port).
    pub fn overtaken(&self, planned: &LedgerMark) -> bool {
        admit_publication(planned, &self.mark()) == PublicationAdmission::Overtaken
    }
}

/// The committed family mask an owner's writes and flush are fenced against (SHARD-v2 R52, R53), read by
/// [`FamilyClosure::fence`]. The fence replaces the owner's wait for a member's resolution of an erase by unit: a write at
/// the owner decides under the mask, and a flush of the owner's rows masks under it, whichever erase it names.
#[derive(Clone)]
pub struct MaskFence {
    committed: Arc<LineageErasures>,
    mark: Option<LedgerMark>,
}

impl MaskFence {
    /// The mask a write at the owner decides under.
    pub fn for_write(&self) -> Arc<LineageErasures> { Arc::clone(&self.committed) }

    /// The mask a flush of the owner's rows is made under, `held` being what the flush masked under before: the committed
    /// mask, taken whole, joined with `held`, so an exact erase the owner folded before the ledger listed it stays masked.
    /// The same mask when it adds nothing.
    pub fn for_flush(&self, held: &Arc<LineageErasures>) -> Arc<LineageErasures> {
        if Arc::ptr_eq(&self.committed, held) || self.mark.is_none() {
            return Arc::clone(held);
        }
        let mut masks = (*self.committed).clone();
        masks.extend(held);
        Arc::new(masks)
    }

    /// The mark a flush made under the fence holds its files at, `held` being the mark it held before: the earlier of the two,
    /// so every erase newer than either is run for the next root.
    pub fn flush_mark(&self, held: Option<LedgerMark>) -> Option<LedgerMark> {
        match (held, &self.mark) {
            (Some(held), Some(read)) => Some(held.earliest(read)),
            (held, read) => held.or_else(|| read.clone()),
        }
    }
}

impl FamilyRead {
    /// Every ledger of the chain read afresh through its masking mark. The chain is the one home's refresh read, which
    /// names the ancestors and the lost ids the database succeeds; a reader that has read none yet takes it from `ancestors`.
    async fn refresh(&self, ancestors: Vec<Uuid>) -> Result<Arc<LineageErasures>> {
        let chain = match self.reader.read_mark() {
            Some(mark) => mark.0.iter().map(|(database, _)| Uuid::from_bytes(*database)).collect(),
            None => rtdb_maintenance::jobs::lineage_chain(self.store.as_ref(), self.database, ancestors).await?,
        };
        self.reader.refresh(&chain, self.limit, AncestorMarks::Fresh).await
    }
}

/// An owner's state as a read admitted under `committed`, the family mask [`FamilyClosure::admit`] read, sees it (SHARD-v2
/// R52): the committed mask and every erase the owner's own state already folded, both.
///
/// The committed mask is taken whole, its inherited unit closures and the ledgers it read included, so every read surface
/// of the owner (rows, signed sections with their retractions, ranked statistics, change pages) hides each version
/// carrying a closed unit at every cut the owner retains, whichever base, live, own or adopted by reference, holds it.
/// The owner's own masks are added to it, so an exact erase the owner folded before the ledger listed it stays hidden.
/// Admitting an admitted state again under the same mask reads the same.
pub fn admit_owner(head: &HeadState, committed: &Arc<LineageErasures>) -> HeadState {
    let own = head.snapshot().lineage_erasures();
    if Arc::ptr_eq(own, committed) {
        return head.clone();
    }
    let mut masks = (**committed).clone();
    masks.extend(own);
    head.with_lineage_erasures(Arc::new(masks))
}
