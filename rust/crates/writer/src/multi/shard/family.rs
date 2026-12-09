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
//! The fresh read goes to the object store through the reader, as the unsharded path does, and never through home, so a
//! shard writer in another process reads the family root's ledger without home's process. Nothing here runs at N = 1:
//! no shard writer exists there.

use std::sync::Arc;

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::ledger::erase_ledger::{AncestorMarks, ErasureReader};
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
