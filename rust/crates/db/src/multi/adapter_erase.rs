//! The adapter's erase action: the one entry point a route calls, over this database's ordinary erase.
//!
//! The erase is an ordinary `Erase` transaction under the request's key, so an identical retry returns the original
//! receipt and a different request under the same key is refused. Its descendants receive it as erasure notices, as
//! they receive any other erase. The permit digest rides in the erase record for audit and is never judged.

use rtdb_index::fold_meta::EraseBy;
use rtdb_tx::transact::{Erasure, Op, Outcome, Transact, Window};
use rtdb_types::{
    Anomaly, AnomalyCategory, ERASE_FAMILY_FORBIDDEN, EntityId, NOT_ERASABLE, OverloadCause, Result, TableRef, Timestamp,
    UNKNOWN_TABLE, rtdb_v1::Basis,
};

use super::MultiDatabase;

/// Which rows an erase names: entity keys, or the keys present in byte ranges at the latest cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseSelector {
    Keys(Vec<Vec<u8>>),
    Predicate(Vec<(Vec<u8>, Option<Vec<u8>>)>),
}

/// Which databases an erase reaches: the issuer and the databases forked from it, or its whole lineage family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseReach {
    IssuerAndDescendants,
    Family,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseRows {
    pub table: TableRef,
    /// The transaction key the erase is recorded under, already scoped to the requesting principal.
    pub key: Vec<u8>,
    pub permit_digest: [u8; 32],
    pub selector: EraseSelector,
    pub reach: EraseReach,
}

/// A recorded erase: its own cut, at its admission time, and its legal deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErasedRows {
    pub basis: Basis,
    pub system_time: Timestamp,
    pub erase_by: Timestamp,
}

impl MultiDatabase {
    /// Erases every version of the selected rows at or before the erase's admission time, here and, through its erase
    /// job, in the databases forked from this one.
    /// Refuses `UNKNOWN_TABLE` for a table not defined at the head, `NOT_ERASABLE` for one not declared erasable,
    /// `ERASE_FAMILY_FORBIDDEN` for a family erase from a database that is not its lineage root, unsupported for a
    /// family erase from the root or a predicate, neither of which is served yet, and `Overloaded{erase}` while more
    /// than [`MultiOptions::erase_backlog`](crate::MultiOptions) of this database's erases wait for their erase job.
    pub async fn erase_rows(&mut self, request: EraseRows) -> Result<ErasedRows> {
        let EraseRows { table, key, permit_digest, selector, reach } = request;
        self.refresh().await?;
        let head = self.head();
        if reach == EraseReach::Family {
            if !head.meta.ancestors().is_empty() {
                return Err(Anomaly::new(AnomalyCategory::Forbidden, ERASE_FAMILY_FORBIDDEN,
                    "Only the lineage root may erase across its family"));
            }
            return Err(unsupported("erase.family", "Family-wide erase is not served yet"));
        }
        let erasable = match head.meta.definition(&table, head.meta.head().basis) {
            Some(definition) if !definition.dropped => definition.erasable,
            None if head.snapshot.tables().contains(&table) => false,
            _ => return Err(Anomaly::new(AnomalyCategory::NotFound, UNKNOWN_TABLE, format!("The table {table} is not defined"))),
        };
        if !erasable {
            return Err(Anomaly::incorrect(NOT_ERASABLE, format!("The table {table} is not declared erasable")));
        }
        self.require_erase_backlog().await?;
        let ids = match selector {
            EraseSelector::Keys(keys) => keys.into_iter().map(EntityId::Binary).collect(),
            EraseSelector::Predicate(_) => {
                return Err(unsupported("erase.predicate", "An erase predicate is not resolved to keys yet"));
            }
        };
        let receipt = self.transact(&Transact {
            key,
            require: vec![],
            window: Window::default(),
            guards: vec![],
            ops: vec![Op::Erase { table, ids, permit_digest: Some(permit_digest) }],
            otherwise: vec![],
            requires: vec![],
            custody_request_digest: None,
            request_memory: None,
        }).await?;
        match receipt.outcome {
            Outcome::Then => {}
            Outcome::Refused { error } => return Err(error),
            _ => return Err(Anomaly::fault("rtdb/erase-outcome", "An erase recorded an outcome other than its effect")),
        }
        let erase_by = match (self.head().meta.erase_by(receipt.basis.position()), receipt.erasure) {
            (EraseBy::Due(deadline), _) | (_, Some(Erasure::Armed { unreadable_by: deadline })) => deadline,
            _ => return Err(Anomaly::fault("rtdb/erase-outcome", "A recorded erase has no legal deadline")),
        };
        Ok(ErasedRows { basis: receipt.basis, system_time: receipt.system_time, erase_by })
    }
}

impl MultiDatabase {
    /// Refuses `Overloaded{erase}` once this database's erase ledger holds more than `erase_backlog` entries its erase
    /// job has not yet covered this database for. A pass covers a ledger's entries in position order, so counting from
    /// the newest stops at the first covered one, after at most `erase_backlog + 2` coverage reads.
    async fn require_erase_backlog(&self) -> Result<()> {
        let store = self.store.as_ref();
        let (domain, database) = (self.options.domain.as_str(), self.options.database);
        let mut waiting = 0;
        for position in crate::domain::erase_ledger::listed(store, domain, database).await?.into_iter().rev() {
            if crate::domain::erase_ledger::covered(store, domain, database, position).await?.contains_key(&database) {
                break;
            }
            waiting += 1;
            if waiting > self.options.erase_backlog {
                return Err(Anomaly::overloaded_with(OverloadCause::Erase,
                    format!("{waiting} erases wait for their erase job, above the backlog of {}", self.options.erase_backlog)));
            }
        }
        Ok(())
    }
}

fn unsupported(feature: &'static str, message: &'static str) -> Anomaly {
    Anomaly::unsupported(format!("rtdb/{}", feature.replace('.', "-")), message).with_context("feature", feature.into())
}
