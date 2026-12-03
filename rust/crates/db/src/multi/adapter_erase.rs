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
    /// Erases every version of the selected rows at or before the erase's admission time, here and, through erasure
    /// notices, in the databases forked from this one.
    /// Refuses `UNKNOWN_TABLE` for a table not defined at the head, `NOT_ERASABLE` for one not declared erasable,
    /// `ERASE_FAMILY_FORBIDDEN` for a family erase from a database that is not its lineage root, unsupported for a
    /// family erase from the root or a predicate, neither of which is served yet, and `Overloaded{erase}` while the
    /// previous erase's key retirement is pending.
    pub async fn erase_rows(&mut self, request: EraseRows) -> Result<ErasedRows> {
        let EraseRows { table, key, permit_digest, selector, reach } = request;
        self.refresh().await?;
        let head = self.head();
        if reach == EraseReach::Family {
            if head.meta.lineage().is_some() || !head.meta.ancestors().is_empty() {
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
        }).await.map_err(erase_backlog)?;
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

/// The engine admits one erase at a time: a new one waits until the previous erase's key generation is retired and
/// destroyed. A backlog there is the erase admission's overload, retried once the retirement completes.
fn erase_backlog(error: Anomaly) -> Anomaly {
    match error.code.as_str() {
        "rtdb/erasure-pending" | "rtdb/key-rotation-pending" => {
            let message = error.message.clone().unwrap_or_else(|| "The previous erase's key retirement is pending".into());
            Anomaly::overloaded_with(OverloadCause::Erase, message)
        }
        _ => error,
    }
}

fn unsupported(feature: &'static str, message: &'static str) -> Anomaly {
    Anomaly::unsupported(format!("rtdb/{}", feature.replace('.', "-")), message).with_context("feature", feature.into())
}
