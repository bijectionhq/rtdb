//! The effects that a guarded write applies, and what each of them does.
//!
//! `verification/verus/guarded_write` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::id::{EntityId, TableRef};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::model::{Declaration, PlacedEntity, Row, effect_use::{Does, EffectUse}};
use rtdb_tx_contract::valid_time::ValidTime;

/// A typed row effect of a guarded write, keyed by `(table, _id)` (Pass E §2, §3.6).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowEffect {
    Put { table: TableRef, rows: Vec<Row>, if_absent: bool },
    Delete { table: TableRef, ids: Vec<EntityId>, valid: Option<ValidTime> },
    DeletePlaced { table: TableRef, rows: Vec<PlacedEntity>, valid: Option<ValidTime> },

    Erase { table: TableRef, ids: Vec<EntityId> },
    ErasePlaced { table: TableRef, rows: Vec<PlacedEntity> },
}

/// A typed catalog effect of a guarded write (Pass E §2, §3.6).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CatalogEffect {
    Declare { table: TableRef, change: Declaration },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowEffect {
    /// The table whose rows the effect writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.written()))]
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } | Self::DeletePlaced { table, .. }
            | Self::Erase { table, .. } | Self::ErasePlaced { table, .. } => table,
        }
    }

    /// What the effect does, as far as the rights of its write depend on it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Erases) == self.erases()))]
    pub fn does(&self) -> Does {
        match self {
            Self::Erase { .. } | Self::ErasePlaced { .. } => Does::Erases,
            Self::Put { .. } | Self::Delete { .. } | Self::DeletePlaced { .. } => Does::Writes,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.erases()))]
    pub fn is_erase(&self) -> bool { matches!(self.does(), Does::Erases) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CatalogEffect {
    /// The table the effect declares.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self { Self::Declare { table, .. } => *out == table }))]
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Declare { table, .. } => table,
        }
    }
}

/// The effects one branch of a guarded write applies: its catalog effects, then its row effects (Pass E §2, §3.2).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Effects {
    pub catalog: Vec<CatalogEffect>,
    pub rows: Vec<RowEffect>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl RowEffect {
    /// The effect removes rows from the history.
    pub open spec fn erases(self) -> bool { self is Erase || self is ErasePlaced }

    /// The table that the effect names.
    pub open spec fn written(self) -> TableRef {
        match self {
            Self::Put { table, .. } => table,
            Self::Delete { table, .. } => table,
            Self::DeletePlaced { table, .. } => table,
            Self::Erase { table, .. } => table,
            Self::ErasePlaced { table, .. } => table,
        }
    }
}

impl Effects {
    pub open spec fn applies_nothing(self) -> bool { self.catalog@.len() == 0 && self.rows@.len() == 0 }
}

}

#[allow(clippy::derivable_impls, reason = "The mounted proof needs the empty branch contract.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Effects {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.applies_nothing()))]
    fn default() -> Self { Self { catalog: Vec::new(), rows: Vec::new() } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Effects {
    /// A branch of row effects alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows == rows, out.catalog@.len() == 0))]
    pub fn rows(rows: Vec<RowEffect>) -> Self { Self { catalog: Vec::new(), rows } }

    /// A branch of catalog effects alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.catalog == catalog, out.rows@.len() == 0))]
    pub fn catalog(catalog: Vec<CatalogEffect>) -> Self { Self { catalog, rows: Vec::new() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.applies_nothing()))]
    pub fn is_empty(&self) -> bool { self.catalog.is_empty() && self.rows.is_empty() }

    /// What the effects of the branch do. Each catalog effect writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.erases == (exists|i: int| 0 <= i < self.rows@.len() && (#[trigger] self.rows@[i]).erases()),
        out.writes == (self.catalog@.len() > 0
            || exists|i: int| 0 <= i < self.rows@.len() && !(#[trigger] self.rows@[i]).erases()),
    ))]
    pub fn used(&self) -> EffectUse {
        let mut used = EffectUse { erases: false, writes: !self.catalog.is_empty() };
        let mut read = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= self.rows@.len(),
                used.erases == (exists|i: int| 0 <= i < read && (#[trigger] self.rows@[i]).erases()),
                used.writes == (self.catalog@.len() > 0
                    || exists|i: int| 0 <= i < read && !(#[trigger] self.rows@[i]).erases()),
            decreases self.rows@.len() - read,
        ))]
        while read < self.rows.len() {
            used = used.with(self.rows[read].does());
            read += 1;
        }
        used
    }
}
