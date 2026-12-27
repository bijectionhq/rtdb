use std::collections::BTreeSet;

use crate::submit::{AddResult, DeleteValidTime, Refusal, Write};
use crate::model::TableName;
mod bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod own_write;

use own_write::{Ended, OwnTable};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod judge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decision_step;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOutcome {
    Writes {
        writes: Vec<Write>,
        adds: Vec<AddResult>,
        erasures: Vec<[u8; 16]>,
        /// How many versions its erases leave to later records ([`crate::erase::parts`]). The transaction record says so in an
        /// effect, and the frame does not repeat it.
        rows_owed: usize,
    },
    Refused(Refusal),
}

impl OwnTable {
    fn bound_table_named(name: &str) -> Option<Self> {
        match name {
            crate::bound::PARENTS => Some(Self::Parents),
            crate::bound::BLOCKS => Some(Self::Blocks),
            crate::bound::TIMES => Some(Self::Times),
            crate::bound::ENDS => Some(Self::Ends),
            crate::bound::SEEDS => Some(Self::Seeds),
            _ => None,
        }
    }

    /// The own table that `table` names, if any.
    pub fn named(table: &TableName) -> Option<Self> {
        let found = Self::bound_table_named(table.name.as_str());
        if decision_step::own_table_of_name(table.schema == crate::model::OWN, found.is_some()) { found } else { None }
    }

    pub fn table(self) -> TableName {
        match self {
            Self::Parents => crate::bound::bounds_table().table,
            Self::Blocks => crate::bound::bound_blocks_table().table,
            Self::Times => crate::bound::bound_times_table().table,
            Self::Ends => crate::bound::bound_ends_table().table,
            Self::Seeds => crate::bound::bound_seeds_table().table,
        }
    }
}

impl From<crate::bound::LedgerPut> for Write {
    fn from(put: crate::bound::LedgerPut) -> Self {
        let (table, row) = put.into_parts();
        Self::Put { table: table.table(), row }
    }
}

impl Ended {
    /// The end of the row at `key` over all valid time, which leaves no older version of it to show or to keep. It names no
    /// unit, because no removal by a client asks for it.
    pub fn write(self, table: TableName, key: Vec<u8>) -> Write {
        Write::Delete { table, key, valid: DeleteValidTime::All, units: BTreeSet::new() }
    }
}
