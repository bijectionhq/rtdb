//! Check that erase by unit can reach every row inherited from a parent.

use rtdb_storage_encoding::schema::{Schema, SchemaId};
use rtdb_value::error::{Anomaly, Result};

use super::{DbHead, snapshot_refusal::{invalid, unread}};
use crate::schemas::{INDEX_ROWS_ID, INDEX_ROWS_NAME};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record;
pub use record::IndexRows;

#[path = "index_rows_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_rows_w46_step;

impl Schema for IndexRows {
    const NAME: &'static str = INDEX_ROWS_NAME;
    const ID: SchemaId = INDEX_ROWS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        self.payload().ok_or_else(|| invalid("A checkpoint omits index rows of which no birth recorded anything"))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::read_payload(bytes).map_err(unread)
    }
}

impl DbHead {
    /// Whether every inherited row has its index entries.
    pub fn index_rows_whole(&self) -> bool {
        index_rows_w46_step::whole(self.index().index_rows.0)
    }

    /// Refuses an erase by unit where an inherited row can lack its `units` entry. The erase would miss that row and still
    /// report success. A new fork of the parent has the entries.
    pub fn require_index_rows(&self) -> Result<()> {
        if self.index_rows_whole() { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::INDEX_ROWS_MISSING,
            "This database was born without the index entries of its inherited rows, so an erase by unit cannot find them"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::roots::base_inventory;

    #[test]
    fn a_fork_with_complete_coverage_omits_the_index_section() {
        assert_eq!(IndexRows::default().payload(), None);
        assert_eq!(IndexRows::inherited(true).payload(), None);
        assert!(IndexRows(Some(true)).payload().is_some());
    }

    #[test]
    fn a_fork_inherits_its_parents_index_coverage() -> Result<()> {
        assert!(DbHead::genesis([1; 16]).require_index_rows().is_ok());
        assert_eq!(IndexRows::inherited(true), IndexRows::default());
        let mut fork = DbHead::genesis([2; 16]);
        fork.index_mut().index_rows = IndexRows::inherited(false);
        assert!(!fork.index_rows_whole(), "a fork of a child without entries lacks them too");
        let reopened = DbHead::restore(&fork.snapshots()?, &base_inventory())?;
        assert_eq!(reopened.require_index_rows().unwrap_err().code, crate::errors::INDEX_ROWS_MISSING);
        Ok(())
    }

}
