//! Whether a database's index tables hold an entry for every row it inherited (spec/history.allium
//! `AFilteredBirthTakesTheIndexRowsOfItsRows`).
//!
//! An erase by unit finds its rows through the `units` entries alone. Over a child that was born without them it would find no
//! inherited row and still report that it is done, so it asks here first.

use prost::Message;
use rtdb_value::{error::{Anomaly, Result}, schema::{Schema, SchemaId}};

use super::{DbHead, snapshots::{invalid, malformed}};
use crate::{proto, schemas::{INDEX_ROWS_ID, INDEX_ROWS_NAME}};

/// What a birth recorded of its index rows. `None` where it recorded nothing: a database that took every row with its entries,
/// or a filtered birth of a build that left the entries out.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IndexRows(Option<bool>);

impl IndexRows {
    pub(crate) fn is_known(self) -> bool { self.0.is_some() }

    /// What a fork that takes over every row and entry of a parent records. It is no filtered birth itself, so it has to say
    /// that its parent lacks entries.
    pub(crate) fn inherited(parent_whole: bool) -> Self { Self((!parent_whole).then_some(false)) }
}

impl Schema for IndexRows {
    const NAME: &'static str = INDEX_ROWS_NAME;
    const ID: SchemaId = INDEX_ROWS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let Some(whole) = self.0 else { return Err(invalid("A checkpoint omits index rows of which no birth recorded anything")); };
        Ok(proto::IndexRows { whole: Some(whole) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::IndexRows::decode(bytes).map_err(malformed)?;
        Ok(Self(Some(message.whole.ok_or_else(|| invalid("An index row section does not say whether they are whole"))?)))
    }
}

impl DbHead {
    /// Whether every inherited row has its index entries.
    pub fn index_rows_whole(&self) -> bool {
        self.index().index_rows.0.unwrap_or(self.filtered_birth_census().is_none())
    }

    /// This filtered birth, which took the index entries of its rows from a parent whose own were `whole`.
    pub fn with_index_rows(mut self, whole: bool) -> Self {
        self.index_mut().index_rows = IndexRows(Some(whole));
        self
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
    use rtdb_history::Entry;
    use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed, timestamp::Timestamp};

    use super::*;
    use crate::{catalog::roots::base_inventory, census::FilteredBirthCensus};

    fn born() -> Result<DbHead> {
        let head = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 5), system_time: Timestamp(500) })?;
        let aggregate = head.census_fold().aggregate().clone();
        Ok(head.with_filtered_birth_census(FilteredBirthCensus { position: 5, time: Timestamp(500), aggregate }))
    }

    #[test]
    fn only_a_filtered_birth_that_says_so_has_its_index_rows() -> Result<()> {
        assert!(DbHead::genesis([1; 16]).require_index_rows().is_ok());
        assert_eq!(born()?.require_index_rows().unwrap_err().code, crate::errors::INDEX_ROWS_MISSING);
        assert_eq!(born()?.with_index_rows(false).require_index_rows().unwrap_err().code, crate::errors::INDEX_ROWS_MISSING);
        assert!(born()?.with_index_rows(true).require_index_rows().is_ok());

        assert_eq!(IndexRows::inherited(true), IndexRows::default());
        let mut fork = DbHead::genesis([2; 16]);
        fork.index_mut().index_rows = IndexRows::inherited(false);
        assert!(!fork.index_rows_whole(), "a fork of a child without entries lacks them too");
        Ok(())
    }

    #[test]
    fn a_checkpoint_keeps_the_answer_and_a_filtered_birth_without_it_lacks_the_entries() -> Result<()> {
        let snapshots = born()?.with_index_rows(true).snapshots()?;
        assert!(DbHead::restore(&snapshots, &base_inventory())?.index_rows_whole());

        let untold = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != IndexRows::NAME).cloned().collect())?;
        assert!(!DbHead::restore(&untold, &base_inventory())?.index_rows_whole());
        assert!(Framed::encode(&IndexRows::default()).is_err());
        Ok(())
    }
}
