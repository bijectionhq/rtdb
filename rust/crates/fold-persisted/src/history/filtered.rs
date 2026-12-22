//! What a filtered fork's head keeps of its parent's registers.
//!
//! The rows of a filtered child are selected one by one as its files are written. A register that summarizes rows is
//! copied whole by the birth of a fork ([`DbHead::fork_child`]), so it is selected here, before anything of the child is
//! written.

use rtdb_history::fork_filter::ForkFilter;
use rtdb_value::error::Result;

use super::DbHead;

impl DbHead {
    /// This fork child's head with only the retained counts and grouped residues of the places `filter` selects whole.
    /// Refuses a filter that splits a place holding one by row id ([`ForkFilter::admits_summary`]).
    pub fn admitting(&self, filter: &ForkFilter) -> Result<Self> {
        let counts = self.index.erasure.counts_admitted(filter)?;
        let grouped = self.index.grouped_expiry_carries.admitted(filter)?;
        let mut next = self.clone();
        let index = next.index_mut();
        index.erasure.kept_counts = counts;
        index.grouped_expiry_carries = grouped;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_history::{errors::FORK_RANGE, fork_filter::{ForkFilterEntry, ForkIdRange}};
    use rtdb_index::section::SectionKey;
    use rtdb_value::{coord::{Cut, TimedCut}, id::TableRef, place::Selector, timestamp::Timestamp};

    use super::*;

    const DATABASE: [u8; 16] = [1; 16];

    fn rows() -> TableRef { TableRef::new("app", "rows") }

    fn key(table: TableRef) -> SectionKey { SectionKey { table, generation: 1, identity: [7; 32] } }

    fn head() -> DbHead {
        let mut head = DbHead::genesis(DATABASE)
            .advance(TimedCut { basis: Cut::new(DATABASE, 5), system_time: Timestamp(100) }).unwrap();
        let counts = &mut head.index_mut().erasure.kept_counts;
        counts.insert((key(rows()), b"home".to_vec(), (Timestamp(100), 5)), 2);
        counts.insert((key(rows()), b"away".to_vec(), (Timestamp(100), 5)), 3);
        counts.insert((key(TableRef::new("app", "other")), b"home".to_vec(), (Timestamp(100), 5)), 4);
        head
    }

    fn filter(ids: Option<ForkIdRange>) -> ForkFilter {
        ForkFilter::new(vec![ForkFilterEntry::new(rows(), Selector::Places([b"home".to_vec()].into()), ids).unwrap()]).unwrap()
    }

    #[test]
    fn a_filtered_head_counts_only_the_places_it_selects() {
        let child = head().admitting(&filter(None)).unwrap();
        let through = (Timestamp(100), 5);
        assert_eq!(child.kept_erased_places(&key(rows()), through).collect::<Vec<_>>(), [b"home".as_slice()]);
        let count = |table, place: &[u8]| child.kept_erased_total(&key(table), place, through, Timestamp::MAX).unwrap().count;
        assert_eq!((count(rows(), b"home"), count(rows(), b"away"), count(TableRef::new("app", "other"), b"home")), (2, 0, 0));
    }

    #[test]
    fn a_filter_that_splits_a_counted_place_is_refused() {
        let split = filter(Some(ForkIdRange::new(b"a".to_vec(), Some(b"m".to_vec())).unwrap()));
        assert_eq!(head().admitting(&split).unwrap_err().code, FORK_RANGE);
        let mut uncounted = head();
        uncounted.index_mut().erasure.kept_counts.remove(&(key(rows()), b"home".to_vec(), (Timestamp(100), 5)));
        assert!(uncounted.admitting(&split).unwrap().index.erasure.kept_counts.is_empty(), "no count is split");
    }
}
