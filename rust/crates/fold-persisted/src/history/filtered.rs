//! What a filtered fork's head keeps of its parent's registers.
//!
//! The rows of a filtered child are selected one by one as its files are written. A register that summarizes rows is
//! copied whole by the birth of a fork ([`DbHead::fork_child`]), so it is selected here, before anything of the child is
//! written.

use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_value::error::Result;

use super::{DbHead, GlobalGenerations};

impl DbHead {
    /// This fork child's head with only the retained counts and grouped residues of the places `filter` selects whole,
    /// without the parent's named globals, and with the census declaration in force alone.
    ///
    /// A filter selects rows, and no row stands behind a named global. Its name is a caller's text, and its versions tell when
    /// the parent changed it, so whoever guesses the name would learn of a change outside the filter. A generation is
    /// compared under the incarnation of one database, so none of the parent's could be expected of the child.
    /// A replaced declaration names groups that no read of the child is counted under.
    /// Refuses a filter that splits a place holding one by row id ([`ForkScopeFilter::admits_summary`]).
    pub fn admitting(&self, filter: &ForkScopeFilter) -> Result<Self> {
        let counts = self.index.erasure.counts_admitted(filter)?;
        let grouped = self.index.grouped_expiry_carries.admitted(filter)?;
        let mut next = self.clone();
        let index = next.index_mut();
        index.erasure.kept_counts = counts;
        index.grouped_expiry_carries = grouped;
        index.global_generations = GlobalGenerations::default();
        let register = self.census_register().clone();
        next.census_mut().history = crate::census::CensusHostRegister::from_birth(register);
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_history::errors::FORK_RANGE;
    use rtdb_index::section::SectionKey;
    use rtdb_value::{coord::{Cut, TimedCut, Version}, id::TableRef, place::Selector, timestamp::Timestamp};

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

    fn home() -> Selector { Selector::Places([b"home".to_vec()].into()) }

    fn whole_home() -> ForkScopeFilter { ForkScopeFilter::builder().select(rows(), home()).unwrap().build().unwrap() }

    #[test]
    fn a_filtered_head_counts_only_the_places_it_selects() {
        let child = head().admitting(&whole_home()).unwrap();
        let through = (Timestamp(100), 5);
        assert_eq!(child.kept_erased_places(&key(rows()), through).collect::<Vec<_>>(), [b"home".as_slice()]);
        let count = |table, place: &[u8]| child.kept_erased_total(&key(table), place, through, Timestamp::MAX).unwrap().count;
        assert_eq!((count(rows(), b"home"), count(rows(), b"away"), count(TableRef::new("app", "other"), b"home")), (2, 0, 0));
    }

    #[test]
    fn a_filtered_head_tells_of_no_named_global() {
        let named = rtdb_typed::submit::GlobalRef::Named(b"ward-b".to_vec());
        let change = super::super::SetGlobals([(b"ward-b".to_vec(), [1; 32])].into());
        let parent = head().with_set_globals(&change).unwrap();
        assert_eq!(parent.global_generation_at(&named, Version(5)), Some(Version(5)));
        assert_eq!(parent.admitting(&whole_home()).unwrap().global_generation_at(&named, Version(5)), None);
    }

    #[test]
    fn a_filtered_head_names_no_group_of_a_replaced_declaration() {
        use rtdb_value::census::{CensusGroup, CensusRegister};

        let register = |version, name: &str| CensusRegister::new(version, vec![CensusGroup {
            name: name.into(), table: rows(), selector: Selector::Family(name.as_bytes().to_vec()),
        }]).unwrap();
        let (old, new) = (register(1, "ward-a"), register(2, "ward-b"));
        let parent = head().with_census_register(old.clone())
            .with_edited_census(5, crate::census::CensusFold::empty(new.clone())).unwrap();
        assert_eq!(parent.census_register_at(4), &old);
        let child = parent.admitting(&whole_home()).unwrap();
        assert_eq!((child.census_register_at(0), child.census_register()), (&new, &new));
        assert!(child.census().history.replacing().is_empty());
    }

    #[test]
    fn a_filter_that_splits_a_counted_place_is_refused() {
        let split = ForkScopeFilter::builder().select_ids(rows(), home(), b"a".to_vec(), Some(b"m".to_vec())).unwrap().build().unwrap();
        assert_eq!(head().admitting(&split).unwrap_err().code, FORK_RANGE);
        let mut uncounted = head();
        uncounted.index_mut().erasure.kept_counts.remove(&(key(rows()), b"home".to_vec(), (Timestamp(100), 5)));
        assert!(uncounted.admitting(&split).unwrap().index.erasure.kept_counts.is_empty(), "no count is split");
    }
}
