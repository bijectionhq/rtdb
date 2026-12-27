//! What a fork takes from its parent, as a caller says it.
//!
//! A caller selects rows by table, place and id, and asks the finished filter which rows it admits. How a filter lists what
//! was selected stays in this crate.

use rtdb_value::{error::Result, id::TableRef, place::Selector};

pub use crate::fork_filter::{ForkScopeFilter, MAX_FORK_FILTER_ENTRIES, admit_fork_filter};
use crate::fork_filter::{ForkFilterEntry, ForkIdRange};

/// Collects what a [`ForkScopeFilter`] selects, in any order.
#[derive(Clone, Debug, Default)]
pub struct ForkScopeFilterBuilder {
    entries: Vec<ForkFilterEntry>,
}

impl ForkScopeFilterBuilder {
    /// Selects every row of `table` at the places that `selector` admits.
    pub fn select(self, table: TableRef, selector: Selector) -> Result<Self> { self.with(table, selector, None) }

    /// Selects the rows of `table` at the places that `selector` admits with an id in `[start, end)`. Without an `end` the
    /// range has no upper bound. Refuses a range that holds no id.
    pub fn select_ids(self, table: TableRef, selector: Selector, start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        self.with(table, selector, Some(ForkIdRange::new(start, end)?))
    }

    /// The filter in its canonical order. Refuses an empty selection, and two selections of one table that share a row or touch.
    pub fn build(self) -> Result<ForkScopeFilter> { ForkScopeFilter::new(self.entries) }

    fn with(mut self, table: TableRef, selector: Selector, ids: Option<ForkIdRange>) -> Result<Self> {
        self.entries.push(ForkFilterEntry::new(table, selector, ids)?);
        Ok(self)
    }
}

impl ForkScopeFilter {
    pub fn builder() -> ForkScopeFilterBuilder { ForkScopeFilterBuilder::default() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows() -> TableRef { TableRef::new("app", "rows") }

    fn home() -> Selector { Selector::Places([b"home".to_vec()].into()) }

    #[test]
    fn the_order_of_selection_does_not_change_the_filter() {
        let family = || Selector::Family(b"acct".to_vec());
        let one = ForkScopeFilter::builder()
            .select(rows(), family()).unwrap()
            .select_ids(rows(), home(), b"a".to_vec(), Some(b"b".to_vec())).unwrap()
            .build().unwrap();
        let other = ForkScopeFilter::builder()
            .select_ids(rows(), home(), b"a".to_vec(), Some(b"b".to_vec())).unwrap()
            .select(rows(), family()).unwrap()
            .build().unwrap();
        assert_eq!(one, other);
        assert_eq!(one.split_bytes().unwrap(), other.split_bytes().unwrap());
        assert!(one.admits(&rows(), b"home", b"a") && !one.admits(&rows(), b"home", b"b"));
        assert!(one.names_table(&rows()) && !one.names_table(&TableRef::new("app", "other")));
    }

    #[test]
    fn a_selection_of_no_row_or_of_one_row_twice_is_refused() {
        let refused = |refusal: rtdb_value::error::Anomaly| assert_eq!(refusal.code, crate::errors::FORK_RANGE);
        refused(ForkScopeFilter::builder().build().unwrap_err());
        refused(ForkScopeFilter::builder().select(TableRef::new("app", ""), home()).unwrap_err());
        refused(ForkScopeFilter::builder().select_ids(rows(), home(), b"b".to_vec(), Some(b"b".to_vec())).unwrap_err());
        refused(ForkScopeFilter::builder()
            .select(rows(), home()).unwrap()
            .select_ids(rows(), home(), b"a".to_vec(), None).unwrap()
            .build().unwrap_err());
    }
}
