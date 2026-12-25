//! Whether the filter of a forked database is opened from this pool. Verus area `fork_filter_head`.
//!
//! The filter is fixed at the birth and its record stays in the log where the child was born. So the record alone does not say
//! that the database still lives there. Its head does, and it is read after the record, whether the caller names an epoch or not.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FilterHead {
    Opens,
    /// The database has ended.
    Ended,
    /// Another pool holds the database.
    Elsewhere,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Opens <==> !ended && here,
    out is Ended <==> ended,
))]
pub(super) fn filter_head(ended: bool, here: bool) -> FilterHead {
    if ended { return FilterHead::Ended; }
    if here { FilterHead::Opens } else { FilterHead::Elsewhere }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_filter_opens_only_where_its_database_lives() {
        assert_eq!(filter_head(false, true), FilterHead::Opens);
        assert_eq!(filter_head(false, false), FilterHead::Elsewhere);
        assert_eq!(filter_head(true, true), FilterHead::Ended);
        assert_eq!(filter_head(true, false), FilterHead::Ended);
    }
}
