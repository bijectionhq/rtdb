//! Composition laws for replica pages.

use crate::replica_step;
use vstd::prelude::*;

verus! {

/// The first page of a new replica brings the table with it, and the page behind it does not.
proof fn only_the_first_page_defines_the_table<T>(position: T)
    ensures
        replica_step::standing(None::<Option<T>>) is None,
        replica_step::turned(true, false) is Define,
        replica_step::standing(Some(Some(position))) == Some(position),
        replica_step::turned(true, true) is GoOn,
{
}

/// A replica that stands elsewhere takes no page, with or without its table.
proof fn a_page_from_elsewhere_is_never_installed(defined: bool)
    ensures replica_step::turned(false, defined) is Elsewhere,
{
}

/// A row that lost one of its columns is no position.
proof fn half_a_row_is_no_position<T>(column: T)
    ensures
        replica_step::paired(Some(column), None) is None,
        replica_step::paired(None, Some(column)) is None,
{
}

}
