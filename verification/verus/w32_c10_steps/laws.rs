//! Composition laws for replica pages, limits and failed groups of the single writer, and keeper release listings.

use crate::{keeper_releases_w32_step, replica_step};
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




/// A cutoff never lies in the future, and time that goes on never moves it back.
proof fn a_cutoff_follows_the_clock(one: int, other: int, retry: int)
    requires 0 <= one <= other, 0 <= retry,
    ensures
        keeper_releases_w32_step::cutoff(one, retry) <= one,
        keeper_releases_w32_step::cutoff(one, retry) <= keeper_releases_w32_step::cutoff(other, retry),
{
}

/// The third failure in a row at one place gives the place up, and the second does not.
proof fn a_place_is_given_up_at_the_third_failure()
    ensures
        keeper_releases_w32_step::one_more(0u8) == 1,
        keeper_releases_w32_step::one_more(1u8) == 2,
        keeper_releases_w32_step::one_more(2u8) == 3,
{
}

/// Scans that fill the free slots never exceed the bound of a pass.
proof fn admitted_scans_stay_in_bounds(most: int, held: int, begun: int)
    requires 0 <= held <= most, 0 <= begun <= keeper_releases_w32_step::room(most, held),
    ensures held + begun <= most,
{
}

}
