//! Composition laws for the obligations of derived copies and the visible bytes of lent spans.

use crate::{custody_step as custody, custody_step::Stage, gather_w34_step as gather};
use vstd::prelude::*;

verus! {

/// Of a full and an empty destination, exactly one fits a phase.
proof fn one_population_fits_a_phase(stage: Stage, populated: bool)
    ensures custody::standing(stage, populated) != custody::standing(stage, !populated),
{
}

/// A published copy that was reconciled owes nothing more.
proof fn a_reconciled_copy_owes_nothing()
    ensures custody::pending(Stage::Published, false), !custody::pending(Stage::Published, true),
{
}

/// An empty destination never settles a publication under another birth.
proof fn an_empty_destination_is_no_successor(stands: bool, follows: bool, successor: Option<bool>)
    ensures !custody::judged(false, stands, follows, successor, false),
{
}

/// A phase that prepares nothing accepts no other birth.
proof fn nothing_succeeds_unprepared(stands: bool, follows: bool, populated: bool)
    ensures !custody::judged(false, stands, follows, None, populated),
{
}

/// A generation has one successor, and is not its own.
proof fn a_generation_has_one_successor(generation: int, one: int, other: int)
    requires custody::next(generation, one), custody::next(generation, other),
    ensures one == other, one != generation,
{
}

/// Two views show the same bytes in either order.
proof fn the_order_of_views_shows_the_same_bytes(sum: usize, one: usize, other: usize, first: usize, both: usize)
    requires
        gather::joined(sum as int, Some(one)) == Some(first),
        gather::joined(first as int, Some(other)) == Some(both),
    ensures
        gather::joined(sum as int, Some(other)) matches Some(second)
            && gather::joined(second as int, Some(one)) == Some(both),
{
}

/// One more view hides no byte that was counted.
proof fn a_view_hides_nothing_counted(sum: usize, slice: Option<usize>)
    ensures gather::joined(sum as int, slice) matches Some(total) ==> sum <= total,
{
}

}
