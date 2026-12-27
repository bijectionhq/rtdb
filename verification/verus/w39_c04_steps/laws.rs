//! Laws of the scalar keys, the pages of a series value, the origin of a root and the start after a loss.

use crate::{capabilities_step, lost_end_w39_step, root_basis_step, scalar_key_step, series_w40_step as pages};
use vstd::prelude::*;

verus! {

/// Two kinds never share a tag, so a key is read as the kind that wrote it.
proof fn a_tag_names_one_kind(one: scalar_key_step::Kind, other: scalar_key_step::Kind)
    requires scalar_key_step::tagged(one) == scalar_key_step::tagged(other),
    ensures one == other,
{
}

/// The words of two signed numbers stand in the order of the numbers.
proof fn words_keep_the_order(one: int, other: int, half: int)
    ensures one < other <==> scalar_key_step::lifted(one, half) < scalar_key_step::lifted(other, half),
{
}

/// The end of an escaped payload sorts before its continuation, so a payload stands before each longer one that it begins.
proof fn an_end_sorts_before_a_zero()
    ensures scalar_key_step::marked(scalar_key_step::Mark::End) < scalar_key_step::marked(scalar_key_step::Mark::Zero),
{
}

/// Negative decimals sort before zero, and zero before the positive ones.
proof fn signs_sort_as_their_numbers()
    ensures
        scalar_key_step::signed(scalar_key_step::Sign::Negative) < scalar_key_step::signed(scalar_key_step::Sign::Zero),
        scalar_key_step::signed(scalar_key_step::Sign::Zero) < scalar_key_step::signed(scalar_key_step::Sign::Positive),
{
}

proof fn a_length_has_one_page_count(length: int, one: int, other: int)
    requires 0 <= length, pages::paged(length, one), pages::paged(length, other),
    ensures one == other,
{
}

proof fn every_page_holds_something(length: int, count: int, index: int)
    requires pages::paged(length, count), 0 <= index < count,
    ensures 0 < pages::part(length - index * pages::PAGE) <= pages::PAGE,
{
}

/// Taking the next page leaves exactly the bytes for the remaining pages.
proof fn pages_leave_no_gap(length: int, count: int)
    requires pages::paged(length, count), count > 0,
    ensures
        0 <= length - pages::part(length),
        pages::paged(length - pages::part(length), count - 1),
{
}

proof fn a_full_page_has_the_declared_width(left: int)
    requires left >= pages::PAGE,
    ensures pages::part(left) == pages::PAGE,
{
}

proof fn a_page_starts_after_its_predecessors(length: int, count: int, index: int)
    requires pages::paged(length, count), 0 <= index < count,
    ensures
        pages::paged(length - index * pages::PAGE, count - index),
        index + 1 < count ==> index * pages::PAGE + pages::part(length - index * pages::PAGE)
            == (index + 1) * pages::PAGE,
{
}

/// A prefix that spans two pages stops at its requested length or exhausts both pages.
fn a_prefix_stops_at_its_bound(first: usize, second: usize, wanted: usize) -> (held: usize)
    ensures held <= wanted, held <= first + second, held == wanted || held == first + second,
{
    let initial = pages::taken(first, wanted, 0);
    initial + pages::taken(second, wanted, initial)
}

fn a_complete_prefix_takes_no_more(page: usize, wanted: usize) -> (taken: usize)
    ensures taken == 0,
{
    pages::taken(page, wanted, wanted)
}

/// No root stands on a checkpoint of its own log and of its parent's at once.
proof fn a_root_has_one_origin<T>(origin: root_basis_step::Origin<T>)
    ensures root_basis_step::own_of(origin) is None || root_basis_step::parent_of(origin) is None,
{
}

/// The birth of a child stands at position zero of its own log, whatever it inherits.
proof fn a_fork_is_born_at_zero<C>(parent: (u64, C), empty: C)
    ensures root_basis_step::cut_of(root_basis_step::own_of(root_basis_step::Origin::Fork(parent)), empty) == (0u64, empty),
{
}

/// The comma that joins the names of a header stands in no name.
proof fn the_separator_is_in_no_name()
    ensures !capabilities_step::lawful(44),
{
}

/// A successor that starts on another database keeps no position of the lost log.
proof fn a_foreign_start_keeps_nothing(own: bool, position: u64)
    requires !lost_end_w39_step::of_lost(Some(own)),
    ensures lost_end_w39_step::kept(own, position) == 0,
{
}

}
