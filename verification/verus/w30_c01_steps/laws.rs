//! Composition laws for the decisions of keeper trees, media scrubs, live nominations and costed seeks.

use vstd::prelude::*;

verus! {

/// The lifetime count of repairs does not depend on the order of the ticks, also at its greatest number.
proof fn repairs_count_in_any_order(held: u64, first: u64, second: u64)
    ensures
        scrub::capped(scrub::capped(held + first) + second) == scrub::capped(scrub::capped(held + second) + first),
{
}

/// A certificate that a covered inventory gives is sound for that inventory. A lost segment takes the soundness away.
proof fn a_covered_inventory_certifies_soundly(unchecked: u64, lost: u64, segments: u64, bytes: u64, oldest: u64, issued: u64)
    requires 0 < segments <= bytes, oldest <= issued,
    ensures
        scrub::covered(unchecked, lost) ==> scrub::sound(true, segments, bytes, lost, oldest, issued),
        lost > 0 ==> !scrub::sound(true, segments, bytes, lost, oldest, issued),
{
}

/// A slot that stands keeps standing while the directory only advances and grows.
proof fn a_standing_slot_stays(number: u64, revision: u64, next: u64, current: u64, later_next: u64, later: u64)
    requires tree::standing(number, revision, next, current), next <= later_next, current <= later,
    ensures tree::standing(number, revision, later_next, later),
{
}

/// A leaf is one page and a branch is more, whatever the directory around them holds.
proof fn one_page_is_a_leaf(count: usize, depth: u8, pages: u64, next: u64, deepest: u8)
    requires tree::shaped(count, depth, pages, next, deepest),
    ensures
        depth == 0 ==> pages == 1,
        depth > 0 ==> pages > 1 && next > 1,
{
}

/// A free list with a head agrees with one vacancy more, so a release never leaves it in doubt.
proof fn a_release_keeps_the_list(vacancies: u64)
    requires vacancies < u64::MAX,
    ensures
        tree::listed(true, (vacancies + 1) as u64),
        !tree::listed(false, (vacancies + 1) as u64),
{
}

/// An id that became a candidate does not become one again.
proof fn an_id_is_nominated_once(selected: bool, held: bool)
    requires reader::nominated(selected, held),
    ensures !reader::nominated(selected, true),
{
}

/// The bytes of two charges in a row are the bytes of both.
proof fn charges_add_up(before: u64, between: u64, after: u64)
    requires before <= between <= after,
    ensures read::grown(before, between) + read::grown(between, after) == read::grown(before, after),
{
}

}
