//! Composition laws for the decisions used by the six production callers.

use crate::{audit_step, catalog_step, keyed_step, patch_step, plan_page_step};
use vstd::prelude::*;

verus! {

/// A present underscore member survives nesting while the same name at row level is suppressed.
fn row_and_member_agree_outside_the_system_namespace(
    first: Option<u8>, name: &str, value: i64, null: bool,
) {
    let column = audit_step::named_field(audit_step::Scope::Column(first), name, value, null);
    let member = audit_step::named_field(audit_step::Scope::Member, name, value, null);
    assert((column != member) <==> (first == Some(95u8) && !null));
    assert(column is Some ==> member == Some((name, value)));
    assert(null ==> column is None && member is None);
}

/// A mismatch at any digest position withholds the descriptor and reports its exact key.
fn a_changed_digest_rejects_the_descriptor(expected: [u8; 32], observed: [u8; 32], at: usize, key: u64, bytes: Vec<u8>)
    requires at < 32, expected@[at as int] != observed@[at as int],
{
    let answer = patch_step::readback(key, expected, observed, bytes);
    assert(answer == Err::<(u64, Vec<u8>), u64>(key));
}

/// An exclusive lower endpoint and an inclusive upper endpoint admit a key exactly in this order.
fn crossed_bounds_are_empty(after: u64, through: u64) {
    let room = crate::keyed_step::leaves_room(Some(after >= through));
    assert(room <==> after < through);
    let unbounded = crate::keyed_step::leaves_room(None);
    assert(unbounded);
}

/// A missed erase can have exactly the timestamps above the previous cut and at or below the latest.
/// The existence of a record at such an instant remains a separate question for the map.
fn missed_erase_search(previous: Option<i64>, latest: i64, instant: i64) {
    let after = match &previous { Some(first) => Some(first), None => None };
    let edges = keyed_step::search_edges(after, Some(&latest));
    match edges {
        None => {
            assert(previous matches Some(first) && first >= latest);
            assert(!(previous matches Some(first) && first < instant && instant <= latest));
        },
        Some((start, stop)) => {
            assert(stop == keyed_step::Edge::Upto(&latest));
            let ghost within = keyed_step::ends_after(stop, instant < latest, instant == latest);
            assert(within == (instant <= latest));
            match previous {
                Some(first) => {
                    assert(first < latest);
                    assert(start == keyed_step::Edge::Past(&first));
                    let ghost past = keyed_step::starts_before(start, first < instant, first == instant);
                    assert((past && within) == (first < instant && instant <= latest));
                },
                None => {
                    assert(start == keyed_step::Edge::Open);
                    assert(keyed_step::starts_before(start, false, false));
                },
            }
        },
    }
}

/// A page that is not full and may still work always fetches a candidate, so its loop goes on.
proof fn an_open_page_fetches(limit: int, held: int, least: int, most: int, left: int)
    requires 0 <= held <= limit, most >= 1, left >= 1,
    ensures plan_page_step::batch_of(limit, held, least, most, left) >= 1,
{
}

/// The batches of a page never examine more than it may.
proof fn a_batch_stays_within_the_work(limit: int, held: int, least: int, most: int, examined: int, work: int)
    requires 0 <= examined <= work,
    ensures examined + plan_page_step::batch_of(limit, held, least, most, work - examined) <= work,
{
}

/// A larger least never makes a batch smaller.
proof fn a_batch_grows_with_its_least(limit: int, held: int, least: int, more: int, most: int, left: int)
    requires least <= more,
    ensures plan_page_step::batch_of(limit, held, least, most, left) <= plan_page_step::batch_of(limit, held, more, most, left),
{
}

/// The bytes that an erase reserves do not depend on the order of its rows, also where they pass the most.
proof fn a_reservation_ignores_the_order_of_rows(held: int, one: int, other: int)
    requires held >= 0, one >= 0, other >= 0,
    ensures
        patch_step::capped(patch_step::capped(held + 512 + one * 64) + 512 + other * 64)
            == patch_step::capped(patch_step::capped(held + 512 + other * 64) + 512 + one * 64),
{
}

/// Another row never lowers what is reserved.
proof fn a_reservation_never_shrinks(held: int, marks: int)
    requires 0 <= held <= usize::MAX, marks >= 0,
    ensures held <= patch_step::capped(held + 512 + marks * 64),
{
}

/// The metadata of a Parquet replacement has pages of one size, and it names no patch.
proof fn a_parquet_replacement_is_whole(indexed: bool, patches: int)
    ensures patch_step::one_size(true, indexed), !patch_step::patched(true, patches),
{
}

/// A tree without a leaf stands under its one root alone.
proof fn an_empty_tree_has_one_root(most: int)
    requires most >= 0,
    ensures audit_step::stands(0, most, true), !audit_step::stands(0, most, false),
{
}

/// Where a tree stands, one with fewer leaves and at least one stands too.
proof fn a_smaller_tree_stands(size: int, fewer: int, most: int, empty_root: bool)
    requires audit_step::stands(size, most, empty_root), 1 <= fewer <= size,
    ensures audit_step::stands(fewer, most, empty_root),
{
}

/// A root that covers a floor covers each lower one, and so does each later root.
proof fn a_covered_floor_stays_covered(lower: int, floor: int, covered: int, later: int)
    requires catalog_step::covering(floor, covered), lower <= floor, covered <= later,
    ensures catalog_step::covering(lower, later),
{
}

}
