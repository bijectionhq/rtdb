use crate::lex;
use crate::production::{Head, Rank, advance, least, least_survives, no_later, ordered_from, ordered_position, position_order,
    rank, rank_before, rank_no_later, rank_order, root_is_least, succeeded};
use vstd::prelude::*;

verus! {

pub open spec fn sorted(reverse: bool, ranks: Seq<Rank>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < ranks.len() ==> rank_no_later(reverse, #[trigger] ranks[i], #[trigger] ranks[j])
}

// LAW READ-ORDER-1-COMPARATOR-DECIDES. Two ranges never tie, so the heap's shape decides nothing.
pub proof fn distinct_ranges_are_strictly_ordered(reverse: bool, a: Head<'_>, b: Head<'_>)
    requires a.2 != b.2,
    ensures rank_before(reverse, rank(a), rank(b)) != rank_before(reverse, rank(b), rank(a)),
{
    rank_order(reverse, rank(a), rank(b));
    position_order(reverse, rank(a).0, rank(b).0);
    lex::order(a.0@, b.0@);
    lex::order(a.1@, b.1@);
}

// LAW READ-ORDER-2-ARRIVAL. The same heads in any two arrangements emit the same rank next.
pub proof fn arrival_order_changes_no_selection<'a>(reverse: bool, a: Seq<Head<'a>>, b: Seq<Head<'a>>)
    requires
        a.len() > 0, b.len() > 0, a.to_multiset() =~= b.to_multiset(),
        ordered_from(reverse, a, 0), ordered_from(reverse, b, 0),
    ensures rank(a[0]) == rank(b[0]),
{
    root_is_least(reverse, a);
    root_is_least(reverse, b);
    least_survives(reverse, a[0], a, b);
    least_survives(reverse, b[0], b, a);
    assert(no_later(reverse, a[0], b[0]) && no_later(reverse, b[0], a[0]));
    rank_order(reverse, rank(a[0]), rank(b[0]));
}

// LAW READ-ORDER-3-CANONICAL. One admitted input has one ordered output.
pub proof fn one_input_has_one_order(reverse: bool, a: Seq<Rank>, b: Seq<Rank>)
    requires sorted(reverse, a), sorted(reverse, b), a.to_multiset() =~= b.to_multiset(),
    ensures a == b,
    decreases a.len(),
{
    a.to_multiset_ensures();
    b.to_multiset_ensures();
    assert(a.len() == b.len());
    if a.len() == 0 {
        assert(a =~= b);
    } else {
        assert(a.contains(a[0]) && b.contains(b[0]));
        assert(b.to_multiset().count(a[0]) > 0 && a.to_multiset().count(b[0]) > 0);
        assert(b.contains(a[0]) && a.contains(b[0]));
        let in_b = choose|i: int| 0 <= i < b.len() && b[i] == a[0];
        let in_a = choose|i: int| 0 <= i < a.len() && a[i] == b[0];
        assert(rank_no_later(reverse, b[0], b[in_b]) && rank_no_later(reverse, a[0], a[in_a]));
        rank_order(reverse, a[0], b[0]);
        assert(a.remove(0).to_multiset() =~= b.remove(0).to_multiset());
        assert forall|i: int, j: int| 0 <= i <= j < a.remove(0).len()
            implies rank_no_later(reverse, #[trigger] a.remove(0)[i], #[trigger] a.remove(0)[j]) by {
            assert(rank_no_later(reverse, a[i + 1], a[j + 1]));
        }
        assert forall|i: int, j: int| 0 <= i <= j < b.remove(0).len()
            implies rank_no_later(reverse, #[trigger] b.remove(0)[i], #[trigger] b.remove(0)[j]) by {
            assert(rank_no_later(reverse, b[i + 1], b[j + 1]));
        }
        one_input_has_one_order(reverse, a.remove(0), b.remove(0));
        assert(a =~= seq![a[0]] + a.remove(0));
        assert(b =~= seq![b[0]] + b.remove(0));
    }
}

// LAW READ-ORDER-4-EMISSION. Each step emits one admitted head and never one that precedes the last.
pub fn consecutive_emissions_are_ordered<'a>(
    reverse: bool, heads: &mut Vec<Head<'a>>, next: Option<&'a [u8]>, after: Option<&'a [u8]>,
)
    requires old(heads)@.len() > 0, ordered_from(reverse, old(heads)@, 0),
{
    let ghost original = heads@;
    let first = advance(reverse, heads, next);
    if let Some(first) = first {
        assert(first == original[0]);
        assert(heads@.to_multiset() =~= succeeded(original, next));
        if heads.len() > 0 {
            let ghost middle = heads@;
            let second = advance(reverse, heads, after);
            if let Some(second) = second {
                assert(second == middle[0]);
                assert(least(reverse, first, middle));
                assert(no_later(reverse, first, second));
            }
        }
    }
}

// LAW READ-ORDER-5-DIRECTION. Reversing a page reverses its suffixes and keeps its places ascending.
pub fn places_ascend_in_both_directions(reverse: bool, suffix: &[u8], place: &[u8], later: &[u8])
    requires lex::before(place@, later@),
{
    let order = ordered_position(reverse, suffix, place, suffix, later);
    assert(order == std::cmp::Ordering::Less);
}

pub fn suffixes_follow_the_direction(low: &[u8], high: &[u8], place: &[u8], other: &[u8])
    requires lex::before(low@, high@),
{
    proof { lex::order(low@, high@); lex::order(high@, low@); }
    let forward = ordered_position(false, low, place, high, other);
    let reverse = ordered_position(true, low, place, high, other);
    assert(forward == std::cmp::Ordering::Less && reverse == std::cmp::Ordering::Greater);
}

// LAW READ-ORDER-6-TIES. Slices of one row at one suffix tie, whichever section holds them.
// The shell drains a tie into one candidate, so a limit cannot fall inside it.
pub fn one_row_in_two_ranges_ties(reverse: bool, suffix: &[u8], place: &[u8])
{
    proof { lex::order(suffix@, suffix@); lex::order(place@, place@); }
    let order = ordered_position(reverse, suffix, place, suffix, place);
    assert(order == std::cmp::Ordering::Equal);
}

}
