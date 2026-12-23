//! A store that lists objects by name lists them by the positions that their names begin with.

use crate::decimal20::{number, number_order, parse, spelled};
use crate::lex;
use vstd::prelude::*;

verus! {

/// What follows two names of one width does not change which of them comes first.
proof fn the_rest_of_a_name_follows(a: Seq<u8>, b: Seq<u8>, rest: Seq<u8>, other: Seq<u8>)
    requires a.len() == b.len(), lex::before(a, b),
    ensures lex::before(a + rest, b + other),
{
    let i = choose|i: int| #[trigger] lex::shared(a, b, i) && lex::smaller(a, b, i);
    assert forall|n: int| 0 <= n < i implies (a + rest)[n] == (b + other)[n] by { assert(a[n] == b[n]); }
    assert(lex::shared(a + rest, b + other, i) && lex::smaller(a + rest, b + other, i));
}

/// DECIMAL20-1: `here` and `there` are the first parts of two names, and `rest` and `other` follow them. Where both parts
/// are numbers, the object with the smaller number is listed first, and one number has one spelling.
fn a_listing_by_name_is_a_listing_by_position(here: &[u8], there: &[u8], rest: Ghost<Seq<u8>>, other: Ghost<Seq<u8>>) -> (out: Option<(u64, u64)>)
    ensures
        out matches Some(at) ==> {
            &&& at.0 < at.1 ==> lex::before(here@ + rest@, there@ + other@)
            &&& at.0 == at.1 ==> here@ == there@
        },
{
    let (Some(first), Some(second)) = (parse(here), parse(there)) else { return None; };
    proof {
        number_order(here@, there@);
        if first < second { the_rest_of_a_name_follows(here@, there@, rest@, other@); }
    }
    Some((first, second))
}

}
