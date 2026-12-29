//! A store that lists objects by name lists them by the positions that their names begin with.

use crate::decimal20::{encode, number, number_order, one_text, parse, spelled, text_of_a_number};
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
        (out is Some) == (
            here@.len() == 20 && spelled(here@) && number(here@) <= u64::MAX
            && there@.len() == 20 && spelled(there@) && number(there@) <= u64::MAX
        ),
        out matches Some(at) ==> {
            &&& at.0 == number(here@) && at.1 == number(there@)
            &&& at.0 < at.1 ==> lex::before(here@ + rest@, there@ + other@)
            &&& at.1 < at.0 ==> lex::before(there@ + other@, here@ + rest@)
            &&& at.0 == at.1 ==> here@ == there@
        },
{
    let (Some(first), Some(second)) = (parse(here), parse(there)) else { return None; };
    proof {
        number_order(here@, there@);
        if first < second { the_rest_of_a_name_follows(here@, there@, rest@, other@); }
        if second < first {
            number_order(there@, here@);
            the_rest_of_a_name_follows(there@, here@, other@, rest@);
        }
    }
    Some((first, second))
}

fn written_position_reads_back(value: u64) -> (out: Option<u64>)
    ensures out == Some(value),
{
    let text = encode(value);
    proof { text_of_a_number(value); }
    parse(text.as_slice())
}

fn accepted_name_is_canonical(text: &[u8]) -> (out: Option<[u8; 20]>)
    ensures
        (out is Some) == (text@.len() == 20 && spelled(text@) && number(text@) <= u64::MAX),
        out matches Some(bytes) ==> bytes@ == text@,
{
    let Some(value) = parse(text) else { return None; };
    proof { one_text(text@, value); }
    Some(encode(value))
}

}
