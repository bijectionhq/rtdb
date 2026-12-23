//! Laws of the half-open key range, over the functions that every index and read layer asks.

use crate::{lex, span::{ends_above, KeySpan}};
use vstd::prelude::*;

verus! {

/// KEY-SPAN-1: a range that is not open holds no key, and an open one holds its start. So a range with equal bounds is empty,
/// unless both are: that one is the whole line.
fn a_closed_range_holds_nothing(lo: &[u8], hi: &[u8], key: &[u8])
{
    let span = KeySpan::new(lo, hi);
    if span.is_open() {
        let start = span.holds(lo);
        assert(start);
    } else {
        proof {
            lex::order(key@, lo@);
            lex::order(lo@, hi@);
            if lex::before(key@, hi@) && lo@ != hi@ && !lex::before(key@, lo@) {
                if key@ == lo@ { } else { lex::transitive(lo@, key@, hi@); }
            }
        }
        let held = span.holds(key);
        assert(!held);
    }
}

/// KEY-SPAN-2: once a range ends at or below a key, it ends below every later one. So a walk from the start of the range that
/// stops at the first key it does not reach has met every key that the range holds.
fn a_walk_stops_past_the_last_key(span: KeySpan<'_>, key: &[u8], later: &[u8])
    requires lex::before(key@, later@), !ends_above(span.high(), key@),
{
    proof { if lex::before(later@, span.high()) { lex::transitive(key@, later@, span.high()); } }
    let held = span.holds(later);
    assert(!held);
}

}
