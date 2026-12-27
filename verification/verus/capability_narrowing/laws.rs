//! What a capability admits, however many links its chain has.

use vstd::prelude::*;

use crate::{key_range::{KeyRange, a_spanned_key_is_held}, lex, rights::Right};

verus! {

proof fn spans_chain(outer: KeyRange, middle: KeyRange, inner: KeyRange)
    requires outer.spans(middle), middle.spans(inner),
    ensures outer.spans(inner),
{
    lex::chained(outer.low(), middle.low(), inner.low());
    if let (Some(last), Some(mid), Some(first)) = (outer.high(), middle.high(), inner.high()) {
        lex::chained(first, mid, last);
    }
}

}
