use crate::order::bounded_slot;
use vstd::prelude::*;

verus! {
fn a_receipt_keeps_the_mutation_ordinal(ordinal: u32, count: usize) {
    let at = bounded_slot(ordinal, count);
    assert(at is Some ==> at->0 == ordinal && ordinal < count);
}
}
