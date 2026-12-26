use crate::byte_sum::{addressable, ByteSum};
use vstd::prelude::*;

verus! {

/// When the replacement fits, the old type contributes its entire eightfold charge.
fn declaration_replacement(current: usize, prior: usize, name: usize) {
    let fresh = crate::layout_step::document_charge(current, 0, name);
    let changed = crate::layout_step::document_charge(current, prior, name);
    if let Some(total) = changed {
        assert(fresh is Some);
        assert(total == fresh.unwrap() + 8 * prior);
    }
    assert(fresh is None ==> changed is None);
}

/// The funding of a page copy: a reservation is made exactly when the whole sum can be addressed, and it is that sum.
fn a_reservation_is_the_whole_sum(rows: usize, width: usize, extra: usize) -> (out: Option<usize>)
    requires width > 0,
    ensures out == addressable(rows as nat * width as nat + extra as nat),
{
    let rows_bytes = ByteSum::of(rows).times(width);
    assert(rows_bytes.stands_for(rows as nat * width as nat));
    rows_bytes.plus(extra).get()
}

/// A size is the product where it can be addressed, and otherwise the refusal that the caller names.
fn a_refusal_is_the_callers<E, F: FnOnce() -> E>(bytes: usize, factor: usize, refuse: F) -> (out: Result<usize, E>)
    requires factor > 0, call_requires(refuse, ()),
    ensures match out {
        Ok(size) => size as nat == bytes as nat * factor as nat,
        Err(refusal) => bytes as nat * factor as nat > usize::MAX && call_ensures(refuse, (), refusal),
    },
{
    let product = ByteSum::of(bytes).times(factor);
    assert(product.stands_for(bytes as nat * factor as nat));
    product.bytes_or(refuse)
}

}
