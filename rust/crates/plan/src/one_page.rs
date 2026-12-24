//! A row bound over a bounded sort, as one bounded sort.
//!
//! [`one_page`] gives the whole operator and not only the decision: it reads the same input in the same order, it skips as
//! many rows as the one bound that skips any, and it takes as many as the outer one. Lean
//! `RTDB.Query.Semantics.fused_bounds` proves that it keeps the same rows. Verus area `one_page` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The page of a sorted input. Without an order it is a page of the input as it comes.
pub struct Page<P, O, B> { pub input: P, pub order_by: O, pub offset: Option<B>, pub fetch: Option<B> }

/// The rows of `inner` from `offset` on, at most `fetch` of them. None where one page cannot say it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (inner.fetch is None && !(offset is Some && inner.offset is Some)),
        out matches Some(page) ==> {
            &&& page.input == inner.input
            &&& page.order_by == inner.order_by
            &&& page.offset == (if offset is Some { offset } else { inner.offset })
            &&& page.fetch == fetch
        },
))]
pub fn one_page<P, O, B>(offset: Option<B>, fetch: Option<B>, inner: Page<P, O, B>) -> Option<Page<P, O, B>> {
    if !crate::row_need::bounds_fuse(offset.is_some(), inner.offset.is_some(), inner.fetch.is_some()) { return None; }
    let offset = match offset {
        Some(offset) => Some(offset),
        None => inner.offset,
    };
    Some(Page { input: inner.input, order_by: inner.order_by, offset, fetch })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn page(offset: Option<u32>, fetch: Option<u32>) -> Page<&'static str, &'static str, u32> {
        Page { input: "rows", order_by: "key", offset, fetch }
    }

    #[test]
    fn one_page_has_the_input_and_the_order_of_the_inner_one() {
        let Some(fused) = one_page(None, Some(3), page(Some(2), None)) else { panic!() };
        assert_eq!((fused.input, fused.order_by, fused.offset, fused.fetch), ("rows", "key", Some(2), Some(3)));
        assert!(one_page(Some(1), None, page(Some(2), None)).is_none());
        assert!(one_page(None, Some(1), page(None, Some(2))).is_none());
    }
}
