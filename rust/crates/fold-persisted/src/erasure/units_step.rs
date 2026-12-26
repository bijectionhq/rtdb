//! Evidence available to the page mask after a catalog read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn evidence<T>(read: Option<Vec<T>>) -> Seq<T> {
    match read { Some(units) => units@, None => Seq::empty() }
}
}

/// A damaged row supplies no evidence of a closed attachment.
/// Errors that prevented a reading are propagated before this decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == evidence(read),
))]
pub(super) fn known_units<T>(read: Option<Vec<T>>) -> Vec<T> {
    match read { Some(units) => units, None => Vec::new() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_reading_supplies_attachments_to_the_page_mask() {
        assert!(known_units::<u8>(None).is_empty());
        assert_eq!(known_units(Some(vec![2, 1, 2])), vec![2, 1, 2]);
    }
}
