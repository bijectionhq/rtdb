//! Counted documents, qualified bound parents and binary range endpoints.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Keep the identity attached to the put that supplied its dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match document { Some(cells) => Some((iid, cells)), None => None },
))]
pub(super) fn is_depended_on<I, D>(iid: I, document: Option<D>) -> Option<(I, D)> {
    match document {
        Some(cells) => Some((iid, cells)),
        None => None,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn first_dot(bytes: Seq<u8>, at: int) -> bool {
    &&& 0 <= at < bytes.len()
    &&& bytes[at] == 46u8
    &&& forall |i: int| 0 <= i < at ==> #[trigger] bytes[i] != 46u8
}
}

/// A dot is one ASCII byte, hence both ends of a matched dot are UTF-8 boundaries.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the byte index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(at) ==> first_dot(bytes@, at as int),
    out is None ==> forall |i: int| 0 <= i < bytes@.len() ==> #[trigger] bytes@[i] != 46u8,
))]
fn naming_of(bytes: &[u8]) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes.len(),
            forall |i: int| 0 <= i < at ==> #[trigger] bytes@[i] != 46u8,
        decreases bytes.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] == b'.' { return Some(at); }
        at += 1;
    }
    None
}

/// Split once. Later dots belong to the table and an empty component remains empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((end, start)) ==> first_dot(bytes@, end as int) && start == end + 1,
    out is None ==> forall |i: int| 0 <= i < bytes@.len() ==> #[trigger] bytes@[i] != 46u8,
))]
pub(super) fn qualified(bytes: &[u8]) -> Option<(usize, usize)> {
    let end = naming_of(bytes)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(end < bytes.len()); }
    Some((end, end + 1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (upper_bytes > 0)))]
pub(super) fn is_bounded(upper_bytes: usize) -> bool {
    upper_bytes != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_qualified_parent_keeps_the_entire_table_suffix() {
        for name in ["", "table", ".", ".t", "s.", "a.b.c", "élève.物.品", "a．b"] {
            let parts = qualified(name.as_bytes()).map(|(end, start)| (name.get(..end).unwrap(), name.get(start..).unwrap()));
            assert_eq!(parts, name.split_once('.'));
        }
        assert_eq!(is_depended_on(7, Some(11)), Some((7, 11)));
        assert_eq!(is_depended_on(8, None::<u8>), None);
        assert!(!is_bounded(0));
        assert!(is_bounded(1));
    }
}
