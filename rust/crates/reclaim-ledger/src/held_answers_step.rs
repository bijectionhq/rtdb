//! Where the name of a held answer writes its cut, and which floor ends nothing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the first slash (47 in ASCII) of `name` stands at `at`.
pub open spec fn first_slash(name: Seq<u8>, at: int) -> bool {
    0 <= at < name.len() && name[at] == 47 && (forall|i: int| 0 <= i < at ==> #[trigger] name[i] != 47)
}

}

/// How many bytes of a listed name write its cut: those before the first slash. A name without a slash writes none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(end) => first_slash(name@, end as int),
        None => forall|i: int| 0 <= i < name@.len() ==> #[trigger] name@[i] != 47,
    },
))]
pub(super) fn cut_end(name: &[u8]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] name@[i] != 47,
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if name[at] == 47 {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// No cut is below floor zero, so a pass at it has nothing to list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> floor == 0))]
pub(super) fn ends_any(floor: u64) -> bool {
    floor != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cut_ends_at_the_first_slash() {
        for name in ["", "/", "cut", "cut/", "cut/digest", "cut/digest/part", "é/x"] {
            assert_eq!(cut_end(name.as_bytes()), name.find('/'), "{name}");
        }
    }
}
