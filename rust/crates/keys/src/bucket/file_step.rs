//! What a file key medium reads from its paths, its modes and the outcomes of its file calls.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a domain key.
pub open spec fn key_bytes() -> int { 32 }

/// `prefix` stands at the start of `name`.
pub open spec fn starts(name: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= name.len() && forall|i: int| 0 <= i < prefix.len() ==> #[trigger] name[i] == prefix[i]
}

}

/// Whether an object name is a relative path of plain components. `strays` counts the components that are not plain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !empty && strays == 0))]
pub(super) fn is_plain_name(empty: bool, strays: usize) -> bool {
    !empty && strays == 0
}

/// Whether the mode of a file gives its group or others any right.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> mode % 8 == 0 && (mode / 8) % 8 == 0))]
pub(super) fn others_may_use(mode: u32) -> bool {
    mode % 8 != 0 || (mode / 8) % 8 != 0
}

/// How many bytes of a key file are read: one more than a key has, so that a longer file shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_bytes() + 1))]
pub(super) fn read_bound() -> u64 {
    33
}

/// Whether so many bytes are one key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> read == key_bytes()))]
pub(super) fn is_whole_key(read: usize) -> bool {
    read == 32
}

/// Whether a file call failed because nothing has the name. `failed` is none where the call succeeded, and else says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> failed == Some(true)))]
pub(super) fn is_missing(failed: Option<bool>) -> bool {
    match failed {
        Some(absent) => absent,
        None => false,
    }
}

/// Whether nothing has the name once a removal answered: the removal did it, or found nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> failed != Some(false)))]
pub(super) fn is_removed(failed: Option<bool>) -> bool {
    match failed {
        Some(absent) => absent,
        None => true,
    }
}

/// Whether an opener takes the key that stands, because another one bound its own first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !bound))]
pub(super) fn adopts_other(bound: bool) -> bool {
    !bound
}

/// Whether the walk up from a new directory ends here: at the root of the medium, or outside of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !is_root && inside))]
pub(super) fn ends_walk(is_root: bool, inside: bool) -> bool {
    is_root || !inside
}

/// Whether plain `fsync` is enough. `asked` is none where nothing was set, and else says that `fsync` was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked == Some(true)))]
pub(super) fn syncs_plainly(asked: Option<bool>) -> bool {
    match asked {
        Some(plain) => plain,
        None => false,
    }
}

/// Whether the name of a file begins as those of the temp files for one object do.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> starts(name@, prefix@)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn is_left_over(name: &[u8], prefix: &[u8]) -> bool {
    if prefix.len() > name.len() {
        return false;
    }
    let mut seen = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            seen <= prefix@.len() <= name@.len(),
            forall|i: int| 0 <= i < seen ==> #[trigger] name@[i] == prefix@[i],
        decreases prefix@.len() - seen,
    ))]
    while seen < prefix.len() {
        if name[seen] != prefix[seen] {
            return false;
        }
        seen += 1;
    }
    true
}
