//! Evidence carried by one refused keyed firing. The digest is opaque to the field pairing.
//! A present revision, even at zero, must have both its digest and its version.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match revision {
        Some((digest, version)) => (Some(digest), Some(version)),
        None => (None, None),
    },
))]
pub(super) fn write_policy<D>(revision: Option<(D, u64)>) -> (Option<D>, Option<u64>) {
    match revision {
        None => (None, None),
        Some((bytes, at)) => (Some(bytes), Some(at)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (digest, version) {
        (None, None) => Ok(None),
        (Some(d), Some(v)) => Ok(Some((d, v))),
        (Some(_), None) | (None, Some(_)) => Err(()),
    },
))]
pub(super) fn read_policy<D>(digest: Option<D>, version: Option<u64>) -> Result<Option<(D, u64)>, ()> {
    match (digest, version) {
        (Some(bytes), Some(at)) => Ok(Some((bytes, at))),
        (None, None) => Ok(None),
        (None, Some(_)) | (Some(_), None) => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (Some(start), Some(layout), Some(revised)),
))]
pub(super) fn write_lane(start: u32, layout: u64, revised: u64) -> (Option<u32>, Option<u64>, Option<u64>) {
    (Some(start), Some(layout), Some(revised))
}

/// Keep the first field refusal. A lane's revision and its layout generation need not be equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (start, layout, revised) {
        (Err(e), _, _) => Err(e),
        (Ok(_), Err(e), _) => Err(e),
        (Ok(_), Ok(_), Err(e)) => Err(e),
        (Ok(s), Ok(g), Ok(r)) => Ok((s, g, r)),
    },
))]
pub(super) fn read_lane<E>(
    start: Result<u32, E>, layout: Result<u64, E>, revised: Result<u64, E>,
) -> Result<(u32, u64, u64), E> {
    let start = match start { Ok(value) => value, Err(error) => return Err(error) };
    let layout = match layout { Ok(value) => value, Err(error) => return Err(error) };
    match revised { Ok(at) => Ok((start, layout, at)), Err(error) => Err(error) }
}

/// One cursor can name only one retired source, even if a repeated hash would agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (previous is None)))]
pub(super) fn first_source(previous: Option<u32>) -> bool {
    previous.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (id != 0)))]
pub(super) fn named(id: u128) -> bool { id > 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (firing != 0 && sources > 0 && all_receipted),
))]
pub(super) fn valid_lane(firing: u128, sources: usize, all_receipted: bool) -> bool {
    named(firing) && sources != 0 && all_receipted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (lanes > 0 && all_valid && ascending),
))]
pub(super) fn valid_section(lanes: usize, all_valid: bool, ascending: bool) -> bool {
    lanes != 0 && all_valid && ascending
}
