//! What a read of expiry entries asks for, and what the cell of an end says.
//!
//! `verification/verus/w25_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a version says of its end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EndSeen {
    Never,
    At(i64),
    /// The version stands, and nobody can tell its end.
    Unread,
}

/// Whether a range has an upper end. The empty key stands for none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> upper_bytes > 0))]
pub(super) fn is_bounded(upper_bytes: usize) -> bool {
    upper_bytes > 0
}

/// Whether the cell of an end states one. A null says that the version never ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !null))]
pub(super) fn states_end(null: bool) -> bool {
    !null
}

/// The end that a cell states. A cell that holds no instant is told apart from a version without an end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> instant is None,
    out matches Ok(end) ==> end == instant,
))]
pub(super) fn stated_end(instant: Option<i64>) -> Result<Option<i64>, ()> {
    match instant {
        Some(at) => Ok(Some(at)),
        None => Err(()),
    }
}

/// What a version says of its end, where `end` is what the read of its cell gave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unread <==> end is Err,
    end matches Ok(None) ==> out is Never,
    end matches Ok(Some(at)) ==> out == EndSeen::At(at),
))]
pub(super) fn end_seen<E>(end: Result<Option<i64>, E>) -> EndSeen {
    match end {
        Ok(None) => EndSeen::Never,
        Ok(Some(at)) => EndSeen::At(at),
        Err(_) => EndSeen::Unread,
    }
}

/// Whether a key is visible once one more of its versions was seen. One put is enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> visible || put))]
pub(super) fn visible_with(visible: bool, put: bool) -> bool {
    visible || put
}

/// How many keys a page resolves. A page always has a bound, so retired keys cannot make it larger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(wanted)))]
pub(super) fn page_bound(wanted: usize) -> Option<usize> {
    Some(wanted)
}

/// How many entities the range of one row resolves: that row, whatever number of versions it shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(1usize)))]
pub(super) fn row_bound() -> Option<usize> {
    Some(1)
}

/// The key of a typed index, where the entity has a binary one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> binary is None,
    out matches Ok(key) ==> binary == Some(key),
))]
pub(super) fn typed_key<K>(binary: Option<K>) -> Result<K, ()> {
    match binary {
        Some(key) => Ok(key),
        None => Err(()),
    }
}

/// Retired entries need no key decoding, even if the old key is malformed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        live ==> out == Some(key),
        !live ==> out is None,
))]
pub(super) fn live_key<K>(key: K, live: bool) -> Option<K> {
    if live { Some(key) } else { None }
}

/// After inserting into the ordered set, only an excess distinct deadline displaces the latest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> distinct <= capacity,
))]
pub(super) fn evict_latest(distinct: usize, capacity: usize) -> bool {
    distinct > capacity
}

/// Missing row evidence cannot nominate an expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nomination == Some(true),
))]
pub(super) fn nominated(nomination: Option<bool>) -> bool {
    match nomination { Some(eligible) => eligible, None => false }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cell_without_an_instant_is_no_version_without_an_end() {
        assert_eq!(end_seen(stated_end(Some(5))), EndSeen::At(5));
        assert_eq!(end_seen(stated_end(None)), EndSeen::Unread);
        assert_eq!(end_seen::<()>(Ok(None)), EndSeen::Never);
        assert!(!states_end(true));
    }
}
