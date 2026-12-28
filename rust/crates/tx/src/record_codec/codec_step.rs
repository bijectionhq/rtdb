//! How a record goes into one log payload, and what a released position is.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a record can be carried by one payload.
pub(super) enum Carriage {
    /// It fits as it is.
    Whole,
    /// It fits only where compression makes it small enough.
    Compressed,
    /// It is longer than any record that a reader decodes.
    Never,
}

/// `stored` is the room of a payload, and `decoded` that of a record before compression.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Whole <==> length <= stored,
    out is Never <==> length > stored && length > decoded,
    out is Compressed <==> stored < length <= decoded,
))]
pub(super) fn carriage(length: usize, stored: usize, decoded: usize) -> Carriage {
    if length <= stored {
        Carriage::Whole
    } else if length > decoded {
        Carriage::Never
    } else {
        Carriage::Compressed
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if beside <= limit { limit - beside } else { 0 }))]
pub(super) fn remaining_bytes(limit: usize, beside: usize) -> usize {
    if beside < limit { limit - beside } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes >= limit / 2))]
pub(super) fn try_compression(bytes: usize, limit: usize) -> bool {
    bytes >= limit / 2
}

/// Whether an installed root that covers `through` lets the record at `at` go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < at <= through))]
pub(super) fn released(at: u64, through: u64) -> bool {
    at != 0 && at <= through
}

/// The keeper charges at least one byte even for an empty payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if len == 0 { 1 } else { len as u64 }))]
pub(super) fn retained_charge(len: usize) -> u64 {
    if len == 0 { 1 } else { len as u64 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_root_releases_what_it_covers_and_nothing_above() {
        assert!(released(1, 1) && released(3, 4));
        assert!(!released(0, 4) && !released(5, 4));
        assert_eq!((retained_charge(0), retained_charge(7)), (1, 7));
    }
}
