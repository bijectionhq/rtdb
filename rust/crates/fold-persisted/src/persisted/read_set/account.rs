//! What a writer needs to know about completed read rounds before
//! reusing them. Every round must cover the requested valid time. The
//! empty set imposes the same constraint as an unbounded history read.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes that a reservation of `held` bytes asks for, where a read needs `wanted`. It at least doubles, so a read that grows
/// by one row at a time asks a number of times that is logarithmic in its size, and it never gives a byte back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= wanted, out >= held,
    wanted <= held ==> out == held,
    wanted > held ==> out == usize::MAX || out >= 2 * held,
))]
pub(super) fn room(held: usize, wanted: usize) -> usize {
    if wanted <= held { return held; }
    let twice = held.saturating_mul(2);
    if twice < wanted { wanted } else { twice }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Account {
    pub(super) valid_from: Timestamp,
    pub(super) bytes: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Account {
    pub(super) const EMPTY: Self = Self { valid_from: Timestamp(i64::MIN), bytes: 0 };

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.valid_from.0 == if has_keys {
                if requested.0 < cut.0 { requested.0 } else { cut.0 }
            } else { i64::MIN },
            out.bytes == bytes,
    ))]
    pub(super) fn fetched(has_keys: bool, requested: Timestamp, cut: Timestamp, bytes: usize) -> Self {
        let start = if has_keys { requested.0.min(cut.0) } else { i64::MIN };
        Self { valid_from: Timestamp(start), bytes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.valid_from.0 <= requested.0),
    ))]
    pub(super) fn covers(self, requested: Timestamp) -> bool {
        self.valid_from.0 <= requested.0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).valid_from == old(self).valid_from,
            final(self).bytes == if old(self).bytes + bytes <= usize::MAX {
                old(self).bytes + bytes
            } else { usize::MAX as int },
    ))]
    pub(super) fn charge(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).valid_from.0 == if old(self).valid_from.0 > other.valid_from.0 {
                old(self).valid_from.0
            } else { other.valid_from.0 },
            final(self).bytes == if old(self).bytes + other.bytes <= usize::MAX {
                old(self).bytes + other.bytes
            } else { usize::MAX as int },
    ))]
    pub(super) fn absorb(&mut self, other: Self) {
        self.valid_from.0 = self.valid_from.0.max(other.valid_from.0);
        self.charge(other.bytes);
    }
}
