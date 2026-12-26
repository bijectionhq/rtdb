//! Byte charges for the retained diagnostic, its optional original JSON and the temporary codec buffers.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn exact(charge: Option<usize>, bytes: int) -> bool {
    match charge { Some(n) => n == bytes, None => bytes > usize::MAX }
}
}

/// A decoded diagnostic owns both the parsed fields and the wire buffer, even for an empty buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    exact(out, match wire { None => parsed + 128, Some(n) => parsed + n + 256 }),
))]
pub(super) fn retained(parsed: usize, wire: Option<usize>) -> Option<usize> {
    match wire {
        None => parsed.checked_add(128),
        Some(n) => match parsed.checked_add(n) {
            Some(both) => both.checked_add(256),
            None => None,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures exact(out, wire * 64 + 4096)))]
pub(super) fn reading(wire: usize) -> Option<usize> {
    match wire.checked_mul(64) {
        Some(expanded) => expanded.checked_add(4096),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures exact(out, parsed * 8 + 4096)))]
pub(super) fn writing(parsed: usize) -> Option<usize> {
    match parsed.checked_mul(8) {
        Some(escaped) => escaped.checked_add(4096),
        None => None,
    }
}

/// Include the entire key capacity and a map entry before descending into the value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures exact(out, held + capacity + 256)))]
pub(super) fn with_key(held: usize, capacity: usize) -> Option<usize> {
    match held.checked_add(capacity) {
        Some(keyed) => keyed.checked_add(256),
        None => None,
    }
}

#[cfg(test)]
#[test]
fn owner_and_scratch_charges_include_the_last_byte() {
    let m = usize::MAX;
    assert_eq!(retained(m - 128, None), Some(m));
    assert_eq!(retained(m - 128, Some(0)), None);
    assert_eq!(retained(m - 257, Some(1)), Some(m));
    assert_eq!(retained(m - 257, Some(2)), None);
    assert_eq!(retained(m, Some(1)), None);
    assert_eq!(with_key(m - 259, 3), Some(m));
    assert_eq!(with_key(m - 259, 4), None);
    assert_eq!(reading((m - 4096) / 64), Some(m - 63));
    assert_eq!(reading((m - 4096) / 64 + 1), None);
    assert_eq!(writing((m - 4096) / 8), Some(m - 7));
    assert_eq!(writing((m - 4096) / 8 + 1), None);
}
