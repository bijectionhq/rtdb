//! Canonical held-loss records bound identifiers, counted versions and omitted places.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(missing > 0 || copies > 0 || outside > 0 || unfound > 0)),
))]
pub fn without_hold(missing: usize, copies: u64, outside: u64, unfound: usize) -> bool {
    missing == 0 && copies == 0 && outside == 0 && unfound == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (counted && versions != 0 && 1 <= bytes && bytes <= maximum && (digested ==> bytes == 32)),
))]
pub fn valid_line(versions: u64, counted: bool, bytes: usize, maximum: usize, digested: bool) -> bool {
    versions > 0 && counted && bytes != 0 && bytes <= maximum && (!digested || bytes == 32)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (shown <= capacity && (shown < capacity ==> omitted == 0)),
))]
pub fn valid_unfound(shown: usize, omitted: u64, capacity: usize) -> bool {
    shown <= capacity && (omitted == 0 || shown == capacity)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(remaining < omitted)),
))]
pub fn room_for_omissions(omitted: u64, remaining: u64) -> bool {
    omitted <= remaining
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn digest_width_and_omissions_are_exact() {
        assert!(valid_line(1, true, 32, 32, true));
        assert!(!valid_line(1, true, 31, 32, true));
        assert!(!valid_line(0, true, 32, 32, true));
        assert!(!without_hold(0, 0, 1, 0));
        assert!(valid_unfound(3, 1, 3));
        assert!(!valid_unfound(2, 1, 3));
        assert!(room_for_omissions(3, 3));
        assert!(!room_for_omissions(4, 3));
    }
}
