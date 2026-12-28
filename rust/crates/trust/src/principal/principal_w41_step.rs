//! What a configured policy is charged for.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/principal` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The sum, or the greatest number where it does not fit.
pub(crate) open spec fn charge(bytes: int, held: int, fixed: int) -> int {
    if bytes + held + fixed <= usize::MAX { bytes + held + fixed } else { usize::MAX as int }
}

}

/// The charge of `bytes` and one more entry, which holds `held` bytes beside its `fixed` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == charge(bytes as int, held as int, fixed as int)))]
pub(crate) fn charged(bytes: usize, held: usize, fixed: usize) -> usize {
    let room = usize::MAX - bytes;
    if held > room || fixed > room - held { usize::MAX } else { bytes + held + fixed }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_charge_stops_at_the_greatest_number() {
        assert_eq!(charged(1, 2, 32), 35);
        assert_eq!(charged(usize::MAX - 34, 2, 32), usize::MAX);
        assert_eq!(charged(usize::MAX - 33, 2, 32), usize::MAX);
        assert_eq!(charged(2, usize::MAX, usize::MAX), usize::MAX);
    }
}
