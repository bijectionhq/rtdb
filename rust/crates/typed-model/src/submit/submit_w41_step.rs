//! Which put is live whatever is stored.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A row is live at every instant where its valid time ends on neither side.
pub(crate) open spec fn unbounded(from: bool, to: bool) -> bool { !from && !to }
}

/// Whether a put leaves its row live at the commit. One with a bound of its own can start later or be over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unbounded(from, to)))]
pub(crate) fn is_unbounded(from: bool, to: bool) -> bool {
    !from && !to
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_put_with_either_bound_is_not_live_for_certain() {
        assert!(is_unbounded(false, false));
        assert!(!is_unbounded(true, false) && !is_unbounded(false, true));
    }
}
