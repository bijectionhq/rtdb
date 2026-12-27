//! Whether an order may begin a suspension.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/cell-registers` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an order to suspend does to the service that it finds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Begin {
    Begins,
    /// The same order began it already, and nothing changes.
    Repeated,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn begun(serving: bool, same: bool) -> Begin {
    if serving {
        Begin::Begins
    } else if same {
        Begin::Repeated
    } else {
        Begin::Refused
    }
}

}

/// Only a serving database begins a suspension. One that is suspending answers the `same` order again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == begun(serving, same)))]
pub(super) fn begin(serving: bool, same: bool) -> Begin {
    if serving {
        Begin::Begins
    } else if same {
        Begin::Repeated
    } else {
        Begin::Refused
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_suspending_database_answers_only_its_own_order() {
        assert_eq!(begin(true, false), Begin::Begins);
        assert_eq!(begin(false, true), Begin::Repeated);
        assert_eq!(begin(false, false), Begin::Refused);
    }
}
