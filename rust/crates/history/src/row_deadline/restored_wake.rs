//! Which rows a restore wakes the reactions of.
//!
//! A restore returns the reactions to what they had consumed at its cut, and an erase above the cut still masks what they
//! read there. The erase woke them in the undone history, so the restore wakes them again.
//! `verification/verus/restored_wake` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::time::EventOp;

/// Whether the reactions of a row's place may have consumed the payload of one version of it, where `held` is what the files
/// hold of the version without the erase masks. A rewrite after an erase leaves the version without its payload.
///
/// A restore wakes for a row that an erase names if this holds of any version at or below the cut: a row can have several
/// valid times, and an older version too was shown once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held is Put || held is Redacted,
))]
pub fn may_have_consumed(held: EventOp) -> bool {
    match held {
        EventOp::Put | EventOp::Redacted => true,
        EventOp::Delete | EventOp::Erase => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_version_counts_also_once_its_page_is_rewritten() {
        assert!(may_have_consumed(EventOp::Put) && may_have_consumed(EventOp::Redacted));
        assert!(!may_have_consumed(EventOp::Delete) && !may_have_consumed(EventOp::Erase));
    }
}
