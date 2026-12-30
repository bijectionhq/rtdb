//! Which requests a confirmed parked view may serve and how it binds them.
//! Verus area `serving_cut`.

#![allow(unexpected_cfgs)]

use rtdb_history::attachment::read_bound::{ReadConsistency, ReplicaRead};
use rtdb_storage_encoding::coord::Cut;

#[cfg(verus_keep_ghost)]
use rtdb_history::attachment::read_bound::ReplicaCut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A parked snapshot cannot serve a writer request or supply or consume a certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!writer && !at_epoch && !want_signed_cut && !has_index)
))]
pub(super) fn parked_read_eligible(writer: bool, at_epoch: bool, want_signed_cut: bool, has_index: bool) -> bool {
    !(writer || at_epoch || want_signed_cut || has_index)
}

/// The parked head must cover every position required by the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match bound {
        ReadConsistency::Linearizable => 0,
        ReadConsistency::Bounded(read) => match read.bound() {
            ReplicaCut::AtLeast(n) => n,
            ReplicaCut::Exact(n) => n,
            ReplicaCut::Certified(cut) => cut.version.0,
        },
    },
))]
pub(super) fn minimum(bound: ReadConsistency) -> u64 {
    match bound {
        ReadConsistency::Linearizable => 0,
        ReadConsistency::Bounded(read) => read.applied_through(),
    }
}

/// Only a head read takes the confirmed basis in place of a caller-supplied bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bound is Linearizable ==> out.bound() == ReplicaCut::Certified(basis),
    bound matches ReadConsistency::Bounded(read) ==> out == read,
))]
pub(super) fn bind(bound: ReadConsistency, basis: Cut) -> ReplicaRead {
    match bound {
        ReadConsistency::Linearizable => ReplicaRead::from_read_index(basis),
        ReadConsistency::Bounded(read) => read,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_history::attachment::read_bound::ReplicaCut;

    #[test]
    fn a_parked_view_cannot_replace_writer_or_certificate_requirements() {
        assert!(parked_read_eligible(false, false, false, false));
        assert!(!parked_read_eligible(true, false, false, false));
        assert!(!parked_read_eligible(false, true, false, false));
        assert!(!parked_read_eligible(false, false, true, false));
        assert!(!parked_read_eligible(false, false, false, true));
    }

    #[test]
    fn a_parked_head_and_an_exact_zero_have_the_same_floor_but_different_answers() {
        let basis = Cut::new([7; 16], 11);
        for (bound, floor, cut) in [
            (ReadConsistency::Linearizable, 0, ReplicaCut::Certified(basis)),
            (ReadConsistency::of(None, Some(0), None), 0, ReplicaCut::Exact(0)),
            (ReadConsistency::of(None, Some(5), None), 5, ReplicaCut::Exact(5)),
            (ReadConsistency::of(None, None, Some(7)), 7, ReplicaCut::AtLeast(7)),
        ] {
            assert_eq!(minimum(bound), floor);
            assert_eq!(bind(bound, basis).cut(), cut);
        }
    }
}
