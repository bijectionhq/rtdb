//! Composition laws for writer registers, departing pools and ranked seed pages.

use crate::{ranked_state_w31_step, register_w31_step};
use ranked_state_w31_step::PageEvidence;
use vstd::prelude::*;

verus! {

/// A register that opens a member finds no version there, so no register was current for it.
proof fn opening_displaces_no_current_register(same_stamp: Option<bool>, versioned: bool, leased: bool, same_version: bool)
    requires
        register_w31_step::openable(same_stamp, versioned, leased),
        same_version ==> versioned,
    ensures !register_w31_step::stands(leased, same_version),
{
}

/// A register does not outlive the lease of its member.
proof fn no_register_stands_without_a_lease(same_version: bool)
    ensures !register_w31_step::stands(false, same_version),
{
}

/// Two resumptions in a row never give an epoch back.
proof fn resumed_epochs_never_repeat(first: u64, second: u64, third: u64)
    requires
        register_w31_step::succeeds(true, first, second),
        register_w31_step::succeeds(true, second, third),
    ensures first < second < third,
{
}

/// A register has one next writer.
proof fn the_next_epoch_is_unique(held: u64, one: u64, other: u64)
    requires
        register_w31_step::succeeds(true, held, one),
        register_w31_step::succeeds(true, held, other),
    ensures one == other,
{
}

/// No page of a routed index fits an exact leg of either kind.
proof fn no_routed_page_fits(text: bool)
    ensures
        !(ranked_state_w31_step::vector_evidence_of(Some(false), text) is Fits),
        !(ranked_state_w31_step::text_evidence_of(text, true) is Fits),
{
}

/// One page never fits a vector leg and a text leg.
proof fn a_page_fits_one_kind_of_leg(exact: Option<bool>, text: bool, routed: bool)
    ensures
        !(ranked_state_w31_step::vector_evidence_of(exact, text) is Fits
            && ranked_state_w31_step::text_evidence_of(text, routed) is Fits),
{
}

}
