//! Composition laws for writer registers.

use crate::register_w31_step;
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

}
