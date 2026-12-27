//! Composition laws for archives and decision waves.

use crate::{decisions_w31_step};
use vstd::prelude::*;

verus! {

/// A member with a witness of its own goes into no wave, whatever else holds of it.
proof fn a_stamped_member_stays_out(same: bool, prepared: bool)
    ensures !decisions_w31_step::joins(same, true, prepared),
{
}

}
