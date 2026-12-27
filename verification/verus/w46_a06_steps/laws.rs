//! A root can be installed once, policy needs an active stream, and both token entry points share a ceiling.

use crate::capability_w46_step::{fits_signed, fits_wire, installation, observation};
use vstd::prelude::*;

verus! {

proof fn installation_cannot_repeat(version: u64, next: u64)
    requires installation(version) == Some(next),
    ensures next as int == version + 1, installation(next) == None,
{
}

proof fn drift_requires_an_observed_revision(in_stream: bool, agrees: Option<bool>)
    requires observation(in_stream, agrees) is Drift,
    ensures
        in_stream,
        agrees == Some(false),
        observation(false, agrees) is Unavailable,
        observation(in_stream, Some(true)) is Current,
{
}

proof fn wire_admission_preserves_signed_bound(len: usize, limit: usize, reencoded: usize)
    requires fits_wire(len, limit), reencoded <= len,
    ensures fits_signed(reencoded, limit), fits_wire(reencoded, limit) <==> reencoded != 0,
{
}

proof fn signed_and_wire_bounds_agree_on_nonempty_tokens(len: usize, limit: usize)
    requires fits_signed(len, limit), len > 0,
    ensures fits_wire(len, limit), fits_wire(limit, limit),
{
}

}
