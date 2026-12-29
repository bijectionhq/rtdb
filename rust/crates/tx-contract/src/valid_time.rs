#![allow(unexpected_cfgs)]

use rtdb_value::time::Interval;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod written;
pub use span::{expires_at, least_start, lives_until};
pub use written::{ValidTime, ValidTimeBound, Written, written};

#[cfg(verus_keep_ghost)]
verus! {
impl vstd::std_specs::convert::FromSpecImpl<Interval> for ValidTime {
    open spec fn obeys_from_spec() -> bool { true }
    open spec fn from_spec(interval: Interval) -> Self { Self::Literal(interval) }
}
}

impl From<Interval> for ValidTime {
    fn from(interval: Interval) -> Self { Self::Literal(interval) }
}
