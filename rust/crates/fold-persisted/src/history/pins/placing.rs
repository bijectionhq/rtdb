//! What a record that places or renews a pin does to the register, and how long a refused request stays fenced.
//!
//! A pin keeps history from collection, so two mistakes count. A placement that its request's refusal freed must not come back:
//! nobody would release it. And a live pin that a record renews must not fall away in silence.

#![allow(unexpected_cfgs)]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placing_step;

pub(super) use decision::{Placing, fenced_until, judge, latest_freed};
