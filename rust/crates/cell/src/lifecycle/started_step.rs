//! Whether an act of a caller goes on.
//!
//! Until an act has begun it goes on only while its caller waits and may still order it. It has done nothing then, and its
//! refusal says so. Once it has begun it goes on in every case. The Verus area `given_back` proves both.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (begun || asked)))]
pub(crate) fn goes_on(begun: bool, asked: bool) -> bool { begun || asked }
