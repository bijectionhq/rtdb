//! Which parts of the selected terminal evidence name the order.
//! These are the fields deserialized from the Named record itself.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(super) enum Basis {
    Ordered { #[serde(rename = "expected_version")] _version: u64 },
    Unbound,
}
