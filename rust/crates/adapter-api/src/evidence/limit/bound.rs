//! Admitted delivery or ordinary limit bound.

#![allow(unexpected_cfgs)]

use rtdb_wire::admission_rule::Delivery;

#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
#[derive(Debug, PartialEq)]
pub enum Bound<K> {
    Ordinary { kind: K, limit: Option<u64> },
    Delivery { item: Delivery, bytes: u64 },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl<K> Bound<K> {
    /// A delivery ceiling belongs to a particular feed item and cannot bound a read page.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        match self {
            Bound::Ordinary { kind, limit } => out == Some((kind, limit)),
            Bound::Delivery { .. } => out is None,
        },
    ))]
    pub fn ordinary_step(self) -> Option<(K, Option<u64>)> {
        match self {
            Bound::Ordinary { kind, limit } => Some((kind, limit)),
            Bound::Delivery { .. } => None,
        }
    }
}
