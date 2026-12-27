//! The writer receives the exact attempt duration, count and aggregate lease budget from the registers.

#![allow(unexpected_cfgs)]

use std::num::{NonZeroU32, NonZeroU64};

use super::{ChargingLimits, StockLimit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.attempt_lease_micros == attempt_lease_micros,
    out.stock.count == count,
    out.stock.lease_micros == lease_micros,
))]
pub(super) fn charging(attempt_lease_micros: NonZeroU64, count: NonZeroU32, lease_micros: NonZeroU64) -> ChargingLimits {
    ChargingLimits { attempt_lease_micros, stock: StockLimit { count, lease_micros } }
}
