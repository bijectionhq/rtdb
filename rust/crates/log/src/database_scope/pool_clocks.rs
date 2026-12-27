//! Passive clock state of one authenticated log tier, scoped to its cell.
//! Pool moves select the destination's envelope using the handle's current address.
//! The process shares a wall clock, so its elapsed-time estimates use the widest
//! rate across pools without transferring policy floors or keeper observations.

use std::{collections::BTreeMap, sync::Mutex};

use logkeeper_contract::ClockBounds;
use rtdb_domain::placement::PoolId;

use crate::clock_envelope::ClockEnvelope;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_clocks_step;
use pool_clocks_step::wider;

#[derive(Default)]
pub(crate) struct PoolClocks(Mutex<Clocks>);

#[derive(Default)]
struct Clocks {
    by_pool: BTreeMap<PoolId, ClockEnvelope>,
    max_rate_ppm: u32,
}

impl PoolClocks {
    pub(super) fn of(&self, pool: &PoolId, configured: ClockBounds) -> ClockEnvelope {
        self.update(pool, configured, |_| {})
    }

    pub(super) fn update(
        &self, pool: &PoolId, configured: ClockBounds, change: impl FnOnce(&mut ClockEnvelope),
    ) -> ClockEnvelope {
        let mut clocks = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = match clocks.by_pool.get_mut(pool) {
            Some(current) => current,
            None => clocks.by_pool.entry(pool.clone()).or_insert_with(|| ClockEnvelope::new(configured)),
        };
        current.widen(configured);
        change(current);
        let envelope = *current;
        clocks.max_rate_ppm = wider(clocks.max_rate_ppm, envelope.fleet_bounds().max_rate_ppm);
        envelope
    }

    pub(super) fn wall_rate(&self, configured: ClockBounds) -> u32 {
        let held = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).max_rate_ppm;
        wider(held, configured.max_rate_ppm)
    }
}
