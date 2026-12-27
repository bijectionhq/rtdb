#![feature(proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

use vstd::prelude::*;

#[path = "../../../rust/crates/sim/src/trace.rs"]
mod trace;

// Nanoseconds retain sub-microsecond distinctions in effects and profiles.
#[verus_verify]
#[derive(Clone, Copy, Default, PartialEq, Eq, Structural)]
pub struct Duration(pub u128);

extern crate self as logkeeper_keeper;

#[path = "../../../rust/crates/sim/src/faults.rs"]
mod faults;

verus! {
impl Duration {
    pub const ZERO: Self = Duration(0);
    pub fn from_millis(ms: u64) -> (out: Self)
        ensures out.0 == ms * 1_000_000,
    { Duration(ms as u128 * 1_000_000) }

    pub fn as_micros(&self) -> (out: u128)
        ensures out == self.0 / 1000,
    { self.0 / 1000 }
}
}

// Logkeeper SimDiskFaults::calm supplies the three baseline delays.
verus! {
pub struct SimDiskFaults {
    pub enabled: bool,
    pub fail_before_write_ppm: u32,
    pub fail_partial_write_ppm: u32,
    pub fail_before_sync_ppm: u32,
    pub power_loss_ppm: u32,
    pub fail_on_read_ppm: u32,
    pub misdirected_io_ppm: u32,
    pub crash_tear_tail_ppm: u32,
    pub crash_reorder_ppm: u32,
    pub read_max_delay_us: u64,
    pub write_max_delay_us: u64,
    pub sync_max_delay_us: u64,
    pub gray_slow_ppm: u32,
    pub slow_delay_us: u64,
}

impl SimDiskFaults {
    pub fn calm() -> (out: Self)
        ensures out.read_max_delay_us == 50, out.write_max_delay_us == 100, out.sync_max_delay_us == 200,
    {
        Self {
            enabled: false,
            fail_before_write_ppm: 0,
            fail_partial_write_ppm: 0,
            fail_before_sync_ppm: 0,
            power_loss_ppm: 0,
            fail_on_read_ppm: 0,
            misdirected_io_ppm: 0,
            crash_tear_tail_ppm: 0,
            crash_reorder_ppm: 0,
            read_max_delay_us: 50,
            write_max_delay_us: 100,
            sync_max_delay_us: 200,
            gray_slow_ppm: 0,
            slow_delay_us: 0,
        }
    }
}
}

fn main() {}
