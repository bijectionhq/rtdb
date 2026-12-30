#![feature(proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

use vstd::prelude::*;

#[path = "../../../rust/crates/sim/src/trace.rs"]
mod trace;

#[path = "../../../rust/crates/sim/src/link.rs"]
mod link;

#[path = "../../../rust/crates/sim/src/clock/step.rs"]
mod clock_step;

// Nanoseconds retain sub-microsecond distinctions in effects and profiles.
#[verus_verify]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Structural)]
pub struct Duration(pub u128);

extern crate self as rtdb_embedded;
extern crate self as rtdb_client_api;

// Embedded maintenance passes the clock reading through without inspecting it.
verus! {
pub struct Timestamp(pub i64);
pub struct ClockReading {
    pub now: Timestamp,
    pub withheld: Option<Timestamp>,
}
pub enum Lifetime<T> {
    Done(T),
    HeldBack(ClockReading),
}
}

pub mod schema {
    use vstd::prelude::*;

    #[verus_verify]
    #[derive(Clone, Copy)]
    pub enum Awaited { Build, Answer }
}

#[path = "../../../rust/crates/sim/src/faults.rs"]
mod faults;

verus! {
impl Duration {
    pub const ZERO: Self = Duration(0);
    pub fn from_millis(ms: u64) -> (out: Self)
        ensures out.0 == ms * 1_000_000,
    { Duration(ms as u128 * 1_000_000) }

    pub fn as_nanos(&self) -> (out: u128)
        ensures out == self.0,
    { self.0 }
}
}

// The chances that `logkeeper_local::DiskFaults` takes, which `rtdb-embedded` exports.
verus! {
pub struct DiskFaults {
    pub failed_write: u32,
    pub partial_write: u32,
    pub failed_sync: u32,
    pub power_loss: u32,
    pub failed_read: u32,
    pub misdirected: u32,
    pub torn_by_crash: u32,
    pub reordered_by_crash: u32,
}
}

fn main() {}
