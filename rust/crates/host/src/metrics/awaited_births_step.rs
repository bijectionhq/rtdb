//! Which gauges tell of the unborn births, and in which unit each states its reading.
//!
//! `verification/verus/w27_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Gauge {
    Births,
    /// In seconds. The reading has milliseconds.
    OldestAge,
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many units of the reading make one of the gauge.
pub(crate) open spec fn parts(gauge: Gauge) -> int {
    match gauge { Gauge::Births => 1, Gauge::OldestAge => 1_000 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@[0] is Births, out@[1] is OldestAge))]
pub(crate) fn shown() -> [Gauge; 2] {
    [Gauge::Births, Gauge::OldestAge]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match gauge {
    Gauge::Births => births,
    Gauge::OldestAge => oldest,
}))]
pub(crate) fn name_of<T>(gauge: Gauge, births: T, oldest: T) -> T {
    match gauge {
        Gauge::Births => births,
        Gauge::OldestAge => oldest,
    }
}

/// What a gauge shows, as an amount and the number to divide it by.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == match gauge { Gauge::Births => births as int, Gauge::OldestAge => oldest_age_millis as int },
    out.1 == parts(gauge),
    out.1 > 0,
))]
pub(crate) fn measure(gauge: Gauge, births: usize, oldest_age_millis: i64) -> (i128, u32) {
    match gauge {
        Gauge::Births => (births as i128, 1),
        Gauge::OldestAge => (oldest_age_millis as i128, 1_000),
    }
}
