//! Recovery cadence routing. Holders and the shipper use the same interval checked by the buckets.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Periods<T> {
    pub(crate) shipper: T,
    pub(crate) buckets: T,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Job { Images, Buckets }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn shipping<T>(periods: Periods<T>) -> T { periods.shipper }

pub(crate) open spec fn lifecycle<T>(periods: Periods<T>) -> T { periods.buckets }

pub(crate) open spec fn cadence<T>(periods: Periods<T>) -> (T, T) {
    (lifecycle(periods), shipping(periods))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.shipper == shipper, out.buckets == buckets,
))]
pub(super) fn periods<T>(shipper: T, buckets: T) -> Periods<T> {
    Periods { shipper, buckets }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match job { Job::Images => shipping(*periods), Job::Buckets => lifecycle(*periods) },
))]
pub(super) fn interval<T: Copy>(periods: &Periods<T>, job: Job) -> T {
    match job { Job::Images => periods.shipper, Job::Buckets => periods.buckets }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shipping(*periods),
))]
pub(super) fn holder_period<T: Copy>(periods: &Periods<T>) -> T {
    interval(periods, Job::Images)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lifecycle(*periods),
))]
pub(super) fn lifecycle_period<T: Copy>(periods: &Periods<T>) -> T {
    interval(periods, Job::Buckets)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cadence(*periods),
))]
pub(super) fn bucket_inputs<T: Copy>(periods: &Periods<T>) -> (T, T) {
    (lifecycle_period(periods), holder_period(periods))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checked.1,
))]
pub(super) fn shipper_period<T: Copy>(checked: (T, T)) -> T {
    checked.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == cadence(*periods), out.1 == shipping(*periods), out.0.1 == out.1,
))]
pub(super) fn designated<T: Copy>(periods: &Periods<T>) -> ((T, T), T) {
    let checked = bucket_inputs(periods);
    (checked, shipper_period(checked))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((buckets, images), images),
))]
pub(super) fn source_periods<T: Copy>(images: T, buckets: T) -> ((T, T), T) {
    designated(&periods(images, buckets))
}
