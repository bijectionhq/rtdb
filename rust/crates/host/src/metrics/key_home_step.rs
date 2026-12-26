//! Process counters and the silence gauge for the secondary key bucket.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Counter { Repairs, Failures }

#[derive(Clone, Copy)]
pub(crate) enum Series { Total(Counter), Silence }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn named<T>(series: Series, repairs: T, failures: T, silence: T) -> T {
    match series {
        Series::Total(Counter::Repairs) => repairs,
        Series::Total(Counter::Failures) => failures,
        Series::Silence => silence,
    }
}

pub(crate) open spec fn bucket_pair<T>(failures: T, silence: T) -> Seq<T> {
    seq![failures, silence]
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Repairs,
))]
pub(crate) fn repair_counter() -> Counter {
    Counter::Repairs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Failures,
))]
pub(crate) fn failure_counter() -> Counter {
    Counter::Failures
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named(series, repairs, failures, silence),
))]
pub(crate) fn series_name<T>(series: Series, repairs: T, failures: T, silence: T) -> T {
    match series {
        Series::Total(counter) => match counter {
            Counter::Repairs => repairs,
            Counter::Failures => failures,
        },
        Series::Silence => silence,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named(Series::Total(counter), repairs, failures, silence),
))]
pub(crate) fn counter_name<T>(counter: Counter, repairs: T, failures: T, silence: T) -> T {
    series_name(Series::Total(counter), repairs, failures, silence)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == total,
))]
pub(crate) fn sample(total: u64) -> [u64; 1] {
    [total]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1024,
))]
pub(crate) fn silence_charge() -> usize {
    1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= seq![row],
))]
pub(crate) fn single_row<T>(row: T) -> Vec<T> {
    let mut rows = Vec::with_capacity(1);
    rows.push(row);
    rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= bucket_pair(failures, silence),
))]
pub(crate) fn registrations<T>(failures: T, silence: T) -> [T; 2] {
    [failures, silence]
}
