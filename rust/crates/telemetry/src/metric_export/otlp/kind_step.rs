//! What the kind of a catalog metric says of its OTLP points: their unit, their start and whether they only rise.
//!
//! `verification/verus/w28_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Gauge,
    Counter,
    Timer,
    Summary,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The unit of a kind, where `Some(true)` stands for bytes and `Some(false)` for seconds.
pub(super) open spec fn unit(kind: Kind, stated: Option<bool>) -> Option<bool> {
    match kind {
        Kind::Gauge | Kind::Summary => stated,
        Kind::Counter => None,
        Kind::Timer => Some(false),
    }
}

pub(super) open spec fn spans(kind: Kind) -> bool { !(kind is Gauge) }

pub(super) open spec fn rises(kind: Kind) -> bool { kind is Counter }

}

/// The unit that a metric is sent with. A counter has none and a timer is always in seconds, whatever was stated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unit(kind, stated)))]
pub(super) fn declared(kind: Kind, stated: Option<bool>) -> Option<bool> {
    match kind {
        Kind::Gauge | Kind::Summary => stated,
        Kind::Counter => None,
        Kind::Timer => Some(false),
    }
}

/// Whether a point covers the time since the process started. A gauge is a reading of one instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spans(kind)))]
pub(super) fn accumulates(kind: Kind) -> bool {
    match kind {
        Kind::Gauge => false,
        Kind::Counter | Kind::Timer | Kind::Summary => true,
    }
}

/// Whether the values of a metric never fall while the process runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rises(kind)))]
pub(super) fn monotonic(kind: Kind) -> bool {
    match kind {
        Kind::Counter => true,
        Kind::Gauge | Kind::Timer | Kind::Summary => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_kind_overrules_the_unit_that_a_row_states() {
    assert_eq!(declared(Kind::Gauge, Some(true)), Some(true));
    assert_eq!(declared(Kind::Counter, Some(true)), None);
    assert_eq!(declared(Kind::Timer, None), Some(false));
    assert!(!accumulates(Kind::Gauge) && accumulates(Kind::Counter));
    assert!(monotonic(Kind::Counter) && !monotonic(Kind::Gauge));
}

/// A wire destination or a row payload, classified before either is consumed.
pub(super) enum Series<N, H, S> { Gauge(N), Sum(N), Histogram(H), Summary(S) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (target, row) {
        (Series::Gauge(dst), Series::Gauge(x)) => Some(Series::Gauge((dst, x))),
        (Series::Sum(dst), Series::Sum(x)) => Some(Series::Sum((dst, x))),
        (Series::Histogram(dst), Series::Histogram(x)) => Some(Series::Histogram((dst, x))),
        (Series::Summary(dst), Series::Summary(x)) => Some(Series::Summary((dst, x))),
        _ => None,
    },
))]
pub(super) fn pair_series<N, H, S, V, T, D>(
    target: Series<N, H, S>, row: Series<V, T, D>,
) -> Option<Series<(N, V), (H, T), (S, D)>> {
    match (target, row) {
        (Series::Gauge(points), Series::Gauge(value)) => Some(Series::Gauge((points, value))),
        (Series::Sum(points), Series::Sum(value)) => Some(Series::Sum((points, value))),
        (Series::Histogram(points), Series::Histogram(value)) => Some(Series::Histogram((points, value))),
        (Series::Summary(points), Series::Summary(value)) => Some(Series::Summary((points, value))),
        (Series::Gauge(_), Series::Sum(_) | Series::Histogram(_) | Series::Summary(_))
        | (Series::Sum(_), Series::Gauge(_) | Series::Histogram(_) | Series::Summary(_))
        | (Series::Histogram(_), Series::Gauge(_) | Series::Sum(_) | Series::Summary(_))
        | (Series::Summary(_), Series::Gauge(_) | Series::Sum(_) | Series::Histogram(_)) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn number_series_do_not_mix_even_with_identical_payload_types() {
    type Number = Series<u8, (), ()>;
    assert!(pair_series(Number::Gauge(1), Number::Sum(2)).is_none());
    assert!(matches!(pair_series(Number::Sum(1), Number::Sum(2)), Some(Series::Sum((1, 2)))));
}
