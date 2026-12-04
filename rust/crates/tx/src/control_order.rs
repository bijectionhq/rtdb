#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures matches == (observed == expected),
))]
pub(super) fn revision_matches(observed: Option<i64>, expected: Option<i64>) -> bool {
    match (observed, expected) {
        (Some(observed), Some(expected)) => observed == expected,
        (None, None) => true,
        _ => false,
    }
}

pub(super) enum SourceOrder {
    PlacedPositionMismatch,
    Nonadvancing,
    Admitted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        SourceOrder::PlacedPositionMismatch => placed && source != transaction,
        SourceOrder::Nonadvancing => (!placed || source == transaction)
            && match predecessor { Some(previous) => transaction <= previous, None => false },
        SourceOrder::Admitted => (!placed || source == transaction)
            && match predecessor { Some(previous) => previous < transaction, None => true },
    },
))]
pub(super) fn source_order(
    placed: bool, source: i64, predecessor: Option<i64>, transaction: i64,
) -> SourceOrder {
    if placed && source != transaction {
        return SourceOrder::PlacedPositionMismatch;
    }
    match predecessor {
        Some(previous) if transaction <= previous => SourceOrder::Nonadvancing,
        _ => SourceOrder::Admitted,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(upper =>
    ensures upper == if 0 < sample + 1 < until { Some((sample + 1) as i64) } else { None },
))]
pub(super) fn staging_clock_upper(sample: i64, until: i64) -> Option<i64> {
    match sample.checked_add(1) {
        Some(upper) if 0 < upper && upper < until => Some(upper),
        _ => None,
    }
}
