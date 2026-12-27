//! A missing outer value means no contributors. A missing inner value means narrowing failed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Live {
    Empty,
    Decimal(i128),
    Overflow,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn occupied(count: i64) -> bool { count > 0 }

pub(super) open spec fn live(total: Option<Option<i128>>) -> Live {
    match total {
        None => Live::Empty,
        Some(None) => Live::Overflow,
        Some(Some(value)) => Live::Decimal(value),
    }
}

pub(super) open spec fn snapshot<T>(total: Option<Option<T>>, null: T) -> T {
    match total {
        Some(Some(value)) => value,
        Some(None) | None => null,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count >= 0,
    ensures out == occupied(count),
))]
pub(super) fn needs_total(count: i64) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == live(total)))]
pub(super) fn live_total(total: Option<Option<i128>>) -> Live {
    match total {
        None => Live::Empty,
        Some(narrowed) => match narrowed {
            Some(value) => Live::Decimal(value),
            None => Live::Overflow,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == snapshot(total, null)))]
pub(super) fn snapshot_total<T>(total: Option<Option<T>>, null: T) -> T {
    match total {
        None => null,
        Some(narrowed) => match narrowed {
            Some(value) => value,
            None => null,
        },
    }
}
