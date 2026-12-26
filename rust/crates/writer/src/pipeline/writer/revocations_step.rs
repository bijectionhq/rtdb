//! Writer revocation binding, observation delivery and warning cadence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Missing {
    Reader,
    Seat,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn enabled(configured: bool, parking: bool) -> bool { configured && !parking }

pub(super) open spec fn changed(old_epoch: Option<u64>, next: Option<u64>) -> bool { old_epoch != next }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (enabled(configured, parking)),
))]
pub(super) fn reads_enabled(configured: bool, parking: bool) -> bool {
    configured && !parking
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if enabled(configured, parking) { authority } else { None },
))]
pub(super) fn binding<T>(authority: Option<T>, configured: bool, parking: bool) -> Option<T> {
    if reads_enabled(configured, parking) { authority } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> changed(old_epoch, next),
))]
pub(super) fn rebind(old_epoch: Option<u64>, next: Option<u64>) -> bool {
    match (old_epoch, next) {
        (None, None) => false,
        (Some(a), Some(b)) => a != b,
        (None, Some(_)) | (Some(_), None) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match told { Some(last) => last, None => since },
))]
pub(super) fn warning_base<T>(since: T, told: Option<T>) -> T {
    match told {
        Some(last) => last,
        None => since,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (elapsed >= interval),
))]
pub(super) fn warning_due(elapsed: u128, interval: u128) -> bool {
    elapsed >= interval
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> delta != Ok::<Option<T>, E>(None),
))]
pub(super) fn deliver<T, E>(delta: Result<Option<T>, E>) -> bool {
    match delta {
        Ok(None) => false,
        Ok(Some(_)) | Err(_) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (reader, cell) {
        (None, _) => out == Err::<(R, C), Missing>(Missing::Reader),
        (Some(_), None) => out == Err::<(R, C), Missing>(Missing::Seat),
        (Some(r), Some(c)) => out == Ok::<(R, C), Missing>((r, c)),
    },
))]
pub(super) fn read_source<R, C>(reader: Option<R>, cell: Option<C>) -> Result<(R, C), Missing> {
    match (reader, cell) {
        (None, _) => Err(Missing::Reader),
        (Some(_), None) => Err(Missing::Seat),
        (Some(r), Some(c)) => Ok((r, c)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { Some(observation) } else { None },
))]
pub(super) fn for_cell<T>(same: bool, observation: T) -> Option<T> {
    if same { Some(observation) } else { None }
}

/// Refreshing write authority can invalidate a completed read as well as a pending one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if original == current { Some(observation) } else { None },
))]
pub(super) fn for_epoch<T>(original: u64, current: u64, observation: T) -> Option<T> {
    if rebind(Some(original), Some(current)) { None } else { Some(observation) }
}
