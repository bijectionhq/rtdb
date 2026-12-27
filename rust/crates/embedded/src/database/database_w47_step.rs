//! Checkpoint allocation and physical erase work for an embedded database.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Progress {
    Pending,
    Purged,
    Unproven,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn capped(bytes: usize, maximum: usize) -> usize {
    if bytes <= maximum { bytes } else { maximum }
}

pub(super) open spec fn pending<E>(status: Result<Progress, E>) -> Result<bool, E> {
    match status {
        Ok(progress) => Ok(!(progress is Purged)),
        Err(error) => Err(error),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires maximum > 0,
    ensures
        out == capped(bytes, maximum),
        out <= bytes && out <= maximum,
        (out > 0) <==> (bytes > 0),
))]
pub(super) fn image_limit(bytes: usize, maximum: usize) -> usize {
    if bytes > maximum { maximum } else { bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pending(status)))]
pub(super) fn erase_pending<E>(status: Result<Progress, E>) -> Result<bool, E> {
    match status {
        Ok(Progress::Pending | Progress::Unproven) => Ok(true),
        Ok(Progress::Purged) => Ok(false),
        Err(error) => Err(error),
    }
}
