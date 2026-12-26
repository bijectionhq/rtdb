//! A record and the fence that it was decided under. Whatever becomes of the record, its fence stays.
//!
//! `verification/verus/w27_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A record that was decided while `settles_before` was the earliest fence armed on its key.
#[must_use]
pub(super) struct Fenced<R, T> {
    pub(super) record: R,
    pub(super) settles_before: Option<T>,
}

/// The fence of a record that is being rewritten. Only [`rewritten`] and [`sealed`] put it back.
#[must_use]
pub(super) struct Fence<T> {
    pub(super) settles_before: Option<T>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.record == record, out.settles_before == armed))]
pub(super) fn decided<R, T>(record: R, armed: Option<T>) -> Fenced<R, T> {
    Fenced { record, settles_before: armed }
}

/// The record by itself, to be rewritten, and its fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == fenced.record,
    out.1.settles_before == fenced.settles_before,
))]
pub(super) fn parted<R, T>(fenced: Fenced<R, T>) -> (R, Fence<T>) {
    (fenced.record, Fence { settles_before: fenced.settles_before })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.record == record,
    out.settles_before == fence.settles_before,
))]
pub(super) fn rewritten<R, T>(record: R, fence: Fence<T>) -> Fenced<R, T> {
    Fenced { record, settles_before: fence.settles_before }
}

/// The sealed frame with the record that it carries, which is still under its fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == frame,
    out.1.record == record,
    out.1.settles_before == fence.settles_before,
))]
pub(super) fn sealed<F, R, T>(frame: F, record: R, fence: Fence<T>) -> (F, Fenced<R, T>) {
    (frame, rewritten(record, fence))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fenced.settles_before))]
pub(super) fn fence_of<R, T: Copy>(fenced: &Fenced<R, T>) -> Option<T> {
    fenced.settles_before
}
