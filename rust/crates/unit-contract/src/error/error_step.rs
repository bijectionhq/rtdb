//! What a storage error leaves open about the write that it ended.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an error says of the write that ended with it.
pub(crate) enum WriteEnd {
    /// The request may have left, and nobody knows its answer.
    Unanswered,
    /// It was never sent, or the other side decided against it.
    Refused,
    /// The file system answered.
    Local { denied: bool },
    /// An anomaly carries the judgement of the layer below.
    Judged { may_have_applied: bool },
    /// An upload failed, and so did its abort.
    Aborted { upload: bool, abort: bool },
}

/// How a failure of the file system is told.
pub(crate) enum LocalFault {
    Denied,
    Unavailable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn open_end(end: WriteEnd) -> bool {
    match end {
        WriteEnd::Unanswered => true,
        WriteEnd::Refused => false,
        WriteEnd::Local { denied } => !denied,
        WriteEnd::Judged { may_have_applied } => may_have_applied,
        WriteEnd::Aborted { upload, abort } => upload || abort,
    }
}
}

/// A system call that was denied did nothing. Any other failure may come after the change.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> open_end(WriteEnd::Local { denied }),
))]
pub(crate) fn local_is_unknown(denied: bool) -> bool {
    !denied
}

/// The doubt of either half stays with the whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> open_end(WriteEnd::Aborted { upload, abort }),
))]
pub(crate) fn either_is_unknown(upload: bool, abort: bool) -> bool {
    upload || abort
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> open_end(end),
))]
pub(crate) fn is_unknown(end: WriteEnd) -> bool {
    match end {
        WriteEnd::Unanswered => true,
        WriteEnd::Refused => false,
        WriteEnd::Local { denied } => local_is_unknown(denied),
        WriteEnd::Judged { may_have_applied } => may_have_applied,
        WriteEnd::Aborted { upload, abort } => either_is_unknown(upload, abort),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Denied <==> denied,
        out is Unavailable <==> !denied,
))]
pub(crate) fn local_fault(denied: bool) -> LocalFault {
    if denied { LocalFault::Denied } else { LocalFault::Unavailable }
}
