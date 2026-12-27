//! Cuts, erase lines and notices of an ordered read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The point of the history that a read names.
pub(crate) enum Asked {
    Latest,
    Exact(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a boundary at `version` lies on the line of the reader: its own log recorded it, or an ancestor before the fork.
pub open spec fn on_line(own: bool, through: Option<u64>, version: u64) -> bool {
    own || (through matches Some(through) && version <= through)
}
}

/// Whether a history shows a version: it stands at the cut, and no erase took it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (system_from <= cut && !erased),
))]
pub(super) fn shown_at(system_from: i64, cut: i64, erased: bool) -> bool {
    system_from <= cut && !erased
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (issuer == reader)))]
pub(super) fn issued_here(issuer: [u8; 16], reader: [u8; 16]) -> bool {
    if issuer == reader {
        #[cfg(verus_keep_ghost)]
        proof! { assert(issuer =~= reader); }
        true
    } else {
        false
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> on_line(own, through, version)))]
fn shared_line(own: bool, through: Option<u64>, version: u64) -> bool {
    match through {
        Some(through) => own || version <= through,
        None => own,
    }
}

/// Whether the surviving image follows an erase notice: only some images went, or the erase came from another line.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!exact && shared),
))]
fn image_follows(exact: bool, shared: bool) -> bool {
    exact || !shared
}

/// The answer to a seek of one range. `None` where the storage answered none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> answers == 0, out matches Some(at) ==> at == 0 && at < answers,
))]
pub(super) fn only_answer(answers: usize) -> Option<usize> {
    if answers == 0 { None } else { Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        at is None <==> out is Latest,
        at matches Some(position) ==> out == Asked::Exact(position),
))]
pub(super) fn asked(at: Option<u64>) -> Asked {
    match at {
        Some(position) => Asked::Exact(position),
        None => Asked::Latest,
    }
}

/// The time of a cut. A history without a commit stands before every time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures recorded matches Some(time) ==> out == time, recorded is None ==> out == i64::MIN,
))]
pub(super) fn cut_time(recorded: Option<i64>) -> i64 {
    match recorded {
        Some(time) => time,
        None => i64::MIN,
    }
}

/// Whether a refusal says that the position which the caller named is retired. The latest cut never is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at is Some && outside),
))]
pub(super) fn cut_retired(at: Option<u64>, outside: bool) -> bool {
    match at {
        Some(_) => outside,
        None => false,
    }
}

/// Whether the notice of a boundary at `version` is followed by the surviving image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!exact && on_line(own, through, version)),
))]
pub(super) fn notice_has_image(exact: bool, own: bool, through: Option<u64>, version: u64) -> bool {
    image_follows(exact, shared_line(own, through, version))
}
