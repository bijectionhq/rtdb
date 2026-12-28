//! What the log of an embedded database takes, replays, compacts and settles.
//!
//! `verification/verus/embedded_log` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a decision that the log is handed.
pub(super) enum Admission {
    /// It waits for the barrier, and the batch then has this many bytes.
    Waits(usize),
    NotSent,
    OutOfOrder,
    TooLarge,
}

/// What a replay still has to read.
pub(super) enum Ahead {
    /// The log ends before the root that it starts from.
    Lost,
    Nothing,
    From(u64),
}

/// What a refused append means to the caller.
pub(super) enum Refused {
    /// Another opening has the log. This one never writes again.
    Superseded,
    TooLarge { limit: usize },
    NotSent,
}

/// What the log says of an append whose dispatch ended before its outcome came back.
pub(super) enum Interrupted {
    /// Nothing fences the append yet, or a checkpoint has covered its place.
    Undecided,
    Excluded,
    /// The frames at its place decide.
    Compared,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn batch(waiting: usize, overhead: usize, body: usize) -> int {
    waiting + overhead + body
}

pub(super) open spec fn admitted(
    active: bool, follows: bool, records: usize, waiting: usize, body: usize, overhead: usize, max_records: usize, max_bytes: usize,
) -> bool {
    active && follows && records < max_records && batch(waiting, overhead, body) <= max_bytes
}

/// The positions of `count` frames from `at` on end at `through`.
pub(super) open spec fn fills(count: u64, at: u64, through: u64) -> bool {
    count > 0 && at + count == through + 1
}

pub(super) open spec fn settled_by(own: bool, covered: u64, at: u64, latest: u64, through: u64) -> Interrupted {
    if own || covered >= at {
        Interrupted::Undecided
    } else if latest < through {
        Interrupted::Excluded
    } else {
        Interrupted::Compared
    }
}

}

/// Whether a decision joins the batch of the next barrier. `follows` says that its prior tip is the last one of the batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Waits <==> admitted(active, follows, records, waiting, body, overhead, max_records, max_bytes),
    out matches Admission::Waits(bytes) ==> bytes == batch(waiting, overhead, body),
    out is NotSent <==> !active,
    out is OutOfOrder <==> active && !follows,
))]
#[allow(clippy::too_many_arguments, reason = "Each is one measured fact of the batch or one of its limits.")]
pub(super) fn admission(
    active: bool, follows: bool, records: usize, waiting: usize, body: usize, overhead: usize, max_records: usize, max_bytes: usize,
) -> Admission {
    if !active { return Admission::NotSent; }
    if !follows { return Admission::OutOfOrder; }
    if records >= max_records || overhead > max_bytes { return Admission::TooLarge; }
    let room = max_bytes - overhead;
    if waiting > room || body > room - waiting { return Admission::TooLarge; }
    Admission::Waits(waiting + overhead + body)
}

/// Where a replay goes on, which has read up to `seen` of a log that ends at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Lost <==> through < seen,
    out is Nothing <==> through == seen,
    out matches Ahead::From(next) ==> next == seen + 1 && next <= through,
))]
pub(super) fn ahead(seen: u64, through: u64) -> Ahead {
    if through < seen {
        Ahead::Lost
    } else if through == seen {
        Ahead::Nothing
    } else {
        Ahead::From(seen + 1)
    }
}

/// Whether the root of a log is the one that it was created over. That one covers position 0 alone, and each checkpoint more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered == 0))]
pub(super) fn is_birth(covered: u64) -> bool {
    covered == 0
}

/// Whether an opening trims the log once more: a checkpoint left files, so its trim may be missing too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered > 0 && left))]
pub(super) fn trims_again(covered: u64, left: bool) -> bool {
    !is_birth(covered) && left
}

/// The last position of an append of `count` frames at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(through) ==> fills(count, at, through),
    out is None <==> count == 0 || at + count - 1 > u64::MAX,
))]
pub(super) fn last_position(at: u64, count: u64) -> Option<u64> {
    if count == 0 || count - 1 > u64::MAX - at { return None; }
    Some(at + (count - 1))
}

/// What a refusal of the log says. `fenced` tells of another writer, and `max` is the limit that an append passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Superseded <==> fenced,
    out matches Refused::TooLarge { limit } ==>
        !fenced && max is Some && limit == if max->0 > overhead { max->0 - overhead } else { 0 },
    out is NotSent <==> !fenced && max is None,
))]
pub(super) fn refused(fenced: bool, max: Option<usize>, overhead: usize) -> Refused {
    if fenced { return Refused::Superseded; }
    match max {
        Some(max) => Refused::TooLarge { limit: if max > overhead { max - overhead } else { 0 } },
        None => Refused::NotSent,
    }
}

/// What this opening can say of an append at `at` to `through` that a former one sent. `own` says that the append is of this
/// opening's own generation, `covered` is what the root covers, and `latest` is the last position of the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled_by(own, covered, at, latest, through)))]
pub(super) fn interrupted(own: bool, covered: u64, at: u64, latest: u64, through: u64) -> Interrupted {
    if own || covered >= at {
        Interrupted::Undecided
    } else if latest < through {
        Interrupted::Excluded
    } else {
        Interrupted::Compared
    }
}

/// Whether `count` frames are all that were asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fills(count, at, through)))]
pub(super) fn is_whole(count: u64, at: u64, through: u64) -> bool {
    count > 0 && through >= at && through - at == count - 1
}

/// Whether the frame with this index of a read from `at` on lies where it has to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position == at + index))]
pub(super) fn is_at(position: u64, at: u64, index: u64) -> bool {
    position >= at && position - at == index
}

/// Whether enough was appended since the root to write another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> appended >= max_bytes || (sequence >= root && sequence - root >= max_decisions),
))]
pub(super) fn compacts(appended: u64, max_bytes: u64, sequence: u64, root: u64, max_decisions: u64) -> bool {
    appended >= max_bytes || (sequence >= root && sequence - root >= max_decisions)
}
