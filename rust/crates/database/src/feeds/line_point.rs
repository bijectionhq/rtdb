//! Which of two points of one history comes first.
//!
//! Commits can share a system time, so versions decide wherever both points record one. A row that an old build stored records
//! only its time. A tie of times then says nothing, and each question takes the side that is safe for it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An event can lie at the cut or before it.
// lean-link: feed_told = RTDB.Read.FeedCopy.liesThrough
pub(crate) open spec fn lies_through(own: Option<u64>, own_time: i64, cut: Option<u64>, cut_time: i64) -> bool {
    match own {
        Some(a) => match cut { Some(b) => a <= b, None => own_time <= cut_time },
        None => own_time <= cut_time,
    }
}

/// An event lies before the cut for certain.
// lean-link: feed_told = RTDB.Read.FeedCopy.liesBefore
pub(crate) open spec fn lies_before(own: Option<u64>, own_time: i64, cut: Option<u64>, cut_time: i64) -> bool {
    match own {
        Some(a) => match cut { Some(b) => a < b, None => own_time < cut_time },
        None => own_time < cut_time,
    }
}

}

/// A feed can read only the nonempty intersection of its requested interval and the captured history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if requested < head {
        if cursor < requested { Some(requested) } else { None }
    } else {
        if cursor < head { Some(head) } else { None }
    },
))]
// lean-link: feed_told = RTDB.Read.FeedCopy.retainedUpper
pub(crate) fn retained_upper(cursor: u64, requested: u64, head: u64) -> Option<u64> {
    let end = if head < requested { head } else { requested };
    if end <= cursor { None } else { Some(end) }
}

/// A written basis takes precedence even at zero. Only nonnegative transaction numbers are positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    written is Some ==> out == written,
    written is None ==> (out is Some <==> (transaction matches Some(tx) && tx >= 0)),
    out matches Some(position) ==> (written is None ==> (transaction matches Some(tx) && position == tx)),
))]
pub(crate) fn recorded_version(written: Option<u64>, transaction: Option<i64>) -> Option<u64> {
    match (written, transaction) {
        (Some(position), _) => Some(position),
        (None, Some(tx)) if tx >= 0 => Some(tx as u64),
        (None, _) => None,
    }
}

/// Where a stored event or an erase lies: its version, where it records one, and its time in microseconds.
#[derive(Clone, Copy)]
pub(crate) struct LinePoint {
    pub(crate) version: Option<u64>,
    pub(crate) time: i64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LinePoint {
    /// A resumed scan excludes the cursor and includes the last admitted commit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (!lies_through(self.version, self.time, Some(after), from)
            && lies_through(self.version, self.time, Some(upper), through)),
    ))]
    pub(crate) fn in_window(self, after: u64, upper: u64, from: i64, through: i64) -> bool {
        !self.is_through(Self { version: Some(after), time: from })
            && self.is_through(Self { version: Some(upper), time: through })
    }

    /// Whether the event can lie at `cut` or before it. A tie counts: an erase then puts a slice again that the row can still
    /// hold, and leaves none out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == lies_through(self.version, self.time, cut.version, cut.time),
    ))]
    pub(super) fn is_through(self, cut: Self) -> bool {
        match (self.version, cut.version) { (Some(own), Some(end)) => own <= end, _ => self.time <= cut.time }
    }

    /// Whether the event lies before `cut` for certain. A tie does not count: a reader of some rows is told of an erase only if
    /// it could read an earlier image.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == lies_before(self.version, self.time, cut.version, cut.time),
    ))]
    pub(super) fn is_before(self, cut: Self) -> bool {
        match (self.version, cut.version) { (Some(own), Some(end)) => own < end, _ => self.time < cut.time }
    }
}
