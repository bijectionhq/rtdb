//! The rules that a request's fields and a reply's pages meet: sizes, names, anchors, and the order of a page of changes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read names as the origin of its cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Origin {
    /// The frame at the cut, by a digest of this many bytes.
    Record(usize),
    /// The empty database.
    Genesis,
}

/// What a row event is, as far as its images go.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Shown {
    Put,
    Delete,
    /// An erase, or no event at all.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn anchors(origin: Origin, position: Option<u64>) -> bool {
    match origin {
        Origin::Record(digest) => position != Some(0u64) && digest == 32,
        Origin::Genesis => position == Some(0u64),
    }
}

/// A letter, a digit, a dot, an underscore or a hyphen.
pub open spec fn feed_byte(byte: u8) -> bool {
    (48 <= byte && byte <= 57) || (65 <= byte && byte <= 90) || (97 <= byte && byte <= 122)
        || byte == 45 || byte == 46 || byte == 95
}

/// The two names that a path reads as a place.
pub open spec fn dots(name: Seq<u8>) -> bool {
    (name.len() == 1 && name[0] == 46) || (name.len() == 2 && name[0] == 46 && name[1] == 46)
}

pub open spec fn feed_named(name: Seq<u8>) -> bool {
    name.len() > 0 && !dots(name) && forall|i: int| 0 <= i < name.len() ==> feed_byte(#[trigger] name[i])
}

pub open spec fn advances(previous: Option<u64>, at: u64, through: u64) -> bool {
    at <= through && (previous matches Some(previous) ==> previous < at)
}

}

/// Whether bytes have the size of a database id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length == 16))]
pub(super) fn id_sized(length: usize) -> bool {
    length == 16
}

/// Whether bytes have a size that a retry key may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 16 <= length <= 64))]
pub(super) fn retry_key_sized(length: usize) -> bool {
    16 <= length && length <= 64
}

/// Whether two names that belong together are both there, by their lengths: a schema and a table, or a pool and a cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (outer == 0 || inner == 0)))]
pub(super) fn both_named(outer: usize, inner: usize) -> bool {
    outer != 0 && inner != 0
}

/// Whether a certificate may stand without an anchor: only above genesis, and with no other evidence beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (certified && !sealed && !framed && position != Some(0u64)),
))]
pub(super) fn certificate_alone(certified: bool, sealed: bool, framed: bool, position: Option<u64>) -> bool {
    let genesis = match position {
        Some(position) => position == 0,
        None => false,
    };
    certified && !sealed && !framed && !genesis
}

/// Whether the origin that a read names is one of its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> anchors(origin, position)))]
pub(super) fn anchored(origin: Origin, position: Option<u64>) -> bool {
    let genesis = match position {
        Some(position) => position == 0,
        None => false,
    };
    match origin {
        Origin::Record(digest) => !genesis && digest == 32,
        Origin::Genesis => genesis,
    }
}

/// Whether a cut may state a time. The empty database has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (timed ==> position != 0)))]
pub(super) fn time_stated(position: u64, timed: bool) -> bool {
    position != 0 || !timed
}

/// Whether a commit of a page comes after the one before it, within the page, and shows something.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (advances(previous, at, through) && events > 0)))]
pub(super) fn group_advances(previous: Option<u64>, at: u64, through: u64, events: usize) -> bool {
    let later = match previous {
        Some(previous) => previous < at,
        None => true,
    };
    later && at <= through && events > 0
}

/// Whether a page shows only a part of the commit at `at`: it resumes within it, or it stops within it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((resumes && at == after) || (stops && at == through)),
))]
pub(super) fn partly_shown(resumes: bool, after: u64, stops: bool, through: u64, at: u64) -> bool {
    (resumes && at == after) || (stops && at == through)
}

/// Whether an event brings images that its interest asked for. An interest in ids gets no row, and only a put or a delete
/// has rows from before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((ids_only ==> !(shown is Put) && !before) && (before ==> !(shown is Other))),
))]
pub(super) fn images_asked(shown: Shown, before: bool, ids_only: bool) -> bool {
    match shown {
        Shown::Put => !ids_only,
        Shown::Delete => !(before && ids_only),
        Shown::Other => !before,
    }
}

/// Whether a page that says it stops within a commit does: it is read by events, and its last event is of the last commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (by_event && previous == Some(through) && last_named),
))]
pub(super) fn stops_within(by_event: bool, previous: Option<u64>, through: u64, last_named: bool) -> bool {
    let reached = match previous {
        Some(previous) => previous == through,
        None => false,
    };
    by_event && reached && last_named
}

/// Whether a birth began at the stated cut. One without a point began empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match point {
        Some(point) => position == Some(point.0) && time == point.1,
        None => position == Some(0u64) && time is None,
    },
))]
pub(super) fn born_at(point: Option<(u64, Option<i64>)>, position: Option<u64>, time: Option<i64>) -> bool {
    let (version, born) = match point {
        Some((version, born)) => (version, born),
        None => (0, None),
    };
    let placed = match position {
        Some(position) => position == version,
        None => false,
    };
    let timed = match (time, born) {
        (Some(time), Some(born)) => time == born,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    };
    placed && timed
}

/// The longer key of an interval, by its bytes. An open end has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= start, end matches Some(end) ==> out >= end, out == start || end == Some(out),
))]
pub(super) fn longest_key(start: usize, end: Option<usize>) -> usize {
    match end {
        Some(end) => if end > start { end } else { start },
        None => start,
    }
}

/// Whether an interval of keys is one: its keys are at most as long as a key may be, and `rises` says that its end is above
/// its start. An open end is above every start.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= most && (end matches Some(end) ==> end <= most && rises)),
))]
pub(super) fn interval_fits(start: usize, end: Option<usize>, rises: bool, most: usize) -> bool {
    match end {
        Some(end) => start <= most && end <= most && rises,
        None => start <= most,
    }
}

/// Whether bytes name a pool or a cell in the path of a feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> feed_named(name@)))]
pub(super) fn feed_name(name: &[u8]) -> bool {
    if name.is_empty() {
        return false;
    }
    if (name.len() == 1 && name[0] == b'.') || (name.len() == 2 && name[0] == b'.' && name[1] == b'.') {
        return false;
    }
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= name@.len(),
            name@.len() > 0,
            !dots(name@),
            forall|i: int| 0 <= i < next ==> feed_byte(#[trigger] name@[i]),
        decreases name@.len() - next,
    ))]
    while next < name.len() {
        let byte = name[next];
        let word = (b'0' <= byte && byte <= b'9') || (b'A' <= byte && byte <= b'Z') || (b'a' <= byte && byte <= b'z');
        if !word && byte != b'-' && byte != b'.' && byte != b'_' {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!feed_byte(name@[next as int])); }
            return false;
        }
        next += 1;
    }
    true
}
