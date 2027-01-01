//! The rules that a request's fields and a reply's pages meet: sizes, names, anchors, and the order of a page of changes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read names as the origin of its cut.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    /// The frame at the cut, by a digest of this many bytes.
    Record(usize),
    /// The empty database.
    Genesis,
}

/// What a row event is, as far as its images go.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shown {
    Put,
    Delete,
    /// Only the table and receipt identify this event. Both row key widths must be zero.
    ErasedAddress(usize),
    /// Another imageless event, or no event at all.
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

/// Only an exact seal needs its own genesis bytes to satisfy the kind check.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: wire_evidence
pub enum SealForm {
    Absent,
    Covering,
    Exact(usize),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match form {
        SealForm::Absent => !wants_exact,
        SealForm::Covering => !wants_exact,
        SealForm::Exact(bytes) => wants_exact && bytes > 0,
    },
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.sealPermitted
pub(super) fn seal_kind_admitted(wants_exact: bool, form: SealForm) -> bool {
    match form {
        SealForm::Absent | SealForm::Covering => !wants_exact,
        SealForm::Exact(genesis) => wants_exact && genesis != 0,
    }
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

/// A transition may only be disclosed to a selection. Every event needs its table, receipt and image grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (of_table && transition != Some(false) && receipt && event && images),
))]
pub(super) fn event_disclosed(of_table: bool, transition: Option<bool>, receipt: bool, event: bool, images: bool) -> bool {
    of_table && !matches!(transition, Some(false)) && receipt && event && images
}

/// Whether an event brings images that its interest asked for. An interest in ids gets no row, and only a put or a delete
/// has rows from before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((ids_only ==> !(shown is Put) && !before) && (before ==> !(shown is Other))
        && (shown matches Shown::ErasedAddress(key) ==> key == 0 && !before)),
))]
pub(super) fn images_asked(shown: Shown, before: bool, ids_only: bool) -> bool {
    match shown {
        Shown::Put => !ids_only,
        Shown::Delete => !(before && ids_only),
        Shown::ErasedAddress(key) => key == 0 && !before,
        Shown::Other => !before,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn disclosing_a_transition_requires_the_selection_as_well_as_the_event_grant() {
    assert!(event_disclosed(true, None, true, true, true));
    assert!(event_disclosed(true, Some(true), true, true, true));
    assert!(!event_disclosed(true, Some(false), true, true, true));
    assert!(!event_disclosed(false, Some(true), true, true, true));
    assert!(!event_disclosed(true, Some(true), false, true, true));
    assert!(!event_disclosed(true, Some(true), true, false, true));
    assert!(!event_disclosed(true, Some(true), true, true, false));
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match length { Some(n) => SealForm::Exact(n), None => SealForm::Exact(0) },
))]
pub(super) fn exact_form(length: Option<usize>) -> SealForm {
    match length { Some(n) => SealForm::Exact(n), None => SealForm::Exact(0) }
}

/// The birth verifier replaces the ordinary anchor check only for an explicit birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (match anchor { Some(valid) => valid, None => !required }),
))]
pub(super) fn provenance_present(anchor: Option<bool>, required: bool) -> bool {
    match anchor { Some(valid) => valid, None => !required }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> comparison != Some(false),
))]
pub(super) fn ranges_agree(comparison: Option<bool>) -> bool {
    !matches!(comparison, Some(false))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn optional_evidence_may_be_absent_but_may_not_contradict_the_page() {
    assert!(!seal_kind_admitted(true, exact_form(None)));
    assert!(provenance_present(None, false));
    assert!(!provenance_present(None, true));
    assert!(!provenance_present(Some(false), false));
    assert!(ranges_agree(None));
    assert!(!ranges_agree(Some(false)));
}
