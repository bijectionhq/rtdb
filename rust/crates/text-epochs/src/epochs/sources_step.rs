//! Which image of a source version may count, and which of its records a history takes.
//!
//! An image is one document of a row version, its negative, or nothing. [`crate::epochs_step`] says which signs a scope
//! admits. The Verus areas `w26_c09_steps` and `w50_a09_steps` mount this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn sign_of(count: i128) -> i128 {
    if count > 0 { 1i128 } else if count < 0 { -1i128 } else { 0i128 }
}

/// A record goes behind the last one of its source, under the label that the source has.
pub open spec fn taken(same_label: bool, last: Option<u64>, at: u64) -> bool {
    same_label && match last { Some(last) => last < at, None => true }
}

/// Consecutive starts partition the prefix ending at `last` into inclusive image intervals.
pub open spec fn interval_end(from: u64, next: Option<u64>, last: u64) -> Option<u64> {
    if from > last {
        None
    } else {
        match next {
            Some(at) => if from < at <= last { Some((at - 1) as u64) } else { None },
            None => Some(last),
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sign_of(count)))]
pub(crate) fn sign(count: i128) -> i128 {
    if count > 0 {
        1
    } else if count < 0 {
        -1
    } else {
        0
    }
}

/// Whether an image counts at most one document. `admitted` says that the scope takes a count of this sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (documents == 0 || (admitted && (documents == 1 || documents == -1))),
))]
pub(crate) fn counts_one_document(documents: i128, admitted: bool) -> bool {
    documents == 0 || (admitted && -1 <= documents && documents <= 1)
}

/// Whether the length of an image is of its document: none, or of the same sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (length == 0 || sign_of(length) == sign_of(documents)),
))]
pub(crate) fn length_agrees(length: i128, documents: i128) -> bool {
    length == 0 || sign(length) == sign(documents)
}

/// Whether a term counts once in the document of an image. A term is a digest, and an image of no document has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (width == 32 && documents != 0 && count == sign_of(documents)),
))]
pub(crate) fn term_agrees(width: usize, count: i128, documents: i128) -> bool {
    width == 32 && documents != 0 && count == sign(documents)
}

/// Whether a source takes a record at `at`, where `last` is the version of its last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> taken(same_label, last, at)))]
pub(crate) fn takes_record(same_label: bool, last: Option<u64>, at: u64) -> bool {
    match last {
        Some(last) => same_label && last < at,
        None => same_label,
    }
}

/// The final sample cut of an erased image, with `last` the cut immediately before erasure.
/// A successor starts a new interval and must itself precede erasure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == interval_end(from, next, last),
    out matches Some(through) ==> from <= through <= last,
    out matches Some(through) ==> match next {
        Some(at) => through + 1 == at,
        None => through == last,
    },
))]
pub(crate) fn subtraction_through(from: u64, next: Option<u64>, last: u64) -> Option<u64> {
    match next {
        Some(at) => if from < at && at <= last { Some(at - 1) } else { None },
        None => if from <= last { Some(last) } else { None },
    }
}

/// Whether an image is worth a record. `unchanged` compares it with the current image, where there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unchanged matches Some(same) ==> out == !same,
    unchanged is None ==> out == !empty,
))]
pub(crate) fn changes_image(unchanged: Option<bool>, empty: bool) -> bool {
    match unchanged {
        Some(same) => !same,
        None => !empty,
    }
}

/// Whether the first boundary of an image has come.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (boundary matches Some(at) && at <= time),
))]
pub(crate) fn is_due(boundary: Option<i64>, time: i64) -> bool {
    match boundary {
        Some(at) => at <= time,
        None => false,
    }
}

/// Whether a history that covers `since` to `through` may have a record at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> since <= at <= through))]
pub(crate) fn covers(since: u64, through: u64, at: u64) -> bool {
    since <= at && at <= through
}

/// Whether a source may stand in a history: it has a record, and a label only where the place has labels.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (has_record && (has_label ==> labelled)),
))]
pub(crate) fn may_stand(labelled: bool, has_label: bool, has_record: bool) -> bool {
    has_record && (labelled || !has_label)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_image_is_one_signed_document_or_nothing() {
    assert_eq!((sign(-7), sign(0), sign(7)), (-1, 0, 1));
    assert!(counts_one_document(1, true) && counts_one_document(-1, true) && counts_one_document(0, false));
    assert!(!counts_one_document(1, false) && !counts_one_document(2, true) && !counts_one_document(-2, true));
    assert!(length_agrees(4, 1) && length_agrees(0, 1) && !length_agrees(-4, 1) && !length_agrees(4, 0));
    assert!(term_agrees(32, -1, -1) && !term_agrees(32, 0, 0) && !term_agrees(31, 1, 1) && !term_agrees(32, 2, 1));
}
