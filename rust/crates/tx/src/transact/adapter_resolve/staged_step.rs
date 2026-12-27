//! Certify staged guards, select row authority and attribute closure refusals to staged references.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a restricted caller needs before the Stage can look at any unit.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: predecessor_step
pub(crate) enum StageAccess<T> {
    Refused,
    Public,
    Check(T),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: predecessor_step = RTDB.Transaction.Predecessor.stageAccess
pub(crate) open spec fn stage_access_spec<D, L>(definition: Option<(D, bool)>, label: Option<L>) -> StageAccess<(D, L)> {
    match definition {
        None => StageAccess::Refused,
        Some((schema, series)) => if series { StageAccess::Refused } else {
            match label {
                None => StageAccess::Public,
                Some(column) => StageAccess::Check((schema, column)),
            }
        },
    }
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.closedReference
pub open spec fn closed_reference_spec<T, E>(reference: T, read: Result<bool, E>) -> Result<Option<T>, E> {
    match read {
        Err(reason) => Err(reason),
        Ok(closed) => if closed { Ok(Some(reference)) } else { Ok(None) },
    }
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.absenceRange
pub open spec fn absence_range_spec(membership: bool, pinned: bool) -> bool {
    !membership && !pinned
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.reviewChanges
pub open spec fn review_changes_spec(wholesale: bool, expiring: usize, redacted: bool) -> bool {
    !wholesale && expiring == 0 && !redacted
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.hasCertificate
pub open spec fn has_certificate_spec(unchanged: usize, absent: usize) -> bool {
    unchanged > 0 || absent > 0
}

pub open spec fn present(index: usize, count: usize) -> bool {
    count > index
}

pub open spec fn at(ids: Seq<u128>, index: usize) -> Option<u128> {
    if index < ids.len() { Some(ids[index as int]) } else { None }
}

pub open spec fn run(ids: Seq<u128>, start: usize, end: usize, id: u128) -> bool {
    &&& start < end <= ids.len()
    &&& forall|i: int| start <= i < end ==> #[trigger] ids[i] == id
    &&& at(ids, end) != Some(id)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stage_access_spec(definition, label),
))]
pub(crate) fn stage_access<D, L>(definition: Option<(D, bool)>, label: Option<L>) -> StageAccess<(D, L)> {
    match definition {
        None | Some((_, true)) => StageAccess::Refused,
        Some((def, false)) => match label {
            Some(column) => StageAccess::Check((def, column)),
            None => StageAccess::Public,
        },
    }
}

/// Only an explicit open answer discharges the reference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == closed_reference_spec(reference, read),
))]
pub(crate) fn closed_reference<T, E>(reference: T, read: Result<bool, E>) -> Result<Option<T>, E> {
    match read {
        Ok(true) => Ok(Some(reference)),
        Ok(false) => Ok(None),
        Err(unread) => Err(unread),
    }
}

/// Membership rules out a range certificate before the pinned keys need to be materialized.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !membership ==> call_requires(pinned, ()),
    ensures
        membership ==> !out,
        membership ==> forall|held: bool| #[trigger] absence_range_spec(membership, held) == out,
        !membership ==> exists|held: bool| #[trigger] call_ensures(pinned, (), held)
            && out == absence_range_spec(membership, held),
))]
pub(crate) fn absence_range<F: FnOnce() -> bool>(membership: bool, pinned: F) -> bool {
    if membership { return false; }
    let held = pinned();
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(pinned, (), held)); }
    !held
}

/// A redacted address cannot be checked again after the guard is certified.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == review_changes_spec(wholesale, expiring, redacted),
))]
pub(crate) fn review_changes(wholesale: bool, expiring: usize, redacted: bool) -> bool {
    !redacted && !wholesale && expiring == 0
}

/// One conflict vetoes the entire guard, including a conflict on the final image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < images@.len() ==> #[trigger] call_requires(clear, (&images@[i],)),
    ensures
        out ==> forall|i: int| 0 <= i < images@.len() ==> #[trigger] call_ensures(clear, (&images@[i],), true),
        !out ==> exists|i: int| 0 <= i < images@.len() && #[trigger] call_ensures(clear, (&images@[i],), false),
))]
pub(crate) fn all_clear<T, F: Fn(&T) -> bool>(images: &[T], clear: F) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= images@.len(),
            forall|i: int| 0 <= i < images@.len() ==> #[trigger] call_requires(clear, (&images@[i],)),
            forall|i: int| 0 <= i < at ==> #[trigger] call_ensures(clear, (&images@[i],), true),
        decreases images@.len() - at,
    ))]
    while at < images.len() {
        if !clear(&images[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(call_ensures(clear, (&images@[at as int],), false)); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_certificate_spec(unchanged, absent),
))]
pub(crate) fn has_certificate(unchanged: usize, absent: usize) -> bool {
    unchanged != 0 || absent != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count >= 2,
))]
pub(crate) fn needs_sort(count: usize) -> bool {
    count > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> present(index, count),
))]
pub(crate) fn has_marker(index: usize, count: usize) -> bool {
    index < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at(ids@, index),
))]
pub(crate) fn marker_at(ids: &[u128], index: usize) -> Option<u128> {
    if has_marker(index, ids.len()) { Some(ids[index]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> candidate == Some(id),
))]
pub(crate) fn same_marker(candidate: Option<u128>, id: u128) -> bool {
    match candidate { Some(value) => value == id, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < usize::MAX,
    ensures out == index + 1,
))]
pub(crate) fn advance(index: usize) -> usize {
    index + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at(ids@, index) == Some(id),
))]
pub(crate) fn continues(ids: &[u128], index: usize, id: u128) -> bool {
    same_marker(marker_at(ids, index), id)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < ids@.len(), ids@[start as int] == id,
    ensures run(ids@, start, out, id),
))]
pub(crate) fn run_end(ids: &[u128], start: usize, id: u128) -> usize {
    let _ = ids.len();
    let mut end = advance(start);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start < end <= ids@.len(),
            ids@.len() <= usize::MAX,
            forall|i: int| start <= i < end ==> #[trigger] ids@[i] == id,
        decreases ids@.len() - end,
    ))]
    while continues(ids, end, id) {
        end = advance(end);
    }
    end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => start >= ids@.len(),
        Some((id, end)) => run(ids@, start, end, id),
    },
))]
pub(crate) fn next_marker(ids: &[u128], start: usize) -> Option<(u128, usize)> {
    match marker_at(ids, start) {
        None => None,
        Some(id) => Some((id, run_end(ids, start, id))),
    }
}
