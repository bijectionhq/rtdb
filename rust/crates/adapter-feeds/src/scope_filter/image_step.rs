//! Which projected operation a scoped follower can see after a write.

#![allow(unexpected_cfgs)]

use rtdb_format::event::Operation;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: row_image
pub enum DropQuery {
    Ignore,
    CheckBatch,
    FindWrite,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: row_image = RTDB.Read.Visibility.dropQuery
pub(super) open spec fn drop_query_spec(labelled: bool, starts_empty: bool) -> DropQuery {
    if !labelled { DropQuery::Ignore }
    else if starts_empty { DropQuery::FindWrite }
    else { DropQuery::CheckBatch }
}

// lean-link: row_image = RTDB.Read.Visibility.readablePredecessor
pub(super) open spec fn readable_predecessor(seen: bool, visible: bool) -> bool {
    seen || visible
}

// lean-link: row_image = RTDB.Read.Visibility.masksChange
pub(super) open spec fn masks_change(ordinary: bool, visible: bool, predecessor: bool) -> bool {
    ordinary && !visible && predecessor
}
}

/// A denied before-image keeps its coordinates but loses both its contents and its admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == readable_predecessor(seen, visible),
    *final(operation) == if visible { *old(operation) } else { deletion },
    *final(admission) == if visible { *old(admission) } else { None },
))]
pub(super) fn project_predecessor<O, A>(
    seen: bool, visible: bool, operation: &mut O, admission: &mut Option<A>, deletion: O,
) -> bool {
    if visible { return true; }
    *operation = deletion;
    *admission = None;
    seen
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn denied_history_clears_admission_without_forgetting_an_earlier_visible_row() {
    for seen in [false, true] {
        let (mut op, mut admission) = (7, Some(3));
        assert_eq!(project_predecessor(seen, false, &mut op, &mut admission, 0), seen);
        assert_eq!((op, admission), (0, None));
    }
    let (mut op, mut admission) = (7, Some(3));
    assert!(project_predecessor(false, true, &mut op, &mut admission, 0));
    assert_eq!((op, admission), (7, Some(3)));
}

/// A follower starting empty can hold this table only through a visible write before the drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == drop_query_spec(labelled, starts_empty),
    out is CheckBatch <==> labelled && !starts_empty,
    out is FindWrite <==> labelled && starts_empty,
))]
pub fn drop_query(labelled: bool, starts_empty: bool) -> DropQuery {
    if !labelled { return DropQuery::Ignore; }
    if starts_empty { DropQuery::FindWrite } else { DropQuery::CheckBatch }
}

/// A drop without its own projected position cannot end a scoped page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named == Some(true))))]
pub fn named_drop(named: Option<bool>) -> bool {
    matches!(named, Some(true))
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Image {
    Omit,
    /// Close a readable predecessor without disclosing the new body or delete dependencies.
    Mask,
    Keep,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Omit <==> !predecessor && !(visible && op is Put),
    out is Mask <==> predecessor && !visible && (op is Put || op is Delete),
    out is Mask <==> masks_change(op is Put || op is Delete, visible, predecessor),
    out is Keep <==> (visible && op is Put) || (predecessor && (visible || op is Erase || op is Redacted)),
))]
pub(super) fn image<B, U>(op: &Operation<B, U>, visible: bool, predecessor: bool) -> Image {
    match op {
        Operation::Put(_) if visible => Image::Keep,
        _ if !predecessor => Image::Omit,
        Operation::Put(_) if !visible => Image::Mask,
        Operation::Delete(_) if !visible => Image::Mask,
        Operation::Put(_) | Operation::Delete(_) | Operation::Erase | Operation::Redacted => Image::Keep,
    }
}

#[cfg(test)]
#[test]
fn leaving_scope_closes_only_readable_rows_and_keeps_erasure_markers() {
    let put = Operation::<u8, u8>::Put(2);
    assert_eq!(image(&put, false, false), Image::Omit);
    assert_eq!(image(&put, true, false), Image::Keep);
    assert_eq!(image(&put, false, true), Image::Mask);
    assert_eq!(image(&Operation::<u8, u8>::Delete(1), false, true), Image::Mask);
    for marker in [Operation::<u8, u8>::Erase, Operation::Redacted] {
        assert_eq!(image(&marker, false, true), Image::Keep);
        assert_eq!(image(&marker, true, false), Image::Omit);
    }
}

#[cfg(test)]
#[test]
fn drop_checks_use_the_starting_copy_and_require_a_named_batch() {
    assert_eq!(drop_query(false, false), DropQuery::Ignore);
    assert_eq!(drop_query(false, true), DropQuery::Ignore);
    assert_eq!(drop_query(true, false), DropQuery::CheckBatch);
    assert_eq!(drop_query(true, true), DropQuery::FindWrite);
    assert!(!named_drop(None));
    assert!(!named_drop(Some(false)));
    assert!(named_drop(Some(true)));
}
