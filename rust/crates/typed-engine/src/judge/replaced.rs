//! Whether a caller may write every version that their edit takes away.
//!
//! The judge of a publication and the judge of a Stage record of each version at the key when it holds, whether it is live and
//! whether the caller may write it. [`may_edit`] is the one answer from that record, so both refuse the same edits.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_typed_model::filter::instants::meets;
use rtdb_typed_model::model::ValidTime;

#[path = "replaced_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replaced_step;

/// A version that stands at the key of an edit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: valid_selection
pub(super) struct Standing {
    pub valid: ValidTime,
    /// Its expiry has not come.
    pub live: bool,
    /// The caller may write it under its label.
    pub writable: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: valid_selection
pub(super) enum Edit {
    /// A put or a retract over this time. An expired version is absent to both.
    OverLive(ValidTime),
    /// A delete over this time, which ends an expired version too.
    OverEvery(ValidTime),
}

#[cfg(verus_keep_ghost)]
verus! {
/// The edit takes from this version.
// lean-link: valid_selection = RTDB.Read.Visibility.Primary.Valid.admits
pub(super) open spec fn takes_from(edit: Edit, held: Standing) -> bool {
    match edit {
        Edit::OverLive(over) => held.live && meets(held.valid.from, held.valid.to, over.from, over.to),
        Edit::OverEvery(over) => meets(held.valid.from, held.valid.to, over.from, over.to),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takes_from(edit, held)))]
fn takes(edit: Edit, held: Standing) -> bool {
    match edit {
        Edit::OverLive(over) => held.live && held.valid.overlaps(&over),
        Edit::OverEvery(over) => replaced_step::delete_overlaps(held.valid.from, held.valid.to, over.from, over.to),
    }
}

/// The label that governs a row at `place`: the place itself where the table is labelled by it, else what the row states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if by_place { Some(place) } else { stated }))]
pub(super) fn label<'a>(by_place: bool, place: &'a [u8], stated: Option<&'a [u8]>) -> Option<&'a [u8]> {
    if by_place { Some(place) } else { stated }
}

/// Whether the caller may write each version that the edit takes from. The others do not count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < held@.len() && takes_from(edit, #[trigger] held@[i]) ==> held@[i].writable),
))]
pub(super) fn may_edit(edit: Edit, held: &[Standing]) -> bool {
    let mut next = replaced_step::first_version();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= held@.len(),
            forall|i: int| 0 <= i < next && takes_from(edit, #[trigger] held@[i]) ==> held@[i].writable,
        decreases held@.len() - next,
    ))]
    while replaced_step::has_version(next, held.len()) {
        let one = replaced_step::version_at(held, next);
        if takes(edit, one) && !one.writable { return false; }
        next = replaced_step::advance(next, held.len());
    }
    replaced_step::all_checked(next, held.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_edit_needs_the_right_to_each_version_that_it_takes_from_and_to_no_other() {
        let at = |from, to| ValidTime { from, to: Some(to) };
        let own = Standing { valid: at(0, 5), live: true, writable: true };
        let other = Standing { valid: at(5, 9), live: true, writable: false };
        assert!(may_edit(Edit::OverLive(at(0, 5)), &[own, other]) && !may_edit(Edit::OverLive(at(0, 6)), &[own, other]));
        let expired = Standing { live: false, ..other };
        assert!(may_edit(Edit::OverLive(at(0, 6)), &[own, expired]) && !may_edit(Edit::OverEvery(at(0, 6)), &[own, expired]));
        assert!(may_edit(Edit::OverEvery(at(9, 10)), &[other]));
        assert!(!may_edit(Edit::OverEvery(at(5, 6)), &[expired, own]));
        assert!(may_edit(Edit::OverLive(ValidTime::ALWAYS), &[]));
        assert_eq!(label(true, b"here", Some(b"stated")), Some(b"here".as_slice()));
        assert_eq!(label(false, b"here", None), None);
    }
}
