use crate::roots::{distinct, journals, keeps_older, names, rotate, same_root};
use vstd::prelude::*;

verus! {

/// The name of a held root as replay compares it.
pub open spec fn root_name(root: (u64, [u8; 32])) -> (u64, Seq<u8>) {
    (root.0, root.1@)
}

/// Applying a publication through the production rotation keeps the two held roots distinct: a publication that names
/// the newest root replaces it and keeps the older one, any other demotes the newest, and the newest is always the
/// publication just applied.
fn applied_publication_keeps_two_distinct_roots(
    held: Option<(Option<(u64, [u8; 32])>, (u64, [u8; 32]))>, newest: (u64, [u8; 32]),
) -> (out: (Option<(u64, [u8; 32])>, (u64, [u8; 32])))
    requires distinct(held, |root: (u64, [u8; 32])| root_name(root)),
    ensures
        out.1 == newest,
        distinct(Some(out), |root: (u64, [u8; 32])| root_name(root)),
        held is None ==> out.0 is None,
        held matches Some((_, current)) ==> (!same_root(current.0, current.1, newest.0, newest.1) ==> out.0 == Some(current)),
        held matches Some((older, current)) ==> (same_root(current.0, current.1, newest.0, newest.1) ==> out.0 == older),
{
    let renames = match &held {
        Some((_, current)) => names(current.0, &current.1, newest.0, &newest.1),
        None => false,
    };
    rotate(held, newest, renames)
}

/// An equal image at a later `through` is another root, so it demotes the newest rather than replacing it.
proof fn a_later_equal_image_is_another_root(through: u64, later: u64, root: [u8; 32])
    requires through < later,
    ensures !same_root(through, root, later, root),
{
}

/// A trim forgets exactly the older roots applied below its floor.
fn trim_forgets_only_older_roots_below_the_floor(applied_at: u64, floor: u64) -> (out: bool)
    ensures out <==> applied_at >= floor,
{
    keeps_older(applied_at, floor)
}

/// The opening's own publication is never journalled: nothing above its `through` applied it.
fn the_opening_publication_is_not_journalled(through: u64, head: u64, same: bool) -> (out: bool)
    ensures !out,
{
    journals(through, through, head, same)
}

/// A journalled publication was applied inside the prefix, strictly above what its root covers.
fn a_journalled_publication_lies_inside_the_prefix(applied_at: u64, through: u64, head: u64) -> (out: bool)
    ensures out ==> through < applied_at <= head,
{
    journals(applied_at, through, head, true)
}

} // verus!
