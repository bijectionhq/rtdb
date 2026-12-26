// What a hold gets of an erase (Lean `RTDB.Erase.HeldCopy`).

use crate::hold_cover::{attached, erasable, identifies, key_width, ordinary, shown, under};
use vstd::prelude::*;

verus! {

/// A subject cannot be an attachment visible through the held row.
pub proof fn no_copy_member_is_a_subject(held: bool, preparation: bool, source: bool, suffix: Option<usize>, generation: bool)
    requires ordinary(held, preparation, shown(source, suffix), generation),
    ensures !source, suffix != Some(32usize), !held, !preparation, !generation,
{
}

pub proof fn a_held_erase_always_names_its_companion(preparation: bool, source: bool, keeping: bool, named: bool)
    requires erasable(preparation, source, keeping, Some(named)),
    ensures named, !keeping, !preparation, !source,
{
}

/// Given the caller's two set projections, each ordinary unit is present exactly when expected.
pub proof fn only_generations_can_be_left_out<U>(stored: Set<U>, expected: Set<U>, generations: Set<U>, unit: U)
    requires attached(stored.subset_of(expected), expected.difference(stored).subset_of(generations)),
    ensures
        stored.contains(unit) ==> expected.contains(unit),
        !generations.contains(unit) ==> stored.contains(unit) == expected.contains(unit),
{
    if expected.contains(unit) && !stored.contains(unit) {
        assert(expected.difference(stored).contains(unit));
    }
}

pub proof fn a_copy_names_both_keys(hold_width: usize, source_width: usize, limit: usize, same_source: bool)
    requires key_width(source_width, limit), identifies(hold_width, same_source),
    ensures 0 < hold_width, 0 < source_width <= limit, same_source,
{
}

proof fn pushed_holds_both<V>(versions: Seq<V>, last: V, version: V)
    ensures versions.push(last).contains(version) <==> versions.contains(version) || version == last,
{
    let longer = versions.push(last);
    if versions.contains(version) {
        let at = choose|at: int| 0 <= at < versions.len() && versions[at] == version;
        assert(longer[at] == version);
    }
    if version == last { assert(longer[versions.len() as int] == version); }
    if longer.contains(version) {
        let at = choose|at: int| 0 <= at < longer.len() && longer[at] == version;
        if at < versions.len() { assert(versions[at] == version); }
    }
}

/// The copies under a hold are exactly the versions that carry one of its units: none is missing, and none is of a version
/// that the hold is not on.
pub proof fn the_copies_are_the_versions_that_the_hold_is_on<V>(versions: Seq<V>, held: spec_fn(V) -> bool, version: V)
    ensures under(versions, held).contains(version) <==> versions.contains(version) && held(version),
    decreases versions.len(),
{
    if versions.len() > 0 {
        let (before, last) = (versions.drop_last(), versions.last());
        assert(versions =~= before.push(last));
        the_copies_are_the_versions_that_the_hold_is_on(before, held, version);
        pushed_holds_both(before, last, version);
        pushed_holds_both(under(before, held), last, version);
    }
}

/// Two erases of the same units under two holds file a version under each hold that is on it.
pub proof fn a_version_under_two_holds_is_found_under_each<V>(
    versions: Seq<V>, first: spec_fn(V) -> bool, second: spec_fn(V) -> bool, version: V,
)
    requires versions.contains(version), first(version), second(version),
    ensures under(versions, first).contains(version), under(versions, second).contains(version),
{
    the_copies_are_the_versions_that_the_hold_is_on(versions, first, version);
    the_copies_are_the_versions_that_the_hold_is_on(versions, second, version);
}

/// The number of versions without a copy, which the receipt tells, does not fall below zero.
pub proof fn no_more_copies_than_versions<V>(versions: Seq<V>, held: spec_fn(V) -> bool)
    ensures under(versions, held).len() <= versions.len(),
    decreases versions.len(),
{
    if versions.len() > 0 { no_more_copies_than_versions(versions.drop_last(), held); }
}

/// A version that is captured once is copied once.
pub proof fn no_version_is_copied_twice<V>(versions: Seq<V>, held: spec_fn(V) -> bool)
    requires versions.no_duplicates(),
    ensures under(versions, held).no_duplicates(),
    decreases versions.len(),
{
    if versions.len() > 0 {
        let (before, last) = (versions.drop_last(), versions.last());
        assert forall|i: int, j: int| 0 <= i < before.len() && 0 <= j < before.len() && i != j implies before[i] != before[j] by {
            assert(versions[i] != versions[j]);
        }
        no_version_is_copied_twice(before, held);
        let kept = under(before, held);
        the_copies_are_the_versions_that_the_hold_is_on(before, held, last);
        if before.contains(last) {
            let at = choose|at: int| 0 <= at < before.len() && before[at] == last;
            assert(versions[at] != versions[versions.len() - 1]);
        }
        let longer = kept.push(last);
        assert forall|i: int, j: int| 0 <= i < longer.len() && 0 <= j < longer.len() && i != j implies longer[i] != longer[j] by {
            if i == kept.len() { assert(kept.contains(kept[j])); }
            else if j == kept.len() { assert(kept.contains(kept[i])); }
            else { assert(kept[i] != kept[j]); }
        }
    }
}

}
