//! Which edits of reactions one commit may make, and what an edit has to agree with in its enrollment.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one edit does with its enrollment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Does {
    /// Enrolls, withdraws or repartitions.
    Registers,
    Advances,
    /// Edits the lanes of a place. `again` says that the batch did that already.
    Lanes { again: bool },
}

/// What a commit does with an enrollment that is there already, or isn't.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Repartition {
    Moves,
    NotKeyed,
    /// The request names another layout than the one that stands.
    Stale,
    /// The count is the same, or the commit is no later than the layout.
    Unchanged,
}

/// What an advance gives up.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Given {
    /// The loss of the whole enrollment to an erase.
    pub(super) whole: bool,
    pub(super) through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the batch did with an enrollment before.
pub(super) open spec fn goes(does: Does, registered: bool, advanced: bool) -> bool {
    match does {
        Does::Registers => !registered && !advanced,
        Does::Advances => !registered,
        Does::Lanes { again } => !registered && !again,
    }
}

/// Whichever comes first, a commit doesn't register an enrollment and advance it.
pub(super) proof fn no_order_joins_them(does: Does)
    ensures
        !goes(Does::Registers, false, true),
        !(does is Registers) ==> !goes(does, true, false),
{
}

pub(super) open spec fn ascending(hashes: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < hashes.len() ==> #[trigger] hashes[i] <= #[trigger] hashes[j]
}

}

/// Whether a commit may make the edit, after what it did with the same enrollment before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goes(does, registered, advanced)))]
pub(super) fn may_edit(does: Does, registered: bool, advanced: bool) -> bool {
    match does {
        Does::Registers => !registered && !advanced,
        Does::Advances => !registered,
        Does::Lanes { again } => !registered && !again,
    }
}

/// Whether a quota has room for one more enrollment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owner < most_of_owner && database < most_of_database)))]
pub(super) fn has_room(owner: u32, database: u32, most_of_owner: u32, most_of_database: u32) -> bool {
    owner < most_of_owner && database < most_of_database
}

/// Whether the layout of an enrollment fits it: a keyed one has a layout, from no earlier than the enrollment, and no other has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (keyed == (layout is Some) && (layout matches Some(generation) ==> generation != 0 && enrolled_at <= generation)),
))]
pub(super) fn layout_fits(keyed: bool, layout: Option<u64>, enrolled_at: u64) -> bool {
    match layout {
        Some(generation) => keyed && generation != 0 && enrolled_at <= generation,
        None => !keyed,
    }
}

/// What a repartition at `at` does with a layout that stands at `layout`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Repartition::Moves => keyed && layout == Some(expected) && !same_count && expected < at,
    Repartition::NotKeyed => !keyed,
    Repartition::Stale => keyed && layout != Some(expected),
    Repartition::Unchanged => keyed && layout == Some(expected) && (same_count || at <= expected),
}))]
pub(super) fn repartition(keyed: bool, layout: Option<u64>, expected: u64, same_count: bool, at: u64) -> Repartition {
    if !keyed { return Repartition::NotKeyed; }
    match layout {
        Some(generation) if generation == expected => {
            if same_count || at <= expected { Repartition::Unchanged } else { Repartition::Moves }
        }
        _ => Repartition::Stale,
    }
}

/// Whether a cursor lies in its enrollment: it is no earlier, and it names a place that the enrollment selects, or the whole
/// enrollment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (enrolled_at <= through && (whole || selected))))]
pub(super) fn lies_within(through: u64, enrolled_at: u64, whole: bool, selected: bool) -> bool {
    enrolled_at <= through && (whole || selected)
}

/// Whether an advance through `through` can give that up: no more than it covers, and for a whole enrollment exactly it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (given matches Some(given) ==> given.through <= through && (given.whole ==> given.through == through)),
))]
pub(super) fn may_give_up(given: Option<Given>, through: u64) -> bool {
    match given {
        Some(given) => if given.whole { given.through == through } else { given.through <= through },
        None => true,
    }
}

/// Whether a commit at `at` may consume a cursor: for an event, through a position before the commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (names_event && through < at)))]
pub(super) fn may_consume(names_event: bool, through: u64, at: u64) -> bool { names_event && through < at }

/// Whether an enrollment may end. One that still owes work ends only where the withdrawal gives it up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owes ==> gives_up)))]
pub(super) fn may_withdraw(owes: bool, gives_up: bool) -> bool { !owes || gives_up }

/// Goes from `next` to the first hash that is not below `start`, and says whether it lies before `end`. The hashes before it
/// are below `start`, so an interest that starts there or later needs none of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(hashes@), next <= hashes@.len(),
    ensures
        next <= out.0 <= hashes@.len(),
        forall|i: int| next <= i < out.0 ==> #[trigger] hashes@[i] < start,
        out.1 == (exists|i: int| next <= i < hashes@.len() && start <= #[trigger] hashes@[i] && hashes@[i] < end),
))]
pub(super) fn first_within(hashes: &[u32], next: usize, start: u32, end: u64) -> (usize, bool) {
    let mut at = next;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= at <= hashes@.len(),
            forall|i: int| next <= i < at ==> #[trigger] hashes@[i] < start,
        decreases hashes@.len() - at,
    ))]
    while at < hashes.len() && hashes[at] < start {
        at += 1;
    }
    let met = at < hashes.len() && (hashes[at] as u64) < end;
    #[cfg(verus_keep_ghost)]
    proof! {
        if met {
            assert(start <= hashes@[at as int] && hashes@[at as int] < end);
        } else {
            assert forall|i: int| next <= i < hashes@.len() && start <= #[trigger] hashes@[i] implies hashes@[i] >= end by {
                assert(at <= i);
                assert(hashes@[at as int] <= hashes@[i]);
            }
        }
    }
    (at, met)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_commit_registers_an_enrollment_or_advances_it() {
        assert!(may_edit(Does::Registers, false, false) && !may_edit(Does::Registers, true, false));
        assert!(!may_edit(Does::Registers, false, true) && !may_edit(Does::Advances, true, false));
        assert!(may_edit(Does::Advances, false, true) && !may_edit(Does::Lanes { again: true }, false, true));
    }

    /// Unrun.
    #[test]
    fn a_repartition_names_the_layout_that_stands_and_changes_it() {
        assert_eq!(repartition(true, Some(4), 4, false, 9), Repartition::Moves);
        assert_eq!(repartition(true, Some(5), 4, false, 9), Repartition::Stale);
        assert_eq!(repartition(true, Some(4), 4, true, 9), Repartition::Unchanged);
        assert_eq!(repartition(false, None, 4, false, 9), Repartition::NotKeyed);
        assert!(layout_fits(true, Some(4), 4) && !layout_fits(true, Some(3), 4) && !layout_fits(true, None, 4) && layout_fits(false, None, 4));
    }

    /// Unrun.
    #[test]
    fn the_loss_of_an_enrollment_is_given_up_exactly() {
        let given = |whole, through| Some(Given { whole, through });
        assert!(may_give_up(given(false, 3), 5) && may_give_up(given(true, 5), 5) && may_give_up(None, 5));
        assert!(!may_give_up(given(true, 3), 5) && !may_give_up(given(false, 6), 5));
    }

    /// Unrun.
    #[test]
    fn an_interest_meets_the_hashes_of_its_range() {
        let hashes = [2, 5, 5, 9];
        assert_eq!(first_within(&hashes, 0, 3, 6), (1, true));
        assert_eq!(first_within(&hashes, 1, 6, 9), (3, false));
        assert_eq!(first_within(&hashes, 3, 9, 1 << 32), (3, true));
        assert_eq!(first_within(&hashes, 3, 10, 1 << 32), (4, false));
    }
}
