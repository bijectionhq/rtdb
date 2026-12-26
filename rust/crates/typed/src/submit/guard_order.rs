//! Where a guard stands in the order that a refusal counts in: the common guards and those of the condition first, then the
//! observations of the first arm, then those of the other one.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The part of the order that an index falls in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Part {
    /// Before an arm is selected.
    Selection,
    Primary,
    Alternative,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Where the part begins.
pub(super) open spec fn begins(part: Part, selection: int, primary: int) -> int {
    match part { Part::Selection => 0, Part::Primary => selection, Part::Alternative => selection + primary }
}

}

/// Where the guards of `part` begin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if begins(part, selection as int, primary as int) <= usize::MAX {
            begins(part, selection as int, primary as int)
        } else { usize::MAX as int },
))]
pub(super) fn start(part: Part, selection: usize, primary: usize) -> usize {
    match part {
        Part::Selection => 0,
        Part::Primary => selection,
        Part::Alternative => selection.saturating_add(primary),
    }
}

/// The part that the guard at `index` is in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    begins(out, selection as int, primary as int) <= index,
    out is Selection <==> index < selection,
    out is Primary <==> selection <= index < selection + primary,
    out is Alternative <==> selection + primary <= index,
))]
pub(super) fn part_of(index: usize, selection: usize, primary: usize) -> Part {
    if index < selection {
        Part::Selection
    } else if index - selection < primary {
        Part::Primary
    } else {
        Part::Alternative
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn each_index_is_in_the_part_that_begins_last_before_it() {
        assert_eq!([0, 1, 2, 3, 4].map(|index| part_of(index, 2, 1)),
            [Part::Selection, Part::Selection, Part::Primary, Part::Alternative, Part::Alternative]);
        assert_eq!([Part::Selection, Part::Primary, Part::Alternative].map(|part| start(part, 2, 1)), [0, 2, 3]);
        assert_eq!(part_of(0, 0, 0), Part::Alternative);
    }

    #[test]
    fn a_saturated_alternative_offset_does_not_steal_a_primary_guard() {
        assert_eq!(start(Part::Alternative, usize::MAX, 1), usize::MAX);
        assert_eq!(part_of(usize::MAX, usize::MAX, 1), Part::Primary);
        assert_eq!(part_of(usize::MAX, usize::MAX, 0), Part::Alternative);
        assert_eq!(start(Part::Primary, 3, usize::MAX), 3);
    }
}
