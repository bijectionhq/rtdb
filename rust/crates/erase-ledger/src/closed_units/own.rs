//! The answers that one write keeps for itself until it is decided.
//!
//! The common places ([`super::kept`]) are for whoever asks once. A write with more units to look up than there are places might
//! never find all of its answers there at once. So a write has answers of its own, which nobody takes away before it is decided,
//! and each round of it answers at least one unit that it still lacked. The write pays for them, and there are only so many. A
//! write that needs more of them can never be decided, and it hears that it has to be divided.
//!
//! An answer says whether an entry of the ledger through a position closed the unit. No entry ever changes, so an answer holds for
//! every run that ends there or before. That a unit is closed holds for every later run too.
//!
//! Verus area `closed_units`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many units one write looks up at most. A filter admits about one open unit in a hundred, so an honest write that needs
/// more of them names more than a million units.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MOST_OWN: usize = 16_384;

/// What a unit costs that a write looks up, with its share of both maps.
pub(crate) const OWN_BYTES: usize = 256;

/// An answer, and the last position that it speaks of.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Own {
    pub(crate) closed: bool,
    pub(crate) through: u64,
}

/// What comes after a refusal because of units that are not known.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// Read the pages of the units that are lacking.
    Read,
    /// They do not fit beside the answers that are kept. No repeat would change that.
    Divide,
    /// No page helps. The refusal stands.
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether `own` answers for runs that end at `through`.
pub(crate) open spec fn speaks(own: Option<Own>, through: u64) -> bool {
    own matches Some(own) && (own.closed || through <= own.through)
}

}

/// The answer for runs that end at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        speaks(own, through) ==> out == Some(own->Some_0.closed),
        !speaks(own, through) ==> out is None,
))]
pub(crate) fn find(own: Option<Own>, through: u64) -> Option<bool> {
    match own {
        Some(Own { closed, through: known }) if closed || through <= known => Some(closed),
        _ => None,
    }
}

/// What is kept of an answer beside an earlier one. Nothing is lost that either of them says.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == new || Some(out) == held,
        forall|through: u64| speaks(held, through) || speaks(Some(new), through) ==> #[trigger] speaks(Some(out), through),
))]
pub(crate) fn keep(held: Option<Own>, new: Own) -> Own {
    match held {
        Some(held) if held.closed || (!new.closed && new.through <= held.through) => held,
        _ => new,
    }
}

/// What a write does that keeps `held` answers and lacks `lacked` units.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Read <==> lacked > 0 && held + lacked <= MOST_OWN,
        out is Divide <==> held + lacked > MOST_OWN && lacked > 0,
))]
pub(crate) fn next(held: usize, lacked: usize) -> Next {
    if lacked == 0 {
        Next::Refuse
    } else if held <= MOST_OWN && lacked <= MOST_OWN - held {
        Next::Read
    } else {
        Next::Divide
    }
}

/// Whether a write that keeps `held` answers may keep one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held + 1 <= MOST_OWN)))]
pub(crate) fn may_keep(held: usize) -> bool { held < MOST_OWN }

/// Whether a write that noted `lacked` units notes one more. One unit too many is enough to know that they are too many
/// ([`next`]), so the line ends there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (lacked <= MOST_OWN)))]
pub(crate) fn may_note(lacked: usize) -> bool { lacked <= MOST_OWN }

/// Whether the write is ordered again after `learnt` of its units were answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (learnt > 0)))]
pub(crate) fn goes_on(learnt: usize) -> bool { learnt > 0 }

/// Fold one run into the outstanding lookup. A hit decides immediately.
/// A miss can establish an open unit only if every prior answer was known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(true)) <==> (answer == Some(true)),
    (out == Some(false)) <==> (!waits && answer == Some(false)),
    out is None <==> (answer is None || (waits && answer == Some(false))),
))]
pub(crate) fn include_answer(waits: bool, answer: Option<bool>) -> Option<bool> {
    match answer {
        Some(true) => Some(true),
        Some(false) if !waits => Some(false),
        Some(false) | None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_hit_can_decide_after_an_unanswered_run() {
        assert_eq!(include_answer(false, None), None);
        assert_eq!(include_answer(true, Some(false)), None);
        assert_eq!(include_answer(true, Some(true)), Some(true));
        assert_eq!(include_answer(false, Some(false)), Some(false));
    }

    /// Unrun.
    #[test]
    fn an_answer_holds_for_the_runs_that_end_before_it_and_a_closed_unit_for_ever() {
        let (open, closed) = (Own { closed: false, through: 5 }, Own { closed: true, through: 5 });
        assert_eq!([4, 5, 6].map(|through| find(Some(open), through)), [Some(false), Some(false), None]);
        assert_eq!([4, 5, 6].map(|through| find(Some(closed), through)), [Some(true); 3]);
        assert_eq!(find(None, 0), None);
        let later = Own { closed: false, through: 9 };
        assert_eq!([keep(None, open), keep(Some(open), later), keep(Some(later), open)], [open, later, later]);
        assert_eq!([keep(Some(closed), later), keep(Some(later), closed)], [closed, closed]);
    }

    /// Unrun.
    #[test]
    fn a_write_with_too_many_units_is_told_to_divide() {
        assert_eq!([next(0, 0), next(0, MOST_OWN), next(1, MOST_OWN), next(MOST_OWN, 1), next(usize::MAX, 1)],
            [Next::Refuse, Next::Read, Next::Divide, Next::Divide, Next::Divide]);
    }
}
