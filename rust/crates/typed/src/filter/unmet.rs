//! Whether any row can meet a condition.
//!
//! A guard over the absence of rows always holds where no row can meet its condition, so its caller claims nothing. Such a
//! guard is refused. The Verus area is `unmet_condition`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One conjunct of a condition, by what a row can hold for it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Conjunct {
    /// It asks for a null, and whether the column holds one.
    Null(bool),
    /// It names keys, and whether a row can have one of them.
    Key(bool),
    /// A program computes its operand, and a match of nothing can be what it means.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No row meets the conjunct.
pub open spec fn unmeetable(conjunct: Conjunct) -> bool { conjunct == Conjunct::Null(false) || conjunct == Conjunct::Key(false) }

/// The conjunct is refused. A program selects nothing on purpose by a null test beside its negation, so a null test counts
/// only as the whole condition.
pub open spec fn refused(conjunct: Conjunct, alone: bool) -> bool {
    conjunct == Conjunct::Key(false) || alone && conjunct == Conjunct::Null(false)
}

}

/// Whether a row can have a key of `len` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (1 <= len <= most)))]
pub fn is_key(len: usize, most: usize) -> bool { 1 <= len && len <= most }

/// The first conjunct that is refused. `alone` says that the condition is one test.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    None => forall|i: int| 0 <= i < conjuncts@.len() ==> !refused(#[trigger] conjuncts@[i], alone),
    Some(at) => {
        &&& at < conjuncts@.len()
        &&& refused(conjuncts@[at as int], alone)
        &&& forall|i: int| 0 <= i < at ==> !refused(#[trigger] conjuncts@[i], alone)
    },
}))]
pub fn first_refused(conjuncts: &[Conjunct], alone: bool) -> Option<usize> {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= conjuncts@.len(),
            forall|i: int| 0 <= i < next ==> !refused(#[trigger] conjuncts@[i], alone),
        decreases conjuncts@.len() - next,
    ))]
    while next < conjuncts.len() {
        let refuses = match conjuncts[next] {
            Conjunct::Key(held) => !held,
            Conjunct::Null(held) => alone && !held,
            Conjunct::Other => false,
        };
        if refuses { return Some(next); }
        next += 1;
    }
    None
}
