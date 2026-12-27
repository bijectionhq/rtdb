//! Which birth may reserve a name of the cell, and what happens to the generation of the name.
//! Verus area `name_create`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the binding of the name says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Held {
    /// The name was never bound.
    Unknown,
    /// A disposal left the name, and its generation.
    Vacant,
    /// A birth reserved it.
    Claimed,
    /// A birth reserved it from the database that has it. `lost` says that the birth continues a lost database.
    Replacing { lost: bool },
    Bound,
}

/// The generation of the name in the binding that a birth writes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Generation { First, Same, Next }

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Create {
    /// The binding is that of this birth already.
    Keep,
    Write(Generation),
    Taken,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a birth, and no born database, has the name.
pub(crate) open spec fn reserved(held: Held) -> bool {
    held is Claimed || held is Replacing
}

}

/// Judges the birth of one database over the binding that stands.
///
/// `own` says that the binding names this database, and `here` that it names this pool. `settled` says of this database that its
/// route holds this pool now, and of another one that it ended and no name serves it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Create::Write(Generation::First) <==> held is Unknown,
    out == Create::Write(Generation::Same) <==> own && reserved(held) && !here && settled,
    out is Keep <==> own && (held is Bound || (reserved(held) && here)),
    !own && !(held is Unknown) && !(held is Vacant) ==> out == (
        if settled && held != (Held::Replacing { lost: true }) { Create::Write(Generation::Next) } else { Create::Taken }),
    held is Vacant ==> out == Create::Write(Generation::Next),
))]
pub(crate) fn create_over(held: Held, own: bool, here: bool, settled: bool) -> Create {
    match held {
        Held::Unknown => Create::Write(Generation::First),
        Held::Vacant => Create::Write(Generation::Next),
        Held::Bound => if own {
            Create::Keep
        } else if settled {
            Create::Write(Generation::Next)
        } else {
            Create::Taken
        },
        Held::Claimed | Held::Replacing { .. } => if own {
            if here {
                Create::Keep
            } else if settled {
                Create::Write(Generation::Same)
            } else {
                Create::Taken
            }
        } else if settled && !matches!(held, Held::Replacing { lost: true }) {
            Create::Write(Generation::Next)
        } else {
            Create::Taken
        },
    }
}
