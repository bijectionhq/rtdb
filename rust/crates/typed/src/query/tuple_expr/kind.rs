//! The kinds of values that a comparison of the relation IR takes together.
//!
//! One table decides twice: at a row whether two values compare, and before any row whether a comparison of two columns can
//! fail. So a condition that is planned as safe fails for no row. The Verus area is `tuple_condition`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is known of the values that an expression can give.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Kind {
    /// Only null.
    Null,
    Bool,
    /// An integer or a decimal.
    Exact,
    Float,
    Utf8,
    Binary,
    Timestamp,
    Id,
    /// Any value, of a kind that is not known or that has no order.
    Open,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A value of the kind `held` is one that `known` allows. A column of each kind can hold a null.
pub open spec fn allows(known: Kind, held: Kind) -> bool { known is Open || held is Null || known == held }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    /// Whether every value of one kind compares with every value of the other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (!(self is Open) && !(other is Open) && (self is Null || other is Null || self == other)),
    ))]
    pub const fn compares(self, other: Self) -> bool {
        match (self, other) {
            (Self::Open, _) | (_, Self::Open) => false,
            (Self::Null, _) | (_, Self::Null)
            | (Self::Bool, Self::Bool) | (Self::Exact, Self::Exact) | (Self::Float, Self::Float) | (Self::Utf8, Self::Utf8)
            | (Self::Binary, Self::Binary) | (Self::Timestamp, Self::Timestamp) | (Self::Id, Self::Id) => true,
            _ => false,
        }
    }

    /// What is known of a value that is of one kind or the other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|held: Kind| #[trigger] allows(self, held) ==> allows(out, held),
            forall|held: Kind| #[trigger] allows(other, held) ==> allows(out, held),
            out is Open ==> self is Open || other is Open || !(self is Null || other is Null || self == other),
    ))]
    pub const fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::Null, kind) => kind,
            (kind, Self::Null) => kind,
            _ => if self.compares(other) { self } else { Self::Open },
        }
    }

    /// Whether every value is true, false or unknown.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Null || self is Bool)))]
    pub const fn is_truth(self) -> bool { matches!(self, Self::Null | Self::Bool) }
}
