//! Whether a filter on a grouping column answers alike for every value of a group, so that it keeps or drops a group whole.
//!
//! A group holds values that SQL equality puts together, and they can still differ: 0.0 and -0.0, one instant in two time
//! zones, one integer in two widths. Equality and a null test see no difference. An order sees one where text, keywords,
//! binary values and UUIDs mix: `é` as text lies after `a` as text, and `é` as a keyword lies before it, because values
//! of one kind compare as unsigned bytes and, in the order that a plain `<` reads, values of two kinds as signed bytes.
//! Verus area `group_filter` proves that the answer is right, and that each refusal has a filter that splits a group.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the equal values of a column can differ.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Kinds {
    /// They do not differ.
    Identical,
    /// They hold one place in every order.
    OneOrder,
    /// They can hold different places in an order.
    Mixed,
}

/// What a filter reads of a column.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reading {
    /// Whether it equals another value, or is null.
    Equality,
    /// Its place against another value.
    Order,
    /// Anything else, such as its text.
    Value,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn alike(reading: Reading, kinds: Kinds) -> bool {
    kinds is Identical || reading is Equality || (reading is Order && kinds is OneOrder)
}

} // verus!

/// Whether a filter that reads a column of these `kinds` so answers alike for the values of a group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alike(reading, kinds)))]
pub fn answers_alike(reading: Reading, kinds: Kinds) -> bool {
    match kinds {
        Kinds::Identical => true,
        Kinds::OneOrder => matches!(reading, Reading::Equality | Reading::Order),
        Kinds::Mixed => matches!(reading, Reading::Equality),
    }
}
