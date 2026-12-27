//! The integer nearest to a number that lies between two, as an SQL cast to an integer type takes it.
//!
//! The caller splits the size of the number into its whole part and the rest, and says where the rest lies against a
//! half. [`takes_next`] answers whether the integer above the whole part is the nearest one. At a half two integers are
//! equally near, and [`Tie`] says which one it is: the even one for `REAL` and `DOUBLE`, the one further from zero for
//! `DECIMAL`. Lean `RTDB.Query.Arithmetic` proves that the chosen integer is nearest (`the_chosen_integer_is_nearest`).
//! Verus area `nearest_integer` checks the code and proves the same law of the contract.

#![allow(unexpected_cfgs)]

use crate::truth::Order;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which of two equally near integers is taken.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Tie {
    /// The even one.
    Even,
    /// The one further from zero.
    Away,
}

/// Whether the integer above the whole part is taken, where `rest` is the order of the rest against a half and `odd` says
/// that the whole part is odd.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rest is Greater || (rest is Equal && (tie is Away || odd))),
))]
// lean-link: nearest_integer = RTDB.Query.Arithmetic.takesNext
pub fn takes_next(rest: Order, tie: Tie, odd: bool) -> bool {
    match rest {
        Order::Less => false,
        Order::Equal => match tie {
            Tie::Even => odd,
            Tie::Away => true,
        },
        Order::Greater => true,
    }
}
