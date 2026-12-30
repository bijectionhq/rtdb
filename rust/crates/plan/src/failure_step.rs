//! Whether an operator has a value for every row, from what is known of its operands.
//!
//! A rule moves a test only where the test fails for no row, and an expression fails for none where none of its operators
//! does. [`Asks`] says what an operator asks of its operands, [`Operand`] what the plan knows of one, and [`never_fails`]
//! decides one operator. [`may_fail`] is what the evaluator refuses, as `rtdb_eval` and the kernels do: that they refuse no
//! more is by reading. `can_fail::infallible` walks the expression with it. Verus area `failure_step` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is known of the value that an operand has for a row. Each field may be false where that is not known, and `open`
/// may be true.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Operand {
    /// It has a value for every row.
    pub answers: bool,
    /// Its type does not say what it holds, as that of a parameter does not.
    pub open: bool,
    /// Its type is a truth value or NULL.
    pub truth: bool,
    pub text: bool,
    /// Its type holds no interval, at any depth.
    pub no_interval: bool,
}

/// What an operator asks of its operands.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Asks {
    /// Nothing: it has no operand and always a value.
    Nothing,
    /// Any value.
    Values,
    /// Truth values.
    Truths,
    Texts,
    /// That the first one compares with each other one.
    Comparison,
    /// That the first one compares with two bounds, and they with each other.
    Bounds,
    /// A cast. `total` says that the table of casts has a value for each value of the planned type.
    Cast { total: bool },
    /// More than is said here.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

pub ghost enum Class { Absent, Truth, Text, Interval, Other }

/// What an operand gave for a row. A value is `planned` where it is one of the operand's planned type.
pub ghost enum Got {
    Failed,
    Value { class: Class, planned: bool },
}

pub open spec fn describes(operand: Operand, got: Got) -> bool {
    match got {
        Got::Failed => !operand.answers,
        Got::Value { class, planned } => !operand.open ==> {
            &&& planned
            &&& operand.truth ==> class is Absent || class is Truth
            &&& operand.text ==> class is Absent || class is Text
            &&& operand.no_interval ==> !(class is Interval)
        },
    }
}

/// Whether the operator can refuse the row for what this operand gave.
pub open spec fn refuses(asks: Asks, got: Got) -> bool {
    match asks {
        Asks::Nothing => false,
        Asks::Values | Asks::Comparison | Asks::Bounds => got is Failed,
        Asks::Truths => !(got matches Got::Value { class, .. } && (class is Absent || class is Truth)),
        Asks::Texts => !(got matches Got::Value { class, .. } && (class is Absent || class is Text)),
        Asks::Cast { total } => !(total && (got matches Got::Value { planned, .. } && planned)),
        Asks::Unknown => true,
    }
}

/// Two intervals of different kinds have no order.
pub open spec fn incomparable(first: Got, other: Got) -> bool {
    &&& first matches Got::Value { class, .. } && class is Interval
    &&& other matches Got::Value { class, .. } && class is Interval
}

/// Whether the operator can fail for a row whose operands gave `gots`. AND, OR, IN and BETWEEN can still have a value where
/// one of them failed, so this is more than what fails.
///
/// Two refusals of the evaluator are not named here. A time outside the calendar is refused where it enters, so no operand has
/// one. Two sets are compared by IS DISTINCT FROM only where one side is closed, which `no_interval` leaves out.
pub open spec fn may_fail(asks: Asks, gots: Seq<Got>) -> bool {
    ||| asks is Unknown
    ||| exists|at: int| 0 <= at < gots.len() && refuses(asks, #[trigger] gots[at])
    ||| (asks is Comparison || asks is Bounds)
        && exists|at: int| 0 < at < gots.len() && incomparable(gots[0], #[trigger] gots[at])
    ||| asks is Bounds && gots.len() > 2 && incomparable(gots[1], gots[2])
}

pub open spec fn all_described(operands: Seq<Operand>, gots: Seq<Got>) -> bool {
    &&& gots.len() == operands.len()
    &&& forall|at: int| 0 <= at < operands.len() ==> #[trigger] describes(operands[at], gots[at])
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out ==> forall|got: Got| #[trigger] describes(operand, got) ==> !refuses(asks, got),
))]
fn accepted(asks: Asks, operand: Operand) -> bool {
    match asks {
        Asks::Nothing => true,
        Asks::Values | Asks::Comparison | Asks::Bounds => operand.answers,
        Asks::Truths => operand.answers && operand.truth && !operand.open,
        Asks::Texts => operand.answers && operand.text && !operand.open,
        Asks::Cast { total } => total && operand.answers && !operand.open,
        Asks::Unknown => false,
    }
}

/// Whether two operands compare for every row. A type without an interval rules one out only where it says what it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out ==> forall|one: Got, two: Got| #[trigger] describes(first, one) && #[trigger] describes(other, two)
        ==> !incomparable(one, two),
))]
fn comparable(first: Operand, other: Operand) -> bool {
    first.no_interval && other.no_interval && !(first.open && other.open)
}

/// An unknown binary operation cannot be certified by the types of its children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(asks is Unknown) ==> call_requires(check, (asks,)),
    ensures
        asks is Unknown ==> !out,
        !(asks is Unknown) ==> call_ensures(check, (asks,), out),
))]
pub(crate) fn binary_step<F: FnOnce(Asks) -> bool>(asks: Asks, check: F) -> bool {
    !matches!(asks, Asks::Unknown) && check(asks)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unknown_binary_demand_skips_both_operands() {
    assert!(!binary_step(Asks::Unknown, |_| panic!()));
    assert!(binary_step(Asks::Comparison, |asks| matches!(asks, Asks::Comparison)));
    assert!(!binary_step(Asks::Truths, |_| false));
}

/// Whether the operator has a value for every row whose operands are as `operands` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out ==> forall|gots: Seq<Got>| #[trigger] all_described(operands@, gots) ==> !may_fail(asks, gots),
))]
pub fn never_fails(asks: Asks, operands: &[Operand]) -> bool {
    let compares = match asks {
        Asks::Comparison | Asks::Bounds => true,
        _ => false,
    };
    let bounds = match asks {
        Asks::Bounds => true,
        Asks::Unknown => return false,
        _ => false,
    };
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= operands@.len(),
            compares == (asks is Comparison || asks is Bounds),
            forall|i: int, got: Got| 0 <= i < at && #[trigger] describes(operands@[i], got) ==> !refuses(asks, got),
            compares ==> forall|i: int, one: Got, two: Got| 0 < i < at && #[trigger] describes(operands@[0], one)
                && #[trigger] describes(operands@[i], two) ==> !incomparable(one, two),
        decreases operands@.len() - at,
    ))]
    while at < operands.len() {
        if !accepted(asks, operands[at]) { return false; }
        if compares && at > 0 && !comparable(operands[0], operands[at]) { return false; }
        at += 1;
    }
    if bounds && operands.len() > 2 && !comparable(operands[1], operands[2]) { return false; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|gots: Seq<Got>| #[trigger] all_described(operands@, gots) implies !may_fail(asks, gots) by {
            assert forall|i: int| 0 <= i < gots.len() implies !refuses(asks, #[trigger] gots[i]) by {
                assert(describes(operands@[i], gots[i]));
            }
            if compares {
                assert forall|i: int| 0 < i < gots.len() implies !incomparable(gots[0], #[trigger] gots[i]) by {
                    assert(describes(operands@[0], gots[0]));
                    assert(describes(operands@[i], gots[i]));
                }
            }
            if bounds && gots.len() > 2 {
                assert(describes(operands@[1], gots[1]));
                assert(describes(operands@[2], gots[2]));
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    const NUMBER: Operand = Operand { answers: true, open: false, truth: false, text: false, no_interval: true };
    const PARAMETER: Operand = Operand { open: true, ..NUMBER };
    const TRUTH: Operand = Operand { truth: true, ..NUMBER };

    #[test]
    fn an_operator_fails_for_no_row_where_its_operands_are_what_it_asks() {
        assert!(never_fails(Asks::Truths, &[TRUTH, TRUTH]) && !never_fails(Asks::Truths, &[TRUTH, NUMBER]));
        assert!(!never_fails(Asks::Truths, &[Operand { open: true, ..TRUTH }]));
        assert!(never_fails(Asks::Comparison, &[NUMBER, PARAMETER]) && !never_fails(Asks::Comparison, &[PARAMETER, PARAMETER]));
        assert!(never_fails(Asks::Comparison, &[NUMBER, PARAMETER, PARAMETER]) && !never_fails(Asks::Bounds, &[NUMBER, PARAMETER, PARAMETER]));
        assert!(!never_fails(Asks::Comparison, &[NUMBER, Operand { no_interval: false, ..NUMBER }]));
        assert!(never_fails(Asks::Cast { total: true }, &[NUMBER]) && !never_fails(Asks::Cast { total: true }, &[PARAMETER]));
        assert!(!never_fails(Asks::Values, &[Operand { answers: false, ..NUMBER }]) && !never_fails(Asks::Unknown, &[]));
    }
}
