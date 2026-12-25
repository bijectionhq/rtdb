//! SQL's three-valued truth, decided once for the row path and the word-parallel path.
//!
//! `None` is unknown. A predicate keeps a row exactly when its truth is `Some(true)`.
//! Conjunction is the minimum and disjunction the maximum of `false < unknown < true`,
//! and negation reflects that order (Lean `RTDB.Query.Relational`, which shows these are the strong Kleene connectives).
//!
//! The word functions decide 64 rows at once.
//! A row is known when its bit in `known` is set, and is then true when its bit in `value` is set.
//! Every word they return keeps `value` inside `known`.
//! Each row of a result is the scalar connective of the same row of the operands (Verus area `three_valued`).
//!
//! A comparison is unknown when an operand is absent and otherwise reads the order of its operands (`compared`,
//! Lean `Relational.decided`). Equality is the order's equality, so a NaN equals a NaN.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A test that turns a truth into a known one: `IS TRUE`, `IS FALSE`, `IS UNKNOWN` and `IS NOT UNKNOWN`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Definite {
    IsTrue,
    IsFalse,
    IsUnknown,
    IsKnown,
}

/// Where the left operand of a comparison lies against the right one: `std::cmp::Ordering`, in a type Verus reads.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Order {
    Less,
    Equal,
    Greater,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl From<std::cmp::Ordering> for Order {
    fn from(order: std::cmp::Ordering) -> Self {
        crate::native_order::read(order)
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl From<Order> for std::cmp::Ordering {
    fn from(order: Order) -> Self {
        crate::native_order::native(order)
    }
}

/// A comparison operator: `=`, `<>`, `<`, `<=`, `>` and `>=`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Relation {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

/// How two keys compare when either is absent, at every depth inside a list or struct. Present keys compare by SQL
/// equality in both.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NullEquality {
    /// SQL equality, unknown beside a NULL: join keys.
    Unknown,
    /// Membership of one group: NULL equals NULL, and a zoned timestamp equals neither a date nor a local timestamp.
    Grouped,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The equality of two keys when either is absent: `None` when both are present and compare by value.
// lean-link: three_valued
pub open spec fn absent_rule(nulls: NullEquality, left_absent: bool, right_absent: bool) -> Option<Option<bool>> {
    if !left_absent && !right_absent {
        None
    } else {
        match nulls {
            NullEquality::Unknown => Some(None),
            _ => Some(Some(left_absent && right_absent)),
        }
    }
}

/// Whether an order between the operands satisfies the comparison.
// lean-link: three_valued
// lean-link: ordered_postings
pub open spec fn holds(relation: Relation, order: Order) -> bool {
    match order {
        Order::Less => match relation {
            Relation::NotEq => true,
            Relation::Lt => true,
            Relation::LtEq => true,
            _ => false,
        },
        Order::Equal => match relation {
            Relation::Eq => true,
            Relation::LtEq => true,
            Relation::GtEq => true,
            _ => false,
        },
        Order::Greater => match relation {
            Relation::NotEq => true,
            Relation::Gt => true,
            Relation::GtEq => true,
            _ => false,
        },
    }
}

/// A comparison decided from the order of its operands, which is absent when either operand is.
// lean-link: three_valued
pub open spec fn comparison(relation: Relation, order: Option<Order>) -> Option<bool> {
    match order {
        Some(order) => Some(holds(relation, order)),
        None => None,
    }
}

/// The truth order: false below unknown below true.
// lean-link: three_valued
pub open spec fn rank(truth: Option<bool>) -> int {
    match truth {
        Some(held) => if held { 2 } else { 0 },
        None => 1,
    }
}

/// The meet of the truth order.
// lean-link: three_valued
pub open spec fn conjunction(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    if rank(left) <= rank(right) { left } else { right }
}

/// The join of the truth order.
// lean-link: three_valued
pub open spec fn disjunction(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    if rank(right) <= rank(left) { left } else { right }
}

/// The reflection of the truth order.
// lean-link: three_valued
pub open spec fn negation(truth: Option<bool>) -> Option<bool> {
    match truth {
        Some(held) => Some(!held),
        None => None,
    }
}

/// Whether the left operand alone decides `AND` (`conjunctive`) or `OR`: false absorbs a conjunction and true a
/// disjunction.
// lean-link: three_valued
pub open spec fn absorbing(conjunctive: bool, left: Option<bool>) -> bool {
    match left {
        Some(held) => held != conjunctive,
        None => false,
    }
}

/// `AND` (`conjunctive`) or `OR` of two operands that can fail for a row (`None`). An operand that decides alone decides also
/// where the other one fails, else a failure fails the row (Lean `Query.Failures.both`).
pub open spec fn connective(conjunctive: bool, left: Option<Option<bool>>, right: Option<Option<bool>>) -> Option<Option<bool>> {
    match left {
        Some(held) => match right {
            Some(other) => Some(if conjunctive { conjunction(held, other) } else { disjunction(held, other) }),
            None => if absorbing(conjunctive, held) { left } else { None },
        },
        None => match right {
            Some(held) => if absorbing(conjunctive, held) { right } else { None },
            None => None,
        },
    }
}

/// What an operand gave for its row, of which a failure is no truth value.
pub open spec fn truth_read<E>(read: Result<Option<bool>, E>) -> Option<Option<bool>> {
    match read {
        Ok(truth) => Some(truth),
        Err(_) => None,
    }
}

/// `a AND b AND …` (`conjunctive`) or `a OR b OR …` as it is written, over operands that can fail. `x IN (…)` is the OR of its
/// equalities, and `x BETWEEN low AND high` the AND of its two comparisons (Lean `Query.Failures.anyOf`, `allOf`).
pub open spec fn chained(conjunctive: bool, operands: Seq<Option<Option<bool>>>) -> Option<Option<bool>>
    decreases operands.len(),
{
    if operands.len() == 0 {
        Some(Some(conjunctive))
    } else {
        connective(conjunctive, chained(conjunctive, operands.drop_last()), operands.last())
    }
}

/// Whether a predicate keeps its row: only where it is true, never where it is unknown.
// lean-link: three_valued = RTDB.Query.Relational.admits
pub open spec fn admitted(truth: Option<bool>) -> bool {
    match truth {
        Some(held) => held,
        None => false,
    }
}

pub open spec fn passes(test: Definite, truth: Option<bool>) -> bool {
    match test {
        Definite::IsTrue => truth == Some(true),
        Definite::IsFalse => truth == Some(false),
        Definite::IsUnknown => truth == None::<bool>,
        Definite::IsKnown => truth != None::<bool>,
    }
}

/// `x IN (values)` over a non-empty list, from whether `x` is present, whether it equals a present value
/// (`matched`) and whether a value is absent (Lean `Relational.membership`, `within_membership`).
// lean-link: three_valued = RTDB.Query.Relational.membership
pub open spec fn membership(absent: bool, present: bool, matched: bool) -> Option<bool> {
    if !present {
        None
    } else if matched {
        Some(true)
    } else if absent {
        None
    } else {
        Some(false)
    }
}

/// The truth of row `row` in a pair of words.
pub open spec fn lane(value: u64, known: u64, row: u64) -> Option<bool> {
    if (known >> row) & 1 == 1 { Some((value >> row) & 1 == 1) } else { None }
}

pub open spec fn canonical(value: u64, known: u64) -> bool {
    value & !known == 0
}

}

#[cfg(verus_keep_ghost)]
verus! {

/// Once the operands read so far decide a chain, the ones behind them change nothing, also those that fail.
pub proof fn a_decided_chain_stays(conjunctive: bool, operands: Seq<Option<Option<bool>>>, read: int)
    requires
        0 <= read <= operands.len(),
        chained(conjunctive, operands.take(read)) matches Some(held) && absorbing(conjunctive, held),
    ensures chained(conjunctive, operands) == chained(conjunctive, operands.take(read)),
    decreases operands.len(),
{
    if read == operands.len() {
        assert(operands.take(read) =~= operands);
    } else {
        assert(operands.drop_last().take(read) =~= operands.take(read));
        a_decided_chain_stays(conjunctive, operands.drop_last(), read);
    }
}

/// A chain of one operand is that operand, and one of two is their connective.
pub proof fn a_short_chain(conjunctive: bool, first: Option<Option<bool>>, second: Option<Option<bool>>)
    ensures
        chained(conjunctive, seq![first]) == first,
        chained(conjunctive, seq![first, second]) == connective(conjunctive, first, second),
{
    let none = Seq::<Option<Option<bool>>>::empty();
    assert(seq![first].drop_last() =~= none);
    assert(seq![first, second].drop_last() =~= seq![first]);
    assert(chained(conjunctive, none) == Some(Some(conjunctive)));
    assert(chained(conjunctive, seq![first]) == connective(conjunctive, chained(conjunctive, none), first));
    assert(chained(conjunctive, seq![first, second]) == connective(conjunctive, chained(conjunctive, seq![first]), second));
}

}

/// `AND`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == conjunction(left, right),
))]
// lean-link: three_valued = RTDB.Query.Relational.conj
pub fn and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match left {
        Some(held) => if held { right } else { Some(false) },
        None => match right {
            Some(held) => if held { None } else { Some(false) },
            None => None,
        },
    }
}

/// `OR`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disjunction(left, right),
))]
// lean-link: three_valued = RTDB.Query.Relational.disj
pub fn or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match left {
        Some(held) => if held { Some(true) } else { right },
        None => match right {
            Some(held) => if held { Some(true) } else { None },
            None => None,
        },
    }
}

/// `NOT`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == negation(truth),
))]
// lean-link: three_valued = RTDB.Query.Relational.neg
pub fn not(truth: Option<bool>) -> Option<bool> {
    match truth {
        Some(held) => Some(!held),
        None => None,
    }
}

/// Whether the left operand alone decides `AND` (`conjunctive`) or `OR`, whatever the right one is (Lean
/// `Relational.absorbs`, `absorbs_iff`; link `link_absorbs`). Short-circuit evaluation (`joined`)
/// reads the right operand exactly when this is false.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == absorbing(conjunctive, left),
))]
// lean-link: three_valued = RTDB.Query.Relational.absorbs
pub fn absorbs(conjunctive: bool, left: Option<bool>) -> bool {
    matches!(left, Some(held) if held != conjunctive)
}

/// `AND` (`conjunctive`) or `OR` of one row whose operands can fail (`None`). The order of the operands decides nothing, and an
/// operand that absorbs decides whatever the other one does, so it need not be read. The row path (`joined`) and a page's
/// row that fails both answer through it. A page in which nothing fails answers through `and_words` and `or_words`, which are the same
/// connective of each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == connective(conjunctive, left, right),
        out == connective(conjunctive, right, left),
        (left matches Some(held) && absorbing(conjunctive, held)) ==> out == left,
))]
pub fn connected(conjunctive: bool, left: Option<Option<bool>>, right: Option<Option<bool>>) -> Option<Option<bool>> {
    match left {
        Some(held) => match right {
            Some(other) => Some(if conjunctive { and(held, other) } else { or(held, other) }),
            None => if absorbs(conjunctive, held) { left } else { None },
        },
        None => match right {
            Some(held) => if absorbs(conjunctive, held) { right } else { None },
            None => None,
        },
    }
}

/// The operands of a chain read so far (`read`) and the next one, which `next` reads only where they do not decide.
///
/// A failure of the row stays beside the truth value: it is let go where another operand decides, and else the first one is
/// the answer. AND, OR, `BETWEEN`, `IN` and the comparisons of a value with the rows of a subquery all go through here.
/// The outer error of `next` stops the query, whatever was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires next.requires(()),
    ensures
        ({
            let decided = (read matches Ok(held) && absorbing(conjunctive, held));
            match out {
                Ok(joined) => if decided {
                    joined == read
                } else {
                    exists|other: Result<Option<bool>, E>| #[trigger] next.ensures((), Ok(other))
                        && truth_read(joined) == connective(conjunctive, truth_read(read), truth_read(other))
                        && (joined matches Err(error) ==> error == (match read { Err(first) => first, Ok(_) => other->Err_0 }))
                },
                Err(stopped) => !decided && next.ensures((), Err(stopped)),
            }
        }),
))]
pub fn joined<E>(
    conjunctive: bool, read: Result<Option<bool>, E>, next: impl FnOnce() -> Result<Result<Option<bool>, E>, E>,
) -> Result<Result<Option<bool>, E>, E> {
    let left = match &read { Ok(truth) => Some(*truth), Err(_) => None };
    if let Some(truth) = left {
        if absorbs(conjunctive, truth) { return Ok(read); }
    }
    let other = match next() {
        Ok(other) => other,
        Err(stopped) => return Err(stopped),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(next.ensures((), Ok(other))); }
    let right = match &other { Ok(truth) => Some(*truth), Err(_) => None };
    Ok(match connected(conjunctive, left, right) {
        Some(truth) => Ok(truth),
        None => if read.is_err() { read } else { other },
    })
}

/// A definite test of one truth: `IS TRUE`, `IS FALSE`, `IS UNKNOWN`, `IS NOT UNKNOWN`. `IS TRUE` is the test a
/// predicate keeps its rows by (Lean `Relational.admits`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == passes(test, truth),
))]
pub fn tested(truth: Option<bool>, test: Definite) -> bool {
    match test {
        Definite::IsTrue => matches!(truth, Some(true)),
        Definite::IsFalse => matches!(truth, Some(false)),
        Definite::IsUnknown => truth.is_none(),
        Definite::IsKnown => truth.is_some(),
    }
}

/// The SQL conjunction of a sequence of truths, stopping at the first false (Lean `Relational.conjUntilFalse`, equal
/// to the whole conjunction `conjAll` by `conjUntilFalse_conjAll`, since false absorbs every later truth). Each step is
/// the verified `and`. An element is `None` when the caller cannot decide it; the fold then answers `None` if it reaches
/// that element, and the caller decides the whole another way. Nested list and float vector equality fold through it.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub fn conjoin(members: impl IntoIterator<Item = Option<Option<bool>>>) -> Option<Option<bool>> {
    let mut all = Some(true);
    for member in members {
        all = and(all, member?);
        if all == Some(false) {
            break;
        }
    }
    Some(all)
}

/// A comparison: unknown when an operand is absent (`order` is `None`), else whether the order satisfies it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == comparison(relation, order),
))]
// lean-link: three_valued = RTDB.Query.Relational.decided
pub fn compared(relation: Relation, order: Option<Order>) -> Option<bool> {
    let order = match order {
        Some(order) => order,
        None => return None,
    };
    Some(match order {
        Order::Less => matches!(relation, Relation::NotEq | Relation::Lt | Relation::LtEq),
        Order::Equal => matches!(relation, Relation::Eq | Relation::LtEq | Relation::GtEq),
        Order::Greater => matches!(relation, Relation::NotEq | Relation::Gt | Relation::GtEq),
    })
}

/// A comparison of 64 rows. A row is known when both its operands are present (`present`),
/// and is then true when its comparison holds (`held`). The rows of `held` that are not present are ignored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        canonical(out, present),
        forall|row: u64| row < 64 ==> #[trigger] lane(out, present, row) == lane(held, present, row),
))]
pub fn compared_words(held: u64, present: u64) -> u64 {
    let out = held & present;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: u64| row < 64 implies #[trigger] lane(out, present, row) == lane(held, present, row) by {
            assert((((held & present) >> row) & 1 == 1) == (((held >> row) & 1 == 1) && ((present >> row) & 1 == 1)))
                by (bit_vector);
        }
        assert((held & present) & !present == 0) by (bit_vector);
    }
    out
}

/// The equality of two keys when either is absent (Lean `Operators.absentEquality`).
/// `None` when both are present: they then compare by SQL equality.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == absent_rule(nulls, left_absent, right_absent),
))]
// lean-link: three_valued = RTDB.Query.Operators.absentEquality
pub fn absent_equality(nulls: NullEquality, left_absent: bool, right_absent: bool) -> Option<Option<bool>> {
    if !left_absent && !right_absent {
        return None;
    }
    Some(match nulls {
        NullEquality::Unknown => None,
        NullEquality::Grouped => Some(left_absent && right_absent),
    })
}

/// 64 rows of one truth: `(value, known)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        canonical(out.0, out.1),
        forall|row: u64| row < 64 ==> #[trigger] lane(out.0, out.1, row) == truth,
))]
pub fn constant_words(truth: Option<bool>) -> (u64, u64) {
    let out = match truth {
        Some(held) => if held { (!0u64, !0u64) } else { (0u64, !0u64) },
        None => (0u64, 0u64),
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: u64| row < 64 implies #[trigger] lane(out.0, out.1, row) == truth by {
            assert(((!0u64 >> row) & 1 == 1) && !((0u64 >> row) & 1 == 1)) by (bit_vector)
                requires row < 64;
        }
        assert(!0u64 & !(!0u64) == 0 && 0u64 & !(!0u64) == 0 && 0u64 & !0u64 == 0) by (bit_vector);
    }
    out
}

/// `x IN (values)` of 64 rows over a non-empty list: `(value, known)`.
/// A row is `present` when its `x` is, and `matched` when it equals a present value. `absent` says a value is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        canonical(out.0, out.1),
        forall|row: u64| row < 64 ==> #[trigger] lane(out.0, out.1, row)
            == membership(absent, (present >> row) & 1 == 1, (matched >> row) & 1 == 1),
))]
pub fn within_words(matched: u64, present: u64, absent: bool) -> (u64, u64) {
    let value = matched & present;
    let known = if absent { matched & present } else { present };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: u64| row < 64 implies #[trigger] lane(value, known, row)
            == membership(absent, (present >> row) & 1 == 1, (matched >> row) & 1 == 1) by {
            assert((((matched & present) >> row) & 1 == 1)
                == (((matched >> row) & 1 == 1) && ((present >> row) & 1 == 1))) by (bit_vector);
        }
        assert((matched & present) & !(matched & present) == 0) by (bit_vector);
        assert((matched & present) & !present == 0) by (bit_vector);
    }
    (value, known)
}

/// `AND` of 64 rows: `(value, known)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        canonical(out.0, out.1),
        forall|row: u64| row < 64 ==> #[trigger] lane(out.0, out.1, row)
            == conjunction(lane(left_value, left_known, row), lane(right_value, right_known, row)),
))]
pub fn and_words(left_value: u64, left_known: u64, right_value: u64, right_known: u64) -> (u64, u64) {
    let value = (left_known & left_value) & (right_known & right_value);
    let known = value | (left_known & !left_value) | (right_known & !right_value);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: u64| row < 64 implies #[trigger] lane(value, known, row)
            == conjunction(lane(left_value, left_known, row), lane(right_value, right_known, row)) by {
            assert(((((left_known & left_value) & (right_known & right_value)) >> row) & 1 == 1)
                == (((left_known >> row) & 1 == 1) && ((left_value >> row) & 1 == 1)
                    && ((right_known >> row) & 1 == 1) && ((right_value >> row) & 1 == 1))) by (bit_vector);
            assert((((((left_known & left_value) & (right_known & right_value)) | (left_known & !left_value)
                | (right_known & !right_value)) >> row) & 1 == 1)
                == ((((left_known >> row) & 1 == 1) && ((left_value >> row) & 1 == 1)
                    && ((right_known >> row) & 1 == 1) && ((right_value >> row) & 1 == 1))
                    || (((left_known >> row) & 1 == 1) && !((left_value >> row) & 1 == 1))
                    || (((right_known >> row) & 1 == 1) && !((right_value >> row) & 1 == 1)))) by (bit_vector);
        }
        assert(((left_known & left_value) & (right_known & right_value))
            & !(((left_known & left_value) & (right_known & right_value)) | (left_known & !left_value)
                | (right_known & !right_value)) == 0) by (bit_vector);
    }
    (value, known)
}

/// `OR` of 64 rows: `(value, known)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        canonical(out.0, out.1),
        forall|row: u64| row < 64 ==> #[trigger] lane(out.0, out.1, row)
            == disjunction(lane(left_value, left_known, row), lane(right_value, right_known, row)),
))]
pub fn or_words(left_value: u64, left_known: u64, right_value: u64, right_known: u64) -> (u64, u64) {
    let value = (left_known & left_value) | (right_known & right_value);
    let known = value | ((left_known & !left_value) & (right_known & !right_value));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: u64| row < 64 implies #[trigger] lane(value, known, row)
            == disjunction(lane(left_value, left_known, row), lane(right_value, right_known, row)) by {
            assert(((((left_known & left_value) | (right_known & right_value)) >> row) & 1 == 1)
                == ((((left_known >> row) & 1 == 1) && ((left_value >> row) & 1 == 1))
                    || (((right_known >> row) & 1 == 1) && ((right_value >> row) & 1 == 1)))) by (bit_vector);
            assert((((((left_known & left_value) | (right_known & right_value))
                | ((left_known & !left_value) & (right_known & !right_value))) >> row) & 1 == 1)
                == ((((left_known >> row) & 1 == 1) && ((left_value >> row) & 1 == 1))
                    || (((right_known >> row) & 1 == 1) && ((right_value >> row) & 1 == 1))
                    || (((left_known >> row) & 1 == 1) && !((left_value >> row) & 1 == 1)
                        && ((right_known >> row) & 1 == 1) && !((right_value >> row) & 1 == 1)))) by (bit_vector);
        }
        assert(((left_known & left_value) | (right_known & right_value))
            & !(((left_known & left_value) | (right_known & right_value))
                | ((left_known & !left_value) & (right_known & !right_value))) == 0) by (bit_vector);
    }
    (value, known)
}

/// `NOT` of 64 rows. The known rows stay `known`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        canonical(out, known),
        forall|row: u64| row < 64 ==> #[trigger] lane(out, known, row) == negation(lane(value, known, row)),
))]
pub fn not_words(value: u64, known: u64) -> u64 {
    let out = known & !value;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: u64| row < 64 implies #[trigger] lane(out, known, row) == negation(lane(value, known, row)) by {
            assert((((known & !value) >> row) & 1 == 1) == (((known >> row) & 1 == 1) && !((value >> row) & 1 == 1)))
                by (bit_vector);
        }
        assert((known & !value) & !known == 0) by (bit_vector);
    }
    out
}

/// A definite test of 64 rows: each bit says whether that row passes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|row: u64| row < 64 ==> ((out >> row) & 1 == 1) == passes(test, #[trigger] lane(value, known, row)),
))]
pub fn test_words(value: u64, known: u64, test: Definite) -> u64 {
    let out = match test {
        Definite::IsTrue => known & value,
        Definite::IsFalse => known & !value,
        Definite::IsUnknown => !known,
        Definite::IsKnown => known,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: u64| row < 64 implies ((out >> row) & 1 == 1) == passes(test, #[trigger] lane(value, known, row)) by {
            assert((((known & value) >> row) & 1 == 1) == (((known >> row) & 1 == 1) && ((value >> row) & 1 == 1)))
                by (bit_vector);
            assert((((known & !value) >> row) & 1 == 1) == (((known >> row) & 1 == 1) && !((value >> row) & 1 == 1)))
                by (bit_vector);
            assert((((!known) >> row) & 1 == 1) == !((known >> row) & 1 == 1)) by (bit_vector)
                requires row < 64;
        }
    }
    out
}

/// One row of a word truth (`lane`): unknown unless the row is known, then its value bit. The word paths hand their
/// rows back to row-at-a-time callers through it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row < 64,
    ensures out == lane(value, known, row),
))]
pub fn lane_truth(value: u64, known: u64, row: u64) -> Option<bool> {
    let present = (known >> row) & 1 == 1;
    if present { Some((value >> row) & 1 == 1) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const TRUTHS: [Option<bool>; 3] = [Some(false), None, Some(true)];

    fn word(truth: Option<bool>) -> (u64, u64) {
        match truth {
            Some(true) => (1, 1),
            Some(false) => (0, 1),
            None => (0, 0),
        }
    }

    fn row(value: u64, known: u64) -> Option<bool> {
        (known & 1 == 1).then_some(value & 1 == 1)
    }

    #[test]
    fn every_word_row_is_its_scalar_connective() {
        for left in TRUTHS {
            for right in TRUTHS {
                let ((lv, lk), (rv, rk)) = (word(left), word(right));
                let (value, known) = and_words(lv, lk, rv, rk);
                assert_eq!(row(value, known), and(left, right));
                let (value, known) = or_words(lv, lk, rv, rk);
                assert_eq!(row(value, known), or(left, right));
            }
            let (value, known) = word(left);
            assert_eq!(row(not_words(value, known), known), not(left));
            assert_eq!(test_words(value, known, Definite::IsUnknown) & 1 == 1, left.is_none());
            for test in [Definite::IsTrue, Definite::IsFalse, Definite::IsUnknown, Definite::IsKnown] {
                assert_eq!(tested(left, test), test_words(value, known, test) & 1 == 1);
            }
            for conjunctive in [true, false] {
                let decides = TRUTHS.iter().all(|&right| {
                    (if conjunctive { and(left, right) } else { or(left, right) }) == left
                });
                assert_eq!(absorbs(conjunctive, left), decides);
                assert_eq!(connected(conjunctive, Some(left), None), decides.then_some(left));
                assert_eq!(connected(conjunctive, None, Some(left)), decides.then_some(left));
            }
        }
    }

    #[test]
    fn a_comparison_is_unknown_without_an_order_and_reads_it_otherwise() {
        use std::cmp::Ordering;
        let relations = [Relation::Eq, Relation::NotEq, Relation::Lt, Relation::LtEq, Relation::Gt, Relation::GtEq];
        let reference = |relation, order: Ordering| match relation {
            Relation::Eq => order.is_eq(),
            Relation::NotEq => order.is_ne(),
            Relation::Lt => order.is_lt(),
            Relation::LtEq => order.is_le(),
            Relation::Gt => order.is_gt(),
            Relation::GtEq => order.is_ge(),
        };
        for relation in relations {
            assert_eq!(compared(relation, None), None);
            for order in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
                assert_eq!(compared(relation, Some(order.into())), Some(reference(relation, order)));
            }
        }
        assert_eq!(compared_words(0b1011, 0b0110), 0b0010);
        for truth in TRUTHS {
            let (value, known) = constant_words(truth);
            assert_eq!(row(value, known), truth);
            assert_eq!(row(value >> 63, known >> 63), truth);
            assert_eq!(lane_truth(value, known, 63), truth);
        }
        // Rows: absent x, matched, unmatched.
        assert_eq!(within_words(0b010, 0b110, false), (0b010, 0b110));
        assert_eq!(within_words(0b010, 0b110, true), (0b010, 0b010));
    }
}
