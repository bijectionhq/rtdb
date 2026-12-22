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

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A test that turns a truth into a known one: `IS TRUE`, `IS FALSE`, `IS UNKNOWN` and `IS NOT UNKNOWN`.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum Definite {
    IsTrue,
    IsFalse,
    IsUnknown,
    IsKnown,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The truth order: false below unknown below true.
pub open spec fn rank(truth: Option<bool>) -> int {
    match truth {
        Some(held) => if held { 2 } else { 0 },
        None => 1,
    }
}

/// The meet of the truth order.
pub open spec fn conjunction(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    if rank(left) <= rank(right) { left } else { right }
}

/// The join of the truth order.
pub open spec fn disjunction(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    if rank(right) <= rank(left) { left } else { right }
}

/// The reflection of the truth order.
pub open spec fn negation(truth: Option<bool>) -> Option<bool> {
    match truth {
        Some(held) => Some(!held),
        None => None,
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

/// The truth of row `row` in a pair of words.
pub open spec fn lane(value: u64, known: u64, row: u64) -> Option<bool> {
    if (known >> row) & 1 == 1 { Some((value >> row) & 1 == 1) } else { None }
}

pub open spec fn canonical(value: u64, known: u64) -> bool {
    value & !known == 0
}

}

/// `AND`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == conjunction(left, right),
))]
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
pub fn not(truth: Option<bool>) -> Option<bool> {
    match truth {
        Some(held) => Some(!held),
        None => None,
    }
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
            assert((((!known) >> row) & 1 == 1) == !((known >> row) & 1 == 1)) by (bit_vector);
        }
    }
    out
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
        }
    }
}
