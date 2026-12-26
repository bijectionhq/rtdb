//! How tightly each SQL operator binds: the decision the expression parser makes before it extends an expression.
//!
//! Every operator belongs to one level, from the loosest (`OR`) to the tightest (`AT TIME ZONE`), and each level has
//! a binding power (`power`) that grows with the level. The parser reads an operand with a floor: an operator extends
//! the expression only when its level binds at that floor (`binds`, the floor at or below its power). The operand to
//! the right of an infix operator is read with the floor just above its own power (`right`), and the operand of a
//! prefix operator with its own power (`left`). So an operator of a tighter level binds into the right operand, one
//! of the same or a looser level ends it (operators of one level associate to the left), and a prefix operator's
//! operand takes its own level and every tighter one. `NOT` is admitted only where its level binds.
//!
//! Lean `RTDB.Query.Precedence` states the levels and powers (`power`, `binds`) and proves exactly that
//! (`binds_right_iff`, `binds_left_iff`, `left_associative`, `binds_top`), and that a table giving two levels one
//! power breaks it (`Controls.flat_breaks_right`). Verus area `sql_precedence` checks the code against the specs, and
//! link area `sql_precedence` proves the specs equal to the Lean table.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The levels of the SQL expression grammar, loosest first.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Level {
    /// `OR`.
    Or,
    /// `AND`.
    And,
    /// Prefix `NOT`.
    Not,
    /// `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS ...`, `IS [NOT] DISTINCT FROM`.
    Comparison,
    /// `[NOT] IN`, `BETWEEN`, `LIKE`, `ILIKE`, `LIKE_REGEX`, the regular-expression operators and period predicates.
    Pattern,
    /// `||`, `|`, `#`, `&`, `<<`, `>>`, prefix `~`.
    Bitwise,
    /// Infix `+`, `-`.
    Additive,
    /// `*`, `/`, `%`.
    Multiplicative,
    /// Prefix `+`, `-`.
    Sign,
    /// `->`, `->>`, `#>`, `#>>`.
    Json,
    /// `AT TIME ZONE`.
    Zone,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The binding power of a level.
// lean-link: sql_precedence = RTDB.Query.Precedence.power
pub open spec fn power(level: Level) -> u8 {
    match level {
        Level::Or => 10,
        Level::And => 20,
        Level::Not => 30,
        Level::Comparison => 40,
        Level::Pattern => 45,
        Level::Bitwise => 60,
        Level::Additive => 70,
        Level::Multiplicative => 80,
        Level::Sign => 90,
        Level::Json => 95,
        Level::Zone => 110,
    }
}

/// An operator of `level` extends an expression read with `floor`.
// lean-link: sql_precedence = RTDB.Query.Precedence.binds
pub open spec fn binds(level: Level, floor: u8) -> bool {
    floor <= power(level)
}

/// The complete infix decision, including the floor passed to the recursive parser.
// lean-link: sql_precedence = RTDB.Query.Precedence.operandFloor
pub open spec fn operand_floor_spec(level: Level, floor: u8) -> Option<u8> {
    if binds(level, floor) { Some((power(level) + 1) as u8) } else { None }
}

}

/// The floor of a prefix operator's operand, and the power an infix operator of `level` binds with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == power(level),
))]
pub fn left(level: Level) -> u8 {
    match level {
        Level::Or => 10,
        Level::And => 20,
        Level::Not => 30,
        Level::Comparison => 40,
        Level::Pattern => 45,
        Level::Bitwise => 60,
        Level::Additive => 70,
        Level::Multiplicative => 80,
        Level::Sign => 90,
        Level::Json => 95,
        Level::Zone => 110,
    }
}

/// The floor of the operand to the right of an infix operator of `level`: just above its power.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == power(level) + 1,
))]
pub fn right(level: Level) -> u8 {
    left(level) + 1
}

/// Whether an operator of `level` extends an expression read with `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == binds(level, floor),
))]
pub fn binds_at(level: Level, floor: u8) -> bool {
    floor <= left(level)
}

/// Consume the operator only when it binds. Its right operand excludes another operator at this level.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == operand_floor_spec(level, floor),
        out is Some <==> binds(level, floor),
        out matches Some(rhs) ==> (rhs == power(level) + 1 && floor < rhs && !binds(level, rhs)),
))]
pub(crate) fn operand_floor(level: Level, floor: u8) -> Option<u8> {
    if binds_at(level, floor) { Some(right(level)) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const LEVELS: [Level; 11] = [
        Level::Or, Level::And, Level::Not, Level::Comparison, Level::Pattern, Level::Bitwise, Level::Additive,
        Level::Multiplicative, Level::Sign, Level::Json, Level::Zone,
    ];

    #[test]
    fn a_tighter_level_binds_into_a_right_operand_and_no_other_does() {
        for (m, outer) in LEVELS.iter().enumerate() {
            for (l, inner) in LEVELS.iter().enumerate() {
                assert_eq!(binds_at(*inner, right(*outer)), m < l);
                assert_eq!(binds_at(*inner, left(*outer)), m <= l);
            }
            assert!(binds_at(*outer, 0));
            for floor in 0..=u8::MAX {
                let expected = (floor <= left(*outer)).then(|| left(*outer) + 1);
                assert_eq!(operand_floor(*outer, floor), expected);
                if let Some(rhs) = expected {
                    assert_eq!(operand_floor(*outer, rhs), None);
                }
                for (l, inner) in LEVELS.iter().enumerate() {
                    let nested = operand_floor(*outer, floor).and_then(|rhs| operand_floor(*inner, rhs));
                    assert_eq!(nested, (floor <= left(*outer) && m < l).then(|| left(*inner) + 1));
                }
            }
        }
    }
}
