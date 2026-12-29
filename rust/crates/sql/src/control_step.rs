//! What a control command asks for, from the shape of its parsed text: allowances, settings, zones and options.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_sql_syntax::ast::TransactionOptionName;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the tokens of a source say of it as a control command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe { Other, Several, Control }

/// What `SET name = values` does.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setting {
    Reset,
    Assign,
    /// It has no value, or more than one.
    NotOne,
    NotLiteral,
}

/// What `SHOW` names.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shown { Session, Setting }

/// What `SET TIME ZONE` changes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Zone { Transaction, Session }

/// The shape of an expression, as far as it says whether it is a literal.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Constant,
    /// A typed string, with a precision or a zone in the name of its type.
    Typed { precise: bool, zoned: bool },
    /// A sign before an operand.
    Signed { number: bool },
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn fitting(bytes: int) -> Option<usize> {
    if bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

}

/// The bytes that reading the tokens of a source may take, `length * 4 + 256`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fitting(length * 4 + 256)))]
pub(super) fn lexical_bytes(length: usize) -> Option<usize> {
    match length.checked_mul(4) {
        Some(bytes) => bytes.checked_add(256),
        None => None,
    }
}

/// The bytes that parsing may take: eight for each byte of the source, what the tokens take, and a fixed part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match tokens { Some(tokens) => fitting(length * 8 + tokens + 8192), None => None },
))]
pub(super) fn parser_bytes(length: usize, tokens: Option<usize>) -> Option<usize> {
    let tokens = match tokens { Some(tokens) => tokens, None => return None };
    let source = match length.checked_mul(8) { Some(source) => source, None => return None };
    let both = match source.checked_add(tokens) { Some(both) => both, None => return None };
    both.checked_add(8192)
}

/// Whether a command starts an implicit transaction: it shows nothing and is not one that stands outside of transactions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (shows || outside)))]
pub(super) fn starts_transaction(shows: bool, outside: bool) -> bool {
    !shows && !outside
}

/// What a source is, by its first word and by whether a semicolon stands before its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Other <==> !head, out is Several <==> (head && separated),
))]
pub(super) fn probed(head: bool, separated: bool) -> Probe {
    if !head {
        Probe::Other
    } else if separated {
        Probe::Several
    } else {
        Probe::Control
    }
}

/// What `SET name` does with its values, of which `literal` speaks for the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Reset <==> default,
        out is Assign <==> (!default && values == 1 && literal),
        out is NotLiteral <==> (!default && values == 1 && !literal),
))]
pub(super) fn setting(default: bool, values: usize, literal: bool) -> Setting {
    if default {
        Setting::Reset
    } else if values != 1 {
        Setting::NotOne
    } else if literal {
        Setting::Assign
    } else {
        Setting::NotLiteral
    }
}

/// What `SHOW name` reads. Only a quoted name reaches the session's own parameter of that name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Session <==> (quoted && parameter)))]
pub(super) fn shown(quoted: bool, parameter: bool) -> Shown {
    if quoted && parameter { Shown::Session } else { Shown::Setting }
}

/// What a zone is set for. `LOCAL` sets it for the open transaction alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Transaction <==> local))]
pub(super) fn zone_of(local: bool) -> Zone {
    if local { Zone::Transaction } else { Zone::Session }
}

/// Whether `COPY TO` names the one format that it can write, and nothing beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (formats == 1 && stream)))]
pub(super) fn copies_out(formats: usize, stream: bool) -> bool {
    formats == 1 && stream
}

/// The value of an option that may be given once. None where it was given already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held is None ==> out == Some(next), held is Some ==> out is None,
))]
pub(super) fn only_once<T>(held: Option<T>, next: T) -> Option<T> {
    match held {
        None => Some(next),
        Some(_) => None,
    }
}

/// The value of an option after a later group, which replaces it only if the group gives one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures group is Some ==> out == group, group is None ==> out == held,
))]
pub(super) fn latest<T>(held: Option<T>, group: Option<T>) -> Option<T> {
    match group {
        Some(value) => Some(value),
        None => held,
    }
}

/// Of the transaction options only ASYNC restricts expressions to literals.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (name is Async && !literal)))]
pub(super) fn value_admitted(name: TransactionOptionName, literal: bool) -> bool {
    let literal_only = matches!(name, TransactionOptionName::Async);
    !literal_only || literal
}

/// Whether every option of a transaction belongs to its access mode: `left` counts those that no mode took.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> left > 0))]
pub(super) fn options_belong(left: usize) -> bool {
    left == 0
}

/// Whether an expression of this shape is a literal. A type with a precision or a zone converts its text, so it is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match shape {
        Shape::Constant => true,
        Shape::Typed { precise, zoned } => !(precise || zoned),
        Shape::Signed { number } => number,
        Shape::Other => false,
    },
))]
pub(super) fn literal(shape: Shape) -> bool {
    match shape {
        Shape::Constant => true,
        Shape::Typed { precise, zoned } => !precise && !zoned,
        Shape::Signed { number } => number,
        Shape::Other => false,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ShowName<T> { TimeZone, Named(T), Missing }

/// SHOW TIME ZONE is canonical even when the parser supplied no name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if zone { ShowName::TimeZone } else {
        match first { Some(name) => ShowName::Named(name), None => ShowName::Missing }
    },
))]
pub(super) fn show_step<T>(zone: bool, first: Option<T>) -> ShowName<T> {
    if zone { return ShowName::TimeZone; }
    match first {
        Some(name) => ShowName::Named(name),
        None => ShowName::Missing,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn set_checks_cardinality_before_literal_shape_unless_resetting() {
    let plain = Shape::Typed { precise: false, zoned: false };
    let zoned = Shape::Typed { precise: false, zoned: true };
    assert_ne!(plain, zoned);
    assert_eq!(setting(false, 1, literal(plain)), Setting::Assign);
    assert_eq!(setting(false, 1, literal(zoned)), Setting::NotLiteral);
    assert_eq!(setting(false, 2, literal(zoned)), Setting::NotOne);
    assert_eq!(setting(true, 0, false), Setting::Reset);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn show_time_zone_precedes_identifier_validation() {
    assert!(matches!(show_step(true, None::<u8>), ShowName::TimeZone));
    assert!(matches!(show_step(true, Some(7)), ShowName::TimeZone));
    assert!(matches!(show_step(false, Some(7)), ShowName::Named(7)));
    assert!(matches!(show_step(false, None::<u8>), ShowName::Missing));
}
