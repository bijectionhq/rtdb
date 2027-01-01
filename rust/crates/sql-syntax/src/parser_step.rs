//! Pure Verus-verified syntax state machines and gating rules for `sql-syntax/src/parser.rs`.
//!
//! `verification/verus/w7_db_cell_sql_steps` mounts this file and `rust/crates/sql-syntax` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Closed syntax enum for SQL niladic value functions (mapped to builtin ids by the binder).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NiladicFunction {
    CurrentCatalog,
    CurrentDatabase,
    CurrentDate,
    CurrentSchema,
    CurrentTime,
    CurrentTimestamp,
    CurrentUser,
    LocalDate,
    LocalTime,
    LocalTimestamp,
    SessionUser,
    User,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionScanToken {
    LParen,
    RParen,
    Case,
    End,
    In,
    Eof,
    Other,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionScanAction {
    Stop,
    RecordIn,
    Continue { paren_depth: usize, case_depth: usize },
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsTestBase {
    Null,
    True,
    False,
    Unknown,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IsTest {
    Null,
    NotNull,
    True,
    NotTrue,
    False,
    NotFalse,
    Unknown,
    NotUnknown,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeriodModifier {
    Bare,
    Strictly,
    Immediately,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeriodBase {
    Overlaps,
    Contains,
    Equals,
    Precedes,
    Succeeds,
    Lags,
    Leads,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeriodPredicateKind {
    Contains,
    Equals,
    Overlaps,
    StrictlyContains,
    StrictlyOverlaps,
    Precedes,
    StrictlyPrecedes,
    ImmediatelyPrecedes,
    Succeeds,
    StrictlySucceeds,
    ImmediatelySucceeds,
    Lags,
    StrictlyLags,
    ImmediatelyLags,
    Leads,
    StrictlyLeads,
    ImmediatelyLeads,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetScopeKind {
    Plain,
    Local,
    Session,
}

/// Whether a parsed script contains exactly one statement as required by `parse_statement`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (statement_count == 1),
))]
pub fn script_has_single_statement(statement_count: usize) -> bool {
    statement_count == 1
}

/// Whether the token following a statement in a script validly terminates or separates it.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (saw_semicolon || at_eof),
))]
pub fn script_statement_separated(saw_semicolon: bool, at_eof: bool) -> bool {
    saw_semicolon || at_eof
}

/// A charge must fit in the remaining budget, including when the limit is usize::MAX.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> used + units > limit,
    out matches Some(total) ==> total == used + units && total <= limit,
))]
pub(crate) fn charge_work(used: usize, units: usize, limit: usize) -> Option<usize> {
    if used > limit || units > limit - used { None } else { Some(used + units) }
}

/// Array dimensions, recursive calls and expression trees each charge one level at a time.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        level < limit ==> (next matches Some(n) && n == level + 1),
        level >= limit ==> (next is None),
))]
pub fn advance_level(level: usize, limit: usize) -> Option<usize> {
    if level < limit {
        Some(level + 1)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    depth == 0 ==> out == 0,
    depth > 0 ==> out + 1 == depth,
))]
pub(crate) fn leave_level(depth: usize) -> usize {
    depth.saturating_sub(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= inner, out >= enclosing, out == inner || out == enclosing,
))]
pub(crate) fn enclosing_height(inner: usize, enclosing: usize) -> usize {
    if inner > enclosing { inner } else { enclosing }
}

/// Whether a `SETTING` prefix is permitted at the current query position.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !is_nested,
))]
pub fn setting_prefix_allowed(is_nested: bool) -> bool {
    !is_nested
}

/// Whether `CREATE OR ALTER` is valid for the following DDL target (`TABLE` only).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!or_alter || is_table),
))]
pub fn create_or_alter_admitted(or_alter: bool, is_table: bool) -> bool {
    !or_alter || is_table
}

/// Whether a `SET` scope (`Plain`, `Local`, `Session`) permits a session-only control (`CLOCK_TIME`, `AWAIT_TOKEN`).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (scope is Plain),
))]
pub fn set_unscoped_control_allowed(scope: SetScopeKind) -> bool {
    matches!(scope, SetScopeKind::Plain)
}

/// Whether `SET ROLE` is admitted for the given scope and lookahead separator state.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!(scope is Local) && is_role_kw && !has_separator),
))]
pub fn set_role_admitted(scope: SetScopeKind, is_role_kw: bool, has_separator: bool) -> bool {
    !matches!(scope, SetScopeKind::Local) && is_role_kw && !has_separator
}

/// Whether an empty transaction mode list is admitted (`BEGIN`/`START` allow empty, `SET TRANSACTION` forbids it).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!at_end || allow_empty),
))]
pub fn transaction_modes_nonempty_admitted(at_end: bool, allow_empty: bool) -> bool {
    !at_end || allow_empty
}

/// Whether a `READ ONLY/WRITE WITH (...)` option list is admitted (`BEGIN`/`START` only).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (allow_empty && saw_with),
))]
pub fn transaction_read_with_admitted(allow_empty: bool, saw_with: bool) -> bool {
    allow_empty && saw_with
}

/// Resolves an `IS [NOT] NULL|TRUE|FALSE|UNKNOWN` test.
#[cfg_attr(verus_keep_ghost, verus_spec(choice =>
    ensures
        (base is Null && !negated) ==> (choice is Null),
        (base is Null && negated) ==> (choice is NotNull),
        (base is True && !negated) ==> (choice is True),
        (base is True && negated) ==> (choice is NotTrue),
        (base is False && !negated) ==> (choice is False),
        (base is False && negated) ==> (choice is NotFalse),
        (base is Unknown && !negated) ==> (choice is Unknown),
        (base is Unknown && negated) ==> (choice is NotUnknown),
))]
pub fn resolve_is_test(base: IsTestBase, negated: bool) -> IsTest {
    match (base, negated) {
        (IsTestBase::Null, false) => IsTest::Null,
        (IsTestBase::Null, true) => IsTest::NotNull,
        (IsTestBase::True, false) => IsTest::True,
        (IsTestBase::True, true) => IsTest::NotTrue,
        (IsTestBase::False, false) => IsTest::False,
        (IsTestBase::False, true) => IsTest::NotFalse,
        (IsTestBase::Unknown, false) => IsTest::Unknown,
        (IsTestBase::Unknown, true) => IsTest::NotUnknown,
    }
}

/// Resolves a period predicate modifier + base verb into its AST operator, rejecting invalid pairs.
#[cfg_attr(verus_keep_ghost, verus_spec(op =>
    ensures
        (modifier is Bare) ==> (op is Some),
        (modifier is Bare && base is Overlaps) ==> op == Some(PeriodPredicateKind::Overlaps),
        (modifier is Bare && base is Contains) ==> op == Some(PeriodPredicateKind::Contains),
        (modifier is Bare && base is Equals) ==> op == Some(PeriodPredicateKind::Equals),
        (modifier is Bare && base is Precedes) ==> op == Some(PeriodPredicateKind::Precedes),
        (modifier is Bare && base is Succeeds) ==> op == Some(PeriodPredicateKind::Succeeds),
        (modifier is Bare && base is Lags) ==> op == Some(PeriodPredicateKind::Lags),
        (modifier is Bare && base is Leads) ==> op == Some(PeriodPredicateKind::Leads),
        (modifier is Strictly && base is Overlaps) ==> op == Some(PeriodPredicateKind::StrictlyOverlaps),
        (modifier is Strictly && base is Contains) ==> op == Some(PeriodPredicateKind::StrictlyContains),
        (modifier is Strictly && base is Precedes) ==> op == Some(PeriodPredicateKind::StrictlyPrecedes),
        (modifier is Strictly && base is Succeeds) ==> op == Some(PeriodPredicateKind::StrictlySucceeds),
        (modifier is Strictly && base is Lags) ==> op == Some(PeriodPredicateKind::StrictlyLags),
        (modifier is Strictly && base is Leads) ==> op == Some(PeriodPredicateKind::StrictlyLeads),
        (modifier is Immediately && base is Precedes) ==> op == Some(PeriodPredicateKind::ImmediatelyPrecedes),
        (modifier is Immediately && base is Succeeds) ==> op == Some(PeriodPredicateKind::ImmediatelySucceeds),
        (modifier is Immediately && base is Lags) ==> op == Some(PeriodPredicateKind::ImmediatelyLags),
        (modifier is Immediately && base is Leads) ==> op == Some(PeriodPredicateKind::ImmediatelyLeads),
        (modifier is Strictly && base is Equals) ==> (op is None),
        (modifier is Strictly && !(base is Equals)) ==> (op is Some),
        (modifier is Immediately && (base is Overlaps || base is Contains || base is Equals)) ==> (op is None),
        (modifier is Immediately && (base is Precedes || base is Succeeds || base is Lags || base is Leads)) ==> (op is Some),
))]
pub fn resolve_period_predicate(modifier: PeriodModifier, base: PeriodBase) -> Option<PeriodPredicateKind> {
    match modifier {
        PeriodModifier::Bare => Some(match base {
            PeriodBase::Overlaps => PeriodPredicateKind::Overlaps,
            PeriodBase::Contains => PeriodPredicateKind::Contains,
            PeriodBase::Equals => PeriodPredicateKind::Equals,
            PeriodBase::Precedes => PeriodPredicateKind::Precedes,
            PeriodBase::Succeeds => PeriodPredicateKind::Succeeds,
            PeriodBase::Lags => PeriodPredicateKind::Lags,
            PeriodBase::Leads => PeriodPredicateKind::Leads,
        }),
        PeriodModifier::Strictly => match base {
            PeriodBase::Contains => Some(PeriodPredicateKind::StrictlyContains),
            PeriodBase::Overlaps => Some(PeriodPredicateKind::StrictlyOverlaps),
            PeriodBase::Precedes => Some(PeriodPredicateKind::StrictlyPrecedes),
            PeriodBase::Succeeds => Some(PeriodPredicateKind::StrictlySucceeds),
            PeriodBase::Lags => Some(PeriodPredicateKind::StrictlyLags),
            PeriodBase::Leads => Some(PeriodPredicateKind::StrictlyLeads),
            PeriodBase::Equals => None,
        },
        PeriodModifier::Immediately => match base {
            PeriodBase::Precedes => Some(PeriodPredicateKind::ImmediatelyPrecedes),
            PeriodBase::Succeeds => Some(PeriodPredicateKind::ImmediatelySucceeds),
            PeriodBase::Lags => Some(PeriodPredicateKind::ImmediatelyLags),
            PeriodBase::Leads => Some(PeriodPredicateKind::ImmediatelyLeads),
            PeriodBase::Overlaps | PeriodBase::Contains | PeriodBase::Equals => None,
        },
    }
}

/// Whether the left-hand expression of `BETWEEN` is admitted (bare predicates require parentheses).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !lhs_is_predicate,
))]
pub fn between_lhs_admitted(lhs_is_predicate: bool) -> bool {
    !lhs_is_predicate
}

/// Whether a comparison operator followed by `ANY`/`SOME`/`ALL` enters quantified comparison parsing.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_comparison_op && has_quantifier),
))]
pub fn quantified_comparison_admitted(is_comparison_op: bool, has_quantifier: bool) -> bool {
    is_comparison_op && has_quantifier
}

/// One step of scanning top-level candidate `IN` positions inside `POSITION(...)`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    requires
        paren_depth < usize::MAX,
        case_depth < usize::MAX,
    ensures
        (token is LParen) ==> (action == PositionScanAction::Continue { paren_depth: (paren_depth + 1) as usize, case_depth }),
        (token is RParen && paren_depth == 0) ==> (action is Stop),
        (token is RParen && paren_depth > 0) ==> (action == PositionScanAction::Continue { paren_depth: (paren_depth - 1) as usize, case_depth }),
        (token is Case && paren_depth == 0) ==> (action == PositionScanAction::Continue { paren_depth, case_depth: (case_depth + 1) as usize }),
        (token is End && paren_depth == 0 && case_depth > 0) ==> (action == PositionScanAction::Continue { paren_depth, case_depth: (case_depth - 1) as usize }),
        (token is End && paren_depth == 0 && case_depth == 0) ==> (action == PositionScanAction::Continue { paren_depth, case_depth: 0 }),
        (token is In && paren_depth == 0 && case_depth == 0) <==> (action is RecordIn),
        (token is Eof) ==> (action is Stop),
))]
pub fn position_scan_step(
    paren_depth: usize,
    case_depth: usize,
    token: PositionScanToken,
) -> PositionScanAction {
    match token {
        PositionScanToken::LParen => PositionScanAction::Continue {
            paren_depth: paren_depth + 1,
            case_depth,
        },
        PositionScanToken::RParen => {
            if paren_depth == 0 {
                PositionScanAction::Stop
            } else {
                PositionScanAction::Continue {
                    paren_depth: paren_depth - 1,
                    case_depth,
                }
            }
        }
        PositionScanToken::Case if paren_depth == 0 => PositionScanAction::Continue {
            paren_depth,
            case_depth: case_depth + 1,
        },
        PositionScanToken::End if paren_depth == 0 => PositionScanAction::Continue {
            paren_depth,
            case_depth: if case_depth > 0 { case_depth - 1 } else { 0 },
        },
        PositionScanToken::In if paren_depth == 0 && case_depth == 0 => PositionScanAction::RecordIn,
        PositionScanToken::Eof => PositionScanAction::Stop,
        _ => PositionScanAction::Continue { paren_depth, case_depth },
    }
}

/// Whether a `POSITION(...)` candidate split consumed the exact needle and haystack up to `)`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (needle_exhausted && reader_place == close_place),
))]
pub fn position_candidate_matched(needle_exhausted: bool, reader_place: usize, close_place: usize) -> bool {
    needle_exhausted && reader_place == close_place
}

/// Whether a function call may carry a `USING CHARACTERS|OCTETS` clause.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (name_parts == 1 && !quoted && is_char_length && !has_distinct && single_expr_arg),
))]
pub fn call_using_clause_admitted(
    name_parts: usize,
    quoted: bool,
    is_char_length: bool,
    has_distinct: bool,
    single_expr_arg: bool,
) -> bool {
    name_parts == 1 && !quoted && is_char_length && !has_distinct && single_expr_arg
}

/// Whether a function call may carry `IGNORE NULLS` or `RESPECT NULLS`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !has_units,
))]
pub fn call_null_treatment_admitted(has_units: bool) -> bool {
    !has_units
}

/// Whether two adjacent token spans have zero whitespace or gap between them.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (first_end == second_start),
))]
pub fn tokens_contiguous(first_end: usize, second_start: usize) -> bool {
    first_end == second_start
}

/// Whether four tokens form a contiguous `X('hex')` binary string literal.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (x_end == lparen_start && lparen_end == str_start && str_end == rparen_start && all_hex),
))]
pub fn binary_string_spans_valid(
    x_end: usize,
    lparen_start: usize,
    lparen_end: usize,
    str_start: usize,
    str_end: usize,
    rparen_start: usize,
    all_hex: bool,
) -> bool {
    x_end == lparen_start && lparen_end == str_start && str_end == rparen_start && all_hex
}

/// Whether an `INTERVAL` literal or type should parse a trailing `TO <field>` qualifier.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (has_leading && saw_to),
))]
pub fn interval_trailing_admitted(has_leading: bool, saw_to: bool) -> bool {
    has_leading && saw_to
}

/// Whether an inline window spec starts with a base window identifier rather than a clause or `)`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!at_rparen && !starts_clause),
))]
pub fn window_base_ident_admitted(at_rparen: bool, starts_clause: bool) -> bool {
    !at_rparen && !starts_clause
}

/// Whether a reserved keyword in expression position must be rejected as an identifier/function name.
#[cfg_attr(verus_keep_ghost, verus_spec(rejected =>
    ensures
        rejected == (is_reserved && !is_select && !followed_by_lparen),
))]
pub fn reserved_expr_ident_rejected(
    is_reserved: bool,
    is_select: bool,
    followed_by_lparen: bool,
) -> bool {
    is_reserved && !is_select && !followed_by_lparen
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FailureChoice<T> {
    Keep(T),
    Replace(T),
    Merge(T, T),
}

/// A tie retains both reports in encounter order, with the original span and found token first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match best {
        None => FailureChoice::Replace(report),
        Some((at, previous)) => if incoming > at { FailureChoice::Replace(report) }
            else if incoming == at { FailureChoice::Merge(previous, report) }
            else { FailureChoice::Keep(previous) },
    },
))]
pub(crate) fn failure_choice<T>(best: Option<(usize, T)>, incoming: usize, report: T) -> FailureChoice<T> {
    let Some((recorded, previous)) = best else { return FailureChoice::Replace(report); };
    if incoming < recorded {
        FailureChoice::Keep(previous)
    } else if incoming > recorded {
        FailureChoice::Replace(report)
    } else {
        FailureChoice::Merge(previous, report)
    }
}

/// Preserve the complete prefix when the caller's membership check finds a duplicate.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(items)@ == if listed { old(items)@ } else { old(items)@.push(item) },
))]
pub(crate) fn extend_expectations<T>(items: &mut Vec<T>, item: T, listed: bool) {
    if !listed { items.push(item); }
}

/// Least interval covering both byte spans, without adding one to either exclusive end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <= a && out.0 <= b && (out.0 == a || out.0 == b),
    out.1 >= x && out.1 >= y && (out.1 == x || out.1 == y),
    (a <= x || b <= y) ==> out.0 <= out.1,
))]
pub(crate) const fn span_hull(a: usize, x: usize, b: usize, y: usize) -> (usize, usize) {
    let start = if a <= b { a } else { b };
    let end = if x >= y { x } else { y };
    (start, end)
}

/// Where alternatives fail at the same byte, preserve the first available explanation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if recorded is Some { recorded } else { incoming },
))]
pub(crate) fn tied_detail<T>(recorded: Option<T>, incoming: Option<T>) -> Option<T> {
    match recorded {
        Some(detail) => Some(detail),
        None => incoming,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Diagnostic<T> {
    Detail(T),
    Expectations,
    Unexpected,
}

/// A specific explanation takes precedence even after another alternative adds expectations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Detail <==> detail is Some,
    out matches Diagnostic::Detail(text) ==> detail == Some(text),
    out is Expectations <==> (detail is None && count > 0),
    out is Unexpected <==> (detail is None && count == 0),
))]
pub(crate) fn diagnostic<T>(detail: Option<T>, count: usize) -> Diagnostic<T> {
    match detail {
        Some(text) => Diagnostic::Detail(text),
        None if count == 0 => Diagnostic::Unexpected,
        None => Diagnostic::Expectations,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Separator {
    First,
    Comma,
    Or,
}

/// The first expectation never has a separator, including in a singleton list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is First <==> index == 0,
    out is Or <==> (index > 0 && index + 1 == count),
    out is Comma <==> (index > 0 && index + 1 != count),
))]
pub(crate) fn expectation_separator(index: usize, count: usize) -> Separator {
    if index == 0 {
        Separator::First
    } else if count > 0 && index == count - 1 {
        Separator::Or
    } else {
        Separator::Comma
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if a.0 { a.1 } else if b.0 { b.1 } else if c.0 { c.1 } else { otherwise }),
))]
pub(crate) fn first_rule<T>(a: (bool, T), b: (bool, T), c: (bool, T), otherwise: T) -> T {
    if a.0 { a.1 }
    else if b.0 { b.1 }
    else if c.0 { c.1 }
    else { otherwise }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if left.0 { Some(left.1) } else if right.0 { Some(right.1) } else { None }),
))]
pub(crate) fn keyword_pair<T>(left: (bool, T), right: (bool, T)) -> Option<T> {
    if left.0 { Some(left.1) } else if right.0 { Some(right.1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if !digits { None } else if long { Some(false) } else if dot && !identifier { Some(true) } else { None }),
))]
pub(crate) fn number_suffix(digits: bool, long: bool, dot: bool, identifier: bool) -> Option<bool> {
    if !digits { None } else if long { Some(false) }
    else if dot && !identifier { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if semi { Some(first) } else { None }),
))]
pub(crate) fn script_gap(semi: bool, first: bool) -> Option<bool> {
    if semi { Some(first) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (scope is Session && characteristics),
))]
pub(crate) fn session_characteristics(scope: SetScopeKind, characteristics: bool) -> bool {
    matches!(scope, SetScopeKind::Session) && characteristics
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if time && zone { Some(true) } else if timezone && !separator { Some(false) } else { None }),
))]
pub(crate) fn zone_head(time: bool, zone: bool, timezone: bool, separator: bool) -> Option<bool> {
    if time && zone { Some(true) }
    else if timezone && !separator { Some(false) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (session && authorization && !separator),
))]
pub(crate) fn session_authorization(session: bool, authorization: bool, separator: bool) -> bool {
    session && authorization && !separator
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((empty && !closed) || (!empty && comma)),
))]
pub(crate) fn list_continues(empty: bool, closed: bool, comma: bool) -> bool {
    (empty && !closed) || (!empty && comma)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!comma && !close),
))]
pub(crate) fn option_value(comma: bool, close: bool) -> bool {
    !comma && !close
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if index is Some { Some(index) } else if question { Some(None) } else { None }),
))]
pub(crate) fn parameter(index: Option<usize>, question: bool) -> Option<Option<usize>> {
    match index {
        Some(n) => Some(Some(n)),
        None => if question { Some(None) } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (explicit || (!selection && !returning && candidate)),
))]
pub(crate) fn mutation_alias(explicit: bool, selection: bool, returning: bool, candidate: bool) -> bool {
    explicit || (!selection && !returning && candidate)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((exists && !open) || (negated && next_exists && !next_open)),
))]
pub(crate) fn assert_exists(exists: bool, open: bool, negated: bool, next_exists: bool, next_open: bool) -> bool {
    (exists && !open) || (negated && next_exists && !next_open)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if already { Err(()) } else { Ok(true) }),
))]
pub(crate) fn primary_key(already: bool) -> Result<bool, ()> {
    if already { Err(()) } else { Ok(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (binds && at && time && zone),
))]
pub(crate) fn zone_tail(binds: bool, at: bool, time: bool, zone: bool) -> bool {
    binds && at && time && zone
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (like || ilike),
))]
pub(crate) fn like_head(like: bool, ilike: bool) -> bool {
    like || ilike
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (explicit || bare),
))]
pub(crate) fn substring_from(explicit: bool, bare: bool) -> bool {
    explicit || bare
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((object || record) && open),
))]
pub(crate) fn record_head(object: bool, record: bool, open: bool) -> bool {
    (object || record) && open
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (prefix && open && close && valid),
))]
pub(crate) fn binary_form(prefix: bool, open: bool, close: bool, valid: bool) -> bool {
    prefix && open && close && valid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (characters || octets),
))]
pub(crate) fn using_units(characters: bool, octets: bool) -> bool {
    characters || octets
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!quoted && (short || full)),
))]
pub(crate) fn character_length(quoted: bool, short: bool, full: bool) -> bool {
    !quoted && (short || full)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (frame || partition || order),
))]
pub(crate) fn window_clause(frame: bool, partition: bool, order: bool) -> bool {
    frame || partition || order
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (open || dot),
))]
pub(crate) fn niladic_blocked(open: bool, dot: bool) -> bool {
    open || dot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (left && right),
))]
pub(crate) fn array_brackets(left: bool, right: bool) -> bool {
    left && right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (select || from || values || records || with || setting || xtql),
))]
pub(crate) fn query_head(select: bool, from: bool, values: bool, records: bool, with: bool, setting: bool, xtql: bool) -> bool {
    select || from || values || records || with || setting || xtql
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (select || group || having),
))]
pub(crate) fn pipeline_select(select: bool, group: bool, having: bool) -> bool {
    select || group || having
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Projection {
    Pipeline,
    Stop,
    Skip,
    Item,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Pipeline) <==> pipeline && select,
    (out is Stop) <==> !(pipeline && select) && end,
    (out is Skip) <==> !(pipeline && select) && !end && comma,
    (out is Item) <==> !(pipeline && select) && !end && !comma,
))]
pub(crate) fn projection(pipeline: bool, select: bool, end: bool, comma: bool) -> Projection {
    if pipeline && select { Projection::Pipeline }
    else if end { Projection::Stop }
    else if comma { Projection::Skip }
    else { Projection::Item }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (exclude || rename),
))]
pub(crate) fn wildcard_modifier(exclude: bool, rename: bool) -> bool {
    exclude || rename
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!lateral && !ordinary),
))]
pub(crate) fn scalar_candidate(lateral: bool, ordinary: bool) -> bool {
    !lateral && !ordinary
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (explicit || implicit || ordinality),
))]
pub(crate) fn table_suffix(explicit: bool, implicit: bool, ordinality: bool) -> bool {
    explicit || implicit || ordinality
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if !portion { None } else if all { Some(true) } else if system { Some(false) } else { None }),
))]
pub(crate) fn portion_error(all: bool, portion: bool, system: bool) -> Option<bool> {
    if !portion { None } else if all { Some(true) }
    else if system { Some(false) } else { None }
}
