//! SQL expression binding decisions for effects, catalog names, literal syntax and aggregates.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires widen ==> call_requires(convert, (operand,)),
    ensures
        widen ==> call_ensures(convert, (operand,), out),
        !widen ==> out == Ok::<T, E>(operand),
))]
pub(super) fn widen_operand_step<T, E, F: FnOnce(T) -> Result<T, E>>(
    operand: T, widen: bool, convert: F,
) -> Result<T, E> {
    if widen { convert(operand) } else { Ok(operand) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_selected_operands_can_fail_conversion() {
    assert_eq!(widen_operand_step(3, false, |_| panic!()), Ok::<_, u8>(3));
    assert_eq!(widen_operand_step(3, true, |value| Ok::<_, u8>(value + 1)), Ok(4));
    assert_eq!(widen_operand_step(3, true, Err), Err(3));
}

/// A call with OVER reads the window namespace even if its function is also an aggregate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    over ==> out == window,
    !over ==> out == aggregate,
))]
pub(super) fn occurrence_step<T>(over: bool, window: T, aggregate: T) -> T {
    if over { window } else { aggregate }
}

/// A window or aggregate occurrence wins even when another occurrence has identical text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exact is None && populated ==> call_requires(by_text, ()),
    ensures
        exact is Some ==> out == exact,
        exact is None && !populated ==> out is None,
        exact is None && populated ==> call_ensures(by_text, (), out),
))]
pub(super) fn replacement<T, F: FnOnce() -> Option<T>>(exact: Option<T>, populated: bool, by_text: F) -> Option<T> {
    match exact {
        Some(field) => Some(field),
        None if populated => by_text(),
        None => None,
    }
}

/// An existing binding shadows the syntax that would otherwise be evaluated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bound is None ==> call_requires(bind, ()),
    ensures match bound {
        Some(expr) => out == Ok::<T, E>(expr),
        None => call_ensures(bind, (), out),
    },
))]
pub(super) fn bound_or_step<T, E, F: FnOnce() -> Result<T, E>>(bound: Option<T>, bind: F) -> Result<T, E> {
    match bound {
        Some(expr) => Ok(expr),
        None => bind(),
    }
}

/// Keep the innermost source location when propagating an expression error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !located ==> call_requires(annotate, (error,)),
    ensures
        located ==> out == error,
        !located ==> call_ensures(annotate, (error,), out),
))]
pub(super) fn expression_error_step<E, F: FnOnce(E) -> E>(located: bool, error: E, annotate: F) -> E {
    if located { error } else { annotate(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn existing_bindings_and_inner_error_locations_take_precedence() {
    assert_eq!(bound_or_step(Some(5), || panic!()), Ok::<_, u8>(5));
    assert_eq!(bound_or_step(None, || Ok::<_, u8>(7)), Ok(7));
    assert_eq!(bound_or_step(None, || Err::<u8, _>(9)), Err(9));
    assert_eq!(expression_error_step(true, 3, |_| panic!()), 3);
    assert_eq!(expression_error_step(false, 3, |error| error + 1), 4);
}

/// A recognized name stops lookup even if binding it returns a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        bare is None ==> call_requires(catalog, ()),
        bare is None && call_ensures(catalog, (), None::<T>) ==> call_requires(column, ()),
    ensures
        bare matches Some(answer) ==> out == answer,
        bare is None ==> call_ensures(catalog, (), Some(out))
            || (call_ensures(catalog, (), None::<T>) && call_ensures(column, (), out)),
))]
pub(super) fn name_binding<T, C: FnOnce() -> Option<T>, F: FnOnce() -> T>(bare: Option<T>, catalog: C, column: F) -> T {
    if let Some(answer) = bare { return answer; }
    match catalog() {
        Some(constant) => constant,
        None => column(),
    }
}

/// A scoped column shadows the session USER value.
/// Report a missing column only when neither source supplies it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        user ==> call_requires(session, ()),
        column is None && !user ==> call_requires(missing, ()),
    ensures
        column matches Some(value) ==> out == Ok::<T, E>(value),
        column is None && user ==> call_ensures(session, (), out),
        column is None && !user ==> call_ensures(missing, (), out),
))]
pub(super) fn column_step<T, E, S: FnOnce() -> Result<T, E>, M: FnOnce() -> Result<T, E>>(
    column: Option<T>, user: bool, session: S, missing: M,
) -> Result<T, E> {
    match column {
        Some(value) => Ok(value),
        None if user => session(),
        None => missing(),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn user_fallback_only_runs_for_an_unresolved_user_name() {
    assert_eq!(column_step::<_, u8, _, _>(Some(1), true, || panic!(), || panic!()), Ok(1));
    assert_eq!(column_step::<_, u8, _, _>(None, true, || Ok(2), || panic!()), Ok(2));
    assert_eq!(column_step::<u8, _, _, _>(None, false, || panic!(), || Err(3)), Err(3));
}

/// ALL is the negation of the mark for the complementary relation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if all { inverse } else { direct },
    out.1 == all,
))]
pub(super) fn quantified_test<T>(direct: T, inverse: T, all: bool) -> (T, bool) {
    if all { (inverse, true) } else { (direct, false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires negated ==> call_requires(negate, (test,)),
    ensures
        negated ==> call_ensures(negate, (test,), out),
        !negated ==> out == test,
))]
pub(super) fn predicate<T, F: FnOnce(T) -> T>(test: T, negated: bool, negate: F) -> T {
    if negated { negate(test) } else { test }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn name_refusals_stop_resolution_and_all_negates_both_the_relation_and_mark() {
    assert_eq!(name_binding(Some(7), || panic!(), || panic!()), 7);
    assert_eq!(name_binding(None, || Some(Err::<u8, _>(8)), || panic!()), Err(8));
    assert_eq!(name_binding(None, || None, || 9), 9);
    assert_eq!(quantified_test(1, 2, false), (1, false));
    assert_eq!(quantified_test(1, 2, true), (2, true));
    assert!(predicate(true, false, |_| panic!()));
    assert!(!predicate(true, true, |value| !value));
}

/// Tokens are separated only at their boundaries.
/// A bound parameter uses its assigned slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == {
        let prefix = if ordinal == 0 { key@ } else { key@ + " "@ };
        match slot {
            Some(digits) => prefix + "$"@ + digits@,
            None => prefix + token@,
        }
    },
))]
pub(super) fn key_token(mut key: String, ordinal: usize, token: &str, slot: Option<&str>) -> String {
    if ordinal != 0 { key.push_str(" "); }
    match slot {
        Some(digits) => {
            key.push_str("$");
            key.push_str(digits);
        }
        None => key.push_str(token),
    }
    key
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PatternOption<T> { Escape(Option<T>), Flag(Option<T>) }

/// LIKE reserves slots for ESCAPE in the parser but binds only its input and pattern.
/// LIKE_REGEX binds its optional flag after those two operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() >= 2,
    out@[0] == value && out@[1] == pattern,
    match option {
        PatternOption::Flag(Some(flag)) => out@.len() == 3 && out@[2] == flag,
        PatternOption::Escape(_) | PatternOption::Flag(None) => out@.len() == 2,
    },
))]
pub(super) fn pattern_children<T>(value: T, pattern: T, option: PatternOption<T>) -> Vec<T> {
    let mut operands = Vec::new();
    operands.push(value);
    operands.push(pattern);
    if let PatternOption::Flag(Some(flag)) = option { operands.push(flag); }
    operands
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn pattern_modifiers_have_different_binding_scopes() {
    assert_eq!(pattern_children(1, 2, PatternOption::Escape(Some(3))), [1, 2]);
    assert_eq!(pattern_children(1, 2, PatternOption::Flag(None)), [1, 2]);
    assert_eq!(pattern_children(1, 2, PatternOption::Flag(Some(3))), [1, 2, 3]);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EffectDemand {
    Scalar,
    Projection,
    Coalesce,
    NullOnly,
    ArrayShape,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ArgumentUse {
    ArrayBounds,
    NullOnly,
    Coalesce,
    Nullif,
    Format,
    Scalar,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ArgumentRule {
    Shape,
    NullOnly,
    Coalesce,
    Forward,
    Scalar,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SleepAnswer {
    Metadata,
    Attach,
    Null,
    Call,
}

/// An array bound needs the number of elements without their effects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NullOnly <==> parent is ArrayShape,
    out is Scalar <==> !(parent is ArrayShape),
))]
pub(super) fn element_demand(parent: EffectDemand) -> EffectDemand {
    match parent {
        EffectDemand::ArrayShape => EffectDemand::NullOnly,
        _ => EffectDemand::Scalar,
    }
}

/// A searched CASE may skip a false or null guard, and everything after a true guard.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Scalar <==> (reachable && guard != Some(false)),
    out is NullOnly <==> (!reachable || guard == Some(false)),
))]
pub(super) fn result_demand(reachable: bool, guard: Option<bool>) -> EffectDemand {
    if !reachable || matches!(guard, Some(false)) {
        EffectDemand::NullOnly
    } else {
        EffectDemand::Scalar
    }
}

/// A selected CASE arm or a known non-null COALESCE argument closes the remaining suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (reachable && !selected)))]
pub(super) fn still_reaches(reachable: bool, selected: bool) -> bool {
    reachable && !selected
}

/// In a simple CASE a literal is an equality operand, never a stand-alone truth test.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 is Scalar <==> (reachable && (simple || literal != Some(false))),
    out.0 is NullOnly <==> (!reachable || (!simple && literal == Some(false))),
    out.1 <==> (reachable && (simple || literal != Some(true))),
))]
pub(super) fn case_arm(reachable: bool, simple: bool, literal: Option<bool>) -> (EffectDemand, bool) {
    let guard = if simple { None } else { literal };
    (result_demand(reachable, guard), still_reaches(reachable, matches!(guard, Some(true))))
}

/// A simple CASE compares against the operand, while a searched CASE requires a true guard.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        simple ==> call_requires(comparison, (candidate,)),
        !simple ==> call_requires(truth, (candidate,)),
    ensures
        simple ==> call_ensures(comparison, (candidate,), out),
        !simple ==> call_ensures(truth, (candidate,), out),
))]
pub(super) fn case_guard_step<T, C: FnOnce(T) -> T, F: FnOnce(T) -> T>(
    simple: bool, candidate: T, comparison: C, truth: F,
) -> T {
    if simple { comparison(candidate) } else { truth(candidate) }
}

/// A simple CASE retains its comparison operand separately from the ELSE result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        operand matches Some(value) ==> call_requires(simple, (value, branches, otherwise)),
        operand is None ==> call_requires(searched, (branches, otherwise)),
    ensures match operand {
        Some(value) => call_ensures(simple, (value, branches, otherwise), out),
        None => call_ensures(searched, (branches, otherwise), out),
    },
))]
pub(super) fn case_form_step<T, B, S: FnOnce(T, B, T) -> T, F: FnOnce(B, T) -> T>(
    operand: Option<T>, branches: B, otherwise: T, simple: S, searched: F,
) -> T {
    match operand {
        Some(value) => simple(value, branches, otherwise),
        None => searched(branches, otherwise),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn case_forms_keep_operand_and_fallback_in_their_own_slots() {
    let simple = |value, arms, fallback| 100 * value + 10 * arms + fallback;
    assert_eq!(case_form_step(Some(1), 2, 3, simple, |_, _| panic!()), 123);
    assert_eq!(case_form_step(None, 2, 3, |_, _, _| panic!(), |arms, fallback| 10 * arms + fallback), 23);
}

/// Only an omitted ELSE contributes an implicit NULL.
/// A written ELSE retains the demand left by the preceding arms and any binding refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires otherwise matches Some(value) ==> call_requires(bind, (value, demand)),
    ensures
        otherwise is None ==> out == Ok::<T, E>(null),
        otherwise matches Some(value) ==> call_ensures(bind, (value, demand), out),
))]
pub(super) fn case_else_step<S, T, E, F: FnOnce(S, EffectDemand) -> Result<T, E>>(
    otherwise: Option<S>, demand: EffectDemand, null: T, bind: F,
) -> Result<T, E> {
    match otherwise {
        Some(value) => bind(value, demand),
        None => Ok(null),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn case_guards_apply_only_the_selected_conversion() {
    assert_eq!(case_guard_step(true, 3, |n| n + 1, |_| panic!()), 4);
    assert_eq!(case_guard_step(false, 3, |_| panic!(), |n| n + 2), 5);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn case_else_preserves_demand_and_refusals_and_defaults_only_absence() {
    use EffectDemand::{NullOnly, Scalar};
    assert_eq!(case_else_step(None::<u8>, Scalar, 0, |_, _| panic!()), Ok::<_, u8>(0));
    let bind = |n, demand| Ok::<_, u8>((n, demand));
    assert_eq!(case_else_step(Some(3), NullOnly, (0, Scalar), bind), Ok((3, NullOnly)));
    assert_eq!(case_else_step(Some(5), Scalar, (0, NullOnly), bind), Ok((5, Scalar)));
    assert_eq!(case_else_step(Some(7), NullOnly, 0, |n, _| Err(n)), Err(7));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (reachable && (!(usage is Coalesce) || !known_value)),
))]
pub(super) fn argument_suffix(usage: ArgumentUse, reachable: bool, known_value: bool) -> bool {
    still_reaches(reachable, matches!(usage, ArgumentUse::Coalesce) && known_value)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn occurrence_and_effect_choices_do_not_consult_an_unreachable_alternative() {
    use EffectDemand::{NullOnly, Scalar};
    assert_eq!(replacement(Some(7), true, || panic!()), Some(7));
    assert_eq!(replacement::<u8, _>(None, false, || panic!()), None);
    assert_eq!(replacement(None, true, || Some(8)), Some(8));
    assert_eq!(case_arm(true, false, Some(false)), (NullOnly, true));
    assert_eq!(case_arm(true, false, Some(true)), (Scalar, false));
    assert_eq!(case_arm(false, false, None), (NullOnly, false));
    assert_eq!(case_arm(true, true, Some(true)), (Scalar, true));
    assert_eq!(case_arm(true, true, Some(false)), (Scalar, true));
    assert!(argument_suffix(ArgumentUse::Coalesce, true, false));
    assert!(!argument_suffix(ArgumentUse::Coalesce, true, true));
    assert!(argument_suffix(ArgumentUse::Scalar, true, true));
    assert!(!argument_suffix(ArgumentUse::Scalar, false, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Shape <==> (usage is ArrayBounds && index == 0),
    out is NullOnly <==> (!(usage is ArrayBounds && index == 0) && (!reachable || usage is NullOnly)),
    out is Coalesce <==> (reachable && usage is Coalesce),
    out is Forward <==> (reachable && ((usage is Nullif && index == 0) || (usage is Format && index > 0))),
    out is Scalar <==> (reachable && (usage is Scalar || (usage is ArrayBounds && index > 0)
        || (usage is Nullif && index > 0) || (usage is Format && index == 0))),
))]
pub(super) fn argument_rule(usage: ArgumentUse, index: usize, reachable: bool) -> ArgumentRule {
    match usage {
        ArgumentUse::ArrayBounds if index == 0 => ArgumentRule::Shape,
        _ if !reachable => ArgumentRule::NullOnly,
        ArgumentUse::NullOnly => ArgumentRule::NullOnly,
        ArgumentUse::Coalesce => ArgumentRule::Coalesce,
        ArgumentUse::Nullif if index == 0 => ArgumentRule::Forward,
        ArgumentUse::Format if index > 0 => ArgumentRule::Forward,
        _ => ArgumentRule::Scalar,
    }
}

/// NULLIF's first argument and FORMAT's values restore a projection inside COALESCE.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match rule {
        ArgumentRule::Shape => EffectDemand::ArrayShape,
        ArgumentRule::NullOnly => EffectDemand::NullOnly,
        ArgumentRule::Coalesce => if parent is Projection { EffectDemand::Coalesce } else { parent },
        ArgumentRule::Forward => if parent is Coalesce { EffectDemand::Projection } else { parent },
        ArgumentRule::Scalar => EffectDemand::Scalar,
    },
))]
pub(super) fn argument_demand(parent: EffectDemand, rule: ArgumentRule) -> EffectDemand {
    match (rule, parent) {
        (ArgumentRule::Shape, _) => EffectDemand::ArrayShape,
        (ArgumentRule::NullOnly, _) => EffectDemand::NullOnly,
        (ArgumentRule::Coalesce, EffectDemand::Projection) => EffectDemand::Coalesce,
        (ArgumentRule::Forward, EffectDemand::Coalesce) => EffectDemand::Projection,
        (ArgumentRule::Coalesce, _) | (ArgumentRule::Forward, _) => parent,
        (ArgumentRule::Scalar, _) => EffectDemand::Scalar,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Metadata <==> metadata,
    out is Attach <==> (!metadata && demand is Projection),
    out is Null <==> (!metadata && null_result && (demand is NullOnly || demand is Coalesce)),
    out is Call <==> (!metadata && !(demand is Projection)
        && (!null_result || (!(demand is NullOnly) && !(demand is Coalesce)))),
))]
pub(super) fn sleep_answer(demand: EffectDemand, metadata: bool, null_result: bool) -> SleepAnswer {
    if metadata {
        return SleepAnswer::Metadata;
    }
    match demand {
        EffectDemand::Projection => SleepAnswer::Attach,
        EffectDemand::NullOnly if null_result => SleepAnswer::Null,
        EffectDemand::Coalesce if null_result => SleepAnswer::Null,
        _ => SleepAnswer::Call,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_reached_projection_operands_restore_sleep_effects() {
    use EffectDemand::*;
    let outer = argument_demand(Projection, argument_rule(ArgumentUse::Coalesce, 0, true));
    assert_eq!(sleep_answer(outer, false, true), SleepAnswer::Null);
    assert_eq!(sleep_answer(outer, false, false), SleepAnswer::Call);
    for (usage, index) in [(ArgumentUse::Nullif, 0), (ArgumentUse::Format, 1)] {
        let inner = argument_demand(outer, argument_rule(usage, index, true));
        assert_eq!(sleep_answer(inner, false, true), SleepAnswer::Attach);
        assert_eq!(sleep_answer(inner, true, true), SleepAnswer::Metadata);
        let skipped = argument_demand(outer, argument_rule(usage, index, false));
        assert_eq!(sleep_answer(skipped, false, true), SleepAnswer::Null);
    }
    let shape = argument_demand(Projection, argument_rule(ArgumentUse::ArrayBounds, 0, true));
    assert_eq!(element_demand(shape), NullOnly);
    assert_eq!(element_demand(Projection), Scalar);
    assert_eq!(result_demand(true, Some(false)), NullOnly);
    assert_eq!(result_demand(true, None), Scalar);
    assert_eq!(result_demand(still_reaches(true, true), None), NullOnly);
    assert!(!still_reaches(false, false));
}

/// Only the names of the current database, user and schema admit a qualifier without parentheses.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!quoted && (parts == 1 || (catalog && parts <= 2))),
))]
pub(super) fn bare_name_ok(quoted: bool, parts: usize, catalog: bool) -> bool {
    !quoted && if catalog { parts <= 2 } else { parts == 1 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CatalogName {
    UserById,
    IndexDef,
    GetExpr,
    UnlockAll,
    ExpandArray,
    Other,
}

/// None denotes a bare reference, distinct from an empty argument list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match name {
        CatalogName::UserById => count == Some(1usize),
        CatalogName::IndexDef => count == Some(1usize) || count == Some(3usize),
        CatalogName::GetExpr => count is None || count == Some(2usize) || count == Some(3usize),
        CatalogName::UnlockAll => count == Some(0usize),
        CatalogName::ExpandArray => count is None || count == Some(1usize),
        CatalogName::Other => false,
    },
))]
pub(super) fn arity_ok(name: CatalogName, count: Option<usize>) -> bool {
    match name {
        CatalogName::UserById => matches!(count, Some(1)),
        CatalogName::IndexDef => matches!(count, Some(1) | Some(3)),
        CatalogName::GetExpr => matches!(count, None | Some(2) | Some(3)),
        CatalogName::UnlockAll => matches!(count, Some(0)),
        CatalogName::ExpandArray => matches!(count, None | Some(1)),
        CatalogName::Other => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CatalogAnswer {
    Unresolved,
    Invalid,
    User,
    Null,
}

/// Preserve the distinction between an unknown name and a malformed call.
/// A wildcard is rejected before resolving even an unknown unquoted name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unresolved <==> (quoted || parts > 2 || (!wildcard && (name is Other ||
        (count is None && !(name is GetExpr) && !(name is ExpandArray))))),
    out is User <==> (!quoted && parts <= 2 && !wildcard && name is UserById && count == Some(1usize) && column),
    out is Null <==> (!quoted && parts <= 2 && !wildcard && (
        (name is IndexDef && (count == Some(1usize) || count == Some(3usize)))
        || (name is GetExpr && (count is None || count == Some(2usize) || count == Some(3usize)))
        || (name is UnlockAll && count == Some(0usize))
        || (name is ExpandArray && (count is None || count == Some(1usize))))),
))]
pub(super) fn constant_written(
    name: CatalogName,
    quoted: bool,
    parts: usize,
    count: Option<usize>,
    wildcard: bool,
    column: bool,
) -> CatalogAnswer {
    if quoted || parts > 2 {
        return CatalogAnswer::Unresolved;
    }
    if wildcard {
        return CatalogAnswer::Invalid;
    }
    if !arity_ok(name, count) {
        return match (name, count) {
            (CatalogName::Other, _) | (_, None) => CatalogAnswer::Unresolved,
            _ => CatalogAnswer::Invalid,
        };
    }
    match name {
        CatalogName::UserById if column => CatalogAnswer::User,
        CatalogName::UserById => CatalogAnswer::Invalid,
        _ => CatalogAnswer::Null,
    }
}

/// A precision token is nonempty and contains only ASCII digits.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the byte index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (bytes@.len() > 0 && forall|i: int| 0 <= i < bytes@.len() ==> 48 <= #[trigger] bytes@[i] <= 57),
))]
pub(super) fn precision_ok(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> 48 <= #[trigger] bytes@[i] <= 57,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] < b'0' || bytes[at] > b'9' {
            return false;
        }
        at += 1;
    }
    at != 0
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Visibility {
    Hidden,
    Plain,
    Unquoted,
    Unqualified,
    Public,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((parts == 1 || parts == 2) && !(visibility is Hidden)
        && (!quoted || visibility is Public || visibility is Unqualified)
        && (parts == 1 || visibility is Public || visibility is Unquoted)),
))]
pub(super) fn name_allowed(visibility: Visibility, quoted: bool, parts: usize) -> bool {
    if parts == 0 || parts > 2 {
        return false;
    }
    match visibility {
        Visibility::Hidden => false,
        Visibility::Plain => parts == 1 && !quoted,
        Visibility::Unquoted => !quoted,
        Visibility::Unqualified => parts == 1,
        Visibility::Public => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!over && !filter && !within_group && !quantified && !ordered),
))]
pub(super) fn is_modified(over: bool, filter: bool, within_group: bool, quantified: bool, ordered: bool) -> bool {
    over || filter || within_group || quantified || ordered
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ScalarRefusal { Aggregate, Modifier }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum LengthUnit<T> { Default, Written(T), InvalidTreatment }

/// Only calls without a written unit can resolve to catalog constants.
/// A catalog refusal is also final.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        unit is Default ==> call_requires(lookup, ()),
        unit is Default && call_ensures(lookup, (), None::<T>) ==> call_requires(bind, (unit, false)),
        !(unit is Default) ==> call_requires(bind, (unit, true)),
    ensures
        unit is Default ==> call_ensures(lookup, (), Some(out))
            || (call_ensures(lookup, (), None::<T>) && call_ensures(bind, (unit, false), out)),
        !(unit is Default) ==> call_ensures(bind, (unit, true), out),
))]
pub(super) fn scalar_binding_step<U, T, C: FnOnce() -> Option<T>, B: FnOnce(LengthUnit<U>, bool) -> T>(
    unit: LengthUnit<U>, lookup: C, bind: B,
) -> T {
    match unit {
        LengthUnit::Default => match lookup() {
            Some(answer) => answer,
            None => bind(unit, false),
        },
        LengthUnit::Written(_) | LengthUnit::InvalidTreatment => bind(unit, true),
    }
}

/// Resolve the length function only after all arguments have bound successfully.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        unit matches LengthUnit::Written(name) ==> call_requires(resolve, (name,)),
        unit is InvalidTreatment ==> call_requires(reject, ()),
    ensures match unit {
        LengthUnit::Default => out == Ok::<S, E>(scalar),
        LengthUnit::Written(name) => call_ensures(resolve, (name,), out),
        LengthUnit::InvalidTreatment => out matches Err(error) && call_ensures(reject, (), error),
    },
))]
pub(super) fn unit_function_step<U, S, E, F: FnOnce(U) -> Result<S, E>, R: FnOnce() -> E>(
    unit: LengthUnit<U>, scalar: S, resolve: F, reject: R,
) -> Result<S, E> {
    match unit {
        LengthUnit::Default => Ok(scalar),
        LengthUnit::Written(name) => resolve(name),
        LengthUnit::InvalidTreatment => Err(reject()),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn written_units_bypass_constants_and_defer_treatment_errors() {
    use LengthUnit::{Default, InvalidTreatment, Written};
    for answer in [Ok(1), Err(2)] {
        assert_eq!(scalar_binding_step(Default::<u8>, || Some(answer), |_, _| panic!()), answer);
    }
    assert_eq!(scalar_binding_step(Default::<u8>, || None, |unit, explicit| (unit, explicit)), (Default, false));
    for (unit, expected) in [(Written(3), Ok(3)), (InvalidTreatment, Err(4))] {
        let answer = scalar_binding_step(unit, || panic!(), |unit, explicit| {
            assert!(explicit);
            unit_function_step(unit, 1, Ok, || 4)
        });
        assert_eq!(answer, expected);
    }
    assert_eq!(unit_function_step(Default::<u8>, 1, |_| panic!(), || 4), Ok(1));
    assert_eq!(unit_function_step(Written(3), 1, Err, || panic!()), Err(3));
    assert_eq!(unit_function_step(InvalidTreatment::<u8>, 1, |_| panic!(), || 4), Err(4));
}

/// Name and modifier refusals precede argument binding.
/// A written unit suppresses constant lookup, but its treatment is checked after the arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out matches Err(ScalarRefusal::Aggregate)) <==> aggregate,
    (out matches Err(ScalarRefusal::Modifier)) <==> (!aggregate && modified),
    (out matches Ok(LengthUnit::Default)) <==> (!aggregate && !modified && units is None),
    (out matches Ok(LengthUnit::InvalidTreatment)) <==> (!aggregate && !modified && units is Some && treatment),
    out matches Ok(LengthUnit::Written(unit)) ==> units == Some(unit) && !treatment,
))]
pub(super) fn scalar_syntax<T>(
    aggregate: bool, modified: bool, units: Option<T>, treatment: bool,
) -> Result<LengthUnit<T>, ScalarRefusal> {
    if aggregate { return Err(ScalarRefusal::Aggregate); }
    if modified { return Err(ScalarRefusal::Modifier); }
    match units {
        None => Ok(LengthUnit::Default),
        Some(_) if treatment => Ok(LengthUnit::InvalidTreatment),
        Some(unit) => Ok(LengthUnit::Written(unit)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scalar_syntax_preserves_refusal_order_and_the_written_unit() {
    use LengthUnit::{Default, InvalidTreatment, Written};
    use ScalarRefusal::{Aggregate, Modifier};
    assert_eq!(scalar_syntax(true, true, Some(7), true), Err(Aggregate));
    assert_eq!(scalar_syntax(false, true, Some(7), true), Err(Modifier));
    assert_eq!(scalar_syntax(false, false, Some(7), true), Ok(InvalidTreatment));
    assert_eq!(scalar_syntax(false, false, Some(7), false), Ok(Written(7)));
    assert_eq!(scalar_syntax(false, false, None::<u8>, true), Ok(Default));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn catalog_constants_distinguish_bare_references_empty_calls_and_wildcards() {
    use CatalogAnswer::*;
    use CatalogName::*;
    assert_eq!(constant_written(GetExpr, false, 1, None, false, false), Null);
    assert_eq!(constant_written(GetExpr, false, 1, Some(0), false, false), Invalid);
    assert_eq!(constant_written(UnlockAll, false, 2, None, false, false), Unresolved);
    assert_eq!(constant_written(UnlockAll, false, 2, Some(0), false, false), Null);
    assert_eq!(constant_written(UserById, false, 1, Some(1), false, true), User);
    assert_eq!(constant_written(UserById, false, 1, Some(1), false, false), Invalid);
    assert_eq!(constant_written(Other, false, 1, Some(1), true, false), Invalid);
    assert_eq!(constant_written(Other, true, 1, Some(1), true, false), Unresolved);
    assert_eq!(constant_written(IndexDef, false, 3, Some(1), true, false), Unresolved);
    assert!(!bare_name_ok(true, 1, true));
    assert!(bare_name_ok(false, 2, true));
    assert!(!bare_name_ok(false, 2, false));
    assert!(name_allowed(Visibility::Public, true, 2));
    assert!(!name_allowed(Visibility::Unquoted, true, 2));
    assert!(!name_allowed(Visibility::Unqualified, false, 2));
    assert!(!name_allowed(Visibility::Public, false, 3));
    assert!(precision_ok(b"0123456789"));
    assert!(!precision_ok(b""));
    assert!(!precision_ok(b"-1"));
    assert!(!precision_ok(b"2.0"));
    assert!(!precision_ok("1４".as_bytes()));
    assert!(is_modified(false, false, false, false, true));
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AggregateCall {
    Ordinary,
    Window,
    InvalidTreatment,
}

/// A window call is refused here before the ordinary aggregate grammar is checked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Window <==> over,
    out is InvalidTreatment <==> (!over && (treatment || units)),
    out is Ordinary <==> (!over && !treatment && !units),
))]
pub(super) fn aggregate_call(over: bool, treatment: bool, units: bool) -> AggregateCall {
    if over {
        AggregateCall::Window
    } else if treatment || units {
        AggregateCall::InvalidTreatment
    } else {
        AggregateCall::Ordinary
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AggregateForm {
    Array,
    OrderedCollect,
    CountStar,
    SupportsDistinct,
    AllOnly,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Quantifier {
    All,
    Distinct,
    Invalid,
    Unsupported,
}

/// Argument ordering is bound before reporting an invalid set quantifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (count == 0 || form is Array || form is OrderedCollect),
))]
pub(super) fn aggregate_order_allowed(form: AggregateForm, count: usize) -> bool {
    count == 0 || matches!(form, AggregateForm::Array) || matches!(form, AggregateForm::OrderedCollect)
}

/// An explicit ALL differs from omitting a quantifier on ARRAY_AGG, ordered ST_Collect and COUNT(*).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is All <==> (written is None || (written == Some(false) && (form is SupportsDistinct || form is AllOnly))),
    out is Distinct <==> (written == Some(true) && form is SupportsDistinct),
    out is Invalid <==> (written is Some && (form is Array || form is OrderedCollect || form is CountStar)),
    out is Unsupported <==> (written == Some(true) && form is AllOnly),
))]
pub(super) fn quantifier(form: AggregateForm, written: Option<bool>) -> Quantifier {
    match (form, written) {
        (_, None) => Quantifier::All,
        (AggregateForm::Array | AggregateForm::OrderedCollect | AggregateForm::CountStar, _) => Quantifier::Invalid,
        (_, Some(false)) => Quantifier::All,
        (AggregateForm::SupportsDistinct, Some(true)) => Quantifier::Distinct,
        (AggregateForm::AllOnly, Some(true)) => Quantifier::Unsupported,
    }
}

/// A nonempty set of exact numeric input types, ignoring nullable legs.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SumInputs {
    Integers,
    Decimals,
    Mixed,
}

/// Every integer and decimal combination needs an exact common decimal cast.
/// Combining more legs cannot drop either kind once encountered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Integers <==> (left is Integers && right is Integers),
    out is Decimals <==> (left is Decimals && right is Decimals),
    out is Mixed <==> (left is Mixed || right is Mixed || left != right),
))]
pub(super) fn sum_widens(left: SumInputs, right: SumInputs) -> SumInputs {
    match (left, right) {
        (SumInputs::Integers, SumInputs::Integers) => SumInputs::Integers,
        (SumInputs::Decimals, SumInputs::Decimals) => SumInputs::Decimals,
        _ => SumInputs::Mixed,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aggregate_syntax_keeps_omission_separate_from_explicit_all() {
    use AggregateForm::*;
    use Quantifier::*;
    assert_eq!(aggregate_call(true, true, true), AggregateCall::Window);
    assert_eq!(aggregate_call(false, false, true), AggregateCall::InvalidTreatment);
    assert!(aggregate_order_allowed(Array, 1));
    assert!(!aggregate_order_allowed(CountStar, 1));
    assert!(aggregate_order_allowed(SupportsDistinct, 0));
    assert!(aggregate_order_allowed(OrderedCollect, 1));
    for form in [Array, OrderedCollect, CountStar] {
        assert_eq!(quantifier(form, None), All);
        assert_eq!(quantifier(form, Some(false)), Invalid);
        assert_eq!(quantifier(form, Some(true)), Invalid);
    }
    assert_eq!(quantifier(SupportsDistinct, Some(true)), Distinct);
    assert_eq!(quantifier(AllOnly, Some(true)), Unsupported);
    assert_eq!(quantifier(AllOnly, Some(false)), All);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn exact_sum_cast_survives_additional_input_types() {
    use SumInputs::*;
    assert_eq!(sum_widens(Integers, Integers), Integers);
    assert_eq!(sum_widens(Decimals, Decimals), Decimals);
    for (first, second) in [(Decimals, Integers), (Integers, Decimals)] {
        let both = sum_widens(first, second);
        assert_eq!(both, Mixed);
        assert_eq!(sum_widens(both, first), Mixed);
        assert_eq!(sum_widens(second, both), Mixed);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "pg_get_userbyid"@ { CatalogName::UserById }
        else if name@ == "pg_get_indexdef"@ { CatalogName::IndexDef }
        else if name@ == "pg_get_expr"@ { CatalogName::GetExpr }
        else if name@ == "pg_advisory_unlock_all"@ { CatalogName::UnlockAll }
        else if name@ == "_pg_expandarray"@ { CatalogName::ExpandArray }
        else { CatalogName::Other },
))]
pub(super) fn catalog_step(name: &str) -> CatalogName {
    if name == "pg_get_userbyid" { return CatalogName::UserById; }
    if name == "pg_get_indexdef" { return CatalogName::IndexDef; }
    if name == "pg_get_expr" { return CatalogName::GetExpr; }
    if name == "pg_advisory_unlock_all" { return CatalogName::UnlockAll; }
    if name == "_pg_expandarray" { return CatalogName::ExpandArray; }
    CatalogName::Other
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum QuantifierIssue { Invalid, Unsupported }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match quantifier {
        Quantifier::All => Ok(false),
        Quantifier::Distinct => Ok(true),
        Quantifier::Invalid => Err(QuantifierIssue::Invalid),
        Quantifier::Unsupported => Err(QuantifierIssue::Unsupported),
    },
))]
pub(super) fn distinct_flag(quantifier: Quantifier) -> Result<bool, QuantifierIssue> {
    match quantifier {
        Quantifier::All => Ok(false),
        Quantifier::Distinct => Ok(true),
        Quantifier::Invalid => Err(QuantifierIssue::Invalid),
        Quantifier::Unsupported => Err(QuantifierIssue::Unsupported),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match answer {
        CatalogAnswer::Unresolved => Ok(None),
        CatalogAnswer::Invalid => Err(()),
        CatalogAnswer::User => Ok(Some(user)),
        CatalogAnswer::Null => Ok(Some(null)),
    },
))]
pub(super) fn catalog_literal<T>(answer: CatalogAnswer, user: T, null: T) -> Result<Option<T>, ()> {
    match answer {
        CatalogAnswer::Unresolved => Ok(None),
        CatalogAnswer::Invalid => Err(()),
        CatalogAnswer::User => Ok(Some(user)),
        CatalogAnswer::Null => Ok(Some(null)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (percentile && explicit_nulls),
))]
pub(super) fn ignored_null_order(percentile: bool, explicit_nulls: bool) -> bool {
    percentile && explicit_nulls
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (literal && !null && !undefined),
))]
pub(super) fn known_argument(literal: bool, null: bool, undefined: bool) -> bool {
    literal && !null && !undefined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> names.len() == 2,
    out matches Some(schema) ==> names.len() == 2 && *schema == names@[0],
))]
pub(super) fn function_schema<T>(names: &[T]) -> Option<&T> {
    match names {
        [schema, _] => Some(schema),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires prior matches Some(value) ==> call_requires(promote, (value, scalar)),
    ensures
        prior is None ==> out == Some(scalar),
        prior matches Some(value) ==> call_ensures(promote, (value, scalar), out),
))]
pub(super) fn promote_input<T, F: FnOnce(T, T) -> Option<T>>(prior: Option<T>, scalar: T, promote: F) -> Option<T> {
    match prior {
        None => Some(scalar),
        Some(value) => promote(value, scalar),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aggregate_and_catalog_decisions_keep_refusals_distinct() {
    assert_eq!(distinct_flag(Quantifier::Invalid), Err(QuantifierIssue::Invalid));
    assert_eq!(distinct_flag(Quantifier::Unsupported), Err(QuantifierIssue::Unsupported));
    assert_eq!(distinct_flag(Quantifier::All), Ok(false));
    assert_eq!(catalog_literal(CatalogAnswer::Null, 1, 0), Ok(Some(0)));
    assert_eq!(catalog_literal(CatalogAnswer::Unresolved, 1, 0), Ok(None));
    assert_eq!(catalog_literal(CatalogAnswer::Invalid, 1, 0), Err(()));
    assert!(!known_argument(true, false, true));
    assert!(known_argument(true, false, false));
    assert!(!ignored_null_order(false, true));
    assert_eq!(function_schema(&[1, 2]), Some(&1));
    assert_eq!(function_schema(&[1, 2, 3]), None);
    assert_eq!(promote_input(Some(2), 3, |a, b| Some(a + b)), Some(5));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == seq![left, right],
))]
pub(super) fn pair_arguments<T>(left: T, right: T) -> Vec<T> {
    let mut args = Vec::with_capacity(2);
    args.push(left);
    args.push(right);
    args
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == seq![value, low, high],
))]
pub(super) fn range_children<T>(value: T, low: T, high: T) -> Vec<T> {
    let mut children = Vec::with_capacity(3);
    children.push(value);
    children.push(low);
    children.push(high);
    children
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn paired_operands_and_ranges_retain_expression_order() {
    assert_eq!(pair_arguments(8, 3), [8, 3]);
    assert_eq!(range_children(8, 3, 10), [8, 3, 10]);
}
