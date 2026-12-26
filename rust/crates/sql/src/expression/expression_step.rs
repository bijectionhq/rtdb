//! Decisions that determine whether binding an expression may attach a query effect.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EffectDemand {
    Scalar,
    Projection,
    Coalesce,
    NullOnly,
    ArrayShape,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArgumentUse {
    ArrayBounds,
    NullOnly,
    Coalesce,
    Nullif,
    Format,
    Scalar,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArgumentRule {
    Shape,
    NullOnly,
    Coalesce,
    Forward,
    Scalar,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
        EffectDemand::NullOnly | EffectDemand::Coalesce if null_result => SleepAnswer::Null,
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

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
