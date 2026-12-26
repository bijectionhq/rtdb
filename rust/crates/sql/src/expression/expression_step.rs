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
