//! Evidence allowed on a completed or refused read.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TagFault {
    Unknown,
    Unspecified,
}

/// Submit reports share the message but cannot supply a read's access or executor tags.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> submit,
        out matches Some(tags) ==> tags == (access, executor),
))]
pub(super) fn read_tags(submit: bool, access: i32, executor: i32) -> Option<(i32, i32)> {
    if submit { None } else { Some((access, executor)) }
}

/// A required tag must be both recognized by protobuf and assigned a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match decoded {
        Err(_) => out == Err::<T, TagFault>(TagFault::Unknown),
        Ok(None) => out == Err::<T, TagFault>(TagFault::Unspecified),
        Ok(Some(value)) => out == Ok::<T, TagFault>(value),
    },
))]
pub(super) fn required<T, E>(decoded: Result<Option<T>, E>) -> Result<T, TagFault> {
    match decoded {
        Err(_) => Err(TagFault::Unknown),
        Ok(None) => Err(TagFault::Unspecified),
        Ok(Some(value)) => Ok(value),
    }
}

/// Encoding preserves the first alternatives in their original order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if items@.len() <= limit { items@ } else { items@.take(limit as int) },
))]
pub(super) fn reported<T>(items: &[T], limit: usize) -> &[T] {
    if items.len() <= limit { items } else { items.split_at(limit).0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count <= limit,
))]
pub(super) fn alternatives_fit(count: usize, limit: usize) -> bool {
    count <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fallback ==> exact),
))]
pub(super) fn reason_fits(exact: bool, fallback: bool) -> bool {
    exact || !fallback
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Receipt<T> {
    Described,
    Unexpected,
    Missing,
    Check(T),
}

/// A metadata answer carries no plan. Every other completed read must present the original receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Described <==> !expect_plan && plan is None,
        out is Unexpected <==> !expect_plan && plan is Some,
        out is Missing <==> expect_plan && plan is None,
        out is Check <==> expect_plan && plan is Some,
        out matches Receipt::Check(value) ==> plan == Some(value),
))]
pub(super) fn receipt<T>(expect_plan: bool, plan: Option<T>) -> Receipt<T> {
    match (expect_plan, plan) {
        (false, None) => Receipt::Described,
        (false, Some(_)) => Receipt::Unexpected,
        (true, None) => Receipt::Missing,
        (true, Some(plan)) => Receipt::Check(plan),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (spatial && typed && left + right == total && (right > 0 ==> probes > 0)),
))]
pub(super) fn joined(spatial: bool, typed: bool, left: u64, right: u64, total: u64, probes: u64) -> bool {
    spatial && typed && left.checked_add(right) == Some(total) && (probes != 0 || right == 0)
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Join {
    pub spatial: bool,
    pub typed: bool,
    pub left: u64,
    pub right: u64,
    pub total: u64,
    pub probes: u64,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CompletionFault {
    Fallback,
    Join,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn accounts_for_rows(join: Option<Join>) -> bool {
    match join {
        None => true,
        Some(j) => j.spatial && j.typed && j.left + j.right == j.total && (j.right == 0 || j.probes > 0),
    }
}
}

/// Check the declared precision before the join, and both before opening any plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(CompletionFault::Fallback) <==> (fallback && !exact),
    out == Err(CompletionFault::Join) <==> ((exact || !fallback) && !accounts_for_rows(join)),
    out is Ok <==> ((exact || !fallback) && accounts_for_rows(join)),
))]
pub(super) fn completion(exact: bool, fallback: bool, join: Option<Join>) -> Result<(), CompletionFault> {
    if !reason_fits(exact, fallback) { return Err(CompletionFault::Fallback); }
    if let Some(j) = join {
        if !joined(j.spatial, j.typed, j.left, j.right, j.total, j.probes) { return Err(CompletionFault::Join); }
    }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        !submit && !plan && !join && rows == 0 && fallback == 0 && !primary && !secondary
    ),
))]
pub(super) fn refused(
    submit: bool, plan: bool, join: bool, rows: u64, fallback: i32, primary: bool, secondary: bool,
) -> bool {
    !(submit || plan || join || rows != 0 || fallback != 0 || primary || secondary)
}

/// Only a fused or joined distance plan can use both kinds of vector evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        (exact || (!fallback && (approximate || fused || (distance && join))))
        && (!fallback || (exact && (vector_exact || fused || (distance && join))))
    ),
))]
pub(super) fn precision(
    exact: bool, fallback: bool, join: bool, distance: bool, fused: bool, approximate: bool, vector_exact: bool,
) -> bool {
    let both = fused || (distance && join);
    if exact {
        !fallback || vector_exact || both
    } else {
        !fallback && (approximate || both)
    }
}

/// Executor families that share access and strategy requirements.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Requirement {
    Any,
    IndexCount,
    IndexRows,
    Primary,
    Scan,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        rule is Any
        || ((rule is IndexCount || rule is IndexRows) && ordered)
        || (rule is Primary && primary)
        || (rule is Scan && whole)
    ),
))]
pub(super) fn permits_access(rule: Requirement, ordered: bool, primary: bool, whole: bool) -> bool {
    match rule {
        Requirement::Any => true,
        Requirement::IndexCount | Requirement::IndexRows => ordered,
        Requirement::Primary => primary,
        Requirement::Scan => whole,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        rule is Any
        || (rule is IndexCount && grouped)
        || (rule is IndexRows && seek)
        || (rule is Primary && (columnar || key))
        || (rule is Scan && scan)
    ),
))]
pub(super) fn permits_strategy(
    rule: Requirement, grouped: bool, seek: bool, columnar: bool, key: bool, scan: bool,
) -> bool {
    match rule {
        Requirement::Any => true,
        Requirement::IndexCount => grouped,
        Requirement::IndexRows => seek,
        Requirement::Primary => columnar || key,
        Requirement::Scan => scan,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Access {
    Empty, Place, Primary, Ordered, Units, Whole, Text, ExactVector, ApproximateVector, Spatial, Fusion, Total,
}

/// Join planning, window planning and non-index grouping are never standalone read evidence.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Choice {
    Empty, Place, Key, Columnar, Seek, Grouped, Units, Scan, Text, ExactVector, ApproximateVector,
    Region, Distance, Fusion, OtherOperator,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn supports(access: Access, choice: Choice) -> bool {
    match choice {
        Choice::Empty => access is Empty,
        Choice::Place => access is Place,
        Choice::Key | Choice::Columnar => access is Primary,
        Choice::Seek => access is Ordered,
        Choice::Grouped => access is Ordered || access is Total,
        Choice::Units => access is Units,
        Choice::Scan => access is Whole,
        Choice::Text => access is Text,
        Choice::ExactVector => access is ExactVector,
        Choice::ApproximateVector => access is ApproximateVector,
        Choice::Region | Choice::Distance => access is Spatial,
        Choice::Fusion => access is Fusion,
        Choice::OtherOperator => false,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == supports(access, choice),
))]
pub(super) fn supports_access(access: Access, choice: Choice) -> bool {
    match access {
        Access::Empty => matches!(choice, Choice::Empty),
        Access::Place => matches!(choice, Choice::Place),
        Access::Primary => matches!(choice, Choice::Key | Choice::Columnar),
        Access::Ordered => matches!(choice, Choice::Seek | Choice::Grouped),
        Access::Units => matches!(choice, Choice::Units),
        Access::Whole => matches!(choice, Choice::Scan),
        Access::Text => matches!(choice, Choice::Text),
        Access::ExactVector => matches!(choice, Choice::ExactVector),
        Access::ApproximateVector => matches!(choice, Choice::ApproximateVector),
        Access::Spatial => matches!(choice, Choice::Region | Choice::Distance),
        Access::Fusion => matches!(choice, Choice::Fusion),
        Access::Total => matches!(choice, Choice::Grouped),
    }
}

/// The access, executor and precision checks must all hold of the same chosen strategy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        formed && supports(access, choice)
        && (rule is Any || (rule is IndexCount && choice is Grouped)
            || (rule is IndexRows && choice is Seek)
            || (rule is Primary && (choice is Key || choice is Columnar))
            || (rule is Scan && choice is Scan))
        && (exact || choice is ApproximateVector || choice is Fusion || (join && choice is Distance))
        && (!fallback || (exact && (choice is ExactVector || choice is Fusion || (join && choice is Distance))))
    ),
))]
pub(super) fn plan_matches(
    formed: bool, access: Access, choice: Choice, rule: Requirement, exact: bool, fallback: bool, join: bool,
) -> bool {
    formed && supports_access(access, choice)
        && permits_strategy(
            rule, matches!(choice, Choice::Grouped), matches!(choice, Choice::Seek),
            matches!(choice, Choice::Columnar), matches!(choice, Choice::Key), matches!(choice, Choice::Scan),
        )
        && precision(
            exact, fallback, join, matches!(choice, Choice::Distance), matches!(choice, Choice::Fusion),
            matches!(choice, Choice::ApproximateVector), matches!(choice, Choice::ExactVector),
        )
}
