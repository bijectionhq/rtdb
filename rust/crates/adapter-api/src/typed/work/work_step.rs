//! Evidence allowed on a completed or refused read.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TagFault {
    Unknown,
    Unspecified,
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
