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

/// Optional query evidence relaxes only the unspecified-tag refusal.
/// A number outside the protobuf enum is still an error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match decoded {
        Err(_) => out == Err::<Option<T>, TagFault>(TagFault::Unknown),
        Ok(value) => out == Ok::<Option<T>, TagFault>(value),
    },
))]
pub(super) fn optional_tag_step<T, E>(decoded: Result<Option<T>, E>) -> Result<Option<T>, TagFault> {
    match required(decoded) {
        Ok(value) => Ok(Some(value)),
        Err(TagFault::Unspecified) => Ok(None),
        Err(TagFault::Unknown) => Err(TagFault::Unknown),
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

/// A decoder must reject an oversized list before reserving space.
/// Unlike the encoder it cannot truncate the evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if items@.len() <= limit { Some(items) } else { None },
))]
pub(super) fn alternatives_step<T>(items: &[T], limit: usize) -> Option<&[T]> {
    if alternatives_fit(items.len(), limit) { Some(items) } else { None }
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SPATIAL: i32 = 9;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const TYPED_PAGES: i32 = 1;

/// A join requires an explicit typed executor even though a standalone read may omit it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (access == 9 && executor == 1 && left + right == total && (right > 0 ==> probes > 0)),
))]
pub(super) fn joined_step(access: i32, executor: i32, left: u64, right: u64, total: u64, probes: u64) -> bool {
    access == SPATIAL && executor == TYPED_PAGES && left.checked_add(right) == Some(total) && (probes != 0 || right == 0)
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Join {
    pub access: i32,
    pub executor: i32,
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
        Some(j) => j.access == SPATIAL && j.executor == TYPED_PAGES
            && j.left + j.right == j.total && (j.right == 0 || j.probes > 0),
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
        if !joined_step(j.access, j.executor, j.left, j.right, j.total, j.probes) { return Err(CompletionFault::Join); }
    }
    Ok(())
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReceiptFault {
    Completion(CompletionFault),
    Unexpected,
    Missing,
}

/// Precision and row accounting take precedence even when the receipt itself is missing or unexpected.
/// A successful metadata read has no receipt. Every other success preserves the original plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if fallback && !exact {
        Err(ReceiptFault::Completion(CompletionFault::Fallback))
    } else if !accounts_for_rows(join) {
        Err(ReceiptFault::Completion(CompletionFault::Join))
    } else if expect_plan && plan is None {
        Err(ReceiptFault::Missing)
    } else if !expect_plan && plan is Some {
        Err(ReceiptFault::Unexpected)
    } else {
        Ok(plan)
    },
))]
pub(super) fn completed_receipt_step<T>(
    exact: bool, fallback: bool, join: Option<Join>, expect_plan: bool, plan: Option<T>,
) -> Result<Option<T>, ReceiptFault> {
    if let Err(fault) = completion(exact, fallback, join) {
        return Err(ReceiptFault::Completion(fault));
    }
    match receipt(expect_plan, plan) {
        Receipt::Described => Ok(None),
        Receipt::Unexpected => Err(ReceiptFault::Unexpected),
        Receipt::Missing => Err(ReceiptFault::Missing),
        Receipt::Check(original) => Ok(Some(original)),
    }
}

/// Only a refusal free of completion evidence may expose its original access tag for decoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !submit && !plan && !join && rows == 0 && fallback == 0 && !indexes.0 && !indexes.1 {
        Some(access)
    } else { None },
))]
pub(super) fn refused_access_step(
    access: i32, submit: bool, plan: bool, join: bool, rows: u64, fallback: i32, indexes: (bool, bool),
) -> Option<i32> {
    let (primary, secondary) = indexes;
    if submit || plan || join || rows != 0 || fallback != 0 || primary || secondary {
        None
    } else {
        Some(access)
    }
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Method {
    TypedPages,
    IndexOnlyCount,
    IndexOnlyRows,
    LateMaterialize,
    PrimaryColumnar,
    PrimaryArrowFilter,
    StrictScan,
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

/// Ordered counts and rows use the same path but require different strategies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Any <==> method is TypedPages,
    out is IndexCount <==> method is IndexOnlyCount,
    out is IndexRows <==> (method is IndexOnlyRows || method is LateMaterialize),
    out is Primary <==> (method is PrimaryColumnar || method is PrimaryArrowFilter),
    out is Scan <==> method is StrictScan,
))]
pub(super) fn requirement_step(method: Method) -> Requirement {
    match method {
        Method::TypedPages => Requirement::Any,
        Method::IndexOnlyCount => Requirement::IndexCount,
        Method::IndexOnlyRows | Method::LateMaterialize => Requirement::IndexRows,
        Method::PrimaryColumnar | Method::PrimaryArrowFilter => Requirement::Primary,
        Method::StrictScan => Requirement::Scan,
    }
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
    Region, Distance, Fusion,
}

/// The access and strategy tags of evidence.proto are pinned by the codec tables.
/// A join, a window or a non-index grouping cannot stand for a standalone read strategy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 1 <= tag && tag <= 12,
    out == Some(Access::Empty) <==> (tag == 1),
    out == Some(Access::Place) <==> (tag == 2),
    out == Some(Access::Primary) <==> (tag == 12),
    out == Some(Access::Ordered) <==> (tag == 3),
    out == Some(Access::Units) <==> (tag == 4),
    out == Some(Access::Whole) <==> (tag == 5),
    out == Some(Access::Text) <==> (tag == 6),
    out == Some(Access::ExactVector) <==> (tag == 7),
    out == Some(Access::ApproximateVector) <==> (tag == 8),
    out == Some(Access::Spatial) <==> (tag == 9),
    out == Some(Access::Fusion) <==> (tag == 10),
    out == Some(Access::Total) <==> (tag == 11),
))]
pub(super) fn access_class(tag: i32) -> Option<Access> {
    match tag {
        1 => Some(Access::Empty),
        2 => Some(Access::Place),
        12 => Some(Access::Primary),
        3 => Some(Access::Ordered),
        4 => Some(Access::Units),
        5 => Some(Access::Whole),
        6 => Some(Access::Text),
        7 => Some(Access::ExactVector),
        8 => Some(Access::ApproximateVector),
        9 => Some(Access::Spatial),
        10 => Some(Access::Fusion),
        11 => Some(Access::Total),
        _ => None,
    }
}

/// Only a compatible execution can expose its original fallback tag for decoding.
/// Even an omitted executor needs a defined access path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (1 <= tag && tag <= 12 && match executor {
        None | Some(Requirement::Any) => true,
        Some(Requirement::IndexCount) | Some(Requirement::IndexRows) => tag == 3,
        Some(Requirement::Primary) => tag == 12,
        Some(Requirement::Scan) => tag == 5,
    }),
    out matches Some(original) ==> original == fallback,
))]
pub(super) fn fallback_tag_step(tag: i32, executor: Option<Requirement>, fallback: i32) -> Option<i32> {
    let Some(access) = access_class(tag) else { return None };
    if let Some(rule) = executor {
        if !permits_access(rule, matches!(access, Access::Ordered), matches!(access, Access::Primary), matches!(access, Access::Whole)) {
            return None;
        }
    }
    Some(fallback)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (1 <= tag && tag <= 7 || tag == 20 || 25 <= tag && tag <= 30),
    out == Some(Choice::Empty) <==> (tag == 1),
    out == Some(Choice::Key) <==> (tag == 2),
    out == Some(Choice::Seek) <==> (tag == 3),
    out == Some(Choice::Units) <==> (tag == 4),
    out == Some(Choice::Columnar) <==> (tag == 5),
    out == Some(Choice::Place) <==> (tag == 6),
    out == Some(Choice::Scan) <==> (tag == 7),
    out == Some(Choice::Grouped) <==> (tag == 20),
    out == Some(Choice::ApproximateVector) <==> (tag == 25),
    out == Some(Choice::ExactVector) <==> (tag == 26),
    out == Some(Choice::Region) <==> (tag == 27),
    out == Some(Choice::Distance) <==> (tag == 28),
    out == Some(Choice::Text) <==> (tag == 29),
    out == Some(Choice::Fusion) <==> (tag == 30),
))]
pub(super) fn strategy_class(tag: i32) -> Option<Choice> {
    match tag {
        1 => Some(Choice::Empty),
        2 => Some(Choice::Key),
        3 => Some(Choice::Seek),
        4 => Some(Choice::Units),
        5 => Some(Choice::Columnar),
        6 => Some(Choice::Place),
        7 => Some(Choice::Scan),
        20 => Some(Choice::Grouped),
        25 => Some(Choice::ApproximateVector),
        26 => Some(Choice::ExactVector),
        27 => Some(Choice::Region),
        28 => Some(Choice::Distance),
        29 => Some(Choice::Text),
        30 => Some(Choice::Fusion),
        _ => None,
    }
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

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn agrees_with_work(
    path: Option<Access>, strategy: Option<Choice>, executor: Option<Requirement>,
    exact: bool, fallback: bool, join: bool,
) -> bool {
    match (path, strategy) {
        (Some(access), Some(choice)) => {
            &&& supports(access, choice)
            &&& match executor {
                None | Some(Requirement::Any) => true,
                Some(Requirement::IndexCount) => choice is Grouped,
                Some(Requirement::IndexRows) => choice is Seek,
                Some(Requirement::Primary) => choice is Key || choice is Columnar,
                Some(Requirement::Scan) => choice is Scan,
            }
            &&& (exact || choice is ApproximateVector || choice is Fusion || (join && choice is Distance))
            &&& (!fallback || (exact && (choice is ExactVector || choice is Fusion || (join && choice is Distance))))
        },
        _ => false,
    }
}
}

/// A missing class rejects the plan. Only the executor can be absent, leaving the strategy unconstrained by it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (formed && agrees_with_work(path, strategy, executor, exact, fallback, join)),
))]
pub(super) fn plan_matches(
    formed: bool, path: Option<Access>, strategy: Option<Choice>, executor: Option<Requirement>,
    exact: bool, fallback: bool, join: bool,
) -> bool {
    let Some(access) = path else { return false };
    let Some(choice) = strategy else { return false };
    let rule = match executor {
        Some(rule) => rule,
        None => Requirement::Any,
    };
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct PlanWork {
    pub path: Option<Access>,
    pub executor: Option<Requirement>,
    pub exact: bool,
    pub fallback: bool,
    pub join: bool,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PlanFault {
    Malformed,
    Contradiction,
}

/// Structural faults take precedence over a contradiction with the enclosing read.
/// A standalone receipt has no enclosing execution to constrain its strategy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !formed {
        Err(PlanFault::Malformed)
    } else {
        match work {
            Some(w) if !agrees_with_work(w.path, strategy, w.executor, w.exact, w.fallback, w.join) =>
                Err(PlanFault::Contradiction),
            _ => Ok(plan),
        }
    },
))]
pub(super) fn checked_plan_step<T>(
    plan: T, formed: bool, strategy: Option<Choice>, work: Option<PlanWork>,
) -> Result<T, PlanFault> {
    if !formed {
        return Err(PlanFault::Malformed);
    }
    if let Some(w) = work {
        if !plan_matches(formed, w.path, strategy, w.executor, w.exact, w.fallback, w.join) {
            return Err(PlanFault::Contradiction);
        }
    }
    Ok(plan)
}
