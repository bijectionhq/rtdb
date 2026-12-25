//! Pure decision steps for disposal progress, error routing, reachability, condemned deadlines, and stray audits.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a completed disposal pass maps onto `DisposalStep`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DisposedOutcome {
    Gone,
    RemainingChildren,
    RemainingUntil,
}

/// How an error from driving a disposal maps onto deferral vs propagation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DisposedErrorKind {
    Defer,
    Propagate,
}

/// How a damaged-object error maps onto an operator incident.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DamageAction {
    Ignore,
    ObjectUnsettled,
    DisposalWaits,
}

/// What a single reverse birth-root reference requires during interrupted-birth settlement.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthRefAction {
    RefuseDirectly,
    QueueUnadmitted,
    CheckActive,
}

/// How a condemned object's deadline check decides incident raising and deadline tracking.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CondemnedVerdict {
    Ignore,
    RecordOnly,
    IncidentAndRecord,
}

/// How a fresh head probe classifies a stray audit candidate.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum StrayHeadVerdict {
    Present,
    Missing,
    Error,
}

/// Maps `DisposalProgress` plus whether disposing children remain onto the caller's step verdict.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    DisposedOutcome::Gone => is_gone && !has_disposing_children,
    DisposedOutcome::RemainingChildren => is_gone && has_disposing_children,
    DisposedOutcome::RemainingUntil => !is_gone,
}))]
pub(crate) fn judge_disposed_progress(is_gone: bool, has_disposing_children: bool) -> DisposedOutcome {
    if !is_gone {
        DisposedOutcome::RemainingUntil
    } else if has_disposing_children {
        DisposedOutcome::RemainingChildren
    } else {
        DisposedOutcome::Gone
    }
}

/// Maps an error from `drive_disposal` to either a retryable deferral or a propagated error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    DisposedErrorKind::Defer => uncertified || disposal_await || not_disposed || mark_lost,
    DisposedErrorKind::Propagate => !uncertified && !disposal_await && !not_disposed && !mark_lost,
}))]
pub(crate) fn judge_disposed_error(
    uncertified: bool,
    disposal_await: bool,
    not_disposed: bool,
    mark_lost: bool,
) -> DisposedErrorKind {
    if uncertified || disposal_await || not_disposed || mark_lost {
        DisposedErrorKind::Defer
    } else {
        DisposedErrorKind::Propagate
    }
}

/// Maps an error's damage/malformed flags and optional object key to the incident kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    DamageAction::Ignore => !is_damaged && !is_malformed,
    DamageAction::ObjectUnsettled => (is_damaged || is_malformed) && has_key,
    DamageAction::DisposalWaits => (is_damaged || is_malformed) && !has_key,
}))]
pub(crate) fn judge_damage_incident(is_damaged: bool, is_malformed: bool, has_key: bool) -> DamageAction {
    if !is_damaged && !is_malformed {
        DamageAction::Ignore
    } else if has_key {
        DamageAction::ObjectUnsettled
    } else {
        DamageAction::DisposalWaits
    }
}

/// Whether the currently read root register matches the cut's writer epoch and newest published root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (reg_epoch == cut_epoch && max_eq_target),
))]
pub(crate) fn register_matches_cut(reg_epoch: u64, cut_epoch: u64, max_eq_target: bool) -> bool {
    reg_epoch == cut_epoch && max_eq_target
}

/// Classifies a reverse birth-root reference from its child manifest flags.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    BirthRefAction::RefuseDirectly => birth_refused,
    BirthRefAction::QueueUnadmitted => !birth_refused && !birth_admitted,
    BirthRefAction::CheckActive => !birth_refused && birth_admitted,
}))]
pub(crate) fn judge_birth_reference(birth_refused: bool, birth_admitted: bool) -> BirthRefAction {
    if birth_refused {
        BirthRefAction::RefuseDirectly
    } else if !birth_admitted {
        BirthRefAction::QueueUnadmitted
    } else {
        BirthRefAction::CheckActive
    }
}

/// Decides whether a condemned file held by a disposed database raises an overdue incident and/or records its deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    CondemnedVerdict::Ignore => !has_any_reader || !has_erase_by,
    CondemnedVerdict::IncidentAndRecord => has_any_reader && has_erase_by && past_deadline && has_live_reader,
    CondemnedVerdict::RecordOnly => has_any_reader && has_erase_by && (!past_deadline || !has_live_reader),
}))]
pub(crate) fn judge_condemned_deadline(
    has_any_reader: bool,
    has_erase_by: bool,
    past_deadline: bool,
    has_live_reader: bool,
) -> CondemnedVerdict {
    if !has_any_reader || !has_erase_by {
        CondemnedVerdict::Ignore
    } else if past_deadline && has_live_reader {
        CondemnedVerdict::IncidentAndRecord
    } else {
        CondemnedVerdict::RecordOnly
    }
}

/// Returns the earlier of an optional existing timestamp and a newly observed deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= candidate,
    match current {
        Some(prev) => out <= prev && (out == prev || out == candidate),
        None => out == candidate,
    },
))]
pub(crate) fn earliest_timestamp(current: Option<i64>, candidate: i64) -> i64 {
    match current {
        Some(prev) => {
            if prev < candidate {
                prev
            } else {
                candidate
            }
        }
        None => candidate,
    }
}

/// Returns the later of a settled lease deadline and the next scheduled disposal pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= lease_micros && out >= next_pass_micros,
    out == lease_micros || out == next_pass_micros,
))]
pub(crate) fn later_timestamp(lease_micros: i64, next_pass_micros: i64) -> i64 {
    if lease_micros >= next_pass_micros {
        lease_micros
    } else {
        next_pass_micros
    }
}

/// Classifies a fresh `head_fresh` probe during a stray audit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    StrayHeadVerdict::Present => is_present_or_corrupt,
    StrayHeadVerdict::Missing => !is_present_or_corrupt && is_missing,
    StrayHeadVerdict::Error => !is_present_or_corrupt && !is_missing,
}))]
pub(crate) fn judge_stray_head(is_present_or_corrupt: bool, is_missing: bool) -> StrayHeadVerdict {
    if is_present_or_corrupt {
        StrayHeadVerdict::Present
    } else if is_missing {
        StrayHeadVerdict::Missing
    } else {
        StrayHeadVerdict::Error
    }
}

/// Whether a listed key remains a stray candidate after checking accounted keys and reachable keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!in_accounted && !in_reach),
))]
pub(crate) fn stray_candidate_kept(in_accounted: bool, in_reach: bool) -> bool {
    !in_accounted && !in_reach
}

/// Whether a non-spent family member is missing its birth record while rooted or begun.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!spent && !recorded && (rooted || begun)),
))]
pub(crate) fn member_missing_birth_record(spent: bool, recorded: bool, rooted: bool, begun: bool) -> bool {
    !spent && !recorded && (rooted || begun)
}

/// Whether streaming reachability must walk storage before calling the kernel removal decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (coverage_known && !unsettled),
))]
pub(crate) fn should_stream_reach(coverage_known: bool, unsettled: bool) -> bool {
    coverage_known && !unsettled
}

/// Whether a final-retirement pass still leaves pending work.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (held || settled_pending > 0usize),
))]
pub(crate) fn final_retirement_pending(held: bool, settled_pending: usize) -> bool {
    held || settled_pending > 0
}

/// Whether any lineage condition holds a database's disposal back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (live_children || pending_edit || has_edges || owes_loss),
))]
pub(crate) fn lineage_holds_present(
    live_children: bool,
    pending_edit: bool,
    has_edges: bool,
    owes_loss: bool,
) -> bool {
    live_children || pending_edit || has_edges || owes_loss
}

/// Computes the next disposal pass timestamp from current wall time and pace without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    i64::MIN <= now_micros + pace_micros && now_micros + pace_micros <= i64::MAX
        ==> out == now_micros + pace_micros,
    now_micros + pace_micros > i64::MAX ==> out == i64::MAX,
    now_micros + pace_micros < i64::MIN ==> out == i64::MIN,
))]
pub(crate) fn next_disposal_micros(now_micros: i64, pace_micros: i64) -> i64 {
    if pace_micros >= 0 {
        if now_micros <= i64::MAX - pace_micros {
            now_micros + pace_micros
        } else {
            i64::MAX
        }
    } else if now_micros >= i64::MIN - pace_micros {
        now_micros + pace_micros
    } else {
        i64::MIN
    }
}

/// Computes the graph-entry budget cost of projecting one family member (`1 + 3 * (live + incoming + outgoing)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(cost) => cost as int == 1 + 3 * (live_len as int + (if has_incoming { 1int } else { 0int }) + outgoing_len as int),
    None => 1 + 3 * (live_len as int + (if has_incoming { 1int } else { 0int }) + outgoing_len as int) > usize::MAX as int,
}))]
pub(crate) fn graph_member_entries(
    live_len: usize,
    has_incoming: bool,
    outgoing_len: usize,
) -> Option<usize> {
    let inc: usize = if has_incoming { 1 } else { 0 };
    if live_len > usize::MAX - inc {
        return None;
    }
    let a = live_len + inc;
    if outgoing_len > usize::MAX - a {
        return None;
    }
    let sum = a + outgoing_len;
    if sum > (usize::MAX - 1) / 3 {
        return None;
    }
    Some(1 + 3 * sum)
}
