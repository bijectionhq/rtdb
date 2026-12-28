// What a scope check under a suspension keeps (Lean `RTDB.Writer.Suspension` and `RTDB.Writer.SuspensionKind`).
use crate::{Db, ScopeRef, SuspensionFence};
use crate::scope_step::{ScopeVerdict, clears, judged, pool_allowed, scope_verdict, seat_live, snapshot_epoch};
use crate::seat_grant::{Narrowing, SeatGrant};
use vstd::prelude::*;

verus! {

/// After quarantine and resumption checks, the reader uses the standing's retirement
/// frontier and closing cut, even when the caller names a different epoch.
fn standing_reader_verdict(
    retired: u64, closing: Option<(ScopeRef, SuspensionFence)>, current: u64, named: u64,
) -> (out: ScopeVerdict)
    ensures out == judged(named, current, retired, closing.is_some(), false),
{
    let admission = crate::standing_step::admission(retired, closing);
    scope_verdict(named, current, admission.retired_through(), admission.is_suspended(), false)
}

/// Narrowing an ordinary seat names that seat until a fence is decided.
/// A pre-existing suspension keeps its own scope and optional fence even across a reseat.
fn a_narrowed_refusal_keeps_its_evidence(grant: SeatGrant, database_id: Db, writer_epoch: u64)
    -> (out: Option<(ScopeRef, Option<SuspensionFence>)>)
    ensures out == match grant {
        SeatGrant::Serving { .. } => Some((ScopeRef { database_id, writer_epoch }, None)),
        SeatGrant::ErasureOnly { scope: Some(held), fence, .. } => Some((held, fence)),
        SeatGrant::ErasureOnly { scope: None, fence, .. } => Some((ScopeRef { database_id, writer_epoch }, fence)),
    },
{
    let narrowed = grant.narrow(Narrowing::ToErasureOnly);
    let admission = narrowed.to_admission(database_id, writer_epoch);
    let ordinary = admission.allows_commit(false);
    assert(!ordinary);
    admission.suspension_evidence()
}

/// Checking the refreshed ordinary-read grant must not rebind a caller's stale epoch.
fn a_snapshot_preserves_the_callers_scope(
    pool: Option<bool>, owned_fence: Option<bool>, named: Option<u64>,
    current: u64, retired: u64, suspended: bool,
) -> (allowed: bool)
    ensures allowed == (
        pool != Some(false) && owned_fence == Some(false) && !suspended &&
        retired < current && (named == None || named == Some(current))
    ),
{
    if !pool_allowed(pool) || !seat_live(owned_fence) { return false; }
    let epoch = snapshot_epoch(named, current);
    matches!(scope_verdict(epoch, current, retired, suspended, false), ScopeVerdict::Admitted)
}

/// An admitted call names the epoch in force, which no resume retired.
proof fn an_admitted_call_names_the_live_epoch(named: u64, current: u64, retired: u64, suspended: bool, erasure: bool)
    requires judged(named, current, retired, suspended, erasure) == ScopeVerdict::Admitted,
    ensures named == current, current != 0, retired < named,
{
}

/// A suspension changes no answer to an erasure.
proof fn a_suspension_never_answers_an_erasure(named: u64, current: u64, retired: u64)
    ensures judged(named, current, retired, true, true) == judged(named, current, retired, false, true),
{
}

/// A retired epoch is told so whether or not the database is suspended, so its caller stops asking.
proof fn a_retired_epoch_is_told_before_the_suspension(named: u64, current: u64, retired: u64, suspended: bool, erasure: bool)
    requires retired != 0, named <= retired,
    ensures judged(named, current, retired, suspended, erasure) == ScopeVerdict::Retired,
{
}

/// Under an erase-only grant a record is allowed exactly where it is erasure, at every epoch.
proof fn an_erase_only_grant_commits_erasure_alone(grant: SeatGrant, database: Db, epoch: u64, erasure: bool)
    requires grant is ErasureOnly,
    ensures clears(grant.admission(database, epoch) is Suspended, erasure) == erasure,
{
}

/// `narrowed` is what `SeatGrant::narrow` ensures of `wide`. It allows no record and no call that `wide` refused.
proof fn a_narrowed_grant_allows_no_more(
    wide: SeatGrant, narrowed: SeatGrant, database: Db, epoch: u64, named: u64, erasure: bool,
)
    requires narrowed is ErasureOnly, narrowed.retired() == wide.retired(),
    ensures ({
        let before = wide.admission(database, epoch);
        let after = narrowed.admission(database, epoch);
        &&& clears(after is Suspended, erasure) ==> clears(before is Suspended, erasure)
        &&& judged(named, epoch, after.retired(), after is Suspended, erasure) == ScopeVerdict::Admitted
            ==> judged(named, epoch, before.retired(), before is Suspended, erasure) == ScopeVerdict::Admitted
    }),
{
}

}
