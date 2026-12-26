//! Whether a write that was decided on an earlier head stands on a later one. `verification/verus/kept_run` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Request the retained decisions only for a strictly newer durable cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires position < through ==> call_requires(retained, (position, through)),
    ensures
        position >= through ==> out is None,
        position < through ==> call_ensures(retained, (position, through), out),
))]
pub(super) fn advance_span<H, F: FnOnce(u64, u64) -> Option<H>>(position: u64, through: u64, retained: F) -> Option<H> {
    if position < through { retained(position, through) } else { None }
}

/// A residual read needs fresh evidence. Keep both error paths distinct from the ordinary miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pending == Ok::<usize, E>(0usize) ==> call_requires(rebase, ()),
    ensures
        pending matches Err(error) ==> out == Err::<Option<R>, E>(error),
        pending matches Ok(left) ==> ((out == Ok::<Option<R>, E>(None)) == (left > 0)),
        pending == Ok::<usize, E>(0usize) ==> (match out {
            Ok(Some(reads)) => call_ensures(rebase, (), Ok::<R, E>(reads)),
            Err(error) => call_ensures(rebase, (), Err::<R, E>(error)),
            Ok(None) => false,
        }),
))]
pub(super) fn rebase_complete<R, E, F: FnOnce() -> Result<R, E>>(
    pending: Result<usize, E>, rebase: F,
) -> Result<Option<R>, E> {
    match pending {
        Err(error) => Err(error),
        Ok(left) => if left > 0 {
            Ok(None)
        } else {
            match rebase() {
                Ok(reads) => Ok(Some(reads)),
                Err(error) => Err(error),
            }
        },
    }
}

/// Outcome of judging a pre-resolved candidate against the retained conflict window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WindowVerdict {
    /// No read in the candidate's read set was touched by intervening decisions.
    Clean,
    /// Only the candidate's own receipt row was conservatively marked stale by advancing time;
    /// no intervening write touched its receipt iid, so its visibility instant may advance in memory.
    AdvanceReceipt,
    /// Generation ended, history gap or eviction, non-home write, or read conflict.
    Conflict,
}

/// An index hit can come from beyond this predecessor. Only the retained interval can confirm it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires indexed ==> call_requires(scan, ()),
    ensures
        !indexed ==> !out,
        indexed ==> call_ensures(scan, (), out),
))]
pub(super) fn indexed_write<F: FnOnce() -> bool>(indexed: bool, scan: F) -> bool {
    indexed && scan()
}

/// A candidate only conflicts with placement on a table the intervening decision actually wrote.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (home == Some(false))))]
pub(super) fn non_home(home: Option<bool>) -> bool {
    matches!(home, Some(false))
}

/// Missing candidate evidence prevents reuse. A malformed header must surface its error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|iid: I| #[trigger] call_requires(check, (iid,)),
    ensures
        header is None ==> out == Ok::<bool, E>(true),
        header matches Some(Err(error)) ==> out == Err::<bool, E>(error),
        header matches Some(Ok(iid)) ==> (out matches Ok(hit) && call_ensures(check, (iid,), hit)),
))]
pub(super) fn receipt_probe<I, E, F: FnOnce(I) -> bool>(header: Option<Result<I, E>>, check: F) -> Result<bool, E> {
    match header {
        None => Ok(true),
        Some(Err(error)) => Err(error),
        Some(Ok(iid)) => Ok(check(iid)),
    }
}

/// A write of the receipts table excludes a conflict only with a batch that misses this iid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (batch_hit != Some(false)),
))]
// lean-link: kept_run = RTDB.Writer.KeptRun.receiptConflict
pub(super) fn receipt_conflict(batch_hit: Option<bool>) -> bool {
    match batch_hit {
        None => true,
        Some(hit) => hit,
    }
}

/// The verdict over `kept`, the decisions between the two heads, or nothing if one of them is missing.
///
/// `adrift` says that no decision lies between and the reads are still not of the later head, `placed` that one of them
/// wrote away from Home. `touched` gives nothing for a read that one of them changed, and otherwise whether the receipt has to
/// advance. `rewritten` says that one of them may have written that receipt. A question is asked only if the ones before it
/// left the verdict open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|history: &H| #[trigger] call_requires(adrift, (history,)),
        forall|history: &H| #[trigger] call_requires(placed, (history,)),
        forall|history: &H| #[trigger] call_requires(touched, (history,)),
        forall|history: &H| #[trigger] call_requires(rewritten, (history,)),
    ensures
        kept is None ==> out == Ok::<WindowVerdict, E>(WindowVerdict::Conflict),
        out matches Ok(verdict) ==> (verdict is Conflict || (kept matches Some(history)
            && call_ensures(adrift, (&history,), false) && call_ensures(placed, (&history,), false))),
        out matches Ok(WindowVerdict::Clean) ==> (kept matches Some(history) && call_ensures(touched, (&history,), Some(false))),
        out matches Ok(WindowVerdict::AdvanceReceipt) ==> (kept matches Some(history)
            && call_ensures(touched, (&history,), Some(true)) && call_ensures(rewritten, (&history,), Ok::<bool, E>(false))),
        out matches Ok(WindowVerdict::Conflict) ==> (kept matches Some(history) ==> (
            call_ensures(adrift, (&history,), true)
            || call_ensures(placed, (&history,), true)
            || call_ensures(touched, (&history,), None::<bool>)
            || (call_ensures(touched, (&history,), Some(true)) && call_ensures(rewritten, (&history,), Ok::<bool, E>(true)))
        )),
        out matches Err(error) ==> (kept matches Some(history)
            && call_ensures(adrift, (&history,), false) && call_ensures(placed, (&history,), false)
            && call_ensures(touched, (&history,), Some(true)) && call_ensures(rewritten, (&history,), Err::<bool, E>(error))),
))]
pub(super) fn window_verdict<H, E, A, P, T, R>(
    kept: Option<H>, adrift: A, placed: P, touched: T, rewritten: R,
) -> Result<WindowVerdict, E>
where
    A: FnOnce(&H) -> bool,
    P: FnOnce(&H) -> bool,
    T: FnOnce(&H) -> Option<bool>,
    R: FnOnce(&H) -> Result<bool, E>,
{
    let Some(history) = kept else { return Ok(WindowVerdict::Conflict) };
    if adrift(&history) { return Ok(WindowVerdict::Conflict); }
    if placed(&history) { return Ok(WindowVerdict::Conflict); }
    match touched(&history) {
        None => Ok(WindowVerdict::Conflict),
        Some(false) => Ok(WindowVerdict::Clean),
        Some(true) => match rewritten(&history) {
            Ok(true) => Ok(WindowVerdict::Conflict),
            Ok(false) => Ok(WindowVerdict::AdvanceReceipt),
            Err(error) => Err(error),
        },
    }
}

/// Rebinding after a receipt-only verdict still depends on the advanced lookup being empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires judgment matches Ok(WindowVerdict::AdvanceReceipt) ==> call_requires(advance, ()),
    ensures
        judgment matches Err(error) ==> out == Err::<bool, E>(error),
        judgment matches Ok(WindowVerdict::Conflict) ==> out == Ok::<bool, E>(false),
        judgment matches Ok(WindowVerdict::Clean) ==> out == Ok::<bool, E>(true),
        judgment matches Ok(WindowVerdict::AdvanceReceipt) ==> (out matches Ok(accepted) && call_ensures(advance, (), accepted)),
))]
pub(super) fn allow_rebind<E, F: FnOnce() -> bool>(judgment: Result<WindowVerdict, E>, advance: F) -> Result<bool, E> {
    match judgment {
        Err(error) => Err(error),
        Ok(WindowVerdict::Conflict) => Ok(false),
        Ok(WindowVerdict::Clean) => Ok(true),
        Ok(WindowVerdict::AdvanceReceipt) => Ok(advance()),
    }
}
