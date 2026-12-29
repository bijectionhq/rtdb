use crate::confirm_step::{confirm, leased, Confirm};
use crate::coord::{DatabaseId, Lsn};
use crate::log_end::{LedNow, LogEnd};
use crate::mode::WriterMode;
use crate::receipt_evidence::{Prefix, ReceiptsNow, Recorded};
use vstd::prelude::*;

verus! {

fn open_at<T>(at: Prefix, receipt: T, evidence: Option<ReceiptsNow>) -> (out: Option<T>)
    ensures
        out.is_some() == (evidence matches Some(now) && now.prefix() == at),
        out matches Some(answer) ==> answer == receipt,
{
    let recorded = Recorded::at(at, receipt);
    match evidence {
        Some(now) => recorded.open(&now),
        None => None,
    }
}

fn from_log<T>(at: Prefix, receipt: T, current: Prefix, database: DatabaseId, head: Lsn) -> (out: Option<T>)
    ensures
        out.is_some() == (at == current && database == current.database && head.0 <= current.applied.0),
        out matches Some(answer) ==> answer == receipt,
{
    let end = LogEnd::answered(database, head);
    open_at(at, receipt, ReceiptsNow::of_log(&end, current))
}

/// A confirmation can precede the prefix read. Both positions must cover the observed end.
fn from_confirmation<T>(
    at: Prefix, receipt: T, current: Prefix, database: DatabaseId, owns: Option<bool>, applied: Option<u64>, end: u64,
) -> (out: Option<T>)
    ensures
        out.is_some() == (at == current && database == current.database && end <= current.applied.0
            && owns != Some(false) && (applied matches Some(pos) && end <= pos)),
        out matches Some(answer) ==> answer == receipt,
{
    match confirm(owns, applied, end, database) {
        Confirm::Answer(read) => open_at(at, receipt, ReceiptsNow::of_read(&read, current)),
        _ => None,
    }
}

fn from_lease<T>(
    at: Prefix, receipt: T, current: Prefix, led: Option<LedNow>, database: DatabaseId, applied: u64,
) -> (out: Option<T>)
    ensures
        out.is_some() == (at == current && database == current.database && applied <= current.applied.0
            && (led matches Some(owner) && owner.owner_of() == database)),
        out matches Some(answer) ==> answer == receipt,
{
    match leased(led, database, applied) {
        Some(read) => open_at(at, receipt, ReceiptsNow::of_read(&read, current)),
        None => None,
    }
}

fn from_owner<T>(at: Prefix, receipt: T, current: Prefix, led: &LedNow, mode: &WriterMode) -> (out: Option<T>)
    ensures
        out.is_some() == (at == current && led.owner_of() == current.database && mode.served() == Some(current.database)),
        out matches Some(answer) ==> answer == receipt,
{
    let evidence = match mode.serves_now() {
        Some(now) => ReceiptsNow::of_owner(led, Some(&now), current),
        None => None,
    };
    open_at(at, receipt, evidence)
}

/// `rows` holds each row with the append that sent it. `open` holds the last position of each append in flight.
pub(crate) ghost struct World {
    pub rows: Set<(int, nat)>,
    pub open: Map<int, nat>,
}

/// A settled history: nothing in flight, and no row past its end.
pub(crate) open spec fn ends(w: World, end: nat) -> bool {
    &&& w.open == Map::<int, nat>::empty()
    &&& forall|r: (int, nat)| #[trigger] w.rows.contains(r) ==> r.1 <= end
}

}
