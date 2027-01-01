//! Append ordering and the obligations of a log seat.

use rtdb_log::{MutationError, StorageRefusal};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(claims == 0 && !withheld)),
))]
pub(super) fn owes_verdict(claims: usize, withheld: bool) -> bool { claims != 0 || withheld }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(sending == 0 && !owes)),
))]
pub(super) fn in_doubt(sending: usize, owes: bool) -> bool { sending > 0 || owes }

/// A closed seat takes no more sends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if closed { Err::<(), _>(StorageRefusal::Fenced) } else { Ok(()) },
))]
pub(super) fn admits_send(closed: bool) -> Result<(), StorageRefusal> {
    if closed { Err(StorageRefusal::Fenced) } else { Ok(()) }
}

/// Whether claims wait for a verdict. A closed seat settles nothing, even where it owes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if closed { Err::<bool, _>(StorageRefusal::Fenced) } else { Ok(unsettled) },
))]
pub(super) fn owes_settlement(closed: bool, unsettled: bool) -> Result<bool, StorageRefusal> {
    if closed { Err(StorageRefusal::Fenced) } else { Ok(unsettled) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(!closed && observed)),
))]
pub(super) fn closed_after_send(closed: bool, observed: bool) -> bool { closed || !observed }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(closed || !same_database)),
))]
pub(super) fn owns_append(closed: bool, same_database: bool) -> bool { !closed && same_database }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match previous { Some(end) => if end > through { end } else { through }, None => through }),
))]
pub(super) fn withheld_end(previous: Option<u64>, through: u64) -> u64 { match previous { Some(end) if end > through => end, _ => through } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(last matches Some(previous) && at <= previous)),
))]
pub(super) fn advances_last(last: Option<u64>, at: u64) -> bool { match last { None => true, Some(previous) => previous < at } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (incoming > earlier),
))]
pub(super) fn before_claim(earlier: u64, incoming: u64) -> bool { earlier < incoming }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match (landed, withheld) {
        (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
        (None, _) => withheld,
        (_, None) => landed,
    }),
))]
pub(super) fn settled_end(landed: Option<u64>, withheld: Option<u64>) -> Option<u64> {
    match landed {
        Some(at) => Some(withheld_end(withheld, at)),
        None => withheld,
    }
}

/// A roll may finish during the state read. Neither observation can authorize a closed seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !closed && (reported == before || reported == after),
))]
pub(super) fn current_segment(closed: bool, reported: u128, before: u128, after: u128) -> bool {
    !closed && (before == reported || after == reported)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> backend != sealing))]
pub(super) fn rolled(backend: u128, sealing: u128) -> bool { backend != sealing }

/// Refusing an individual batch or key leaves the tenure intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> refusal is Fenced || refusal is Gone || refusal is NotFound,
))]
pub(crate) fn ends_writer(refusal: StorageRefusal) -> bool {
    matches!(refusal, StorageRefusal::Fenced | StorageRefusal::Gone | StorageRefusal::NotFound)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Failure {
    Pending,
    Corrupted,
    Never(StorageRefusal),
}

/// Only an unanswered question or transient refusal can be retried on this seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Pending <==> error is Unknown || error == MutationError::Refused(StorageRefusal::Transient),
    out is Corrupted <==> error == MutationError::Refused(StorageRefusal::IntegrityFault),
    out matches Failure::Never(why) ==> error == MutationError::Refused(why),
))]
pub(super) fn settlement_failure(error: MutationError) -> Failure {
    match error {
        MutationError::Unknown | MutationError::Refused(StorageRefusal::Transient) => Failure::Pending,
        MutationError::Refused(StorageRefusal::IntegrityFault) => Failure::Corrupted,
        MutationError::Refused(why) => Failure::Never(why),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(!closed && !fenced)),
))]
pub(super) fn after_refusal(closed: bool, fenced: bool) -> bool { closed || fenced }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(sending > 0)),
))]
pub(super) fn sends_finished(sending: usize) -> bool { sending == 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(closed || !leads),
))]
pub(super) fn leased(closed: bool, leads: bool) -> bool { !closed && leads }

/// A lost oneshot cannot establish a definite refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reply { Ok(landing) => landing, Err(_) => unknown },
))]
pub(super) fn received<L, E>(reply: Result<L, E>, unknown: L) -> L {
    match reply {
        Ok(landing) => landing,
        Err(_) => unknown,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> refusal is Unauthorized,
))]
pub(super) fn refuses_key(refusal: StorageRefusal) -> bool {
    matches!(refusal, StorageRefusal::Unauthorized)
}
