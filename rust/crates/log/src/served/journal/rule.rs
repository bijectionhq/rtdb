//! What becomes of the seat of a served log after an append. A seat that is
//! kept by mistake would append at a position whose records nobody replayed.

use logkeeper_contract::{Lsn, Refusal, VerifiedAppendError, WriteError};
#[cfg(verus_keep_ghost)]
use logkeeper_contract::{Unknown, UnknownCause};
use logkeeper_law::same;
#[cfg(verus_keep_ghost)]
use logkeeper_law::ties;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

use super::fault::Unfolded;

/// What a writer says about the segment that it holds.
pub(super) struct Held<'a, D, P, H> {
    pub(super) db: &'a D,
    /// The pool and the value of the head that installed it.
    pub(super) pool: &'a P,
    pub(super) value: &'a H,
    /// The value that a head with exactly this segment has.
    pub(super) hot: &'a H,
    /// The segment's identity fits its genesis.
    pub(super) consistent: bool,
}

/// Whether the writer is this log's own: for its database in its pool, and
/// installed by the very head that names its segment. A head that is read
/// later could be of another generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        D::obeys_eq_spec(), P::obeys_eq_spec(),
        call_requires(same_head, (held.value, held.hot)),
    ensures
        exists|same_h: bool| #[trigger] call_ensures(same_head, (held.value, held.hot), same_h)
            && out == (ties(*held.db, *db) && ties(*held.pool, *pool) && same_h && held.consistent),
))]
pub(super) fn is_own<D: PartialEq, P: PartialEq, H, F: FnOnce(&H, &H) -> bool>(
    held: Held<'_, D, P, H>, db: &D, pool: &P, same_head: F,
) -> bool {
    let same_h = same_head(held.value, held.hot);
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(same_head, (held.value, held.hot), same_h)); }
    held.consistent && same(held.db, db) && same(held.pool, pool) && same_h
}

/// Whether the log takes a writer that a seal gave: it is the log's own, and
/// the head that it names is the one that the seal reported.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(same_head, (named, sealed)),
    ensures
        exists|same_v: bool| #[trigger] call_ensures(same_head, (named, sealed), same_v)
            && out == (own && same_v),
))]
pub(super) fn takes_writer<V, F: FnOnce(&V, &V) -> bool>(
    own: bool, named: &V, sealed: &V, same_head: F,
) -> bool {
    let same_v = same_head(named, sealed);
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(same_head, (named, sealed), same_v)); }
    own && same_v
}

/// Whether a birth met a head that another process wrote, which is read then.
/// `refused` is a definite refusal; an unknown outcome has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (refused matches Some(why) && *why is Exists),
))]
pub(super) fn is_raced(refused: Option<&Refusal>) -> bool {
    matches!(refused, Some(Refusal::Exists))
}

/// Whether an append has nothing to append. Then there is nothing that a
/// quorum could lack, and the seat is not touched.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (records == 0)))]
pub(super) fn asks_nothing(records: usize) -> bool {
    records == 0
}

/// Where the append after this one goes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Room {
    Next(u64),
    TooMany,
    /// No position is left.
    Exhausted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TooMany == (records > most),
    out is Exhausted == (records <= most && next + records > u64::MAX),
    out matches Room::Next(after) ==> after == next + records,
))]
pub(super) fn room(next: u64, records: u64, most: u64) -> Room {
    if records > most {
        Room::TooMany
    } else if records > u64::MAX - next {
        Room::Exhausted
    } else {
        Room::Next(next + records)
    }
}

/// How the append ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ended {
    Acknowledged,
    /// The writer took the batch, and the answer proves nothing.
    Unproved,
    /// The segment had to roll before anything was claimed.
    Expired,
    Failed,
}

/// How an append failed that the writer refused or did not settle. Only a
/// definite expiry says that nothing was claimed. `refused` is a definite
/// refusal; an unknown outcome has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if refused matches Some(why) && *why is Expired { Ended::Expired } else { Ended::Failed },
))]
fn failed(refused: Option<&Refusal>) -> Ended {
    match refused {
        Some(Refusal::Expired) => Ended::Expired,
        _ => Ended::Failed,
    }
}

/// How the append ended, and what its caller learns. An acknowledgement that
/// does not verify leaves the outcome unknown, whatever is wrong with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match sent {
        Ok(_) => out.0 is Acknowledged && out.1 is Ok,
        Err(VerifiedAppendError::Write(error)) => {
            &&& out.0 is Expired == (error matches WriteError::Definite(why) && why is Expired)
            &&& out.0 is Expired || out.0 is Failed
            &&& out.1 == Err::<(), WriteError>(error)
        },
        Err(_) => out.0 is Unproved
            && out.1 == Err::<(), WriteError>(WriteError::Unknown(Unknown { cause: UnknownCause::Append })),
    },
))]
pub(super) fn ended<T>(sent: Result<T, VerifiedAppendError>) -> (Ended, Result<(), WriteError>) {
    match sent {
        Ok(_) => (Ended::Acknowledged, Ok(())),
        Err(VerifiedAppendError::Write(error)) => (failed(error.definite()), Err(error)),
        Err(unproved) => (Ended::Unproved, Err(unproved.outcome())),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Seat {
    /// Goes on after the batch.
    Advance,
    /// The same writer opens its next segment at the same position.
    Reseal,
    /// Only a new opening, with its replay, gives one again.
    Gone,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Advance == (ended is Acknowledged), out is Reseal == (ended is Expired),
    out is Gone == (ended is Unproved || ended is Failed),
))]
pub(super) fn seat_after(ended: Ended) -> Seat {
    match ended {
        Ended::Acknowledged => Seat::Advance,
        Ended::Expired => Seat::Reseal,
        Ended::Unproved | Ended::Failed => Seat::Gone,
    }
}

/// Whether the new segment takes the seat over: it is this log's own, and it
/// begins where the next append goes, so nothing was claimed in between.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (own && base == next)))]
pub(super) fn takes_seat(own: bool, base: u64, next: u64) -> bool {
    own && base == next
}

/// What the opener learns of a page that was not folded: a refusal that it
/// `read`s, or the position of the record that is `undecodable`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|refusal: Refusal| #[trigger] call_requires(read, (refusal,)),
        forall|at: Lsn| #[trigger] call_requires(undecodable, (at,)),
    ensures match why {
        Unfolded::Empty => call_ensures(read, (Refusal::Busy,), out),
        Unfolded::Gap => call_ensures(read, (Refusal::Corrupted,), out),
        Unfolded::Malformed(at) => call_ensures(undecodable, (at,), out),
    },
))]
pub(super) fn reported<E, R: FnOnce(Refusal) -> E, U: FnOnce(Lsn) -> E>(why: Unfolded, read: R, undecodable: U) -> E {
    match why {
        Unfolded::Empty => read(Refusal::Busy),
        Unfolded::Gap => read(Refusal::Corrupted),
        Unfolded::Malformed(at) => undecodable(at),
    }
}
