//! What becomes of the seat of a served log after an append. A seat that is
//! kept by mistake would append at a position whose records nobody replayed.

use {logkeeper_contract::Lsn, logkeeper_proto::{Cause, VerifiedAppendError, WriteFailure}};
#[cfg(verus_keep_ghost)]
use logkeeper_proto::{Unknown, UnknownCause};
use logkeeper_primitives::same;
#[cfg(verus_keep_ghost)]
use logkeeper_primitives::ties;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

use super::fault::Unfolded;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rule_step;
pub(super) use rule_step::{Ended, Room, Seat, asks_nothing, room, seat_after, takes_seat};

/// What a writer says about the segment that it holds.
pub(super) struct Held<'a, D, P, H> {
    pub(super) log: &'a D,
    /// The owner group and the value of the head that installed it.
    pub(super) owner: &'a P,
    pub(super) value: &'a H,
    /// The value that a head with exactly this segment has.
    pub(super) hot: &'a H,
    /// The segment's identity fits its genesis.
    pub(super) consistent: bool,
}

/// Whether the writer is this log's own: for its log in its owner group, and
/// installed by the very head that names its segment. A head that is read
/// later could be of another generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        D::obeys_eq_spec(), P::obeys_eq_spec(),
        call_requires(same_head, (held.value, held.hot)),
    ensures
        exists|same_h: bool| #[trigger] call_ensures(same_head, (held.value, held.hot), same_h)
            && out == (ties(*held.log, *log) && ties(*held.owner, *owner) && same_h && held.consistent),
))]
pub(super) fn is_own<D: PartialEq, P: PartialEq, H, F: FnOnce(&H, &H) -> bool>(
    held: Held<'_, D, P, H>, log: &D, owner: &P, same_head: F,
) -> bool {
    let same_h = same_head(held.value, held.hot);
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(same_head, (held.value, held.hot), same_h)); }
    rule_step::owns(held.consistent, same(held.log, log), same(held.owner, owner), same_h)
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
    rule_step::takes(own, same_v)
}

/// Whether a birth met a head that another process wrote, which is read then.
/// `refused` is a definite refusal; an unknown outcome has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (refused matches Some(why) && *why is Exists),
))]
pub(super) fn is_raced(refused: Option<&Cause>) -> bool {
    matches!(refused, Some(Cause::Exists))
}

/// How an append failed that the writer refused or did not settle. Only a
/// definite expiry says that nothing was claimed. `refused` is a definite
/// refusal; an unknown outcome has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if refused matches Some(why) && *why is Expired { Ended::Expired } else { Ended::Failed },
))]
fn failed(refused: Option<&Cause>) -> Ended {
    match refused {
        Some(Cause::Expired) => Ended::Expired,
        _ => Ended::Failed,
    }
}

/// How the append ended, and what its caller learns. An acknowledgement that
/// does not verify leaves the outcome unknown, whatever is wrong with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match sent {
        Ok(_) => out.0 is Acknowledged && out.1 is Ok,
        Err(VerifiedAppendError::Write(error)) => {
            &&& out.0 is Expired == (error matches WriteFailure::Definite(why) && why is Expired)
            &&& out.0 is Expired || out.0 is Failed
            &&& out.1 == Err::<(), WriteFailure>(error)
        },
        Err(_) => out.0 is Unproved
            && out.1 == Err::<(), WriteFailure>(WriteFailure::Unknown(Unknown { cause: UnknownCause::Append })),
    },
))]
pub(super) fn ended<T>(sent: Result<T, VerifiedAppendError>) -> (Ended, Result<(), WriteFailure>) {
    match sent {
        Ok(_) => (Ended::Acknowledged, Ok(())),
        Err(VerifiedAppendError::Write(error)) => (failed(error.definite()), Err(error)),
        Err(unproved) => (Ended::Unproved, Err(unproved.outcome())),
    }
}

/// What the opener learns of a page that was not folded: a refusal that it
/// `read`s, or the position of the record that is `undecodable`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|refusal: Cause| #[trigger] call_requires(read, (refusal,)),
        forall|at: Lsn| #[trigger] call_requires(undecodable, (at,)),
    ensures match why {
        Unfolded::Empty => call_ensures(read, (Cause::Busy,), out),
        Unfolded::Gap => call_ensures(read, (Cause::Corrupted,), out),
        Unfolded::Malformed(at) => call_ensures(undecodable, (at,), out),
    },
))]
pub(super) fn reported<E, R: FnOnce(Cause) -> E, U: FnOnce(Lsn) -> E>(why: Unfolded, read: R, undecodable: U) -> E {
    match why {
        Unfolded::Empty => read(Cause::Busy),
        Unfolded::Gap => read(Cause::Corrupted),
        Unfolded::Malformed(at) => undecodable(at),
    }
}
