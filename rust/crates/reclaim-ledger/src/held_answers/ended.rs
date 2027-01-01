//! What a pass over the held answers of a database does with one of them. Verus area `ended_answers`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Authorize the purge before its first durable write, even if the listing will be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_provider && covered { Some(judge) } else { None },
))]
// lean-link: answer_retirement = RTDB.Reclaim.AnswerRetirement.authority
pub(super) fn authorize_purge<T>(same_provider: bool, covered: bool, judge: T) -> Option<T> {
    if same_provider && covered { Some(judge) } else { None }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: answer_retirement
pub(super) enum Fate<T> {
    Retire,
    /// Read the answer at this cut and apply the purge's own predicate.
    Ask(u64, T),
    /// Only this name stands. Nothing here orders the following names.
    Keep,
    /// A name without a cut. Nothing says which floor ends it.
    Leave,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: answer_retirement = RTDB.Reclaim.AnswerRetirement.action
pub(super) open spec fn fate_spec<T>(cut: Option<u64>, floor: u64, purge: Option<T>) -> Fate<T> {
    match purge {
        None => match cut {
            None => Fate::Leave,
            Some(at) => if floor <= at { Fate::Keep } else { Fate::Retire },
        },
        Some(test) => match cut {
            None => Fate::Retire,
            Some(at) => if floor <= at { Fate::Ask(at, test) } else { Fate::Retire },
        },
    }
}

// lean-link: answer_retirement = RTDB.Reclaim.AnswerRetirement.expiry
pub open spec fn ended_at_spec(position: u64, floor: u64) -> Option<u64> {
    if floor <= position { None } else { Some(floor) }
}

// lean-link: answer_retirement = RTDB.Reclaim.AnswerRetirement.releasable
pub open spec fn redeem_spec(position: u64, floor: u64, before: u64, after: u64, usable: bool, addressed: bool) -> bool {
    before == after && floor <= position && addressed && usable
}
}

/// A floor pass has no predicate and keeps each retained cut.
/// A purge must judge every retained cut and remove even a fragment without a cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == fate_spec(cut, floor, purge),
        out is Retire <==> (match cut { Some(at) => at < floor, None => purge is Some }),
        out is Ask <==> purge is Some && (cut matches Some(at) && at >= floor),
        out matches Fate::Ask(at, judge) ==> cut == Some(at) && at >= floor && purge == Some(judge),
        out is Keep <==> purge is None && (cut matches Some(at) && at >= floor),
        out is Leave <==> purge is None && cut is None,
))]
pub(super) fn fate<T>(cut: Option<u64>, floor: u64, purge: Option<T>) -> Fate<T> {
    match cut {
        Some(at) if at < floor => Fate::Retire,
        Some(at) => match purge {
            Some(judge) => Fate::Ask(at, judge),
            None => Fate::Keep,
        },
        None => if purge.is_some() { Fate::Retire } else { Fate::Leave },
    }
}

/// A witness needs a signed time strictly after its cut.
/// The largest signed floor expires every such witness, as does any larger floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (position as int) < i64::MAX,
    out matches Some((at, fence, lower)) ==> {
        &&& at as int == position as int
        &&& fence as int == position as int + 1
        &&& lower as int == if floor as int > i64::MAX { i64::MAX as int } else { floor as int }
        &&& (lower >= fence) <==> position < floor
    },
))]
pub(super) fn lease_times(position: u64, floor: u64) -> Option<(i64, i64, i64)> {
    if position >= i64::MAX as u64 { return None; }
    let at = position as i64;
    let lower = if floor > i64::MAX as u64 { i64::MAX } else { floor as i64 };
    Some((at, at + 1, lower))
}

/// The first fence can refuse without reading and the second must check the cut again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ended_at_spec(position, floor),
        out is Some <==> position < floor,
        out matches Some(ended) ==> ended == floor,
))]
pub(super) fn ended_at(position: u64, floor: u64) -> Option<u64> {
    if position < floor { Some(floor) } else { None }
}

/// Only the address check can hand an opened body to the redemption step.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Addressed<T>(T);

#[cfg(verus_keep_ghost)]
verus! {
impl<T> Addressed<T> {
    pub(super) closed spec fn bytes(self) -> T { self.0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> same_handle,
    out matches Some(checked) ==> checked.bytes() == body,
))]
pub(super) fn addressed<T>(same_handle: bool, body: T) -> Option<Addressed<T>> {
    if same_handle { Some(Addressed(body)) } else { None }
}

/// A successful redemption owns the body opened at the requested address.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Redemption<T> {
    Ended(u64),
    Invalid,
    Return(T),
}

/// The floor refusal takes precedence even when a purge also changed the generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Redemption::Ended(floor)) <==> (position < floor),
    out is Invalid <==> (position >= floor && (before != after || !usable || body is None)),
    out is Return <==> (position >= floor && before == after && usable && body is Some),
    out is Return <==> redeem_spec(position, floor, before, after, usable, body.is_some()),
    out matches Redemption::Return(bytes) ==> (body matches Some(checked) && checked.bytes() == bytes),
))]
pub(super) fn redeem<T>(position: u64, floor: u64, before: u64, after: u64, usable: bool, body: Option<Addressed<T>>) -> Redemption<T> {
    if let Some(ended) = ended_at(position, floor) {
        Redemption::Ended(ended)
    } else if before != after || !usable {
        Redemption::Invalid
    } else {
        match body {
            Some(Addressed(bytes)) => Redemption::Return(bytes),
            None => Redemption::Invalid,
        }
    }
}

/// Custody may fill a reservation only for a live witness within its byte budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (size <= limit && usable),
))]
pub(super) fn may_hold(size: usize, limit: usize, usable: bool) -> bool {
    size <= limit && usable
}

/// Both redemption and purge read exactly the listed size or refuse to open it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> size as int <= limit as int,
    out matches Some(n) ==> n as int == size as int,
))]
pub(super) fn read_size(size: u64, limit: usize) -> Option<usize> {
    if size > limit as u64 { None } else { Some(size as usize) }
}

/// A pending marker cannot be held as an answer, even at its own address.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (issued && !pending && addressed),
))]
pub(super) fn hold_identity(issued: bool, pending: bool, addressed: bool) -> bool {
    issued && !pending && addressed
}
