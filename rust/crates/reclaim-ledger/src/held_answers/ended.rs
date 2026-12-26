//! What a pass over the held answers of a database does with one of them. Verus area `ended_answers`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fate {
    Retire,
    /// The purge reads the answer, whose cut this is, and decides.
    Ask(u64),
    /// The names are in the order of their cuts, so this one and all that follow stand.
    Stop,
    /// A name without a cut. Nothing says which floor ends it.
    Leave,
}

/// `cut` is the cut in the name of the answer, and `purge` says that the pass was asked to judge the answers that stand too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Retire <==> (match cut { Some(at) => at < floor, None => purge }),
        out matches Fate::Ask(at) ==> cut == Some(at) && at >= floor && purge,
        out is Stop <==> !purge && (cut matches Some(at) && at >= floor),
        out is Leave <==> !purge && cut is None,
))]
pub(super) fn fate(cut: Option<u64>, floor: u64, purge: bool) -> Fate {
    match cut {
        Some(at) if at < floor => Fate::Retire,
        Some(at) => if purge { Fate::Ask(at) } else { Fate::Stop },
        None => if purge { Fate::Retire } else { Fate::Leave },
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
        out is Some <==> position < floor,
        out matches Some(ended) ==> ended == floor,
))]
pub(super) fn ended_at(position: u64, floor: u64) -> Option<u64> {
    if position < floor { Some(floor) } else { None }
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
    out matches Redemption::Return(bytes) ==> body == Some(bytes),
))]
pub(super) fn redeem<T>(position: u64, floor: u64, before: u64, after: u64, usable: bool, body: Option<T>) -> Redemption<T> {
    if let Some(ended) = ended_at(position, floor) {
        Redemption::Ended(ended)
    } else if before != after || !usable {
        Redemption::Invalid
    } else {
        match body {
            Some(bytes) => Redemption::Return(bytes),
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
