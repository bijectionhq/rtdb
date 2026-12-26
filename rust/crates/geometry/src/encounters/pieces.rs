//! Both encounter models emit closed pieces in order of their starts.
//! A joined piece carries the closest instant and its measured distance together.

use crate::float::{at_most, greatest, is_above};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Encounter {
    pub from: f64,
    pub to: f64,
    pub closest: f64,
    pub distance_m: f64,
}

/// Constant separation over the whole motion has its first minimum at the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.from == 0.0f64, out.to == 1.0f64, out.closest == out.from, out.distance_m == distance_m,
))]
pub(super) fn throughout(distance_m: f64) -> Encounter {
    Encounter { from: 0.0, to: 1.0, closest: 0.0, distance_m }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.from == at, out.to == at, out.closest == at, out.distance_m == distance_m,
))]
pub(super) fn instant(at: f64, distance_m: f64) -> Encounter {
    Encounter { from: at, to: at, closest: at, distance_m }
}

/// A common endpoint suffices. Only a strictly closer piece replaces the previous minimum.
#[allow(clippy::indexing_slicing, reason = "The empty case returns before indexing the last piece.")]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires crate::float::ieee(),
    ensures
        if old(answer)@.len() > 0 && piece.from.ieee_le(old(answer)@.last().to) {
            let previous = old(answer)@.last();
            let joined = final(answer)@.last();
            &&& final(answer)@.len() == old(answer)@.len()
            &&& forall|i: int| 0 <= i < old(answer)@.len() - 1 ==>
                #[trigger] final(answer)@[i] == old(answer)@[i]
            &&& joined.from == previous.from
            &&& (joined.to == previous.to || joined.to == piece.to)
            &&& (crate::float::number(previous.to) ==> previous.to.ieee_le(joined.to))
            &&& (crate::float::number(piece.to) ==> piece.to.ieee_le(joined.to))
            &&& (joined.closest, joined.distance_m) ==
                if crate::float::above(previous.distance_m, piece.distance_m) {
                    (piece.closest, piece.distance_m)
                } else {
                    (previous.closest, previous.distance_m)
                }
        } else {
            final(answer)@ == old(answer)@.push(piece)
        },
))]
pub(super) fn append(answer: &mut Vec<Encounter>, piece: Encounter) {
    if answer.is_empty() {
        answer.push(piece);
        return;
    }
    let last = answer.len() - 1;
    let previous = &answer[last];
    if !at_most(piece.from, previous.to) {
        answer.push(piece);
        return;
    }
    let (closest, distance_m) = if is_above(previous.distance_m, piece.distance_m) {
        (piece.closest, piece.distance_m)
    } else {
        (previous.closest, previous.distance_m)
    };
    let joined = Encounter {
        from: previous.from,
        to: greatest(previous.to, piece.to),
        closest,
        distance_m,
    };
    answer[last] = joined;
}
