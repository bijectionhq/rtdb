//! When the control of a pool move is that of the head it stands on, and which control it may amend.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a control that writes `stored` as its own id is the one that the head calls `selected`, for the database of the log.
pub open spec fn names(stored: u128, selected: u128, database: u128, logged: u128, one_pool: bool) -> bool {
    stored == selected && database == logged && !one_pool
}

pub open spec fn cut_at(position: u64, recorded: u64, time: Option<i64>, observed: Option<i64>, same_frame: bool) -> bool {
    position == recorded && time == observed && same_frame
}

}

/// What the control says of an earlier control of the same move.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Amendment<D> {
    /// The control is the first of its move.
    First,
    /// Only a move that its destination adopted has an amended control.
    Refused,
    /// The first control has this digest and must select the same move.
    Amends(D),
}

/// The id of a move that a digest names: its first 16 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|i: int| 0 <= i < 16 ==> #[trigger] out@[i] == digest@[i]))]
pub(super) fn id_bytes(digest: &[u8; 32]) -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 16,
            forall|i: int| 0 <= i < next ==> #[trigger] id@[i] == digest@[i],
        decreases 16 - next,
    ))]
    while next < 16 {
        id[next] = digest[next];
        next += 1;
    }
    id
}

/// Whether the control is of this move, of this database, and between two pools.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names(stored, selected, database, logged, one_pool)))]
pub(super) fn names_move(stored: u128, selected: u128, database: u128, logged: u128, one_pool: bool) -> bool {
    stored == selected && database == logged && !one_pool
}

/// Whether two cuts have one time. A cut without a time is only like another without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left == right))]
pub(super) fn same_time(left: Option<i64>, right: Option<i64>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left == right,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// Whether the control was cut at the end of the head that carries it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cut_at(position, recorded, time, observed, same_frame)))]
pub(super) fn same_cut(position: u64, recorded: u64, time: Option<i64>, observed: Option<i64>, same_frame: bool) -> bool {
    position == recorded && same_time(time, observed) && same_frame
}

/// Only a parked head carries a move, and only the standing of a database that goes on moves with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cold && !ended)))]
pub(super) fn may_move(cold: bool, ended: bool) -> bool {
    cold && !ended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is First <==> original is None,
    out is Refused <==> original is Some && !adopted,
    out is Amends <==> original is Some && adopted,
    out matches Amendment::Amends(digest) ==> original == Some(digest),
))]
pub(super) fn amendment<D>(original: Option<D>, adopted: bool) -> Amendment<D> {
    match original {
        None => Amendment::First,
        Some(digest) => if adopted { Amendment::Amends(digest) } else { Amendment::Refused },
    }
}

/// Whether a control is the first of the move that another one amends. No amended control is amended again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (id == amended && !is_amended && same_selection)))]
pub(super) fn is_first(id: u128, amended: u128, is_amended: bool, same_selection: bool) -> bool {
    id == amended && !is_amended && same_selection
}

/// Whether two controls select one move: between the same pools, by one authority, from one head at one cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_order && database == other_database && version == other_version && same_cut),
))]
pub(super) fn same_choice(
    same_order: bool, database: u128, other_database: u128, version: u64, other_version: u64, same_cut: bool,
) -> bool {
    same_order && database == other_database && version == other_version && same_cut
}

/// Whether a control carries out an order: from its source to its destination, by its authority.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (source && destination && authority)))]
pub(super) fn same_order(source: bool, destination: bool, authority: bool) -> bool {
    source && destination && authority
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_the_start_of_its_digest() {
        let digest: [u8; 32] = std::array::from_fn(|at| at as u8 + 1);
        assert_eq!(id_bytes(&digest).as_slice(), &digest[..16]);
    }

    #[test]
    fn a_cut_without_a_time_is_not_one_at_time_zero() {
        assert!(same_cut(7, 7, None, None, true));
        assert!(!same_cut(7, 7, Some(0), None, true));
        assert!(!same_cut(7, 7, None, Some(0), true));
    }

    #[test]
    fn only_an_adopted_move_has_an_amended_control() {
        assert!(matches!(amendment(None::<u8>, false), Amendment::First));
        assert!(matches!(amendment(Some(3), false), Amendment::Refused));
        assert!(matches!(amendment(Some(3), true), Amendment::Amends(3)));
    }
}
