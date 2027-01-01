//! Whether a call of the cell ingress takes a kept connection.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A pending dial is shared just like a live channel. A closed connection cannot lend its handshake to a new dial.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Slot<T> {
    Reuse(T),
    Install,
    EvictOldest,
}

/// The inner option is the close sample, absent while the slot is still being initialized.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Reuse <==> (existing matches Some(pair) && pair.1 != Some(true)),
        out matches Slot::Reuse(entry) ==> (existing matches Some(pair) && pair.0 == entry),
        out is Install <==> !(out is Reuse) && used < limit,
        out is EvictOldest <==> !(out is Reuse) && used >= limit,
))]
pub(crate) fn slot_action<T>(existing: Option<(T, Option<bool>)>, used: usize, limit: usize) -> Slot<T> {
    match existing {
        Some((entry, None | Some(false))) => Slot::Reuse(entry),
        None | Some((_, Some(true))) => if used < limit { Slot::Install } else { Slot::EvictOldest },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_cache_shares_pending_dials_but_drops_closed_connections() {
        assert_eq!(slot_action(Some((5, None)), 1, 1), Slot::Reuse(5));
        assert_eq!(slot_action(Some((5, Some(false))), 1, 1), Slot::Reuse(5));
        assert_eq!(slot_action(Some((5, Some(true))), 1, 1), Slot::EvictOldest);
        assert_eq!(slot_action::<u8>(None, 0, 1), Slot::Install);
        assert_eq!(slot_action::<u8>(None, 1, 1), Slot::EvictOldest);
    }
}

/// On equal timestamps retain the first key in map order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures next_is_earlier ==> out == next,
        !next_is_earlier ==> out == first,
))]
pub(super) fn older<T>(first: T, next: T, next_is_earlier: bool) -> T {
    if next_is_earlier { next } else { first }
}

#[cfg(test)]
#[test]
fn oldest_keeps_the_first_key_on_a_tie() {
    assert_eq!(older(1, 2, false), 1);
    assert_eq!(older(1, 2, true), 2);
}
