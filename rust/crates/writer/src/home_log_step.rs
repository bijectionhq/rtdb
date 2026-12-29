//! Append ordering and the obligations of a log seat.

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
