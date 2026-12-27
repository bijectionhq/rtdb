//! What a reservation refusal with a fixed text says, and what the end of a succeeded database undoes.
//!
//! `verification/verus/w41_c03_steps` mounts this file, and `rust/crates/tx-contract` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A refusal that says the same whatever it is about.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fixed {
    Disabled,
    Footprint,
    Sequence,
    Ticket,
    Lapsed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A restore with this marker and this cap undid what stood strictly between the two.
pub(super) open spec fn undoes(marker: u64, cap: u64, position: u64) -> bool {
    cap < position && position < marker
}

}

/// The refusal with a fixed text that `tag` stands for. A tag that names none holds no live turn, like an invalid ticket.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Disabled <==> tag == 0,
    out is Footprint <==> tag == 1,
    out is Sequence <==> tag == 2,
    out is Ticket <==> tag == 3 || tag > 4,
    out is Lapsed <==> tag == 4,
))]
pub(super) fn fixed_refusal(tag: u8) -> Fixed {
    if tag == 0 {
        Fixed::Disabled
    } else if tag == 1 {
        Fixed::Footprint
    } else if tag == 2 {
        Fixed::Sequence
    } else if tag == 4 {
        Fixed::Lapsed
    } else {
        Fixed::Ticket
    }
}

/// The marker and the cap under which a database that ended at `cut` refuses. A successor goes on where it ended, so nothing
/// lies between the two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == cut,
    out.1 == cut,
    forall|position: u64| !#[trigger] undoes(out.0, out.1, position),
))]
pub(super) fn ended_span(cut: u64) -> (u64, u64) {
    (cut, cut)
}
