//! Which reads of a hosted database may be asked twice, who judges a page, and when an idle feed gives way.
//!
//! `verification/verus/w40_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who judges the page of a read.
#[derive(Clone, Copy)]
pub(super) enum Judge {
    /// The read asks for no evidence.
    Nobody,
    /// The authority that the handle holds.
    Handle,
    /// The read asks for evidence, and the handle holds no authority.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Two copies of a read are safe if its answer cannot change and it writes nothing.
pub(super) open spec fn repeatable(exact: bool, records: bool) -> bool { exact && !records }

/// The feeds that are kept after one more came.
pub(super) open spec fn kept(held: int, most: int) -> int { if held >= most { held } else { held + 1 } }

}

/// Whether a read is asked twice at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> repeatable(exact, records)))]
pub(super) fn asks_twice(exact: bool, records: bool) -> bool {
    exact && !records
}

/// Who judges a page, where `asked` says that the read wants evidence and `held` that the handle can judge it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nobody <==> !asked,
        out is Handle <==> asked && held,
))]
pub(super) fn judge(asked: bool, held: bool) -> Judge {
    if !asked {
        Judge::Nobody
    } else if held {
        Judge::Handle
    } else {
        Judge::Missing
    }
}

/// Whether the oldest of `held` idle feeds makes room for another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> kept(held as int, most as int) == held))]
pub(super) fn makes_room(held: usize, most: usize) -> bool {
    held >= most
}

/// Only the requested pin's receipt can supply an outcome, including when its ID is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if echoed == Some(requested) { outcome } else { None },
))]
pub(super) fn pin_receipt<T>(requested: u64, echoed: Option<u64>, outcome: Option<T>) -> Option<T> {
    match echoed {
        Some(id) if id == requested => outcome,
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> after < recorded))]
pub(super) fn pin_advances(after: u64, recorded: u64) -> bool {
    recorded > after
}

/// Only destruction releases the verified certificate, unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if destroyed { Some(certificate) } else { None },
))]
pub(super) fn settled_erasure<T>(destroyed: bool, certificate: T) -> Option<T> {
    if destroyed { Some(certificate) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> echoed@ =~= challenge@))]
pub(super) fn lineage_challenge(echoed: &[u8], challenge: &[u8]) -> bool {
    let same = echoed == challenge;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(echoed@ =~= challenge@); } }
    same
}
