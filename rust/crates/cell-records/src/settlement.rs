//! What the last write of a control record still owes when the process before stopped between two writes.
//!
//! A founder entry is written beside the trust history that signs it. The function takes what one read says and answers
//! whether the write is final. The caller writes at the tag it read and asks again, so whichever process goes on finishes the
//! work. `verification/verus/control_settlement` mounts this file, and `RTDB.Cell.Settlement` states the decision.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a founder entry that landed is final: the trust revision that `signed` it is the `current` one, read after the
/// entry. Otherwise a rotation overtook the entry, and it is signed anew before anyone gets an answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (signed == current),
))]
// lean-link: control_settlement = RTDB.Cell.Settlement.entrySettles
pub fn entry_settles(signed: u64, current: u64) -> bool {
    signed == current
}
