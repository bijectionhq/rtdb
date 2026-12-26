//! What a home decides of its fence registers: whether they have to be asked, whether what they answered still counts, and
//! which fence writes wait for them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the fences stand when a writer opens a database.
#[derive(Clone, Copy)]
pub(super) enum Opening {
    /// No ledger has a tag that a register would have to confirm.
    Enrolled,
    /// This home has no registers to ask.
    Unavailable,
    Pending,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Both are known, and they are the same.
pub(super) open spec fn known_same(same: Option<bool>) -> bool { same == Some(true) }

}

/// How the fences stand when a writer opens a database whose ledgers may have tags.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Enrolled <==> untagged,
        out is Unavailable <==> !untagged && !registers,
))]
pub(super) fn opening(untagged: bool, registers: bool) -> Opening {
    if untagged {
        Opening::Enrolled
    } else if !registers {
        Opening::Unavailable
    } else {
        Opening::Pending
    }
}

/// Whether what is held is what is asked about. `same` is none where nothing is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> known_same(same)))]
pub(super) fn is_current(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

/// Whether the home asks the registers for the tags of its ledgers. A seat that parks, or whose lineage a rebuild has closed,
/// asks nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> registers && !(parking || enrolled || draining),
))]
pub(super) fn may_observe(parking: bool, enrolled: bool, registers: bool, draining: bool) -> bool {
    !parking && !enrolled && registers && !draining
}

/// Whether a read that is under way answers another question than the present one, so that a new one begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> under_way is Some && !known_same(under_way)))]
pub(super) fn drops_read(under_way: Option<bool>) -> bool {
    match under_way {
        Some(same) => !same,
        None => false,
    }
}

/// How many rebuilds closed a lineage, of which nothing is held before the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held matches Some(count) ==> out == count, held is None ==> out == 0,
))]
pub(super) fn drains(held: Option<u64>) -> u64 {
    match held {
        Some(count) => count,
        None => 0,
    }
}

/// Whether an approval that was read at the count `then` still counts. No rebuild began since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> now == then))]
pub(super) fn approval_stands(now: u64, then: u64) -> bool {
    now == then
}

/// Whether a write with so many claims needs the gate of the fences.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> claims != 0))]
pub(super) fn needs_gate(claims: usize) -> bool {
    claims > 0
}

/// Whether a claim waits for the enrollment of its ledger: this open confirmed no tags, or not one of the claimed lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> enrolled && known_same(lineage)))]
pub(super) fn waits(enrolled: bool, lineage: Option<bool>) -> bool {
    match lineage {
        Some(same) => !enrolled || !same,
        None => true,
    }
}

/// Whether a write goes on without any register, since it has no fence operation or is only validated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> operations == 0 || validates))]
pub(super) fn passes_unasked(operations: usize, validates: bool) -> bool {
    operations == 0 || validates
}

/// Whether a stamp is written to the log as the mark of its lineage: it is the ledger's own, it is the one that the register
/// holds now, and the ledger is this database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ledger && current && own))]
pub(super) fn marks_lineage(ledger: bool, current: bool, own: bool) -> bool {
    ledger && current && own
}
