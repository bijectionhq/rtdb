//! When an answer of `rtdb.admin.v1` is about the order that asked for it.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/client` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lifecycle state reported by the database's administrator.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DatabaseStatus {
    Serving,
    Suspending,
    Suspended,
    Resuming,
    Quarantined,
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An undone head is kept if the order named it, and discarded if the order did not.
pub(super) open spec fn accounted(rewound: bool, kept: bool, named: bool) -> bool {
    rewound ==> kept == named
}

}

/// Whether `told` holds the bytes of `asked` and no others.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told@ =~= asked@))]
pub(super) fn is_same(told: &[u8], asked: &[u8]) -> bool {
    if told.len() != asked.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= told@.len(),
            told@.len() == asked@.len(),
            forall|k: int| 0 <= k < at ==> #[trigger] told@[k] == asked@[k],
        decreases told@.len() - at,
    ))]
    while at < told.len() {
        if told[at] != asked[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// A lifecycle reply names the requested database and a defined, nonzero state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (told@ =~= asked@ && 1 <= state <= 6),
    out matches Some(status) ==> state == match status {
        DatabaseStatus::Serving => 1i32,
        DatabaseStatus::Suspending => 2i32,
        DatabaseStatus::Suspended => 3i32,
        DatabaseStatus::Resuming => 4i32,
        DatabaseStatus::Quarantined => 5i32,
        DatabaseStatus::Ended => 6i32,
    },
))]
pub(super) fn status_for(told: &[u8], asked: &[u8], state: i32) -> Option<DatabaseStatus> {
    if !is_same(told, asked) { return None; }
    match state {
        1 => Some(DatabaseStatus::Serving),
        2 => Some(DatabaseStatus::Suspending),
        3 => Some(DatabaseStatus::Suspended),
        4 => Some(DatabaseStatus::Resuming),
        5 => Some(DatabaseStatus::Quarantined),
        6 => Some(DatabaseStatus::Ended),
        _ => None,
    }
}

/// A missing revision is distinct from revision zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (status is Some && revision is Some),
    out matches Some(pair) ==> status == Some(pair.0) && revision == Some(pair.1),
))]
pub(super) fn head_for(status: Option<DatabaseStatus>, revision: Option<u64>) -> Option<(DatabaseStatus, u64)> {
    match (status, revision) {
        (Some(state), Some(version)) => Some((state, version)),
        _ => None,
    }
}

/// Whether both parts of an answer are those of the order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (told@ =~= asked@ && also_told@ =~= also_asked@)))]
pub(super) fn is_pair(told: &[u8], asked: &[u8], also_told: &[u8], also_asked: &[u8]) -> bool {
    is_same(told, asked) && is_same(also_told, also_asked)
}

/// Whether an answer proves the erasure of the database `asked`. A proof of no bytes proves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (told@ =~= asked@ && proof_bytes > 0)))]
pub(super) fn is_proof(told: &[u8], asked: &[u8], proof_bytes: usize) -> bool {
    proof_bytes > 0 && is_same(told, asked)
}

/// Whether a certificate is about the loss of the order and ends as many databases as the order named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_loss || ended != named)))]
pub(super) fn ends_each(same_loss: bool, ended: usize, named: usize) -> bool {
    same_loss && ended == named
}

/// Whether a restore says what became of the head that it undid. One that undid nothing has nothing to say.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> accounted(rewound, kept, named)))]
pub(super) fn accounts_for(rewound: bool, kept: bool, named: bool) -> bool {
    !rewound || kept == named
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_answer_is_the_same_only_byte_for_byte() {
        assert!(is_same(b"", b"") && is_same(b"app", b"app"));
        for (told, asked) in [(&b"ap"[..], &b"app"[..]), (b"app", b"ap"), (b"apq", b"app"), (b"bpp", b"app")] {
            assert!(!is_same(told, asked), "{told:?} {asked:?}");
        }
    }
}
