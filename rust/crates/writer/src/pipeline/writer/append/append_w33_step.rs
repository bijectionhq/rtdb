//! What a group concludes from each write that it takes: whose work it is, what it arms and where an idle beacon stands.
//!
//! `verification/verus/w33_c03_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A transaction is the application's, unless it changes nothing but trust. A decision of this writer never is only that.
pub open spec fn of_application(batch: bool, decided: bool, undecoded: bool, trust_only: bool) -> bool {
    batch && (decided || undecoded || !trust_only)
}

}

/// Whether a write carries a transaction, as a decision of this writer or as a section of its entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> decided || section))]
pub(super) fn carries_batch(decided: bool, section: bool) -> bool {
    decided || section
}

/// Whether the entry has to be read to tell whether its transaction changes only trust.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> batch && !(decided || undecoded)))]
pub(super) fn reads_trust(batch: bool, decided: bool, undecoded: bool) -> bool {
    batch && !decided && !undecoded
}

/// Whether a write is work of the application. `trust_only` is `false` where nothing had to be read for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> batch && !trust_only))]
pub(super) fn is_application(batch: bool, trust_only: bool) -> bool {
    batch && !trust_only
}

/// Whether the index stages of a write are armed before it is sent. A deferred decision has no sections yet, and a beacon
/// without a transaction changes no index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !deferred && !(beacon && !batch)))]
pub(super) fn arms_index(deferred: bool, batch: bool, beacon: bool) -> bool {
    !deferred && (batch || !beacon)
}

/// Whether a group holds one write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> writes == 1))]
pub(super) fn is_single(writes: usize) -> bool {
    writes == 1
}

/// Whether an idle beacon may stand in its group: alone, and not as the genesis of a segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> writes == 1 && !genesis))]
pub(super) fn admits_idle(writes: usize, genesis: bool) -> bool {
    writes == 1 && !genesis
}

/// Whether a group fills the log as work of a client.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> application || command))]
pub(super) fn is_client_work(application: bool, command: bool) -> bool {
    application || command
}

/// Whether a write may take the room that is kept for erasure. A command of a client never may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(command || !reserved)))]
pub(super) fn is_erasure_work(command: bool, reserved: bool) -> bool {
    !command && reserved
}

/// Whether an accepted append says something about the clocks: a write of it had a ceiling, or none can be proposed any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> closed || bounded))]
pub(super) fn tells_clocks(closed: bool, bounded: bool) -> bool {
    closed || bounded
}

pub(super) enum Encoding<T> {
    Idle(T),
    Genesis,
    Continuing,
    InvalidIdle,
    InvalidGenesis,
}

/// An idle sample takes precedence over genesis, but the combination is invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match idle {
        Some(sample) => if writes == 1 && !genesis { Encoding::Idle(sample) } else { Encoding::InvalidIdle },
        None => if !genesis { Encoding::Continuing } else if writes == 1 { Encoding::Genesis } else { Encoding::InvalidGenesis },
    },
))]
pub(super) fn encoding<T>(writes: usize, idle: Option<T>, genesis: bool) -> Encoding<T> {
    if let Some(sample) = idle {
        return if admits_idle(writes, genesis) { Encoding::Idle(sample) } else { Encoding::InvalidIdle };
    }
    if !genesis { return Encoding::Continuing; }
    if is_single(writes) { Encoding::Genesis } else { Encoding::InvalidGenesis }
}
