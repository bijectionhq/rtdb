//! What a local database decides about its files and its journal.
//!
//! `verification/verus/w22_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A mode that gives no right to the group and none to others.
pub open spec fn owner_alone(mode: u32) -> bool { mode % 64 == 0 }

/// No writer, or one whose last write is known to stand.
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.canServe
pub open spec fn certain(stopped: Option<bool>) -> bool { stopped != Some(true) }

}

/// The mode of a new file. Its owner reads and writes it, and nobody else opens it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 384, owner_alone(out)))]
pub(crate) fn file_mode() -> u32 { 0o600 }

/// The mode of a new directory. Only its owner lists or enters it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 448, owner_alone(out)))]
pub(crate) fn directory_mode() -> u32 { 0o700 }

/// Whether the name of a staged file is free. The removal of one that an earlier crash left took it away, or there was none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> removed || missing))]
pub(crate) fn staging_is_free(removed: bool, missing: bool) -> bool { removed || missing }

/// Whether the database may still answer. `stopped` is that of its writer, and `None` for a database in memory alone. After a
/// failed barrier nobody knows what the file holds, so only a fresh open answers again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> certain(stopped)))]
pub(crate) fn may_answer(stopped: Option<bool>) -> bool {
    match stopped {
        Some(stopped) => !stopped,
        None => true,
    }
}
