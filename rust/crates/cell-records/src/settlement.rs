//! What the last write of a control record still owes when the process before stopped between two writes.
//!
//! A fence identity is installed by two registers, and a founder entry is written beside the trust history that signs it.
//! Each function takes what one read says and answers the next write. The callers write at the tag they read and ask
//! again, so whichever process goes on finishes the work. `verification/verus/control_settlement` mounts this file, and
//! `RTDB.Cell.Settlement` states both decisions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The installation record of a fence identity.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: control_settlement
pub enum Installation {
    Unrecorded,
    /// An installer proposed a first lineage. `own` says that it is the asking ledger's.
    Pending { own: bool },
    Installed,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: control_settlement
pub enum InstallStep {
    /// Read the registered lineage. If its object is lost, the read refuses.
    Answer,
    /// Record that the identity is installed. Its lineage stands already.
    Settle,
    /// Record the asking ledger's own first lineage, also over that of an installer that may never ask again.
    Propose,
    /// Create the lineage that the record proposes.
    Create,
}

/// The next step of an installation. `registered` says that a lineage stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held {
        Installation::Installed => InstallStep::Answer,
        Installation::Unrecorded => if registered { InstallStep::Settle } else { InstallStep::Propose },
        Installation::Pending { own } =>
            if registered { InstallStep::Settle } else if own { InstallStep::Create } else { InstallStep::Propose },
    },
))]
// lean-link: control_settlement = RTDB.Cell.Settlement.installStep
pub fn install_step(held: Installation, registered: bool) -> InstallStep {
    match held {
        Installation::Installed => InstallStep::Answer,
        Installation::Unrecorded => if registered { InstallStep::Settle } else { InstallStep::Propose },
        Installation::Pending { own } => {
            if registered {
                InstallStep::Settle
            } else if own {
                InstallStep::Create
            } else {
                InstallStep::Propose
            }
        }
    }
}

/// Whether a founder entry that landed is final: the trust revision that `signed` it is the `current` one, read after the
/// entry. Otherwise a rotation overtook the entry, and it is signed anew before anyone gets an answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (signed == current),
))]
// lean-link: control_settlement = RTDB.Cell.Settlement.entrySettles
pub fn entry_settles(signed: u64, current: u64) -> bool {
    signed == current
}
