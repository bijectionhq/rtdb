//! Which restore cuts replay can bind to the folded ancestry.
//! The Verus area `restore_floor` checks this against the writer's floor selection.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the proof relies on for the version of the cut.
#[derive(Clone, Copy)]
pub(super) enum Basis {
    /// Genesis and a sealed frame have separate evidence in the database's own log.
    Local,
    ForkBirth,
    DeclaredLoss,
}

/// A loss successor can have both an inherited birth and a certified start of its own log.
/// Only a successor with no ancestor takes the version from the log start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match basis {
        Basis::Local => true,
        Basis::ForkBirth => !after_loss && inherited == Some(cut),
        Basis::DeclaredLoss => after_loss && (inherited == Some(cut) || (inherited is None && cut == start)),
    },
))]
pub(super) fn agrees(basis: Basis, after_loss: bool, inherited: Option<u64>, start: u64, cut: u64) -> bool {
    match basis {
        Basis::Local => true,
        Basis::ForkBirth => !after_loss && matches!(inherited, Some(at) if at == cut),
        Basis::DeclaredLoss => after_loss && cut == inherited.unwrap_or(start),
    }
}
