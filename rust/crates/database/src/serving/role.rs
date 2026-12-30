//! What a node may do with the databases that it serves. Verus area `attachment_access`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Sealed serving role of a placed database handle.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServingRole {
    /// Standard node serving reads and (when seated as writer) writes.
    ReadWrite,
    /// Stateless read-only analytical reader holding no writer tenure or Logkeeper write seat.
    /// Executes cut-pinned reads under an isolated analytical `MemoryBudget` and refuses all writes.
    StatelessAnalytical,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition that the default is ReadWrite.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ServingRole {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is ReadWrite))]
    fn default() -> Self { Self::ReadWrite }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServingRole {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is StatelessAnalytical)))]
    pub fn is_stateless_analytical(self) -> bool { matches!(self, Self::StatelessAnalytical) }
}
