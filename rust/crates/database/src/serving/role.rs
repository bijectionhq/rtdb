//! What a node may do with the databases that it serves. Verus area `attachment_access`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Sealed serving role of a placed database handle.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq))]
pub enum ServingRole {
    /// Standard node serving reads and (when seated as writer) writes.
    #[cfg_attr(not(verus_keep_ghost), default)]
    ReadWrite,
    /// Stateless read-only analytical reader holding no writer tenure or Logkeeper write seat.
    /// Executes cut-pinned reads under an isolated analytical `MemoryBudget` and refuses all writes.
    StatelessAnalytical,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServingRole {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is StatelessAnalytical)))]
    pub fn is_stateless_analytical(self) -> bool { matches!(self, Self::StatelessAnalytical) }
}
