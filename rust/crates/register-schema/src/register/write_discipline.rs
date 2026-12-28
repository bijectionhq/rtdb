//! Which writes a register family admits after the one that creates a register. Verus area `write_discipline`.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

/// Write discipline declared by a [`RegisterFamily`](super::RegisterFamily).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriteDiscipline {
    /// Written once by [`Register::create`](super::Register::create), never overwritten or deleted.
    CreateOnly,
    /// Written once by [`Register::create`](super::Register::create), later deleted once done or disposed.
    CreateThenDelete,
    /// Updated conditionally by [`Register::cas`](super::Register::cas) (create when absent, replace under the observed tag), never deleted.
    Cas,
    /// Updated conditionally by [`Register::cas`](super::Register::cas), deleted conditionally or on disposal.
    CasThenDelete,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl WriteDiscipline {
    /// Whether this discipline authorizes conditional replacement under an observed tag.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out == (self is Cas || self is CasThenDelete)))]
    pub const fn allows_replace(self) -> bool {
        matches!(self, Self::Cas | Self::CasThenDelete)
    }

    /// Whether this discipline authorizes deletion.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out == (self is CreateThenDelete || self is CasThenDelete)))]
    pub const fn allows_delete(self) -> bool {
        matches!(self, Self::CreateThenDelete | Self::CasThenDelete)
    }
}
