//! The highest writer format floor the log has raised; a reader that supports less refuses the root.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Zero, the first format, is the floor of a log that never raised one.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, Default, PartialEq, Eq))]
pub(super) struct FormatFloor(pub(super) u32);

impl FormatFloor {
    /// A floor never falls, so a lower `version` leaves it where it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).0 >= old(self).0,
            final(self).0 >= version,
            final(self).0 == if old(self).0 < version { version } else { old(self).0 },
    ))]
    pub(super) fn raise(&mut self, version: u32) { self.0 = self.0.max(version); }
}
