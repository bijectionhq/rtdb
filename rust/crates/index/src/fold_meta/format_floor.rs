//! The highest writer format floor the log has raised; a reader that supports less refuses the root.

/// Zero, the first format, is the floor of a log that never raised one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct FormatFloor(pub(super) u32);

impl FormatFloor {
    /// A floor never falls, so a lower `version` leaves it where it is.
    pub(super) fn raise(&mut self, version: u32) { self.0 = self.0.max(version); }
}
