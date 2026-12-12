//! The requested and committed history floor and the hold that clamped it.

use rtdb_log::restorable_floor::RestorableFloor;

/// What kept a raise below the cut it asked for: the floor never passes a cut something still reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloorHolder {
    /// A live history pin or durable keyed lane, holding from its feed cursor or batch.
    Hold,
    /// A live scoped hold, holding from its floor's batch.
    ScopedHold,
    /// A read pinned at a cut of this database.
    PinnedCut,
    /// A fork child's birth cut, its own or a pending fork's, which a restore may promote in its place.
    ForkBirth,
    /// An owner's durable root at N > 1 (SHARD-v2 R60 RC5): a declared loss of that owner may cut the database back to it, so
    /// the history above it stays restorable until the owner's next root covers the raise.
    OwnerRoot,
}

/// The lowest cut a holder keeps readable, which a raise clamps to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloorClamp {
    pub holder: FloorHolder,
    pub at: u64,
    /// The shard whose hold clamped the raise, `None` for a database of one shard and for a hold of home's own
    /// (SHARD-v2 A21).
    pub shard: Option<u32>,
}

/// What a raise left in force.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloorRaise {
    /// The cut the raise asked for.
    pub requested: u64,
    /// The cut the raise went to: `requested`, or the clamp below it.
    pub raised_to: u64,
    /// The restorable floor in force once the raise's root is published, which that root records as its
    /// `writer_history_floor`. It never falls; a raise to or below it changes nothing and logs nothing.
    pub floor: RestorableFloor,
    /// What held the raise below `requested`, if anything did.
    pub clamp: Option<FloorClamp>,
}
