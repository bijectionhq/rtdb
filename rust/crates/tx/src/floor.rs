//! The requested and committed history floor and the hold that clamped it.

use rtdb_history::history_pin::{FloorClamp, HoldingPins};
use rtdb_log::restorable_floor::RestorableFloor;

/// What a raise left in force.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// The pins that hold below `requested`, where one of them is what clamped the raise. `None` where only a reaction lane is.
    pub pins: Option<HoldingPins>,
}
