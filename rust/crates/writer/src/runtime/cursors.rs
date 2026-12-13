//! Cursor admission and retention carriers shared with the writer's backup operations.

use rtdb_value::{coord::Version, timestamp::Timestamp};

/// Holds the retention of a certified cursor cut until its ordered pin is installed.
pub trait CursorRetention: Send {}

/// What the writer's ordered record of a change-feed cursor pin admitted (SHARD-v2 R62), for the shard runtime to hold on every owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorPinOrder {
    /// An enrollment recorded at `enrollment`, holding history from `after` until `window` ends. One recorded under a name whose
    /// earlier enrollment is still live supersedes it.
    Enroll { enrollment: Version, after: Version, window: rtdb_history::history_pin::CursorPinWindow },
    /// An acknowledgement of the enrollment recorded at `enrollment`, moving its hold up to `after`.
    Acknowledge { enrollment: Version, after: Version },
}

/// What the shard runtime vouches for before the writer orders a change-feed cursor pin at `after` (SHARD-v2 R62): the cut across every
/// owner, resolved where the writer's own head cannot answer, and the hold that keeps every owner's retention at that cut until the
/// ordered pin is installed on all of them. The writer drops it after installing the ordered pin.
pub struct CursorCover {
    /// The system time of the version line at `after`, from home's ledger or the owners' durable streams. `None` where the writer's own
    /// head answers it (a database of one shard).
    pub time: Option<Timestamp>,
    /// The newest version the retained certified cut covers: a position above it is no version every owner can vouch for. `None` where
    /// the writer's own head bounds it (a database of one shard).
    pub certified: Option<Version>,
    _held: Option<Box<dyn CursorRetention>>,
}

impl CursorCover {
    /// The cover of a database of one shard: the writer's own head and batch table answer, and nothing else is held (N = 1).
    pub fn local() -> Self { Self { time: None, certified: None, _held: None } }

    /// A cover of every owner at `after`: `held` keeps their retention and is released when the cover drops.
    pub fn across_owners(time: Timestamp, certified: Version, held: impl CursorRetention + 'static) -> Self {
        Self { time: Some(time), certified: Some(certified), _held: Some(Box::new(held)) }
    }
}

/// What the shard runtime vouches for before the writer orders a named history hold at `after` (R76): the version line's bounds, and no
/// read cover. A hold is admitted by every owner's durable floor, which an owner refuses `CUT_RETIRED` where
/// it already retired the hold's history, so no owner needs a reader here, a seated one included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HoldBound {
    /// The newest version the retained certified cut covers: a position above it is no version every owner can vouch for. `None` where
    /// the writer's own head bounds it (a database of one shard).
    pub certified: Option<Version>,
    /// The system time of the version line at `after`, from home's ledger. `None` where the writer's own batch table answers it.
    pub time: Option<Timestamp>,
}

impl HoldBound {
    /// The bound of a database of one shard: the writer's own head and batch table answer (N = 1).
    pub fn local() -> Self { Self { certified: None, time: None } }
}
