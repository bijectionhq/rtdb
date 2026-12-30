use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

/// The parent's held cut a fork child opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkCut {
    Head,
    Exact { position: u64, time: Timestamp, cap: Option<Timestamp>, valid_time: Option<Timestamp> },
    /// A loss successor of `lost`: it stays parked until `lost`'s checked `End` names it as its lost successor.
    /// `lost` is the parent when the successor forks the lost database's checkpoint, and the lost fork child when it
    /// inherits that child's fork root.
    DeclaredLoss { lost: Uuid, inherited: Option<InheritedCut> },
}

/// The exact selection over an unprojected parent checkpoint, independent of the immediate loss predecessor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InheritedCut {
    pub position: u64,
    pub time: Timestamp,
    pub cap: Option<Timestamp>,
    pub valid_time: Option<Timestamp>,
}

impl ForkCut {
    pub fn exact(self) -> Option<InheritedCut> {
        match self {
            Self::Exact { position, time, cap, valid_time } => Some(InheritedCut { position, time, cap, valid_time }),
            Self::DeclaredLoss { inherited, .. } => inherited,
            Self::Head => None,
        }
    }
}
