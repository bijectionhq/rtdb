//! Which databases continue the history of one that ended.
//!
//! Logkeeper ends a log and names no other. The closing write of the head carries this record in its annex, so the end and
//! its successors become visible together, and an ended head takes no later write.

use rtdb_domain::placement::PoolId;
use uuid::Uuid;

/// The most successors that one split names. Each takes at most 176 bytes, so all of them fit the annex beside its other sections.
pub const MAX_SPLIT_SUCCESSORS: usize = 16;

/// A database that continues another one. Both lie in one storage domain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Successor {
    pub pool: PoolId,
    pub db: Uuid,
}

/// One child of a split, and the digest of the filter that selects its rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitChild {
    pub successor: Successor,
    pub filter: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Succession {
    /// Between two and [`MAX_SPLIT_SUCCESSORS`] children, each named once.
    Split { children: Vec<SplitChild> },
    /// A declared loss, and the database that continues from its durable point if there is one.
    Lost { successor: Option<Successor> },
}

impl Succession {
    pub fn successors(&self) -> impl Iterator<Item = &Successor> {
        let (split, lost) = match self {
            Self::Split { children } => (children.as_slice(), None),
            Self::Lost { successor } => (&[][..], successor.as_ref()),
        };
        split.iter().map(|child| &child.successor).chain(lost)
    }
}
