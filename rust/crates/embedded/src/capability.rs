//! Which kinds of index and view the engine in memory serves.
//!
//! A program names what it needs when it is admitted, and a kind that is not there refuses it then. Nothing answers from a
//! scan in place of an index that is missing.
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Capability {
    /// Rows by the order of a key.
    Ordered,
    /// Counts and sums of a group.
    Total,
    Spatial,
    Text,
    Vector,
    /// The stored result of a query that the writer keeps up to date.
    MaintainedView,
    /// The database as it was at an earlier cut, in place of what it is.
    Restore,
}

impl Capability {
    pub const ALL: [Self; 7] =
        [Self::Ordered, Self::Total, Self::Spatial, Self::Text, Self::Vector, Self::MaintainedView, Self::Restore];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support {
    Present,
    /// It belongs here and is not built yet.
    Missing,
    /// Another part of the system has it, and this one never will.
    OutOfScope,
}

/// A program needs what this engine does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unsupported {
    pub capability: Capability,
    pub support: Support,
}

impl fmt::Display for Unsupported {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "the embedded engine does not serve {:?}: {:?}", self.capability, self.support)
    }
}

impl std::error::Error for Unsupported {}

/// A vector search compares every vector of the rows that its filter admits. So it is exact, and its time grows with them.
pub fn support(capability: Capability) -> Support {
    match capability {
        Capability::Ordered | Capability::Total | Capability::Spatial | Capability::Text | Capability::Vector => Support::Present,
        Capability::MaintainedView => Support::Missing,
        // A family directory orders the lifecycle of its members, also this. The log of one database only goes on.
        Capability::Restore => Support::OutOfScope,
    }
}

pub fn require(capability: Capability) -> Result<(), Unsupported> {
    match support(capability) {
        Support::Present => Ok(()),
        support => Err(Unsupported { capability, support }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_present_kind_is_admitted() {
        let refused: Vec<_> = Capability::ALL.into_iter().filter(|capability| require(*capability).is_err()).collect();
        assert_eq!(refused, [Capability::MaintainedView, Capability::Restore]);
        for capability in refused {
            assert_eq!(require(capability), Err(Unsupported { capability, support: support(capability) }));
        }
    }
}
