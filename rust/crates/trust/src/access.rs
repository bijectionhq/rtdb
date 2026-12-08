//! The access field of an assigned capability chain.
//!
//! Every link of a chain under the pool's [`ASSIGNMENT_ROOT`] carries an [`Access`], no link narrows to a wider
//! access than its parent's, and the leaf's access decides which verbs the chain admits, beside its rights.
//! A chain under any other root carries no access.

use crate::rights::{Right, RightSet};

/// The id of the pool's single-key assignment root, which holds the Cell assignment key.
pub const ASSIGNMENT_ROOT: &str = "assignment";

/// Access bits: Read 1, Write 2, Shape 4, Recover 8.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Access(u8);

/// One verb an assigned chain is checked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessVerb {
    /// Reads of a database's rows, heads and footprint.
    Read,
    /// Appends under the writer epoch, and writer handoff.
    Write,
    /// A pool or range feed of the assigned interval.
    Feed,
    /// Lifecycle Create of a database of the pool.
    Create,
    /// Lifecycle Fork of a database of the pool, its discard and its attach.
    Fork,
    /// Lifecycle Restore of a database of the pool.
    Restore,
    /// Lifecycle Drop of a database of the pool.
    Drop,
    /// The terminal seal that splits a database's range.
    Split,
}

impl Access {
    pub const READ: Self = Self(1);
    pub const WRITE: Self = Self(2);
    pub const SHAPE: Self = Self(4);
    pub const RECOVER: Self = Self(8);
    const ALL: u8 = 0b1111;

    /// The access whose bits are `bits`: nonempty and within Read, Write, Shape and Recover.
    pub const fn from_bits(bits: u8) -> Option<Self> {
        if bits != 0 && bits & !Self::ALL == 0 { Some(Self(bits)) } else { None }
    }

    pub const fn bits(self) -> u8 {
        self.0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Whether a child link's `self` is never wider than its parent's.
    pub const fn is_subset_of(self, parent: Self) -> bool {
        parent.contains(self)
    }

    /// Whether this access admits `verb`.
    /// Read admits reads and feeds; Write admits appends; Shape admits splits, forks and feeds of a range;
    /// Recover admits lifecycle Create, Fork, Restore and Drop.
    pub const fn admits(self, verb: AccessVerb) -> bool {
        let needed = match verb {
            AccessVerb::Read => Self::READ.0,
            AccessVerb::Write => Self::WRITE.0,
            AccessVerb::Feed => Self::READ.0 | Self::SHAPE.0,
            AccessVerb::Split => Self::SHAPE.0,
            AccessVerb::Fork => Self::SHAPE.0 | Self::RECOVER.0,
            AccessVerb::Create | AccessVerb::Restore | AccessVerb::Drop => Self::RECOVER.0,
        };
        self.0 & needed != 0
    }

    /// The data rights this access leaves of `rights` on a database: Read keeps the read rights, Write keeps the
    /// write and handoff rights, and Shape and Recover keep none.
    pub fn database_rights(self, rights: RightSet) -> RightSet {
        let mut kept = RightSet::NONE;
        if self.contains(Self::READ) {
            kept = kept
                .with(Right::Read)
                .with(Right::ReadFootprint)
                .with(Right::ReadProtected)
                .with(Right::ReadPublicRoots);
        }
        if self.contains(Self::WRITE) {
            kept = kept.with(Right::Write).with(Right::HandoffWriter);
        }
        rights.iter().filter(|right| kept.contains(*right)).collect()
    }

    /// The rights this access leaves of `rights` on a feed: Read or Shape keeps Read.
    pub fn feed_rights(self, rights: RightSet) -> RightSet {
        if !self.admits(AccessVerb::Feed) {
            return RightSet::NONE;
        }
        rights.iter().filter(|right| matches!(right, Right::Read | Right::ReadPublicRoots)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn access_bits_are_closed_nonempty_and_admit_their_verbs() {
        assert_eq!(Access::from_bits(0), None);
        assert_eq!(Access::from_bits(16), None);
        assert_eq!(Access::from_bits(15).map(Access::bits), Some(15));
        assert!(Access::READ.admits(AccessVerb::Feed));
        assert!(Access::SHAPE.admits(AccessVerb::Feed));
        assert!(!Access::SHAPE.admits(AccessVerb::Read));
        assert!(Access::SHAPE.admits(AccessVerb::Fork));
        assert!(Access::RECOVER.admits(AccessVerb::Fork));
        assert!(!Access::SHAPE.admits(AccessVerb::Create));
        assert!(Access::RECOVER.admits(AccessVerb::Drop));
        assert!(!Access::SHAPE.admits(AccessVerb::Drop));
        assert!(!Access::RECOVER.admits(AccessVerb::Split));
        assert!(Access::READ.is_subset_of(Access::READ.union(Access::WRITE)));
        assert!(!Access::READ.union(Access::WRITE).is_subset_of(Access::READ));
    }

    #[test]
    fn access_narrows_database_and_feed_rights() {
        let all = RightSet::DATABASE_ALL.with(Right::HandoffWriter);
        assert!(!Access::READ.database_rights(all).contains(Right::Write));
        assert!(Access::READ.database_rights(all).contains(Right::Read));
        assert!(Access::WRITE.database_rights(all).contains(Right::Write));
        assert!(!Access::WRITE.database_rights(all).contains(Right::Read));
        assert!(Access::SHAPE.database_rights(all).is_empty());
        assert!(Access::SHAPE.feed_rights(all).contains(Right::Read));
        assert!(Access::RECOVER.feed_rights(all).is_empty());
    }
}
