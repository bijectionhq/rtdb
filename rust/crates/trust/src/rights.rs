#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Right {
    Read,
    Write,
    HandoffWriter,
    ReadFootprint,
    ReadProtected,
    ReadPublicRoots,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RightSet(u8);

impl RightSet {
    pub const NONE: Self = Self(0);

    pub const fn only(right: Right) -> Self {
        Self(1 << right as u8)
    }

    pub const fn with(self, right: Right) -> Self {
        Self(self.0 | Self::only(right).0)
    }

    pub const fn contains(self, right: Right) -> bool {
        Self::only(right).is_subset_of(self)
    }

    pub const fn is_subset_of(self, ceiling: Self) -> bool {
        self.0 & ceiling.0 == self.0
    }
}

impl FromIterator<Right> for RightSet {
    fn from_iter<T: IntoIterator<Item = Right>>(rights: T) -> Self {
        rights.into_iter().fold(Self::NONE, Self::with)
    }
}

#[cfg(test)]
mod tests {
    use super::{Right, RightSet};

    #[test]
    fn writer_handoff_and_database_write_are_independent_rights() {
        let handoff = RightSet::only(Right::Read).with(Right::HandoffWriter);
        let write: RightSet = [Right::Read, Right::Write].into_iter().collect();
        assert!(RightSet::only(Right::Read).is_subset_of(handoff));
        assert!(RightSet::NONE.is_subset_of(write));
        assert!(!handoff.is_subset_of(write));
        assert!(!write.is_subset_of(handoff));
    }
}
