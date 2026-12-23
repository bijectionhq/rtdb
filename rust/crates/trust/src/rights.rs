use serde::{Deserialize, Deserializer, Serialize, Serializer};

mod grant_step;
mod write_step;

pub use grant_step::Grant;
pub use write_step::{WritePath, WriteUse};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[repr(u8)]
pub enum Right {
    Read = 0,
    Write = 1,
    HandoffWriter = 2,
    ReadFootprint = 3,
    ReadProtected = 4,
    Span = 5,
    RetirePool = 6,
    // Ordinals 7 and 8 are reserved.
    Erase = 9,
    Export = 10,
}

impl Right {
    pub const ALL: [Self; 9] = [
        Self::Read,
        Self::Write,
        Self::HandoffWriter,
        Self::ReadFootprint,
        Self::ReadProtected,
        Self::Span,
        Self::RetirePool,
        Self::Erase,
        Self::Export,
    ];
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RightSet(u16);

impl RightSet {
    pub const NONE: Self = Self(0);
    pub const ALL: Self = Self(0x7f);
    const KNOWN_BITS: Self = Self::ALL.with(Right::Erase).with(Right::Export);
    pub const DATABASE_ALL: Self = Self::only(Right::Read)
        .with(Right::Write)
        .with(Right::ReadFootprint)
        .with(Right::ReadProtected);

    /// Every right that a write needs on its path. Native Transact, a session and typed Submit all ask here.
    pub fn of_write(path: WritePath, used: WriteUse) -> Self {
        let needs = write_step::write_needs(path, used);
        [(needs.erase, Right::Erase), (needs.write, Right::Write), (needs.read, Right::Read)]
            .into_iter().filter_map(|(needed, right)| needed.then_some(right)).collect()
    }

    /// What a configured grant of these rights answers to a request that needs all of `needed`.
    pub fn grant(self, needed: Self) -> Grant {
        let told = grant_step::Told { read: Self::only(Right::Read).0, write: Self::only(Right::Write).0 };
        grant_step::grant(self.0, needed.0, told)
    }

    pub const fn only(right: Right) -> Self {
        Self(1 << right as u8)
    }

    pub const fn with(self, right: Right) -> Self {
        Self(self.0 | Self::only(right).0)
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn bits(self) -> u16 {
        self.0
    }

    pub const fn from_bits(bits: u16) -> Option<Self> {
        if Self(bits).is_subset_of(Self::KNOWN_BITS) { Some(Self(bits)) } else { None }
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn contains(self, right: Right) -> bool {
        Self::only(right).is_subset_of(self)
    }

    pub const fn is_subset_of(self, ceiling: Self) -> bool {
        self.0 & ceiling.0 == self.0
    }

    pub fn iter(self) -> impl Iterator<Item = Right> {
        Right::ALL.into_iter().filter(move |right| self.contains(*right))
    }
}

impl From<Right> for RightSet {
    fn from(right: Right) -> Self {
        Self::only(right)
    }
}

impl FromIterator<Right> for RightSet {
    fn from_iter<T: IntoIterator<Item = Right>>(rights: T) -> Self {
        rights.into_iter().fold(Self::NONE, Self::with)
    }
}

impl Serialize for RightSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let rights: Vec<Right> = self.iter().collect();
        rights.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for RightSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let rights = Vec::<Right>::deserialize(deserializer)?;
        let mut set = Self::NONE;
        for right in rights {
            if set.contains(right) {
                return Err(serde::de::Error::custom("duplicate right in right set"));
            }
            set = set.with(right);
        }
        Ok(set)
    }
}

#[cfg(test)]
mod tests {
    use super::{Right, RightSet, WritePath, WriteUse};

    #[test]
    fn the_paths_differ_only_for_an_erase_alone_and_for_a_write_without_effects() {
        let of = |path, erases, writes, reads| RightSet::of_write(path, WriteUse { erases, writes, reads });
        let (read, write, erase) = (RightSet::only(Right::Read), RightSet::only(Right::Write), RightSet::only(Right::Erase));
        for path in [WritePath::Native, WritePath::Session, WritePath::Typed] {
            assert_eq!(of(path, false, true, false), write);
            assert_eq!(of(path, false, true, true), write.union(read));
            assert_eq!(of(path, true, true, false), write.union(erase));
        }
        assert_eq!(of(WritePath::Native, true, false, false), erase);
        assert_eq!(of(WritePath::Typed, true, false, false), erase);
        assert_eq!(of(WritePath::Session, true, false, false), erase.union(write));
        assert_eq!(of(WritePath::Native, false, false, false), read);
    }

    #[test]
    fn writer_handoff_and_database_write_are_independent_rights() {
        let handoff = RightSet::only(Right::Read).with(Right::HandoffWriter);
        let write: RightSet = [Right::Read, Right::Write].into_iter().collect();
        assert!(RightSet::only(Right::Read).is_subset_of(handoff));
        assert!(RightSet::NONE.is_subset_of(write));
        assert!(!handoff.is_subset_of(write));
        assert!(!write.is_subset_of(handoff));
        assert_eq!(RightSet::from_bits(write.bits()), Some(write));
        assert_eq!(RightSet::from_bits(0x7f), Some(RightSet::ALL));
        let wire = serde_json::to_string(&handoff).unwrap();
        assert_eq!(serde_json::from_str::<RightSet>(&wire).unwrap(), handoff);
        assert!(serde_json::from_str::<RightSet>(r#"["read","read"]"#).is_err());
    }

    #[test]
    fn span_uses_bit_five_and_requires_an_explicit_database_grant() {
        let span = RightSet::only(Right::Span);
        assert_eq!(RightSet::from_bits(1 << 5), Some(span));
        assert_eq!(RightSet::ALL.iter().count(), 7);
        assert!(!span.is_subset_of(RightSet::DATABASE_ALL));
        assert_eq!(serde_json::to_string(&span).unwrap(), r#"["span"]"#);
        assert!(serde_json::from_str::<RightSet>(r#"["read-public-roots"]"#).is_err());
    }

    #[test]
    fn retired_rights_are_rejected_in_masks_and_names() {
        for mask in [0x080, 0x100, 0x17f, 0x800] {
            assert_eq!(RightSet::from_bits(mask), None);
        }
        for names in [r#"["escrow-hold"]"#, r#"["assert-reader-scope"]"#] {
            assert!(serde_json::from_str::<RightSet>(names).is_err());
        }
    }

    #[test]
    fn export_stays_outside_bootstrap_and_does_not_follow_read_write_or_erase() {
        let export = RightSet::only(Right::Export);
        assert_eq!(RightSet::from_bits(0x0400), Some(export));
        assert_eq!(serde_json::from_str::<RightSet>(r#"["export"]"#).unwrap(), export);
        let reads_writes_erases = RightSet::DATABASE_ALL.with(Right::Erase);
        for grant in [RightSet::ALL, RightSet::DATABASE_ALL, reads_writes_erases] {
            assert!(!grant.contains(Right::Export));
        }
        assert!(!crate::access::AssignmentRoot::ceiling().rights.contains(Right::Export));
    }

    #[test]
    fn erasure_is_an_explicit_right_outside_aggregate_grants() {
        let erase = RightSet::only(Right::Erase);
        assert_eq!(RightSet::from_bits(0x0200), Some(erase));
        assert_eq!(serde_json::from_str::<RightSet>(r#"["erase"]"#).unwrap(), erase);
        for grant in [RightSet::ALL, RightSet::DATABASE_ALL, RightSet::only(Right::Write)] {
            assert!(!grant.contains(Right::Erase));
        }
        assert!(!erase.contains(Right::Write));
    }
}
