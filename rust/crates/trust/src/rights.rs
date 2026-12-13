use serde::{Deserialize, Deserializer, Serialize, Serializer};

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
    EscrowHold = 8,
}

impl Right {
    pub const ALL: [Self; 8] = [
        Self::Read,
        Self::Write,
        Self::HandoffWriter,
        Self::ReadFootprint,
        Self::ReadProtected,
        Self::Span,
        Self::RetirePool,
        Self::EscrowHold,
    ];
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RightSet(u16);

impl RightSet {
    pub const NONE: Self = Self(0);
    pub const ALL: Self = Self(0x17f);
    pub const DATABASE_ALL: Self = Self::only(Right::Read)
        .with(Right::Write)
        .with(Right::ReadFootprint)
        .with(Right::ReadProtected);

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
        if Self(bits).is_subset_of(Self::ALL) { Some(Self(bits)) } else { None }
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
    use super::{Right, RightSet};

    #[test]
    fn writer_handoff_and_database_write_are_independent_rights() {
        let handoff = RightSet::only(Right::Read).with(Right::HandoffWriter);
        let write: RightSet = [Right::Read, Right::Write].into_iter().collect();
        assert!(RightSet::only(Right::Read).is_subset_of(handoff));
        assert!(RightSet::NONE.is_subset_of(write));
        assert!(!handoff.is_subset_of(write));
        assert!(!write.is_subset_of(handoff));
        assert_eq!(RightSet::from_bits(write.bits()), Some(write));
        assert_eq!(RightSet::from_bits(0x17f), Some(RightSet::ALL));
        let wire = serde_json::to_string(&handoff).unwrap();
        assert_eq!(serde_json::from_str::<RightSet>(&wire).unwrap(), handoff);
        assert!(serde_json::from_str::<RightSet>(r#"["read","read"]"#).is_err());
    }

    #[test]
    fn span_uses_bit_five_and_requires_an_explicit_database_grant() {
        let span = RightSet::only(Right::Span);
        assert_eq!(RightSet::from_bits(1 << 5), Some(span));
        assert_eq!(RightSet::ALL.iter().count(), 8);
        assert!(!span.is_subset_of(RightSet::DATABASE_ALL));
        assert_eq!(serde_json::to_string(&span).unwrap(), r#"["span"]"#);
        assert!(serde_json::from_str::<RightSet>(r#"["read-public-roots"]"#).is_err());
    }

    #[test]
    fn escrow_hold_uses_bit_eight_and_retired_bits_are_rejected() {
        let right = Right::EscrowHold;
        let rights = RightSet::only(right);
        assert!(!RightSet::DATABASE_ALL.contains(right));
        assert!(!rights.contains(Right::ReadProtected));
        assert!(!rights.contains(Right::Write));
        assert_eq!(RightSet::from_bits(0x100), Some(rights));
        assert_eq!(RightSet::from_bits(0x080), None);
        assert_eq!(RightSet::from_bits(0x200), None);
        assert_eq!(serde_json::to_string(&rights).unwrap(), r#"["escrow-hold"]"#);
        assert!(serde_json::from_str::<RightSet>(r#"["assert-reader-scope"]"#).is_err());
    }
}
