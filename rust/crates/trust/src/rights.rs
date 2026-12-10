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
    RetirePool = 6,
    AssertReaderScope = 7,
}

impl Right {
    pub const ALL: [Self; 7] = [
        Self::Read,
        Self::Write,
        Self::HandoffWriter,
        Self::ReadFootprint,
        Self::ReadProtected,
        Self::RetirePool,
        Self::AssertReaderScope,
    ];
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RightSet(u8);

impl RightSet {
    pub const NONE: Self = Self(0);
    pub const ALL: Self = Self(((1 << 5) - 1) | (1 << Right::RetirePool as u8) | (1 << Right::AssertReaderScope as u8));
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

    pub const fn bits(self) -> u8 {
        self.0
    }

    pub const fn from_bits(bits: u8) -> Option<Self> {
        if bits & !Self::ALL.0 == 0 {
            Some(Self(bits))
        } else {
            None
        }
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
        assert_eq!(RightSet::from_bits(0xff), None);
        let wire = serde_json::to_string(&handoff).unwrap();
        assert_eq!(serde_json::from_str::<RightSet>(&wire).unwrap(), handoff);
        assert!(serde_json::from_str::<RightSet>(r#"["read","read"]"#).is_err());
    }

    #[test]
    fn reading_the_public_root_set_is_no_right() {
        assert_eq!(RightSet::ALL.iter().count(), 7);
        assert_eq!(RightSet::from_bits(1 << 5), None, "the bit the public-root read right held decodes as no right set");
        assert!(serde_json::from_str::<RightSet>(r#"["read-public-roots"]"#).is_err());
    }

    #[test]
    fn reader_scope_assertion_requires_an_explicit_right() {
        let right = Right::AssertReaderScope;
        let rights = RightSet::only(right);
        assert!(!RightSet::DATABASE_ALL.contains(right));
        assert!(!rights.contains(Right::ReadProtected));
        assert!(!rights.contains(Right::Write));
        assert_eq!(RightSet::from_bits(0x80), Some(rights));
        assert_eq!(serde_json::to_string(&rights).unwrap(), r#"["assert-reader-scope"]"#);
    }
}
