use std::{borrow::Cow, fmt, num::NonZeroU32, str::FromStr};

/// A kind's stable identity, which can occupy one component of an object key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KindId(Cow<'static, str>);

impl KindId {
    pub const fn literal(name: &'static str) -> Self {
        assert!(valid_kind(name), "Expected a canonical derived kind name");
        Self(Cow::Borrowed(name))
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

const fn valid_kind(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_lowercase() {
        return false;
    }
    let mut index = 1;
    while index < bytes.len() {
        let byte = bytes[index];
        if !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')) {
            return false;
        }
        index += 1;
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidKindId;

impl fmt::Display for InvalidKindId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("Expected a canonical derived kind name")
    }
}

impl std::error::Error for InvalidKindId {}

impl FromStr for KindId {
    type Err = InvalidKindId;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        if valid_kind(name) { Ok(Self(Cow::Owned(name.to_owned()))) } else { Err(InvalidKindId) }
    }
}

impl fmt::Display for KindId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { out.write_str(self.as_str()) }
}

/// The physical format of a derived object within its kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FormatGeneration(NonZeroU32);

impl FormatGeneration {
    pub const fn new(generation: u32) -> Option<Self> {
        match NonZeroU32::new(generation) {
            Some(generation) => Some(Self(generation)),
            None => None,
        }
    }

    pub const fn get(self) -> u32 { self.0.get() }
}

impl fmt::Display for FormatGeneration {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(&self.0, out) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_identity_has_one_storage_component() {
        const ENTITY_HISTORY: KindId = KindId::literal("entity-history");
        assert_eq!("entity-history".parse::<KindId>().unwrap(), ENTITY_HISTORY);
        assert_eq!(ENTITY_HISTORY.to_string(), "entity-history");
        for name in ["", ".", "..", "search/vector", "search\\vector", "Search", "0search", "search\0", "récherche"] {
            assert_eq!(name.parse::<KindId>(), Err(InvalidKindId));
        }
    }

    #[test]
    fn zero_is_not_a_physical_format_generation() {
        assert_eq!(FormatGeneration::new(0), None);
        assert_eq!(FormatGeneration::new(2).unwrap().to_string(), "2");
    }
}
