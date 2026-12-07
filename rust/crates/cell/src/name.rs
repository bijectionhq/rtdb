use std::fmt;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// Maximum number of byte ranges admitted in a filtered fork selection (Pass C / Amendment 6).
///
/// Ranges are sorted, non-overlapping and non-adjacent; `rtdb_value::lineage::ForkFilter` enforces
/// the same structural bound.
pub const MAX_FORK_FILTER_RANGES: usize = rtdb_value::lineage::MAX_FORK_FILTER_RANGES;

/// One validated database name, parsed once at admission.
///
/// Non-empty, at most 255 bytes, no control characters, and no `#` or `/`, which register keys
/// use as separators.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DatabaseName(String);

impl DatabaseName {
    pub fn parse(name: &str) -> Result<Self> {
        if name.is_empty()
            || name.len() > 255
            || name.chars().any(char::is_control)
            || name.contains('#')
            || name.contains('/')
        {
            return Err(Anomaly::incorrect("rtdb.multi/configuration", "Invalid database name"));
        }
        Ok(Self(name.to_owned()))
    }

    pub fn as_str(&self) -> &str { &self.0 }

    pub fn into_string(self) -> String { self.0 }
}

impl TryFrom<String> for DatabaseName {
    type Error = Anomaly;

    fn try_from(value: String) -> Result<Self> { Self::parse(&value) }
}

impl From<DatabaseName> for String {
    fn from(name: DatabaseName) -> Self { name.0 }
}

impl AsRef<str> for DatabaseName {
    fn as_ref(&self) -> &str { self.as_str() }
}

impl fmt::Display for DatabaseName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn database_name_parses_valid_and_refuses_register_separators() {
        let name = DatabaseName::parse("orders").unwrap();
        assert_eq!(name.as_str(), "orders");
        assert_eq!(name.to_string(), "orders");
        for bad in ["", "a/b", "a#b", "a\nb"] {
            assert!(DatabaseName::parse(bad).is_err(), "{bad:?}");
        }
        let max_len = "a".repeat(255);
        assert!(DatabaseName::parse(&max_len).is_ok());
        assert!(DatabaseName::parse(&"a".repeat(256)).is_err());
    }

    #[test]
    fn fork_filter_range_cap_is_sixty_four() {
        assert_eq!(MAX_FORK_FILTER_RANGES, 64);
    }
}
