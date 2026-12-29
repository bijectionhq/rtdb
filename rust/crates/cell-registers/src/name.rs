use std::fmt;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod bounds_step;
use bounds_step::{database_letter, database_name_fits};

/// One validated database name, parsed once at admission.
///
/// Non-empty, at most 255 bytes, no control characters, and no `#` or `/`, which register keys
/// use as separators.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DatabaseName(String);

impl DatabaseName {
    pub fn parse(name: &str) -> Result<Self> {
        if !database_name_fits(name.len())
            || !name.chars().all(|letter| database_letter(letter, letter.is_control()))
        {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "Invalid database name"));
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
        for bad in ["", "a/b", "a#b", "a\nb", "a\u{85}b"] {
            assert!(DatabaseName::parse(bad).is_err(), "{bad:?}");
        }
        let max_len = "a".repeat(255);
        assert!(DatabaseName::parse(&max_len).is_ok());
        assert!(DatabaseName::parse(&"a".repeat(256)).is_err());
        assert!(DatabaseName::parse(&"é".repeat(128)).is_err());
        assert!(DatabaseName::parse(&"é".repeat(127)).is_ok());
    }

}
