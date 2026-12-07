use std::{fmt, ops::Deref};

use crate::error::{Anomaly, Result};

fn valid_segment(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CellName(String);

impl CellName {
    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for CellName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> {
        if !valid_segment(&name) {
            return Err(Anomaly::incorrect("rtdb/invalid-cell-name", "A cell name requires 1 to 63 bytes of [a-z0-9-]"));
        }
        Ok(Self(name))
    }
}

impl From<CellName> for String {
    fn from(name: CellName) -> Self { name.0 }
}

impl fmt::Display for CellName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(formatter) }
}

impl Deref for CellName {
    type Target = str;

    fn deref(&self) -> &str { self.as_str() }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PoolName(String);

impl PoolName {
    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for PoolName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> {
        if !valid_segment(&name) || name == "control" {
            return Err(Anomaly::incorrect("rtdb/invalid-pool-name", "A data pool requires 1 to 63 bytes of [a-z0-9-] and a non-reserved name"));
        }
        Ok(Self(name))
    }
}

impl From<PoolName> for String {
    fn from(name: PoolName) -> Self { name.0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cell_and_data_pool_names_validate_at_parse_and_deserialization() {
        for name in ["", "Pool", "two.pools", "cell/a"] {
            assert!(CellName::try_from(name.to_owned()).is_err());
            assert!(PoolName::try_from(name.to_owned()).is_err());
        }
        assert!(CellName::try_from("x".repeat(63)).is_ok());
        assert!(PoolName::try_from("x".repeat(64)).is_err());
        assert!(serde_json::from_str::<PoolName>(r#""control""#).is_err());
        assert_eq!(serde_json::from_str::<PoolName>(r#""warehouse-1""#).unwrap().as_str(), "warehouse-1");
    }
}
