use std::{fmt, ops::Deref};

use uuid::Uuid;

use rtdb_value::error::{Anomaly, Result};

/// The database chosen when a native session omits its catalog.
pub const DEFAULT_DATABASE: &str = "rtdb";

/// A regional AWS Availability Zone ID, such as `euw1-az1`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AvailabilityZoneId(String);

impl AvailabilityZoneId {
    pub fn parse(value: &str) -> Option<Self> {
        let (region, ordinal) = value.split_once("-az")?;
        let (prefix, number) = region.split_at(region.find(|c: char| c.is_ascii_digit())?);
        if value.len() > 63
            || prefix.is_empty()
            || !prefix.bytes().all(|byte| byte.is_ascii_lowercase())
            || !positive_digits(number)
            || !positive_digits(ordinal)
        {
            return None;
        }
        Some(Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

fn positive_digits(value: &str) -> bool {
    matches!(value.as_bytes().first(), Some(b'1'..=b'9')) && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn valid_segment(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn valid_root_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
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
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_CELL_NAME, "A cell name requires 1 to 63 bytes of [a-z0-9-]"));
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
        if !valid_segment(&name) || matches!(name.as_str(), "control" | "ingress" | "keepers") {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_POOL_NAME, "A data pool requires 1 to 63 bytes of [a-z0-9-] and a non-reserved name"));
        }
        Ok(Self(name))
    }
}

impl From<PoolName> for String {
    fn from(name: PoolName) -> Self { name.0 }
}

impl fmt::Display for PoolName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(formatter) }
}

impl Deref for PoolName {
    type Target = str;

    fn deref(&self) -> &str { self.as_str() }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DomainName(String);

impl DomainName {
    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for DomainName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> {
        if !valid_segment(&name) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_DOMAIN_NAME, "A domain name requires 1 to 63 bytes of [a-z0-9-]"));
        }
        Ok(Self(name))
    }
}

impl From<DomainName> for String {
    fn from(name: DomainName) -> Self { name.0 }
}

impl fmt::Display for DomainName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(formatter) }
}

impl Deref for DomainName {
    type Target = str;

    fn deref(&self) -> &str { self.as_str() }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RootId(String);

impl RootId {
    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for RootId {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> {
        if !valid_root_id(&name) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_ROOT_ID, "A root id requires 1 to 128 ASCII letters, digits, '-', '_' or '.'"));
        }
        Ok(Self(name))
    }
}

impl From<RootId> for String {
    fn from(name: RootId) -> Self { name.0 }
}

impl fmt::Display for RootId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(formatter) }
}

impl Deref for RootId {
    type Target = str;

    fn deref(&self) -> &str { self.as_str() }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "Uuid", into = "Uuid")]
pub struct NodeId(Uuid);

impl NodeId {
    pub fn new(id: Uuid) -> Result<Self> {
        if id.is_nil() {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_NODE_ID, "A node id must be a nonzero UUID"));
        }
        Ok(Self(id))
    }

    pub fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl TryFrom<Uuid> for NodeId {
    type Error = Anomaly;

    fn try_from(id: Uuid) -> Result<Self> {
        Self::new(id)
    }
}

impl From<NodeId> for Uuid {
    fn from(id: NodeId) -> Self {
        id.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn availability_zone_ids_are_canonical_regional_ids() {
        for id in ["euw1-az1", "apne1-az4", "usgw1-az10"] {
            assert_eq!(AvailabilityZoneId::parse(id).unwrap().as_str(), id);
        }
        for label in ["", "eu-west-1a", "Euw1-az1", "euw1-az0", "euw1-az01", "euw1-az1/a", "euw1-az1-az2"] {
            assert_eq!(AvailabilityZoneId::parse(label), None, "{label}");
        }
    }

    #[test]
    fn cell_pool_domain_root_and_node_names_validate_at_parse_and_deserialization() {
        for name in ["", "Pool", "two.pools", "cell/a"] {
            assert!(CellName::try_from(name.to_owned()).is_err());
            assert!(PoolName::try_from(name.to_owned()).is_err());
            assert!(DomainName::try_from(name.to_owned()).is_err());
        }
        assert!(CellName::try_from("x".repeat(63)).is_ok());
        assert!(DomainName::try_from("x".repeat(63)).is_ok());
        assert!(PoolName::try_from("x".repeat(64)).is_err());
        assert!(DomainName::try_from("x".repeat(64)).is_err());
        assert!(serde_json::from_str::<PoolName>(r#""control""#).is_err());
        assert!(serde_json::from_str::<PoolName>(r#""keepers""#).is_err());
        assert_eq!(serde_json::from_str::<PoolName>(r#""warehouse-1""#).unwrap().as_str(), "warehouse-1");
        assert_eq!(serde_json::from_str::<DomainName>(r#""domain-1""#).unwrap().as_str(), "domain-1");

        assert!(RootId::try_from(String::new()).is_err());
        assert!(RootId::try_from("a/b".to_owned()).is_err());
        assert!(RootId::try_from("r".repeat(129)).is_err());
        assert_eq!(serde_json::from_str::<RootId>(r#""issuer.root_1-a""#).unwrap().as_str(), "issuer.root_1-a");

        assert!(NodeId::new(Uuid::nil()).is_err());
        assert!(serde_json::from_str::<NodeId>(&serde_json::to_string(&Uuid::nil()).unwrap()).is_err());
        let id = Uuid::from_u128(7);
        assert_eq!(serde_json::from_str::<NodeId>(&serde_json::to_string(&id).unwrap()).unwrap().as_uuid(), id);
    }
}
