//! The names an operator gives: cells, pools, domains and root ids, and the zones of a region.
//!
//! Each name is judged on its bytes. `segment`, `root_id` and `zone_id` say which bytes are a name.

#![allow(unexpected_cfgs)]

#[path = "name_validation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod name_validation_step;

use std::{fmt, ops::Deref};

use uuid::Uuid;

use rtdb_value::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

#[path = "names_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod names_step;

/// The database chosen when a native session omits its catalog.
pub const DEFAULT_DATABASE: &str = "rtdb";

/// A regional AWS Availability Zone ID, such as `euw1-az1`.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AvailabilityZoneId(String);

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod syntax;

use syntax::{is_zone_id, valid_data_pool, valid_root_id, valid_segment};
#[cfg(verus_keep_ghost)]
use syntax::{reserved_pool, root_id, segment, zone_id};

#[cfg(verus_keep_ghost)]
verus! {
impl AvailabilityZoneId {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

impl CellName {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

impl PoolName {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

impl DomainName {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

impl RootId {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AvailabilityZoneId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> zone_id(encode_utf8(value@)),
        out matches Some(zone) ==> zone.text() == value@,
    ))]
    pub fn parse(value: &str) -> Option<Self> {
        if is_zone_id(value.as_bytes()) { Some(Self(value.to_owned())) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct CellName(String);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> segment(encode_utf8(name@)),
        out matches Ok(named) ==> named.text() == name@,
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::INVALID_CELL_NAME),
    ))]
    fn admitted(name: String) -> Result<Self> {
        if !valid_segment(name.as_str()) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_CELL_NAME, "A cell name requires 1 to 63 bytes of [a-z0-9-]"));
        }
        Ok(Self(name))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }
}

impl TryFrom<String> for CellName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> { Self::admitted(name) }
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct PoolName(String);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PoolName {
    /// Borrowed admission for a data pool, excluding the reserved service names.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (segment(encode_utf8(name@)) && !reserved_pool(name@)),
    ))]
    pub fn accepts(name: &str) -> bool { valid_data_pool(name) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (segment(encode_utf8(name@)) && !reserved_pool(name@)),
        out matches Ok(named) ==> named.text() == name@,
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::INVALID_POOL_NAME),
    ))]
    fn admitted(name: String) -> Result<Self> {
        if !valid_data_pool(name.as_str()) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_POOL_NAME, "A data pool requires 1 to 63 bytes of [a-z0-9-] and a non-reserved name"));
        }
        Ok(Self(name))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }
}

impl TryFrom<String> for PoolName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> { Self::admitted(name) }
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct DomainName(String);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DomainName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> segment(encode_utf8(name@)),
        out matches Ok(named) ==> named.text() == name@,
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::INVALID_DOMAIN_NAME),
    ))]
    fn admitted(name: String) -> Result<Self> {
        if !valid_segment(name.as_str()) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_DOMAIN_NAME, "A domain name requires 1 to 63 bytes of [a-z0-9-]"));
        }
        Ok(Self(name))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }
}

impl TryFrom<String> for DomainName {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> { Self::admitted(name) }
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct RootId(String);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> root_id(encode_utf8(name@)),
        out matches Ok(named) ==> named.text() == name@,
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::INVALID_ROOT_ID),
    ))]
    fn admitted(name: String) -> Result<Self> {
        if !valid_root_id(name.as_str()) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_ROOT_ID, "A root id requires 1 to 128 ASCII letters, digits, '-', '_' or '.'"));
        }
        Ok(Self(name))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }
}

impl TryFrom<String> for RootId {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> { Self::admitted(name) }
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
        if !names_step::names_node(id.as_u128()) {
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
        for label in ["", "eu-west-1a", "Euw1-az1", "euw1-az0", "euw1-az01", "euw1-az1/a", "euw1-az1-az2", "euw01-az1", "euw-az1", "1-az1",
            "euw1-az", "euw1x-az1", "\u{e9}uw1-az1", &format!("euw1-az{}", "1".repeat(57))] {
            assert_eq!(AvailabilityZoneId::parse(label), None, "{label}");
        }
        assert!(AvailabilityZoneId::parse(&format!("euw1-az{}", "1".repeat(56))).is_some(), "63 bytes");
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
        assert!(serde_json::from_str::<PoolName>(r#""ingress""#).is_err());
        assert!(serde_json::from_str::<PoolName>(r#""keepers""#).is_err());
        assert!(PoolName::try_from("keepers-1".to_owned()).is_ok());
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
