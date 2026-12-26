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

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn lower(byte: u8) -> bool { 97 <= byte && byte <= 122 }

pub open spec fn digit(byte: u8) -> bool { 48 <= byte && byte <= 57 }

pub open spec fn segment_byte(byte: u8) -> bool { lower(byte) || digit(byte) || byte == 45 }

pub open spec fn root_byte(byte: u8) -> bool {
    lower(byte) || digit(byte) || (65 <= byte && byte <= 90) || byte == 45 || byte == 95 || byte == 46
}

pub open spec fn hex(byte: u8) -> bool { digit(byte) || (97 <= byte && byte <= 102) }

/// The name of a cell, a pool or a domain: 1 to 63 bytes of `[a-z0-9-]`.
pub open spec fn segment(name: Seq<u8>) -> bool {
    &&& 1 <= name.len() && name.len() <= 63
    &&& forall|i: int| 0 <= i < name.len() ==> segment_byte(#[trigger] name[i])
}

/// A root id: 1 to 128 ASCII letters, digits, `-`, `_` or `.`.
pub open spec fn root_id(name: Seq<u8>) -> bool {
    &&& 1 <= name.len() && name.len() <= 128
    &&& forall|i: int| 0 <= i < name.len() ==> root_byte(#[trigger] name[i])
}

/// The names of the pools that hold no data.
pub open spec fn reserved_pool(name: Seq<char>) -> bool { name == "control"@ || name == "ingress"@ || name == "keepers"@ }

/// `id` is lowercase letters up to `number`, a number without a leading zero up to `dash`, `-az`, and another such number.
pub open spec fn zone_parts(id: Seq<u8>, number: int, dash: int) -> bool {
    &&& 0 < number < dash && dash + 3 < id.len() && id.len() <= 63
    &&& forall|i: int| 0 <= i < number ==> lower(#[trigger] id[i])
    &&& forall|i: int| number <= i < dash ==> digit(#[trigger] id[i])
    &&& id[number] != 48
    &&& id[dash] == 45 && id[dash + 1] == 97 && id[dash + 2] == 122
    &&& forall|i: int| dash + 3 <= i < id.len() ==> digit(#[trigger] id[i])
    &&& id[dash + 3] != 48
}

/// The id of a zone, such as `euw1-az1`.
pub open spec fn zone_id(id: Seq<u8>) -> bool { exists|number: int, dash: int| #[trigger] zone_parts(id, number, dash) }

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

impl Alphabet {
    spec fn has(self, byte: u8) -> bool {
        match self {
            Alphabet::Lower => lower(byte),
            Alphabet::Digits => digit(byte),
            Alphabet::Hex => hex(byte),
            Alphabet::Segment => segment_byte(byte),
            Alphabet::RootId => root_byte(byte),
        }
    }
}

/// Two runs of an alphabet from one place, each ended by a foreign byte or by the end, end together.
proof fn one_run(alphabet: Alphabet, bytes: Seq<u8>, from: int, end: int, stop: int)
    requires
        0 <= from <= end <= bytes.len(), from <= stop < bytes.len(),
        forall|i: int| from <= i < end ==> alphabet.has(#[trigger] bytes[i]),
        end < bytes.len() ==> !alphabet.has(bytes[end]),
        forall|i: int| from <= i < stop ==> alphabet.has(#[trigger] bytes[i]),
        !alphabet.has(bytes[stop]),
    ensures end == stop,
{
    if stop < end { assert(alphabet.has(bytes[stop])); }
    if end < stop { assert(alphabet.has(bytes[end])); }
}

} // verus!

/// The bytes that a part of a name may hold.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum Alphabet {
    Lower,
    Digits,
    Hex,
    Segment,
    RootId,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Alphabet {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(byte)))]
    fn holds(self, byte: u8) -> bool {
        match self {
            Self::Lower => names_step::is_lower(byte),
            Self::Digits => names_step::is_digit(byte),
            Self::Hex => names_step::is_hex(byte),
            Self::Segment => matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-'),
            Self::RootId => names_step::is_root_byte(byte),
        }
    }
}

/// Where the bytes of `alphabet` that start at `from` end.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        from <= out, out <= bytes@.len(),
        forall|i: int| from <= i < out ==> alphabet.has(#[trigger] bytes@[i]),
        out < bytes@.len() ==> !alphabet.has(bytes@[out as int]),
))]
fn run(alphabet: Alphabet, bytes: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at, at <= bytes@.len(),
            forall|i: int| from <= i < at ==> alphabet.has(#[trigger] bytes@[i]),
        decreases bytes@.len() - at,
    ))]
    while name_validation_step::has_byte(at, bytes.len()) {
        if !alphabet.holds(name_validation_step::byte_at(bytes, at)) { return at; }
        at = name_validation_step::advance(at);
    }
    at
}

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

#[allow(clippy::indexing_slicing, reason = "Each index is compared with the length before it is read.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == zone_id(id@)))]
fn is_zone_id(id: &[u8]) -> bool {
    if !name_validation_step::zone_size(id.len()) {
        #[cfg(verus_keep_ghost)]
        proof! {
            if zone_id(id@) {
                let (n, d) = choose|n: int, d: int| #[trigger] zone_parts(id@, n, d);
                assert(0 < n < d && d + 3 < id@.len() && id@.len() <= 63);
            }
        }
        return false;
    }
    let number = run(Alphabet::Lower, id, 0);
    let dash = run(Alphabet::Digits, id, number);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(zone_parts(id@, number as int, dash as int) ==> zone_id(id@));
        if zone_id(id@) {
            let (n, d) = choose|n: int, d: int| #[trigger] zone_parts(id@, n, d);
            assert(digit(id@[n]));
            one_run(Alphabet::Lower, id@, 0, number as int, n);
            one_run(Alphabet::Digits, id@, n, dash as int, d);
        }
    }
    names_step::zone_spans(id.len(), number, dash)
        && id[number] != b'0'
        && names_step::zone_mark(id, dash)
        && id[dash + 3] != b'0'
        && run(Alphabet::Digits, id, dash + 3) == id.len()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|i: int| 0 <= i < bytes@.len() ==> digit(#[trigger] bytes@[i])),
))]
pub(crate) fn all_digits(bytes: &[u8]) -> bool { run(Alphabet::Digits, bytes, 0) == bytes.len() }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|i: int| 0 <= i < bytes@.len() ==> hex(#[trigger] bytes@[i])),
))]
pub(crate) fn all_hex(bytes: &[u8]) -> bool { run(Alphabet::Hex, bytes, 0) == bytes.len() }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == segment(encode_utf8(name@))))]
fn valid_segment(name: &str) -> bool {
    let bytes = name.as_bytes();
    name_validation_step::nonempty(bytes.len()) && bytes.len() <= 63 && run(Alphabet::Segment, bytes, 0) == bytes.len()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == root_id(encode_utf8(value@))))]
fn valid_root_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty() && bytes.len() <= 128 && name_validation_step::complete(run(Alphabet::RootId, bytes, 0), bytes.len())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reserved_pool(name@)))]
fn is_reserved_pool(name: &str) -> bool { name_validation_step::service_pool(name) || name == "keepers" }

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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (segment(encode_utf8(name@)) && !reserved_pool(name@)),
        out matches Ok(named) ==> named.text() == name@,
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::INVALID_POOL_NAME),
    ))]
    fn admitted(name: String) -> Result<Self> {
        if !valid_segment(name.as_str()) || is_reserved_pool(name.as_str()) {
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
