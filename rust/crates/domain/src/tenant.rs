//! Tenant selectors carried in a database birth or first publication.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::names::CellName;

use rtdb_value::{
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    ordered_hex::hex_bytes,
    uri::UriParts,
};

pub const INVALID_TENANT_SELECTOR: Code = Code::new(
    "rtdb.value/tenant-selector", Kind::Incorrect(IncorrectKind::Invalid),
);

/// Durable identity selectors. The database's deployment cell is its local authentication realm.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TenantSelector {
    Local { realm: CellName, subject: String },
    Oidc { issuer: String, subject: String },
    CapabilityKey { cell: CellName, #[serde(with = "key_hex")] key_digest: [u8; 32] },
}

/// A member asserted by a credential verifier or by an authenticated relay.
#[derive(Clone, Copy, Debug)]
pub enum TenantMember<'a> {
    Local(&'a str),
    Oidc { issuer: &'a str, subject: &'a str },
    CapabilityKey { cell: &'a CellName, key_digest: [u8; 32] },
}

impl TenantSelector {
    pub fn from_member(realm: &CellName, member: TenantMember<'_>) -> Option<Self> {
        match member {
            TenantMember::Local(subject) => Some(Self::Local { realm: realm.clone(), subject: subject.to_owned() }),
            TenantMember::Oidc { issuer, subject } => Some(Self::Oidc { issuer: issuer.to_owned(), subject: subject.to_owned() }),
            TenantMember::CapabilityKey { cell, key_digest } if cell == realm =>
                Some(Self::CapabilityKey { cell: cell.clone(), key_digest }),
            TenantMember::CapabilityKey { .. } => None,
        }
    }

    /// Validates a selector received over a trusted internal identity port for this realm.
    pub fn member_in(&self, realm: &CellName) -> Option<TenantMember<'_>> {
        if !self.valid() {
            return None;
        }
        match self {
            Self::Local { realm: local, subject } if local == realm => Some(TenantMember::Local(subject)),
            Self::Oidc { issuer, subject } => Some(TenantMember::Oidc { issuer, subject }),
            Self::CapabilityKey { cell, key_digest } if cell == realm =>
                Some(TenantMember::CapabilityKey { cell, key_digest: *key_digest }),
            Self::Local { .. } | Self::CapabilityKey { .. } => None,
        }
    }

    pub(crate) fn valid(&self) -> bool {
        let subject = match self {
            Self::Local { subject, .. } => subject,
            Self::Oidc { issuer, subject } => {
                let Ok(uri) = UriParts::parse(issuer) else { return false };
                if !matches!(uri.scheme(), Some("https" | "http")) || uri.host().is_none()
                    || uri.user_info().is_some() || uri.query().is_some() || uri.fragment().is_some()
                {
                    return false;
                }
                subject
            }
            Self::CapabilityKey { .. } => return true,
        };
        !subject.trim().is_empty() && !subject.contains('\0')
    }
}

/// A nonempty, validated, canonical restricted audience.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeSet<TenantSelector>", into = "BTreeSet<TenantSelector>")]
pub struct TenantSelectors(BTreeSet<TenantSelector>);

impl TryFrom<BTreeSet<TenantSelector>> for TenantSelectors {
    type Error = Anomaly;

    fn try_from(selectors: BTreeSet<TenantSelector>) -> Result<Self> {
        if selectors.is_empty() || selectors.iter().any(|selector| !selector.valid()) {
            return Err(Anomaly::from_code(INVALID_TENANT_SELECTOR, "A restricted tenant audience requires valid identity selectors"));
        }
        Ok(Self(selectors))
    }
}

impl From<TenantSelectors> for BTreeSet<TenantSelector> {
    fn from(selectors: TenantSelectors) -> Self {
        selectors.0
    }
}

impl TenantSelectors {
    pub fn provision(creator: TenantSelector, additional: Option<Self>) -> Result<Self> {
        let mut selectors = additional.map_or_else(BTreeSet::new, |audience| audience.0);
        selectors.insert(creator);
        Self::try_from(selectors)
    }

    pub fn for_local(realm: CellName, subject: &str, additional: Option<Self>) -> Result<Self> {
        Self::provision(TenantSelector::Local { realm, subject: subject.to_owned() }, additional)
    }

    /// Decode an optional field whose omission is meaningful and whose present value must be an audience.
    pub fn deserialize_present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Option<Self>, D::Error> {
        Self::deserialize(deserializer).map(Some)
    }

    pub fn admits(&self, realm: &CellName, member: TenantMember<'_>) -> bool {
        TenantSelector::from_member(realm, member).is_some_and(|selector| self.0.contains(&selector))
    }

    pub fn contains_audience(&self, audience: &Self) -> bool {
        audience.0.is_subset(&self.0)
    }
}

mod key_hex {
    use serde::{Deserialize, Deserializer, Serializer};

    use super::hex_bytes;

    pub fn serialize<S: Serializer>(key: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex_bytes(key))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 32], D::Error> {
        let encoded = String::deserialize(deserializer)?;
        let invalid = || serde::de::Error::custom("A capability tenant key requires 64 lowercase hexadecimal characters");
        if encoded.len() != 64 || !encoded.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
            return Err(invalid());
        }
        let mut key = [0; 32];
        for (index, byte) in key.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&encoded[index * 2..index * 2 + 2], 16).map_err(|_| invalid())?;
        }
        Ok(key)
    }
}
