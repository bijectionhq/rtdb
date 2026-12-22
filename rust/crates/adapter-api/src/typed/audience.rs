//! A database's audience on the wire: the identities it admits and their explicit ceilings.

use rtdb_domain::{
    names::CellName,
    tenant::{AccountIncarnation, ExplicitCeiling, ExplicitCeilings, ExtendedRights, INVALID_TENANT_SELECTOR, TenantSelector, TenantSelectors},
};
use rtdb_history::lineage::Audience;
use rtdb_value::error::{Anomaly, Result};

use crate::cell::v1::{self as proto, identity_selector::{self as wire, Identity}, tenant_disposition::Disposition};

/// Whom an opened database admits.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DatabaseAudience {
    /// No tenant is admitted.
    Closed,
    /// Every tenant is admitted.
    Open,
    Restricted { identities: TenantSelectors, ceilings: ExplicitCeilings },
}

impl DatabaseAudience {
    /// An absent disposition is a database that admits no tenant.
    pub fn decode(stated: Option<&proto::TenantDisposition>) -> Result<Self> {
        let Some(stated) = stated else { return Ok(Self::Closed) };
        match stated.disposition.as_ref().ok_or_else(invalid)? {
            Disposition::Open(_) => Ok(Self::Open),
            Disposition::Restricted(restricted) => Ok(Self::Restricted {
                identities: identities(restricted.identities.clone())?,
                ceilings: ceilings(&restricted.explicit_ceilings)?,
            }),
        }
    }

    pub fn audience(&self) -> Audience<'_> {
        match self {
            Self::Closed => Audience::Closed,
            Self::Open => Audience::Open,
            Self::Restricted { identities, ceilings } => Audience::Restricted { identities, ceilings },
        }
    }
}

/// The disposition [`DatabaseAudience::decode`] reads back as `audience`.
pub fn disposition(audience: Audience<'_>) -> Option<proto::TenantDisposition> {
    let disposition = match audience {
        Audience::Closed => return None,
        Audience::Open => Disposition::Open(proto::tenant_disposition::Open {}),
        Audience::Restricted { identities, ceilings } => Disposition::Restricted(proto::RestrictedTenant {
            identities: identities.selectors().map(selector_wire).collect(),
            explicit_ceilings: ceilings.entries().iter().map(|ceiling| proto::ExplicitCeiling {
                identity: Some(selector_wire(&ceiling.identity)), erase: ceiling.rights.erase, export: ceiling.rights.export,
            }).collect(),
        }),
    };
    Some(proto::TenantDisposition { disposition: Some(disposition) })
}

/// A nonempty set of valid identities.
pub fn identities(selectors: Vec<proto::IdentitySelector>) -> Result<TenantSelectors> {
    let identities = selectors.into_iter().map(identity_selector).collect::<Result<std::collections::BTreeSet<_>>>()?;
    TenantSelectors::try_from(identities)
}

/// Explicit ceilings, each naming a distinct capability key with at least one right.
pub fn ceilings(ceilings: &[proto::ExplicitCeiling]) -> Result<ExplicitCeilings> {
    let entries = ceilings.iter().map(|ceiling| Ok(ExplicitCeiling {
        identity: identity_selector(ceiling.identity.clone().unwrap_or_default())?,
        rights: ExtendedRights { erase: ceiling.erase, export: ceiling.export },
    })).collect::<Result<Vec<_>>>()?;
    ExplicitCeilings::try_from(entries)
}

/// One exact identity selector, decoded as written. Whether it is a valid member of a realm is the caller's judgment.
pub fn identity_selector(selector: proto::IdentitySelector) -> Result<TenantSelector> {
    Ok(match selector.identity.ok_or_else(invalid)? {
        Identity::Local(local) => TenantSelector::Local {
            realm: CellName::try_from(local.realm)?,
            subject: local.subject,
            incarnation: AccountIncarnation::from_bytes(local.incarnation[..].try_into().map_err(|_| invalid())?),
        },
        Identity::Oidc(oidc) => TenantSelector::Oidc { issuer: oidc.issuer, subject: oidc.subject },
        Identity::CapabilityKey(key) => TenantSelector::CapabilityKey {
            cell: CellName::try_from(key.cell)?,
            key_digest: key.key_digest[..].try_into().map_err(|_| invalid())?,
        },
    })
}

fn selector_wire(selector: &TenantSelector) -> proto::IdentitySelector {
    let identity = match selector {
        TenantSelector::Local { realm, subject, incarnation } => Identity::Local(wire::Local {
            realm: realm.as_str().to_owned(), subject: subject.clone(), incarnation: incarnation.as_bytes().to_vec().into(),
        }),
        TenantSelector::Oidc { issuer, subject } => Identity::Oidc(wire::Oidc { issuer: issuer.clone(), subject: subject.clone() }),
        TenantSelector::CapabilityKey { cell, key_digest } => Identity::CapabilityKey(wire::CapabilityKey {
            cell: cell.as_str().to_owned(), key_digest: key_digest.to_vec().into(),
        }),
    };
    proto::IdentitySelector { identity: Some(identity) }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(INVALID_TENANT_SELECTOR, "A tenant grant requires an exact identity selector")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_audience_reads_back_as_it_was_written() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let key = TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [3; 32] };
        let restricted = DatabaseAudience::Restricted {
            identities: TenantSelectors::try_from(std::collections::BTreeSet::from([
                key.clone(),
                TenantSelector::Oidc { issuer: "https://i.example".into(), subject: "bob".into() },
                TenantSelector::Local { realm: cell, subject: "ann".into(), incarnation: AccountIncarnation::from_bytes([7; 16]) },
            ])).unwrap(),
            ceilings: ExplicitCeilings::try_from(vec![
                ExplicitCeiling { identity: key, rights: ExtendedRights { erase: true, export: false } },
            ]).unwrap(),
        };
        for audience in [DatabaseAudience::Closed, DatabaseAudience::Open, restricted] {
            let wire = disposition(audience.audience());
            assert_eq!(DatabaseAudience::decode(wire.as_ref()).unwrap(), audience);
        }
        assert!(DatabaseAudience::decode(Some(&proto::TenantDisposition::default())).is_err());
    }
}
