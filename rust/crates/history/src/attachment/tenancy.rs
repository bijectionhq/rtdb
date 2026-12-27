//! What an attachment takes from the tenants of its cell.

use rtdb_domain::{names::CellName, tenant::{AccountIncarnation, ExplicitCeilings, TenantSelectors}};
use rtdb_value::error::Result;

use crate::attachment::{access::AttachmentAccess, tenant_access::TenantAccess};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tenancy_w41_step;

impl TenantAccess {
    pub fn for_local(
        realm: CellName, subject: &str, incarnation: AccountIncarnation,
    ) -> Result<Self> {
        TenantSelectors::for_local(realm, subject, incarnation, None)
            .map(|identities| Self::restricted(identities, ExplicitCeilings::NONE))
    }
}

impl AttachmentAccess {
    /// The birth's explicit Erase and Export extensions, under which a capability is authorized at this attachment.
    pub fn explicit_ceilings(&self) -> &ExplicitCeilings {
        static NONE: ExplicitCeilings = ExplicitCeilings::NONE;
        let stated = match self {
            Self::Restricted { ceilings, .. } => Some(ceilings),
            Self::Open | Self::Closed => None,
        };
        tenancy_w41_step::stated_or_nothing(stated, &NONE)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_domain::{names::CellName, tenant::TenantMember};

    use super::*;

    #[test]
    fn missing_tenant_access_denies_by_default_and_explicit_grants_take_priority() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let other = CellName::try_from("other".to_owned()).unwrap();
        let key = [5; 32];
        let member = Some(TenantMember::CapabilityKey { cell: &realm, key_digest: key });
        let identities = rtdb_domain::tenant::TenantSelectors::try_from([
            rtdb_domain::tenant::TenantSelector::CapabilityKey { cell: realm.clone(), key_digest: key },
        ].into_iter().collect::<BTreeSet<_>>()).unwrap();
        let access = AttachmentAccess::from_birth(realm.clone(), TenantAccess::restricted(identities, Default::default()));
        assert!(access.admits(member));
        assert!(!access.admits(None));
        assert!(!access.admits(Some(TenantMember::Local { subject: "cell", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
        assert!(!access.admits(Some(TenantMember::CapabilityKey { cell: &other, key_digest: key })));
        assert!(!access.admits(Some(TenantMember::CapabilityKey { cell: &realm, key_digest: [6; 32] })));
        assert!(!AttachmentAccess::default().admits(member));
        assert!(!AttachmentAccess::from_birth(realm.clone(), TenantAccess::Hidden).admits(member));
        let identities = rtdb_domain::tenant::TenantSelectors::provision(
            rtdb_domain::tenant::TenantSelector::Local { realm: realm.clone(), subject: "tenant".to_owned(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) },
            None,
        ).unwrap();
        assert!(!AttachmentAccess::from_birth(realm.clone(), TenantAccess::restricted(identities, Default::default())).admits(member));
    }
}
