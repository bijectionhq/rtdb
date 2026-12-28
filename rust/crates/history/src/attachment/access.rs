//! Whom an attachment admits, and the audience that its birth signed. Verus area `attachment_access`.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, attachment_access_model))]
use vstd::prelude::*;

use rtdb_domain::{audience_step::{Admission, admits}, names::CellName, tenant::{KeyGrants, TenantMember, DatabaseAudience}};
use crate::lineage::Audience;

use crate::attachment::tenant_access::TenantAccess;

/// Access to one published attachment.
#[cfg_attr(not(attachment_access_model), derive(Clone, Debug, PartialEq, Eq))]
pub enum AttachmentAccess {
    Open,
    Closed,
    Restricted { realm: CellName, identities: DatabaseAudience, ceilings: KeyGrants },
}

#[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_verify)]
impl AttachmentAccess {
    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures 
        out == match tenant {
            TenantAccess::Hidden => AttachmentAccess::Closed,
            TenantAccess::Open => AttachmentAccess::Open,
            TenantAccess::Restricted { identities, ceilings } => AttachmentAccess::Restricted { realm, identities, ceilings },
        },
    ))]
    pub fn from_birth(realm: CellName, tenant: TenantAccess) -> Self {
        match tenant {
            TenantAccess::Hidden => Self::Closed,
            TenantAccess::Open => Self::Open,
            TenantAccess::Restricted { identities, ceilings } => Self::Restricted { realm, identities, ceilings },
        }
    }

    /// The audience the database's birth signed: the same as [`TenantAccess::audience`] of its birth access.
    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures match *self {
        AttachmentAccess::Closed => out is Closed,
        AttachmentAccess::Open => out is Open,
        AttachmentAccess::Restricted { identities, ceilings, .. } =>
            out == (Audience::Restricted { identities: &identities, ceilings: &ceilings }),
    }))]
    pub fn audience(&self) -> Audience<'_> {
        match self {
            Self::Closed => Audience::Closed,
            Self::Open => Audience::Open,
            Self::Restricted { identities, ceilings, .. } => Audience::Restricted { identities, ceilings },
        }
    }

    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures out == (*self is Closed)))]
    pub fn is_hidden(&self) -> bool {
        matches!(self, Self::Closed)
    }

    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures match *self {
        AttachmentAccess::Open => out,
        AttachmentAccess::Closed => !out,
        AttachmentAccess::Restricted { identities, .. } => out == identities.holds_all(*audience),
    }))]
    pub fn contains_audience(&self, audience: &DatabaseAudience) -> bool {
        match self {
            Self::Open => true,
            Self::Restricted { identities, .. } => identities.contains_audience(audience),
            Self::Closed => false,
        }
    }

    /// A caller that is no tenant of this cell is admitted to an open attachment alone.
    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures match *self {
        AttachmentAccess::Open => out,
        AttachmentAccess::Closed => !out,
        AttachmentAccess::Restricted { realm, identities, .. } =>
            out == (principal matches Some(member) && identities.holds(realm, member)),
    }))]
    #[allow(clippy::manual_map)] // The proof takes no closure.
    pub fn admits(&self, principal: Option<TenantMember<'_>>) -> bool {
        match self {
            Self::Open => admits(Admission::Everyone, None),
            Self::Closed => admits(Admission::NoOne, None),
            Self::Restricted { realm, identities, .. } => admits(Admission::Listed, match principal {
                Some(member) => Some(identities.admits(realm, member)),
                None => None,
            }),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_verify)]
impl Default for AttachmentAccess {
    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures out is Closed))]
    fn default() -> Self {
        Self::Closed
    }
}
