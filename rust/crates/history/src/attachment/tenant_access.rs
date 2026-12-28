//! Whom a birth lets in, and the audience that it signs. Verus area `attachment_access`.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, attachment_access_model))]
use vstd::prelude::*;

use rtdb_domain::tenant::{KeyGrants, DatabaseAudience};
use crate::lineage::Audience;

#[cfg_attr(not(attachment_access_model), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(not(attachment_access_model), serde(tag = "state", rename_all = "snake_case", deny_unknown_fields))]
pub enum TenantAccess {
    #[cfg_attr(not(attachment_access_model), serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone"))]
    Hidden,
    #[cfg_attr(not(attachment_access_model), serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone"))]
    Open,
    Restricted {
        identities: DatabaseAudience,
        /// The birth's explicit Erase and Export extensions for stable assigned keys of `identities`.
        #[cfg_attr(not(attachment_access_model), serde(default, skip_serializing_if = "rtdb_domain::tenant::KeyGrants::is_empty"))]
        ceilings: KeyGrants,
    },
}

#[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_verify)]
impl TenantAccess {
    /// The audience a birth with this access signs.
    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures match *self {
        TenantAccess::Hidden => out is Closed,
        TenantAccess::Open => out is Open,
        TenantAccess::Restricted { identities, ceilings } =>
            out == (Audience::Restricted { identities: &identities, ceilings: &ceilings }),
    }))]
    pub fn audience(&self) -> Audience<'_> {
        match self {
            Self::Hidden => Audience::Closed,
            Self::Open => Audience::Open,
            Self::Restricted { identities, ceilings } => Audience::Restricted { identities, ceilings },
        }
    }

    /// The audience of a birth record, which stores no access when no tenant is served.
    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures 
        access is None || (access matches Some(access) && *access is Hidden) ==> out is Closed,
        access matches Some(access) ==> (*access is Open ==> out is Open),
        access matches Some(access) ==> (*access is Restricted ==> out is Restricted),
    ))]
    pub fn stored(access: Option<&Self>) -> Audience<'_> {
        match access {
            Some(access) => access.audience(),
            None => Audience::Closed,
        }
    }

    #[cfg_attr(all(verus_keep_ghost, attachment_access_model), verus_spec(out => ensures out == (TenantAccess::Restricted { identities, ceilings })))]
    pub fn restricted(identities: DatabaseAudience, ceilings: KeyGrants) -> Self {
        Self::Restricted { identities, ceilings }
    }
}
