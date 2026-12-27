//! Whom a birth lets in, and the audience that it signs. Verus area `attachment_access`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_domain::tenant::{ExplicitCeilings, TenantSelectors};
use rtdb_history::lineage::Audience;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(tag = "state", rename_all = "snake_case", deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum TenantAccess {
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deserialize_with = "rtdb_value::bare_variant::alone"))]
    Hidden,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deserialize_with = "rtdb_value::bare_variant::alone"))]
    Open,
    Restricted {
        identities: TenantSelectors,
        /// The birth's explicit Erase and Export extensions for stable assigned keys of `identities`.
        #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty"))]
        ceilings: ExplicitCeilings,
    },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TenantAccess {
    /// The audience a birth with this access signs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 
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

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (TenantAccess::Restricted { identities, ceilings })))]
    pub fn restricted(identities: TenantSelectors, ceilings: ExplicitCeilings) -> Self {
        Self::Restricted { identities, ceilings }
    }
}
