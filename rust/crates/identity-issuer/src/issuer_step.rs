//! Pure verified configuration decision rules for `rtdb-identity-issuer`.
//!
//! `verification/verus/infra_small_crates` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Presence classification of an environment variable read at issuer startup.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EnvPresence {
    Present { empty: bool },
    Missing,
    Invalid,
}

/// Decision for the optional `RTDB_ISSUER_CLIENT_DOMAIN` environment variable.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ClientDomainChoice {
    UseValue,
    Absent,
    RejectInvalid,
}

/// Decides whether `RTDB_ISSUER_CLIENT_DOMAIN` is parsed, omitted, or rejected.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UseValue <==> (presence is Present),
        out is Absent <==> (presence is Missing),
        out is RejectInvalid <==> (presence is Invalid),
))]
pub fn client_domain_choice(presence: EnvPresence) -> ClientDomainChoice {
    match presence {
        EnvPresence::Present { .. } => ClientDomainChoice::UseValue,
        EnvPresence::Missing => ClientDomainChoice::Absent,
        EnvPresence::Invalid => ClientDomainChoice::RejectInvalid,
    }
}

/// Decision for the paired keeper attestation variables (`RTDB_ISSUER_KEEPER_ROLE`, `RTDB_ISSUER_EC2_ENDPOINT`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeepersConfigChoice {
    Enabled,
    Disabled,
    RejectPartial,
}

/// Admits keeper attestation only when both variables are present and non-empty, disables it only when both are absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Enabled <==> (role == EnvPresence::Present { empty: false } && endpoint == EnvPresence::Present { empty: false }),
        out is Disabled <==> (role is Missing && endpoint is Missing),
        out is RejectPartial <==> (
            !(role == EnvPresence::Present { empty: false } && endpoint == EnvPresence::Present { empty: false })
            && !(role is Missing && endpoint is Missing)
        ),
))]
pub fn keepers_config_choice(role: EnvPresence, endpoint: EnvPresence) -> KeepersConfigChoice {
    match (role, endpoint) {
        (EnvPresence::Present { empty: false }, EnvPresence::Present { empty: false }) => {
            KeepersConfigChoice::Enabled
        }
        (EnvPresence::Missing, EnvPresence::Missing) => KeepersConfigChoice::Disabled,
        _ => KeepersConfigChoice::RejectPartial,
    }
}

/// Whether the configured `RTDB_ISSUER_CELL` name is admitted as a valid cell identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == control_pool_ok,
))]
pub fn cell_name_valid(control_pool_ok: bool) -> bool {
    control_pool_ok
}
