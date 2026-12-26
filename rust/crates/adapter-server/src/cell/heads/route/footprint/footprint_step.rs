//! Whose databases a footprint read reaches, and how the marker of a retirement is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who asks for a footprint.
#[derive(Clone, Copy)]
pub(super) enum Caller {
    /// A principal that the configuration of this process names.
    Configured,
    /// A chain under the signer of a pool.
    PoolSigner,
    /// A chain under an operator root. `census` says whether the configuration names the root as a census client.
    Operator { census: bool },
}

/// Whose databases one read may name.
#[derive(Clone, Copy)]
pub(super) enum Reach {
    /// Only those that name the caller in their audience.
    Audience,
    /// Also the others, for a chain under a root that the configuration of this process names as a census client.
    CensusClient,
}

/// The reach of a caller. It can neither state nor widen it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is CensusClient <==> caller == (Caller::Operator { census: true }),
))]
pub(super) fn reach(caller: Caller) -> Reach {
    match caller {
        Caller::Operator { census } => if census { Reach::CensusClient } else { Reach::Audience },
        Caller::Configured | Caller::PoolSigner => Reach::Audience,
    }
}

/// The version of a retirement's marker, where the marker's own position does not say it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> version == marker,
        out matches Some(told) ==> told == version,
))]
pub(super) fn marker_version(marker: u64, version: u64) -> Option<u64> {
    if version == marker { None } else { Some(version) }
}
