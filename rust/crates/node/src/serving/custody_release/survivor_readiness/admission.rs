#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_writer && same_native_cut && exact_signed_attestation),
))]
pub(crate) fn confirms_survivor_readiness(
    same_writer: bool,
    same_native_cut: bool,
    exact_signed_attestation: bool,
) -> bool {
    same_writer && same_native_cut && exact_signed_attestation
}
