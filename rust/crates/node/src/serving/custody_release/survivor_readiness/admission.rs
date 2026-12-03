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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match supplied {
        None => required == 0,
        Some(histories) => required > 0 && histories == required && exact,
    }),
))]
pub(super) fn confirms_predecessor_census(required: u64, supplied: Option<u64>, exact: bool) -> bool {
    match supplied {
        None => required == 0,
        Some(histories) => required > 0 && histories == required && exact,
    }
}
