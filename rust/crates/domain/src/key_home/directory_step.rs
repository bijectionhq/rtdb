#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The access policy and the key home use the same purpose, cell and pool order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == purpose@ + "/v1/"@ + cell@ + "/"@ + pool@,
))]
pub(super) fn pool_directory(purpose: &str, cell: &str, pool: &str) -> String {
    let mut directory = String::new();
    directory.push_str(purpose);
    #[cfg(verus_keep_ghost)]
    proof! { assert(directory@ =~= purpose@); }
    directory.push_str("/v1/");
    directory.push_str(cell);
    directory.push_str("/");
    directory.push_str(pool);
    directory
}
