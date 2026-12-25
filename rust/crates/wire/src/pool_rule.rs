//! Verified cardinality rule for the sole request-level pool target header (`x-rtdb-pool-target-bin`).
//! Mounted by Verus area `wire_rules`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a request's pool target metadata did not carry exactly one value.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SoleHeaderFault {
    Missing,
    Duplicate,
}

/// Accepts iff a header appeared at least once (`has_first`) and not a second time (`!has_second`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(()) => has_first && !has_second,
        Err(SoleHeaderFault::Missing) => !has_first,
        Err(SoleHeaderFault::Duplicate) => has_first && has_second,
    },
))]
pub fn check_sole_header(has_first: bool, has_second: bool) -> Result<(), SoleHeaderFault> {
    if !has_first {
        return Err(SoleHeaderFault::Missing);
    }
    if has_second {
        return Err(SoleHeaderFault::Duplicate);
    }
    Ok(())
}
