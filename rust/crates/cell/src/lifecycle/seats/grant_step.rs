//! What a seat may admit, from the standing that it commits.
//!
//! An ended or quarantined database has no writer. A suspended one admits only a transient seat that erases, and one that is
//! being suspended erases whatever seat is asked for. The Verus area `grant_step` proves the rule, and the link area of the
//! same name binds it to Lean `RTDB.System.Multi.ServingAuthority.grant`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A standing, as a seat reads it. Each service carries the highest writer epoch that it retired.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: grant_step
pub(super) enum Stood {
    Ended,
    Quarantined,
    Serving(u64),
    Suspending(u64),
    Suspended(u64),
    Resuming(u64),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: grant_step
pub(super) enum Granted {
    Ended,
    Quarantined,
    /// Only a seat that erases is admitted.
    Suspended,
    Serving(u64),
    ErasureOnly(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `erasure` says that the seat is asked for to erase.
// lean-link: grant_step = RTDB.System.Multi.ServingAuthority.grant
pub(super) open spec fn granted(stood: Stood, erasure: bool) -> Granted {
    match stood {
        Stood::Ended => Granted::Ended,
        Stood::Quarantined => Granted::Quarantined,
        Stood::Serving(retired) => if erasure { Granted::ErasureOnly(retired) } else { Granted::Serving(retired) },
        Stood::Resuming(retired) => if erasure { Granted::ErasureOnly(retired) } else { Granted::Serving(retired) },
        Stood::Suspending(retired) => Granted::ErasureOnly(retired),
        Stood::Suspended(retired) => if erasure { Granted::ErasureOnly(retired) } else { Granted::Suspended },
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == granted(stood, erasure)))]
pub(super) fn judge_grant(stood: Stood, erasure: bool) -> Granted {
    match stood {
        Stood::Ended => Granted::Ended,
        Stood::Quarantined => Granted::Quarantined,
        Stood::Suspending(retired) => Granted::ErasureOnly(retired),
        Stood::Serving(retired) | Stood::Resuming(retired) => {
            if erasure { Granted::ErasureOnly(retired) } else { Granted::Serving(retired) }
        }
        Stood::Suspended(retired) => if erasure { Granted::ErasureOnly(retired) } else { Granted::Suspended },
    }
}
