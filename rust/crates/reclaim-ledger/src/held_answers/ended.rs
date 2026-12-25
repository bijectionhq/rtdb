//! What a pass over the held answers of a database does with one of them. Verus area `ended_answers`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fate {
    Retire,
    /// The purge reads the answer, whose cut this is, and decides.
    Ask(u64),
    /// The names are in the order of their cuts, so this one and all that follow stand.
    Stop,
    /// A name without a cut. Nothing says which floor ends it.
    Leave,
}

/// `cut` is the cut in the name of the answer, and `purge` says that the pass was asked to judge the answers that stand too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Retire <==> (match cut { Some(at) => at < floor, None => purge }),
        out matches Fate::Ask(at) ==> cut == Some(at) && at >= floor && purge,
        out is Stop <==> !purge && (cut matches Some(at) && at >= floor),
        out is Leave <==> !purge && cut is None,
))]
pub(super) fn fate(cut: Option<u64>, floor: u64, purge: bool) -> Fate {
    match cut {
        Some(at) if at < floor => Fate::Retire,
        Some(at) => if purge { Fate::Ask(at) } else { Fate::Stop },
        None => if purge { Fate::Retire } else { Fate::Leave },
    }
}
