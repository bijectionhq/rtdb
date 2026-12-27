//! What each operation of a submission asks of its decision, told by its sort alone.
//!
//! A submission asks for whatever one of its operations asks for, in either arm.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sorts that the writer and the judge tell apart.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Sort {
    /// A definition, a row or a premise.
    Plain,
    /// The versions of an instant series.
    Series,
    /// A row whose units are bound at the commit.
    Bound,
    /// An erase. `held` says that it copies what it ends under a hold.
    Erase { held: bool },
    AddCounter,
    SettleCounter,
    /// `issued` says that an issuer stands behind it.
    Fence { issued: bool },
    Global,
    /// A declared change interest.
    Interest,
    /// The pages of the writer's own upkeep.
    Sweep,
    Reclaim,
    Seed,
    ExpireStage,
}

/// What a caller asks about an operation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ask {
    /// Does its decision need a keeper time that only a round gives?
    Round,
    /// Must a record hold it, even where it changes no row?
    Append,
    Erase,
    EraseUnderHold,
    Fence,
    IssuedFence,
    Interest,
    Global,
    /// Does it write state that has no label, other than a fence?
    Unlabelled,
    /// Does it write a counter that belongs to the caller?
    OwnCounter,
    Sweep,
    Reclaim,
    Seed,
    ExpireStage,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn answered(sort: Sort, ask: Ask) -> bool {
    match ask {
        Ask::Round => sort is Bound || sort is Erase || sort is SettleCounter,
        Ask::Append => sort is Series || sort is AddCounter || sort is SettleCounter || sort is Fence || sort is Global || sort is Interest,
        Ask::Erase => sort is Erase,
        Ask::EraseUnderHold => sort == (Sort::Erase { held: true }),
        Ask::Fence => sort is Fence,
        Ask::IssuedFence => sort == (Sort::Fence { issued: true }),
        Ask::Interest => sort is Interest,
        Ask::Global => sort is Global,
        Ask::Unlabelled => sort is Global || sort is SettleCounter,
        Ask::OwnCounter => sort is AddCounter,
        Ask::Sweep => sort is Sweep,
        Ask::Reclaim => sort is Reclaim,
        Ask::Seed => sort is Seed,
        Ask::ExpireStage => sort is ExpireStage,
    }
}

/// A page of the writer's upkeep.
pub(crate) open spec fn is_upkeep(sort: Sort) -> bool {
    answered(sort, Ask::Sweep) || answered(sort, Ask::Reclaim) || answered(sort, Ask::Seed) || answered(sort, Ask::ExpireStage)
}

/// An erase waits for its round, what an issuer stands behind is a fence, all state without a label is recorded, and a page of the
/// upkeep asks for none of these.
pub(crate) proof fn sorts_agree(sort: Sort)
    ensures
        answered(sort, Ask::EraseUnderHold) ==> answered(sort, Ask::Erase),
        answered(sort, Ask::Erase) ==> answered(sort, Ask::Round),
        answered(sort, Ask::IssuedFence) ==> answered(sort, Ask::Fence),
        answered(sort, Ask::Global) ==> answered(sort, Ask::Unlabelled),
        answered(sort, Ask::Unlabelled) || answered(sort, Ask::Fence) || answered(sort, Ask::OwnCounter) ==> answered(sort, Ask::Append),
        is_upkeep(sort) ==> !answered(sort, Ask::Round) && !answered(sort, Ask::Append) && !answered(sort, Ask::Erase),
{
}

}

/// Whether an operation of this sort is one of those `ask` is about.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered(sort, ask)))]
pub(crate) fn answers(sort: Sort, ask: Ask) -> bool {
    match ask {
        Ask::Round => matches!(sort, Sort::Bound | Sort::Erase { .. } | Sort::SettleCounter),
        Ask::Append => matches!(
            sort, Sort::Series | Sort::AddCounter | Sort::SettleCounter | Sort::Fence { .. } | Sort::Global | Sort::Interest
        ),
        Ask::Erase => matches!(sort, Sort::Erase { .. }),
        Ask::EraseUnderHold => matches!(sort, Sort::Erase { held: true }),
        Ask::Fence => matches!(sort, Sort::Fence { .. }),
        Ask::IssuedFence => matches!(sort, Sort::Fence { issued: true }),
        Ask::Interest => matches!(sort, Sort::Interest),
        Ask::Global => matches!(sort, Sort::Global),
        Ask::Unlabelled => matches!(sort, Sort::Global | Sort::SettleCounter),
        Ask::OwnCounter => matches!(sort, Sort::AddCounter),
        Ask::Sweep => matches!(sort, Sort::Sweep),
        Ask::Reclaim => matches!(sort, Sort::Reclaim),
        Ask::Seed => matches!(sort, Sort::Seed),
        Ask::ExpireStage => matches!(sort, Sort::ExpireStage),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn an_erase_waits_for_a_round_and_only_a_held_one_copies() {
        for held in [false, true] {
            let erase = Sort::Erase { held };
            assert!(answers(erase, Ask::Erase) && answers(erase, Ask::Round) && !answers(erase, Ask::Append));
            assert_eq!(answers(erase, Ask::EraseUnderHold), held);
            assert_eq!(answers(Sort::Fence { issued: held }, Ask::IssuedFence), held);
        }
        assert!(answers(Sort::SettleCounter, Ask::Unlabelled) && !answers(Sort::AddCounter, Ask::Unlabelled));
        assert!(!answers(Sort::Plain, Ask::Append) && !answers(Sort::Sweep, Ask::Append));
    }
}
