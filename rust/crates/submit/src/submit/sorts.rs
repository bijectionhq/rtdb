//! What each operation of a submission asks of its decision, told by its sort alone.
//!
//! A submission asks for whatever one of its operations asks for.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sorts that the writer and the judge tell apart.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Sort {
    /// A definition, a row or a premise.
    Plain,
    /// The versions of an instant series.
    Series,
    Erase,
    AddCounter,
    SettleCounter,
    Global,
    /// The pages of the writer's own upkeep.
    Sweep,
    Reclaim,
    Seed,
    ActivateStage,
}

/// Which writer-owned page the operation carries, if any.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Upkeep { Sweep, Reclaim, Seed, ActivateStage }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Plain) == (page is None),
    (out is Sweep) == (page == Some(Upkeep::Sweep)),
    (out is Reclaim) == (page == Some(Upkeep::Reclaim)),
    (out is Seed) == (page == Some(Upkeep::Seed)),
    (out is ActivateStage) == (page == Some(Upkeep::ActivateStage)),
    is_upkeep(out) == (page is Some),
    !answered(out, Ask::Round) && !answered(out, Ask::Append),
))]
pub(crate) fn writer_sort(page: Option<Upkeep>) -> Sort {
    match page {
        None => Sort::Plain,
        Some(Upkeep::Sweep) => Sort::Sweep,
        Some(Upkeep::Reclaim) => Sort::Reclaim,
        Some(Upkeep::Seed) => Sort::Seed,
        Some(Upkeep::ActivateStage) => Sort::ActivateStage,
    }
}

/// What a caller asks about an operation.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Ask {
    /// Does its decision need a keeper time that only a round gives?
    Round,
    /// Must a record hold it, even where it changes no row?
    Append,
    Erase,
    Global,
    /// Does it write state that has no label?
    Unlabelled,
    /// Does it write a counter that belongs to the caller?
    OwnCounter,
    Sweep,
    Reclaim,
    Seed,
    ActivateStage,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn answered(sort: Sort, ask: Ask) -> bool {
    match ask {
        Ask::Round => sort is Erase || sort is SettleCounter,
        Ask::Append => sort is Series || sort is AddCounter || sort is SettleCounter || sort is Global,
        Ask::Erase => sort is Erase,
        Ask::Global => sort is Global,
        Ask::Unlabelled => sort is Global || sort is SettleCounter,
        Ask::OwnCounter => sort is AddCounter,
        Ask::Sweep => sort is Sweep,
        Ask::Reclaim => sort is Reclaim,
        Ask::Seed => sort is Seed,
        Ask::ActivateStage => sort is ActivateStage,
    }
}

/// A page of the writer's upkeep.
pub(crate) open spec fn is_upkeep(sort: Sort) -> bool {
    answered(sort, Ask::Sweep) || answered(sort, Ask::Reclaim) || answered(sort, Ask::Seed) || answered(sort, Ask::ActivateStage)
}

/// An erase waits for its round, all state without a label is recorded, and a page of the
/// upkeep asks for none of these.
pub(crate) proof fn sorts_agree(sort: Sort)
    ensures
        answered(sort, Ask::Erase) ==> answered(sort, Ask::Round),
        answered(sort, Ask::Global) ==> answered(sort, Ask::Unlabelled),
        answered(sort, Ask::Unlabelled) || answered(sort, Ask::OwnCounter) ==> answered(sort, Ask::Append),
        is_upkeep(sort) ==> !answered(sort, Ask::Round) && !answered(sort, Ask::Append) && !answered(sort, Ask::Erase),
{
}
}

/// Whether an operation of this sort is one of those `ask` is about.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered(sort, ask)))]
pub(crate) fn answers(sort: Sort, ask: Ask) -> bool {
    match ask {
        Ask::Round => matches!(sort, Sort::Erase | Sort::SettleCounter),
        Ask::Append => matches!(
            sort, Sort::Series | Sort::AddCounter | Sort::SettleCounter | Sort::Global
        ),
        Ask::Erase => matches!(sort, Sort::Erase),
        Ask::Global => matches!(sort, Sort::Global),
        Ask::Unlabelled => matches!(sort, Sort::Global | Sort::SettleCounter),
        Ask::OwnCounter => matches!(sort, Sort::AddCounter),
        Ask::Sweep => matches!(sort, Sort::Sweep),
        Ask::Reclaim => matches!(sort, Sort::Reclaim),
        Ask::Seed => matches!(sort, Sort::Seed),
        Ask::ActivateStage => matches!(sort, Sort::ActivateStage),
    }
}

/// Erase scopes name units to close, never units carried by a row write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if sort is Erase { None } else { supplied },
))]
pub(crate) fn written_units<T>(sort: Sort, supplied: Option<&T>) -> Option<&T> {
    if answers(sort, Ask::Erase) { None } else { supplied }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn each_page_answers_only_its_own_upkeep_request() {
        let pages = [
            (Upkeep::Sweep, Ask::Sweep), (Upkeep::Reclaim, Ask::Reclaim),
            (Upkeep::Seed, Ask::Seed), (Upkeep::ActivateStage, Ask::ActivateStage),
        ];
        for (page, expected) in pages {
            for (_, ask) in pages {
                assert_eq!(answers(writer_sort(Some(page)), ask), ask == expected);
                assert!(!answers(writer_sort(None), ask));
            }
        }
    }

    #[test]
    fn an_erase_waits_for_a_round() {
        let erase = Sort::Erase;
        assert!(answers(erase, Ask::Erase) && answers(erase, Ask::Round) && !answers(erase, Ask::Append));
        assert!(answers(Sort::SettleCounter, Ask::Unlabelled) && !answers(Sort::AddCounter, Ask::Unlabelled));
        assert!(!answers(Sort::Plain, Ask::Append) && !answers(Sort::Sweep, Ask::Append));
    }
}

/// Maintenance pages that carry row addresses, with the original borrowed payloads.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum RowPage<S, R, B> { Sweep(S), Reclaim(R), Seed(B) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(Upkeep::Sweep)) <==> (page matches Some(RowPage::Sweep(_))),
    (out == Some(Upkeep::Reclaim)) <==> (page matches Some(RowPage::Reclaim(_))),
    (out == Some(Upkeep::Seed)) <==> (page matches Some(RowPage::Seed(_))),
    (out == Some(Upkeep::ActivateStage)) <==> page is None && stage,
    out is None <==> page is None && !stage,
))]
pub(super) fn page_kind<S, R, B>(page: Option<RowPage<S, R, B>>, stage: bool) -> Option<Upkeep> {
    match page {
        Some(RowPage::Sweep(_)) => Some(Upkeep::Sweep),
        Some(RowPage::Reclaim(_)) => Some(Upkeep::Reclaim),
        Some(RowPage::Seed(_)) => Some(Upkeep::Seed),
        None => if stage { Some(Upkeep::ActivateStage) } else { None },
    }
}
