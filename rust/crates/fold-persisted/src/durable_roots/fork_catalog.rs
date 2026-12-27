//! Which catalog and cut a fork root may name together.
//!
//! A child reads its parent's root at a cut. The catalog is the parent's own, one that a filter projected for the child,
//! or one that another owner already capped at the cut. This file judges the combination by its positions and times,
//! before the root is stored and after it is read. The Verus area `fork_catalog` mounts it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A version of the parent and its recorded system time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Point {
    pub(super) position: u64,
    pub(super) time: i64,
}

/// What the birth reads of its parent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CutFacts {
    Head,
    Exact(Point),
    /// The birth succeeds a lost database: the parent itself, or a child whose exact cut at `inherited` it takes over.
    Loss { of_parent: bool, inherited: Option<u64> },
}

/// A catalog that another owner capped at `time`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct SharedFacts {
    pub(super) time: i64,
    pub(super) of_parent: bool,
}

/// What a fork root says of its catalog. `at` is the position of the inherited root in the log of the parent, and no version
/// of the parent lies below its position. The child's versions follow `frontier`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct CatalogFacts {
    pub(super) at: u64,
    pub(super) frontier: u64,
    pub(super) cut: CutFacts,
    pub(super) filtered: Option<Point>,
    pub(super) shared: Option<SharedFacts>,
}

/// Why a fork root names no catalog that its child can read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unsound {
    /// The frontier lies below the log position or below a cut that the child reads.
    Frontier,
    /// A loss takes over an exact cut of the parent itself, or of a projected or shared catalog.
    InheritedLoss,
    /// The projected catalog stands at another cut than the birth.
    FilteredCut,
    /// The shared catalog is the parent's own, stands at another time, or stands beside a projected one.
    SharedCatalog,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The parent's version that the cut names, if it names one.
pub(super) open spec fn cut_position(cut: CutFacts) -> Option<u64> {
    match cut {
        CutFacts::Head => None,
        CutFacts::Exact(point) => Some(point.position),
        CutFacts::Loss { inherited, .. } => inherited,
    }
}

/// The child's versions follow every version that it reads.
pub(super) open spec fn reaches(facts: CatalogFacts) -> bool {
    &&& facts.at <= facts.frontier
    &&& cut_position(facts.cut) matches Some(position) ==> position <= facts.frontier
    &&& facts.filtered matches Some(point) ==> point.position <= facts.frontier
}

/// An exact cut that a loss takes over is one of an unprojected fork of another database.
pub(super) open spec fn takes_over(facts: CatalogFacts) -> bool {
    facts.cut matches CutFacts::Loss { of_parent, inherited: Some(_) }
        ==> !of_parent && facts.filtered is None && facts.shared is None
}

/// A projected catalog stands at the exact cut.
pub(super) open spec fn projects_cut(facts: CatalogFacts) -> bool {
    facts.cut matches CutFacts::Exact(point) ==> (facts.filtered matches Some(image) ==> image == point)
}

/// A shared catalog is another owner's, stands alone and is capped at the time that the child reads. The successor of a
/// lost database knows that time only from the catalog.
pub(super) open spec fn shares_cut(facts: CatalogFacts) -> bool {
    facts.shared matches Some(image) ==> {
        &&& facts.filtered is None
        &&& !image.of_parent
        &&& match facts.cut {
                CutFacts::Head => false,
                CutFacts::Exact(point) => point.time == image.time,
                CutFacts::Loss { .. } => true,
            }
    }
}

/// The parent's version that the child reads, if the root says it. The successor of a lost child reads what that child
/// read. Beside a shared catalog the root of such a successor names only a time, and the lost child's manifest the version.
pub(super) open spec fn read_at(facts: CatalogFacts) -> Option<u64> {
    if let Some(image) = facts.filtered {
        Some(image.position)
    } else if cut_position(facts.cut) is Some {
        cut_position(facts.cut)
    } else if facts.shared is Some {
        None
    } else {
        Some(facts.frontier)
    }
}

/// The birth of the successor of a lost child that was itself born on `facts`.
pub(super) open spec fn handed_on(facts: CatalogFacts) -> CatalogFacts {
    let inherited = if facts.filtered is None && facts.shared is None { cut_position(facts.cut) } else { None };
    CatalogFacts { cut: CutFacts::Loss { of_parent: false, inherited }, ..facts }
}

pub(super) open spec fn sound(facts: CatalogFacts) -> bool {
    reaches(facts) && takes_over(facts) && projects_cut(facts) && shares_cut(facts)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> sound(facts),
    out matches Err(Unsound::Frontier) ==> !reaches(facts),
    out matches Err(Unsound::InheritedLoss) ==> !takes_over(facts),
    out matches Err(Unsound::FilteredCut) ==> !projects_cut(facts),
    out matches Err(Unsound::SharedCatalog) ==> !shares_cut(facts),
))]
pub(super) fn judge(facts: CatalogFacts) -> Result<(), Unsound> {
    if facts.frontier < facts.at { return Err(Unsound::Frontier); }
    if let Some(image) = facts.filtered {
        if facts.frontier < image.position { return Err(Unsound::Frontier); }
    }
    match facts.cut {
        CutFacts::Head => {
            if facts.shared.is_some() { return Err(Unsound::SharedCatalog); }
        }
        CutFacts::Exact(point) => {
            if facts.frontier < point.position { return Err(Unsound::Frontier); }
            if let Some(image) = facts.filtered {
                if image.position != point.position || image.time != point.time { return Err(Unsound::FilteredCut); }
            }
            if let Some(image) = facts.shared {
                if image.time != point.time { return Err(Unsound::SharedCatalog); }
            }
        }
        CutFacts::Loss { of_parent, inherited } => {
            if let Some(position) = inherited {
                if facts.frontier < position { return Err(Unsound::Frontier); }
                if of_parent || facts.filtered.is_some() || facts.shared.is_some() { return Err(Unsound::InheritedLoss); }
            }
        }
    }
    if let Some(image) = facts.shared {
        if image.of_parent || facts.filtered.is_some() { return Err(Unsound::SharedCatalog); }
    }
    Ok(())
}

/// On a sound root the version is that of an exact cut, and the child's versions follow it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == read_at(facts),
    sound(facts) ==> (out matches Some(version) ==> version <= facts.frontier)
        && (facts.cut matches CutFacts::Exact(point) ==> out == Some(point.position)),
))]
pub(super) fn read_version(facts: CatalogFacts) -> Option<u64> {
    match facts.filtered {
        Some(image) => Some(image.position),
        None => match facts.cut {
            CutFacts::Exact(point) => Some(point.position),
            CutFacts::Loss { inherited: Some(position), .. } => Some(position),
            CutFacts::Head | CutFacts::Loss { inherited: None, .. } => {
                if facts.shared.is_some() { None } else { Some(facts.frontier) }
            }
        },
    }
}

/// Whether the successor of a lost child takes over the child's exact cut. A projected or a shared catalog already holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> facts.filtered is None && facts.shared is None,
    handed_on(facts).cut == (CutFacts::Loss { of_parent: false, inherited: if out { cut_position(facts.cut) } else { None } }),
))]
pub(super) fn hands_on_cut(facts: CatalogFacts) -> bool {
    facts.filtered.is_none() && facts.shared.is_none()
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const AT: Point = Point { position: 4, time: 5 };
    const FORK: CatalogFacts = CatalogFacts { at: 7, frontier: 9, cut: CutFacts::Exact(AT), filtered: None, shared: None };

    #[test]
    fn a_shared_catalog_stands_alone_at_the_time_of_the_cut() {
        let shared = |time, of_parent| CatalogFacts { shared: Some(SharedFacts { time, of_parent }), ..FORK };
        assert_eq!(judge(shared(5, false)), Ok(()));
        assert_eq!(judge(shared(6, false)), Err(Unsound::SharedCatalog));
        assert_eq!(judge(shared(5, true)), Err(Unsound::SharedCatalog));
        assert_eq!(judge(CatalogFacts { filtered: Some(AT), ..shared(5, false) }), Err(Unsound::SharedCatalog));
        assert_eq!(judge(CatalogFacts { cut: CutFacts::Head, ..shared(5, false) }), Err(Unsound::SharedCatalog));
        let loss = CutFacts::Loss { of_parent: true, inherited: None };
        assert_eq!(judge(CatalogFacts { cut: loss, ..shared(6, false) }), Ok(()));
    }

    #[test]
    fn a_child_reads_its_cut_and_the_successor_of_a_lost_child_reads_the_same() {
        let read = |cut, filtered| read_version(CatalogFacts { cut, filtered, ..FORK });
        let image = Some(Point { position: 6, time: 5 });
        assert_eq!((read(FORK.cut, None), read(FORK.cut, Some(AT))), (Some(4), Some(4)));
        assert_eq!((read(CutFacts::Head, None), read(CutFacts::Head, image)), (Some(9), Some(6)));
        assert_eq!(read(CutFacts::Loss { of_parent: true, inherited: None }, None), Some(9), "the successor of the parent reads all that its root covers");
        let lost = |inherited| CutFacts::Loss { of_parent: false, inherited };
        assert_eq!((read(lost(Some(4)), None), read(lost(None), image)), (Some(4), Some(6)));
        let shared = CatalogFacts { shared: Some(SharedFacts { time: 5, of_parent: false }), ..FORK };
        assert_eq!((hands_on_cut(FORK), hands_on_cut(shared)), (true, false));
        assert_eq!((read_version(shared), read_version(CatalogFacts { cut: lost(None), ..shared })), (Some(4), None));
    }

    #[test]
    fn a_projected_catalog_stands_at_the_exact_cut_below_the_frontier() {
        assert_eq!(judge(CatalogFacts { filtered: Some(AT), ..FORK }), Ok(()));
        assert_eq!(judge(CatalogFacts { filtered: Some(Point { time: 6, ..AT }), ..FORK }), Err(Unsound::FilteredCut));
        assert_eq!(judge(CatalogFacts { frontier: 6, ..FORK }), Err(Unsound::Frontier));
        let above = Point { position: 10, ..AT };
        assert_eq!(judge(CatalogFacts { cut: CutFacts::Exact(above), ..FORK }), Err(Unsound::Frontier));
        assert_eq!(judge(CatalogFacts { cut: CutFacts::Head, filtered: Some(above), ..FORK }), Err(Unsound::Frontier));
    }

    #[test]
    fn a_loss_takes_over_the_cut_of_an_unprojected_child_alone() {
        let loss = |of_parent| CatalogFacts { cut: CutFacts::Loss { of_parent, inherited: Some(4) }, ..FORK };
        assert_eq!(judge(loss(false)), Ok(()));
        assert_eq!(judge(loss(true)), Err(Unsound::InheritedLoss));
        assert_eq!(judge(CatalogFacts { filtered: Some(AT), ..loss(false) }), Err(Unsound::InheritedLoss));
    }
}
