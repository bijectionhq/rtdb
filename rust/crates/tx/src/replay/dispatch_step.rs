//! Exhaustive section routing and the evidence required before replay changes a prefix.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_history::SectionFamily as Family;
use super::{replay_step::CensusTransitionKind, roots::Refused};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Route { Restore, Root(Root), Batch, Local(Local) }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Root { Publish, Covered }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Local { Schema(Schema), Mask(Mask), Catalog(Catalog), Owner(Owner) }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Schema { Admit, Staging, Control }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mask { Puncture, Snapshot, Lineage }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Catalog { Publish, Removed, Sketches, Flush }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner { Transaction, TextErase }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Load { Birth, Restore, Mask }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action { Admit, Fold, Skip }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match family {
        Family::Restored => Route::Restore,
        Family::RootCovered => Route::Root(Root::Covered),
        Family::RootPublish => Route::Root(Root::Publish),
        Family::TxBatch => Route::Batch,
        Family::SchemaAdmitted => Route::Local(Local::Schema(Schema::Admit)),
        Family::StagingRootEdit => Route::Local(Local::Schema(Schema::Staging)),
        Family::ForkMaterialized | Family::HistoryPin | Family::HistoryPinReleased
        | Family::HistoryPinRequestRefused | Family::HistoryPinRejected | Family::HistoryWindow
        | Family::HistoryFloorRaised | Family::TextSamplePublished => Route::Local(Local::Schema(Schema::Control)),
        Family::Punctured => Route::Local(Local::Mask(Mask::Puncture)),
        Family::CensusSnapshot => Route::Local(Local::Mask(Mask::Snapshot)),
        Family::LineageMask => Route::Local(Local::Mask(Mask::Lineage)),
        Family::CatalogPublish => Route::Local(Local::Catalog(Catalog::Publish)),
        Family::Removed => Route::Local(Local::Catalog(Catalog::Removed)),
        Family::SketchesDropped => Route::Local(Local::Catalog(Catalog::Sketches)),
        Family::FlushCut => Route::Local(Local::Catalog(Catalog::Flush)),
        Family::TextEraseCorrections => Route::Local(Local::Owner(Owner::TextErase)),
        Family::TableDefinitions | Family::ScopedHoldEdit | Family::InstantSeriesDelta
        | Family::SetGlobals | Family::OwnerCounterEdit | Family::DecisionBinding
        | Family::TextWriteUpdates | Family::RowAddresses => Route::Local(Local::Owner(Owner::Transaction)),
    }),
))]
pub(crate) fn section_route(family: Family) -> Route {
    match family {
        Family::Restored => Route::Restore,
        Family::RootCovered => Route::Root(Root::Covered),
        Family::RootPublish => Route::Root(Root::Publish),
        Family::TxBatch => Route::Batch,
        Family::SchemaAdmitted => Route::Local(Local::Schema(Schema::Admit)),
        Family::StagingRootEdit => Route::Local(Local::Schema(Schema::Staging)),
        Family::ForkMaterialized | Family::HistoryPin | Family::HistoryPinReleased
        | Family::HistoryPinRequestRefused | Family::HistoryPinRejected | Family::HistoryWindow
        | Family::HistoryFloorRaised | Family::TextSamplePublished => Route::Local(Local::Schema(Schema::Control)),
        Family::Punctured => Route::Local(Local::Mask(Mask::Puncture)),
        Family::CensusSnapshot => Route::Local(Local::Mask(Mask::Snapshot)),
        Family::LineageMask => Route::Local(Local::Mask(Mask::Lineage)),
        Family::CatalogPublish => Route::Local(Local::Catalog(Catalog::Publish)),
        Family::Removed => Route::Local(Local::Catalog(Catalog::Removed)),
        Family::SketchesDropped => Route::Local(Local::Catalog(Catalog::Sketches)),
        Family::FlushCut => Route::Local(Local::Catalog(Catalog::Flush)),
        Family::TextEraseCorrections => Route::Local(Local::Owner(Owner::TextErase)),
        Family::TableDefinitions | Family::ScopedHoldEdit | Family::InstantSeriesDelta
        | Family::SetGlobals | Family::OwnerCounterEdit | Family::DecisionBinding
        | Family::TextWriteUpdates | Family::RowAddresses => Route::Local(Local::Owner(Owner::Transaction)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match schema {
        Schema::Admit => Action::Admit,
        Schema::Staging => if batch || restore || rooted { Action::Skip } else { Action::Fold },
        Schema::Control => if rooted { Action::Skip } else { Action::Fold },
    }),
))]
pub(crate) fn schema_action(schema: Schema, batch: bool, restore: bool, rooted: bool) -> Action {
    match schema {
        Schema::Admit => Action::Admit,
        Schema::Staging if batch || restore => Action::Skip,
        Schema::Control | Schema::Staging => if rooted { Action::Skip } else { Action::Fold },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match kind {
        CensusTransitionKind::None => Ok(None),
        CensusTransitionKind::Invalid => Err(()),
        CensusTransitionKind::Birth => Ok(Some(Load::Birth)),
        CensusTransitionKind::Restore => Ok(Some(Load::Restore)),
        CensusTransitionKind::LineageMask => Ok(Some(Load::Mask)),
    }),
))]
pub(crate) fn census_load(kind: CensusTransitionKind) -> Result<Option<Load>, ()> {
    match kind {
        CensusTransitionKind::None => Ok(None),
        CensusTransitionKind::Invalid => Err(()),
        CensusTransitionKind::Birth => Ok(Some(Load::Birth)),
        CensusTransitionKind::Restore => Ok(Some(Load::Restore)),
        CensusTransitionKind::LineageMask => Ok(Some(Load::Mask)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match refused {
        Refused::Unpositioned => position,
        Refused::RowsLive => rows,
        Refused::Conflicting => conflict,
        Refused::RenamesDirty => dirty,
        Refused::OtherChain => chain,
        Refused::TimeMismatch => time,
    }),
))]
pub(crate) fn refusal_detail<T>(refused: Refused, position: T, rows: T, conflict: T, dirty: T, chain: T, time: T) -> T {
    match refused {
        Refused::Unpositioned => position,
        Refused::RowsLive => rows,
        Refused::Conflicting => conflict,
        Refused::RenamesDirty => dirty,
        Refused::OtherChain => chain,
        Refused::TimeMismatch => time,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (marker > current),
))]
pub(crate) fn marker_advances(marker: i64, current: i64) -> bool {
    marker > current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if !standalone && (published || coverage.is_some()) {
        Err(())
    } else if published { Ok(None) } else { Ok(coverage) }),
))]
pub(crate) fn observation(published: bool, coverage: Option<u64>, standalone: bool) -> Result<Option<u64>, ()> {
    if published || coverage.is_some() {
        if !standalone { return Err(()); }
    }
    if published { Ok(None) } else { Ok(coverage) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!rooted && pending),
))]
pub(crate) fn freeze_pending(rooted: bool, pending: bool) -> bool {
    !rooted && pending
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (opened || rooted),
))]
pub(crate) fn opening_context(opened: bool, rooted: bool) -> bool {
    opened || rooted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_belongs_to_restore_or_batch_when_carried() {
        assert_eq!(section_route(Family::StagingRootEdit), Route::Local(Local::Schema(Schema::Staging)));
        assert_eq!(schema_action(Schema::Staging, false, true, false), Action::Skip);
        assert_eq!(schema_action(Schema::Staging, true, false, false), Action::Skip);
        assert_eq!(schema_action(Schema::Staging, false, false, false), Action::Fold);
        assert_eq!(schema_action(Schema::Admit, false, false, true), Action::Admit);
    }

    #[test]
    fn root_observation_requires_a_standalone_frame() {
        assert_eq!(observation(false, Some(7), false), Err(()));
        assert_eq!(observation(true, None, false), Err(()));
        assert_eq!(observation(false, Some(7), true), Ok(Some(7)));
        assert_eq!(observation(true, Some(7), true), Ok(None));
        assert_eq!(observation(false, None, false), Ok(None));
    }

    #[test]
    fn restoration_is_distinct_from_census_absence() {
        assert_eq!(section_route(Family::Restored), Route::Restore);
        assert_eq!(census_load(CensusTransitionKind::Invalid), Err(()));
        assert_eq!(census_load(CensusTransitionKind::Restore), Ok(Some(Load::Restore)));
        assert!(!marker_advances(8, 8));
        assert!(opening_context(false, true));
        assert!(!freeze_pending(true, true));
    }
}
