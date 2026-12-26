//! When the key of something that a cut-off writer stored counts as destroyed.
//!
//! Verus area `late_key`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the two regions of the key home answered for one keyring.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(crate) enum Regions {
    /// Both hold it, and the recovery region holds every puncture of the serving one.
    Live,
    /// Both hold its tombstone.
    Retired,
    /// The recovery region can hold less than the serving one.
    Behind,
    Absent,
}

/// What was destroyed before the regions were asked.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(crate) enum Cut {
    Nothing,
    /// The object's own leaves in the serving region.
    Object,
    /// The key of the whole family, which wraps every keyring of it.
    Family,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: late_writes = RTDB.Reclaim.LateWrites.Gone
pub(crate) open spec fn gone(cut: Cut, regions: Regions) -> bool {
    match cut {
        Cut::Nothing => regions is Retired,
        Cut::Object => regions is Retired || regions is Live,
        Cut::Family => true,
    }
}

}

/// Whether neither region opens the object now or later. A name with no keyring is not enough: a writer that claimed it can
/// still create the keyring, and only the tombstone refuses that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == gone(cut, regions)))]
pub(crate) fn is_gone(cut: Cut, regions: Regions) -> bool {
    match (cut, regions) {
        (Cut::Family, _) | (_, Regions::Retired) | (Cut::Object, Regions::Live) => true,
        (Cut::Nothing | Cut::Object, Regions::Behind | Regions::Absent) | (Cut::Nothing, Regions::Live) => false,
    }
}

/// Only a puncture refusal prompts a family lookup.
/// Without positive retirement evidence, preserve the original failure for the pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if retired == Some(true) { Ok(()) } else { Err(error) },
))]
// lean-link: late_writes = RTDB.Reclaim.LateWrites.recover
pub(crate) fn after_failed_cut<E>(error: E, retired: Option<bool>) -> Result<(), E> {
    match retired {
        Some(true) if is_gone(Cut::Family, Regions::Behind) => Ok(()),
        _ => Err(error),
    }
}

/// What a pass may do before it cuts the leaves of a staged payload.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(crate) enum BeforeCut {
    Done,
    Puncture,
    Retry,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: late_writes = RTDB.Reclaim.LateWrites.beforeCut
pub(crate) open spec fn before_cut_spec(found: Regions) -> BeforeCut {
    match found {
        Regions::Retired => BeforeCut::Done,
        Regions::Live => BeforeCut::Puncture,
        Regions::Behind => BeforeCut::Retry,
        Regions::Absent => BeforeCut::Retry,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == before_cut_spec(regions),
        out is Done <==> gone(Cut::Nothing, regions),
        out is Puncture <==> regions is Live,
        out is Retry <==> regions is Absent || regions is Behind,
))]
pub(crate) fn before_cut(regions: Regions) -> BeforeCut {
    match regions {
        Regions::Retired => BeforeCut::Done,
        Regions::Live => BeforeCut::Puncture,
        Regions::Absent | Regions::Behind => BeforeCut::Retry,
    }
}

/// Evidence for one name on a late writer's ring. Other read failures abort the pass.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(crate) enum Probe {
    Upload,
    Missing,
    Punctured,
    Present,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(crate) enum NameStep {
    Absent,
    GivenUp,
    Lost,
    Unclaimed,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: late_writes = RTDB.Reclaim.LateWrites.nameDecision
pub(crate) open spec fn name_spec(probe: Probe, opens: bool) -> NameStep {
    match probe {
        Probe::Missing => if opens { NameStep::Lost } else { NameStep::Absent },
        Probe::Present => { NameStep::Unclaimed },
        Probe::Upload => NameStep::GivenUp,
        Probe::Punctured => NameStep::GivenUp,
    }
}
}

/// A missing object can still be restored by a relative that needs its key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == name_spec(probe, opens),
    out is Absent <==> (probe is Missing && !opens),
    out is GivenUp <==> (probe is Upload || probe is Punctured),
    out is Lost <==> (probe is Missing && opens),
    out is Unclaimed <==> probe is Present,
))]
pub(crate) fn name_step(probe: Probe, opens: bool) -> NameStep {
    match probe {
        Probe::Missing if opens => NameStep::Lost,
        Probe::Missing => NameStep::Absent,
        Probe::Upload | Probe::Punctured => NameStep::GivenUp,
        Probe::Present => NameStep::Unclaimed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_bytes_do_not_release_a_key_that_can_still_open_them() {
        assert_eq!(name_step(Probe::Missing, true), NameStep::Lost);
        assert_eq!(name_step(Probe::Missing, false), NameStep::Absent);
        for opens in [true, false] {
            assert_eq!(name_step(Probe::Upload, opens), NameStep::GivenUp);
            assert_eq!(name_step(Probe::Present, opens), NameStep::Unclaimed);
            assert_eq!(name_step(Probe::Punctured, opens), NameStep::GivenUp);
        }
    }

    #[test]
    fn only_confirmed_family_retirement_overrides_a_puncture_error() {
        assert_eq!(after_failed_cut(7, None), Err(7));
        assert_eq!(after_failed_cut(8, Some(false)), Err(8));
        assert_eq!(after_failed_cut(9, Some(true)), Ok(()));
    }

    #[test]
    fn only_a_live_pair_allows_a_puncture() {
        assert_eq!(before_cut(Regions::Live), BeforeCut::Puncture);
        assert_eq!(before_cut(Regions::Retired), BeforeCut::Done);
        assert_eq!(before_cut(Regions::Behind), BeforeCut::Retry);
        assert_eq!(before_cut(Regions::Absent), BeforeCut::Retry);
    }

    #[test]
    fn a_key_is_gone_only_with_its_tombstone_its_leaves_or_its_family() {
        for regions in [Regions::Live, Regions::Retired, Regions::Behind, Regions::Absent] {
            assert!(is_gone(Cut::Family, regions));
            assert_eq!(is_gone(Cut::Nothing, regions), regions == Regions::Retired);
            assert_eq!(is_gone(Cut::Object, regions), matches!(regions, Regions::Retired | Regions::Live));
        }
    }
}
