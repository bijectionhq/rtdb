//! Passive admission of a basis over one observed history prefix.

use rtdb_value::error::public;
use std::future::Future;

use rtdb_storage_encoding::coord::{Cut, Version};
use rtdb_value::{
    error::{Anomaly, CUT_RETIRED, Code, HISTORY_WINDOW, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BasisSelector {
    Head,
    Exact(Version),
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod interval;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod line_start;
pub use line_start::line_start;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod marker_bytes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod reverse;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod restored_at;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_search;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_span;
pub use interval::{RestoreLink, UndoneSpan};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
pub use interval::{clear, covers, wins};
pub use reverse::{RestoreBoundary, RestoreStep};
pub use selection::{Selection, before_time_floor};
use selection::classify_version;
use time_search::{FirstReached, LastSeen};
use time_span::first_surviving;

enum TimeSelection {
    Surviving(Version),
    Undone(RestoreLink),
}

/// Logical facts about the observed prefix. The adapter supplies coverage when the basis is opened.
#[derive(Clone, Copy, Debug)]
pub struct History {
    head: Cut,
    version_floor: Version,
    time_floor: Option<Timestamp>,
}

/// The admitted selection and the caller's coverage for that selection.
/// A borrowed coverage remains tied to the observation that yielded it.
#[derive(Debug)]
pub struct OpenedBasis<C> {
    cut: Cut,
    recorded_time: Option<Timestamp>,
    effective_cap: Option<Timestamp>,
    coverage: C,
}

impl History {
    pub fn new(head: Cut, version_floor: Version, time_floor: Option<Timestamp>) -> Self {
        Self { head, version_floor, time_floor }
    }

    /// The fact reader opens coverage for the selected version of this observation.
    /// Its absent time denotes an authenticated untimed prefix. Unavailable evidence is an error.
    pub fn open_basis<C>(
        &self, selector: BasisSelector, restores: &[RestoreLink],
        open: impl FnOnce(Cut) -> Result<(Option<Timestamp>, C)>,
    ) -> Result<OpenedBasis<C>> {
        let cut = self.select_basis(selector, restores)?;
        let (recorded_time, coverage) = open(cut)?;
        self.finish(cut, recorded_time, coverage)
    }

    pub async fn open_basis_async<C, F>(
        &self, selector: BasisSelector, restores: &[RestoreLink],
        recorded_data_time: impl FnOnce(Cut) -> F, coverage: C,
    ) -> Result<OpenedBasis<C>>
    where
        F: Future<Output = Result<Option<Timestamp>>> + Send,
    {
        let cut = self.select_basis(selector, restores)?;
        let recorded_time = recorded_data_time(cut).await?;
        self.finish(cut, recorded_time, coverage)
    }

    /// Classify before opening coverage. Restore links are newest first.
    /// This also lets a client preserve the exact reason for a failed open.
    pub fn selection(&self, version: Version, restores: &[RestoreLink]) -> Selection {
        let Self { head, version_floor, .. } = *self;
        classify_version(version_floor, head.version(), restores, version)
    }

    fn select_basis(&self, selector: BasisSelector, restores: &[RestoreLink]) -> Result<Cut> {
        let version = match selector {
            BasisSelector::Head => self.head.version(),
            BasisSelector::Exact(version) => version,
        };
        let cut = Cut { version, ..self.head };
        match self.selection(version, restores) {
            Selection::Undone(link) => Err(Anomaly::cut_undone(
                cut.database_id(), link.marker.0, link.cap.0, link.cap_time.map(|time| time.0),
            )),
            Selection::Retired => Err(cut_retired(version, self.version_floor)),
            Selection::Ahead => Err(basis_ahead()),
            Selection::Admitted => Ok(cut),
        }
    }

    fn check_time_floor(&self, time: Option<Timestamp>) -> Result<()> {
        if let Some(floor) = self.time_floor
            && before_time_floor(time, floor)
        {
            return Err(Anomaly::from_code(
                Code::new(HISTORY_WINDOW, Kind::Incorrect(IncorrectKind::Invalid)),
                "The selected cut is before the earliest retained system time",
            ).with_context("earliest-system-time", floor.0.into()));
        }
        Ok(())
    }

    fn finish<C>(&self, cut: Cut, recorded_time: Option<Timestamp>, coverage: C) -> Result<OpenedBasis<C>> {
        self.check_time_floor(recorded_time)?;
        Ok(OpenedBasis { cut, recorded_time, effective_cap: None, coverage })
    }

    /// Open AsOf over the same observed prefix as Exact. Restore links are newest first.
    /// The fact reader supplies the recorded data time through a version of that prefix.
    pub async fn open_as_of<C, F>(
        &self, asked: Timestamp, head_time: Option<Timestamp>, restores: &[RestoreLink],
        mut recorded_data_time: impl FnMut(Version) -> F,
        coverage: C,
    ) -> Result<OpenedBasis<C>>
    where
        F: Future<Output = Result<Option<Timestamp>>> + Send,
    {
        let head = self.head.version();
        let version = match Self::select_time(head, asked, head_time, restores, &mut recorded_data_time).await? {
            TimeSelection::Surviving(version) => version,
            TimeSelection::Undone(link) => return Err(Anomaly::cut_undone(
                self.head.database_id(), link.marker.0, link.cap.0, link.cap_time.map(|time| time.0),
            )),
        };
        self.check_time_floor(Some(asked))?;
        let recorded_time = if selection::uses_head_time(version, head) { head_time } else { recorded_data_time(version).await? };
        let mut opened = self.open_basis(BasisSelector::Exact(version), restores, |_| Ok((recorded_time, coverage)))?;
        opened.effective_cap = Some(asked);
        Ok(opened)
    }

    /// Finds the version a time-based retention hold protects.
    /// A time in an undone interval holds that restore's cap. Admission floors are judged by the caller.
    pub async fn retention_version_at<F>(
        head: Version, asked: Timestamp, head_time: Option<Timestamp>, restores: &[RestoreLink],
        recorded_data_time: impl FnMut(Version) -> F,
    ) -> Result<Version>
    where
        F: Future<Output = Result<Option<Timestamp>>> + Send,
    {
        Ok(match Self::select_time(head, asked, head_time, restores, recorded_data_time).await? {
            TimeSelection::Surviving(version) => version,
            TimeSelection::Undone(link) => link.cap,
        })
    }

    /// The earliest surviving version whose data time or Restore marker instant reaches the requested time.
    /// A time in an undone interval advances to its surviving marker. Restore links are newest first.
    /// The last crossing is only a hint: the search looks at both sides of it, so a tie or a long untimed gap before it counts.
    pub async fn first_surviving_version_at_or_after<F>(
        head: Version, asked: Timestamp, restores: &[RestoreLink], mut recorded_data_time: impl FnMut(Version) -> F,
        hint: Version,
    ) -> Result<Option<Version>>
    where
        F: Future<Output = Result<Option<Timestamp>>> + Send,
    {
        let mut search = FirstReached::begin(head, asked, restores, hint);
        while let Some(at) = search.next() {
            search = search.told(at, recorded_data_time(at).await?);
        }
        Ok(search.answer())
    }

    /// Advances a version bound past any restore that removed it. Restore links are newest first.
    pub fn first_surviving_version(asked: Version, restores: &[RestoreLink]) -> Version {
        first_surviving(asked, restores)
    }

    async fn select_time<F>(
        head: Version, asked: Timestamp, head_time: Option<Timestamp>, restores: &[RestoreLink],
        mut recorded_data_time: impl FnMut(Version) -> F,
    ) -> Result<TimeSelection>
    where
        F: Future<Output = Result<Option<Timestamp>>> + Send,
    {
        let mut search = match LastSeen::begin(head, asked, head_time, restores) {
            Ok(search) => search,
            Err(link) => return Ok(TimeSelection::Undone(link)),
        };
        while let Some(at) = search.next() {
            search = search.told(at, recorded_data_time(at).await?);
        }
        Ok(TimeSelection::Surviving(search.answer()))
    }
}

/// A selected version is below the oldest one a reader may still open.
pub fn cut_retired(version: Version, floor: Version) -> Anomaly {
    Anomaly::from_code(public::CUT_RETIRED.named(CUT_RETIRED), "The read cut is below the floor in force")
        .with_context("position", version.0.into()).with_context("floor", floor.0.into())
}

/// A selected version is beyond the observation or has no applied entry there.
pub fn basis_ahead() -> Anomaly {
    Anomaly::from_code(public::BASIS_AHEAD.code(), "The database does not hold this cut")
}

impl<C> OpenedBasis<C> {
    pub fn cut(&self) -> Cut { self.cut }

    pub fn recorded_time(&self) -> Option<Timestamp> { self.recorded_time }

    pub fn effective_cap(&self) -> Option<Timestamp> { self.effective_cap }

    pub fn into_coverage(self) -> C { self.coverage }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::ConflictKind;

    #[test]
    fn exact_basis_preserves_both_restore_endpoints_and_refuses_the_interior() {
        let history = History::new(Cut::new([2; 16], 21), Version(10), Some(Timestamp(100)));
        let restore = RestoreLink { cap: Version(10), cap_time: Some(Timestamp(100)), marker: Version(20), marker_commit: Some(Timestamp(250)) };
        let open = |version| history.open_basis(BasisSelector::Exact(Version(version)), &[restore], |cut| {
            Ok((Some(Timestamp(100)), cut.version()))
        });
        for version in [10, 20, 21] {
            let opened = open(version).unwrap();
            assert_eq!(opened.cut(), Cut::new([2; 16], version));
            assert_eq!(opened.recorded_time(), Some(Timestamp(100)));
            assert_eq!(opened.into_coverage(), Version(version));
        }
        for version in [11, 19] {
            assert_eq!(open(version).unwrap_err().kind, Kind::Conflict(ConflictKind::CutUndone));
        }
        assert_eq!(open(9).unwrap_err().code.name, CUT_RETIRED);
        assert_eq!(open(22).unwrap_err().code.detail, Some(public::BASIS_AHEAD));
    }

    #[test]
    fn equal_bounds_and_equal_hole_sizes_do_not_select_the_same_cuts() {
        let open = |floor, cap, version| {
            let history = History::new(Cut::new([2; 16], 6), Version(floor), None);
            let link = RestoreLink {
                cap: Version(cap), cap_time: Some(Timestamp(10)),
                marker: Version(cap + 2), marker_commit: Some(Timestamp(20)),
            };
            history.open_basis(BasisSelector::Exact(Version(version)), &[link], |cut| Ok((None, cut)))
        };
        assert_eq!(open(1, 1, 6).unwrap().cut(), open(1, 3, 6).unwrap().cut());
        assert_eq!(open(1, 1, 2).unwrap_err().kind, Kind::Conflict(ConflictKind::CutUndone));
        assert_eq!(open(1, 3, 2).unwrap().cut().version(), Version(2));
        assert_eq!(open(1, 1, 4).unwrap().cut().version(), Version(4));
        assert_eq!(open(1, 3, 4).unwrap_err().kind, Kind::Conflict(ConflictKind::CutUndone));
        assert_eq!(open(3, 1, 2).unwrap_err().kind, Kind::Conflict(ConflictKind::CutUndone));
        assert_eq!(open(3, 3, 2).unwrap_err().code.name, CUT_RETIRED);
    }

    #[test]
    fn head_uses_its_own_version_and_the_time_floor_compares_recorded_time() {
        let cut = Cut::new([1; 16], 6);
        let history = |floor| History::new(cut, Version(6), Some(floor));
        let opened = history(Timestamp::MIN).open_basis(BasisSelector::Head, &[], |cut| Ok((None, cut))).unwrap();
        assert_eq!(opened.cut(), cut);
        assert_eq!(opened.recorded_time(), None);
        let refused = history(Timestamp(150)).open_basis(BasisSelector::Head, &[], |_| Ok((Some(Timestamp(100)), ())));
        assert_eq!(refused.unwrap_err().code.name, HISTORY_WINDOW);
    }

    #[test]
    fn a_version_bound_advances_through_overlapping_undone_intervals() {
        let restores = [
            RestoreLink { cap: Version(9), cap_time: Some(Timestamp(90)), marker: Version(30), marker_commit: Some(Timestamp(300)) },
            RestoreLink { cap: Version(10), cap_time: Some(Timestamp(100)), marker: Version(20), marker_commit: Some(Timestamp(200)) },
        ];
        let history = History::new(Cut::new([2; 16], 30), Version(33), None);
        assert!(matches!(history.selection(Version(15), &restores), Selection::Undone(link) if link == restores[0]));
        assert!(matches!(history.selection(Version(31), &restores), Selection::Retired));
        assert_eq!(History::first_surviving_version(Version(15), &restores), Version(30));
        assert_eq!(History::first_surviving_version(Version(9), &restores), Version(9));
        assert_eq!(History::first_surviving_version(Version(30), &restores), Version(30));
    }
}
