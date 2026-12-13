//! Passive admission of a basis over one observed history prefix.

use std::future::Future;

use rtdb_value::{
    coord::{Cut, Version},
    error::{Anomaly, BusyKind, CUT_RETIRED, Code, HISTORY_WINDOW, IncorrectKind, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BasisSelector {
    Head,
    Exact(Version),
}

/// An authenticated restore link on the selected database's version line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoreLink {
    pub cap: Version,
    pub cap_time: Option<Timestamp>,
    pub marker: Version,
    /// An in-place Restore frame has a commit instant. A synthetic birth boundary has none.
    pub marker_commit: Option<Timestamp>,
}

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
        &self, selector: BasisSelector, restores: impl IntoIterator<Item = RestoreLink>,
        open: impl FnOnce(Cut) -> Result<(Option<Timestamp>, C)>,
    ) -> Result<OpenedBasis<C>> {
        let cut = self.select_basis(selector, restores)?;
        let (recorded_time, coverage) = open(cut)?;
        self.finish(cut, recorded_time, coverage)
    }

    pub async fn open_basis_async<C, F>(
        &self, selector: BasisSelector, restores: impl IntoIterator<Item = RestoreLink>,
        recorded_data_time: impl FnOnce(Cut) -> F, coverage: C,
    ) -> Result<OpenedBasis<C>>
    where
        F: Future<Output = Result<Option<Timestamp>>> + Send,
    {
        let cut = self.select_basis(selector, restores)?;
        let recorded_time = recorded_data_time(cut).await?;
        self.finish(cut, recorded_time, coverage)
    }

    fn select_basis(&self, selector: BasisSelector, restores: impl IntoIterator<Item = RestoreLink>) -> Result<Cut> {
        let version = match selector {
            BasisSelector::Head => self.head.version(),
            BasisSelector::Exact(version) => version,
        };
        let cut = Cut { version, ..self.head };
        if let Some(link) = restores.into_iter().find(|link| link.cap < version && version < link.marker) {
            return Err(Anomaly::cut_undone(
                cut.database_id(), link.marker.0, link.cap.0, link.cap_time.map(|time| time.0),
            ));
        }
        if version < self.version_floor {
            return Err(Anomaly::from_code(
                Code::new(CUT_RETIRED, Kind::NotFound(NotFoundKind::CutRetired)),
                "The read cut is below the floor in force",
            ).with_context("position", version.0.into()).with_context("floor", self.version_floor.0.into()));
        }
        if version > self.head.version() {
            return Err(basis_ahead());
        }

        Ok(cut)
    }

    fn finish<C>(&self, cut: Cut, recorded_time: Option<Timestamp>, coverage: C) -> Result<OpenedBasis<C>> {
        if let Some(floor) = self.time_floor
            && recorded_time.unwrap_or(Timestamp::MIN) < floor
        {
            return Err(Anomaly::from_code(
                Code::new(HISTORY_WINDOW, Kind::Incorrect(IncorrectKind::Invalid)),
                "The selected cut is before the earliest retained system time",
            ).with_context("earliest-system-time", floor.0.into()));
        }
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
        let recorded_time = if version == head { head_time } else { recorded_data_time(version).await? };
        let mut opened = self.open_basis(BasisSelector::Exact(version), restores.iter().copied(), |_| Ok((recorded_time, coverage)))?;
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

    async fn select_time<F>(
        head: Version, asked: Timestamp, head_time: Option<Timestamp>, restores: &[RestoreLink],
        mut recorded_data_time: impl FnMut(Version) -> F,
    ) -> Result<TimeSelection>
    where
        F: Future<Output = Result<Option<Timestamp>>> + Send,
    {
        let mut high = head;
        let mut low = Version(0);
        for link in restores {
            if link.marker > high { continue; }
            let Some(commit) = link.marker_commit else { continue; };
            if asked >= commit {
                low = link.marker;
                break;
            }
            if asked > link.cap_time.unwrap_or(Timestamp::MIN) {
                return Ok(TimeSelection::Undone(*link));
            }
            high = link.cap;
        }

        if high == head && head_time.is_none_or(|time| asked >= time) {
            return Ok(TimeSelection::Surviving(high));
        }
        while low < high {
            let middle = Version(low.0 + (high.0 - low.0).div_ceil(2));
            if recorded_data_time(middle).await?.is_none_or(|time| time <= asked) {
                low = middle;
            } else {
                high = Version(middle.0 - 1);
            }
        }
        Ok(TimeSelection::Surviving(low))
    }
}

/// A selected version is beyond the observation or has no applied entry there.
pub fn basis_ahead() -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::BasisAhead).code(), "The database does not hold this cut")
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
        let open = |version| history.open_basis(BasisSelector::Exact(Version(version)), [restore], |cut| {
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
        assert_eq!(open(22).unwrap_err().kind, Kind::Busy(BusyKind::BasisAhead));
    }

    #[test]
    fn head_uses_its_own_version_and_the_time_floor_compares_recorded_time() {
        let cut = Cut::new([1; 16], 6);
        let history = |floor| History::new(cut, Version(6), Some(floor));
        let opened = history(Timestamp::MIN).open_basis(BasisSelector::Head, [], |cut| Ok((None, cut))).unwrap();
        assert_eq!(opened.cut(), cut);
        assert_eq!(opened.recorded_time(), None);
        let refused = history(Timestamp(150)).open_basis(BasisSelector::Head, [], |_| Ok((Some(Timestamp(100)), ())));
        assert_eq!(refused.unwrap_err().code.name, HISTORY_WINDOW);
    }
}
