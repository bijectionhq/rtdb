//! Passive admission of a basis over one observed history prefix.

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
        let version = match selector {
            BasisSelector::Head => self.head.version(),
            BasisSelector::Exact(version) => version,
        };
        if version < self.version_floor {
            return Err(Anomaly::from_code(
                Code::new(CUT_RETIRED, Kind::NotFound(NotFoundKind::CutRetired)),
                "The read cut is below the floor in force",
            ).with_context("position", version.0.into()).with_context("floor", self.version_floor.0.into()));
        }
        let cut = Cut { version, ..self.head };
        if let Some(link) = restores.into_iter().find(|link| link.cap < version && version < link.marker) {
            return Err(Anomaly::cut_undone(
                cut.database_id(), link.marker.0, link.cap.0, link.cap_time.map(|time| time.0),
            ));
        }
        if version > self.head.version() {
            return Err(basis_ahead());
        }

        let (recorded_time, coverage) = open(cut)?;
        if let Some(floor) = self.time_floor
            && recorded_time.unwrap_or(Timestamp::MIN) < floor
        {
            return Err(Anomaly::from_code(
                Code::new(HISTORY_WINDOW, Kind::Incorrect(IncorrectKind::Invalid)),
                "The selected cut is before the earliest retained system time",
            ).with_context("earliest-system-time", floor.0.into()));
        }
        Ok(OpenedBasis { cut, recorded_time, coverage })
    }
}

/// A selected version is beyond the observation or has no applied entry there.
pub fn basis_ahead() -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::BasisAhead).code(), "The database does not hold this cut")
}

impl<C> OpenedBasis<C> {
    pub fn cut(&self) -> Cut { self.cut }

    pub fn recorded_time(&self) -> Option<Timestamp> { self.recorded_time }

    pub fn into_coverage(self) -> C { self.coverage }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::ConflictKind;

    #[test]
    fn exact_basis_preserves_both_restore_endpoints_and_refuses_the_interior() {
        let history = History::new(Cut::new([2; 16], 21), Version(10), Some(Timestamp(100)));
        let restore = RestoreLink { cap: Version(10), cap_time: Some(Timestamp(100)), marker: Version(20) };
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
