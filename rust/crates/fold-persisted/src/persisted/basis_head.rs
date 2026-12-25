//! What a read can observe about the applied and recorded head.
//! The journal retains the complete recorded cut for replay.

#![allow(unexpected_cfgs)]

use rtdb_log::scoped_head::RecordedCut;
use rtdb_value::{coord::Version, timestamp::Timestamp};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum BasisHead {
    Applied(Version),
    Recorded { version: Version, time: Option<Timestamp> },
}

/// What knows the time of a version at or above the newest batch of a head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
// lean-link: batch_clock
pub(crate) enum TrailingTime {
    /// The newest restore at or below the version: it carries the time of its cut.
    Restore,
    /// The head's own newest batch.
    Head,
    /// Only the batch index, which knows the time of the cut that the head's history starts from.
    Index,
}

/// The head's own time counts only where no restore took its batch back and it is not the batch of a root that a fork reads
/// only up to an earlier cut. `committed_before` says that the batch was committed before the restore.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out == trailing(newest.0, match marker { Some(at) => Some(at.0), None => None }, committed_before, below_root),
))]
pub(crate) fn trailing_time(
    newest: Version, marker: Option<Version>, committed_before: bool, below_root: bool,
) -> TrailingTime {
    if let Some(at) = marker {
        if at.0 >= newest.0 || committed_before { return TrailingTime::Restore; }
    }
    if below_root { TrailingTime::Index } else { TrailingTime::Head }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// Lean `System.Compose.WriterClock.trailing`.
    // lean-link: batch_clock = RTDB.System.Compose.WriterClock.trailing
    pub(crate) open spec fn trailing(
        newest: u64, marker: Option<u64>, committed_before: bool, below_root: bool,
    ) -> TrailingTime {
        match marker {
            Some(at) => if newest <= at || committed_before { TrailingTime::Restore }
                else if below_root { TrailingTime::Index }
                else { TrailingTime::Head },
            None => if !below_root { TrailingTime::Head } else { TrailingTime::Index },
        }
    }

    impl BasisHead {
        pub(crate) open spec fn position(self) -> Version {
            match self {
                Self::Applied(v) | Self::Recorded { version: v, .. } => v,
            }
        }

        pub(crate) open spec fn observed(self, at: Version) -> Option<Option<Timestamp>> {
            match self {
                Self::Recorded { version, time } if version == at => Some(time),
                _ => None,
            }
        }
    }

    pub(crate) open spec fn applied(version: Version, cut: Option<RecordedCut>) -> BasisHead {
        match cut {
            None => BasisHead::Applied(version),
            Some(c) => BasisHead::Recorded {
                version,
                time: match c.time_micros { Some(t) => Some(Timestamp(t)), None => None },
            },
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl BasisHead {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.position()))]
    pub(crate) fn version(self) -> Version {
        match self {
            Self::Applied(version) | Self::Recorded { version, .. } => version,
        }
    }

    /// The old record survives replacement of the physical image, but
    /// cannot speak for even a single later control position.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == if next.0 > self.position().0 { Self::Applied(next) } else { self },
    ))]
    pub(crate) fn advance(self, next: Version) -> Self {
        if next.0 > self.version().0 { Self::Applied(next) } else { self }
    }

    /// Never label an already newer head with an older register's answer.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == if at.0 < self.position().0 { None } else { Some(applied(at, cut)) },
    ))]
    pub(crate) fn capture(self, at: Version, cut: Option<RecordedCut>) -> Option<Self> {
        if at.0 < self.version().0 { return None; }
        Some(match cut {
            None => Self::Applied(at),
            Some(recorded) => Self::Recorded {
                version: at,
                time: match recorded.time_micros { Some(t) => Some(Timestamp(t)), None => None },
            },
        })
    }

    /// An explicit missing timestamp is a complete answer. Only a miss at
    /// both sources permits the caller to consult the retained batch index.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == match self.observed(at) {
            Some(t) => Some(t),
            None => match inherited {
                Some((v, t)) if v == at => Some(t),
                _ => None,
            },
        },
    ))]
    pub(crate) fn lookup(
        self, at: Version, inherited: Option<(Version, Option<Timestamp>)>,
    ) -> Option<Option<Timestamp>> {
        if let Self::Recorded { version, time } = self {
            if version.0 == at.0 { return Some(time); }
        }
        if let Some((version, time)) = inherited {
            if version.0 == at.0 { return Some(time); }
        }
        None
    }
}

/// A head's applied basis beside the row cut of the metadata it reads. The basis never names a position below the row
/// cut, so a capture accepted at the journal's position holds neither an applied position nor a row cut beyond it.
/// The head replaces its metadata only through [`AppliedBasis::rebased`], which carries the basis onto the new row cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(crate) struct AppliedBasis {
    row: Version,
    basis: BasisHead,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl AppliedBasis {
        pub(crate) closed spec fn row(self) -> Version { self.row }

        pub(crate) closed spec fn basis(self) -> BasisHead { self.basis }

        #[verifier::type_invariant]
        closed spec fn covers_row(self) -> bool {
            self.row.0 <= self.basis.position().0
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl AppliedBasis {
    /// The basis of a head built from its metadata alone: it has applied exactly its row cut.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.row() == row && out.basis() == BasisHead::Applied(row),
    ))]
    pub(crate) fn at_row(row: Version) -> Self {
        Self { row, basis: BasisHead::Applied(row) }
    }

    /// This basis carried onto metadata whose row cut is `row`: a newer row cut invalidates the recorded answer.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.row() == row,
        out.basis() == if row.0 > self.basis().position().0 { BasisHead::Applied(row) } else { self.basis() },
    ))]
    pub(crate) fn rebased(self, row: Version) -> Self {
        Self { row, basis: self.basis.advance(row) }
    }

    /// This basis having applied control records through `next`, over the same row cut.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.row() == self.row(),
        out.basis() == if next.0 > self.basis().position().0 { BasisHead::Applied(next) } else { self.basis() },
    ))]
    pub(crate) fn advanced(self, next: Version) -> Self {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(&self); }
        Self { row: self.row, basis: self.basis.advance(next) }
    }

    /// The journal's answer captured at its own position `at`, refused when the head has already applied beyond it.
    /// The row cut needs no check of its own: it lies at or below the applied position.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        (out is None) == (at.0 < self.basis().position().0),
        out matches Some(o) ==> o.row() == self.row() && o.basis() == applied(at, cut) && self.row().0 <= at.0,
    ))]
    pub(crate) fn capture(self, at: Version, cut: Option<RecordedCut>) -> Option<Self> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(&self); }
        let basis = self.basis.capture(at, cut)?;
        Some(Self { row: self.row, basis })
    }

    /// The applied basis a read observes, never below the row cut.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == self.basis(), self.row().0 <= out.position().0,
    ))]
    pub(crate) fn head(self) -> BasisHead {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(&self); }
        self.basis
    }

    /// The row cut of the metadata this basis was carried onto.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.row()))]
    pub(crate) fn row_cut(self) -> Version { self.row }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absence_at_the_recorded_cut_precedes_the_inherited_answer_and_survives_only_its_version() {
        let v = Version(7);
        let older = Version(6);
        let later = Version(8);
        let inherited = Some((v, Some(Timestamp(42))));
        let plain = BasisHead::Applied(v);
        let recorded = plain.capture(v, Some(RecordedCut::default())).unwrap();
        assert_eq!(plain.lookup(v, inherited), Some(Some(Timestamp(42))));
        assert_eq!(recorded.lookup(v, inherited), Some(None));
        assert_eq!(recorded.lookup(older, inherited), None);
        assert_eq!(recorded.advance(older).advance(v), recorded);
        assert_eq!(recorded.advance(later), BasisHead::Applied(later));
        assert_eq!(recorded.capture(older, Some(RecordedCut::default())), None);
        assert_eq!(recorded.capture(v, None), Some(plain));
        let left = RecordedCut::parked(Some(i64::MIN), [0; 32]);
        let right = RecordedCut::parked(Some(i64::MIN), [1; 32]);
        assert_eq!(plain.capture(later, Some(left)), recorded.capture(later, Some(right)));
        assert_eq!(plain.capture(later, Some(left)).unwrap().lookup(later, None), Some(Some(Timestamp(i64::MIN))));
    }
}
