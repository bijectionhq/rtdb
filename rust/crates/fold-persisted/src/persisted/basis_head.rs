//! What a read can observe about the applied and recorded head.
//! The journal retains the complete recorded cut for replay.

#![allow(unexpected_cfgs)]

use rtdb_log::scoped_head::RecordedCut;
use rtdb_value::{coord::Version, timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum BasisHead {
    Applied(Version),
    Recorded { version: Version, time: Option<Timestamp> },
}

#[cfg(verus_keep_ghost)]
verus! {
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

impl BasisHead {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.position()))]
    pub(crate) fn version(self) -> Version {
        match self {
            Self::Applied(version) | Self::Recorded { version, .. } => version,
        }
    }

    /// The old record survives replacement of the physical image, but
    /// cannot speak for even a single later control position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if next.0 > self.position().0 { Self::Applied(next) } else { self },
    ))]
    pub(crate) fn advance(self, next: Version) -> Self {
        if next.0 > self.version().0 { Self::Applied(next) } else { self }
    }

    /// Never label an already newer head with an older register's answer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
