//! The newest restore of a database, as its standing names it.
//!
//! The frame in the log decides a restore. This record is the projection of that frame which the cell reads while no writer
//! runs, so it is written only after the frame has committed, and a committed frame outranks a given-up retry.
use rtdb_log::errors::HEAD_DAMAGED;
use rtdb_storage_encoding::coord::TerminalCut;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[path = "last_restore_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod last_restore_step;
use last_restore_step::{self as step, GiveUp, Projection};

/// A restore whose frame the log holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommittedRestore {
    /// The digest of the retry key that ordered it.
    pub retry: [u8; 32],
    /// The cut that the database went back to, on its version line.
    pub target: TerminalCut,
    /// The end of the log that the restore undid back to `target`.
    pub source_through: u64,
    /// The log position of the restore frame.
    pub frame: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LastRestore {
    pub committed: Option<CommittedRestore>,
    /// The last retry that was given up before it committed.
    pub given_up: Option<[u8; 32]>,
}

impl LastRestore {
    /// The record after `restore` committed, or `None` where it names that restore or a later one.
    pub(super) fn projected(&self, restore: CommittedRestore, ended: bool) -> Result<Option<Self>> {
        let held = self.committed.map(|held| held.frame);
        match step::project(held, self.committed == Some(restore), restore.source_through, restore.frame, ended) {
            Projection::Stands => Ok(None),
            Projection::Damaged => Err(Anomaly::from_code(HEAD_DAMAGED, "The restore contradicts the log or the restore on record")),
            Projection::Ended => Err(Anomaly::gone("The database ended before its restore was recorded")),
            Projection::Open => Ok(Some(Self {
                committed: Some(restore),
                given_up: step::surviving_mark(self.given_up, self.given_up == Some(restore.retry)),
            })),
        }
    }

    /// The record with `retry` given up, or `None` where it is.
    pub(super) fn without(&self, retry: [u8; 32], ended: bool) -> Result<Option<Self>> {
        let committed = self.committed.is_some_and(|held| held.retry == retry);
        match step::give_up(self.given_up == Some(retry), committed, ended) {
            GiveUp::Stands => Ok(None),
            GiveUp::Refused => Err(Anomaly::from_code(crate::standing::errors::STANDING_STATE, "The restore committed or its database ended")),
            GiveUp::Record => Ok(Some(Self { given_up: Some(retry), ..*self })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn restore(retry: u8, frame: u64) -> CommittedRestore {
        CommittedRestore {
            retry: [retry; 32], target: TerminalCut { position: 3, time_micros: Some(5) }, source_through: frame - 1, frame,
        }
    }

    #[test]
    fn only_a_later_restore_replaces_the_one_on_record() {
        let first = LastRestore::default().projected(restore(1, 9), false).unwrap().unwrap();
        assert_eq!(first.projected(restore(1, 9), true).unwrap(), None);
        assert_eq!(first.projected(restore(2, 7), false).unwrap(), None);
        assert!(first.projected(restore(2, 9), false).is_err());
        assert!(first.projected(CommittedRestore { source_through: 12, ..restore(2, 12) }, false).is_err());
        assert!(first.projected(restore(2, 12), true).is_err());
        assert_eq!(first.projected(restore(2, 12), false).unwrap().unwrap().committed, Some(restore(2, 12)));
    }

    #[test]
    fn a_committed_restore_is_never_given_up_and_outranks_the_mark() {
        let given_up = LastRestore::default().without([1; 32], false).unwrap().unwrap();
        assert_eq!(given_up.without([1; 32], false).unwrap(), None);
        let other = given_up.projected(restore(2, 9), false).unwrap().unwrap();
        assert_eq!(other.given_up, Some([1; 32]));
        assert!(other.without([2; 32], false).is_err());
        assert_eq!(other.projected(restore(1, 12), false).unwrap().unwrap().given_up, None);
    }
}
