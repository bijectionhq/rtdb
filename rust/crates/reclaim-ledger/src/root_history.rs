//! Passive fold of committed root observations. A certified replay image without a
//! publication is only a basis. Neither listing it nor staging its upload covers it.

use coverage::{CoveredRoot, RegisteredRoot};
use rtdb_value::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod coverage;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod projection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod search;
pub use coverage::{RootCheckpoint, RootHistory};

impl RootCheckpoint {
    pub fn resume(&self, through: u64) -> Result<RootHistory> {
        self.open(through).ok_or_else(malformed)
    }
}

impl RootHistory {
    pub fn publish(&mut self, at: u64, root: RegisteredRoot) -> Result<()> {
        publication::record(&mut self.publications, (at, root)).then_some(()).ok_or_else(malformed)
    }

    /// The reference identifies the exact committed record. A repeated observation
    /// keeps the first evidence, even across a later publication of the same image.
    pub fn cover(&mut self, at: u64, publication: u64, root: RegisteredRoot) -> Result<()> {
        coverage::cover(&mut self.covered, &self.publications, at, publication, root)
            .then_some(()).ok_or_else(malformed)
    }

    pub fn observe_seal(&mut self, database: uuid::Uuid, root: RegisteredRoot, installed: &rtdb_log::DurableRoot) -> Result<()> {
        self.resume_seal(sealed_root(database, root, installed)?);
        Ok(())
    }

    /// Includes checkpointed winners whose publication frames are below the replay opening.
    pub fn newest_covered(&self, through: Option<u64>) -> Option<RegisteredRoot> {
        coverage::newest_within(&self.covered, through)
    }

    pub fn covers(&self, root: RegisteredRoot) -> bool {
        coverage::contains(&self.covered, root)
    }

    pub fn trim(&mut self, floor: u64) {
        publication::trim(&mut self.publications, floor);
        coverage::trim(&mut self.covered, floor);
    }
}

pub(crate) fn sealed_root(database: uuid::Uuid, root: RegisteredRoot, installed: &rtdb_log::DurableRoot) -> Result<CoveredRoot> {
    CoveredRoot::from_installed(database.as_u128(), root, installed).ok_or_else(|| {
        Anomaly::from_code(crate::errors::ROOT_REGISTRY, "The checkpoint must name a root at this database and physical cut")
    })
}

fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::ROOT_REGISTRY, "Coverage does not name one preceding root publication")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collection::WriterRoots;
    use super::coverage::Coverage;
    use std::collections::BTreeSet;

    #[test]
    fn an_import_has_one_birth_and_staging_preserves_the_applied_cut() {
        let history = RootHistory::imported_birth([7; 32]);
        assert!(history.publications.is_empty());
        assert_eq!(history.winners(), &[CoveredRoot { root: (0, [7; 32]), evidence: Coverage::ImportedBirth }]);
        let opening = || WriterRoots::opened(&history, Some((0, [7; 32])), 5, 0, None);
        assert_eq!(coverage::stage_root((5, [3u8; 32]), 5), Some((5, [3; 32])));
        assert!(opening().staging((5, [3; 32])).is_ok());
        assert!(opening().staging((6, [3; 32])).is_err());
        assert!(!history.covers((5, [3; 32])));
    }

    #[test]
    fn a_frozen_seal_requires_an_object_and_a_successor_position() {
        let resume = |at, object| RootCheckpoint {
            covered: vec![CoveredRoot { root: (at, [0; 32]), evidence: Coverage::Seal { object } }],
            publication: None,
        }.resume(u64::MAX);
        assert!(resume(7, coverage::NO_ROOT).is_err());
        assert!(resume(u64::MAX, [3; 32]).is_err());
        assert!(resume(u64::MAX - 1, [3; 32]).unwrap().covers((u64::MAX - 1, [0; 32])));
    }

    #[test]
    fn sparse_and_full_cuts_agree_across_late_coverage_and_replacement() {
        let mut history = RootHistory::default();
        for (at, publication) in [(7, 8), (1, 10), (4, 12), (15, 16)] {
            let root = (at, [5; 32]);
            history.publish(publication, root).unwrap();
            history.cover(publication + 1, publication, root).unwrap();
        }
        for through in [0, 7, 8, 9, 10, 11, 12, 13, 16, 17] {
            for required in [
                BTreeSet::new(), BTreeSet::from([1]), BTreeSet::from([7]),
                BTreeSet::from([0, 4]), BTreeSet::from([1, 4, 7, 15, u64::MAX]),
            ] {
                let full = history.covered.iter().filter(|record| {
                    matches!(record.evidence, Coverage::Log { covered, .. } if covered <= through)
                });
                let checkpoint = history.checkpoint(through, &required);
                let latest = full.clone().map(|record| record.root.0).max();
                let expected = full.filter(|record| {
                    Some(record.root.0) == latest || required.contains(&record.root.0)
                }).copied().collect::<Vec<_>>();
                assert_eq!(checkpoint.covered, expected);
                let resumed = checkpoint.resume(through).unwrap();
                assert_eq!(resumed.checkpoint(through, &required), checkpoint);
                for keep in [BTreeSet::new(), BTreeSet::from([1]), BTreeSet::from([4, 7])] {
                    if keep.is_subset(&required) {
                        assert_eq!(resumed.checkpoint(through, &keep), history.checkpoint(through, &keep));
                    }
                }
            }
        }
        let required = BTreeSet::from([1]);
        let landed = history.checkpoint(16, &required);
        let mut replacement = landed.resume(16).unwrap();
        assert!(!replacement.covers((15, [5; 32])));
        assert!(replacement.cover(17, 16, (7, [5; 32])).is_err());
        replacement.cover(17, 16, (15, [5; 32])).unwrap();
        assert_eq!(replacement.checkpoint(17, &required), history.checkpoint(17, &required));
        replacement.trim(16);
        assert_eq!(replacement.newest_covered(Some(14)), None);
        assert!(replacement.covers((15, [5; 32])));
    }

    #[test]
    fn a_wider_request_can_distinguish_equal_checkpoints() {
        let pair = |catalog| {
            let mut history = RootHistory::default();
            for (at, digest) in [(1, catalog), (4, 0)] {
                let root = (at, [digest; 32]);
                history.publish(at + 1, root).unwrap();
                history.cover(at + 2, at + 1, root).unwrap();
            }
            (history.checkpoint(6, &BTreeSet::new()), history.checkpoint(6, &BTreeSet::from([1])))
        };
        let (a, ax) = pair(2);
        let (b, bx) = pair(3);
        assert_eq!(a, b);
        assert_eq!(ax.publication, bx.publication);
        assert_ne!(ax.covered, bx.covered);
        assert!(ax.resume(6).unwrap().covers((1, [2; 32])));
        assert!(bx.resume(6).unwrap().covers((1, [3; 32])));
        assert_eq!(a.resume(6).unwrap().checkpoint(6, &BTreeSet::from([1])), a);
    }

    #[test]
    fn trim_keeps_the_publication_needed_by_an_opening_before_a_later_publish() {
        let old = (1, [1; 32]);
        let pending = (5, [2; 32]);
        let later = (8, [3; 32]);
        let mut history = RootHistory::default();
        history.publish(3, old).unwrap();
        history.cover(4, 3, old).unwrap();
        history.publish(6, pending).unwrap();
        history.cover(7, 6, pending).unwrap();
        history.publish(10, later).unwrap();
        history.cover(11, 10, later).unwrap();
        let original = history.clone();
        let required = BTreeSet::new();
        history.trim(7);
        assert_eq!(history.publications, [(6, pending), (10, later)]);
        for through in 6..=11 {
            assert_eq!(history.checkpoint(through, &required).publication,
                original.checkpoint(through, &required).publication);
        }
        let mut reopened = history.checkpoint(6, &required).resume(6).unwrap();
        assert!(reopened.cover(7, 6, later).is_err());
        reopened.cover(7, 6, pending).unwrap();
        assert!(reopened.covers(pending));
        reopened.publish(10, later).unwrap();
        reopened.cover(11, 10, later).unwrap();
        assert_eq!(reopened.checkpoint(11, &required), original.checkpoint(11, &required));
        history.trim(10);
        assert_eq!(history.publications, [(6, pending), (10, later)]);
        history.trim(11);
        assert_eq!(history.publications, [(10, later)]);
        history.trim(u64::MAX);
        assert_eq!(history.publications, [(10, later)]);
    }

    #[test]
    fn a_checkpoint_cannot_supply_a_publication_at_or_before_its_catalog_cut() {
        let through = u64::MAX;
        let mut checkpoint = RootCheckpoint::default();
        assert!(checkpoint.resume(through).is_ok());
        checkpoint.publication = Some((through, (through, [1; 32])));
        assert!(checkpoint.resume(through).is_err());
        checkpoint.publication = Some((through, (through - 1, [1; 32])));
        assert!(checkpoint.resume(through - 1).is_err());
        let mut replay = checkpoint.resume(through).unwrap();
        assert!(replay.publish(through, (through - 1, [1; 32])).is_ok());
        assert!(replay.publish(through, (through - 1, [2; 32])).is_err());
        replay.trim(0);
        assert_eq!(replay.checkpoint(through, &BTreeSet::new()), checkpoint);
    }

    #[test]
    fn replay_at_publication_cannot_borrow_the_next_coverage_record() {
        let root = (24, [7; 32]);
        let mut history = RootHistory::default();
        history.publish(27, root).unwrap();
        history.cover(28, 27, root).unwrap();
        let required = BTreeSet::from([24]);
        let before = history.checkpoint(27, &required);
        let after = history.checkpoint(28, &required);
        assert_eq!(history.newest_covered(Some(24)), Some(root));
        assert!(after.resume(27).is_err());
        let mut interrupted = before.resume(27).unwrap();
        assert!(!interrupted.covers(root));
        assert!(interrupted.cover(28, 27, (24, [8; 32])).is_err());
        interrupted.cover(28, 27, root).unwrap();
        assert_eq!(interrupted.checkpoint(28, &required), after);
    }

    #[test]
    fn an_installed_seal_cannot_hide_a_second_checkpoint_winner() {
        let mut history = RootHistory::default();
        history.resume_seal(CoveredRoot { root: (4, [1; 32]), evidence: Coverage::Seal { object: [3; 32] } });
        let mut checkpoint = history.checkpoint(8, &BTreeSet::new());
        checkpoint.covered.push(CoveredRoot {
            root: (4, [2; 32]), evidence: Coverage::Log { publication: 6, covered: 7 },
        });
        assert!(checkpoint.resume(8).is_err());
        history.resume_seal(CoveredRoot { root: (1, [1; 32]), evidence: Coverage::Seal { object: [4; 32] } });
        let mut reversed = history.checkpoint(8, &BTreeSet::from([1]));
        reversed.covered.reverse();
        assert!(reversed.resume(8).is_err());
    }

    #[test]
    fn coverage_exact_and_absorbed_across_republication() {
        let root = (7, [1; 32]);
        let mut history = RootHistory::default();
        assert!(history.cover(12, 10, root).is_err());
        history.publish(10, root).unwrap();
        history.publish(10, root).unwrap();
        assert_eq!(history.publications, [(10, root)]);
        assert!(history.publish(10, (7, [2; 32])).is_err());
        assert!(history.cover(10, 10, root).is_err());
        assert!(history.cover(12, 9, root).is_err());
        assert!(history.cover(12, 10, (7, [2; 32])).is_err());
        assert!(!history.covers(root));
        history.cover(12, 10, root).unwrap();
        let original = history.clone();
        history.cover(13, 10, root).unwrap();
        assert_eq!(history, original);
        history.publish(14, root).unwrap();
        assert!(history.covers(root));
        assert!(history.cover(15, 10, root).is_err());
        history.cover(15, 14, root).unwrap();
        assert_eq!(history.covered, original.covered);
    }

    #[test]
    fn waking_after_catch_up_restores_the_installed_predecessor() {
        let winner = (7, [1; 32]);
        let rival = (7, [2; 32]);
        let mut history = RootHistory::default();
        history.publish(10, rival).unwrap();
        history.cover(12, 10, rival).unwrap();
        history.resume_seal(CoveredRoot { root: winner, evidence: Coverage::Seal { object: [3; 32] } });
        history.cover(13, 10, rival).unwrap();
        assert!(history.covers(winner));
        assert!(!history.covers(rival));
        assert_eq!(history.checkpoint(13, &Default::default()).resume(13).unwrap(), history);
    }

    #[test]
    fn installing_an_interior_winner_preserves_both_neighbors_and_suppresses_the_racing_log() {
        let left = (1, [1; 32]);
        let rival = (4, [2; 32]);
        let winner = (4, [3; 32]);
        let right = (7, [4; 32]);
        let object = [5; 32];
        let required = BTreeSet::from([1, 4]);
        let mut history = RootHistory::imported_birth([0; 32]);
        for (root, publication) in [(right, 8), (left, 10)] {
            history.publish(publication, root).unwrap();
            history.cover(publication + 1, publication, root).unwrap();
        }
        history.publish(12, rival).unwrap();
        history.cover(13, 12, rival).unwrap();
        assert_eq!(history.newest_covered(Some(4)), Some(rival));
        let mut resumed = history.checkpoint(12, &required).resume(12).unwrap();
        assert_eq!(resumed.newest_covered(Some(4)), Some(left));
        resumed.cover(13, 12, rival).unwrap();
        resumed.resume_seal(CoveredRoot { root: winner, evidence: Coverage::Seal { object } });
        resumed.cover(13, 12, rival).unwrap();
        assert!(!resumed.covers(rival));
        assert_eq!(resumed.newest_covered(Some(4)), Some(winner));
        assert_eq!(resumed.covered, [
            CoveredRoot { root: left, evidence: Coverage::Log { publication: 10, covered: 11 } },
            CoveredRoot { root: winner, evidence: Coverage::Seal { object } },
            CoveredRoot { root: right, evidence: Coverage::Log { publication: 8, covered: 9 } },
        ]);
        let mut restarted = resumed.checkpoint(13, &required).resume(13).unwrap();
        assert_eq!(restarted, resumed);
        restarted.trim(5);
        assert_eq!(restarted.covered, resumed.covered[1..]);
        restarted.trim(u64::MAX);
        assert_eq!(restarted.covered, resumed.covered[2..]);
        assert_eq!(restarted.newest_covered(None), Some(right));
    }

    #[test]
    fn projection_checkpoint_keeps_the_pending_reference_and_exact_replay_bases() {
        let mut history = RootHistory::default();
        let required = std::collections::BTreeSet::from([1]);
        for cut in [1, 4, 7] {
            let root = (cut, [cut as u8; 32]);
            history.publish(cut + 1, root).unwrap();
            history.cover(cut + 2, cut + 1, root).unwrap();
        }
        let newest = (10, [10; 32]);
        history.publish(11, newest).unwrap();
        let checkpoint = history.checkpoint(12, &required);
        assert!(checkpoint.resume(10).is_err());
        let mut restarted = checkpoint.resume(12).unwrap();
        assert_eq!(restarted.newest_covered(None), Some((7, [7; 32])));
        assert_eq!(restarted.newest_covered(Some(6)), Some((1, [1; 32])));
        assert!(restarted.covers((1, [1; 32])));
        assert!(!restarted.covers((4, [4; 32])));
        assert!(restarted.covers((7, [7; 32])));
        assert!(!restarted.covers(newest));
        restarted.cover(13, 11, newest).unwrap();
        history.cover(13, 11, newest).unwrap();
        assert_eq!(restarted.checkpoint(13, &required), history.checkpoint(13, &required));
    }
}
