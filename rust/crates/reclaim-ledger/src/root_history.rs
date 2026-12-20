//! Passive fold of committed root observations. A certified replay image without a
//! publication is only a basis. Neither listing it nor staging its upload covers it.

use crate::collection::RegisteredRoot;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Coverage {
    ImportedBirth,
    Log { publication: u64, covered: u64 },
    /// A sealed predecessor or parked head, bound to the digest of its complete root object.
    Seal { object: [u8; 32] },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CoveredRoot {
    pub root: RegisteredRoot,
    pub evidence: Coverage,
}

impl CoveredRoot {
    pub fn valid(self) -> bool {
        match self.evidence {
            Coverage::Log { publication, covered } => self.root.0 < publication && publication < covered,
            Coverage::ImportedBirth => self.root.0 == 0,
            Coverage::Seal { .. } => true,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RootHistory {
    publications: Vec<(u64, RegisteredRoot)>,
    pub(crate) covered: Vec<CoveredRoot>,
}

/// Certified inside the root object. Its own publication is strictly later.
/// Only the newest basis and still-required segment bases cross a clean.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootCheckpoint {
    covered: Vec<CoveredRoot>,
    publication: Option<(u64, RegisteredRoot)>,
}

impl RootCheckpoint {
    pub fn resume(&self, through: u64) -> Result<RootHistory> {
        let mut history = RootHistory::default();
        for &record in &self.covered {
            if !record.valid() || record.root.0 > through || history.covers(record.root)
                || matches!(record.evidence, Coverage::Log { covered, .. } if covered > through)
            {
                return Err(malformed());
            }
            history.observe(record)?;
        }
        if let Some((at, root)) = self.publication {
            if at > through { return Err(malformed()); }
            history.publish(at, root)?;
        }
        Ok(history)
    }
}

impl RootHistory {
    pub fn checkpoint(&self, through: u64, required: &std::collections::BTreeSet<u64>) -> RootCheckpoint {
        let prefix = self.covered.iter().filter(|record| match record.evidence {
            Coverage::Log { covered, .. } => covered <= through,
            Coverage::ImportedBirth | Coverage::Seal { .. } => record.root.0 <= through,
        });
        let covered = Self::retained(prefix, required);
        let publication = self.publications.iter().rev().find(|(at, _)| *at <= through).copied();
        RootCheckpoint { covered, publication }
    }

    /// The same projection serves a frozen cut and an epoch-fenced register.
    /// Installed seals precede hot observations when a takeover supplies both.
    pub(crate) fn retained<'a>(
        records: impl Iterator<Item = &'a CoveredRoot> + Clone, required: &std::collections::BTreeSet<u64>,
    ) -> Vec<CoveredRoot> {
        let latest = records.clone().map(|record| record.root.0).max();
        let mut selected = std::collections::BTreeSet::new();
        records.filter(|record| {
            let at = record.root.0;
            (Some(at) == latest || required.contains(&at)) && selected.insert(at)
        }).copied().collect()
    }

    pub fn imported_birth(catalog: [u8; 32]) -> Self {
        Self {
            publications: Vec::new(),
            covered: vec![CoveredRoot { root: (0, catalog), evidence: Coverage::ImportedBirth }],
        }
    }

    pub fn publish(&mut self, at: u64, root: RegisteredRoot) -> Result<()> {
        if self.publications.last() == Some(&(at, root)) { return Ok(()); }
        if at <= root.0 || self.publications.last().is_some_and(|(previous, _)| at <= *previous) {
            return Err(malformed());
        }
        self.publications.push((at, root));
        Ok(())
    }

    /// The reference identifies the exact committed record. A repeated observation
    /// keeps the first evidence, even across a later publication of the same image.
    pub fn cover(&mut self, at: u64, publication: u64, root: RegisteredRoot) -> Result<()> {
        let record = CoveredRoot { root, evidence: Coverage::Log { publication, covered: at } };
        if !record.valid() || self.publications.last() != Some(&(publication, root)) {
            return Err(malformed());
        }
        self.observe(record)
    }

    pub(crate) fn observe(&mut self, record: CoveredRoot) -> Result<()> {
        if let Some(old) = self.covered.iter().find(|old| old.root.0 == record.root.0) {
            if old.root != record.root && !matches!((old.evidence, record.evidence),
                (Coverage::Seal { .. }, Coverage::Log { .. }))
            {
                return Err(malformed());
            }
        } else {
            self.covered.push(record);
        }
        Ok(())
    }

    pub fn observe_seal(&mut self, root: RegisteredRoot, seal: &logkeeper_contract::Checkpoint) -> Result<()> {
        if root.0 != seal.through.0 { return Err(malformed()); }
        self.resume_seal(root, seal.root);
        Ok(())
    }

    /// Only for an installed predecessor, never a proposed writerless upload.
    /// A wake may have replayed the racing suffix before it opens the predecessor.
    pub(crate) fn resume_seal(&mut self, root: RegisteredRoot, object: [u8; 32]) {
        self.covered.retain(|old| old.root.0 != root.0);
        self.covered.push(CoveredRoot { root, evidence: Coverage::Seal { object } });
    }

    /// Includes checkpointed winners whose publication frames are below the replay opening.
    pub fn newest_covered(&self, through: Option<u64>) -> Option<RegisteredRoot> {
        self.covered.iter().map(|record| record.root)
            .filter(|root| through.is_none_or(|limit| root.0 <= limit))
            .max_by_key(|root| root.0)
    }

    pub fn covers(&self, root: RegisteredRoot) -> bool {
        self.covered.iter().any(|record| record.root == root)
    }

    pub fn trim(&mut self, floor: u64) {
        let last = self.publications.last().copied();
        self.publications.retain(|entry| Some(*entry) == last || entry.0 >= floor);
        let latest = self.covered.iter().map(|record| record.root).max();
        self.covered.retain(|record| Some(record.root) == latest || record.root.0 >= floor.saturating_sub(1));
    }
}

fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::ROOT_REGISTRY, "Coverage does not name one preceding root publication")
}

#[cfg(test)]
mod tests {
    use super::*;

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
        history.resume_seal(winner, [3; 32]);
        history.cover(13, 10, rival).unwrap();
        assert!(history.covers(winner));
        assert!(!history.covers(rival));
        assert_eq!(history.checkpoint(13, &Default::default()).resume(13).unwrap(), history);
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
