//! Sets of builds, named by the full commit each was compiled from.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::names::syntax::{is_full_commit, revision_set_admits};
pub use crate::names::syntax::MAX_REVISIONS;

/// One to [`MAX_REVISIONS`] full lowercase commits, without order or repetition.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeSet<String>", into = "BTreeSet<String>")]
pub struct RevisionSet(BTreeSet<String>);

impl RevisionSet {
    pub fn new(revisions: impl IntoIterator<Item = String>) -> Option<Self> {
        let revisions: BTreeSet<_> = revisions.into_iter().collect();
        let checked = revisions.iter().take(MAX_REVISIONS).take_while(|revision| is_full_commit(revision)).count();
        revision_set_admits(revisions.len(), checked).then_some(Self(revisions))
    }

    /// Whether the commit compiled into a process is listed. A build that states none is never listed.
    pub fn contains(&self, revision: &str) -> bool {
        self.0.contains(revision)
    }

    /// The commits in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(String::as_str)
    }
}

impl TryFrom<BTreeSet<String>> for RevisionSet {
    type Error = &'static str;

    fn try_from(revisions: BTreeSet<String>) -> Result<Self, Self::Error> {
        Self::new(revisions).ok_or("A revision set holds one to eight full lowercase commits")
    }
}

impl From<RevisionSet> for BTreeSet<String> {
    fn from(set: RevisionSet) -> Self {
        set.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_set_is_bounded_and_holds_only_full_commits() {
        let commits = |count: usize| (0..count).map(|index| format!("{index:040x}"));
        assert!(RevisionSet::new(commits(MAX_REVISIONS)).is_some());
        let full = RevisionSet::new(commits(MAX_REVISIONS).chain(commits(MAX_REVISIONS))).unwrap();
        assert_eq!(full.iter().count(), MAX_REVISIONS);
        assert!(full.contains(&format!("{:040x}", MAX_REVISIONS - 1)));
        assert!(!full.contains(&format!("{MAX_REVISIONS:040x}")));
        assert!(RevisionSet::new(commits(MAX_REVISIONS - 1).chain(["f".repeat(39)])).is_none());
        assert!(RevisionSet::new(commits(MAX_REVISIONS + 1)).is_none());
        assert!(RevisionSet::new(commits(0)).is_none());
        for malformed in [String::new(), "a".repeat(39), "A".repeat(40), "g".repeat(40)] {
            assert!(RevisionSet::new([malformed]).is_none());
        }
        let set = RevisionSet::new(["b".repeat(40), "a".repeat(40), "b".repeat(40)]).unwrap();
        assert_eq!(set.iter().collect::<Vec<_>>(), ["a".repeat(40), "b".repeat(40)]);
        assert!(!set.contains(""));
        assert!(!set.contains(&"a".repeat(12)));
        assert!(serde_json::from_str::<RevisionSet>("[]").is_err());
    }
}
