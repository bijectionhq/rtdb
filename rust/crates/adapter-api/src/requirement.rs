//! What a client requires of the process that answers its Data call, carried as names in request metadata.

use std::{collections::BTreeSet, fmt};

/// The metadata that lists the required names, separated by commas and possibly repeated.
pub const REQUIRE_HEADER: &str = "x-rtdb-require";
/// The feature a Store advertises when it judges [`ServedRevisions`] in the process that answers.
pub const SERVED_REVISION_FEATURE: &str = "admission.served-revision";
/// The most commits one requirement accepts, enough for an upgrade that overlaps a rollback.
pub const MAX_SERVED_REVISIONS: usize = 8;

const REVISION_DIGITS: usize = 40;

/// The RTDB commits a client accepts, an unordered set: an upgrade lists both of its builds.
///
/// It travels as one name, `admission.served-revision=<commit>|<commit>`, so a Store that does not judge it refuses
/// the whole name as an unknown feature.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServedRevisions(BTreeSet<String>);

impl ServedRevisions {
    /// `None` unless `revisions` holds one to [`MAX_SERVED_REVISIONS`] full lowercase commits.
    pub fn new(revisions: impl IntoIterator<Item = String>) -> Option<Self> {
        let revisions: BTreeSet<_> = revisions.into_iter().collect();
        let full = |revision: &String| revision.len() == REVISION_DIGITS
            && revision.bytes().all(|digit| matches!(digit, b'0'..=b'9' | b'a'..=b'f'));
        ((1..=MAX_SERVED_REVISIONS).contains(&revisions.len()) && revisions.iter().all(full)).then_some(Self(revisions))
    }

    /// Whether the commit compiled into a process is accepted. A build that states none is never accepted.
    pub fn accepts(&self, served: &str) -> bool {
        self.0.contains(served)
    }
}

impl fmt::Display for ServedRevisions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{SERVED_REVISION_FEATURE}=")?;
        for (index, revision) in self.0.iter().enumerate() {
            write!(formatter, "{}{revision}", if index == 0 { "" } else { "|" })?;
        }
        Ok(())
    }
}

/// One required name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Requirement<'a> {
    Feature(&'a str),
    ServedRevision(ServedRevisions),
}

impl<'a> Requirement<'a> {
    /// `None` for a set of served revisions that is not in the one form [`ServedRevisions`] writes.
    pub fn parse(name: &'a str) -> Option<Self> {
        let Some(revisions) = name.strip_prefix(SERVED_REVISION_FEATURE).and_then(|rest| rest.strip_prefix('=')) else {
            return Some(Self::Feature(name));
        };
        ServedRevisions::new(revisions.split('|').map(str::to_owned))
            .filter(|accepted| accepted.to_string() == name)
            .map(Self::ServedRevision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(digit: char) -> String {
        String::from(digit).repeat(REVISION_DIGITS)
    }

    #[test]
    fn an_upgrade_accepts_both_builds_and_neither_an_unlisted_nor_an_unstated_one() {
        let accepted = ServedRevisions::new([commit('b'), commit('a')]).unwrap();
        assert!(accepted.accepts(&commit('a')));
        assert!(accepted.accepts(&commit('b')));
        assert!(!accepted.accepts(&commit('c')));
        assert!(!accepted.accepts(&commit('a')[..12]));
        assert!(!accepted.accepts(""));
    }

    #[test]
    fn a_set_has_one_written_form_and_reads_back_as_itself() {
        let accepted = ServedRevisions::new([commit('b'), commit('a'), commit('b')]).unwrap();
        let name = accepted.to_string();
        assert_eq!(name, format!("admission.served-revision={}|{}", commit('a'), commit('b')));
        assert_eq!(Requirement::parse(&name), Some(Requirement::ServedRevision(accepted)));
        for malformed in [
            String::new(), "a".repeat(39), "A".repeat(40), format!("{}|", commit('a')),
            format!("{}|{}", commit('b'), commit('a')), format!("{}|{}", commit('a'), commit('a')),
        ] {
            assert_eq!(Requirement::parse(&format!("{SERVED_REVISION_FEATURE}={malformed}")), None, "{malformed:?}");
        }
    }

    #[test]
    fn a_set_is_bounded_and_never_empty() {
        let commits = |count: usize| (0..count).map(|index| format!("{index:040x}"));
        assert!(ServedRevisions::new(commits(MAX_SERVED_REVISIONS)).is_some());
        assert!(ServedRevisions::new(commits(MAX_SERVED_REVISIONS + 1)).is_none());
        assert!(ServedRevisions::new(commits(0)).is_none());
    }

    #[test]
    fn every_other_name_is_a_feature() {
        for name in [SERVED_REVISION_FEATURE, "typed.describe", "admission.served-revisions=x"] {
            assert_eq!(Requirement::parse(name), Some(Requirement::Feature(name)));
        }
    }
}
