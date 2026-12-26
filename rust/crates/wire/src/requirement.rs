//! What a client requires of the process that answers its Data call, carried as names in request metadata.

use std::fmt;

use rtdb_domain::revision::RevisionSet;

/// The method that admits a page at an exact cut.
pub const DATA_READ_PATH: &str = "/rtdb.data.v1.Data/Read";

/// The metadata that lists the required names, separated by commas and possibly repeated.
pub const REQUIRE_HEADER: &str = "x-rtdb-require";
/// The feature a Store advertises when it judges [`ServedRevisions`] in the process that answers.
pub const SERVED_REVISION_FEATURE: &str = "admission.served-revision";

/// The RTDB commits a client accepts, an unordered set: an upgrade lists both of its builds.
///
/// It states what the client can talk to, never which build may write: the Cell's own admission record decides that.
/// It travels as one name, `admission.served-revision=<commit>|<commit>`, so a Store that does not judge it refuses
/// the whole name as an unknown feature.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServedRevisions(RevisionSet);

impl ServedRevisions {
    /// `None` unless `revisions` form a [`RevisionSet`].
    pub fn new(revisions: impl IntoIterator<Item = String>) -> Option<Self> {
        RevisionSet::new(revisions).map(Self)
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
        let Some(offset) = crate::admission_rule::revision_offset(name.as_bytes(), SERVED_REVISION_FEATURE.as_bytes()) else {
            return Some(Self::Feature(name));
        };
        ServedRevisions::new(name.get(offset..)?.split('|').map(str::to_owned))
            .filter(|accepted| rtdb_value::canonical::is_encoding(name.as_bytes(), accepted.to_string().as_bytes()))
            .map(Self::ServedRevision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(digit: char) -> String {
        String::from(digit).repeat(40)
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
        let reversed = format!("{SERVED_REVISION_FEATURE}={}|{}", commit('b'), commit('a'));
        assert_eq!(reversed.len(), name.len());
        assert_eq!(Requirement::parse(&reversed), None);
        for malformed in [
            String::new(), format!("={}", commit('a')), "a".repeat(39), "A".repeat(40), format!("{}|", commit('a')),
            format!("{}|{}", commit('a'), commit('a')),
        ] {
            assert_eq!(Requirement::parse(&format!("{SERVED_REVISION_FEATURE}={malformed}")), None, "{malformed:?}");
        }
    }

    #[test]
    fn every_other_name_is_a_feature() {
        for name in [SERVED_REVISION_FEATURE, "typed.describe", "admission.served-revisions=x",
            "admission.served-revisioné=x", "admission.served-revision|x", "admission.served-revisioN=x"] {
            assert_eq!(Requirement::parse(name), Some(Requirement::Feature(name)));
        }
    }
}
