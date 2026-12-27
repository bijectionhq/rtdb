//! What a caller needs of the process that answers it, by the names of features.
//!
//! A name is a contract with one meaning, and a new meaning has a new name. A build is no such contract, so nothing here
//! speaks of one. Each process that relays or serves a call judges the names that the call carries, and refuses it before the
//! work if it lacks one. No reconnect can therefore bring an answer from a process that means something else.
#[path = "capabilities_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capabilities_step;

use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, IncorrectKind, Kind};
use tonic::metadata::AsciiMetadataValue;

/// A set of features, as a caller requires it or a cell offers it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Capabilities {
    names: BTreeSet<String>,
    /// The names in one header. `None` if there are none.
    header: Option<AsciiMetadataValue>,
}

impl Capabilities {
    /// Refuses a name that is not one of lower case letters, digits, dots and hyphens.
    pub fn new(names: impl IntoIterator<Item = impl Into<String>>) -> Result<Self, Anomaly> {
        let refused = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A feature has a malformed name");
        let names: BTreeSet<String> = names.into_iter().map(Into::into).collect();
        if !names.iter().all(|name| is_name(name)) { return Err(refused()); }
        let listed = names.iter().map(String::as_str).collect::<Vec<_>>().join(",");
        let header = capabilities_step::has_header(names.len()).then(|| AsciiMetadataValue::try_from(listed.as_str())).transpose().map_err(|_| refused())?;
        Ok(Self { names, header })
    }

    pub fn has(&self, name: &str) -> bool { self.names.contains(name) }

    pub fn names(&self) -> impl Iterator<Item = &str> { self.names.iter().map(String::as_str) }

    /// The features of `required` that this set does not have.
    pub fn missing<'a>(&self, required: &'a Self) -> impl Iterator<Item = &'a str> { required.names().filter(|name| !self.has(name)) }

    pub(crate) fn header(&self) -> Option<&AsciiMetadataValue> { self.header.as_ref() }
}

fn is_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(capabilities_step::is_name_byte)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_set_travels_as_one_sorted_list_of_its_names() {
        let required = Capabilities::new(["typed.unwitnessed-read", "typed.describe", "typed.describe"]).unwrap();
        assert_eq!(required.header().unwrap(), "typed.describe,typed.unwitnessed-read");
        assert!(Capabilities::default().header().is_none());
        assert_eq!(Capabilities::new([""; 0]).unwrap(), Capabilities::default());
    }

    #[test]
    fn a_missing_feature_is_named_and_a_near_match_does_not_stand_in_for_it() {
        let offered = Capabilities::new(["typed.describe", "typed.table-versions.v2"]).unwrap();
        let required = Capabilities::new(["typed.describe", "typed.table-versions"]).unwrap();
        assert_eq!(offered.missing(&required).collect::<Vec<_>>(), ["typed.table-versions"]);
        assert_eq!(offered.missing(&offered).count(), 0);
    }

    #[test]
    fn a_name_cannot_carry_a_second_one_or_a_build() {
        for malformed in ["", "a,b", "a b", "Typed.describe", "admission.served-revision=abc", "a|b", "é"] {
            assert!(Capabilities::new([malformed]).is_err(), "{malformed:?}");
        }
    }
}
