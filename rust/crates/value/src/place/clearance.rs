//! The label that a place names, and the places whose label flows to a reader's.
//!
//! A label is a conjunction of clauses, and each clause a disjunction of tags. Its spelling is a JSON array that holds a
//! string for a clause of one tag and an array of strings for any other. A place names the label that its bytes after its
//! family spell, or all of them where it has no family ([`super::family_of`]).
//!
//! A tag flows to itself and, where it holds a colon, to its stem before the first one. A clause flows to another when each
//! tag of the other has a tag of the clause that flows to it, and a label flows to another when each of its clauses flows to
//! one of the other's (`RTDB.Read.ClearedPlaces`).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

type Clause = BTreeSet<String>;

/// The label of a reader, for a selection that takes the rows at every place whose label flows to it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "Vec<u8>", into = "Vec<u8>")]
pub struct Clearance {
    spelling: Vec<u8>,
    clauses: BTreeSet<Clause>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Spelled {
    Tag(String),
    AnyOf(Clause),
}

/// The clauses that `spelling` spells. A clause without a tag is no clause: every label would flow to a label that has it.
fn clauses_of(spelling: &[u8]) -> Option<BTreeSet<Clause>> {
    let spelled: Vec<Spelled> = serde_json::from_slice(spelling).ok()?;
    spelled.into_iter().map(|clause| match clause {
        Spelled::Tag(tag) => Some(Clause::from([tag])),
        Spelled::AnyOf(tags) => (!tags.is_empty()).then_some(tags),
    }).collect()
}

fn tag_flows(tag: &str, held: &str) -> bool {
    tag == held || tag.split_once(':').is_some_and(|(stem, _)| stem == held)
}

fn clause_flows(clause: &Clause, held: &Clause) -> bool {
    held.iter().all(|held| clause.iter().any(|tag| tag_flows(tag, held)))
}

/// The bytes of `place` that spell its label.
fn label_of(place: &[u8]) -> &[u8] {
    match place.iter().position(|byte| *byte == 0) {
        Some(family) => place.get(family + 1..).unwrap_or_default(),
        None => place,
    }
}

impl Clearance {
    /// The clearance of a reader whose label `spelling` spells. `None` for bytes that spell none.
    pub fn read(spelling: &[u8]) -> Option<Self> {
        Some(Self { clauses: clauses_of(spelling)?, spelling: spelling.to_vec() })
    }

    pub fn spelling(&self) -> &[u8] { &self.spelling }

    /// Whether the label that `place` names flows to the reader's. A place that names no label flows to no reader.
    pub fn admits(&self, place: &[u8]) -> bool {
        clauses_of(label_of(place)).is_some_and(|label| {
            label.iter().all(|clause| self.clauses.iter().any(|held| clause_flows(clause, held)))
        })
    }
}

impl TryFrom<Vec<u8>> for Clearance {
    type Error = &'static str;

    fn try_from(spelling: Vec<u8>) -> Result<Self, Self::Error> {
        Self::read(&spelling).ok_or("A clearance is the spelling of a label")
    }
}

impl From<Clearance> for Vec<u8> {
    fn from(clearance: Clearance) -> Self { clearance.spelling }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn admits(reader: &str, place: &[u8]) -> bool { Clearance::read(reader.as_bytes()).unwrap().admits(place) }

    #[test]
    fn a_reader_sees_the_places_whose_every_clause_it_covers() {
        let reader = r#"["a","t",["x","y"]]"#;
        for place in ["[]", r#"["a"]"#, r#"["a","t"]"#, r#"["t:one"]"#, r#"[["x","y"]]"#, r#"[["w","x","y"]]"#] {
            assert!(admits(reader, place.as_bytes()), "{place}");
        }
        for place in [r#"["b"]"#, r#"["a","b"]"#, r#"["x"]"#, r#"["tt:one"]"#] {
            assert!(!admits(reader, place.as_bytes()), "{place}");
        }
        assert!(!admits(r#"["t:one"]"#, br#"["t"]"#), "a stem does not flow to its member");
        assert!(!admits(r#"["t:one"]"#, br#"["t:two"]"#));
        assert!(!admits("[]", br#"["a"]"#) && admits("[]", b"[]"));
    }

    #[test]
    fn a_member_place_is_judged_by_the_label_after_its_family() {
        assert!(admits(r#"["t:one"]"#, b"[\"t\"]\0[\"t:one\"]"));
        assert!(!admits(r#"["t:two"]"#, b"[\"t\"]\0[\"t:one\"]"));
    }

    #[test]
    fn bytes_that_spell_no_label_flow_nowhere_and_clear_nobody() {
        for bytes in [b"".as_slice(), b"home", b"[", b"[[]]", b"[1]", b"{}", b"[]\0", b"[] []"] {
            assert!(!admits(r#"["a"]"#, bytes) && Clearance::read(bytes).is_none(), "{bytes:?}");
        }
    }
}
