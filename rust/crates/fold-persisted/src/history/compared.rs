//! Which parts of two heads differ. Tests and the simulation compare a writer with a replay of its own log by it.

use std::collections::BTreeSet;
use std::fmt::Debug;

use rtdb_storage_encoding::schema::Schema;
use rtdb_value::error::Result;

use super::{DbHead, HeadCut, Retention};
use crate::history::Map;

#[path = "compared_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compared_step;
use compared_step::Told;

impl DbHead {
    /// The parts that a root would store of `self` and not of `replayed`. The holds on history are told one by one, every other
    /// register by its section family. Two heads that a root stores alike have none.
    pub fn differences(&self, replayed: &Self) -> Result<Vec<String>> {
        let mut parts = Vec::new();
        if self.head() != replayed.head() {
            parts.push(format!("the cut: {:?} and {:?}", self.head(), replayed.head()));
        }
        let (own, other) = (self.snapshots()?, replayed.snapshots()?);
        let families: BTreeSet<&str> = own.sections().iter().chain(other.sections()).map(|section| section.family()).collect();
        for family in families {
            let same = own.section(family) == other.section(family);
            match compared_step::told_as(family == HeadCut::NAME, same, family == Retention::NAME) {
                Told::Nothing => {}
                Told::Holds => parts.extend(self.retention().differences(replayed.retention())),
                Told::Family => parts.push(family.to_owned()),
            }
        }
        Ok(parts)
    }
}

impl Retention {
    fn differences(&self, replayed: &Self) -> Vec<String> {
        let mut parts = Vec::new();
        parts.extend(unlike("pins", &self.pins, &replayed.pins));
        parts.extend(unlike("refused pin requests", &self.refused, &replayed.refused));
        parts.extend(unlike("scoped holds", &self.scoped, &replayed.scoped));
        if self.closed != replayed.closed { parts.push(format!("closed pins: {:?} and {:?}", self.closed, replayed.closed)); }
        if compared_step::window_moved(self.window_micros, replayed.window_micros) { parts.push("the history window".to_owned()); }
        if self.raised != replayed.raised { parts.push(format!("the history floor: {:?} and {:?}", self.raised, replayed.raised)); }
        parts
    }
}

/// The names whose entries differ, with what each side holds.
fn unlike<K: Ord + Clone + Debug, V: Clone + PartialEq + Debug>(part: &str, own: &Map<K, V>, other: &Map<K, V>) -> Option<String> {
    let names: BTreeSet<&K> = own.keys().chain(other.keys()).filter(|name| own.get(*name) != other.get(*name)).collect();
    if names.is_empty() { return None; }
    let told: Vec<_> = names.into_iter().map(|name| (name, own.get(name), other.get(name))).collect();
    Some(format!("{part}: {told:?}"))
}
