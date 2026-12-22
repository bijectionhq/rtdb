//! When a database may drop the caps of the forks and restores behind it.
//!
//! A restore, or a fork below its basis root, leaves the files it kept as they are and reads them under a cap. The
//! `ForkMaterialized` record drops the caps, so every row a cap still hides from a file would read again after it. The
//! record is formed here alone, from the live head: its own caps, never those the last root recorded, since a restore is
//! in the log before any root names its cap.

use rtdb_history::{Entry, lineage::ForkMaterialized};
use rtdb_value::{coord::Version, error::Result, schema::Framed};

use crate::HeadState;

/// Leave to drop every cap of one head, and its birth edge: no file it reads needs them.
#[derive(Debug, PartialEq, Eq)]
pub struct Settled {
    at: Version,
}

impl Settled {
    /// The record that drops them. It holds for the head it was decided on, so nothing may be ordered in between.
    pub fn record(&self) -> Result<Entry> {
        Entry::new(vec![Framed::encode(&ForkMaterialized { at: self.at })?])
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Settlement {
    /// The head has no cap and no unsettled birth edge.
    Free,
    /// Some file is still read under a cap or a mask, or is still the parent's.
    Waiting,
    Settled(Settled),
}

/// The coordinates of one file: the one a cap compares, and whether the parent of a fork admitted it.
#[derive(Clone, Copy, Debug)]
struct Held {
    capped_at: u64,
    inherited: bool,
}

/// The caps and the birth edge that `held` still waits on.
fn decide(caps: &[u64], edge: Option<u64>, masked: bool, held: &[Held]) -> Settlement {
    let top = caps.iter().copied().max();
    let Some(at) = top.max(edge) else { return Settlement::Free };
    let needed = |file: &Held| top.is_some_and(|cap| file.capped_at <= cap) || edge.is_some() && file.inherited;
    if masked || held.iter().any(needed) { return Settlement::Waiting; }
    Settlement::Settled(Settled { at: Version(at) })
}

impl HeadState {
    /// Whether this head's caps and birth edge may be dropped. It loads every table's leaf pages while a cap or an edge
    /// remains, and nothing after.
    pub async fn settlement(&self) -> Result<Settlement> {
        let caps: Vec<u64> = self.meta.fork_caps().iter().map(|cap| cap.at).collect();
        let edge = self.meta.fork_edge().map(|edge| edge.through.0);
        if caps.is_empty() && edge.is_none() { return Ok(Settlement::Free); }
        let catalog = self.catalog();
        let mut held = Vec::new();
        for table in catalog.tables() {
            held.extend(catalog.tries(table).await?.files().iter()
                .map(|file| Held { capped_at: file.capped_at.0, inherited: file.admitted == Version(0) }));
        }
        Ok(decide(&caps, edge, catalog.holds_masked_files(), &held))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own(capped_at: u64) -> Held { Held { capped_at, inherited: false } }

    #[test]
    fn caps_wait_for_every_file_at_or_below_the_highest() {
        assert_eq!(decide(&[], None, false, &[own(1)]), Settlement::Free);
        assert_eq!(decide(&[9, 5], None, false, &[own(12), own(9)]), Settlement::Waiting);
        assert_eq!(decide(&[9, 5], None, false, &[own(12), own(10)]), Settlement::Settled(Settled { at: Version(9) }));
        assert_eq!(decide(&[9], None, true, &[]), Settlement::Waiting, "a masked file");
    }

    #[test]
    fn a_birth_edge_waits_for_the_parents_files_with_or_without_a_cap() {
        let parents = Held { capped_at: 4, inherited: true };
        assert_eq!(decide(&[], Some(7), false, &[parents]), Settlement::Waiting);
        assert_eq!(decide(&[], Some(7), false, &[own(8)]), Settlement::Settled(Settled { at: Version(7) }));
        assert_eq!(decide(&[4], Some(7), false, &[own(8)]), Settlement::Settled(Settled { at: Version(7) }));
    }
}
