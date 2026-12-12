//! No pre-purge inheritance (R60 RE5(b); SHARD-v2 §5.1 K11 at N > 1).
//!
//! A successor that inherits a root of a database it did not write, the loss successor `s′` of a lost shard database or the
//! successor `D′` of a lost home, may inherit files the erase job had already rewritten after that root was cut: the rewrite
//! landed, its purge receipt may have landed too, and the root still names the files from before it. Before the successor
//! serves anything, [`crate::Collector::repurge_inherited`] re-runs K11 over its inherited files, the Bloom filter, then the
//! exact set, then a rewrite, for every closed unit whose purge frontier in the inherited root is absent or lower than the
//! newest K11 completion of the unit at the predecessor that the erase's progress records hold ([`due_units`]).
//!
//! The comparison is never against the unit's erase ledger position: an erase at `p` below the inherited root's masking
//! position masks the unit logically while the root still names a file that holds its rows, and a rewrite after the root is
//! exactly what the root does not cover (review rev 2, R5).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::object::ObjectRef;
use uuid::Uuid;

pub use crate::progress::Completion;
use crate::EraseOutcome;

/// A root a successor inherited, as the erase job reads it (R60 RE5(b)).
#[derive(Clone, Debug)]
pub struct InheritedRoot {
    /// The database whose root it is: the lost shard's own database for `s′`; for `D′`, home's database or the shard database
    /// whose listed root `D′`'s catalog names. Its K11 completions are the ones the root may predate.
    pub predecessor: Uuid,
    /// The database that serves the root's files: `s′` or `D′`.
    pub successor: Uuid,
    /// The inherited catalog root the successor installs.
    pub root: ObjectRef,
    /// Physical position at which the inherited catalog root was published.
    pub root_lsn: rtdb_value::coord::Lsn,
    /// The database whose lineage keys name and key the root's objects: the predecessor's own for a database's root, home's
    /// for a shard's catalog, which home's flush publishes under its keys.
    pub keys: Uuid,
    /// Every database whose erase reaches the root, nearest first, as the erase job's member records it: for a shard's
    /// catalog home's database, then home's chain; for a database's own root its lineage chain through losses. Each one's
    /// erase ledger is read.
    pub chain: Vec<Uuid>,
    /// Whether the successor is an owner of a placed database (`s′`): its own rewrite then counts toward a purge receipt only
    /// once a durable root of it records the purge frontier (RE5(a)). `D′` is born at N = 1, where RE5(a) is not adopted.
    pub placed: bool,
}

/// What a re-purge of an inherited root did (R60 RE5(b)).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Repurged {
    /// Each closed unit the root was re-purged of, with the newest K11 completion at the predecessor that selected it.
    pub units: BTreeMap<[u8; 32], Completion>,
    /// The rewrite of each erase that closes one of them, by its issuer and ledger position; an erase whose units the
    /// inherited files do not hold (the Bloom filter, then the exact set) is absent, having nothing to rewrite.
    pub rewritten: BTreeMap<(Uuid, u64), EraseOutcome>,
}

/// The closed units an inherited root must be re-purged of (R60 RE5(b)): each unit `completions` names (the units an erase
/// closes, with the newest K11 completion of that erase at the predecessor) whose newest completion over every erase is
/// [`Completion::Unlogged`], or is logged at a version the root's purge frontier of the unit, `inherited`, is absent for or
/// below. A unit no completed rewrite of the predecessor names is not due: no purge receipt can have counted a rewrite of
/// it there. No ledger position is an input.
pub fn due_units<'a>(
    inherited: &BTreeMap<[u8; 32], u64>, completions: impl IntoIterator<Item = (&'a [[u8; 32]], Completion)>,
) -> BTreeMap<[u8; 32], Completion> {
    let mut newest: BTreeMap<[u8; 32], Completion> = BTreeMap::new();
    for (units, completion) in completions {
        for unit in units {
            let held = newest.entry(*unit).or_insert(completion);
            *held = (*held).max(completion);
        }
    }
    newest.retain(|unit, completion| inherited.get(unit).is_none_or(|frontier| Completion::Logged(*frontier) < *completion));
    newest
}

/// The erases to re-run over an inherited root: each of `erases`, by issuer and position with the units it closes, that closes
/// a unit of `due`.
pub fn due_erases<'a>(
    erases: impl IntoIterator<Item = (Uuid, u64, &'a [[u8; 32]])>, due: &BTreeMap<[u8; 32], Completion>,
) -> BTreeSet<(Uuid, u64)> {
    erases.into_iter().filter(|(_, _, units)| units.iter().any(|unit| due.contains_key(unit)))
        .map(|(issuer, position, _)| (issuer, position)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const U: [u8; 32] = [7; 32];
    const V: [u8; 32] = [8; 32];
    const W: [u8; 32] = [9; 32];

    /// R60 RE5(b), review rev 2 R5 (unrun): U is erased at ledger position 5; the lost shard's root R, at frontier 40, masks
    /// it logically but still names a file holding U's rows, because the K11 rewrite came after R and no root recorded it.
    /// The successor inheriting R re-purges U although 5 lies below R's masking position: the selection reads only the purge
    /// frontier R records (none) and the newest completion (a rewrite the owner never logged).
    #[test]
    fn a_unit_erased_below_the_inherited_mask_is_repurged_when_its_rewrite_came_after_the_root() {
        let (ledger, mask) = (5u64, 40u64);
        assert!(ledger < mask, "the interleaving: the erase lies below the inherited root's masking position");
        let inherited = BTreeMap::new();
        let units = [U];
        let due = due_units(&inherited, [(units.as_slice(), Completion::Unlogged)]);
        assert_eq!(due, BTreeMap::from([(U, Completion::Unlogged)]));
        assert_eq!(due_erases([(Uuid::from_u128(1), ledger, units.as_slice())], &due), BTreeSet::from([(Uuid::from_u128(1), ledger)]));
    }

    /// R60 RE5(b) (unrun): a root whose purge frontier of a unit is at or above the newest logged completion is not re-purged
    /// of it, one below it is, an unlogged completion is newer than every root, and a unit no completed rewrite names is not
    /// due, whatever its ledger position.
    #[test]
    fn the_selection_compares_the_inherited_purge_frontier_with_the_newest_completion_only() {
        let inherited = BTreeMap::from([(U, 40), (V, 40)]);
        let (u, v, w) = ([U], [V], [W]);
        let completions = [
            (u.as_slice(), Completion::Logged(30)),
            (u.as_slice(), Completion::Logged(40)),
            (v.as_slice(), Completion::Logged(41)),
        ];
        assert_eq!(due_units(&inherited, completions), BTreeMap::from([(V, Completion::Logged(41))]),
            "U's frontier covers its newest completion; V's predates it");
        let completions = [(u.as_slice(), Completion::Logged(40)), (u.as_slice(), Completion::Unlogged)];
        assert_eq!(due_units(&inherited, completions), BTreeMap::from([(U, Completion::Unlogged)]), "an unlogged rewrite no root records");
        assert!(due_units(&inherited, [(w.as_slice(), Completion::Logged(1))]).contains_key(&W), "an absent frontier is below every completion");
        assert!(due_units(&BTreeMap::new(), std::iter::empty()).is_empty(), "a unit no rewrite completed at the predecessor is not due");
    }

    /// R60 RE5(b) (unrun): only the erases that close a due unit are re-run.
    #[test]
    fn only_the_erases_that_close_a_due_unit_are_rerun() {
        let issuer = Uuid::from_u128(1);
        let due = BTreeMap::from([(V, Completion::Unlogged)]);
        let (uv, u, w) = ([U, V], [U], [W]);
        let erases = [(issuer, 3, uv.as_slice()), (issuer, 4, u.as_slice()), (issuer, 9, w.as_slice())];
        assert_eq!(due_erases(erases, &due), BTreeSet::from([(issuer, 3)]));
    }
}
