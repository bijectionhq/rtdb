use std::collections::BTreeSet;

use rtdb_fold_core::erasure::LedgerMark;
use rtdb_value::error::Result;

use super::{fold_evidence, invalid, part_proto::publication_part_ref::{DecisionFoldSet, LedgerPrefix}};

/// The three closure sources admitted when a staged part is decided (R56 K9 and K10).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagedFoldSet {
    database_mark: Option<u64>,
    copies: BTreeSet<u64>,
    lineage: LedgerMark,
}

impl StagedFoldSet {
    /// Captures the held owner's folded copies at the attach grant, the database mark and the observed lineage mark.
    /// The database mark already covers earlier closures, so only folded copies above it need separate evidence.
    pub fn capture(closures: impl IntoIterator<Item = u64>, database_mark: Option<u64>, mut lineage: LedgerMark) -> Result<Self> {
        lineage.0.sort_unstable_by_key(|(issuer, _)| *issuer);
        if !fold_evidence::ordered_issuers(&lineage.0) { return Err(invalid()); }
        let copies = closures.into_iter().filter(|&at| fold_evidence::separate(database_mark, at)).collect();
        Ok(Self { database_mark, copies, lineage })
    }

    pub fn database_mark(&self) -> Option<u64> { self.database_mark }

    #[cfg(test)]
    pub fn lineage_mark(&self) -> &LedgerMark { &self.lineage }

    /// Whether this decision had admitted a particular own closure, by mark or by a folded copy.
    #[cfg(test)]
    pub fn covers_copy(&self, at: u64) -> bool {
        self.database_mark.is_some_and(|mark| at <= mark) || self.copies.contains(&at)
    }

    pub(super) fn wire(&self) -> DecisionFoldSet {
        DecisionFoldSet {
            database_mark: self.database_mark,
            copies: self.copies.iter().copied().collect(),
            lineage: self.lineage.0.iter().map(|&(database, through)| {
                let (database, through) = fold_evidence::write_prefix(database, through);
                LedgerPrefix { database, through }
            }).collect(),
        }
    }

    pub(super) fn from_wire(wire: DecisionFoldSet) -> Result<Self> {
        if !fold_evidence::canonical(wire.database_mark, &wire.copies) { return Err(invalid()); }
        let lineage: Vec<_> = wire.lineage.into_iter().map(|prefix| {
            fold_evidence::read_prefix(prefix.database, prefix.through).ok_or_else(invalid)
        }).collect::<Result<_>>()?;
        if !fold_evidence::ordered_issuers(&lineage) { return Err(invalid()); }
        Ok(Self { database_mark: wire.database_mark, copies: wire.copies.into_iter().collect(), lineage: LedgerMark(lineage) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_copy_needs_evidence_only_without_a_mark() {
        let held = StagedFoldSet::capture([u64::MAX, 0, 0], None, LedgerMark(vec![])).unwrap();
        assert_eq!(held.wire().copies, [0, u64::MAX]);
        assert_eq!(StagedFoldSet::from_wire(held.wire()).unwrap(), held);
        let mut wire = held.wire();
        wire.copies.swap(0, 1);
        assert!(StagedFoldSet::from_wire(wire).is_err());
        let mut wire = held.wire();
        wire.database_mark = Some(0);
        assert!(StagedFoldSet::from_wire(wire).is_err());
        let full = StagedFoldSet::capture([0, u64::MAX], Some(u64::MAX), LedgerMark(vec![])).unwrap();
        assert!(full.wire().copies.is_empty());
        assert_eq!(StagedFoldSet::from_wire(full.wire()).unwrap(), full);
    }

    #[test]
    fn issuer_width_and_identity_are_mandatory_even_without_a_prefix_mark() {
        let lineage = LedgerMark(vec![([1; 16], Some(0)), ([0; 16], None)]);
        let held = StagedFoldSet::capture([], None, lineage).unwrap();
        assert_eq!(StagedFoldSet::from_wire(held.wire()).unwrap(), held);
        assert_eq!(held.wire().lineage[0].through, None);
        assert_eq!(held.wire().lineage[1].through, Some(0));
        for database in [None, Some(vec![]), Some(vec![0; 15]), Some(vec![0; 17]), Some(vec![1; 16])] {
            let mut wire = held.wire();
            wire.lineage[0].database = database;
            assert!(StagedFoldSet::from_wire(wire).is_err());
        }
        let repeated = LedgerMark(vec![([1; 16], Some(0)), ([1; 16], None)]);
        assert!(StagedFoldSet::capture([], None, repeated).is_err());
    }

    #[test]
    fn staged_fold_set_keeps_the_mark_and_exact_unmarked_copies() {
        let held = StagedFoldSet::capture([11, 7, 11], Some(8), LedgerMark(vec![([2; 16], None), ([1; 16], Some(13))])).unwrap();
        assert_eq!(held.database_mark(), Some(8));
        assert_eq!(held.lineage_mark().entry([2; 16]), Some(None));
        assert!(held.covers_copy(7));
        assert!(held.covers_copy(11));
        assert!(!held.covers_copy(10));
        assert!(!held.covers_copy(12));
        assert_eq!(held.wire().copies, [11]);
        assert_eq!(StagedFoldSet::from_wire(held.wire()).unwrap(), held);

        let mut duplicated = held.wire();
        duplicated.copies.push(11);
        assert!(StagedFoldSet::from_wire(duplicated).is_err());
        let mut below_mark = held.wire();
        below_mark.copies.insert(0, 7);
        assert!(StagedFoldSet::from_wire(below_mark).is_err());
        let mut out_of_order = held.wire();
        out_of_order.lineage.swap(0, 1);
        assert!(StagedFoldSet::from_wire(out_of_order).is_err());
    }
}
