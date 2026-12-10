use std::collections::BTreeSet;

use prost::Message as _;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_value::error::Result;

use crate::history::ShardPlacement;

use super::{invalid, part_proto::publication_part_ref::{DecisionFoldSet, LedgerPrefix}};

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
    pub fn capture(placement: &ShardPlacement, database_mark: Option<u64>, mut lineage: LedgerMark) -> Result<Self> {
        lineage.0.sort_unstable_by_key(|(issuer, _)| *issuer);
        if lineage.0.windows(2).any(|pair| pair[0].0 == pair[1].0) { return Err(invalid()); }
        let copies = placement.unmarked_closure_copies(database_mark);
        Ok(Self { database_mark, copies, lineage })
    }

    pub fn database_mark(&self) -> Option<u64> { self.database_mark }

    pub fn lineage_mark(&self) -> &LedgerMark { &self.lineage }

    /// Whether this decision had admitted a particular own closure, by mark or by a folded copy.
    pub fn covers_copy(&self, at: u64) -> bool {
        self.database_mark.is_some_and(|mark| at <= mark) || self.copies.contains(&at)
    }

    pub(super) fn wire(&self) -> DecisionFoldSet {
        DecisionFoldSet {
            database_mark: self.database_mark,
            copies: self.copies.iter().copied().collect(),
            lineage: self.lineage.0.iter().map(|(database, through)| LedgerPrefix {
                database: Some(database.to_vec()), through: *through,
            }).collect(),
        }
    }

    pub(super) fn from_wire(wire: DecisionFoldSet) -> Result<Self> {
        if wire.copies.windows(2).any(|pair| pair[0] >= pair[1])
            || wire.copies.first().is_some_and(|first| wire.database_mark.is_some_and(|mark| *first <= mark))
        {
            return Err(invalid());
        }
        let lineage: Vec<([u8; 16], Option<u64>)> = wire.lineage.into_iter().map(|prefix| {
            let database = prefix.database.and_then(|database| database.try_into().ok()).ok_or_else(invalid)?;
            Ok((database, prefix.through))
        }).collect::<Result<_>>()?;
        if lineage.windows(2).any(|pair| pair[0].0 >= pair[1].0) { return Err(invalid()); }
        Ok(Self { database_mark: wire.database_mark, copies: wire.copies.into_iter().collect(), lineage: LedgerMark(lineage) })
    }

    pub fn charged_bytes(&self) -> u64 {
        let length = self.wire().encoded_len() as u64;
        length + 1 + u64::from(length.checked_ilog2().unwrap_or(0) / 7 + 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_fold_set_keeps_the_mark_and_exact_unmarked_copies() {
        let placement = ShardPlacement::default().close_units(&[[1; 32]], 7).close_units(&[[2; 32]], 11);
        let held = StagedFoldSet::capture(&placement, Some(8), LedgerMark(vec![([2; 16], None), ([1; 16], Some(13))])).unwrap();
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
