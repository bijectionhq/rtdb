//! Transaction-local accumulation of bounded read footprints.

use std::collections::BTreeSet;

use parking_lot::Mutex;
use rtdb_value::{claim::{ClaimFootprint, ClaimRegion, coarsen_table}, id::{Iid, TableRef}};

/// The bounded union of reads from one transaction's base and its staged overlays.
pub struct ClaimReads(Mutex<ClaimFootprint>);

impl Default for ClaimReads {
    fn default() -> Self {
        Self(Mutex::new(ClaimFootprint::from_regions([])))
    }
}

impl ClaimReads {
    pub fn footprint(&self) -> ClaimFootprint { self.0.lock().clone() }

    pub fn record(&self, read: ClaimFootprint) {
        let mut footprint = self.0.lock();
        let Some(previous) = footprint.regions() else { return };
        *footprint = match read.regions() {
            Some(regions) => ClaimFootprint::from_regions(previous.union(regions).cloned()),
            None => ClaimFootprint::default(),
        };
    }

    /// Records rows of which the transaction reads what stands.
    pub fn record_iids(&self, table: &TableRef, iids: &BTreeSet<Iid>) {
        if coarsen_table(iids.len()) {
            self.record_table(table);
        } else {
            self.record(ClaimFootprint::from_regions(iids.iter().map(|&iid| ClaimRegion::Row { table: table.clone(), iid, standing: true })));
        }
    }

    pub fn record_table(&self, table: &TableRef) {
        self.record(ClaimFootprint::from_regions([ClaimRegion::Table(table.clone())]));
    }

    pub fn record_database(&self) {
        *self.0.lock() = ClaimFootprint::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::claim::MAX_REGIONS_PER_TABLE;

    #[test]
    fn claim_reads_coarsen_only_the_table_that_exceeds_its_iid_limit() {
        let docs = TableRef::new("public", "docs");
        let notes = TableRef::new("public", "notes");
        let iid = |n| Iid::from_slice(&[n; 16]).unwrap();
        let reads = ClaimReads::default();
        assert!(reads.footprint().regions().unwrap().is_empty());
        reads.record_iids(&notes, &BTreeSet::from([iid(3)]));
        for n in 0..=MAX_REGIONS_PER_TABLE {
            reads.record_iids(&docs, &BTreeSet::from([iid(n as u8)]));
        }
        assert_eq!(reads.footprint().regions().unwrap(),
            &BTreeSet::from([ClaimRegion::Table(docs), ClaimRegion::Row { table: notes.clone(), iid: iid(3), standing: true }]));

        reads.record_database();
        reads.record_iids(&notes, &BTreeSet::from([iid(5)]));
        assert!(reads.footprint().regions().is_none());
    }

    #[test]
    fn a_database_wide_read_keeps_the_union_database_wide() {
        let docs = TableRef::new("public", "docs");
        let reads = ClaimReads::default();
        reads.record_table(&docs);
        reads.record(ClaimFootprint::default());
        reads.record_table(&TableRef::new("public", "notes"));
        assert_eq!(reads.footprint(), ClaimFootprint::default());
    }
}
