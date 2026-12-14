//! Passive, bounded read footprints and their transaction-local accumulation.

use std::collections::{BTreeMap, BTreeSet};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::id::{Iid, TableRef};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ClaimRegion {
    Table(TableRef),
    Row { table: TableRef, iid: Iid },
    IndexRange { table: TableRef, index: String, lower: Option<Vec<u8>>, upper: Option<Vec<u8>> },
}

impl ClaimRegion {
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Table(table) | Self::Row { table, .. } | Self::IndexRange { table, .. } => table,
        }
    }
}

const MAX_CLAIM_TABLES: usize = 32;
pub const MAX_REGIONS_PER_TABLE: usize = 16;
const MAX_REGION_BYTES: usize = 1024;
pub const MAX_FOOTPRINT_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimFootprint(Option<BTreeSet<ClaimRegion>>);

impl ClaimFootprint {
    pub fn from_regions(regions: impl IntoIterator<Item = ClaimRegion>) -> Self {
        let mut tables = BTreeMap::<TableRef, Option<BTreeSet<ClaimRegion>>>::new();
        for region in regions {
            let table = region.table();
            if table.schema.len().saturating_add(table.table.len()) > MAX_REGION_BYTES
                || (tables.len() == MAX_CLAIM_TABLES && !tables.contains_key(table))
            {
                return Self::default();
            }
            let entry = tables.entry(table.clone()).or_insert_with(|| Some(BTreeSet::new()));
            let Some(parts) = entry.as_mut() else { continue; };
            if matches!(region, ClaimRegion::Table(_)) || oversized_or_invalid(&region) {
                *entry = None;
                continue;
            }
            parts.insert(region);
            if parts.len() > MAX_REGIONS_PER_TABLE {
                *entry = None;
            }
        }
        let coarse = tables.keys().cloned().map(ClaimRegion::Table).collect();
        let mut precise = BTreeSet::new();
        for (table, parts) in tables {
            match parts {
                Some(parts) => precise.extend(parts),
                None => { precise.insert(ClaimRegion::Table(table)); }
            }
        }
        if fits_footprint(&precise) {
            return Self(Some(precise));
        }
        if fits_footprint(&coarse) { Self(Some(coarse)) } else { Self::default() }
    }

    pub fn regions(&self) -> Option<&BTreeSet<ClaimRegion>> { self.0.as_ref() }
}

fn oversized_or_invalid(region: &ClaimRegion) -> bool {
    if let ClaimRegion::IndexRange { index, lower, upper, .. } = region
        && (index.len().saturating_add(lower.as_ref().map_or(0, Vec::len))
            .saturating_add(upper.as_ref().map_or(0, Vec::len)) > MAX_REGION_BYTES
            || lower.as_ref().zip(upper.as_ref()).is_some_and(|(lower, upper)| lower > upper))
    {
        return true;
    }
    serde_json::to_vec(region).is_ok_and(|bytes| bytes.len() > MAX_REGION_BYTES)
}

fn fits_footprint(regions: &BTreeSet<ClaimRegion>) -> bool {
    serde_json::to_vec(regions).is_ok_and(|bytes| bytes.len() <= MAX_FOOTPRINT_BYTES)
}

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

    pub fn record_iids(&self, table: &TableRef, iids: &BTreeSet<Iid>) {
        if iids.len() > MAX_REGIONS_PER_TABLE {
            self.record_table(table);
        } else {
            self.record(ClaimFootprint::from_regions(iids.iter().map(|&iid| ClaimRegion::Row { table: table.clone(), iid })));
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

    #[test]
    fn a_claim_footprint_keeps_its_json_bytes() {
        let footprint = ClaimFootprint::from_regions([ClaimRegion::IndexRange {
            table: TableRef::new("public", "docs"),
            index: "by_id".into(),
            lower: Some(vec![1, 2]),
            upper: None,
        }]);
        let golden = br#"[{"IndexRange":{"table":{"schema":"public","table":"docs"},"index":"by_id","lower":[1,2],"upper":null}}]"#;
        assert_eq!(serde_json::to_vec(&footprint).unwrap().as_slice(), &golden[..]);
        assert_eq!(serde_json::from_slice::<ClaimFootprint>(golden).unwrap(), footprint);
    }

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
            &BTreeSet::from([ClaimRegion::Table(docs), ClaimRegion::Row { table: notes.clone(), iid: iid(3) }]));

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
