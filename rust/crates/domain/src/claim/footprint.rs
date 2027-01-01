//! Passive, bounded read footprints.

#[path = "claim_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claim_step;

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use serde::{Deserialize, Serialize};

use rtdb_storage_encoding::id::Iid;
use rtdb_storage_encoding::id::TableRef;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ClaimRegion {
    Table(TableRef),
    /// One row. With `standing` the read saw only what stood of it at the claim's cut. Without it, the read may have asked for
    /// ended versions too, as every claim says that was sealed without the field.
    Row {
        table: TableRef,
        iid: Iid,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        standing: bool,
    },
    IndexRange { table: TableRef, index: String, lower: Option<Vec<u8>>, upper: Option<Vec<u8>> },
}

impl ClaimRegion {
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Table(table) | Self::Row { table, .. } | Self::IndexRange { table, .. } => table,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limits;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range;
pub use limits::{MAX_FOOTPRINT_BYTES, MAX_REGIONS_PER_TABLE, coarsen_table};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimFootprint(Option<BTreeSet<ClaimRegion>>);

impl ClaimFootprint {
    pub fn from_regions(regions: impl IntoIterator<Item = ClaimRegion>) -> Self {
        let mut tables = BTreeMap::<TableRef, Option<BTreeSet<ClaimRegion>>>::new();
        for region in regions {
            let table = region.table();
            let count = tables.len();
            let candidate = limits::region_fits(table.schema.len(), table.table.len(), 0).then(|| {
                let entry = tables.entry(table.clone());
                let known = occupied(&entry);
                (entry, known)
            });
            let Some(entry) = claim_step::table_allowed(candidate, count) else { return Self::default(); };
            include_region(entry.or_insert_with(|| Some(BTreeSet::new())), region);
        }
        Self(finish_footprint(tables))
    }

    pub fn regions(&self) -> Option<&BTreeSet<ClaimRegion>> { self.0.as_ref() }
}

fn occupied<K, V>(entry: &Entry<'_, K, V>) -> bool {
    matches!(entry, Entry::Occupied(_))
}

fn include_region(entry: &mut Option<BTreeSet<ClaimRegion>>, region: ClaimRegion) {
    let Some(mut parts) = entry.take() else { return };
    let whole = matches!(region, ClaimRegion::Table(_));
    if claim_step::whole_table(whole, !whole && oversized_or_invalid(&region)) { return; }
    parts.insert(region);
    let coarsen = coarsen_table(parts.len());
    *entry = claim_step::keep_parts(parts, coarsen);
}

fn finish_footprint(tables: BTreeMap<TableRef, Option<BTreeSet<ClaimRegion>>>) -> Option<BTreeSet<ClaimRegion>> {
    let coarse = tables.keys().cloned().map(ClaimRegion::Table).collect();
    let mut precise = BTreeSet::new();
    for (table, parts) in tables {
        match parts {
            Some(parts) => precise.extend(parts),
            None => { precise.insert(ClaimRegion::Table(table)); }
        }
    }
    let precise_fits = fits_footprint(&precise);
    let coarse_fits = !precise_fits && fits_footprint(&coarse);
    claim_step::bounded(precise, precise_fits, coarse, coarse_fits)
}

fn oversized_or_invalid(region: &ClaimRegion) -> bool {
    let check = match region {
        ClaimRegion::IndexRange { index, lower, upper, .. } => range::range_check(index.len(), lower.as_deref(), upper.as_deref()),
        ClaimRegion::Table(_) | ClaimRegion::Row { .. } => range::Check::Measure,
    };
    match check {
        range::Check::Coarsen => true,
        range::Check::Measure => range::encoded_too_large(encoded_len(region).ok()),
    }
}

fn fits_footprint(regions: &BTreeSet<ClaimRegion>) -> bool {
    limits::footprint_fits(encoded_len(regions).ok())
}

fn encoded_len(value: &impl Serialize) -> serde_json::Result<usize> {
    let mut length = Length(0);
    serde_json::to_writer(&mut length, value)?;
    Ok(length.0)
}

/// Counts what is written to it.
struct Length(usize);

impl std::io::Write for Length {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = limits::encoded_after(self.0, bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_footprint_can_revisit_a_table_but_cannot_open_another() {
        let row = |n: usize| ClaimRegion::Row {
            table: TableRef::new("app", n.to_string()), iid: Iid::MAX, standing: true,
        };
        let full = || (0..32).map(row);
        let repeated = ClaimFootprint::from_regions(full().chain([row(0)]));
        assert_eq!(repeated.regions().unwrap().len(), 32);
        assert!(repeated.regions().unwrap().contains(&row(0)));
        assert_eq!(ClaimFootprint::from_regions(full().chain([row(32)])), ClaimFootprint::default());
        assert!(!limits::may_open_table(usize::MAX));
        assert_eq!(claim_step::table_allowed(Some((5, false)), usize::MAX), None);
        assert_eq!(claim_step::table_allowed(Some((5, true)), 32), Some(5));
    }

    #[test]
    fn a_reversed_range_coarsens_its_table_even_after_a_later_valid_read() {
        let range = |table: &TableRef, low, high| ClaimRegion::IndexRange {
            table: table.clone(), index: "by_id".into(), lower: Some(vec![low]), upper: Some(vec![high]),
        };
        let docs = TableRef::new("app", "docs");
        let logs = TableRef::new("app", "logs");
        let reads = ClaimFootprint::from_regions([range(&docs, 2, 1), range(&logs, 1, 1), range(&docs, 0, 3)]);
        assert_eq!(reads.regions().unwrap(), &BTreeSet::from([ClaimRegion::Table(docs), range(&logs, 1, 1)]));
    }

    #[test]
    fn a_footprint_keeps_the_most_precise_encoding_that_fits() {
        let ranges = |width: usize| (0..32).map(move |n| ClaimRegion::IndexRange {
            table: TableRef::new("app", n.to_string()),
            index: "x".repeat(width),
            lower: None,
            upper: None,
        });
        let precise = ClaimFootprint::from_regions(ranges(1));
        assert_eq!(precise.regions().unwrap(), &ranges(1).collect::<BTreeSet<_>>());

        let coarse = ClaimFootprint::from_regions(ranges(600));
        let tables = ranges(600).map(|region| ClaimRegion::Table(region.table().clone())).collect::<BTreeSet<_>>();
        assert_eq!(coarse.regions().unwrap(), &tables);

        let wide = (0..32).map(|n| ClaimRegion::Table(TableRef::new("app", format!("{n}{}", "x".repeat(600)))));
        assert_eq!(ClaimFootprint::from_regions(wide), ClaimFootprint::default());
        assert_eq!(claim_step::bounded(1, true, 2, true), Some(1));
    }

    #[test]
    fn footprint_limits_are_inclusive_and_never_wrap() {
        assert!(!coarsen_table(16));
        assert!(coarsen_table(17));
        assert!(limits::region_fits(1, 511, 512));
        assert!(!limits::region_fits(1, 511, 513));
        assert!(!limits::region_fits(1, usize::MAX, 1));
        assert!(limits::footprint_fits(Some(16384)));
        assert!(!limits::footprint_fits(Some(16385)));
        assert!(!limits::footprint_fits(None));
    }

    #[test]
    fn encoding_chunks_cross_the_limit_and_saturate_without_short_writes() {
        use std::io::Write;

        let mut length = Length(MAX_FOOTPRINT_BYTES - 1);
        assert_eq!(length.write(b"x").unwrap(), 1);
        assert!(limits::footprint_fits(Some(length.0)));
        assert_eq!(length.write(b"y").unwrap(), 1);
        assert!(!limits::footprint_fits(Some(length.0)));

        let mut length = Length(usize::MAX - 1);
        assert_eq!(length.write(b"xy").unwrap(), 2);
        assert_eq!(length.0, usize::MAX);
        assert_eq!(length.write(b"z").unwrap(), 1);
        assert_eq!(length.0, usize::MAX);
    }

    #[test]
    fn raw_bounds_precede_the_encoded_region_limit() {
        use range::{Check, encoded_too_large, range_check};
        assert_eq!(range_check(1024, None, None), Check::Measure);
        assert_eq!(range_check(1024, None, Some(b"x")), Check::Coarsen);
        assert_eq!(range_check(1022, Some(b"x"), Some(b"x")), Check::Measure);
        assert_eq!(range_check(1021, Some(b"x"), Some(b"x\0")), Check::Measure);
        assert_eq!(range_check(1021, Some(b"x\0"), Some(b"x")), Check::Coarsen);
        assert_eq!(range_check(usize::MAX, Some(b"x"), Some(b"y")), Check::Coarsen);
        assert!(!encoded_too_large(Some(1024)));
        assert!(encoded_too_large(Some(1025)));
        assert!(!encoded_too_large(None));
    }

    #[test]
    fn nested_footprint_encoding_preserves_the_outer_point_and_the_next_miss() {
        use rtdb_storage_encoding::row_key::{row_key, with_row_key};

        let region = ClaimRegion::Row { table: TableRef::new("app", "rows"), iid: Iid::MAX, standing: true };
        let expected = ClaimFootprint::from_regions([region.clone()]);
        with_row_key(b"stock", b"item", |outer| {
            assert_eq!(ClaimFootprint::from_regions([region.clone()]), expected);
            with_row_key(b"other", b"item", |inner| {
                assert_ne!(inner, outer);
                assert_eq!(encoded_len(&region).unwrap(), serde_json::to_vec(&region).unwrap().len());
            });
            assert_eq!(outer, row_key(b"stock", b"item"));
        });
        with_row_key(b"", b"", |key| assert_eq!(key, &[0, 1]));
        assert_eq!(ClaimFootprint::from_regions([region]), expected);
    }

    #[test]
    fn escaped_region_size_is_independent_of_previous_encodings() {
        for width in [256, 1, 200, 0] {
            let region = ClaimRegion::IndexRange {
                table: TableRef::new("public", "docs"),
                index: "\0".repeat(width),
                lower: None,
                upper: None,
            };
            let size = serde_json::to_vec(&region).unwrap().len();
            assert_eq!(encoded_len(&region).unwrap(), size);
            assert_eq!(oversized_or_invalid(&region), size > 1024);
        }
    }

    #[test]
    fn a_row_claimed_without_the_field_covers_its_ended_versions() {
        let row = |standing| ClaimRegion::Row { table: TableRef::new("app", "rows"), iid: Iid::MAX, standing };
        let whole = serde_json::to_string(&row(false)).unwrap();
        assert!(!whole.contains("standing"), "{whole}");
        assert_eq!(serde_json::from_str::<ClaimRegion>(&whole).unwrap(), row(false));
        let standing = serde_json::to_string(&row(true)).unwrap();
        assert_eq!(serde_json::from_str::<ClaimRegion>(&standing).unwrap(), row(true));
    }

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
}
