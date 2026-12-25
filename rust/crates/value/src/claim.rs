//! Passive, bounded read footprints.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::id::{Iid, TableRef};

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
    encoded_len(region).is_ok_and(|len| len > MAX_REGION_BYTES)
}

fn fits_footprint(regions: &BTreeSet<ClaimRegion>) -> bool {
    encoded_len(regions).is_ok_and(|len| len <= MAX_FOOTPRINT_BYTES)
}

fn encoded_len(value: &impl Serialize) -> serde_json::Result<usize> {
    crate::scratch::with_bytes(|bytes| {
        serde_json::to_writer(&mut *bytes, value)?;
        Ok(bytes.len())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_footprint_encoding_preserves_the_outer_point_and_the_next_miss() {
        use crate::place::{row_key, with_row_key};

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
        with_row_key(b"", b"", |key| assert_eq!(key, &[0, 0]));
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
            assert_eq!(oversized_or_invalid(&region), size > MAX_REGION_BYTES);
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
