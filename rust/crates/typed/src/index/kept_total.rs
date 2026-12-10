//! Admissions and payload-free contributions retained by total indexes on erase.

use std::collections::BTreeSet;

use rtdb_value::index_key::{ordered_field, ordered_place};
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, id::TableRef};
use serde::{Deserialize, Serialize};

use super::{projection::{Kind as ProjectionKind, Ordered, Projection, RowImage, SumColumn}, section::Summary};

/// What data the table's erasable units cover.
/// A typed row with whole-row unit membership covers every application column.
#[derive(Clone, Copy)]
pub enum ErasedColumns<'a> {
    WholeRow,
    Columns(&'a BTreeSet<String>),
}

impl ErasedColumns<'_> {
    fn covers(self, column: &str) -> bool {
        match self {
            Self::WholeRow => true,
            Self::Columns(columns) => columns.contains(column),
        }
    }
}

/// A total projection admitted to survive removal of its contributing row payloads.
/// Construct this from the table's unit coverage at declaration admission.
pub struct KeptTotal<'a> {
    partitions: &'a [String],
    group_by: &'a [String],
    sums: &'a [SumColumn],
}

impl<'a> KeptTotal<'a> {
    pub fn admit(projection: &'a Projection, erased: ErasedColumns<'_>) -> Result<Self> {
        let ProjectionKind::Ordered(Ordered::KeptTotal { group_by } | Ordered::ExpiryFoldedTotal { group_by, .. }) = &projection.kind else {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Only a total can keep erased contributions"));
        };
        let reads = projection.partitions.iter().chain(group_by).chain(&projection.filters).map(String::as_str)
            .chain(projection.sums.iter().map(SumColumn::name));
        if reads.into_iter().any(|column| erased.covers(column)) {
            let kind = Kind::Incorrect(IncorrectKind::ErasedAggregateField);
            return Err(Anomaly::from_code(kind.code(), "A kept total reads a field covered by erasable units"));
        }
        Ok(Self { partitions: &projection.partitions, group_by, sums: &projection.sums })
    }

    /// Derive only the admitted group and measures. A carry has no id, version,
    /// source value array, unit, filter payload or router key.
    pub fn contribution(&self, row: &dyn RowImage) -> Option<KeptContribution> {
        let mut group = ordered_place(row.place());
        for column in self.partitions.iter().chain(self.group_by) {
            if !ordered_field(&row.field(column), &mut group) { return None; }
        }
        let sums = self.sums.iter().map(|column| column.unscaled(row)).collect();
        Some(KeptContribution { group, summary: Summary { rows: 1, length: 0, sums } })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptContribution {
    group: Vec<u8>,
    summary: Summary,
}

impl KeptContribution {
    pub fn group(&self) -> &[u8] { &self.group }
    pub fn summary(&self) -> &Summary { &self.summary }
}

/// Receipt evidence identifies the kept total without disclosing any group
/// key, measure value, or erased subject.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct KeptTotalIdentity {
    pub database: [u8; 16],
    pub table: TableRef,
    pub index: String,
    pub generation: u64,
    pub projection: [u8; 32],
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::projection::VersionId;
    use rtdb_value::index_key::FieldValue;

    struct Row;
    impl RowImage for Row {
        fn place(&self) -> &[u8] { b"home" }
        fn id(&self) -> &[u8] { panic!("a carry must not read the row id") }
        fn version(&self) -> VersionId { panic!("a carry must not read the source version") }
        fn field(&self, column: &str) -> FieldValue<'_> {
            match column {
                "public_value" => FieldValue::Int64(17),
                "public_decimal" => FieldValue::Decimal(-12345),
                _ => panic!("a carry read an erased field"),
            }
        }
    }

    fn total(group_by: &[&str], sums: &[&str]) -> Projection {
        Projection {
            kind: ProjectionKind::Ordered(Ordered::KeptTotal { group_by: group_by.iter().map(|column| (*column).into()).collect() }),
            partitions: Vec::new(), filters: Vec::new(),
            sums: sums.iter().map(|column| SumColumn::Int64((*column).into())).collect(), backfills: None,
        }
    }

    #[test]
    fn a_kept_total_refuses_erased_measures_and_group_keys() {
        let erased = BTreeSet::from(["secret".into()]);
        let kind = Kind::Incorrect(IncorrectKind::ErasedAggregateField);
        for invalid in [total(&[], &["secret"]), total(&["secret"], &[])] {
            let Err(error) = KeptTotal::admit(&invalid, ErasedColumns::Columns(&erased)) else { panic!("accepted an erased field"); };
            assert_eq!(error.kind, kind);
        }
        let invalid = total(&[], &["public_value"]);
        assert!(KeptTotal::admit(&invalid, ErasedColumns::WholeRow).is_err());
    }

    #[test]
    fn a_controlled_total_carry_contains_only_its_admitted_group_and_summary() {
        let count = total(&[], &[]);
        let carry = KeptTotal::admit(&count, ErasedColumns::WholeRow).unwrap().contribution(&Row).unwrap();
        assert_eq!(carry.group(), ordered_place(b"home").as_slice());
        assert_eq!(carry.summary(), &Summary { rows: 1, length: 0, sums: vec![] });

        let erased = BTreeSet::from(["secret".into()]);
        let sum = total(&["public_value"], &["public_value"]);
        let carry = KeptTotal::admit(&sum, ErasedColumns::Columns(&erased)).unwrap().contribution(&Row).unwrap();
        assert_eq!(carry.summary(), &Summary { rows: 1, length: 0, sums: vec![17] });
    }

    #[test]
    fn a_kept_decimal_total_carries_only_uncovered_coefficients() {
        let mut projection = total(&[], &[]);
        projection.sums = vec![SumColumn::Decimal { column: "public_decimal".into(), precision: 8, scale: 2 }];
        let covered = BTreeSet::from(["public_decimal".into()]);
        let Err(error) = KeptTotal::admit(&projection, ErasedColumns::Columns(&covered)) else { panic!("accepted a covered decimal") };
        assert_eq!(error.kind, Kind::Incorrect(IncorrectKind::ErasedAggregateField));

        let uncovered = BTreeSet::from(["secret".into()]);
        let carry = KeptTotal::admit(&projection, ErasedColumns::Columns(&uncovered)).unwrap().contribution(&Row).unwrap();
        assert_eq!(carry.group(), ordered_place(b"home").as_slice());
        assert_eq!(carry.summary(), &Summary { rows: 1, length: 0, sums: vec![-12345] });
    }
}
