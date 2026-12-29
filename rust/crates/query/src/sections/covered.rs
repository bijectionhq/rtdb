//! Evaluate the part of a row predicate supported by a stored posting.

use std::collections::BTreeMap;

use rtdb_read::{filter::{Column, Filter}, summary_witness::aggregate_prefix::typed_value};
use rtdb_schema::model::{Row, Value};
use rtdb_storage_encoding::index_key::split_retained_field;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod covered_step;

/// The conjuncts that can be checked using an entry's id and covered filter fields.
pub(super) struct CoveredFilter<'a> {
    fields: &'a [String],
    terms: Vec<&'a Filter>,
}

impl<'a> CoveredFilter<'a> {
    pub(super) fn new(fields: &'a [String], filter: Option<&'a Filter>) -> Self {
        let covered = |column: &Column| covered_step::covered_column(
            matches!(column, Column::Id),
            matches!(column, Column::Field(name) if fields.contains(name)),
        );
        let mut terms = match filter {
            Some(filter) if filter.has_spatial() => rtdb_read::filter::needs::conjuncts(filter),
            Some(Filter::And(terms)) => terms.iter().collect(),
            single => single.into_iter().collect(),
        };
        terms.retain(|term| covered_step::covered_term(term.has_spatial(), term.references_only(&covered)));
        Self { fields, terms }
    }

    pub(super) fn matches_row(&self, row: &Row) -> bool {
        self.terms.iter().all(|term| term.matches(row))
    }

    /// Peels the retained filter fields from the front of `payload`, returning whether the covered terms hold and the
    /// remaining posting payload.
    pub(super) fn split_prefix<'p>(&self, id: &[u8], mut payload: &'p [u8]) -> Option<(bool, &'p [u8])> {
        use std::borrow::Cow;
        let mut values = BTreeMap::new();
        for name in self.fields {
            let (field, rest) = split_retained_field(payload)?;
            values.insert(name.as_str(), typed_value(field));
            payload = rest;
        }
        #[allow(clippy::indexing_slicing, clippy::unreachable, reason = "`new` keeps only the terms that read the id and these fields, and each field has a value above.")]
        let read = |column: &Column| match column {
            Column::Id => Cow::Owned(Value::Id(id.to_vec())),
            Column::Field(name) => Cow::Borrowed(&values[name.as_str()]),
            _ => unreachable!("a covered predicate reads only the id and indexed fields"),
        };
        Some((self.terms.iter().all(|term| term.matches_columns(&read)), payload))
    }

    pub(super) fn matches(&self, id: &[u8], mut payload: &[u8]) -> Option<bool> {
        use std::borrow::Cow;
        if self.terms.is_empty() { return Some(true); }
        let mut values = BTreeMap::new();
        for name in self.fields {
            let (field, rest) = split_retained_field(payload)?;
            values.insert(name.as_str(), typed_value(field));
            payload = rest;
        }
        if !payload.is_empty() { return None; }
        #[allow(clippy::indexing_slicing, clippy::unreachable, reason = "`new` keeps only the terms that read the id and these fields, and each field has a value above.")]
        let read = |column: &Column| match column {
            Column::Id => Cow::Owned(Value::Id(id.to_vec())),
            Column::Field(name) => Cow::Borrowed(&values[name.as_str()]),
            _ => unreachable!("a covered predicate reads only the id and indexed fields"),
        };
        Some(self.terms.iter().all(|term| term.matches_columns(&read)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use rtdb_index::{derive::ProjectableImage, projection::VersionId};
    use rtdb_read::filter::Compare;
    use rtdb_schema::model::{ColumnDef, ColumnType, F64, IndexDef, IndexKind, TableDef};
    use rtdb_typed_index::index_projection::{Image, projection};

    #[test]
    fn a_posting_checks_only_covered_conjuncts_outside_spatial_alternatives() {
        use rtdb_read::query::SpatialArea;

        let id = Filter::IsNull(Column::Id);
        let spatial = Filter::Spatial {
            column: "location".into(),
            area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(1.0) },
        };
        let filter = Filter::And(vec![
            Filter::And(vec![id.clone(), spatial.clone()]),
            Filter::Or(vec![id.clone(), spatial]),
            Filter::IsNull(Column::Field("missing".into())),
        ]);
        let fields = ["location".to_owned()];
        assert_eq!(CoveredFilter::new(&fields, Some(&filter)).terms, vec![&id]);
    }

    #[test]
    fn an_id_only_filter_leaves_the_entire_spatial_posting_intact() {
        let filter = Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![1]) };
        let covered = CoveredFilter::new(&[], Some(&filter));
        let posting = &[3, 5, 7][..];
        assert_eq!(covered.split_prefix(&[1], posting), Some((true, posting)));
        assert_eq!(covered.split_prefix(&[2], posting), Some((false, posting)));
        assert_eq!(CoveredFilter::new(&[], None).split_prefix(&[2], posting), Some((true, posting)));
    }

    #[test]
    fn a_test_on_the_covered_fields_is_the_test_on_the_row() {
        use rtdb_index::projection::FlatRouting;
        use rtdb_schema::model::ValidTime;

        let column = |name: &str, ty, backfill| ColumnDef { name: name.into(), ty, nullable: true, backfill };
        let added = [column("late", ColumnType::Float64, Some(Value::Float64(F64(-0.0))))];
        let def = TableDef {
            table: rtdb_schema::model::TableName::new("app", "notes").unwrap(),
            columns: vec![
                column("body", ColumnType::Utf8, None), column("score", ColumnType::Float64, None), column("note", ColumnType::Utf8, None),
            ],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let fields = ["score".to_owned(), "note".to_owned(), "late".to_owned()];
        let index = IndexDef { name: "search".into(), kind: IndexKind::Text {
            column: "body".into(), analyzer: Default::default(), filter_fields: fields.to_vec(),
        } };
        let held = projection(&def, &index, &added).unwrap();

        let floats: Vec<_> = [0, 1 << 63, 1.5_f64.to_bits(), f64::NAN.to_bits(), 0x7fff_ffff_ffff_ffff, u64::MAX].into_iter()
            .map(|bits| Value::Float64(F64(f64::from_bits(bits)))).chain([Value::Null]).collect();
        let texts = [Value::Utf8("\u{e9}".into()), Value::Utf8("e\u{301}".into()), Value::Utf8("x\0".repeat(40_000)), Value::Null];
        let mut tests = Vec::new();
        for (name, operands) in [("score", floats.as_slice()), ("late", floats.as_slice()), ("note", texts.as_slice())] {
            let column = Column::Field(name.into());
            tests.push(Filter::IsNull(column.clone()));
            for op in [Compare::Eq, Compare::Ne, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge] {
                tests.extend(operands.iter().map(|value| Filter::Compare { column: column.clone(), op, value: value.clone() }));
            }
        }
        for score in &floats {
            for note in &texts {
                let row = Row {
                    key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![1] }, units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
                    columns: BTreeMap::from([("score".into(), score.clone()), ("note".into(), note.clone())]),
                };
                let mut shown = row.clone();
                shown.columns.insert("late".into(), Value::Float64(F64(-0.0)));
                let image = Image { row, version: VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 } };
                let entries = held.derive(&image.project(&added), &FlatRouting).entries;
                let [(_, payload, _)] = entries.as_slice() else { panic!("an empty text has one document entry") };
                for test in &tests {
                    let covered = CoveredFilter::new(&fields, Some(test));
                    assert_eq!(covered.matches(&[1], payload), Some(test.matches(&shown)), "{test:?}");
                }
            }
        }
    }
}
