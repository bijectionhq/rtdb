use rtdb_typed_model::{filter::{Keyset, OrderKey, Predicate}, query::{Nearness, RankedPage, RankedPageMeta, Staged, VectorServed}};
use rtdb_schema::model::{ColumnType, F32, F64, IndexKind, Row, TableDef, Value};

use std::collections::{BTreeMap, BTreeSet};

use rtdb_storage_encoding::coord::TimedCut;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod region_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod leaf_walk;
mod rank_windows;
pub use rank_windows::RankQuery;
mod ranked;
mod fuse;
mod spatial;
mod vector;

pub use ranked::RankedWindow;
pub(crate) use spatial::leaf_place;
pub use spatial::{LeafOrder, SpatialProbe};
pub use vector::{VectorCandidate, VectorCandidates, VectorRanking, VectorStatistics};

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::{
        filter::{Column, ValidSelect},
        query::{
            checked_within, narrow_vector, AggregateFold, Answer, Group, LiveRows, Measure,
            Projection, Query, Shape,
        },
    };
    use rtdb_budget::workspace::Workspace;
    use rtdb_schema::model::{ColumnDef, IndexDef, TableName, ValidTime};
    use rtdb_storage_encoding::coord::Cut;
    use rtdb_value::timestamp::Timestamp;

    fn row(id: &[u8], place: &[u8], n: i64, body: &str) -> (Row, ()) {
        (Row {
            key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() },
            valid: ValidTime::ALWAYS, expires: None, units: BTreeSet::new(),
            columns: BTreeMap::from([("n".into(), Value::Int64(n)), ("body".into(), Value::Utf8(body.into()))]),
        }, ())
    }

    fn def() -> TableDef {
        TableDef {
            table: TableName::new("app", "docs").unwrap(),
            columns: vec![
                ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
                ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ],
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        }
    }

    #[test]
    fn float_sums_are_exact_for_any_row_order() {
        let (keys, measures) = (vec![], vec![Measure::Sum("x".into())]);
        let fields = |x: f64| BTreeMap::from([("x".to_string(), Value::Float64(F64(x)))]);
        let inputs = [(1e16, 1), (1.0, 1), (-1e16, 1), (0.1, 3)];
        let mut seen = Vec::new();
        for rotation in 0..inputs.len() {
            let mut fold = AggregateFold::new(&keys, &measures);
            let rotated = inputs.iter().cycle().skip(rotation).take(inputs.len());
            for &(x, weight) in rotated {
                fold.push_repeated(&fields(x), LiveRows::new(weight).unwrap(), &mut Workspace::default()).unwrap();
            }
            let Value::Float64(F64(fresh)) = fold.finish()[0].measures[0] else { panic!("a float sum") };
            seen.push(fresh.to_bits());
        }
        seen.dedup();
        assert_eq!(seen.len(), 1);
        // A sum over no contributor is null, not zero.
        assert_eq!(AggregateFold::new(&keys, &measures).finish()[0].measures, vec![Value::Null]);
    }

    fn query(shape: Shape) -> Query {
        Query {
            predicate: Predicate { table: def().table, partition_in: BTreeSet::from([b"p".to_vec()]), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All, filter: None },
            shape,
            staged: Staged::default(),
            section_after: None,
        }
    }

    #[test]
    fn a_truncated_page_resumes_at_its_last_row_and_skips_other_places() {
        let rows = vec![row(b"a", b"p", 3, ""), row(b"b", b"p", 1, ""), row(b"c", b"q", 2, ""), row(b"d", b"p", 2, "")];
        let order = vec![OrderKey { column: Column::Field("n".into()), descending: false }];
        let read = query(Shape::Rows { project: Projection::All, order: order.clone(), limit: 2, after: None });
        let Answer::Rows { rows: page, resume } = crate::sections::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap() else { panic!("rows") };
        assert_eq!(page.iter().map(|(row, _)| row.key.suffix.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"d".to_vec()]);
        assert_eq!(resume, Some(Keyset(vec![Value::Int64(2), Value::Id(b"d".to_vec())])));
    }

    #[test]
    fn an_integer_sum_that_overflows_answers_null() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count, Measure::Sum("n".into())] });
        assert_eq!(crate::sections::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Int64(2), Value::Null] }]));
    }

    #[test]
    fn an_integer_sum_converts_only_after_all_values_contribute() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, ""), row(b"c", b"p", -1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        assert_eq!(crate::sections::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), Answer::Groups(vec![
            Group { key: Vec::new(), measures: vec![Value::Int64(i64::MAX)] },
        ]));
    }

    #[test]
    fn a_floating_sum_folds_each_live_slice_in_row_key_order() {
        let mut def = def();
        def.columns[0].ty = ColumnType::Float64;
        let make = |id: &[u8], from, value| {
            let (mut row, extra) = row(id, b"p", 0, "");
            row.valid = ValidTime::new(from, Some(from + 1)).unwrap();
            row.columns.insert("n".into(), value);
            (row, extra)
        };
        let float = |value| Value::Float64(F64(value));
        let rows = [make(b"b", 0, float(1.0)), make(b"a", 1, float(-1e16)), make(b"a", 0, float(1e16)), make(b"c", 0, Value::Null)];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        let expected = Answer::Groups(vec![Group { key: Vec::new(), measures: vec![float(1.0)] }]);
        assert_eq!(crate::sections::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), expected);
        assert_eq!(crate::sections::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().rev().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), expected);
        assert_eq!(crate::sections::read::row_answer(&read, &def, read.predicate.spans_places(), std::iter::once((&rows[3].0, &rows[3].1)), &mut Workspace::default()).unwrap(),
            Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Null] }]));
    }

    fn cut(position: u64) -> TimedCut {
        TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(10) }
    }

    fn vector_def() -> TableDef {
        let mut def = def();
        def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        def.indexes.push(IndexDef { name: "by_v".into(), kind: IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPartition } });
        def
    }

    fn vector_row(id: &[u8], place: &[u8], vector: [f32; 2]) -> (Row, ()) {
        let (mut row, extra) = row(id, place, 0, "");
        row.columns.insert("v".into(), Value::Vector(vector.map(F32).to_vec()));
        (row, extra)
    }

    fn vector_query(near: Option<Nearness>) -> Query {
        let mut read = query(Shape::Vector {
            index: "by_v".into(), vector: vec![F32(1.0), F32(0.0)], near, project: Projection::All, limit: 1, after: None,
            within: None,
        });
        read.predicate.partition_in.insert(b"q".to_vec());
        read
    }

    fn vector_page(
        read: &Query, visible: &[(Row, ())], staged: &[(Row, ())],
    ) -> rtdb_value::error::Result<(RankedPage<(Row, ())>, VectorServed)> {
        let def = vector_def();
        read.check(&def).unwrap();
        let (_, mut ranking) = read.vector_rank(&def, cut(7), [3; 32]).unwrap();
        for (row, extra) in visible.iter().chain(staged) {
            ranking.add(row, extra, None, &mut Workspace::unlimited())?;
        }
        let Answer::Nearest { page, served } = ranking.finish().unwrap() else { panic!("expected nearest answer") };
        Ok((page, served))
    }

    #[test]
    fn exact_probe_checks_rounding_mode_dimensions_and_the_closed_zero_boundary() {
        let rounded = narrow_vector(&[1.0 + f64::EPSILON, f64::MIN_POSITIVE], 2).unwrap();
        assert_eq!(rounded, [1.0, 0.0]);
        assert!(narrow_vector(&[f64::MAX], 1).is_err());
        assert!(narrow_vector(&[1.0], 2).is_err());
        assert!(checked_within(Some(f64::NAN)).is_err());
        assert!(checked_within(Some(2.1)).is_err());
        assert_eq!(checked_within(Some(2.0)), Ok(Some(F64(2.0))));
        let mode = Nearness::Approximate { recall: F64(1.0) };
        let mut read = with_ceiling(vector_query(Some(mode)), -0.0, 1);
        let Shape::Vector { vector, .. } = &mut read.shape else { unreachable!() };
        *vector = rounded.iter().copied().map(F32).collect();
        let visible = [vector_row(b"same", b"p", [1.0, 0.0])];
        let (page, report) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(report.beyond, 0);
        for near in [None, Some(Nearness::Approximate { recall: F64(0.9) })] {
            let read = vector_query(near);
            assert!(read.check(&vector_def()).is_ok());
        }
        let Shape::Vector { vector, .. } = &mut read.shape else { unreachable!() };
        vector.fill(F32(0.0));
        assert!(read.check(&vector_def()).is_err());
    }

    fn with_ceiling(mut read: Query, ceiling: f64, limit: u32) -> Query {
        let Shape::Vector { within, limit: page, .. } = &mut read.shape else { unreachable!() };
        *within = Some(F64(ceiling));
        *page = limit;
        read
    }
}
