use rtdb_typed_model::{
    filter::{Keyset, OrderKey, Predicate}, model::{ColumnType, F32, F64, IndexKind, Row, TableDef, Value},
    query::{Nearness, RankedPage, RankedPageMeta, Staged, VectorServed},
};

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::coord::TimedCut;

mod aggregate;
pub mod equijoin;
pub mod group_page;
pub mod join_chain;
pub mod join_read;
pub mod join_traversal;
pub mod resumable;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_frontier;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod whole_answer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pair_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod region_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod leaf_walk;
mod rank_windows;
pub use rank_windows::RankQuery;
mod ranked;
mod fuse;
mod spatial;
pub mod tuple_expr;
mod vector;
pub mod window;

pub use aggregate::{AggregateMerger, MergedAggregate};
pub use ranked::RankedWindow;
pub(crate) use spatial::leaf_place;
pub use spatial::{LeafOrder, SpatialProbe};
pub use vector::{VectorCandidate, VectorCandidates, VectorRanking, VectorStatistics};

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::{
        filter::{Column, ValidSelect}, model::{ColumnDef, IndexDef, TableName, ValidTime},
        query::{
            checked_within, narrow_vector, AggregateFold, AggregateFragment, Answer, Group, LiveRows, Measure,
            Projection, Query, Shape,
        },
        workspace::Workspace,
    };
    use rtdb_value::{coord::Cut, timestamp::Timestamp};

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
            primary_key: vec!["_id".into()], place_by: None,
        }
    }

    #[test]
    fn section_runs_match_scalar_weights_across_fragments_and_null_keys() {
        let shape = Shape::Aggregate {
            group_by: vec!["body".into()],
            measures: vec![Measure::Count, Measure::Sum("n".into()), Measure::Min("n".into()), Measure::Max("n".into())],
        };
        let Shape::Aggregate { group_by, measures } = &shape else { unreachable!() };
        let fields = |key, n| BTreeMap::from([("body".into(), key), ("n".into(), n)]);
        let a = fields(Value::Null, Value::Int64(i64::MAX));
        let b = fields(Value::Null, Value::Int64(1));
        let c = fields(Value::Utf8("empty".into()), Value::Null);
        let d = fields(Value::Null, Value::Int64(-1));
        let state = &mut Workspace::default();
        let mut scalar = AggregateFold::new(group_by, measures);
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let w = |rows| LiveRows::new(rows).unwrap();
        for page in [vec![(&a, w(1)), (&b, w(2)), (&c, w(3)), (&c, w(4))], vec![(&d, w(2))]] {
            let mut section = AggregateFold::new(group_by, measures);
            section.push_section(&page, state).unwrap();
            for (fields, weight) in page { scalar.push_repeated(fields, weight, state).unwrap(); }
            assert!(merger.push_bounded(AggregateFragment::Groups(section.finish_fragment()), 2, state).unwrap());
        }
        assert_eq!(merger.finish(), MergedAggregate::Groups(scalar.finish()));
    }

    #[test]
    fn float_sums_are_exact_for_any_row_order_and_match_the_maintained_sum() {
        use rtdb_typed_model::maintained::Cell;
        use crate::maintained::{Groups, Reduction};

        let (keys, measures) = (vec![], vec![Measure::Sum("x".into())]);
        let fields = |x: f64| BTreeMap::from([("x".to_string(), Value::Float64(F64(x)))]);
        // The fresh fold reads the live rows; the maintained state also sees
        // an inserted and retracted pair that nets to nothing.
        let inputs = [(1e16, 1), (1.0, 1), (-1e16, 1), (0.1, 3), (2.5, 2), (2.5, -2)];
        let mut seen = Vec::new();
        for rotation in 0..inputs.len() {
            let mut fold = AggregateFold::new(&keys, &measures);
            let mut maintained = Groups::<(), ()>::new(vec![Reduction::Sum]);
            let rotated = inputs.iter().cycle().skip(rotation).take(inputs.len());
            for &(x, weight) in rotated.clone().filter(|i| i.0 != 2.5) {
                fold.push_repeated(&fields(x), LiveRows::new(weight).unwrap(), &mut Workspace::default()).unwrap();
            }
            // Maintained multiplicities stay legal: insertions before retractions.
            for &(x, weight) in rotated.clone().filter(|i| i.1 > 0).chain(rotated.filter(|i| i.1 < 0)) {
                maintained.change((), &[Cell::Float(F64(x))], weight).unwrap();
            }
            let Value::Float64(F64(fresh)) = fold.finish()[0].measures[0] else { panic!("a float sum") };
            let mut published = None;
            maintained.finish(None, |_, cells, w| if w > 0 { published = Some(cells.to_vec()); }).unwrap();
            assert_eq!(published, Some(vec![Cell::Float(F64(fresh))]));
            seen.push(fresh.to_bits());
        }
        seen.dedup();
        assert_eq!(seen.len(), 1);
        // A sum over no contributor is null, not zero.
        assert_eq!(AggregateFold::new(&keys, &measures).finish()[0].measures, vec![Value::Null]);
    }

    fn query(shape: Shape) -> Query {
        Query {
            predicate: Predicate { table: def().table, places: BTreeSet::from([b"p".to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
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
        let Answer::Rows { rows: page, resume } = crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap() else { panic!("rows") };
        assert_eq!(page.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"d".to_vec()]);
        assert_eq!(resume, Some(Keyset(vec![Value::Int64(2), Value::Id(b"d".to_vec())])));
    }

    #[test]
    fn an_integer_sum_that_overflows_answers_null() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count, Measure::Sum("n".into())] });
        assert_eq!(crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Int64(2), Value::Null] }]));
    }

    #[test]
    fn an_integer_sum_converts_only_after_all_values_contribute() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, ""), row(b"c", b"p", -1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        assert_eq!(crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), Answer::Groups(vec![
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
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), expected);
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().rev().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), expected);
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), std::iter::once((&rows[3].0, &rows[3].1)), &mut Workspace::default()).unwrap(),
            Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Null] }]));
    }

    fn cut(position: u64) -> TimedCut {
        TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(10) }
    }

    fn vector_def() -> TableDef {
        let mut def = def();
        def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        def.indexes.push(IndexDef { name: "by_v".into(), kind: IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace } });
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
        read.predicate.places.insert(b"q".to_vec());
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
        use crate::maintained::{VectorLegSpec, VectorRowState, exact_vector_state};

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
        let leg = VectorLegSpec::from_query(read.clone(), "v", 2, true).unwrap();
        assert!(VectorLegSpec::from_query(read.clone(), "v", 3, true).is_err());
        let visible = [vector_row(b"same", b"p", [1.0, 0.0])];
        let (page, report) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(report.beyond, 0);
        assert_eq!(exact_vector_state(&visible[0].0, "v", &rounded, leg.within, |_| true),
            Ok(VectorRowState::Candidate(page.rows[0].1)));
        for near in [None, Some(Nearness::Approximate { recall: F64(0.9) })] {
            let read = vector_query(near);
            assert!(read.check(&vector_def()).is_ok());
            assert!(VectorLegSpec::from_query(read, "v", 2, true).is_err());
        }
        let Shape::Vector { vector, .. } = &mut read.shape else { unreachable!() };
        vector.fill(F32(0.0));
        assert!(read.check(&vector_def()).is_err());
        assert!(VectorLegSpec::from_query(read, "v", 2, true).is_err());
    }

    #[test]
    fn vector_snapshot_seed_promotion_and_refill_agree_across_a_full_page_of_ties() {
        use crate::maintained::{
            ExactVectorCounter, RankedChangeEvent, RankedChangePage, RankedCommitGroup, RankedEntry, RankedProjection,
            RankedSeedPage, RankedSeedSession, RankedSeedStep, RankedSnapshot, RankedStateSpec, RankedStateStep,
            VectorLegSpec,
        };
        use rtdb_typed_model::maintained::RankedIndexVersion;
        use rtdb_typed_model::read::AdapterOrigin;

        let mut read = with_ceiling(vector_query(Some(Nearness::Exact)), 1.0, 127);
        let Shape::Vector { project, .. } = &mut read.shape else { unreachable!() };
        let projection = RankedProjection::columns(["body".into()].into());
        *project = projection.output.clone();
        let spec = RankedStateSpec::Vector {
            leg: VectorLegSpec::from_query(read.clone(), "v", 2, true).unwrap(),
            limit: 127, lookahead: 2, projection,
        };
        let rows: Vec<_> = (0u16..132).map(|i| {
            let place = if i % 2 == 0 { b"p" } else { b"q" };
            let row = vector_row(&(i / 2).to_be_bytes(), place, [0.0, 1.0]).0;
            (row, AdapterOrigin::Committed { database: None, position: u64::from(i) + 1 })
        }).collect();
        let def = vector_def();
        let page = |query: &Query, deleted: usize| {
            query.check(&def).unwrap();
            let (_, mut ranking) = query.vector_rank(&def, cut(200 + deleted as u64), [3; 32]).unwrap();
            for (row, origin) in rows[deleted..].iter().rev() {
                ranking.add(row, origin, None, &mut Workspace::unlimited()).unwrap();
            }
            let meta = RankedPageMeta {
                index_version: RankedIndexVersion {
                    table_generation: 1, projection_identity: [3; 32], router_generation: None,
                },
                text_served: None,
            };
            let Answer::Nearest { page, served } = ranking.finish_bounded(None, Some(meta), 0).unwrap()
                else { panic!() };
            (page, served)
        };
        let fresh = |deleted| {
            let (page, served) = page(&read, deleted);
            RankedSnapshot::Vector {
                truncated: page.resume.is_some(),
                entries: page.rows.into_iter().map(|((row, origin), score)| (RankedEntry { row, origin }, score)).collect(),
                served: ExactVectorCounter::new(served.examined, served.beyond, Some(F64(1.0))),
            }
        };
        let seed = |deleted| {
            let mut session = RankedSeedSession::new(spec.clone(), 1 << 22).unwrap();
            let mut pages = 0;
            while let RankedSeedStep::Read { leg_index, query, .. } = session.next_step() {
                let (page, served) = page(&query, deleted);
                let input = RankedSeedPage::from(page);
                session.ranked_growth_bytes(leg_index, &input).unwrap();
                session.ingest_ranked_page(leg_index, input, Some(served)).unwrap();
                pages += 1;
            }
            assert_eq!(pages, 2);
            session.finish().unwrap()
        };
        let mut state = seed(0);
        assert_eq!(state.snapshot_answer(), fresh(0));
        let delete = |row: &Row| RankedChangePage {
            restored: false,
            groups: vec![RankedCommitGroup {
                erasure_clear: true,
                events: vec![RankedChangeEvent::Delete {
                    table: def.table.clone(), id: row.id.clone(), place: row.place.clone(), before: vec![row.clone()],
                }],
            }],
        };
        assert!(matches!(state.step_page(&delete(&rows[0].0)), RankedStateStep::Changed { .. }));
        assert_eq!(state.snapshot_answer(), fresh(1));
        assert!(matches!(state.step_page(&delete(&rows[1].0)), RankedStateStep::NeedsRefill(_)));
        assert_eq!(seed(2).snapshot_answer(), fresh(2));
    }

    fn with_ceiling(mut read: Query, ceiling: f64, limit: u32) -> Query {
        let Shape::Vector { within, limit: page, .. } = &mut read.shape else { unreachable!() };
        *within = Some(F64(ceiling));
        *page = limit;
        read
    }
}
