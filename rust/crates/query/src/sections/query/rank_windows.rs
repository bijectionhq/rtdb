//! The ranked windows that a query opens over candidates.

use rtdb_schema::model::{IndexKind, Row, TableDef, TableName};
use rtdb_read::query::{
        fuse::{invalid_fuse_legs, largest_fuse_key, scored_candidates, FuseLegs}, other_shape,
        ranked::{ranked_step::RankOrder, After}, Answer, FusedHit, Nearness, Projection, Query, RankedPage,
        ReadFootprint, Shape,
    };
use rtdb_storage_encoding::coord::{Cut, TimedCut};
use rtdb_value::error::{Anomaly, Result};

use rtdb_budget::admission::Admission;
use super::{
    fuse::{collect_fuse_legs, fused_side_bytes}, vector::VectorBudget, RankedWindow, VectorCandidates, VectorRanking,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rank_windows_w40_step;

/// What executes a ranked query: each window admits, orders and cuts the hits of one page.
pub trait RankQuery {
    /// A page of a spatial read, bound to the cut and the generation of its source.
    fn spatial_window<R: Clone>(&self, cut: TimedCut, generation: [u8; 32]) -> Result<RankedWindow<'_, R>>;
    /// The window of a recorded spatial page, at its logical boundary.
    fn spatial_replay_window<R: Clone>(&self, cut: Cut, def: &TableDef) -> Result<RankedWindow<'_, R>>;
    /// A page of a text read.
    fn text_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], candidates: [u8; 32],
    ) -> Result<RankedWindow<'_, R>>;
    /// The window of a recorded text page, at its logical boundary.
    fn text_replay_window<R: Clone>(&self, cut: Cut) -> Result<RankedWindow<'_, R>>;
    /// The candidates and the ranking of a vector read.
    fn vector_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut, generation: [u8; 32],
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)>;
    /// The candidates and the ranking of a recorded vector page, at its logical boundary.
    fn vector_replay_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut,
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)>;
    /// One page fused from the ranked windows of its components.
    #[allow(clippy::too_many_arguments)]
    fn fuse_rank_bounded<'a, R: Clone + Eq + 'a>(
        &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
        answers: impl IntoIterator<Item = &'a Answer<(Row, R)>>,
        max_page_bytes: Option<u64>, nullable: impl Fn(&TableName, &str) -> bool, budget: &mut impl Admission,
    ) -> Result<Answer<(Row, R)>>;
}

impl RankQuery for Query {
    fn spatial_window<R: Clone>(&self, cut: TimedCut, generation: [u8; 32]) -> Result<RankedWindow<'_, R>> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        let ranking = self.spatial_ranking(cut, *limit)?;
        RankedWindow::new(RankOrder::Spatial, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    fn spatial_replay_window<R: Clone>(&self, cut: Cut, def: &TableDef) -> Result<RankedWindow<'_, R>> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        let valid = self.predicate.valid;
        let footprint = (&self.predicate).into();
        if !rank_windows_w40_step::resumes_at_version(def.valid_time(), matches!(valid, rtdb_read::filter::ValidSelect::At(_))) {
            return Ok(RankedWindow::replay(RankOrder::Spatial, cut, after.as_ref(), project, *limit, footprint, valid));
        }
        // Spatial ties order by origin before valid start, so a later hit can have an earlier start.
        let after = after.as_ref().map(|cursor| After::Version(&cursor.position));
        Ok(RankedWindow::at_position(RankOrder::Spatial, cut, [0; 32], [0; 32], after, project, *limit, footprint))
    }

    fn text_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], candidates: [u8; 32],
    ) -> Result<RankedWindow<'_, R>> {
        let Shape::Text { index, query, project, limit, after } = &self.shape else { return Err(other_shape()) };
        let ranking = self.ranked_digest(cut, project, *limit, (0u8, index, query, candidates));
        RankedWindow::new(RankOrder::Descending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    fn text_replay_window<R: Clone>(&self, cut: Cut) -> Result<RankedWindow<'_, R>> {
        let Shape::Text { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        Ok(RankedWindow::replay(RankOrder::Descending, cut, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid))
    }

    fn vector_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut, generation: [u8; 32],
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
        vector_rank_in(self, def, cut, Some(generation))
    }

    fn vector_replay_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut,
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
        vector_rank_in(self, def, cut, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn fuse_rank_bounded<'a, R: Clone + Eq + 'a>(
        &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
        answers: impl IntoIterator<Item = &'a Answer<(Row, R)>>,
        max_page_bytes: Option<u64>, nullable: impl Fn(&TableName, &str) -> bool, budget: &mut impl Admission,
    ) -> Result<Answer<(Row, R)>> {
        let Shape::Fuse { components, limit, after } = &self.shape else { return Err(other_shape()) };
        let ceilings = Query::fuse_ceilings(components, column)?;
        let report_slot = size_of::<Option<rtdb_read::query::VectorServed>>() + size_of::<bool>() + size_of::<ReadFootprint>();
        budget.charge((components.len() * report_slot) as u64)?;
        let FuseLegs { candidates, footprints, served, truncated } = collect_fuse_legs(components, answers.into_iter(), budget)?;
        let candidates = scored_candidates(components, &ceilings, candidates)?;
        // A byte cutoff retains a position even if the heap copies no row.
        if max_page_bytes.is_some() { budget.charge(largest_fuse_key(&candidates) as u64)?; }
        // Keep the original ranking digest. Each hit uses its table's projection
        // for heap admission, independently of the digest's outer projection.
        let projects = Projection::fused_by_table(components.iter().map(|leg| (&leg.predicate.table, &leg.project)));
        let project = &Projection::All;
        let mut window = match generation {
            Some(generation) => {
                let ranks: Vec<_> = candidates.iter().map(|(key, _, score, ranks)| (key, score, ranks)).collect();
                let ranking = self.ranked_digest(cut, project, *limit, (3u8, components, &truncated, ranks));
                RankedWindow::new(RankOrder::Fused, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())?
            }
            None => RankedWindow::replay(RankOrder::Fused, cut.basis, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid),
        }.with_max_page_bytes(max_page_bytes);
        for ((table, ..), (row, extra), score, ranks) in candidates {
            window.add_fused(table, row, (table, extra, ranks), score, projects.get(table).ok_or_else(invalid_fuse_legs)?,
                |name| nullable(table, name), budget)?;
        }
        let final_footprint = self.fused_footprint(&footprints);
        let side_bytes = fused_side_bytes(&footprints, &served, &truncated);
        let RankedPage { rows, resume, footprint, .. } = window.finish_bounded(None, Some(final_footprint), None, side_bytes)?;
        let rows = rows.into_iter().map(|((row, (table, extra, ranks)), score)| {
            budget.charge((table.schema.len() + table.name.len()) as u64)?;
            Ok((FusedHit { table: table.clone(), row: (row, extra.clone()), ranks }, score))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Answer::Fused { page: RankedPage { rows, resume, footprint, meta: None }, served, truncated, footprints })
    }
}

fn vector_rank_in<'q, R: Clone>(
    query: &'q Query, def: &'q TableDef, cut: TimedCut, generation: Option<[u8; 32]>,
) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
    let Shape::Vector { index, vector, near, project, limit, after, within } = &query.shape else { return Err(other_shape()) };
    let Some(IndexKind::Vector { column, filter_fields, recall, .. }) = def.index(index).map(|index| &index.kind) else {
        return Err(Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "The vector query has no declared index"));
    };
    let mode = Nearness::resolve(*near, *recall);
    let window = match generation {
        Some(generation) => {
            let cursor_layout = rtdb_read::query::query_step::vector_cursor_layout(
                def.valid_time(), matches!(query.predicate.valid, rtdb_read::filter::ValidSelect::At(_)),
            );
            let ranking = query.ranked_digest(cut, project, *limit, (cursor_layout, index, vector, mode, within));
            RankedWindow::new(RankOrder::Ascending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&query.predicate).into())?
        }
        None => RankedWindow::replay(RankOrder::Ascending, cut.basis, after.as_ref(), project, *limit, (&query.predicate).into(), query.predicate.valid),
    };
    let candidates = VectorCandidates::new(&query.predicate, filter_fields, cut.system_time.0, vector.len(), &query.staged);
    Ok((candidates, VectorRanking {
        column, probe: rtdb_index::router::CosineProbe::new(vector), mode, window, examined: 0,
        tests: rtdb_read::filter::SpatialTests::new(&query.predicate).map_err(rtdb_read::read::invalid_predicate)?,
        within: *within, beyond: 0,
        budget: if mode.requires_exact() { VectorBudget::Exact } else { VectorBudget::Flat },
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use rtdb_budget::workspace::Workspace;
    use rtdb_read::{
        filter::{Column, Compare, Filter, Predicate, ValidSelect},
        query::{Nearness, Projection, RankedPage, Shape, Staged, VectorRoute, VectorServed},
    };
    use rtdb_schema::model::{ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, Row, TableDef, TableName, ValidTime, Value};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_value::{error::public, timestamp::Timestamp};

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

    fn row(id: &[u8], place: &[u8], n: i64, body: &str) -> (Row, ()) {
        (Row {
            key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() }, units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("n".into(), Value::Int64(n)), ("body".into(), Value::Utf8(body.into()))]),
        }, ())
    }

    fn query(shape: Shape) -> Query {
        Query {
            predicate: Predicate { table: def().table, partition_in: BTreeSet::from([b"p".to_vec()]), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All, filter: None },
            shape,
            staged: Staged::default(),
            section_after: None,
        }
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

    #[test]
    fn vector_second_pass_skips_empty_places_only_after_ordered_admission() {
        use rtdb_index::{
            projection::{VersionId, vector_cell_prefix},
            ranked_sections::RankedSectionsAtPlace,
            section::{EraseMask, IndexRead, Section, Sign, SignedEntry, Summary, ValidSlice},
        };
        use rtdb_storage_encoding::index_key::ordered_bytes;

        let posting = |place: u8| {
            let version = VersionId { iid: [place; 16], system_from: 1, version: 1, ordinal: 0 };
            let mut key = vector_cell_prefix(&[place], 0, &[]);
            ordered_bytes(b"id", &mut key);
            version.encode(&mut key);
            ValidSlice { from: 1, to: 20 }.append(&mut key);
            let mut payload = vec![0];
            payload.extend(20_i64.to_be_bytes());
            SignedEntry { key, version, at: 1, time: 1, sign: Sign::Plus, payload, summary: Summary::default() }
        };
        let mut corrupt = posting(b'z');
        corrupt.payload.remove(0);
        let held = [Section::new(vec![posting(b'p'), posting(b'q'), posting(b'r'), corrupt])];
        let mask = EraseMask::new([posting(b'q').version]);
        let sections = IndexRead::new(&held, 7, &mask);
        let read = vector_query(Some(Nearness::Exact));
        let definition = vector_def();
        let (plan, _) = read.vector_rank::<()>(&definition, cut(7), [3; 32]).unwrap();
        let mut sources: Vec<_> = [b"a", b"p", b"q", b"r"].into_iter().map(|place| RankedSectionsAtPlace {
            place, sections,
        }).collect();
        let keys = |sources: &[RankedSectionsAtPlace<'_>]| sources.iter()
            .flat_map(|source| plan.score(source)).map(|hit| hit.unwrap().key).collect::<Vec<_>>();
        let expected = keys(&sources);
        plan.retain_scoring_sources(&mut sources).unwrap();
        assert_eq!(sources.iter().map(|source| source.place[0]).collect::<Vec<_>>(), b"pr");
        assert_eq!(keys(&sources), expected);
        let rebuilt = [Section::new(vec![posting(b'q'), posting(b'p'), posting(b'r')])];
        let changed = EraseMask::new([posting(b'p').version, posting(b'q').version]);
        let mut replacement: Vec<_> = [b"a", b"p", b"q", b"r"].into_iter().map(|place| RankedSectionsAtPlace {
            place, sections: IndexRead::new(&rebuilt, 7, &changed),
        }).collect();
        plan.retain_scoring_sources(&mut replacement).unwrap();
        assert_eq!(replacement.iter().map(|source| source.place[0]).collect::<Vec<_>>(), b"r");
        assert_eq!(keys(&replacement), expected[1..]);
        assert_eq!(keys(&sources), expected);
        sources.push(RankedSectionsAtPlace { place: b"z", sections });
        assert!(plan.retain_scoring_sources(&mut sources).is_err());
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
    fn typed_vector_ranking_preserves_cosine_distances() {
        let mut query = vector_query(Some(Nearness::Exact));
        let Shape::Vector { limit, .. } = &mut query.shape else { unreachable!() };
        *limit = 3;
        let candidates = [
            vector_row(b"opposite", b"q", [-2.0, 0.0]),
            vector_row(b"orthogonal", b"q", [0.0, 3.0]),
            vector_row(b"aligned", b"q", [2.0, 0.0]),
        ];
        let (page, served) = vector_page(&query, &candidates, &[]).unwrap();
        let scores: Vec<_> = page.rows.iter().map(|((row, ()), score)| (row.key.suffix.as_slice(), score.0)).collect();
        assert_eq!(scores, [(b"aligned".as_slice(), 0.0), (b"orthogonal".as_slice(), 1.0), (b"opposite".as_slice(), 2.0)]);
        assert!(served.exact);
    }

    #[test]
    fn exact_vector_eligibility_precedes_distance_ties_and_recall_cannot_hide_a_nearer_row() {
        let mut read = vector_query(Some(Nearness::Exact));
        read.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: Compare::Ne, value: Value::Id(b"hidden".to_vec()),
        });
        let rows = [
            vector_row(b"hidden", b"p", [1.0, 0.0]),
            vector_row(b"z", b"p", [0.0, 1.0]),
            vector_row(b"a", b"q", [0.0, 2.0]),
        ];
        let (page, served) = vector_page(&read, &rows, &[]).unwrap();
        assert_eq!(page.rows[0].0.0.key.suffix, b"a");
        assert_eq!(served.examined, 2);
        let nearest = vector_row(b"new", b"q", [1.0, 0.0]);
        let (page, _) = vector_page(&read, &rows, &[nearest]).unwrap();
        assert_eq!(page.rows[0].0.0.key.suffix, b"new");

        let approximate = vector_query(Some(Nearness::Approximate { recall: F64(0.5) }));
        let def = vector_def();
        let (_, ranking) = approximate.vector_rank(&def, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&rows[1].0, &(), None, &mut Workspace::unlimited()).unwrap();
        for bound in [0.0, 1.0] { assert!(!ranking.certifies_page(bound)); }
        assert!(ranking.finish_calibrated(Some(0.0)).is_err());
    }

    #[test]
    fn exact_vector_ranks_past_4096_candidates_and_resumes_ties_by_place() {
        let mut visible: Vec<_> = (0u16..5000).map(|id| vector_row(&id.to_be_bytes(), b"p", [-1.0, 0.0])).collect();
        visible.push(vector_row(b"a", b"q", [1.0, 0.0]));
        visible.push(vector_row(b"a", b"p", [1.0, 0.0]));
        let mut read = vector_query(Some(Nearness::Exact));
        let (first, served) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(served, VectorServed { route: VectorRoute::Unknown, mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 5002, beyond: 0, after_approximate: false });
        assert_eq!(first.rows[0].0.0.key.prefix.as_slice(), b"p");
        assert_eq!(first.rows[0].1, F64(0.0));
        let cursor = first.resume.unwrap();
        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = Some(cursor);
        use rtdb_value::error::{ConflictKind, Kind};
        let stale = Kind::Conflict(ConflictKind::RankedContinuationStale);
        assert_eq!(read.vector_rank::<()>(&vector_def(), cut(8), [3; 32]).err().unwrap().kind, stale);
        assert_eq!(read.vector_rank::<()>(&vector_def(), cut(7), [4; 32]).err().unwrap().kind, stale);
        let (second, _) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(second.rows[0].0.0.key.prefix.as_slice(), b"q");
        assert_eq!(second.rows[0].1, F64(0.0));
        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = second.resume;
        let (third, _) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(third.rows[0].1, F64(2.0));
    }

    #[test]
    fn full_recall_scores_past_the_flat_threshold_and_preserves_the_requested_mode() {
        let mode = Nearness::Approximate { recall: F64(1.0) };
        assert_eq!(Nearness::resolve(None, Some(F64(1.0))), mode);
        let mut visible: Vec<_> = (0..256).map(|id: u32| vector_row(&id.to_be_bytes(), b"p", [0.0, 1.0])).collect();
        visible.push(vector_row(b"winner", b"p", [1.0, 0.0]));
        let (page, served) = vector_page(&vector_query(Some(mode)), &visible, &[]).unwrap();
        assert_eq!(page.rows[0].0.0.key.suffix, b"winner");
        assert_eq!(served, VectorServed { route: VectorRoute::Unknown, mode, exact: true, bound: F64(2.0), examined: 257, beyond: 0, after_approximate: false });
    }

    #[test]
    fn a_calibrated_page_certifies_omitted_distances_and_refuses_an_uncertified_continuation() {
        let mut read = vector_query(Some(Nearness::Approximate { recall: F64(0.95) }));
        let definition = vector_def();
        let visible = [vector_row(b"a", b"p", [1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0])];
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
        assert!(!ranking.certifies_page(0.0));
        assert!(ranking.certifies_page(0.5));
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(0.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows[0].1, F64(0.0));
        assert!(!served.exact);
        assert_eq!(served.bound, F64(0.5));
        assert_eq!(served.examined, 2);

        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = page.resume;
        for bound in [0.5, 1.0] {
            let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
            let mut ranking = ranking.calibrated();
            for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
            assert!(!ranking.certifies_page(bound));
            let error = ranking.finish_calibrated(Some(bound)).unwrap_err();
            assert_eq!(error.expected_calibration_bound(), Some(1.0));
        }

        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(1.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows[0].0.0.key.suffix, b"b");
        assert!(!served.exact);
        assert_eq!((served.examined, served.beyond), (2, 0));

        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&visible[0].0, &visible[0].1, None, &mut Workspace::unlimited()).unwrap();
        let error = ranking.finish_calibrated(Some(0.5)).unwrap_err();
        assert_eq!(error.expected_calibration_bound(), None);
    }

    #[test]
    fn every_page_after_an_approximate_one_says_so() {
        let definition = vector_def();
        let visible = [vector_row(b"a", b"p", [1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0]), vector_row(b"c", b"p", [-1.0, 0.0])];
        for (first_bound, approximate) in [(Some(0.5), true), (None, false)] {
            let mut read = vector_query(Some(Nearness::Approximate { recall: F64(0.95) }));
            let mut seen = Vec::new();
            for bound in [first_bound, None, None] {
                let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
                let mut ranking = ranking.calibrated();
                for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
                let Answer::Nearest { page, served } = ranking.finish_calibrated(bound).unwrap() else { unreachable!() };
                seen.push((page.rows[0].0.0.key.suffix.clone(), served.exact, served.after_approximate));
                let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
                *after = page.resume;
            }
            assert_eq!(seen, [
                (b"a".to_vec(), !approximate, false),
                (b"b".to_vec(), true, approximate),
                (b"c".to_vec(), true, approximate),
            ]);
        }
    }

    #[test]
    fn fractional_recall_keeps_a_late_tie_open_until_the_required_prefix_is_strict() {
        let read = with_ceiling(vector_query(Some(Nearness::Approximate { recall: F64(0.5) })), 2.0, 4);
        let definition = vector_def();
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for row in [
            vector_row(b"near", b"p", [1.0, 0.0]),
            vector_row(b"z", b"p", [0.0, 1.0]),
            vector_row(b"far", b"p", [-1.0, 0.0]),
        ] {
            ranking.add(&row.0, &(), None, &mut Workspace::unlimited()).unwrap();
        }
        assert!(!ranking.certifies_page(1.0));
        ranking.add(&vector_row(b"a", b"p", [0.0, 1.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert!(ranking.certifies_page(1.5));
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(1.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows[1].0.0.key.suffix, b"a");
        assert!(!served.exact);
    }

    #[test]
    fn rounded_recall_product_cannot_certify_one_hit_too_few() {
        for (recall, certified) in [(0.1_f64.next_down(), true), (0.1, false)] {
            let read = with_ceiling(vector_query(Some(Nearness::Approximate { recall: F64(recall) })), 2.0, 10);
            let definition = vector_def();
            let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
            let mut ranking = ranking.calibrated();
            ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
            assert_eq!(ranking.certifies_page(0.5), certified);
            assert_eq!(ranking.finish_calibrated(Some(0.5)).is_ok(), certified);
        }
    }

    #[test]
    fn discarded_vector_hits_cannot_stop_a_sparse_probe() {
        let mut read = vector_query(Some(Nearness::Approximate { recall: F64(0.5) }));
        read.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: Compare::Ne, value: Value::Id(b"omit".to_vec()),
        });
        let definition = vector_def();
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated().with_max_page_bytes(Some(0));
        ranking.add(&vector_row(b"omit", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert_eq!(ranking.examined, 0);
        ranking.add(&vector_row(b"kept", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert_eq!(ranking.examined, 1);
        assert!(!ranking.certifies_page(0.5));
        assert!(ranking.finish_calibrated(None).is_err());
    }

    fn with_ceiling(mut read: Query, ceiling: f64, limit: u32) -> Query {
        let Shape::Vector { within, limit: page, .. } = &mut read.shape else { unreachable!() };
        *within = Some(F64(ceiling));
        *page = limit;
        read
    }

    #[test]
    fn a_distance_ceiling_filters_before_the_window_and_binds_the_cursor() {
        let mut visible: Vec<_> = (0u16..200).map(|id| vector_row(&id.to_be_bytes(), b"p", [-1.0, 0.0])).collect();
        visible.push(vector_row(b"near", b"p", [1.0, 0.0]));
        visible.push(vector_row(b"edge", b"p", [0.0, 1.0]));
        visible.push(vector_row(b"tied", b"q", [0.0, 2.0]));
        let read = with_ceiling(vector_query(Some(Nearness::Exact)), 1.0, 2);
        assert!(read.check(&vector_def()).is_ok());
        let (first, served) = vector_page(&read, &visible, &[]).unwrap();
        let ids: Vec<_> = first.rows.iter().map(|((row, ()), _)| row.key.suffix.clone()).collect();
        assert_eq!(ids, [b"near".to_vec(), b"edge".to_vec()], "distance exactly at the ceiling is included");
        assert_eq!(served, VectorServed { route: VectorRoute::Unknown, mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 203, beyond: 200, after_approximate: false });
        let mut next = read.clone();
        let Shape::Vector { after, .. } = &mut next.shape else { unreachable!() };
        *after = first.resume.clone();
        let (second, _) = vector_page(&next, &visible, &[]).unwrap();
        assert_eq!(second.rows.iter().map(|((row, ()), _)| row.key.suffix.clone()).collect::<Vec<_>>(), [b"tied".to_vec()]);
        assert!(second.resume.is_none());
        let mut moved = with_ceiling(vector_query(Some(Nearness::Exact)), 1.5, 2);
        let Shape::Vector { after, .. } = &mut moved.shape else { unreachable!() };
        *after = first.resume;
        let invalid = public::INVALID_PREDICATE;
        assert_eq!(moved.vector_rank::<()>(&vector_def(), cut(7), [3; 32]).err().unwrap().code.detail, Some(invalid));
        for ceiling in [-0.1, 2.1, f64::NAN] {
            assert!(with_ceiling(vector_query(None), ceiling, 1).check(&vector_def()).is_err());
        }
    }

    #[test]
    fn omitted_cells_beyond_the_ceiling_make_a_calibrated_page_exact() {
        let read = with_ceiling(vector_query(Some(Nearness::Approximate { recall: F64(0.95) })), 0.25, 4);
        let definition = vector_def();
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        ranking.add(&vector_row(b"b", b"p", [0.0, 1.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert!(!ranking.certifies_page(0.5));
        assert!(ranking.excludes_omitted(0.5) && !ranking.excludes_omitted(0.25));
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01, 2.0_f64.next_up()] {
            assert!(!ranking.excludes_omitted(invalid));
            assert!(!ranking.certifies_page(invalid));
            let (_, fresh) = read.vector_rank::<()>(&definition, cut(7), [3; 32]).unwrap();
            assert!(fresh.calibrated().finish_calibrated(Some(invalid)).is_err());
        }
        assert!(ranking.excludes_omitted(0.25_f64.next_up()));
        assert!(!ranking.excludes_omitted(0.25_f64.next_down()));
        let cells = |bounds: &[f64]| bounds.iter().enumerate().map(|(index, &lower_bound)| {
            rtdb_index::router::RouterCell { path: vec![index as u32], lower_bound }
        }).collect::<Vec<_>>();
        let mut left = cells(&[0.0, 0.25, 0.25, 0.75]);
        let mut right = cells(&[0.5, 1.0]);
        let bound = ranking.trim_cells(&mut left).unwrap().min(ranking.trim_cells(&mut right).unwrap());
        assert_eq!(left, cells(&[0.0, 0.25, 0.25]));
        assert!(right.is_empty());
        assert_eq!(ranking.trim_cells(&mut left), None);
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(bound)).unwrap() else { unreachable!() };
        assert_eq!(page.rows.len(), 1);
        assert!(served.exact);
        assert_eq!((served.bound, served.examined, served.beyond), (F64(0.5), 2, 1));
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert!(ranking.finish_calibrated(Some(0.25)).is_err());
    }

    #[test]
    fn calibrated_vector_ranking_caps_only_the_passing_rows_from_each_flat_place() {
        let mut read = vector_query(None);
        read.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: Compare::Ne, value: Value::Id(b"omit".to_vec()),
        });
        let def = vector_def();
        let (_, ranking) = read.vector_rank(&def, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&vector_row(b"learned", b"p", [0.0, 1.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        let flat_limit = ranking.flat_place_limit();
        for id in 0u16..256 {
            ranking.add(&vector_row(&id.to_be_bytes(), b"q", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        }
        ranking.add(&vector_row(b"omit", b"q", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        ranking.require_flat_place_limit(flat_limit).unwrap();
        ranking.add(&vector_row(b"extra", b"q", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert!(ranking.require_flat_place_limit(flat_limit).is_err());
    }

    #[test]
    fn default_vector_mode_scores_small_populations_exactly_and_enforces_the_flat_bound() {
        let read = vector_query(None);
        let mode = Nearness::Approximate { recall: F64(0.95) };
        let visible = [vector_row(b"a", b"p", [-1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0])];
        let staged = [vector_row(b"c", b"p", [1.0, 0.0])];
        let (page, served) = vector_page(&read, &visible, &staged).unwrap();
        assert_eq!(page.rows[0].0.0.key.suffix.as_slice(), b"c");
        assert_eq!(page.rows[0].1, F64(0.0));
        assert_eq!(served, VectorServed { route: VectorRoute::Unknown, mode, exact: true, bound: F64(2.0), examined: 3, beyond: 0, after_approximate: false });

        let large: Vec<_> = (0u16..257).map(|id| vector_row(&id.to_be_bytes(), b"p", [1.0, 0.0])).collect();
        assert_eq!(vector_page(&read, &large, &[]).unwrap_err().code.name, rtdb_index::errors::VECTOR_WORK.name);
        let mut filtered = read;
        filtered.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: Compare::Eq, value: Value::Id(vec![0, 0]),
        });
        let (_, served) = vector_page(&filtered, &large, &[]).unwrap();
        assert_eq!(served.examined, 1);
    }
}
