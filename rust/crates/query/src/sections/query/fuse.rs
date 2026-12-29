#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fuse_w34_step;
use rtdb_value::error::public;
use rtdb_read::{
    filter::Predicate,
    query::{
        checked_fused_report_bytes, fuse::{fuse_step as step, invalid_fuse_legs, FuseCandidates, FuseKey, FuseLegs},
        Answer, ComponentRanks, FuseComponent, FuseRank, Projection, Query, RankedPage, RankedPageOrder, ReadFootprint,
        Shape, Staged,
    },
};
use rtdb_budget::workspace;
use rtdb_schema::model::{F64, Row, TableName};

use std::collections::BTreeMap;

use rtdb_value::{error::{Anomaly, Result}};
use serde::Serialize;

use rtdb_budget::admission::Admission;

pub(super) fn collect_fuse_legs<'k, 'a: 'k, R: Clone + Eq + 'a>(
    components: &'k [FuseComponent], mut answers: impl Iterator<Item = &'a Answer<(Row, R)>>, budget: &mut impl Admission,
) -> Result<FuseLegs<'k, R>> {
    let invalid = invalid_fuse_legs;
    let (mut candidates, mut footprints) = (BTreeMap::new(), Vec::with_capacity(components.len()));
    let (mut served, mut truncated) = (Vec::with_capacity(components.len()), Vec::with_capacity(components.len()));
    for (index, component) in components.iter().enumerate() {
        let (page, vector) = match (&component.rank, answers.next()) {
            (FuseRank::Text { .. }, Some(Answer::Ranked(page))) => (page, None),
            (FuseRank::Spatial { area, .. }, Some(Answer::Ranked(page)))
                if RankedPageOrder::spatial(area) == RankedPageOrder::SpatialDistance => (page, None),
            (FuseRank::Vector { .. }, Some(Answer::Nearest { page, served })) => (page, Some(*served)),
            _ => return Err(invalid()),
        };
        let footprint_bytes = fuse_w34_step::footprint_step(
            page.footprint.scope_agreement(&component.predicate),
            rtdb_read::query::checked_footprint_bytes(&page.footprint), size_of::<ReadFootprint>() as u64,
        ).ok_or_else(invalid)?;
        served.push(vector);
        truncated.push(page.resume.is_some());
        budget.charge(footprint_bytes)?;
        footprints.push(page.footprint.clone());
        rank_leg_rows(&mut candidates, components.len(), index, component, page, budget)?;
    }
    if answers.next().is_some() { return Err(invalid()); }
    Ok(FuseLegs { candidates, footprints, served, truncated })
}

/// Enters the rows of the component at `index` of `width` into `candidates`, each at its rank.
fn rank_leg_rows<'k, R: Clone + Eq>(
    candidates: &mut FuseCandidates<'k, R>, width: usize, index: usize, component: &'k FuseComponent,
    page: &'k RankedPage<(Row, R)>, budget: &mut impl Admission,
) -> Result<()> {
    let table = &component.predicate.table;
    for (position, (image, _)) in page.rows.iter().enumerate() {
        let row = &image.0;
        let key: FuseKey<'k> = (table, &row.key.prefix, &row.key.suffix, row.valid.from);
        let (_, ranks) = match candidates.entry(key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                let bytes = rtdb_value::model::entry_bytes::<FuseKey<'_>, (&(Row, R), ComponentRanks)>() + width * size_of::<Option<u32>>();
                budget.charge(bytes as u64)?;
                entry.insert((image, vec![None; width]))
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                if entry.get().0 != image {
                    return Err(Anomaly::from_code(
                        public::FUSION_IMAGE_CONFLICT.code(),
                        "Fusion components disagree on the image of one row",
                    ));
                }
                entry.into_mut()
            }
        };
        if fuse_w34_step::ranks_rows(component.weight.0.to_bits()) {
            let rank = step::rank_of(position).ok_or_else(invalid_fuse_legs)?;
            *ranks.get_mut(index).ok_or_else(invalid_fuse_legs)? = Some(rank);
        }
    }
    Ok(())
}

pub(super) fn fused_side_bytes(footprints: &[ReadFootprint], served: &[Option<rtdb_read::query::VectorServed>], truncated: &[bool]) -> u64 {
    let held = footprints.iter()
        .try_fold(0u64, |held, footprint| fuse_w34_step::summed(held, rtdb_read::query::checked_footprint_bytes(footprint)));
    fuse_w34_step::charged(held.and_then(|held| fuse_w34_step::summed(held, checked_fused_report_bytes(served, truncated))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::Value;
    use rtdb_read::query::{FuseComponent, FuseRank};
    use crate::sections::query::RankQuery;
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_value::timestamp::Timestamp;

    /// A fusion over whole windows, which no page bound cuts.
    trait FuseWindows {
        fn fuse_rank<R: Clone + Eq>(
            &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
            answers: impl IntoIterator<Item = Answer<(Row, R)>>,
        ) -> Result<Answer<(Row, R)>>;
    }

    impl FuseWindows for Query {
        fn fuse_rank<R: Clone + Eq>(
            &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
            answers: impl IntoIterator<Item = Answer<(Row, R)>>,
        ) -> Result<Answer<(Row, R)>> {
            let answers: Vec<_> = answers.into_iter().collect();
            self.fuse_rank_bounded(cut, generation, column, &answers, None, |_, _| true, &mut rtdb_budget::workspace::Workspace::unlimited())
        }
    }

    fn unranked(_: &TableName, _: &str) -> Option<String> { None }

    fn predicate(table: &str) -> Predicate {
        Predicate {
            table: TableName::new("app", table).unwrap(), partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_read::filter::ValidSelect::All, filter: None,
        }
    }

    fn component(predicate: &Predicate, weight: f64) -> FuseComponent {
        FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(),
            rank: FuseRank::Text { index: "search".into(), query: "fox".into() },
            weight: F64(weight), staged: Staged::default(),
        }
    }

    fn fused(components: Vec<FuseComponent>, limit: u32) -> Query {
        Query {
            predicate: components[0].predicate.clone(),
            shape: Shape::Fuse { components, limit, after: None },
            staged: Staged::default(), section_after: None,
        }
    }

    fn row(id: &str) -> Row {
        Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: id.as_bytes().to_vec() }, units: Default::default(),
            valid: rtdb_schema::model::ValidTime { from: 0, to: None }, expires: None, columns: Default::default(),
        }
    }

    fn window(predicate: &Predicate, ids: &[&str]) -> Answer<(Row, ())> {
        Answer::Ranked(RankedPage {
            rows: ids.iter().map(|id| ((row(id), ()), F64(1.0))).collect(), resume: None, footprint: predicate.into(), meta: None,
        })
    }

    fn page<R>(answer: Answer<R>) -> RankedPage<rtdb_read::query::FusedHit<R>> {
        let Answer::Fused { page, .. } = answer else { unreachable!("expected fused page") };
        page
    }

    #[test]
    fn only_a_full_leg_charges_wide_notes_again_at_merge() {
        let docs = predicate("docs");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut leg = component(&docs, 1.0);
        leg.project = Projection::Columns(["title".into(), "seller".into()].into());
        let query = fused(vec![leg.clone(), leg.clone()], 1);
        let full = fused(vec![leg, component(&docs, 1.0)], 1);
        let inputs = |width| [0, 1].map(|_| {
            let mut answer = window(&docs, &["a", "b"]);
            let Answer::Ranked(page) = &mut answer else { unreachable!() };
            for ((row, _), _) in &mut page.rows {
                row.columns.insert("title".into(), Value::Utf8("Lamp".into()));
                row.columns.insert("notes".into(), Value::Utf8("x".repeat(width)));
            }
            answer
        });
        let merge = |query: &Query, inputs: &[Answer<(Row, ())>], budget: &mut workspace::Workspace| {
            query.fuse_rank_bounded(cut, Some([1; 32]), unranked, inputs, None, |_, name| name == "seller", budget)
        };
        let mut budget = workspace::Workspace::unlimited();
        let narrow = page(merge(&query, &inputs(1), &mut budget).unwrap());
        let wide = inputs(1 << 18);
        let mut exact = workspace::Workspace::new(budget.peak());
        let picked = page(merge(&query, &wide, &mut exact).unwrap());
        assert_eq!(picked, narrow);
        let Shape::Fuse { components, limit, .. } = &query.shape else { unreachable!() };
        let ranks = [1u32, 2].map(|rank| {
            let id = if rank == 1 { b"a" } else { b"b" };
            ((docs.table.clone(), b"one".to_vec(), id.to_vec(), 0i64),
                F64(2.0 / (60.0 + f64::from(rank))), vec![Some(rank); 2])
        }).to_vec();
        let scope = bincode::serialize(&(cut.basis, cut.system_time.0, &query.predicate, &query.staged,
            Projection::All, limit, (3u8, components, vec![false; 2], ranks))).unwrap();
        use sha2::{Digest, Sha256};
        let digest: [u8; 32] = Sha256::new_with_prefix(b"rtdb/ranked-cursor/v1\0").chain_update(scope).finalize().into();
        let resume = picked.resume.unwrap();
        assert_eq!(resume.ranking, resume.position.binding([1; 32], digest));
        assert_eq!(picked.rows[0].0.row.0.columns["seller"], Value::Null);
        assert_eq!(exact.peak(), budget.peak());
        assert!(merge(&query, &wide, &mut workspace::Workspace::new(budget.peak() - 1)).is_err());
        assert!(merge(&full, &wide, &mut workspace::Workspace::new(budget.peak())).is_err());
        let all = page(merge(&full, &wide, &mut workspace::Workspace::unlimited()).unwrap());
        assert_eq!(all.rows[0].0.row.0.columns["notes"], Value::Utf8("x".repeat(1 << 18)));
        assert!(!all.rows[0].0.row.0.columns.contains_key("seller"));
        assert!(query.fuse_rank_bounded(cut, None, unranked, &wide, None, |_, _| false,
            &mut workspace::Workspace::unlimited()).is_err());
    }

    #[test]
    fn a_vector_ceiling_bounds_text_hits_of_its_table_and_excludes_rows_without_a_vector() {
        use rtdb_read::query::{Nearness, VectorRoute, VectorServed, fuse::meets_ceiling};
        use rtdb_schema::model::F32;

        let predicate = Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_read::filter::ValidSelect::All, filter: None,
        };
        let text = FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(), rank: FuseRank::Text { index: "search".into(), query: "fox".into() },
            weight: F64(1.0), staged: Staged::default(),
        };
        let vector = FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(),
            rank: FuseRank::Vector { index: "near".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact), within: Some(F64(1.0)) },
            weight: F64(1.0), staged: Staged::default(),
        };
        let query = Query {
            predicate: predicate.clone(),
            shape: Shape::Fuse { components: vec![text, vector], limit: 8, after: None },
            staged: Staged::default(), section_after: None,
        };
        let row = |id: &[u8], stored: Option<[f32; 2]>| Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: id.to_vec() }, units: Default::default(),
            valid: rtdb_schema::model::ValidTime { from: 0, to: None }, expires: None,
            columns: stored.map(|stored| ("v".to_owned(), Value::Vector(stored.map(F32).to_vec()))).into_iter().collect(),
        };
        let near = row(b"near", Some([1.0, 0.0]));
        let edge = row(b"edge", Some([0.0, 1.0]));
        let far = row(b"far", Some([-1.0, 0.0]));
        let missing = row(b"missing", None);
        for unread in [[0.0, -0.0], [f32::NAN, 1.0]] {
            assert!(meets_ceiling(&row(b"damaged", Some(unread)), "v", [1.0, 0.0].into_iter(), F64(1.0)).is_err());
        }
        let text_window = Answer::Ranked(RankedPage {
            rows: [&far, &missing, &edge, &near].into_iter().map(|row| ((row.clone(), ()), F64(1.0))).collect(),
            resume: None, footprint: (&predicate).into(), meta: None,
        });
        let vector_window = Answer::Nearest {
            page: RankedPage { rows: vec![((near.clone(), ()), F64(0.0))], resume: None, footprint: (&predicate).into(), meta: None },
            served: VectorServed { route: VectorRoute::Unknown, mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 4, beyond: 1, after_approximate: false },
        };
        let column = |table: &TableName, index: &str| (table.name == "docs" && index == "near").then(|| "v".to_owned());
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let Answer::Fused { page, .. } = query.fuse_rank(cut, None, column, [text_window, vector_window]).unwrap()
            else { unreachable!() };
        let ids: Vec<_> = page.rows.iter().map(|(hit, _)| hit.row.0.key.suffix.clone()).collect();
        assert_eq!(ids, [b"near".to_vec(), b"edge".to_vec()]);
        let error = query.fuse_rank(cut, None, unranked, [
            Answer::Ranked(RankedPage { rows: Vec::<((Row, ()), F64)>::new(), resume: None, footprint: (&predicate).into(), meta: None }),
            Answer::Ranked(RankedPage { rows: Vec::new(), resume: None, footprint: (&predicate).into(), meta: None }),
        ]).unwrap_err();
        assert!(error.has_detail(public::INVALID_PREDICATE));
    }

    #[test]
    fn overlapping_fusion_images_must_agree_before_projection() {
        let table = TableName::new("app", "docs").unwrap();
        let predicate = Predicate {
            table, partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_read::filter::ValidSelect::All, filter: None,
        };
        let components = [1.0, 0.0].into_iter().map(|weight| FuseComponent {
            project: Projection::Columns(Default::default()),
            predicate: predicate.clone(),
            rank: FuseRank::Text { index: "search".into(), query: "fox".into() },
            weight: F64(weight),
            staged: Staged::default(),
        }).collect();
        let mut query = Query {
            predicate: predicate.clone(),
            shape: Shape::Fuse { components, limit: 4, after: None },
            staged: Staged::default(),
            section_after: None,
        };
        let image = |value| Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: b"id".to_vec() }, units: Default::default(),
            valid: rtdb_schema::model::ValidTime { from: 0, to: None }, expires: None,
            columns: [("value".into(), rtdb_schema::model::Value::Int64(value))].into(),
        };
        let answer = |row, origin| Answer::Ranked(RankedPage {
            rows: vec![((row, origin), F64(1.0))], resume: None, footprint: (&predicate).into(), meta: None,
        });
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let error = public::FUSION_IMAGE_CONFLICT;
        assert!(query.fuse_rank(cut, None, unranked, [answer(image(1), 0), answer(image(2), 0)])
            .unwrap_err().has_detail(error));
        let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
        components.reverse();
        assert!(query.fuse_rank(cut, None, unranked, [answer(image(2), 0), answer(image(1), 0)])
            .unwrap_err().has_detail(error));
        assert!(query.fuse_rank(cut, None, unranked, [answer(image(1), 0), answer(image(1), 1)])
            .unwrap_err().has_detail(error));
        let Answer::Fused { page, .. } = query.fuse_rank(cut, None, unranked, [
            answer(image(1), 0), answer(image(1), 0),
        ]).unwrap() else { unreachable!() };
        assert!(page.rows[0].0.row.0.columns.is_empty());
        assert_eq!(page.rows[0].0.ranks, [None, Some(1)]);
    }

    #[test]
    fn fused_scores_sum_ascending_terms_for_any_window_order() {
        let docs = predicate("docs");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let windows = [&["x"][..], &["y", "x"][..], &["y", "z", "x"][..]];
        let canonical: f64 = 0.3 / 63.0 + 0.3 / 62.0 + 0.3 / 61.0;
        assert_ne!(canonical, 0.3 / 61.0 + 0.3 / 62.0 + 0.3 / 63.0);
        let forward = fused((0..3).map(|_| component(&docs, 0.3)).collect(), 4);
        let hits = page(forward.fuse_rank(cut, None, unranked, windows.iter().map(|ids| window(&docs, ids))).unwrap());
        let reversed = page(forward.fuse_rank(cut, None, unranked, windows.iter().rev().map(|ids| window(&docs, ids))).unwrap());
        assert_eq!(hits.rows[0].0.row.0.key.suffix, b"x");
        assert_eq!(hits.rows[0].0.ranks, [Some(1), Some(2), Some(3)]);
        assert_eq!(hits.rows[0].1.0.to_bits(), canonical.to_bits());
        assert_eq!(reversed.rows[0].0.ranks, [Some(3), Some(2), Some(1)]);
        assert_eq!(reversed.rows[0].1.0.to_bits(), canonical.to_bits());
    }

    #[test]
    fn fusion_unions_repeated_legs_only_within_their_physical_table() {
        let docs = predicate("docs");
        let other = predicate("other");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let inputs = || [&docs, &other, &docs].map(|selection| {
            let mut image = row("same");
            image.columns = [
                ("region".into(), Value::Utf8("west".into())),
                ("title".into(), Value::Utf8("lamp".into())),
                ("notes".into(), Value::Utf8("x".repeat(8192))),
            ].into();
            Answer::Ranked(RankedPage {
                rows: vec![((image, ()), F64(1.0))], resume: None, footprint: selection.into(), meta: None,
            })
        });
        let mut query = fused(vec![component(&docs, 1.0), component(&other, 2.0), component(&docs, 1.0)], 2);
        let full = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
        components[0].project = Projection::Columns(["region".into()].into());
        components[1].project = Projection::Columns(["title".into()].into());
        components[2].project = Projection::Columns(["title".into(), "seller".into()].into());
        let picked = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        assert_eq!(picked.rows.len(), 2);
        for ((hit, score), (expected, wide_score)) in picked.rows.iter().zip(&full.rows) {
            assert_eq!((&hit.table, &hit.ranks, score), (&expected.table, &expected.ranks, wide_score));
            assert_eq!(hit.row.0.columns["title"], expected.row.0.columns["title"]);
            assert!(!hit.row.0.columns.contains_key("notes"));
        }
        let first = &picked.rows[0].0;
        assert_eq!(first.table, docs.table);
        assert_eq!(first.ranks, [Some(1), None, Some(1)]);
        assert_eq!(first.row.0.columns["region"], Value::Utf8("west".into()));
        assert_eq!(first.row.0.columns["seller"], Value::Null);
        assert_eq!(picked.rows[1].0.row.0.columns.len(), 1);
    }

    #[test]
    fn staged_disagreement_on_a_disabled_leg_precedes_distance_exclusion() {
        use rtdb_read::{query::{Nearness, VectorRoute, VectorServed}, read::AdapterOrigin};
        use rtdb_schema::model::F32;

        let docs = predicate("docs");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut text = component(&docs, 1.0);
        text.project = Projection::Columns(["title".into()].into());
        let mut first = row("same");
        first.columns.insert("title".into(), Value::Utf8("Lamp".into()));
        first.columns.insert("notes".into(), Value::Utf8("private".into()));
        first.columns.insert("v".into(), Value::Vector(vec![F32(-1.0), F32(0.0)]));
        text.staged = Staged::new(vec![first.clone()], vec![]).unwrap();
        let mut disabled = text.clone();
        disabled.weight = F64(0.0);
        let mut vector = text.clone();
        vector.rank = FuseRank::Vector {
            index: "near".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact), within: Some(F64(0.5)),
        };
        let query = fused(vec![text, disabled, vector], 1);
        let expanded = query.fuse_queries().unwrap().next().unwrap();
        let Shape::Fuse { components, .. } = &query.shape else { unreachable!() };
        assert!(std::ptr::eq(expanded.staged.additions(0).next().unwrap(), components[0].staged.additions(0).next().unwrap()));
        let staged = AdapterOrigin::Staged;
        let answer = |row, origin| Answer::Ranked(RankedPage {
            rows: vec![((row, origin), F64(1.0))], resume: None, footprint: (&docs).into(), meta: None,
        });
        let merge = |other, origin| {
            let near = Answer::Nearest {
                page: RankedPage { rows: vec![], resume: None, footprint: (&docs).into(), meta: None },
                served: VectorServed {
                    route: VectorRoute::Unknown, mode: Nearness::Exact, exact: true,
                    bound: F64(2.0), examined: 1, beyond: 1, after_approximate: false,
                },
            };
            query.fuse_rank(cut, None, |_, _| Some("v".into()), [answer(first.clone(), staged), answer(other, origin), near])
        };
        let mut second = first.clone();
        second.columns.insert("notes".into(), Value::Utf8("different".into()));
        let conflict = public::FUSION_IMAGE_CONFLICT;
        assert!(merge(second, staged).unwrap_err().has_detail(conflict));
        assert!(merge(first.clone(), AdapterOrigin::Committed { database: None, position: 4 }).unwrap_err().has_detail(conflict));
        let Answer::Fused { page, .. } = merge(first.clone(), staged).unwrap() else { unreachable!() };
        assert!(page.rows.is_empty());
    }

    #[test]
    fn fused_ties_order_by_table_and_page_until_the_windows_are_exhausted() {
        use rtdb_value::error::{ConflictKind, Kind};

        let (first, second) = (predicate("alpha"), predicate("beta"));
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut query = fused(vec![component(&second, 1.0), component(&first, 1.0)], 1);
        let inputs = || [window(&second, &["same"]), window(&first, &["same"])];
        let head = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        assert_eq!(head.rows.len(), 1);
        assert_eq!(head.rows[0].0.table, first.table);
        assert_eq!(head.rows[0].0.ranks, [None, Some(1)]);
        let cursor = head.resume.expect("a full page continues");
        assert_eq!(cursor.position.table.as_ref(), Some(&first.table));

        let Shape::Fuse { after, .. } = &mut query.shape else { unreachable!() };
        *after = Some(cursor);
        let tail = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        assert_eq!(tail.rows.len(), 1);
        assert_eq!(tail.rows[0].0.table, second.table);
        assert_eq!(tail.rows[0].0.ranks, [Some(1), None]);
        assert_eq!(tail.rows[0].1, head.rows[0].1);
        assert!(tail.resume.is_none());

        let mut changed_pick = query.clone();
        let Shape::Fuse { components, .. } = &mut changed_pick.shape else { unreachable!() };
        components[1].project = Projection::Columns(Default::default());
        let error = changed_pick.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap_err();
        assert!(error.has_detail(public::INVALID_PREDICATE));

        let changed = || [window(&second, &["same", "other"]), window(&first, &["same"])];
        let error = query.fuse_rank(cut, Some([1; 32]), unranked, changed()).unwrap_err();
        assert!(error.has_detail(public::INVALID_PREDICATE));
        let error = query.fuse_rank(cut, Some([2; 32]), unranked, inputs()).unwrap_err();
        assert!(error.is(&Kind::Conflict(ConflictKind::RankedContinuationStale)));
    }

    #[test]
    fn each_component_ranks_to_the_fusion_depth_and_reports_a_cut_ranking() {
        use rtdb_read::query::{MAX_FUSE_WINDOW, RankedCursor, RankedPosition};

        let docs = predicate("docs");
        let query = fused(vec![component(&docs, 1.0), component(&docs, 1.0)], 1);
        for component in query.fuse_queries().unwrap() {
            let Shape::Text { limit, .. } = component.shape else { unreachable!() };
            assert_eq!(limit, MAX_FUSE_WINDOW);
        }
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut continued = window(&docs, &["x"]);
        let Answer::Ranked(page) = &mut continued else { unreachable!() };
        page.resume = Some(RankedCursor {
            cut: cut.basis, generation: [1; 32], ranking: [2; 32],
            position: RankedPosition {
                table: None, score: F64(1.0), cell: 0, key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: b"x".to_vec() },
                version: rtdb_storage_encoding::coord::Version(0), ordinal: 0, valid_from: 0,
            },
        });
        let Answer::Fused { truncated, .. } = query.fuse_rank(cut, None, unranked, [window(&docs, &["x"]), continued]).unwrap()
            else { unreachable!() };
        assert_eq!(truncated, [false, true]);
    }

    #[test]
    fn a_shared_empty_fusion_still_consumes_each_window_once() {
        let docs = predicate("docs");
        let query = fused(vec![component(&docs, 1.0), component(&docs, 0.0)], 1);
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let empty = || window(&docs, &[]);
        let merge = |inputs: Vec<_>| query.fuse_rank(cut, None, unranked, inputs);
        assert!(merge(vec![empty()]).is_err());
        assert!(merge(vec![empty(), empty(), empty()]).is_err());
        assert!(merge(vec![empty(), window(&predicate("other"), &[])]).is_err());
        assert!(page(merge(vec![empty(), empty()]).unwrap()).rows.is_empty());
    }

    #[test]
    fn fusion_keeps_every_component_footprint_and_only_combines_shared_selections() {
        use rtdb_index::section::SectionKey;
        use rtdb_index_witness::witness::DerivedFootprint;

        let table = TableName::new("app", "docs").unwrap();
        let predicate = Predicate {
            table: table.clone(), partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_read::filter::ValidSelect::All, filter: None,
        };
        let components: Vec<_> = (1..=3).map(|number| FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(),
            rank: FuseRank::Text { index: format!("index{number}"), query: "fox".into() },
            weight: F64(if number == 3 { 0.0 } else { 1.0 }),
            staged: Staged::default(),
        }).collect();
        let mut query = Query {
            predicate: predicate.clone(),
            shape: Shape::Fuse { components, limit: 4, after: None },
            staged: Staged::default(), section_after: None,
        };
        let sections: Vec<_> = (1..=3).map(|number| SectionKey {
            table: table.table_ref(), identity: [number; 32], generation: 1,
        }).collect();
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let rank = |query: &Query| {
            let inputs = query.predicates().zip(&sections).map(|(predicate, section)| {
                let mut footprint = ReadFootprint::from(predicate);
                footprint.derived = Some(DerivedFootprint::ranges(section.clone(), Vec::new()));
                Answer::<(Row, ())>::Ranked(RankedPage { rows: Vec::new(), resume: None, footprint, meta: None })
            });
            query.fuse_rank(cut, Some([1; 32]), unranked, inputs).unwrap()
        };
        let Answer::Fused { page, footprints, .. } = rank(&query) else { unreachable!() };
        assert_eq!(page.footprint.derived.unwrap().sections().collect::<Vec<_>>(), sections.iter().collect::<Vec<_>>());
        assert_eq!(footprints.len(), 3);

        let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
        components[2].predicate.partition_in = [b"two".to_vec()].into();
        let Answer::Fused { page, footprints, .. } = rank(&query) else { unreachable!() };
        assert!(page.footprint.derived.is_none());
        assert_eq!(footprints[2].partition_in, std::collections::BTreeSet::from([b"two".to_vec()]));
        assert_eq!(footprints.iter().flat_map(|input| input.derived.as_ref().unwrap().sections()).collect::<Vec<_>>(),
            sections.iter().collect::<Vec<_>>());
    }
}
