#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fuse_w34_step;
use rtdb_value::error::public;
use rtdb_typed_model::{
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
            rtdb_typed_model::query::checked_footprint_bytes(&page.footprint), size_of::<ReadFootprint>() as u64,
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

pub(super) fn fused_side_bytes(footprints: &[ReadFootprint], served: &[Option<rtdb_typed_model::query::VectorServed>], truncated: &[bool]) -> u64 {
    let held = footprints.iter()
        .try_fold(0u64, |held, footprint| fuse_w34_step::summed(held, rtdb_typed_model::query::checked_footprint_bytes(footprint)));
    fuse_w34_step::charged(held.and_then(|held| fuse_w34_step::summed(held, checked_fused_report_bytes(served, truncated))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::Value;
    use rtdb_typed_model::query::{FuseComponent, FuseRank};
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
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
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
}
