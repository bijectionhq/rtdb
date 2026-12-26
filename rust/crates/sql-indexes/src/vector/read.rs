use std::sync::Arc;

use async_trait::async_trait;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::index::sql::{captured_router_sections, captured_target};
use rtdb_format::{derived::{IndexDeclaration, KindId}, vector_index_spec::{VECTOR_KIND, VectorSpec, cosine_components}};
use rtdb_plan::{AccessClaim, ClaimShape, Expr, ParameterIndex};
use rtdb_query_scan::side_index::{IndexAnswer, IndexPopulation, IndexReader, PartitionReadContext};
use rtdb_index::{projection::{SQL_VECTOR_EXCEPTIONS, SQL_VECTOR_NULL, SQL_VECTOR_RESIDUAL, vector_cell_prefix, vector_generation_prefix}, router::{CommittedRouter, FLAT_POPULATION, invalid_record}, section::SignedEntry};
use rtdb_index::{projection::vector_flat_range, router::FirstPageRecall};
use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
    index_key::prefix_range,
    order::{Direction, OrderKey, OwnedOrderKey, TotalF64},
    value::Value,
};

use crate::common::{OrderedCandidates, capture, check_cancellation, entries};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_step;
use read_step::Unscored;

#[async_trait]
pub trait RouterRecords: Send + Sync {
    async fn committed(&self, context: &PartitionReadContext<'_>, admission: &mut Admission) -> Result<Vec<CommittedRouter>>;
}

pub(super) struct VectorReader(pub Arc<dyn RouterRecords>);

#[async_trait]
impl IndexReader for VectorReader {
    fn kind(&self) -> KindId { VECTOR_KIND }

    async fn read(
        &self, claim: &AccessClaim, declaration: &IndexDeclaration, partition: &PartitionReadContext<'_>,
    ) -> Result<IndexAnswer> {
        let invalid_claim = || Anomaly::from_code(crate::errors::INVALID_CLAIM, "Malformed SQL vector claim");
        let ClaimShape::Ordered { order_key: Expr::Call { args, .. }, descending: false, nulls_first } = &claim.shape
        else { return Err(invalid_claim()); };
        let [_, probe] = args.as_slice() else { return Err(invalid_claim()); };
        let probe = match probe {
            Expr::Literal(value) => value,
            Expr::Parameter { index, .. } => partition.parameters.get(ParameterIndex(*index))?,
            _ => return Err(invalid_claim()),
        };
        let limit = usize::from(u8::from_be_bytes(claim.payload.as_slice().try_into().map_err(|_| invalid_claim())?));
        let spec = VectorSpec::decode(&declaration.spec)?;
        let null_probe = matches!(probe, Value::Null | Value::Undefined);
        let components = cosine_components(probe).filter(|(exact, _)| read_step::fits_index(exact.len(), spec.dimensions));
        let read = partition.partition.read();
        let target = captured_target(partition.partition, declaration, 0)?;
        check_cancellation(partition)?;
        let mut candidates = OrderedCandidates::new(Direction::new(false, *nulls_first), partition.memory)?;
        let now = partition.index_clock();

        let limits_match_cut = read_step::reads_pinned_cut(
            matches!(partition.population, IndexPopulation::Unfiltered(_)),
            partition.bounds.system_time.is_point(),
            partition.partition.cut().recorded_time == Some(partition.bounds.system_time.lower()),
            partition.bounds.valid_time.is_point(),
            read.snapshot().has_overlays(),
        );
        let routers = if read_step::asks_routers(limit, spec.recall < 1.0, limits_match_cut, components.is_some()) {
            self.0.committed(partition, &mut candidates.admission).await?
        } else {
            Vec::new()
        };

        let calibrated = |place: &[u8]| {
            let cut = partition.partition.cut().basis.version();
            routers.iter().filter(|router| {
                let scope = &router.generation.id().scope;
                read_step::routes_index(
                    scope.table == target.key.table, scope.projection == target.key.identity,
                    scope.table_generation == target.key.generation, scope.place.as_slice() == place,
                )
            }).fold(None, |held, router| if router.takes_over(held, cut) { Some(router) } else { held })
                .filter(|router| router.calibration.is_some())
        };
        let all = (Vec::new(), Vec::new());
        let home_exceptions = prefix_range(vector_generation_prefix(b"", SQL_VECTOR_EXCEPTIONS));
        let check_home_exceptions = read_step::exceptions_first(
            read.snapshot().placement(&declaration.table).is_home(), calibrated(b"").is_some(),
        );
        let range = if check_home_exceptions { &home_exceptions } else { &all };
        let sections = capture(partition, declaration, 0, range).await?;
        let view = sections.read();
        for place in sections.places() {
            if let Some(router) = calibrated(place)
                && let Some((exact, routing)) = &components
            {
                let exceptions = prefix_range(vector_generation_prefix(place, SQL_VECTOR_EXCEPTIONS));
                if entries(&view, &exceptions, partition.bounds, now).next().is_none() {
                    let probe = CalibratedProbe { router, exact, routing, limit, recall: spec.recall };
                    probe.collect(declaration, partition, &mut candidates).await?;
                    continue;
                }
            }

            let exact = if check_home_exceptions {
                Some(capture(partition, declaration, 0, &all).await?)
            } else {
                None
            };
            let exact_view = exact.as_ref().map(|sections| sections.read());
            let view = exact_view.as_ref().unwrap_or(&view);
            let flat = vector_flat_range(place);
            for entry in entries(view, &flat, partition.bounds, now) {
                let key = match &components {
                    Some((exact, _)) => distance_key(score(entry, exact)?),
                    None => unscored_key(null_probe, candidates.direction),
                };
                check_cancellation(partition)?;
                candidates.insert(Iid(entry.version.iid), key, 0)?;
            }
            let exception = |tag| {
                let mut prefix = vector_generation_prefix(place, SQL_VECTOR_EXCEPTIONS);
                prefix.push(tag);
                prefix_range(prefix)
            };
            for entry in entries(view, &exception(SQL_VECTOR_NULL), partition.bounds, now) {
                check_cancellation(partition)?;
                candidates.insert(Iid(entry.version.iid), OrderKey::Null, 0)?;
            }
            for entry in entries(view, &exception(SQL_VECTOR_RESIDUAL), partition.bounds, now) {
                let key = unscored_key(null_probe, candidates.direction);
                check_cancellation(partition)?;
                candidates.insert(Iid(entry.version.iid), key, 0)?;
            }
        }
        Ok(candidates.finish())
    }
}

fn score(entry: &SignedEntry, probe: &[f64]) -> Result<f64> {
    let dimensions = probe.len();
    let end = read_step::components_end(dimensions, entry.payload.len()).ok_or_else(invalid_record)?;
    let bytes = entry.payload.get(..end).ok_or_else(invalid_record)?;
    let (components, _) = bytes.as_chunks::<8>();
    let component = |index: usize| {
        let value = f64::from_be_bytes(*components.get(index).ok_or_else(invalid_record)?);
        if !value.is_finite() { return Err(invalid_record()); }
        Ok(value)
    };
    rtdb_lang::functions::search::cosine_distance_with(dimensions, component, |i| probe.get(i).copied().ok_or_else(invalid_record))
}

fn distance_key(distance: f64) -> OwnedOrderKey { OrderKey::Float(TotalF64::new(distance)) }

fn unscored_key(null_probe: bool, direction: Direction) -> OwnedOrderKey {
    match read_step::unscored(null_probe, direction.nulls_first) {
        Unscored::Null => OrderKey::Null,
        Unscored::Least => distance_key(0.0),
    }
}

struct CalibratedProbe<'a> {
    router: &'a CommittedRouter,
    exact: &'a [f64],
    routing: &'a [f32],
    limit: usize,
    recall: f64,
}

impl CalibratedProbe<'_> {
    async fn collect(
        &self, declaration: &IndexDeclaration, partition: &PartitionReadContext<'_>, candidates: &mut OrderedCandidates,
    ) -> Result<()> {
        let id = self.router.generation.id();
        let sections = captured_router_sections(
            partition.partition, partition.storage, partition.memory, declaration, self.router,
        ).await?;
        let view = sections.read();
        // SQL has no per-answer approximation marker. Calibration controls how
        // many cells to open at minimum, never how many rows may be missing.
        let budget = self.router.calibration.as_ref().ok_or_else(invalid_record)?
            .cells(self.limit, self.recall, self.router.model.leaves());
        candidates.admission.charge((self.limit * size_of::<TotalF64>()) as u64)?;
        let mut first_page = FirstPageRecall::new(self.limit);
        let prior_candidates = candidates.len();
        let now = partition.index_clock();
        for (index, cell) in self.router.model.probe(self.routing)?.into_iter().enumerate() {
            check_cancellation(partition)?;
            if read_step::read_enough(index, budget, candidates.len(), prior_candidates, FLAT_POPULATION)
                && first_page.certifies(sql_lower_bound(cell.lower_bound))
            {
                break;
            }
            let range = prefix_range(vector_cell_prefix(&id.scope.place, id.staged_at.0, &cell.path));
            for entry in entries(&view, &range, partition.bounds, now) {
                check_cancellation(partition)?;
                observe_candidate(
                    partition.population, candidates, &mut first_page, Iid(entry.version.iid), score(entry, self.exact)?,
                )?;
            }
        }
        Ok(())
    }
}

fn observe_candidate(
    population: IndexPopulation, candidates: &mut OrderedCandidates, first_page: &mut FirstPageRecall,
    iid: Iid, distance: f64,
) -> Result<()> {
    // Keep ordered window boundaries stable even when resolution skips this IID.
    let nominated = candidates.insert(iid, distance_key(distance), 0)?;
    if read_step::witnesses_rank(nominated, population.may_contain(iid)) {
        first_page.observe(distance);
    }
    Ok(())
}

fn sql_lower_bound(router_bound: f64) -> f64 {
    // Both normalized float32 operands are rounded before routing. This covers the sum of their
    // unit-vector error bounds and the float64 accumulations for at most 4096 components.
    if !(0.0..=2.0).contains(&router_bound) { return 0.0; }
    (router_bound - 1e-6).max(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::{projection::{VersionId, binary_code}, section::{Sign, Summary}};

    #[test]
    fn only_distinct_in_range_nominations_pay_for_the_sql_prefix() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut candidates = OrderedCandidates::new(Direction::ASC_NULLS_LAST, &memory).unwrap();
        let iid = |n| Iid([n; 16]);
        let population = IndexPopulation::Unfiltered(Some((iid(2), iid(4))));
        let mut page = FirstPageRecall::new(2);
        for (id, distance) in [(1, 0.0), (5, 0.1), (2, 0.3), (2, 0.2)] {
            observe_candidate(population, &mut candidates, &mut page, iid(id), distance).unwrap();
        }
        assert_eq!(candidates.len(), 3);
        assert!(!page.certifies(0.5));
        observe_candidate(population, &mut candidates, &mut page, iid(4), 0.25).unwrap();
        assert!(!page.certifies(0.3));
        assert!(page.certifies(0.31));
        for invalid in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -1.0, 2.1] {
            assert!(!page.certifies(sql_lower_bound(invalid)));
        }
        let IndexAnswer::Ordered(stream) = candidates.finish() else { panic!("expected ordered bounds") };
        use futures::{TryStreamExt, executor::block_on};
        let rows = block_on(stream.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(rows.iter().map(|row| row.iid).collect::<Vec<_>>(), [iid(1), iid(5), iid(2), iid(4)]);
        assert_eq!(*rows[2].bound.key(), distance_key(0.2));
    }

    #[test]
    fn signed_sql_vector_ranking_keeps_float64_precision_and_certifies_only_strict_bounds() {
        let exact = [1.0, 1.0 + f64::from(f32::EPSILON) / 4.0];
        let probe = [1.0, -1.0];
        let rounded = exact.map(|value| value as f32);
        let mut payload: Vec<_> = exact.into_iter().flat_map(f64::to_be_bytes).collect();
        payload.extend(binary_code(&rounded));
        payload.extend(i64::MAX.to_be_bytes());
        let entry = SignedEntry {
            key: Vec::new(), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
            at: 1, time: 1, sign: Sign::Plus, payload, summary: Summary::default(),
        };
        let distance = score(&entry, &probe).unwrap();
        assert!(distance > 1.0);
        assert!(score(&entry, &[0.0, 0.0]).is_err());
        assert!(score(&entry, &[1.0]).is_err());
        assert_eq!(rounded, [1.0, 1.0]);

        let mut first_page = FirstPageRecall::new(2);
        first_page.observe(0.1);
        let mut fractional = FirstPageRecall::new(1);
        fractional.observe(0.1);
        assert!(fractional.certifies(0.5));
        assert!(!first_page.certifies(0.5));
        assert!(!first_page.certifies(2.0));
        first_page.observe(distance);
        assert!(!first_page.certifies(distance));
        assert!(!first_page.certifies(sql_lower_bound(distance + 1e-8)));
        first_page.observe(0.2);
        assert!(first_page.certifies(sql_lower_bound(distance)));
    }
}
