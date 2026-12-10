use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::{
    catalog::Admission,
    index::sql::{captured_router_sections, captured_sections, captured_target},
};
use rtdb_format::{derived::{IndexDeclaration, KindId}, vector_index_spec::{VECTOR_KIND, VectorSpec, cosine_components}};
use rtdb_plan::{AccessClaim, ClaimShape, Expr, ParameterIndex};
use rtdb_query_scan::side_index::{IndexAnswer, IndexReader, OrderedEntry, PartitionReadContext, ReadOutcome};
use rtdb_typed::{
    index::{
        projection::{SQL_VECTOR_EXCEPTIONS, SQL_VECTOR_NULL, SQL_VECTOR_RESIDUAL, vector_cell_prefix, vector_generation_prefix},
        router::{CommittedRouter, FLAT_POPULATION, invalid_record},
        section::{ScanDirection, SignedEntry},
    },
    model::F64,
    query::{FirstPageRecall, VectorCandidates},
};
use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
    index_key::{KeyRange, prefix_range},
    order::{Direction, OrderBound, OrderKey, OwnedOrderKey, TotalF64},
    value::Value,
};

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
    ) -> Result<ReadOutcome> {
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
        let dimensions = spec.dimensions as usize;
        let components = cosine_components(probe).filter(|(exact, _)| exact.len() == dimensions);
        let read = partition.partition.read();
        let target = captured_target(read, declaration, 0)?;
        let mut candidates = Candidates::new(Direction::new(false, *nulls_first), partition)?;

        let limits_match_cut = partition.bounds.system_time.is_point()
            && partition.bounds.system_time.lower() == read.cut().system_time
            && partition.bounds.valid_time.is_point()
            && !read.snapshot().has_overlays();
        if limit != 0 && spec.recall < 1.0 && limits_match_cut
            && let Some((exact, routing)) = &components
        {
            let routers = self.0.committed(partition, &mut candidates.admission).await?;
            let router = routers.iter().find(|router| {
                let scope = &router.generation.id().scope;
                scope.table == target.key.table && scope.projection == target.key.identity
                    && scope.table_generation == target.key.generation && scope.place.is_empty()
                    && router.activation().is_some_and(|activation| activation <= read.cut().basis.version())
                    && router.calibration.is_some()
            });
            if let Some(router) = router {
                let exception_range = prefix_range(vector_generation_prefix(b"", SQL_VECTOR_EXCEPTIONS));
                let exceptions = captured_sections(read, partition.storage, partition.memory, declaration, 0, &exception_range).await?;
                let view = exceptions.read();
                if entries(&view, &exception_range, partition).next().is_none() {
                    let probe = CalibratedProbe { router, exact, routing, limit, recall: spec.recall };
                    probe.collect(declaration, partition, &mut candidates).await?;
                    return Ok(candidates.finish());
                }
            }
        }

        let all = (Vec::new(), Vec::new());
        let sections = captured_sections(read, partition.storage, partition.memory, declaration, 0, &all).await?;
        let view = sections.read();
        let flat = VectorCandidates::flat_range(b"");
        for entry in entries(&view, &flat, partition) {
            let key = match &components {
                Some((exact, _)) => distance_key(score(entry, exact)?),
                None if matches!(probe, Value::Null | Value::Undefined) => OrderKey::Null,
                None => candidates.minimum(),
            };
            candidates.add(entry, key, partition)?;
        }
        let exception = |tag| {
            let mut prefix = vector_generation_prefix(b"", SQL_VECTOR_EXCEPTIONS);
            prefix.push(tag);
            prefix_range(prefix)
        };
        for entry in entries(&view, &exception(SQL_VECTOR_NULL), partition) {
            candidates.add(entry, OrderKey::Null, partition)?;
        }
        for entry in entries(&view, &exception(SQL_VECTOR_RESIDUAL), partition) {
            let key = if matches!(probe, Value::Null | Value::Undefined) { OrderKey::Null } else { candidates.minimum() };
            candidates.add(entry, key, partition)?;
        }
        Ok(candidates.finish())
    }
}

fn entries<'read, 'section: 'read>(
    view: &'read rtdb_typed::index::section::IndexRead<'section>, range: &KeyRange, partition: &PartitionReadContext<'_>,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    view.entries_bitemporal(range, ScanDirection::Forward, partition.bounds, partition.bounds.system_time.lower().0)
}

fn score(entry: &SignedEntry, probe: &[f64]) -> Result<f64> {
    let dimensions = probe.len();
    let bytes = entry.payload.get(..dimensions * 8).ok_or_else(invalid_record)?;
    if entry.payload.len() != bytes.len() + dimensions.div_ceil(8) + 8 { return Err(invalid_record()); }
    let component = |index| {
        let start = index * 8;
        let raw: [u8; 8] = bytes[start..start + 8].try_into().map_err(|_| invalid_record())?;
        let value = f64::from_be_bytes(raw);
        if !value.is_finite() { return Err(invalid_record()); }
        Ok(value)
    };
    rtdb_lang::functions::search::cosine_distance_with(dimensions, component, |i| Ok(probe[i]))
}

fn distance_key(distance: f64) -> OwnedOrderKey { OrderKey::Float(TotalF64::new(distance)) }

struct Candidates {
    direction: Direction,
    admission: Admission,
    keys: BTreeMap<Iid, OwnedOrderKey>,
}

impl Candidates {
    fn new(direction: Direction, partition: &PartitionReadContext<'_>) -> Result<Self> {
        Ok(Self { direction, admission: Admission::read(partition.memory)?, keys: BTreeMap::new() })
    }

    fn minimum(&self) -> OwnedOrderKey {
        if self.direction.nulls_first { OrderKey::Null } else { distance_key(0.0) }
    }

    fn add(&mut self, entry: &SignedEntry, key: OwnedOrderKey, partition: &PartitionReadContext<'_>) -> Result<()> {
        use std::collections::btree_map::Entry;
        if partition.cancellation.is_cancelled() { return Err(cancelled()); }
        match self.keys.entry(Iid(entry.version.iid)) {
            Entry::Vacant(slot) => {
                self.admission.charge((4 * size_of::<OrderedEntry>()) as u64)?;
                slot.insert(key);
            }
            Entry::Occupied(mut slot) => {
                if self.direction.compare_key(&key, slot.get()).is_lt() { slot.insert(key); }
            }
        }
        Ok(())
    }

    fn finish(self) -> ReadOutcome {
        let Self { direction, admission, keys } = self;
        let mut ordered: Vec<_> = keys.into_iter().map(|(iid, key)| OrderedEntry {
            iid, bound: OrderBound::new(key, Some(iid), direction),
        }).collect();
        ordered.sort_unstable_by(|a, b| direction.compare_row(a.bound.key(), a.iid, b.bound.key(), b.iid));
        let entries = ordered.into_iter().map(move |entry| { let _held = &admission; Ok(entry) });
        ReadOutcome::Answer(IndexAnswer::Ordered(Box::pin(futures::stream::iter(entries))))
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
        &self, declaration: &IndexDeclaration, partition: &PartitionReadContext<'_>, candidates: &mut Candidates,
    ) -> Result<()> {
        let id = self.router.generation.id();
        let range = VectorCandidates::generation_range(&id.scope.place, id.staged_at.0);
        let sections = captured_router_sections(
            partition.partition.read(), partition.storage, partition.memory, declaration, self.router, &range,
        ).await?;
        let view = sections.read();
        let required = (self.limit as f64 * self.recall).ceil() as usize;
        let budget = self.router.calibration.as_ref().ok_or_else(invalid_record)?
            .cells(self.limit, self.recall, self.router.model.leaves());
        candidates.admission.charge((required * size_of::<F64>()) as u64)?;
        let mut first_page = FirstPageRecall::new(required);
        for (index, cell) in self.router.model.probe(self.routing)?.into_iter().enumerate() {
            if partition.cancellation.is_cancelled() { return Err(cancelled()); }
            if index >= budget && candidates.keys.len() > FLAT_POPULATION
                && first_page.certifies(sql_lower_bound(cell.lower_bound))
            {
                break;
            }
            let range = prefix_range(vector_cell_prefix(&id.scope.place, id.staged_at.0, &cell.path));
            for entry in entries(&view, &range, partition) {
                let distance = score(entry, self.exact)?;
                if !candidates.keys.contains_key(&Iid(entry.version.iid)) {
                    first_page.observe(F64(distance));
                }
                candidates.add(entry, distance_key(distance), partition)?;
            }
        }
        Ok(())
    }
}

fn sql_lower_bound(router_bound: f64) -> f64 {
    // Both normalized float32 operands are rounded before routing. This covers the sum of their
    // unit-vector error bounds and the float64 accumulations for at most 4096 components.
    (router_bound - 1e-6).max(0.0)
}

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::CANCELLED, "Vector index read cancelled")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::index::{
        projection::{VersionId, binary_code},
        section::{Sign, Summary},
    };

    #[test]
    fn signed_sql_vector_ranking_keeps_float64_precision_and_certifies_only_strict_bounds() {
        let exact = [1.0, 1.0 + f64::from(f32::EPSILON) / 4.0];
        let probe = [1.0, -1.0];
        let rounded = exact.map(|value| value as f32);
        let mut payload: Vec<_> = exact.into_iter().flat_map(f64::to_be_bytes).collect();
        payload.extend(binary_code(&rounded));
        payload.extend(i64::MAX.to_be_bytes());
        let entry = SignedEntry {
            key: Vec::new(), version: VersionId { iid: [1; 16], system_from: 1, ordinal: 0 },
            at: 1, time: 1, sign: Sign::Plus, payload, summary: Summary::default(),
        };
        let distance = score(&entry, &probe).unwrap();
        assert!(distance > 1.0);
        assert_eq!(rounded, [1.0, 1.0]);

        let mut first_page = FirstPageRecall::new(2);
        first_page.observe(F64(0.1));
        assert!(!first_page.certifies(2.0));
        first_page.observe(F64(distance));
        assert!(!first_page.certifies(distance));
        assert!(!first_page.certifies(sql_lower_bound(distance + 1e-8)));
        first_page.observe(F64(0.2));
        assert!(first_page.certifies(sql_lower_bound(distance)));
    }
}
