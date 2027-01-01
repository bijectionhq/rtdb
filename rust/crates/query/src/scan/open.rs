#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod open_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod open_w51_step;

use std::{collections::{BTreeSet, VecDeque}, sync::Arc};

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use rtdb_fold_persisted::{read::Partition, snapshot::Snapshot};
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{AccessClaim, ClaimShape, ColumnId, Expr, ScalarId, Scan, ScanPath, Schema, UnaryOp};
use rtdb_columnar::{BatchCursor, ColumnBatch};
use crate::operators::{Predicates, expressions::BatchFilter, join_filters::Pushdowns};
use rtdb_plan::CandidateIids;
use rtdb_query_scan::{BoundMerge, JoinFilterBuild, JoinFilterObservation, OrderedHeadSource, PartitionRead, PartitionScan, ScanFragment, ScanFragmenter, ScanObservation, ScanPart, ScanParts, basis::bounds_at};
use rtdb_storage_encoding::{id::Iid, order::OrderBound};
use {rtdb_value::{error::Result, time::TemporalBounds}, rtdb_storage_encoding::order::{Direction, OrderKey}};

use rtdb_plan::index_read::{IndexAnswer, IndexPopulation, IndexReader, OrderedStep, OrderedSteps, PartitionReadContext};
use rtdb_query_scan::side_index::PartitionCapture;

use crate::{
    point_read::{
        PointOutcome, PointRead,
        access_path::AccessPathSelection,
        gather::PointGatherer,
    }, execution::Execution, invalid, scan_admission::ScanAdmission};

use super::{PushdownFilters, ScanCursor, bind_partition, persisted_bytes};

const ORDERED_HEAD_WINDOW: usize = 64;

fn intersect_confined(
    share: Option<(Iid, Iid)>,
    slice: Option<(Iid, Iid)>,
) -> Option<Option<(Iid, Iid)>> {
    let bounds = |(lo, hi): (Iid, Iid)| (u128::from_be_bytes(lo.0), u128::from_be_bytes(hi.0));
    let confined = open_step::confine(share.map(bounds), slice.map(bounds))?;
    Some(confined.map(|(lo, hi)| (Iid(lo.to_be_bytes()), Iid(hi.to_be_bytes()))))
}

fn partition_read(
    scan: Scan, execution: &Execution, snapshot: &Snapshot, storage: &Arc<BufferPool>, bounds: TemporalBounds,
    pushdowns: Option<Arc<Pushdowns>>, canonical_entity_iids: bool,
) -> Result<PartitionRead<Execution>> {
    let mut read = bind_partition(snapshot.clone(), Arc::clone(storage), scan, execution.clone(), bounds)?;
    read.pushdowns = pushdowns.map(PushdownFilters);
    read.canonical_entity_iids = canonical_entity_iids;
    Ok(read)
}

impl ScanCursor {
    pub(crate) fn open_boxed(
        scan: Scan, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    ) -> futures::future::BoxFuture<'static, Result<Self>> {
        Box::pin(Self::open(scan, execution, pushdowns))
    }

    pub(crate) async fn open(scan: Scan, execution: Execution, pushdowns: Option<Arc<Pushdowns>>) -> Result<Self> {
        let context = Arc::clone(&execution.context);
        let scan_permit = ScanAdmission::admit_scan(&context)?;
        let database = context.catalog.database(&scan.table.name.database)?;
        let database_partitions = database.partitions();
        let scan = ScanAdmission::normalize(
            scan, &context.catalog, database_partitions.first().map(Partition::snapshot), execution.parameters.as_parameters(),
        )?;
        let visibility = execution.context.visibility();
        visibility.admit_table()?;
        let restricted = visibility.restricts_table();
        let accelerate = open_w51_step::accelerate(
            scan.nullness.is_empty(), database.is_shared(), restricted, context.scan_iid_range.is_some(),
        );
        let name = &scan.table.name;
        let bytes = open_w51_step::scan_bytes(name.database.len(), name.table.schema.len(), name.table.table.len())
            .ok_or_else(|| invalid(crate::errors::SCAN_SIZE, "Scan labels exceed allocation range"))?;
        let reservation = context.memory.reserve(bytes)?;
        let filters = ScanFilters::bind_filters(&scan, &execution, database, pushdowns.as_deref())?;
        let fragmenter = accelerate.then(|| execution.context.catalog.fragmenter.clone()).flatten();
        let _gatherer_charge = context.memory.reserve(database_partitions.len().saturating_mul(size_of::<PointGatherer<'_>>()))?;
        let gatherers: Vec<_> = database.snapshots().map(|partition| PointGatherer {
            scan: &scan, execution: &execution, pushdowns: pushdowns.clone(), partition,
            storage: &database.storage, observation: Arc::clone(&filters.observation),
        }).collect();
        let admission_only = context.scan_demand == crate::context::ScanDemand::AdmissionOnly;
        let claim = ActiveClaim::bind_claim(&scan, &execution, database, restricted, admission_only, pushdowns.is_some())?;
        let mut assembly = ScanAssembly {
            parts: VecDeque::with_capacity(database_partitions.len().max(1)),
            ordered_heads: Vec::new(), exact_scans: VecDeque::new(), fragmenter,
        };
        assembly.collect_partitions(database, &gatherers, &filters, claim.as_ref(), admission_only, accelerate).await?;
        let parts = assembly.finish(&scan, &execution, filters.observation)?;
        Ok(Self { parts, _reservation: reservation, _scan_permit: scan_permit })
    }
}

struct ScanFilters {
    observation: Arc<dyn ScanObservation>,
    join_filter: Option<Arc<dyn JoinFilterObservation>>,
    canonical_entity_iids: bool,
}

impl ScanFilters {
    fn bind_filters(scan: &Scan, execution: &Execution, database: &crate::DatabaseSnapshot, pushdowns: Option<&Pushdowns>) -> Result<Self> {
        let canonical_entity_iids = scan.access.points().is_none()
            && pushdowns.is_some_and(|filters| filters.needs_entity_iid_proof(&scan.columns))
            && database.snapshots().all(|snapshot| snapshot.has_home_entity_iids(&scan.table.name.table));
        let observation = execution.scan_observation();
        let join_filter = pushdowns
            .and_then(|filters| filters.iid_evidence(&scan.columns, canonical_entity_iids, scan.access.points().is_some()))
            .and_then(|evidence| observation.record_join_filter_build(JoinFilterBuild {
                distinct_keys: evidence.build_distinct,
                complete: evidence.complete,
                admitted: evidence.admitted,
            }));
        if let (Some(analysis), Some(pushdowns)) = (&execution.analysis, pushdowns) {
            analysis.set_pushdowns(pushdowns, &scan.columns, canonical_entity_iids, &execution.context.memory)?;
        }
        Ok(Self { observation, join_filter, canonical_entity_iids })
    }
}

struct ActiveClaim<'a> {
    claim: &'a AccessClaim,
    reader: &'a dyn IndexReader,
    parameters: rtdb_plan::BoundParameters,
    residual: bool,
}

impl<'a> ActiveClaim<'a> {
    fn bind_claim(
        scan: &'a Scan, execution: &'a Execution, database: &crate::DatabaseSnapshot,
        restricted: bool, admission_only: bool, pushed: bool,
    ) -> Result<Option<Self>> {
        if !open_w51_step::can_claim(scan.nullness.is_empty(), restricted, admission_only) {
            return Ok(None);
        }
        let Some(claim) = scan.access.claim() else { return Ok(None); };
        let Some(reader) = execution.context.side_indexes().reader(&claim.kind) else { return Ok(None); };
        let parameters = plan_bound_parameters(&execution.parameters)?;
        let may_expire = !scan.includes_expired && database.snapshots().any(|snapshot| snapshot.may_expire(&scan.table.name.table));
        let residual = open_w51_step::residual(may_expire, pushed, !scan.predicates.is_empty(), scan.access.points().is_some());
        Ok(Some(Self { claim, reader, parameters, residual }))
    }

    async fn read_index(&self, partition: &Partition, input: &PartitionInput<'_>) -> Result<IndexAnswer> {
        let claim = self.claim;
        let scan = input.gatherer.scan;
        let execution = input.gatherer.execution;
        let declaration = partition.declaration(&scan.table.name.table, &claim.declaration_name)
            .filter(|decl| decl.kind == claim.kind && decl.generation == claim.declaration_generation)
            .ok_or_else(|| rtdb_fold_persisted::index::section_missing(&scan.table.name.table))?;
        let generation = partition.definition(&scan.table.name.table).map_or(0, |definition| definition.generation);
        if !rtdb_query_scan::index_holds_shown_rows(input.gatherer.partition, scan, input.bounds, generation) {
            return Ok(IndexAnswer::Primary);
        }
        let population = if self.residual {
            IndexPopulation::Residual(input.confined)
        } else {
            IndexPopulation::Unfiltered(input.confined)
        };
        let capture = PartitionCapture { partition, storage: input.gatherer.storage, memory: &execution.context.memory };
        let token = execution.context.cancellation.clone();
        let read_context = PartitionReadContext {
            population,
            partition: &capture,
            bounds: input.bounds,
            parameters: &self.parameters,
            memory: &execution.context.memory,
            cancelled: Arc::new(move || token.is_cancelled()),
            text_scorer: ordered_text_scorer(claim, execution)?,
        };
        self.reader.read(claim, &declaration, &read_context).await
    }
}

struct PartitionInput<'a> {
    gatherer: &'a PointGatherer<'a>,
    filters: &'a ScanFilters,
    bounds: TemporalBounds,
    confined: Option<(Iid, Iid)>,
}

impl PartitionInput<'_> {
    fn record_path(&self, path: ScanPath) -> Result<()> {
        if let Some(analysis) = &self.gatherer.execution.analysis { analysis.record_scan_path(path)?; }
        Ok(())
    }

    fn confined_read(&self) -> Result<PartitionRead<Execution>> {
        let gatherer = self.gatherer;
        let mut read = partition_read(
            gatherer.scan.clone(), gatherer.execution, gatherer.partition, gatherer.storage, self.bounds,
            gatherer.pushdowns.clone(), self.filters.canonical_entity_iids,
        )?;
        read.confined = self.confined;
        Ok(read)
    }

    fn projected(&self, candidates: Option<CandidateIids>) -> Result<PartitionScan<Execution>> {
        Ok(PartitionScan::projected(
            self.confined_read()?, Arc::clone(&self.gatherer.observation), candidates, self.filters.join_filter.clone(),
        ))
    }
}

/// Accumulate each partition's answer before choosing a union or an ordered merge.
struct ScanAssembly {
    parts: VecDeque<ScanPart<Execution>>,
    ordered_heads: Vec<Box<dyn OrderedHeadSource>>,
    exact_scans: VecDeque<PartitionScan<Execution>>,
    fragmenter: Option<Arc<dyn ScanFragmenter>>,
}

impl ScanAssembly {
    async fn collect_partitions(
        &mut self, database: &crate::DatabaseSnapshot, gatherers: &[PointGatherer<'_>], filters: &ScanFilters,
        claim: Option<&ActiveClaim<'_>>, admission_only: bool, accelerate: bool,
    ) -> Result<()> {
        for (partition, gatherer) in database.partitions().iter().zip(gatherers) {
            let scan = gatherer.scan;
            let snapshot = gatherer.partition;
            let context = &gatherer.execution.context;
            let visibility = context.visibility();
            if visibility.filters_table() { continue; }
            partition.read().check_opened(&scan.table.name.table)?;
            let Some(confined) = partition.share().of_table(snapshot.placement(&scan.table.name.table)) else { continue };
            let Some(confined) = intersect_confined(confined, context.scan_iid_range) else { continue };
            let system_limit = database.system_limit(snapshot.system_time_cap());
            let bounds = bounds_at(scan, snapshot, system_limit, gatherer.execution).await?;
            rtdb_query_scan::check_dropped_types(snapshot, scan, bounds)?;
            // Index capture and point resolution both read data. Admission ends before either.
            if admission_only { continue; }
            let input = PartitionInput { gatherer, filters, bounds, confined };
            if let Some(active) = claim {
                let answer = active.read_index(partition, &input).await?;
                self.accept_answer(&input, &active.claim.shape, answer)?;
            } else {
                self.open_unclaimed(&input, database, accelerate).await?;
            }
        }
        Ok(())
    }

    fn accept_answer(&mut self, input: &PartitionInput<'_>, shape: &ClaimShape, answer: IndexAnswer) -> Result<()> {
        match (answer, shape) {
            (IndexAnswer::Primary, _) => {
                input.record_path(AccessPathSelection::primary_path(input.gatherer.scan))?;
                self.exact_scans.push_back(input.projected(None)?);
                Ok(())
            }
            (IndexAnswer::Candidates(candidates), _) => self.add_candidates(input, shape, candidates),
            (IndexAnswer::Ordered(stream), ClaimShape::Ordered { .. }) =>
                self.add_ordered(input, stream.map_ok(OrderedStep::Entry).boxed(), None),
            (IndexAnswer::OrderedWithFrontiers { stream, null_suffix },
                ClaimShape::Ordered { descending: false, nulls_first: false, .. }) =>
                self.add_ordered(input, stream, null_suffix),
            (IndexAnswer::Ordered(_) | IndexAnswer::OrderedWithFrontiers { .. }, _) =>
                Err(invalid(crate::errors::KIND_MISMATCH, "Index bounds do not match the scan order")),
        }
    }

    fn add_candidates(&mut self, input: &PartitionInput<'_>, shape: &ClaimShape, candidates: CandidateIids) -> Result<()> {
        input.record_path(ScanPath::Claimed)?;
        if candidates.is_empty() { return Ok(()); }
        let part = input.projected(Some(candidates))?;
        match shape {
            ClaimShape::Ordered { .. } => self.exact_scans.push_back(part),
            ClaimShape::Narrow => self.parts.push_back(ScanPart::Local(part)),
        }
        Ok(())
    }

    fn add_ordered(&mut self, input: &PartitionInput<'_>, stream: OrderedSteps, sparse: Option<ColumnId>) -> Result<()> {
        input.record_path(ScanPath::Claimed)?;
        let gatherer = input.gatherer;
        let scan = gatherer.scan;
        let execution = gatherer.execution;
        let present = if let Some(column) = sparse {
            // One IID can have both NULL and present occurrences in a temporal scan.
            // Split after resolution, leaving the original predicates above both heads.
            let field = scan.columns.iter().find(|field| field.id == column)
                .ok_or_else(|| invalid(crate::errors::KIND_MISMATCH, "Missing sparse order column"))?;
            let schema = Arc::new(Schema::new(scan.columns.clone())?);
            let primary = input.projected(None)?;
            let nulls = BatchFilter::new(Box::new(primary), (*schema).clone(),
                Expr::unary(UnaryOp::IsNull, field.expression()), execution.expressions())?;
            self.ordered_heads.push(Box::new(NullSuffix(Some(nulls))));
            Some(Predicates::new(schema, vec![Expr::unary(UnaryOp::IsNotNull, field.expression())].into())?)
        } else { None };
        self.ordered_heads.push(Box::new(OrderedPartitionHead {
            stream,
            present,
            buffered: None,
            stream_exhausted: false,
            pending: None,
            snapshot: gatherer.partition.clone(),
            storage: Arc::clone(gatherer.storage),
            scan: scan.clone(),
            execution: execution.clone(),
            bounds: input.bounds,
            confined: input.confined,
            observation: Arc::clone(&gatherer.observation),
            join_filter: input.filters.join_filter.clone(),
            pushdowns: gatherer.pushdowns.clone(),
            canonical_entity_iids: input.filters.canonical_entity_iids,
        }));
        Ok(())
    }

    async fn open_unclaimed(
        &mut self, input: &PartitionInput<'_>, database: &crate::DatabaseSnapshot, accelerate: bool,
    ) -> Result<()> {
        let gatherer = input.gatherer;
        let scan = gatherer.scan;
        let bounds = input.bounds;
        let (path, opened) = if accelerate {
            let selector = AccessPathSelection { gatherer, database };
            open_point_path(&selector, bounds, input.filters.canonical_entity_iids, input.confined).await?
        } else {
            let path = AccessPathSelection::primary_path(scan);
            (path, OpenedPartition::Primary)
        };
        input.record_path(path)?;
        match opened {
            OpenedPartition::Empty => {}
            OpenedPartition::Rows(batch) => self.parts.push_back(ScanPart::Resolved(Some(batch))),
            OpenedPartition::Primary => self.add_primary(input, database)?,
        }
        Ok(())
    }

    fn add_primary(&mut self, input: &PartitionInput<'_>, database: &crate::DatabaseSnapshot) -> Result<()> {
        let gatherer = input.gatherer;
        let scan = gatherer.scan;
        let snapshot = gatherer.partition;
        let context = &gatherer.execution.context;
        let read = input.confined_read()?;
        // A peer knows neither an open transaction's writes nor its time.
        let split = match (&self.fragmenter, snapshot.tx_basis()) {
            (Some(fragmenter), Some(basis)) if open_w51_step::can_split(
                scan.access.points().is_some(), context.text_bindings.is_some(), database.partitions().len(),
                snapshot.has_overlays(), snapshot.transaction_time().is_some(),
            ) => fragmenter.depth(&scan.table.name.database, &scan.table.name.table, persisted_bytes(snapshot)).map(|depth| (depth, basis)),
            _ => None,
        };
        let project = |read| PartitionScan::projected(
            read, Arc::clone(&gatherer.observation), None, input.filters.join_filter.clone(),
        );
        match split {
            Some((depth, basis)) => for prefix in depth.prefixes() {
                let fallback = project(PartitionRead { confined: Some(prefix.range()?), ..read.clone() });
                let origin = context.catalog.fragment_origin.clone();
                let request = Arc::new(ScanFragment::of(scan, prefix, basis, origin, input.bounds, &context.timezone));
                self.parts.push_back(ScanPart::fragment(request, fallback));
            },
            None => self.parts.push_back(ScanPart::Local(project(read))),
        }
        Ok(())
    }

    fn finish(self, scan: &Scan, execution: &Execution, observation: Arc<dyn ScanObservation>) -> Result<ScanParts<Execution>> {
        let Self { mut parts, ordered_heads, exact_scans, fragmenter } = self;
        if !ordered_heads.is_empty()
            && let Some(ClaimShape::Ordered { descending, nulls_first, .. }) = scan.access.claim().map(|claim| &claim.shape)
        {
            let merge = BoundMerge::new(
                ordered_heads,
                exact_scans,
                Direction::new(*descending, *nulls_first),
                Arc::clone(&execution.context.memory),
            )?;
            return Ok(ScanParts::ordered(merge));
        }
        for exact in exact_scans {
            parts.push_back(ScanPart::Local(exact));
        }
        Ok(ScanParts::new(parts, fragmenter, observation, Arc::clone(&execution.context.memory)))
    }
}

fn ordered_text_scorer<'a>(
    claim: &rtdb_plan::AccessClaim, execution: &'a Execution,
) -> Result<Option<&'a Arc<rtdb_text::score::Scorer>>> {
    let ClaimShape::Ordered { order_key: Expr::Call { dispatch, args, .. }, .. } = &claim.shape else { return Ok(None); };
    if dispatch.scalar_id() != ScalarId::SearchScore { return Ok(None); }
    text_scorer(args, execution)
}

fn text_scorer<'a>(
    args: &[Expr], execution: &'a Execution,
) -> Result<Option<&'a Arc<rtdb_text::score::Scorer>>> {
    let [Expr::Column { id, .. }, probe, ..] = args else {
        return Err(invalid(rtdb_lang::errors::REQUIRES_INDEX, "An ordered text claim requires a stored column"));
    };
    let probe = match probe {
        Expr::Literal(value) => Some(value),
        Expr::Parameter { index, .. } => execution.parameters.as_parameters().get(*index)?,
        _ => None,
    };
    if matches!(probe, Some(rtdb_storage_encoding::value::Value::Null | rtdb_storage_encoding::value::Value::Undefined)) {
        return Ok(None);
    }
    let analyzer = rtdb_plan::call_analyzer(ScalarId::SearchScore, args)?;
    let scorer = match probe {
        Some(rtdb_storage_encoding::value::Value::Utf8(probe)) => execution.context.text_bindings.as_ref()
            .and_then(|binding| binding.scorer(*id, probe, analyzer)),
        _ => None,
    };
    scorer.map(Some).ok_or_else(|| invalid(rtdb_lang::errors::REQUIRES_INDEX, "An ordered text claim requires an admitted scorer"))
}

fn plan_bound_parameters(
    params: &rtdb_eval::parameters::BoundParameters,
) -> Result<rtdb_plan::BoundParameters> {
    let mut values = Vec::with_capacity(params.width());
    for idx in 0..params.width() {
        let value = params
            .get(idx)?
            .cloned()
            .unwrap_or(rtdb_storage_encoding::value::Value::Null);
        values.push(value);
    }
    rtdb_plan::BoundParameters::bind(&[], values)
}

/// A sparse order's primary scan is never polled if a finite cutoff wins.
struct NullSuffix(Option<BatchFilter>);

#[async_trait]
impl OrderedHeadSource for NullSuffix {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let Some(filter) = self.0.as_mut() else { return Ok(None); };
        let batch = filter.next_batch().await?;
        if batch.is_none() { self.0 = None; }
        Ok(batch)
    }

    fn remaining(&self) -> Option<OrderBound> {
        self.0.as_ref().map(|_| OrderBound::new(OrderKey::Null, None, Direction::ASC_NULLS_LAST))
    }

    fn is_exhausted(&self) -> bool { self.0.is_none() }
}

struct OrderedPartitionHead {
    stream: OrderedSteps,
    present: Option<Predicates>,
    buffered: Option<OrderedStep>,
    stream_exhausted: bool,
    pending: Option<(OrderBound, std::vec::IntoIter<ColumnBatch>)>,
    snapshot: Snapshot,
    storage: Arc<BufferPool>,
    scan: Scan,
    execution: Execution,
    bounds: TemporalBounds,
    confined: Option<(Iid, Iid)>,
    observation: Arc<dyn ScanObservation>,
    join_filter: Option<Arc<dyn JoinFilterObservation>>,
    pushdowns: Option<Arc<Pushdowns>>,
    canonical_entity_iids: bool,
}

// Publish the window only after all of its reads succeed.
async fn resolve_window(part: &mut impl BatchCursor) -> Result<std::vec::IntoIter<ColumnBatch>> {
    let mut resolved = Vec::new();
    while let Some(batch) = part.next_batch().await? {
        resolved.push(batch);
    }
    Ok(resolved.into_iter())
}

impl OrderedPartitionHead {
    async fn window_batches(&mut self, window: BTreeSet<Iid>) -> Result<std::vec::IntoIter<ColumnBatch>> {
        let candidates = CandidateIids::from_set(window, &self.execution.context.memory)?;
        let mut read = partition_read(
            self.scan.clone(),
            &self.execution,
            &self.snapshot,
            &self.storage,
            self.bounds,
            self.pushdowns.clone(),
            self.canonical_entity_iids,
        )?;
        read.confined = self.confined;
        let mut part = PartitionScan::projected(
            read, Arc::clone(&self.observation), Some(candidates), self.join_filter.clone(),
        );
        if let Some(present) = &self.present {
            let mut filtered = BatchFilter::admitted(Box::new(part), present, self.execution.expressions());
            return resolve_window(&mut filtered).await;
        }
        resolve_window(&mut part).await
    }

    async fn prefetch_step(&mut self) -> Result<()> {
        if open_step::prefetch(self.stream_exhausted, self.buffered.is_some()) {
            match self.stream.next().await.transpose()? {
                Some(next) => self.buffered = Some(next),
                None => self.stream_exhausted = true,
            }
        }
        Ok(())
    }

    async fn read_window(&mut self) -> Result<Option<(OrderBound, BTreeSet<Iid>)>> {
        let mut window = BTreeSet::new();
        let mut window_bound: Option<OrderBound> = None;
        while open_step::window_has_room(window.len(), ORDERED_HEAD_WINDOW) {
            let next = match self.buffered.take() {
                Some(entry) => Some(entry),
                None => self.stream.next().await.transpose()?,
            };
            match next {
                None => {
                    self.stream_exhausted = true;
                    break;
                }
                Some(OrderedStep::Entry(entry)) => {
                    window_bound.get_or_insert(entry.bound);
                    window.insert(entry.iid);
                }
                Some(OrderedStep::Frontier(bound)) if !window.is_empty() => {
                    self.buffered = Some(OrderedStep::Frontier(bound));
                    break;
                }
                Some(OrderedStep::Frontier(_)) => continue,
            };
        }
        self.prefetch_step().await?;
        Ok(window_bound.map(|bound| (bound, window)))
    }
}

#[async_trait]
impl OrderedHeadSource for OrderedPartitionHead {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some((_, batches)) = &mut self.pending {
            let batch = batches.next();
            if !open_step::keep_pending(batches.len()) { self.pending = None; }
            return Ok(batch);
        }
        while !self.stream_exhausted {
            let Some((bound, window)) = self.read_window().await? else { break; };
            let mut batches = self.window_batches(window).await?;
            if let Some(first) = batches.next() {
                if open_step::keep_pending(batches.len()) { self.pending = Some((bound, batches)); }
                return Ok(Some(first));
            }
        }
        Ok(None)
    }

    fn remaining(&self) -> Option<OrderBound> {
        match &self.pending {
            Some((bound, _)) => Some(bound.clone()),
            None => self.buffered.as_ref().map(|step| match step {
                OrderedStep::Entry(entry) => entry.bound.clone(),
                OrderedStep::Frontier(bound) => bound.clone(),
            }),
        }
    }

    fn is_exhausted(&self) -> bool {
        open_step::exhausted(self.stream_exhausted, self.pending.is_some())
    }
}

enum OpenedPartition {
    Empty,
    Rows(ColumnBatch),
    Primary,
}

async fn open_point_path(
    selector: &AccessPathSelection<'_>,
    bounds: TemporalBounds,
    canonical_entity_iids: bool,
    confined: Option<(Iid, Iid)>,
) -> Result<(ScanPath, OpenedPartition)> {
    let gatherer = selector.gatherer;
    let scan = gatherer.scan;
    if let Some(keys) = selector.points(bounds) {
        let read = PointRead { gatherer, database: selector.database };
        match read.read(bounds, keys).await? {
            PointOutcome::Declined => {}
            PointOutcome::Empty => return Ok((ScanPath::Points, OpenedPartition::Empty)),
            PointOutcome::Batch(batch) => return Ok((ScanPath::Points, OpenedPartition::Rows(batch))),
        }
    } else if let Some((keys, _charge)) = selector.pushed_points(bounds, canonical_entity_iids, confined)? {
        if keys.is_empty() {
            return Ok((ScanPath::Points, OpenedPartition::Empty));
        }
        let read = PointRead { gatherer, database: selector.database };
        match read.read(bounds, &keys).await? {
            PointOutcome::Declined => {}
            PointOutcome::Empty => return Ok((ScanPath::Points, OpenedPartition::Empty)),
            PointOutcome::Batch(batch) => return Ok((ScanPath::Points, OpenedPartition::Rows(batch))),
        }
    }
    let path = AccessPathSelection::primary_path(scan);
    Ok((path, OpenedPartition::Primary))
}

#[cfg(test)]
mod ordered_window_tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;

    struct Pages(std::vec::IntoIter<Result<ColumnBatch>>);

    #[async_trait]
    impl BatchCursor for Pages {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { self.0.next().transpose() }
    }

    #[tokio::test]
    async fn a_late_window_failure_discards_every_earlier_batch() {
        let memory = MemoryBudget::new(1 << 16);
        let page = |rows| ColumnBatch::settled(vec![], rows, memory.reserve(256).unwrap());
        let failure = invalid(crate::errors::SCAN_SIZE, "Window allocation failed");
        let mut partial = Pages(vec![page(2), Err(failure)].into_iter());
        assert!(matches!(resolve_window(&mut partial).await, Err(error) if error.code == crate::errors::SCAN_SIZE));
        let mut complete = Pages(vec![page(2), page(1)].into_iter());
        let batches = resolve_window(&mut complete).await.unwrap();
        assert_eq!(batches.map(|batch| batch.len).collect::<Vec<_>>(), [2, 1]);
    }
}
