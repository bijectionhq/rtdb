//! Ordered secondary pages share their range fronts, stopping points and read evidence.
//! Only the source of the row differs between a covering and a materialized read.

use super::*;
use read_policy::SliceAction;
use rtdb_index::{encoding::decode_ordered_entry, section::SignedEntry};
use rtdb_query::sections::{
    index_seek::{OrderedPage, OrderedRun},
    ordered_merge::{Candidate, OrderedMerge, Steps, order_slices},
    read::{PrimaryColumnarPlan, RowPage, SECTION_PAGE_WORK, empty_columnar_batch, primary_keyset},
    seek::ordered_footprint,
};
use rtdb_read::{
    filter::{Filter, Keyset, OrderKey},
    query::{Answer, Projection, ReadFootprint, SectionCursor, SectionPosition, Shape, effective_limit},
    query_witness::{AnswerErasure, RowEvidence},
};
use rtdb_typed_index::index_projection::ordered_slices;
use rtdb_typed_plan::planning::SelectionBasis;
use rtdb_storage_encoding::zone_label::label_mask;
use bijection_effects::Tick;

type Hit<'a> = Candidate<'a, &'a SignedEntry>;
type Merge<'a> = OrderedMerge<'a, CoveringEntries<'a>, &'a SignedEntry>;
type Boundary = (Vec<u8>, Vec<u8>);
type PageAnswer = (TypedAnswer, Option<read::ColumnarRows>, Option<QueryWork>);

pub(super) enum Fetch<'a> {
    Index,
    Base { residual: &'a BTreeSet<String>, output: &'a BTreeSet<String> },
}

struct Scan<'a, 'head> {
    source: &'a DurableSections<'head>,
    read: DirectRead<'a>,
    planned: &'a TypedCoveringPlan,
    plan: &'a OrderedPage,
    project: &'a Projection,
    order: &'a [OrderKey],
    after: Option<&'a Keyset>,
    table: &'a TableRef,
    limit: usize,
    visibility: Option<&'a ScopeTagColumn>,
    access: RowAccess,
    executor: read::Executor,
    started: Option<Tick>,
    now: &'a (dyn Fn() -> Tick + Sync),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn evaluate_rows(
    source: &DurableSections<'_>, read: DirectRead<'_>, planned: &TypedCoveringPlan,
    visibility: Option<&ScopeTagColumn>, access: RowAccess, fetch: Fetch<'_>,
    started: Option<Tick>, now: &(dyn Fn() -> Tick + Sync), budget: &mut ReadBudget,
) -> Result<PageAnswer> {
    let (executor, wrong_shape, missing_order) = match fetch {
        Fetch::Index => (read::Executor::IndexOnlyRows, "An index-only page answers a row query", "An index-only page has no order"),
        Fetch::Base { .. } => (read::Executor::LateMaterialize, "A materialized page answers a row query", "A materialized page has no order"),
    };
    let Shape::Rows { project, order, limit, after } = &read.query.shape else { return Err(broken_read(wrong_shape)); };
    let plan = planned.ordered_page.as_ref().ok_or_else(|| broken_read(missing_order))?;
    let scan = Scan {
        source, read, planned, plan, project, order, after: after.as_ref(), table: source.registry.storage_table(&read.defined.def.table)?,
        limit: effective_limit(*limit), visibility, access, executor, started, now,
    };
    scan.run(fetch, budget).await
}

#[derive(Default)]
struct Progress {
    considered: usize,
    pruned: usize,
    entries: usize,
    candidates: usize,
    examined: u64,
    last: Option<Boundary>,
    lookahead: Option<Boundary>,
    capped: bool,
}

struct Output {
    page: RowPage<AdapterRow, Keyset>,
    erasure: AnswerErasure,
    progress: Progress,
}

/// Borrow positions until the front closes, copying only the final pair.
#[derive(Default)]
struct Positions<'a> {
    last: Option<(&'a [u8], &'a [u8])>,
    lookahead: Option<(&'a [u8], &'a [u8])>,
}

impl Progress {
    fn observed_hit<'a>(&mut self, hit: &Hit<'a>, positions: &mut Positions<'a>) {
        self.entries += hit.count();
        self.candidates += 1;
        positions.last = Some((hit.suffix, hit.place));
    }

    fn close_front(&mut self, positions: Positions<'_>) -> bool {
        let own = |(suffix, place): (&[u8], &[u8])| (suffix.to_vec(), place.to_vec());
        if positions.last.is_some() { self.last = positions.last.map(own); }
        self.lookahead = positions.lookahead.map(own);
        adapter_read_w32_step::ends_page(self.lookahead.is_some(), self.capped)
    }
}

enum Decoder<'a> {
    Index { keeps_all: bool, rows: Vec<(VersionId, Row)> },
    Base(Late<'a>),
}

impl<'a> Scan<'a, '_> {
    fn charged_bounds(&self, budget: &mut ReadBudget) -> Result<Vec<OrderedRun<'a>>> {
        let mut bounds = Vec::new();
        for bound in self.read.query.predicate.partition_in.iter().flat_map(|place| self.plan.ranges(place)) {
            budget.charge(adapter_read_w32_step::range_bytes(
                bound.range.0.capacity(), bound.range.1.capacity(), std::mem::size_of::<OrderedRun<'_>>(),
            ) as u64)?;
            bounds.push(bound);
        }
        Ok(bounds)
    }

    fn decoder(&self, fetch: Fetch<'_>) -> Decoder<'a> {
        match fetch {
            Fetch::Index => {
                let keeps_all = self.planned.index_columns.iter()
                    .chain(self.planned.descriptor.filter_columns.iter().map(|c| &c.name))
                    .all(|name| self.project.keeps(name));
                Decoder::Index { keeps_all, rows: Vec::new() }
            }
            Fetch::Base { residual, output } => Decoder::Base(self.late_columns(residual, output)),
        }
    }

    async fn run(&self, fetch: Fetch<'_>, budget: &mut ReadBudget) -> Result<PageAnswer> {
        let bounds = self.charged_bounds(budget)?;
        if bounds.is_empty() { return self.empty_page(&bounds); }
        let mut decoder = self.decoder(fetch);
        let mut out = Output {
            page: RowPage::new(self.limit), erasure: AnswerErasure::default(), progress: Progress::default(),
        };
        let mut steps = Steps::new(&bounds, self.plan.reverse, self.planned.descriptor.carries_valid_slices,
            adapter_read_w32_step::with_lookahead(self.limit));
        let mask = label_mask(&INDEX_ZONE_MAP_SALT, &self.read.query.predicate.partition_in);
        while !steps.is_done() {
            if self.read_front(&mut steps, mask, &mut decoder, &mut out, budget).await? { break; }
        }
        self.finish_page(&bounds, out)
    }

    async fn read_front(
        &self, steps: &mut Steps<'_>, mask: u64, decoder: &mut Decoder<'_>, out: &mut Output, budget: &mut ReadBudget,
    ) -> Result<bool> {
        let reading = steps.reading();
        let fronts = self.source.fronts(&self.planned.section_key, &steps.ranges(), reading, budget).await?;
        let answered = steps.answered(&fronts.iter().map(|front| front.stop.as_deref()).collect::<Vec<_>>())?;
        let temporal = ordered_slices(&self.read.defined.def)
            .then(|| (self.read.query.predicate.valid.section_window(), self.source.expiry_at.0));
        let zone_maps: Vec<Vec<rtdb_index::zone_map::SectionZoneMap>> = fronts.iter()
            .map(|front| front.held.read().sections().iter().map(|section| section.zone_map(&INDEX_ZONE_MAP_SALT)).collect())
            .collect();
        let views: Vec<_> = fronts.iter().zip(&zone_maps)
            .map(|(front, maps)| zone_pruned(front.held.read(), maps, Some(mask), temporal.map(|(w, _)| w)))
            .collect();
        let mut ordered = self.merge_front(&views, &answered, reading, temporal, &mut out.progress)?;
        let mut positions = Positions::default();
        match decoder {
            Decoder::Index { keeps_all, rows } =>
                self.index_front(&mut ordered, *keeps_all, rows, out, &mut positions, budget).await?,
            Decoder::Base(late) => self.base_front(&mut ordered, late, out, &mut positions, budget).await?,
        }
        Ok(out.progress.close_front(positions))
    }

    fn merge_front<'v>(
        &self, views: &'v [rtdb_index::section::IndexRead<'v>], answered: &[(usize, OrderedRun<'v>)],
        reading: Reading, temporal: Option<(rtdb_index::section::ValidSlice, i64)>, progress: &mut Progress,
    ) -> Result<Merge<'v>> {
        for view in views {
            let (considered, pruned) = view.zone_map_counts();
            progress.considered += considered;
            progress.pruned += pruned;
        }
        let mut runs = Vec::with_capacity(answered.len());
        for (index, bound) in answered {
            let view = views.get(*index).ok_or_else(|| broken_read("An index range has no front"))?;
            runs.push((bound, covering_entries(view, &bound.range, reading.direction, temporal, reading.sliced)));
        }
        OrderedMerge::new(self.plan.reverse, runs)
    }

    fn decode_hit(&self, entry: &SignedEntry) -> Option<(VersionId, Row)> {
        let descriptor = &self.planned.descriptor;
        let decoded = decode_ordered_entry(
            entry, descriptor.partitions.len(), descriptor.key_columns.len(), descriptor.key_form,
            descriptor.filter_columns.len(), descriptor.carries_valid_slices,
        )?;
        Some(decoded_entry_into_row(self.read.defined, self.planned, decoded))
    }

    #[allow(clippy::too_many_arguments)]
    async fn index_front<'v>(
        &self, ordered: &mut Merge<'v>, keeps_all: bool, decoded_rows: &mut Vec<(VersionId, Row)>,
        out: &mut Output, positions: &mut Positions<'v>, budget: &mut ReadBudget,
    ) -> Result<()> {
        while !ordered.stops_short(out.progress.candidates, SECTION_PAGE_WORK) {
            let Some(candidate) = ordered.next_candidate()? else { return Ok(()); };
            out.progress.observed_hit(&candidate, positions);
            self.decode_index_slices(&candidate, decoded_rows)?;
            if self.index_slices(decoded_rows, keeps_all, out, budget).await? {
                positions.lookahead = positions.last;
                return Ok(());
            }
        }
        out.progress.capped = true;
        Ok(())
    }

    fn decode_index_slices(&self, candidate: &Hit<'_>, decoded_rows: &mut Vec<(VersionId, Row)>) -> Result<()> {
        for entry in candidate.entries() {
            decoded_rows.push(self.decode_hit(entry).ok_or_else(|| Anomaly::from_code(
                rtdb_index::errors::CORRUPT_SECTION, "Ordered index entry could not be decoded for index-only projection",
            ))?);
        }
        if self.read.defined.def.valid_time() { order_slices(decoded_rows, |(_, row)| row.valid.from); }
        Ok(())
    }

    async fn index_slices(
        &self, rows: &mut Vec<(VersionId, Row)>, keeps_all: bool, out: &mut Output, budget: &mut ReadBudget,
    ) -> Result<bool> {
        for (version, row) in rows.drain(..) {
            match self.index_slice_action(out, version, &row, budget)? {
                SliceAction::Skip => continue,
                SliceAction::Lookahead => return Ok(true),
                SliceAction::Return => self.push_index_row(out, version, row, keeps_all, budget).await?,
            }
        }
        Ok(false)
    }

    fn index_slice_action(&self, out: &mut Output, version: VersionId, row: &Row, budget: &mut ReadBudget) -> Result<SliceAction> {
        if !read_policy::index_admitted(self.access.is_allowed(), self.read.query.predicate.valid.admits(&row.valid)) {
            return Ok(SliceAction::Skip);
        }
        self.examine(out, version, None, budget)?;
        Ok(self.slice_action(row, out))
    }

    async fn push_index_row(
        &self, out: &mut Output, version: VersionId, row: Row, keeps_all: bool, budget: &mut ReadBudget,
    ) -> Result<()> {
        let position = match adapter_read_w29_step::named_position(version.version) {
            Some(position) => position,
            None => self.source.range.written_at(Timestamp(version.system_from)).await?,
        };
        self.push_row(out, (row, AdapterOrigin::Committed { database: None, position }), keeps_all);
        if let Some((row, _)) = out.page.rows().last() { budget.charge(row.held_bytes() as u64)?; }
        Ok(())
    }

    fn examine(
        &self, out: &mut Output, version: VersionId, base: Option<&Row>, budget: &mut ReadBudget,
    ) -> Result<()> {
        out.progress.examined += 1;
        if self.read.records() {
            let units: Vec<Vec<u8>> = base.into_iter().flat_map(|row| row.units.iter().cloned()).collect();
            PrimaryColumnarPlan::record_erasure(&mut out.erasure, self.table, version, &units, budget)?;
        }
        Ok(())
    }

    fn slice_action(&self, row: &Row, out: &Output) -> SliceAction {
        let matches = self.plan.matches_candidate(&self.read.query.predicate, self.order, self.after, row);
        read_policy::slice_action(matches, out.page.is_full())
    }

    fn push_row(&self, out: &mut Output, (row, origin): AdapterRow, keeps_all: bool) {
        let position = |row: &Row| if self.planned.use_primary_resume {
            primary_keyset(row, self.read.defined.def.valid_time())
        } else {
            Keyset::of_page(self.order, row, self.read.query.predicate.spans_places(), self.read.defined.def.valid_time())
        };
        out.page.push(row, position, |row| (if keeps_all { row } else { self.project.apply(row) }, origin));
    }

    fn late_columns(&self, residual: &BTreeSet<String>, output: &BTreeSet<String>) -> Late<'a> {
        let DirectRead { defined, query, .. } = self.read;
        let mut filter_cols = BTreeSet::new();
        if let Some(filter) = query.predicate.row_filter() {
            rtdb_read::filter::collect_filter_fields(filter, &mut filter_cols);
        }
        let needed: Vec<bool> = defined.def.columns.iter().map(|col| {
            adapter_read_w30_step::needs_column(
                self.project.keeps(&col.name), output.contains(&col.name), residual.contains(&col.name),
                filter_cols.contains(&col.name), self.planned.index_columns.contains(&col.name),
            )
        }).collect();
        let keeps_all = defined.def.columns.iter().zip(&needed)
            .all(|(col, needed)| adapter_read_w30_step::leaves_column(*needed, self.project.keeps(&col.name)));
        let zones = build_zone_map_query(
            self.source.head, self.table, defined, &query.predicate, self.visibility, self.access, self.source.cut,
        );
        Late {
            put_columns: late_materialize_put_columns(defined, self.visibility, &needed),
            needed, keeps_all, zones, terms: self.index_terms(), min_batch: 1,
        }
    }

    fn index_terms(&self) -> Vec<&'a Filter> {
        let predicate = &self.read.query.predicate;
        let every_time = matches!(predicate.valid, rtdb_read::filter::ValidSelect::All);
        let decided = adapter_read_w30_step::ranges_decide(
            self.plan.predicate_in_ranges(), self.read.defined.def.valid_time(), every_time,
        );
        // Recorded reads owe dependencies even for a rejected candidate.
        if !read_policy::probe_terms(decided, self.read.records()) { return Vec::new(); }
        let covered = self.planned.descriptor.lossless_column_names();
        predicate.row_filter().into_iter().flat_map(rtdb_read::filter::needs::conjuncts)
            .filter(|term| {
                let mut refs = BTreeSet::new();
                filter_all_referenced_columns(term, &mut refs);
                refs.is_subset(&covered)
            }).collect()
    }

    async fn base_front<'v>(
        &self, ordered: &mut Merge<'v>, late: &mut Late<'_>, out: &mut Output,
        positions: &mut Positions<'v>, budget: &mut ReadBudget,
    ) -> Result<()> {
        while !ordered.stops_short(out.progress.candidates, SECTION_PAGE_WORK) {
            let batch = self.next_batch(ordered, late, out, positions)?;
            if !self.consume_batch(ordered, batch, late, out, positions, budget).await? { return Ok(()); }
        }
        out.progress.capped = true;
        Ok(())
    }

    async fn consume_batch<'v>(
        &self, ordered: &mut Merge<'v>, batch: Vec<(Hit<'v>, Iid)>, late: &mut Late<'_>, out: &mut Output,
        positions: &mut Positions<'v>, budget: &mut ReadBudget,
    ) -> Result<bool> {
        if batch.is_empty() { return Ok(ordered.has_more()); }
        let mut fetched = self.fetch_batch(&batch, late, budget).await?;
        positions.lookahead = self.answer_batch(batch, &mut fetched, late.keeps_all, out, budget)?;
        let rows = fetched.rows.len() as u64;
        self.source.record_base_table_access(fetched.pages, rows, rows > 0);
        Ok(advance_batch(late, positions.lookahead.is_some(), out.page.is_full()))
    }

    fn next_batch<'v>(
        &self, ordered: &mut Merge<'v>, late: &Late<'_>, out: &mut Output, positions: &mut Positions<'v>,
    ) -> Result<Vec<(Hit<'v>, Iid)>> {
        let wanted = plan_page_step::batch_size(
            self.limit, out.page.rows().len(), late.min_batch, MAX_LATE_MATERIALIZE_BATCH, out.progress.candidates, SECTION_PAGE_WORK,
        );
        let mut batch = Vec::with_capacity(read_policy::initial_capacity(wanted));
        while batch.len() < wanted {
            let Some(candidate) = ordered.next_candidate()? else { break; };
            out.progress.observed_hit(&candidate, positions);
            self.retain_candidate(candidate, &late.terms, &mut batch)?;
            if plan_page_step::is_spent(out.progress.candidates, SECTION_PAGE_WORK) { break; }
        }
        Ok(batch)
    }

    fn retain_candidate<'v>(
        &self, candidate: Hit<'v>, terms: &[&Filter], batch: &mut Vec<(Hit<'v>, Iid)>,
    ) -> Result<()> {
        if self.passes_terms(&candidate, terms) {
            let iid = self.candidate_iid(&candidate)?;
            batch.push((candidate, iid));
        }
        Ok(())
    }

    fn passes_terms(&self, candidate: &Hit<'_>, terms: &[&Filter]) -> bool {
        terms.is_empty() || candidate.entries().any(|entry| {
            let Some((_, row)) = self.decode_hit(entry) else { return true; };
            let valid = self.read.query.predicate.valid.admits(&row.valid);
            index_row_matches(valid, terms, &row)
        })
    }

    fn candidate_iid(&self, candidate: &Hit<'_>) -> Result<Iid> {
        rtdb_index::derive::entry_row(candidate.key(), self.plan.arity()).ok_or_else(|| {
            Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "An ordered entry names no row")
        })?;
        let iid = Iid(candidate.first_entry().version.iid);
        if candidate.entries().any(|entry| Iid(entry.version.iid) != iid) {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "One ordered row names two instances"));
        }
        Ok(iid)
    }

    async fn fetch_batch(&self, batch: &[(Hit<'_>, Iid)], late: &Late<'_>, budget: &mut ReadBudget) -> Result<Fetched> {
        let DirectRead { defined, query, .. } = self.read;
        // Only fetch order changes. The batch retains the original candidate order.
        let mut iids: Vec<Iid> = batch.iter().map(|(_, iid)| *iid).collect();
        iids.sort_unstable();
        iids.dedup();
        let mut stats = rtdb_fold_persisted::persisted::ZoneMapPruningStats::default();
        let histories = self.source.range.seek_iids(
            self.table, query.predicate.valid, shown_from(defined, query.predicate.valid, self.source.cut),
            &iids, &late.put_columns, (!late.zones.is_unrestricted()).then_some(&late.zones), Some(&mut stats), budget,
            projected_typed_put(defined, self.visibility, self.access, &late.needed), put_bytes,
        ).await?;
        self.source.record_zone_map_stats(stats);
        self.plan.require_histories(iids.len(), histories.len())?;
        let mut fetched = self.resolve_histories(iids, histories, stats.pages_decoded, budget).await?;
        for (_, iid) in batch {
            let (uses, _) = fetched.history(iid)?;
            *uses = adapter_read_w30_step::one_more_use(*uses);
        }
        Ok(fetched)
    }

    async fn resolve_histories(
        &self, iids: Vec<Iid>, histories: Vec<Vec<ProjectedEvent<TypedPut>>>, pages: u64, budget: &mut ReadBudget,
    ) -> Result<Fetched> {
        let defined = self.read.defined;
        let mut rows = Vec::with_capacity(iids.len());
        let mut resolved = Vec::new();
        let mut ranges = Vec::with_capacity(iids.len());
        for (iid, events) in iids.iter().zip(histories) {
            let start = rows.len();
            visit_row_versions(
                &self.source.range, self.source.cut, Some(self.source.expiry_at), defined.def.valid_time(),
                events, budget, |version, row| collect_resolved(*iid, version, row, &mut resolved),
            ).await?;
            if defined.def.valid_time() {
                order_slices(&mut resolved, |(_, (row, _))| row.valid.from);
            }
            rows.extend(resolved.drain(..).map(|(version, row)| (version, Some(row))));
            ranges.push((0, start..rows.len()));
        }
        Ok(Fetched { iids, ranges, rows, pages })
    }

    fn answer_batch<'v>(
        &self, batch: Vec<(Hit<'v>, Iid)>, fetched: &mut Fetched, keeps_all: bool, out: &mut Output, budget: &mut ReadBudget,
    ) -> Result<Option<(&'v [u8], &'v [u8])>> {
        for (candidate, iid) in batch {
            let (uses, range) = fetched.history(&iid)?;
            *uses = adapter_read_w30_step::one_less_use(*uses);
            let can_move = adapter_read_w30_step::may_move(*uses);
            let range = range.clone();
            let history = fetched.rows.get_mut(range).ok_or_else(unfetched)?;
            if self.answer_history(&candidate, history, can_move, keeps_all, out, budget)? {
                return Ok(Some((candidate.suffix, candidate.place)));
            }
        }
        Ok(None)
    }

    fn answer_history(
        &self, candidate: &Hit<'_>, history: &mut [(VersionId, Option<AdapterRow>)], can_move: bool, keeps_all: bool,
        out: &mut Output, budget: &mut ReadBudget,
    ) -> Result<bool> {
        for (version, held) in history {
            let row = &held.as_ref().ok_or_else(unfetched)?.0;
            match self.base_slice(candidate, *version, row, out, budget)? {
                SliceAction::Skip => continue,
                SliceAction::Lookahead => return Ok(true),
                SliceAction::Return => self.push_row(out, take_answer(held, can_move, budget)?, keeps_all),
            }
        }
        Ok(false)
    }

    fn base_slice(
        &self, candidate: &Hit<'_>, version: VersionId, row: &Row, out: &mut Output, budget: &mut ReadBudget,
    ) -> Result<SliceAction> {
        if !candidate.keys().any(|key| self.plan.matches_entry(key, row)) { return Ok(SliceAction::Skip); }
        if self.read.query.predicate.valid.admits(&row.valid) { self.examine(out, version, Some(row), budget)?; }
        Ok(self.slice_action(row, out))
    }

    fn empty_page(&self, bounds: &[OrderedRun<'_>]) -> Result<PageAnswer> {
        let columnar = self.read.batch.columns.then(|| read::ColumnarRows {
            batch: empty_columnar_batch(&self.read.defined.def), resume: None,
        });
        let answer = Answer::Rows { rows: Vec::new(), resume: None };
        let typed = self.typed_page(answer, bounds, None, RowEvidence::default())?;
        Ok((typed, columnar, self.work(SelectionBasis::CompleteZero, 0, 0)))
    }

    fn finish_page(&self, bounds: &[OrderedRun<'_>], out: Output) -> Result<PageAnswer> {
        let Output { page, erasure, progress } = out;
        self.source.record_index_scan(progress.considered, progress.pruned, progress.entries);
        let (rows, key) = page.into_parts();
        let returned = rows.len() as u64;
        let inside = plan_page_step::resumes_inside(progress.lookahead.is_some(), progress.capped, progress.last.is_some());
        let columnar = self.columnar_page(&rows, key.as_ref(), inside, progress.lookahead.is_some())?;
        let end = progress.lookahead.as_ref().map(|(suffix, place)| (suffix.as_slice(), place.as_slice()));
        let answer = if end.is_some() {
            Answer::Rows { rows, resume: key }
        } else if let Some((suffix, place)) = read_policy::work_boundary(progress.capped, progress.last) {
            Answer::SectionRows { rows, resume: self.cursor(suffix, place) }
        } else {
            Answer::Rows { rows, resume: None }
        };
        let typed = self.typed_page(answer, bounds, end, erasure.into())?;
        Ok((typed, columnar, self.work(SelectionBasis::DeclarativePreference, progress.examined, returned)))
    }

    fn columnar_page(
        &self, rows: &[AdapterRow], key: Option<&Keyset>, inside: bool, lookahead: bool,
    ) -> Result<Option<read::ColumnarRows>> {
        let columnar = if adapter_read_w29_step::answers_columns(self.read.batch.columns, inside) {
            let batch = build_wire_batch_from_rows(&self.read.defined.def, rows, Some(self.project))?;
            let resume = read_policy::resume_key(lookahead, key).cloned();
            Some(read::ColumnarRows { batch, resume })
        } else {
            None
        };
        Ok(columnar)
    }

    fn cursor(&self, suffix: Vec<u8>, place: Vec<u8>) -> SectionCursor {
        let batch = self.read.batch;
        let context = SectionCursor::context(
            self.read.query, &self.planned.section_key, batch.scope.read_fingerprint(), batch.erasures, batch.incarnation,
        );
        SectionCursor { cut: self.source.cut.basis, context, position: SectionPosition::Rows { suffix, place } }
    }

    fn typed_page(
        &self, answer: Answer<AdapterRow>, bounds: &[OrderedRun<'_>], end: Option<(&[u8], &[u8])>, erasure: RowEvidence,
    ) -> Result<TypedAnswer> {
        let footprint = ReadFootprint {
            derived: Some(ordered_footprint(self.plan, self.planned.section_key.clone(), bounds, end)),
            ..(&self.read.query.predicate).into()
        };
        Ok(TypedAnswer {
            def: self.source.registry.answer_schema(&self.read.defined.def.table)?,
            visibility_column: self.visibility.map(|v| v.column.clone()),
            uncovered_fields: self.read.defined.uncovered_fields.clone(),
            answer, section_footprint: Some(footprint), series_digest: None, row_erasure: Some(erasure),
            count_contributors: None, row_system_from: None,
        })
    }

    fn work(&self, basis: SelectionBasis, examined: u64, returned: u64) -> Option<QueryWork> {
        self.started.map(|started| QueryWork {
            choice: None,
            plan: Some(fast_path_plan_receipt(
                &self.read.defined.def, self.access, self.read.batch.scope == &ScopeFilter::Database,
                rtdb_typed_plan::planning::PlanDomain::Scan, rtdb_typed_plan::planning::PhysicalStrategy::OrderedIndexSeek, basis,
            )),
            join: None, executor: self.executor, access: read::AccessPath::OrderedIndexSeek,
            index: Some(self.planned.index_name.clone()), secondary_index: None,
            // Physical probes can include hidden entries. Report only admitted slices.
            index_entries: examined, rows_examined: examined, rows_returned: returned, ranked_candidates: 0,
            sections_read: adapter_read_w30_step::told_sections(examined),
            serve_ns: plan_page_step::told_nanos((self.now)().saturating_duration_since(started).as_nanos()),
            exact: true, exact_fallback: None, member_roots: 0,
        })
    }
}

struct Late<'a> {
    put_columns: Vec<String>,
    needed: Vec<bool>,
    keeps_all: bool,
    zones: rtdb_format::zone_map::ZoneMapQuery,
    terms: Vec<&'a Filter>,
    min_batch: usize,
}

struct Fetched {
    iids: Vec<Iid>,
    ranges: Vec<(u32, std::ops::Range<usize>)>,
    rows: Vec<(VersionId, Option<AdapterRow>)>,
    pages: u64,
}

fn index_row_matches(valid: bool, terms: &[&Filter], row: &Row) -> bool {
    let rejected = valid && terms.iter().any(|term| !term.matches(row));
    adapter_read_step::index_terms_match(valid, !rejected)
}

fn collect_resolved(
    iid: Iid, version: VersionId, row: AdapterRow, resolved: &mut Vec<(VersionId, AdapterRow)>,
) -> Result<()> {
    if Iid(version.iid) != iid {
        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "An ordered history resolved to another IID"));
    }
    resolved.push((version, row));
    Ok(())
}

fn advance_batch(late: &mut Late<'_>, lookahead: bool, full: bool) -> bool {
    if adapter_read_step::grow_batch(lookahead, full) {
        late.min_batch = plan_page_step::next_least(late.min_batch, MAX_LATE_MATERIALIZE_BATCH);
    }
    !lookahead
}

fn unfetched() -> Anomaly { broken_read("A candidate's row was not fetched") }

impl Fetched {
    fn history(&mut self, iid: &Iid) -> Result<&mut (u32, std::ops::Range<usize>)> {
        let index = self.iids.binary_search(iid).map_err(|_| unfetched())?;
        self.ranges.get_mut(index).ok_or_else(unfetched)
    }
}

fn take_answer(held: &mut Option<AdapterRow>, can_move: bool, budget: &mut ReadBudget) -> Result<AdapterRow> {
    if can_move { return held.take().ok_or_else(unfetched); }
    let row = held.as_ref().ok_or_else(unfetched)?;
    budget.charge(row.0.held_bytes() as u64)?;
    Ok(row.clone())
}
