//! Borrowed row requests share one read owner, admission, registry and witness capture.

use super::*;
use rtdb_read::{query::{Answer, Shape}, query_witness::AnswerErasure};

impl AdapterRows {
    /// Read queries interleaved with client-side metadata. Only the operators that require
    /// joint planning need a contiguous query array. The row operators take individual borrows.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_prefetch_at<'q>(
        head: &CapturedHead, storage: &DatabaseFiles,
        queries: impl ExactSizeIterator<Item = &'q Query> + Clone + Send + Sync,
        cut: Cut, scope: &ScopeFilter, options: TypedReadOptions,
        tokens: Option<&crate::read_tokens::ReadTokens>, work: &engine_read::ReadReport,
    ) -> Result<Self> {
        if read_policy::borrow_single(queries.len()) {
            let slice = queries.clone().next().map_or(&[][..], std::slice::from_ref);
            return read_typed_at(head, storage, slice, cut, scope, options, tokens, work).await;
        }
        if !read_policy::can_split_batch(work.enabled(), options.prefer_columnar) || !queries.clone().all(independent) {
            let batch: Vec<_> = queries.cloned().collect();
            return read_typed_at(head, storage, &batch, cut, scope, options, tokens, work).await;
        }
        prefetch_rows(head, storage, queries, cut, scope, options, work).await
            .map_err(|error| rtdb_budget::memory::end_of_read(error, matches!(scope, ScopeFilter::Database)))
    }
}

/// Scalar reads can share one scan, and families and memberships can share their discovery.
/// A primary row window depends only on its own query and the admitted snapshot.
fn independent(query: &Query) -> bool {
    if !read_policy::independent_predicate(
        query.section_after.is_some(), !query.predicate.partition_prefixes.is_empty(), query.predicate.has_membership(),
    ) {
        return false;
    }
    match &query.shape {
        Shape::PrimaryRows { .. } => true,
        Shape::Rows { order, .. } => read_policy::independent_rows(
            read::primary_order(&query.predicate, order),
            query.predicate.row_filter().is_some_and(rtdb_read::filter::Filter::has_spatial),
        ),
        Shape::InstantSeries { .. } | Shape::Count | Shape::Aggregate { .. } | Shape::Text { .. }
        | Shape::Vector { .. } | Shape::Spatial { .. } | Shape::Total { .. } | Shape::Fuse { .. }
        | Shape::Describe | Shape::UnitRows { .. } | Shape::CompleteCount | Shape::CountContributors(_)
        | Shape::CompleteGroups { .. } | Shape::StrictScan { .. } | Shape::SpatialJoin { .. }
        | Shape::NearestJoin { .. } | Shape::CorrelatedSpatialJoin { .. } => false,
    }
}

async fn prefetch_rows<'q>(
    head: &CapturedHead, storage: &DatabaseFiles,
    queries: impl ExactSizeIterator<Item = &'q Query> + Clone + Send + Sync,
    cut: Cut, scope: &ScopeFilter, options: TypedReadOptions, work: &engine_read::ReadReport,
) -> Result<AdapterRows> {
    require_read_owner(head.fold(), cut.basis)?;
    let head = &head.read_at(cut);
    let mut names = BTreeSet::new();
    for query in queries.clone() {
        engine_read::TypedPages::plan(std::slice::from_ref(query)).with_max_page_bytes(options.max_page_bytes).check()?;
        names.insert(&query.predicate.table);
    }
    let mut admission = storage.read_budget()?;
    let (mut source, definitions) = open_typed_sections(head, storage, scope, &names, head.expiry_at(cut), &mut admission).await?;
    configure_read(&mut source, false, false, false, queries.len(), false, options.request_query_witnesses);
    let incarnation = head.incarnation_at(cut.basis.position());
    let current = head_incarnation(head);
    for query in queries.clone() {
        let name = &query.predicate.table;
        if !definitions.contains_key(name) { return Err(unknown_table(name)); }
    }
    for query in queries.clone() {
        let name = &query.predicate.table;
        let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        query.check(&defined.def).map_err(read::invalid_predicate)?;
    }
    // Schema defaults are charged once per distinct table by the joint planner.
    let shared_defaults = read_policy::may_share_defaults(names.len(), queries.len()) && names.iter().copied().any(|name| {
        definitions.get(name).is_some_and(|defined| defined.def.columns.iter().any(|column| column.backfill.is_some()))
    });
    let mut pruning = PointPruning { head, last: None };
    let answers = if shared_defaults {
        // Decide before reading any rows. If a window needs the joint planner it must own
        // the whole schema charge, including any points that precede that window.
        let mut points = Vec::new();
        if options.max_page_bytes.is_none() {
            for query in queries.clone() {
                let name = &query.predicate.table;
                let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
                let Some(plan) = source.point_plan(query, defined)? else { break; };
                if points.is_empty() { points.reserve_exact(queries.len()); }
                points.push(plan);
            }
        }
        if points.len() == queries.len() {
            let mut answers = Vec::with_capacity(points.len());
            for plan in points {
                answers.push(source.prefetch_point(&plan, &mut pruning, &mut admission).await?);
            }
            for answer in &answers {
                if names.remove(&answer.def.table) { charge_schema_defaults(answer, &mut admission)?; }
            }
            answers
        } else {
            drop(points);
            let batch: Vec<_> = queries.clone().cloned().collect();
            evaluate_batch(&mut source, &mut admission, &definitions, current, work, options, &batch, None).await?.result.answers
        }
    } else {
        let mut answers = Vec::with_capacity(queries.len());
        for query in queries.clone() {
            let name = &query.predicate.table;
            let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
            if options.max_page_bytes.is_none()
                && let Some(plan) = source.point_plan(query, defined)?
            {
                let answer = source.prefetch_point(&plan, &mut pruning, &mut admission).await?;
                charge_schema_defaults(&answer, &mut admission)?;
                answers.push(answer);
                continue;
            }
            source.table_zone_maps.clear();
            let result = evaluate_batch(
                &mut source, &mut admission, &definitions, current, work, options, std::slice::from_ref(query), None,
            ).await?.result;
            let [answer]: [TypedAnswer; 1] = result.answers.try_into()
                .map_err(|_| broken_read("A row window must supply one answer"))?;
            answers.push(answer);
        }
        answers
    };
    let mut query_dependencies = Vec::new();
    if options.request_query_witnesses {
        // Independent row answers carry their own erasure evidence and have no registry memberships.
        source.table_zone_maps.clear();
        query_dependencies.reserve_exact(answers.len());
        for (query, answer) in queries.zip(&answers) {
            query_dependencies.push(QueryReplay::record(
                &source, &mut admission, &definitions, cut, incarnation, scope, query, answer,
            ).await?);
        }
    }
    Ok(AdapterRows {
        custody: None, witnessed_lo: head.witnessed_lo(), cut, incarnation, local_sections: true,
        answers, columnar_answers: BTreeMap::new(), query_dependencies, fuse_records: BTreeMap::new(),
        commit: None, work: Vec::new(), read_bindings: Vec::new(), scan: None, memory: Arc::new(admission),
    })
}

fn charge_schema_defaults(answer: &TypedAnswer, budget: &mut ReadBudget) -> Result<()> {
    let defaults = answer.def.columns.iter().filter_map(|column| column.backfill.as_ref());
    budget.charge(rtdb_budget::workspace::checked_sum_bytes(defaults.map(|value| value.held_bytes() as u64))?)
}

/// A point batch often asks for several rows in the same place.
/// The question belongs to this head alone and never holds a table or a reader's predicate.
struct PointPruning<'a> {
    head: &'a CapturedHead,
    last: Option<rtdb_format::zone_map::ZoneMapQuery>,
}

impl PointPruning<'_> {
    fn at(&mut self, def: &Defined, predicate: &Predicate) -> &rtdb_format::zone_map::ZoneMapQuery {
        if self.last.as_ref().is_some_and(|zone| !matches_pruning(zone, def, predicate)) { self.last = None; }
        self.last.get_or_insert_with(|| build_zone_map_query(self.head, def, predicate))
    }
}

#[cfg(test)]
#[test]
fn repeated_points_reuse_only_the_same_place_and_valid_time_restrictions() {
    use rtdb_format::zone_map::ZoneMapQuery;
    use rtdb_read::filter::{Column, Compare, Filter, ValidSelect};
    use rtdb_schema::model::{TableDef, Value as Cell};

    let head = CapturedHead::empty_in_memory([4; 16]);
    let table = TableName::new("app", "records").unwrap();
    let defined = Defined::fresh(TableDef {
        table: table.clone(), columns: vec![], indexes: vec![], valid_mode: true.into(),
        expires: false, primary_key: vec![ID.into()], partition_by: None,
    });
    let query = |place: &[u8], id: u8, valid| Predicate {
        table: table.clone(), partition_in: [place.to_vec()].into(), partition_prefixes: BTreeSet::new(), valid,
        filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Cell::Id(vec![id]) }),
    };
    let mut pruning = PointPruning { head: &head, last: None };
    let a = query(b"a\0", 1, ValidSelect::All);
    let first = pruning.at(&defined, &a);
    assert_eq!(first, &ZoneMapQuery::unrestricted().with_places(a.partition_in.iter().cloned()));
    let labels = first.labels.as_ref().unwrap().1.as_ptr();
    let again = pruning.at(&defined, &query(b"a\0", 2, ValidSelect::All));
    assert_eq!(again.labels.as_ref().unwrap().1.as_ptr(), labels);

    let b = query(b"b", 1, ValidSelect::All);
    assert!(!matches_pruning(again, &defined, &b));
    assert_eq!(pruning.at(&defined, &b), &ZoneMapQuery::unrestricted().with_places([b"b".to_vec()]));
    let at = query(b"b", 1, ValidSelect::At(42));
    let timed = pruning.at(&defined, &at);
    assert!(timed.valid_range.is_some());
    assert!(!matches_pruning(timed, &defined, &b));
    let mut multiple = a;
    multiple.partition_in.extend([b"b".to_vec(), b"x".to_vec()]);
    assert_eq!(pruning.at(&defined, &multiple), &ZoneMapQuery::unrestricted().with_places(multiple.partition_in.iter().cloned()));
    multiple.partition_in.clear();
    assert!(pruning.at(&defined, &multiple).is_unrestricted());
}

/// One storage key in a table without valid time can contribute at most one slice.
#[derive(Default)]
struct Point(Option<(VersionId, AdapterRow)>);

impl PrimaryOutput for Point {
    fn len(&self) -> usize { read_policy::point_len(&self.0) }

    fn push(&mut self, version: VersionId, row: AdapterRow) -> Result<()> {
        if !read_policy::push_point(&mut self.0, (version, row)) {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A window of rows is not in the order of its page"));
        }
        Ok(())
    }

    fn truncate(&mut self, held: usize) {
        read_policy::truncate_point(&mut self.0, held);
    }
}

/// The filter is exactly ID equality, written directly or as the equivalent pair of bounds.
struct PointPlan<'q> {
    primary: engine_read::PrimaryColumnarPlan<'q>,
    id: &'q [u8],
}

impl DurableSections<'_> {
    fn point_plan<'q>(&self, query: &'q Query, def: &'q Defined) -> Result<Option<PointPlan<'q>>> {
        let predicate = &query.predicate;
        let access = self.scope.access();
        let id = predicate.point_id();
        if !read_policy::point_candidate(
            access == RowAccess::All, def.def.valid_time(), def.def.instant_series(),
            predicate.closed_partitions().map(BTreeSet::len), id.is_some(),
        ) {
            return Ok(None);
        }
        let table = self.registry.storage_table(&def.def.table)?;
        let placed = self.reads_point_cells(table);
        let Some(plan) = engine_read::PrimaryColumnarPlan::try_new(query, def, placed, None, access) else { return Ok(None); };
        let Some((range, _)) = plan.walk()?.current() else { return Ok(None); };
        if !rtdb_format::key_bound::is_point(&range.keys.0, &range.keys.1) { return Ok(None); }
        Ok(id.map(|id| PointPlan { primary: plan, id }))
    }

    /// Once the primary planner has proved this is a single physical key, the row can move straight
    /// to its answer. The normal history walk still checks the key, mask, expiry and committed origin.
    async fn prefetch_point(
        &self, point_plan: &PointPlan<'_>, pruning: &mut PointPruning<'_>, budget: &mut ReadBudget,
    ) -> Result<TypedAnswer> {
        let plan = &point_plan.primary;
        let def = plan.defined();
        let predicate = plan.predicate();
        let access = self.scope.access();
        let table = self.registry.storage_table(&def.def.table)?;
        let mut walk = plan.walk()?;
        let (range, remaining) = walk.current().ok_or_else(|| broken_read("A point plan must name a key"))?;

        rtdb_effects::consume_budget().await;
        let visibility = scope_column_at_cut(self.head, table, self.cut.basis);
        let zone = pruning.at(def, predicate);
        let valid = predicate.valid;
        let live_at = Some(self.expiry_at.max(self.cut.system_time));
        let counts = |events: &[ProjectedEvent<TypedPut>]| primary_counts(events, live_at);
        let keys = byte_range(&range.keys)?;
        let seek = OrderedSeek { range: &keys, reverse: range.reverse, wanted: Some(remaining.get()) };
        let mut allowance = RowWindowAllowance::new(walk.limit());
        let found = self.range.seek_projected(
            table, &[seek], valid, shown_from(def, valid, self.cut), &counts, Some(&mut allowance),
            pruning_restriction(zone), None, budget, typed_put(def, visibility, access), put_bytes,
        ).await?;
        let entries = single_primary_range(found.entries)?;
        let settled = read_policy::point_settled(found.exhausted, entries.len());
        let mut point = Point::default();
        let consumed = self.append_primary_range(def, &mut walk, live_at, budget, &mut point, entries).await?;
        let drained = advance_primary(&mut walk, range, consumed, settled)?;
        if !read_policy::point_complete(drained, walk.current().is_some()) {
            return Err(broken_read("A point seek did not settle its one key"));
        }

        let mut erasure = AnswerErasure::default();
        let mut row_system_from = plan.include_system_from().then(Vec::new);
        let mut rows = Vec::new();
        if let Some((version, (row, origin))) = point.0
            && plan.admits_slice(&range.keys.0, &row.key.prefix, &row.valid)
        {
            erasure.add_version(table, version, &row.units, budget)?;
            if row.key.suffix.as_slice() == point_plan.id {
                if let Some(times) = &mut row_system_from { times.push(Some(version.system_from)); }
                rows = vec![(plan.project().apply(row), origin)];
            }
        }
        Ok(TypedAnswer {
            def: self.registry.answer_schema(&def.def.table)?,
            visibility_column: visibility.map(|v| v.column.clone()),
            uncovered_fields: def.uncovered_fields.clone(),
            answer: Answer::Rows { rows, resume: None },
            section_footprint: None, series_digest: None, row_erasure: Some(erasure.into()),
            count_contributors: None, row_system_from,
        })
    }
}
