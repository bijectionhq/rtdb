//! A typed batch at one captured cut, from validation to answers in request order.

use super::*;

type Membership = (BTreeSet<Vec<u8>>, Vec<MembershipRange>);
type Operator<'a> = PageOperator<'a, OrderedQuery<'a>>;

fn read_tables<'q>(queries: &'q [Query], scope: &ScopeFilter) -> Result<Vec<&'q TableName>> {
    if !read_step::admits_describe_scope(queries.iter().any(Query::is_describe), scope == &ScopeFilter::Database) {
        let kind = rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied);
        return Err(Anomaly::from_code(kind.code(), "Describing a table requires unrestricted visibility"));
    }
    let mut names: Vec<_> = queries.iter().filter(|query| !query.is_describe()).map(|query| &query.predicate.table).collect();
    names.sort_unstable();
    names.dedup();
    Ok(names)
}

fn validate_pages<'q, S: SectionSource>(
    source: &S, queries: &'q [Query], definitions: &[&Defined], cut: Cut, expiry: Timestamp, scope: &ScopeFilter, tables: usize,
) -> Result<Vec<Vec<&'q Row>>> {
    let mut visibility = Vec::with_capacity(tables.max(1));
    let mut additions = Vec::with_capacity(queries.len());
    for (query, defined) in queries.iter().zip(definitions) {
        query.check(&defined.def).map_err(invalid_predicate)?;
        if let Shape::Text { after: Some(after), .. } | Shape::Fuse { after: Some(after), .. }
            | Shape::Spatial { after: Some(after), .. } | Shape::Vector { after: Some(after), .. } = &query.shape
        {
            after.check_cut(cut.basis)?;
        }
        let table = &defined.def.table;
        let column = match visibility.iter().find(|&&(seen, _)| seen == table) {
            Some(&(_, column)) => column,
            None => {
                let column = source.visibility_column(&table.table_ref());
                visibility.push((table, column));
                column
            }
        };
        additions.push(if query.staged.is_empty() { Vec::new() } else {
            admitted_staged_rows(&query.staged, expiry, scope.access(), column).collect()
        });
    }
    Ok(additions)
}

async fn resolve_memberships<S: SectionSource>(
    source: &S, budget: &mut S::Budget, queries: &[Query], definitions: &BTreeMap<TableName, Defined>,
    evaluation: Cut, scope: &ScopeFilter, work: &mut [QueryWork],
) -> Result<Vec<Option<Membership>>> {
    let mut indexed = Vec::with_capacity(queries.len());
    for (number, query) in queries.iter().enumerate() {
        let selection = if query.predicate.has_membership() {
            let (members, dependencies) = resolve_key_in(source, definitions, &query.predicate, evaluation, scope, budget, None).await?;
            if let Some(report) = work.get_mut(number) && scope.access() != RowAccess::Hidden {
                report.member_roots = members.len() as u64;
            }
            Some((members, dependencies))
        } else {
            None
        };
        indexed.push(selection);
    }
    Ok(indexed)
}

fn lower_pages<'a>(
    queries: &[Query], definitions: &[&'a Defined], units: &'a BTreeMap<usize, Posting>, access: RowAccess,
) -> Result<Vec<Operator<'a>>> {
    let operators = queries.iter().zip(definitions).enumerate().map(|(number, (query, &defined))| {
        let unit = units.get(&number);
        let shape = matches!(query.shape, Shape::Rows { .. } | Shape::Count | Shape::Aggregate { .. });
        let spatial = read_w43_step::may_filter_spatial(shape, query.reads_expiry())
            && query.predicate.row_filter().is_some_and(Filter::has_spatial);
        PageOperator::lower(query, unit, spatial, || OrderedQuery::plan(query, &defined.def, access, unit))
    }).collect::<Result<Vec<_>>>()?;
    for (query, operator) in queries.iter().zip(&operators) {
        operator.check_order(query)?;
    }
    Ok(operators)
}

#[derive(Clone, Copy)]
enum Scan {
    Primary(AccessPath),
    Units,
    OrderedRows,
    OrderedAggregate,
    Scalar { every: bool, has_seek: bool },
}

fn scan_plan(def: &TableDef, query: &Query, scope: &ScopeFilter, scan: Scan) -> PlanReceipt {
    let access = scope.access();
    let properties = table_scan_properties(def, access, false);
    let mut inputs = ScanPlanInputs {
        properties: &properties,
        allow_cost_alternatives: table_allow_cost_alternatives(def, access) && scope == &ScopeFilter::Database,
        staged: !query.staged.is_empty(),
        reads_expiry: query.reads_expiry(),
        has_unit_filter: false,
        is_rows_shape: false,
        is_aggregate_shape: false,
        has_ordered_rows_plan: false,
        has_ordered_aggregate_plan: false,
        has_primary_columnar_plan: false,
        has_secondary_ordered_seek: false,
        every_place: query.predicate.every_place(),
        empty_places: false,
    };
    bind_scan(&mut inputs, query, scan);
    plan_scan(inputs).receipt
}

fn bind_scan(inputs: &mut ScanPlanInputs<'_>, query: &Query, scan: Scan) {
    match scan {
        Scan::Primary(path) => {
            inputs.is_rows_shape = true;
            inputs.has_primary_columnar_plan = path == AccessPath::PrimaryKeySeek;
            inputs.every_place = path == AccessPath::WholeTable;
            inputs.empty_places = path == AccessPath::NoAccess;
        }
        Scan::Units => inputs.has_unit_filter = true,
        Scan::OrderedRows | Scan::OrderedAggregate => {
            inputs.staged = false;
            inputs.reads_expiry = false;
            inputs.is_rows_shape = matches!(scan, Scan::OrderedRows);
            inputs.is_aggregate_shape = matches!(scan, Scan::OrderedAggregate);
            inputs.has_ordered_rows_plan = inputs.is_rows_shape;
            inputs.has_ordered_aggregate_plan = inputs.is_aggregate_shape;
        }
        Scan::Scalar { every, has_seek } => {
            inputs.is_aggregate_shape = matches!(query.shape,
                Shape::Count | Shape::CompleteCount | Shape::Aggregate { .. } | Shape::CompleteGroups { .. });
            inputs.has_secondary_ordered_seek = has_seek;
            inputs.every_place = every;
        }
    }
}

#[allow(clippy::indexing_slicing, reason = "Each number counts `queries`, and every list it indexes has an entry for each query, as `work` has under a clock; `table_vis` has one for each of `names`.")]
#[allow(clippy::too_many_arguments)]
pub(super) async fn answer_at<S: SectionSource>(
    captured: &mut S, admission: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, queries: &[Query],
    cut: Cut, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, clock: Option<WorkClock<'_>>, work: &mut [QueryWork],
    output: PageOutput, page_limit: impl Fn(usize) -> Option<u64> + Sync,
) -> Result<Vec<TypedAnswer>> {
    let expiry_at = captured.expiry_at().max(cut.system_time);
    // Keep the recorded cut for the reply and the captured expiry floor for row selection.
    let evaluation = Cut { system_time: expiry_at, ..cut };
    let names = read_tables(queries, scope)?;
    let defined_per_query = queries.iter().map(|query| {
        definitions.get(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))
    }).collect::<Result<Vec<_>>>()?;
    let units: BTreeMap<_, _> = queries.iter().enumerate()
        .filter_map(|(number, query)| query_posting(query).map(|unit| (number, unit))).collect();
    let (staged_additions, mut indexed, operators, mut seeks, entry_tables) = {
        let staged_additions = validate_pages(captured, queries, &defined_per_query, cut, expiry_at, scope, names.len())?;
        let indexed = resolve_memberships(captured, admission, queries, definitions, evaluation, scope, work).await?;
        let operators = lower_pages(queries, &defined_per_query, &units, scope.access())?;
        let visible_table = |name: &TableName| scope.access() != RowAccess::Hidden;
        let remaining = queries.iter().enumerate().filter(|(number, query)| {
            page_policy::considers_seek(
                matches!(operators[*number], PageOperator::Scalar), query.predicate.has_membership(),
                visible_table(&query.predicate.table),
            )
        });
        let seeks = ordered_seeks(captured, remaining, definitions);
        let mut entry_tables: BTreeSet<TableRef> = if units.is_empty() {
            BTreeSet::new()
        } else {
            units.keys().map(|&number| &queries[number].predicate.table)
                .filter(|name| visible_table(name)).map(|name| Index::Units.of(name)).collect()
        };
        entry_tables.extend(operators.iter().zip(queries).filter_map(|(operator, query)| {
            matches!(operator, PageOperator::Ordered(OrderedQuery::Expiries { .. }))
                .then(|| Index::Expires.of(&query.predicate.table))
        }));
        (staged_additions, indexed, operators, seeks, entry_tables)
    };
    let scope_key = scope.read_fingerprint();
    captured.prepare_units(&entry_tables).await?;
    let table_vis: Vec<Option<&str>> = names.iter().map(|name| captured.visibility_column(&name.table_ref())).collect();
    let mut rows: BTreeMap<&TableName, Vec<AdapterRow>> = BTreeMap::new();
    let mut section_answers: Vec<Option<(Answer<AdapterRow>, Option<ReadFootprint>)>> = (0..queries.len()).map(|_| None).collect();
    let mut row_erasures: Vec<Option<RowEvidence>> = (0..queries.len()).map(|_| None).collect();
    let mut row_system_froms: Vec<Option<Vec<Option<i64>>>> = (0..queries.len()).map(|_| None).collect();
    let mut series_digests = BTreeMap::new();
    let mut unit_expiries = BTreeMap::new();
    for (table_idx, &name) in names.iter().enumerate() {
        let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let page_cut = SectionPageCut {
            cut: page_evaluation(&defined.def, cut, expiry_at),
            scope: scope_key, erasures, incarnation,
        };
        let visibility = table_vis[table_idx];
        let access = scope.access();
        let mut selected: Vec<_> = queries.iter().enumerate().filter(|(_, query)| !query.is_describe() && query.predicate.table == *name).collect();
        if defined.def.instant_series() {
            for &(number, query) in &selected {
                let max_page_bytes = page_limit(number);
                let selection = captured.instant_selection(query, admission).await?;
                if let Some(digest) = selection.digest { series_digests.insert(number, digest); }
                let (mut answer, erasure) = selection.page(query, &page_cut)?;
                if defined.def.column("accepted_micros").is_none()
                    && let Answer::Rows { rows, .. } = &mut answer
                {
                    for (row, _) in rows {
                        row.columns.remove("accepted_micros");
                    }
                }
                row_erasures[number] = Some(erasure.into());
                section_answers[number] = Some((answer, Some(ReadFootprint::from(&query.predicate))));
            }
            continue;
        }
        if access == RowAccess::Hidden {
            for &(number, query) in &selected {
                let max_page_bytes = page_limit(number);
                if let Some(telemetry) = work.get_mut(number) {
                    telemetry.path(AccessPath::NoAccess, None);
                    telemetry.set_plan(PlanReceipt::new(
                        PlanDomain::Scan,
                        PhysicalStrategy::NoAccess,
                        SelectionBasis::OnlyLegalCandidate,
                    ));
                }
                match &query.shape {
                    Shape::Rows { .. } | Shape::UnitRows { .. } | Shape::PrimaryRows { .. } => {
                        section_answers[number] = Some((Answer::Rows { rows: Vec::new(), resume: None }, None));
                        if matches!(operators[number], PageOperator::PrimaryRows | PageOperator::SpatialFilter | PageOperator::Ordered(OrderedQuery::Rows(_))) {
                            row_erasures[number] = Some(RowEvidence::default());
                        }
                    }
                    Shape::Text { .. } => {
                        let window = query.text_window::<AdapterOrigin>(cut, [0; 32], [0; 32])?
                            .with_max_page_bytes(max_page_bytes);
                        section_answers[number] = Some((Answer::Ranked(window.finish_bounded(None, None, None, 0)?), None));
                    }
                    Shape::Spatial { .. } => {
                        let window = query.spatial_window::<AdapterOrigin>(cut, [0; 32])?
                            .with_max_page_bytes(max_page_bytes);
                        section_answers[number] = Some((Answer::Ranked(window.finish_bounded(None, None, None, 0)?), None));
                    }
                    Shape::Vector { .. } => {
                        let (_, ranking) = query.vector_rank::<AdapterOrigin>(&defined.def, cut, [0; 32])?;
                        section_answers[number] = Some((ranking.with_max_page_bytes(max_page_bytes).finish_bounded(None, None, 0)?, None));
                    }
                    Shape::Total { index, .. } => {
                        let Some(IndexKind::Total { sums, .. }) = defined.def.index(index).map(|index| &index.kind) else {
                            return Err(invalid_predicate("No total projection"));
                        };
                        section_answers[number] = Some((Answer::Total { count: 0, sums: vec![0; sums.len()] }, None));
                    }
                    _ => {}
                }
            }
            continue;
        }
        let families: BTreeSet<Vec<u8>> = selected.iter()
            .filter(|(number, _)| page_policy::needs_families(
                indexed[*number].is_some(), units.contains_key(number), matches!(operators[*number], PageOperator::SpatialFilter),
            ))
            .filter(|(number, _)| !matches!(operators[*number], PageOperator::PrimaryRows))
            .flat_map(|(_, query)| query.predicate.partition_prefixes.iter().cloned()).collect();
        let all_section_places = selected.iter().any(|(number, query)| {
            query.predicate.every_place() && opens_found_places(&operators[*number])
        });
        let mut members = BTreeSet::new();
        if page_policy::opens_places(all_section_places, families.len()) {
            let ranges = if all_section_places { vec![rtdb_typed_model::seek::whole_range()] }
                else { families.iter().map(|family| rtdb_typed_model::seek::prefix_entries(family)).collect() };
            let found = captured.keys(KeyIndex::Places, name, ranges, None, admission).await?;
            for key in found {
                if let Some((place, _)) = split_ordered_component_cow(&key) && (all_section_places || families.iter().any(|prefix| place.starts_with(prefix))) {
                    members.insert(place.into_owned());
                }
            }
        }
        for &(number, query) in &selected {
            let max_page_bytes = page_limit(number);
            if matches!(operators[number], PageOperator::SpatialFilter) {
                let started = clock.map(|now| now());
                let destinations = indexed[number].as_ref().map(|(places, _)| places);
                let places = section_places(&query.predicate, destinations.unwrap_or(&members));
                let (places, ranked) = RankedAccess::scope(places, visibility, access);
                let mut telemetry = work.get_mut(number);
                let result = spatial_filter::answer(
                    captured, defined, query, &places, ranked, expiry_at, &staged_additions[number],
                    admission, telemetry.as_deref_mut(), max_page_bytes,
                ).await;
                if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                    telemetry.elapsed(clock, started);
                }
                let (answer, footprint, evidence, expiry) = result?;
                section_answers[number] = Some((answer, footprint));
                row_erasures[number] = evidence;
                if destinations.is_some() { unit_expiries.insert(number, expiry); }
                continue;
            }
            if matches!(operators[number], PageOperator::PrimaryRows) {
                let mut telemetry = work.get_mut(number);
                let started = clock.map(|now| now());
                let mut family_destinations = None;
                if let Shape::Rows { limit, order, .. } = &query.shape
                    && page_policy::primary_families(
                        indexed[number].is_some(), query.predicate.partition_prefixes.len(),
                        order.iter().all(|key| key.column == rtdb_typed_model::filter::Column::Id), units.contains_key(&number),
                    )
                {
                    let ranges = query.predicate.partition_prefixes.iter().map(|family| rtdb_typed_model::seek::prefix_entries(family)).collect();
                    // A restricted reader hears of no refusal that the places of hidden rows cause.
                    let wanted = page_policy::family_probe(access == RowAccess::All, effective_limit(*limit));
                    let keys = captured.keys(KeyIndex::Places, name, ranges, wanted, admission).await?;
                    family_destinations = Some(query.predicate.partition_in.iter().cloned()
                        .chain(keys.iter().filter_map(|key| split_ordered_component_cow(key)
                            .filter(|(place, _)| query.predicate.admits_place(place))
                            .map(|(place, _)| place.into_owned()))).collect());
                }
                let destinations = indexed[number].as_ref().map(|(places, _)| places).or(family_destinations.as_ref());
                let mut row_system_from = matches!(query.shape, Shape::PrimaryRows { include_system_from: true, .. }).then(Vec::new);
                let result = primary::answer(
                    captured, defined, query, expiry_at, access, destinations, &staged_additions[number], admission, telemetry.as_deref_mut(), max_page_bytes, row_system_from.as_mut(),
                ).await;
                if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                    telemetry.set_plan(scan_plan(&defined.def, query, scope, Scan::Primary(telemetry.access)));
                    telemetry.elapsed(clock, started);
                }
                let (answer, expiry, erasure) = result?;
                section_answers[number] = Some((answer, None));
                if indexed[number].is_some() { unit_expiries.insert(number, expiry); }
                if let Some(erasure) = erasure { row_erasures[number] = Some(erasure); }
                row_system_froms[number] = row_system_from;
                continue;
            }
            if let PageOperator::Units(unit) = operators[number] {
                let started = clock.map(|now| now());
                let destinations = indexed[number].as_ref().map(|(places, _)| places);
                if matches!(query.shape, Shape::UnitRows { .. }) {
                    let mut telemetry = work.get_mut(number);
                    if let Some(work) = &mut telemetry {
                        work.path(AccessPath::UnitsSeek, None);
                        work.set_plan(scan_plan(&defined.def, query, scope, Scan::Units));
                    }
                    let answer = unit_page(captured, defined, query, unit, destinations, admission, telemetry.as_deref_mut(), max_page_bytes).await?;
                    if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                        telemetry.elapsed(clock, started);
                    }
                    section_answers[number] = Some((answer, None));
                    continue;
                }
                let candidates = unit_rows(captured, defined, &query.predicate, unit, destinations, admission).await?;
                let admitted = candidates.iter().filter(|(_, (row, _))| {
                    unit.is_on(name, row) && query.predicate.valid.admits(&row.valid)
                });
                if destinations.is_some() {
                    let expiry = admitted.clone().filter_map(|(_, (row, _))| row.expires.map(Timestamp))
                        .filter(|expiry| *expiry > query.predicate.expiry_instant(expiry_at)).min();
                    unit_expiries.insert(number, expiry);
                }
                if let Some(telemetry) = work.get_mut(number) {
                    telemetry.path(AccessPath::UnitsSeek, None);
                    telemetry.set_plan(scan_plan(&defined.def, query, scope, Scan::Units));
                    telemetry.examined(admitted.clone().count() as u64, true);
                }
                let committed = admitted.map(|(_, (row, origin))| (row, origin));
                let additions = &staged_additions[number];
                let answer = row_answer_with_staged_bounded(query, &defined.def, committed, additions.iter().copied(),
                    &AdapterOrigin::Staged, query.predicate.spans_places(), admission, max_page_bytes)?;
                if let Some(((clock, started), telemetry)) = clock.zip(started).zip(work.get_mut(number)) {
                    telemetry.elapsed(clock, started);
                }
                section_answers[number] = Some((answer, None));
                continue;
            }
            if !matches!(operators[number], PageOperator::Ordered(_) | PageOperator::Section) { continue; }
            let members = indexed[number].as_ref().map_or(&members, |(places, _)| places);
            let mut telemetry = work.get_mut(number);
            let started = clock.map(|now| now());
            let result = async {
                Ok::<_, Anomaly>(if let PageOperator::Ordered(plan) = &operators[number] {
                    let places = section_places(&query.predicate, members);
                    let (answer, footprint) = match plan {
                        OrderedQuery::Expiries { from, to } => {
                            if let Some(report) = telemetry.as_deref_mut() {
                                report.path(AccessPath::OrderedIndexSeek, Some(rtdb_typed_model::model::EXPIRES));
                                report.set_plan(PlanReceipt::new(
                                    PlanDomain::Scan, PhysicalStrategy::OrderedIndexSeek, SelectionBasis::OnlyLegalCandidate,
                                ));
                            }
                            let (answer, erasure) = expiry_rows::page(
                                captured, defined, query, &places, (*from, *to), expiry_at, admission,
                                telemetry.as_deref_mut(), max_page_bytes,
                            ).await?;
                            row_erasures[number] = Some(erasure.into());
                            (answer, ReadFootprint::from(&query.predicate))
                        }
                        OrderedQuery::Rows(plan) => {
                            if let Some(report) = telemetry.as_deref_mut() {
                                report.set_plan(scan_plan(&defined.def, query, scope, Scan::OrderedRows));
                            }
                            let mut erasure = AnswerErasure::default();
                            let mut work = match output {
                                PageOutput::Standalone => OrderedRowWork::section(),
                                PageOutput::Joined => OrderedRowWork::keyset(),
                            };
                            let answer = ordered_answer(
                                &ServingRanked(&*captured), PageBoundary::Captured(&page_cut), defined, query, plan, &places, &mut erasure, admission,
                                telemetry.as_deref_mut(), &mut work, max_page_bytes,
                            ).await?;
                            row_erasures[number] = Some(erasure.into());
                            answer
                        }
                        OrderedQuery::Aggregate(plan) => {
                            if let Some(report) = telemetry.as_deref_mut() {
                                report.set_plan(scan_plan(&defined.def, query, scope, Scan::OrderedAggregate));
                            }
                            // A scoped plan pins the admitted labels in each range, and nothing between two ranges is admitted.
                            let reach = if access == RowAccess::All { Reach::Enclosing } else { Reach::Ranges };
                            aggregate_answer(captured, &page_cut, defined, query, plan, &places, reach, admission, telemetry.as_deref_mut()).await?
                        }
                    };
                    (answer, Some(footprint))
                } else {
                    match &query.shape {
                        Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. } => {
                            let places = section_places(&query.predicate, members);
                            let source = ServingRanked(&*captured);
                            let boundary = RankBoundary::Captured(&page_cut);
                            let additions = &staged_additions[number];
                            let answer = match &query.shape {
                                Shape::Text { .. } => text_page(&source, boundary, defined, query, &places, admission, access,
                                    additions, telemetry.as_deref_mut(), max_page_bytes).await?,
                                Shape::Spatial { .. } => spatial_answer(&source, boundary, defined, query, &places, admission, access, output,
                                    additions, telemetry.as_deref_mut(), max_page_bytes).await?,
                                Shape::Vector { .. } => vector_page(&source, boundary, defined, query, &places, admission, access,
                                    additions, telemetry.as_deref_mut(), max_page_bytes).await?,
                                _ => return Err(rtdb_typed_model::query::other_shape()),
                            };
                            (answer, None)
                        }
                        Shape::Total { index, group, frame } => {
                            let frame = frame.unwrap_or(TotalFrame { live_at: expiry_at, moving_valid_time: false });
                            let (answer, footprint) = total_answer(
                                captured, frame, defined, &query.predicate, index, group, members, admission, access, visibility, telemetry.as_deref_mut(),
                            ).await?;
                            (answer, Some(footprint))
                        }
                        _ => return Err(rtdb_typed_model::query::other_shape()),
                    }
                })
            }.await;
            if let Some(((clock, started), telemetry)) = clock.zip(started).zip(telemetry) {
                telemetry.elapsed(clock, started);
            }
            section_answers[number] = Some(result?);
        }
        selected.retain(|(number, _)| matches!(operators[*number], PageOperator::Scalar));
        if !selected.is_empty() {
            let table = ScalarTable { defined, scope, expiry_at };
            let fetched = table.fetch(captured, admission, &selected, &indexed, &mut seeks, work, clock, &members).await?;
            rows.insert(name, fetched);
        }
    }
    let mut answers = Vec::with_capacity(queries.len());
    let mut schemas = BTreeMap::new();
    for (number, query) in queries.iter().enumerate() {
        let defined = defined_per_query[number];
        let def = &defined.def;
        let max_page_bytes = page_limit(number);
        let membership = indexed[number].take();
        let (answer, section_footprint) = if query.is_describe() {
            let described = describe(captured, defined, cut.system_time).await?;
            (Answer::Described(described), None)
        } else if let Some(result) = section_answers[number].take() {
            result
        } else {
            let answer = scalar_answer(
                query, def, rows.get(&query.predicate.table).map_or(&[], Vec::as_slice), membership.as_ref(),
                &staged_additions[number], seeks.get(&number), clock.zip(work.get_mut(number)), admission, max_page_bytes,
            )?;
            (answer, None)
        };
        if let Some(telemetry) = work.get_mut(number) { telemetry.returned(&answer); }
        let visibility_column = names.binary_search(&&def.table).ok()
            .map(|idx| table_vis[idx])
            .unwrap_or_else(|| captured.visibility_column(&def.table.table_ref()))
            .map(str::to_owned);
        let uncovered_fields = defined.uncovered_fields.clone();
        let row_erasure = row_erasures[number].take();
        let schema = answer_schema(def, queries.len(), &mut schemas, admission)?;
        let mut answer = TypedAnswer { series_digest: series_digests.remove(&number), def: schema, visibility_column, uncovered_fields, answer, section_footprint, row_erasure, count_contributors: None, row_system_from: row_system_froms[number].take() };
        if let Some((places, dependencies)) = membership {
            let expiry = unit_expiries.remove(&number).unwrap_or_else(|| {
                membership_expiry(rows.get(&query.predicate.table).map_or(&[], Vec::as_slice), &places, &query.predicate, expiry_at)
            });
            answer.attach_memberships(&query.predicate, places, dependencies, expiry)?;
        }
        answer.record_expiry_instant(&query.predicate, cut, expiry_at);
        answers.push(answer);
    }
    Ok(answers)
}

type Places = BTreeSet<Vec<u8>>;
type SectionRanges = BTreeMap<(TableRef, (SectionKey, Option<ValidSelect>)), (EntryKey, BTreeSet<KeyRange>)>;

/// The union of the scalar reads for one table.
/// Whole places subsume named rows, including those from an earlier speculative seek.
#[derive(Default)]
struct ScalarRanges {
    places: Places,
    entries: SectionRanges,
    probed: Vec<(usize, Vec<Vec<u8>>)>,
}

struct ScalarTable<'a> {
    defined: &'a Defined,
    scope: &'a ScopeFilter,
    expiry_at: Timestamp,
}

impl ScalarTable<'_> {
    #[allow(clippy::indexing_slicing, reason = "Each selected query retains its original batch index.")]
    #[allow(clippy::too_many_arguments)]
    async fn fetch<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, selected: &[(usize, &Query)], indexed: &[Option<Membership>],
        seeks: &mut BTreeMap<usize, IndexSeek>, work: &mut [QueryWork], clock: Option<WorkClock<'_>>, members: &Places,
    ) -> Result<Vec<AdapterRow>> {
        let started = clock.map(|now| now());
        let every = selected.iter().any(|&(number, query)| {
            page_policy::whole_table(indexed[number].is_some(), seeks.contains_key(&number), query.predicate.every_place())
        });
        let mut ranges = ScalarRanges::default();
        if !every {
            for &(number, query) in selected {
                if let Some((places, _)) = &indexed[number] {
                    ranges.places.extend(places.iter().cloned());
                    continue;
                }
                let at = scalar_places(&query.predicate, members);
                self.add_ranges(source, budget, &mut ranges, at, seeks.get_mut(&number), work.get_mut(number)).await?;
            }
        }
        let rows = self.read_ranges(source, budget, ranges, every).await?;
        if let Some((clock, started)) = clock.zip(started) {
            self.report_reads(selected, seeks, every, work, clock().saturating_duration_since(started));
        }
        Ok(rows.collect())
    }

    async fn add_ranges<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, ranges: &mut ScalarRanges,
        at: impl Iterator<Item = Vec<u8>> + Send, seek: Option<&mut IndexSeek>, work: Option<&mut QueryWork>,
    ) -> Result<()> {
        match seek {
            None => ranges.places.extend(at),
            Some(seek) if page_policy::compare_seeks(self.scope.access() == RowAccess::All, seek.alternatives.len()) => {
                let places = at.collect();
                let (key, entries, choice) = costed_seek(source, seek, &places, self.expiry_at.0, budget).await?;
                if let Some(report) = work { self.report_choice(report, choice); }
                ranges.probed.push((key.arity, entries));
                seek.key = key;
            }
            Some(seek) => {
                let (_, entries) = ranges.entries.entry((seek.table.clone(), seek.key.section()))
                    .or_insert_with(|| (seek.key.clone(), BTreeSet::new()));
                for place in at { entries.extend(seek.key.window.ranges(&place)); }
            }
        }
        Ok(())
    }

    async fn read_ranges<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, ranges: ScalarRanges, every: bool,
    ) -> Result<impl Iterator<Item = AdapterRow>> {
        let ScalarRanges { places, entries, probed } = ranges;
        let mut named = BTreeSet::new();
        for (arity, keys) in probed {
            name_points(&mut named, keys, arity, every, &places);
        }
        for (_, (key, ranges)) in entries {
            let reach = if self.scope.access() == RowAccess::All { Reach::Enclosing } else { Reach::Places };
            let keys = index_entries(source, &key.section, ranges.into_iter().collect(), reach, budget,
                key.valid.map(|valid| (valid, self.expiry_at.0))).await?;
            name_points(&mut named, keys, key.arity, every, &places);
        }
        let row_ranges = if every { vec![rtdb_typed_model::seek::whole_range()] }
            else { places.iter().map(|place| index::place_rows(place)).collect() };
        let seek = source.rows(self.defined, row_ranges, RowTime::Cut, budget).await?;
        let points = named.iter().map(|key| rtdb_typed_model::seek::row_point(key)).collect();
        let point = source.rows(self.defined, points, RowTime::Cut, budget).await?;
        Ok(seek.into_iter().chain(point).flatten().map(|(_, row)| row))
    }

    fn report_choice(&self, report: &mut QueryWork, choice: Choice) {
        let access = self.scope.access();
        let predicate = table_admission(&self.defined.def, access);
        let allow_cost = table_allow_cost_alternatives(&self.defined.def, access) && self.scope == &ScopeFilter::Database;
        if self.scope == &ScopeFilter::Database { report.choice = Some(choice); }
        report.set_plan(scan_receipt_from_choice(&choice, &predicate, allow_cost, false));
    }

    #[allow(clippy::indexing_slicing, reason = "With a work clock every query has one report at its batch index.")]
    fn report_reads(
        &self, selected: &[(usize, &Query)], seeks: &BTreeMap<usize, IndexSeek>, every: bool,
        work: &mut [QueryWork], duration: std::time::Duration,
    ) {
        for &(number, query) in selected {
            let key = seeks.get(&number).map(|seek| &seek.key);
            self.report_path(&mut work[number], query, key, every);
            work[number].add_duration(duration);
        }
    }

    fn report_path(&self, work: &mut QueryWork, query: &Query, key: Option<&EntryKey>, every: bool) {
        use page_policy::ScalarPath;
        let path = page_policy::scalar_path(every, key.is_some());
        match path {
            ScalarPath::Table { .. } => work.path(AccessPath::WholeTable, None),
            ScalarPath::Ordered => work.path(AccessPath::OrderedIndexSeek, key.map(|key| key.name.as_str())),
            ScalarPath::Partition => work.path(AccessPath::PartitionSeek, None),
        }
        let def = &self.defined.def;
        if let ScalarPath::Table { displaced: true } = path {
            let access = self.scope.access();
            let allow_cost = table_allow_cost_alternatives(def, access) && self.scope == &ScopeFilter::Database;
            work.set_plan(scan_receipt_from_choice(&Choice::uncosted(1), &table_admission(def, access), allow_cost, true));
        } else if work.plan.is_none() {
            work.set_plan(scan_plan(def, query, self.scope, Scan::Scalar { every, has_seek: key.is_some() }));
        }
    }
}

fn scalar_places<'a>(predicate: &'a Predicate, members: &'a Places) -> impl Iterator<Item = Vec<u8>> + 'a {
    predicate.partition_in.iter().cloned().chain(members.iter().filter(|place| {
        predicate.partition_prefixes.iter().any(|prefix| place.starts_with(prefix))
    }).cloned())
}

fn name_points(named: &mut Places, entries: Vec<Vec<u8>>, arity: usize, every: bool, places: &Places) {
    for entry in entries {
        if let Some(row) = rtdb_index::derive::entry_row(&entry, arity) {
            let covered = split_key(&row).map(|(place, _)| places.contains(&place));
            if page_policy::needs_point(every, covered) { named.insert(row); }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn scalar_answer(
    query: &Query, def: &TableDef, rows: &[AdapterRow], membership: Option<&Membership>, additions: &[&Row],
    seek: Option<&IndexSeek>, timed: Option<(WorkClock<'_>, &mut QueryWork)>, budget: &mut impl Admission, limit: Option<u64>,
) -> Result<Answer<AdapterRow>> {
    let committed = rows.iter()
        .filter(|(row, _)| membership.is_none_or(|(places, _)| places.contains(&row.key.prefix)))
        .map(|(row, origin)| (row, origin));
    let Some((clock, telemetry)) = timed else {
        return row_answer_with_staged_bounded(query, def, committed, additions.iter().copied(),
            &AdapterOrigin::Staged, query.predicate.spans_places(), budget, limit);
    };
    let started = clock();
    let ordered = telemetry.access == AccessPath::OrderedIndexSeek;
    let seek = seek.filter(|_| ordered);
    let inputs = rows_with_staged(query, committed, additions.iter().copied(), &AdapterOrigin::Staged);
    let answer = row_answer_bounded(query, def, query.predicate.spans_places(), inputs.inspect(|(row, origin)| {
        observe_input(telemetry, &query.predicate, def, row, origin, seek);
    }), budget, limit)?;
    telemetry.section(page_policy::reports_section(telemetry.index_entries, ordered));
    telemetry.elapsed(clock, started);
    Ok(answer)
}

fn observe_input(
    work: &mut QueryWork, predicate: &Predicate, def: &TableDef, row: &Row, origin: &AdapterOrigin, seek: Option<&IndexSeek>,
) {
    let place = predicate.admits_place(&row.key.prefix);
    let valid = predicate.valid.admits(&row.valid);
    let indexed = page_policy::indexed_input(*origin == AdapterOrigin::Staged, seek.is_some());
    let in_window = place && valid && indexed && seek.is_some_and(|seek| seek.key.admits_row(def, row));
    if page_policy::count_input(place, valid, indexed, in_window) { work.examined(1, indexed); }
}

fn answer_schema<'a>(
    def: &'a TableDef, count: usize, schemas: &mut BTreeMap<&'a TableName, Arc<TableDef>>, budget: &mut impl Admission,
) -> Result<Arc<TableDef>> {
    if let Some(schema) = schemas.get(&def.table) { return Ok(Arc::clone(schema)); }
    let defaults = def.columns.iter().filter_map(|column| column.backfill.as_ref());
    budget.charge(workspace::checked_sum_bytes(defaults.map(|value| value.held_bytes() as u64))?)?;
    let schema = Arc::new(def.clone());
    if count > 1 { schemas.insert(&def.table, Arc::clone(&schema)); }
    Ok(schema)
}

fn membership_expiry(rows: &[AdapterRow], places: &Places, predicate: &Predicate, expiry_at: Timestamp) -> Option<Timestamp> {
    let at = predicate.expiry_instant(expiry_at);
    rows.iter().filter_map(|(row, _)| {
        let expires = row.expires?;
        page_policy::membership_deadline(places.contains(&row.key.prefix), predicate.valid.admits(&row.valid), expires, at.0)
    }).min().map(Timestamp)
}
