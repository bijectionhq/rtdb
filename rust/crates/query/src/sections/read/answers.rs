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
        let selected: Vec<_> = queries.iter().enumerate().filter(|(_, query)| !query.is_describe() && query.predicate.table == *name).collect();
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
        let selected = selected.into_iter().filter(|(number, _)| {
            matches!(operators[*number], PageOperator::Scalar)
        });
        if selected.clone().next().is_none() {
            continue;
        }
        let seek_started = clock.filter(|_| selected.clone().next().is_some()).map(|now| now());
        // A query no index serves reads every row at its places, or the whole table where it selects every place; one
        // an index serves reads, at the places no such query reads whole, the rows its entries name.
        let mut places = BTreeSet::new();
        let every = selected.clone().any(|(number, query)| {
            page_policy::whole_table(indexed[number].is_some(), seeks.contains_key(&number), query.predicate.every_place())
        });
        let mut entry_ranges = BTreeMap::<_, (EntryKey, BTreeSet<KeyRange>)>::new();
        let mut chosen = BTreeMap::new();
        let mut probed = Vec::new();
        for (number, query) in selected.clone().filter(|_| !every) {
            if let Some((members, _)) = &indexed[number] {
                places.extend(members.iter().cloned());
                continue;
            }
            let predicate = &query.predicate;
            let seek = seeks.get(&number);
            let at = predicate.partition_in.iter().cloned()
                .chain(members.iter().filter(|place| predicate.partition_prefixes.iter().any(|prefix| place.starts_with(prefix))).cloned());
            match seek {
                None => places.extend(at),
                // Counts over a scoped table would include rows the reader cannot see, so only an unrestricted seek chooses by them.
                Some(seek) if page_policy::compare_seeks(access == RowAccess::All, seek.alternatives.len()) => {
                    let at: BTreeSet<_> = at.collect();
                    let (key, entries, choice) = costed_seek(captured, seek, &at, expiry_at.0, admission).await?;
                    if let Some(report) = work.get_mut(number) {
                        let access_predicate = table_admission(&defined.def, access);
                        let allow_cost = table_allow_cost_alternatives(
                            &defined.def,
                            access,
                        ) && scope == &ScopeFilter::Database;
                        if scope == &ScopeFilter::Database {
                            report.choice = Some(choice);
                        }
                        report.set_plan(scan_receipt_from_choice(&choice, &access_predicate, allow_cost, false));
                    }
                    probed.push((key.arity, entries));
                    chosen.insert(number, key);
                }
                Some(seek) => {
                    let (_, ranges) = entry_ranges.entry((seek.table.clone(), seek.key.section()))
                        .or_insert_with(|| (seek.key.clone(), BTreeSet::new()));
                    for place in at {
                        ranges.extend(seek.key.window.ranges(&place));
                    }
                }
            }
        }
        for (number, key) in chosen {
            if let Some(seek) = seeks.get_mut(&number) { seek.key = key; }
        }
        let read_whole = |place: &[u8]| every || places.contains(place);
        let mut named = BTreeSet::new();
        for (arity, entries) in probed {
            for entry in entries {
                let row = rtdb_index::derive::entry_row(&entry, arity);
                if let Some(row) = row && split_key(&row).is_some_and(|(place, _)| !read_whole(&place)) {
                    named.insert(row);
                }
            }
        }
        // A table read whole holds every row an entry could name.
        for (_, (key, ranges)) in entry_ranges {
            let reach = if access == RowAccess::All { Reach::Enclosing } else { Reach::Places };
            let entries = index_entries(captured, &key.section, ranges.into_iter().collect(), reach, admission,
                key.valid.map(|valid| (valid, expiry_at.0))).await?;
            for entry in entries {
                let row = rtdb_index::derive::entry_row(&entry, key.arity);
                if let Some(row) = row && split_key(&row).is_some_and(|(place, _)| !read_whole(&place)) {
                    named.insert(row);
                }
            }
        }
        let row_ranges = if every { vec![rtdb_typed_model::seek::whole_range()] } else { places.iter().map(|place| index::place_rows(place)).collect() };
        let seek = captured.rows(defined, row_ranges, RowTime::Cut, admission).await?;
        let point = captured.rows(defined, named.iter().map(|key| rtdb_typed_model::seek::row_point(key)).collect(), RowTime::Cut, admission).await?;
        if let Some((clock, started)) = clock.zip(seek_started) {
            let elapsed = clock().saturating_duration_since(started);
            for (number, query) in selected {
                let has_seek = seeks.contains_key(&number);
                let (access_path, index) = match seeks.get(&number).map(|seek| &seek.key) {
                    _ if every => (AccessPath::WholeTable, None),
                    Some(key) => (AccessPath::OrderedIndexSeek, Some(key.name.as_str())),
                    None => (AccessPath::PartitionSeek, None),
                };
                work[number].path(access_path, index);
                let allow_cost = table_allow_cost_alternatives(
                    &defined.def,
                    access,
                ) && scope == &ScopeFilter::Database;
                if every && has_seek {
                    let access_predicate = table_admission(&defined.def, access);
                    work[number].set_plan(scan_receipt_from_choice(&Choice::uncosted(1), &access_predicate, allow_cost, true));
                } else if work[number].plan.is_none() {
                    work[number].set_plan(scan_plan(&defined.def, query, scope, Scan::Scalar { every, has_seek }));
                }
                work[number].add_duration(elapsed);
            }
        }
        let table_rows = seek.into_iter().chain(point).flatten().map(|(_, row)| row).collect();
        rows.insert(name, table_rows);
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
            let additions = &staged_additions[number];
            let table_rows = rows.get(&query.predicate.table).map(Vec::as_slice).unwrap_or(&[]);
            let committed = table_rows.iter()
                .filter(|(row, _)| membership.as_ref().is_none_or(|(places, _)| places.contains(&row.key.prefix)));
            let committed = committed.map(|(row, origin)| (row, origin));
            let answer = if let Some((clock, telemetry)) = clock.zip(work.get_mut(number)) {
                let started = clock();
                let seek = match telemetry.access {
                    AccessPath::OrderedIndexSeek => seeks.get(&number),
                    _ => None,
                };
                let inputs = rows_with_staged(query, committed, additions.iter().copied(), &AdapterOrigin::Staged);
                let answer = row_answer_bounded(query, def, query.predicate.spans_places(), inputs.inspect(|(row, origin)| {
                    let place = query.predicate.admits_place(&row.key.prefix);
                    let valid = query.predicate.valid.admits(&row.valid);
                    let indexed = page_policy::indexed_input(**origin == AdapterOrigin::Staged, seek.is_some());
                    let in_window = place && valid && indexed && seek.is_some_and(|seek| seek.key.admits_row(def, row));
                    if page_policy::count_input(place, valid, indexed, in_window) {
                        telemetry.examined(1, indexed);
                    }
                }), admission, max_page_bytes)?;
                telemetry.section(page_policy::reports_section(telemetry.index_entries, telemetry.access == AccessPath::OrderedIndexSeek));
                telemetry.elapsed(clock, started);
                answer
            } else {
                row_answer_with_staged_bounded(query, def, committed, additions.iter().copied(), &AdapterOrigin::Staged, query.predicate.spans_places(), admission, max_page_bytes)?
            };
            (answer, None)
        };
        if let Some(telemetry) = work.get_mut(number) { telemetry.returned(&answer); }
        let visibility_column = names.binary_search(&&def.table).ok()
            .map(|idx| table_vis[idx])
            .unwrap_or_else(|| captured.visibility_column(&def.table.table_ref()))
            .map(str::to_owned);
        let uncovered_fields = defined.uncovered_fields.clone();
        let row_erasure = row_erasures[number].take();
        // The reply needs the complete definition even for a narrow hit. A
        // repeated leg of this table at the same cut can share all its defaults.
        let schema = if queries.len() == 1 {
            let defaults = def.columns.iter().filter_map(|column| column.backfill.as_ref());
            admission.charge(workspace::checked_sum_bytes(defaults.map(|value| value.held_bytes() as u64))?)?;
            Arc::new(def.clone())
        } else {
            match schemas.entry(&def.table) {
                std::collections::btree_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let defaults = def.columns.iter().filter_map(|column| column.backfill.as_ref());
                    admission.charge(workspace::checked_sum_bytes(defaults.map(|value| value.held_bytes() as u64))?)?;
                    Arc::clone(entry.insert(Arc::new(def.clone())))
                }
            }
        };
        let mut answer = TypedAnswer { series_digest: series_digests.remove(&number), def: schema, visibility_column, uncovered_fields, answer, section_footprint, row_erasure, count_contributors: None, row_system_from: row_system_froms[number].take() };
        if let Some((places, dependencies)) = membership {
            let expiry = unit_expiries.remove(&number).unwrap_or_else(|| rows.get(&query.predicate.table).into_iter().flatten()
                .filter(|(row, _)| places.contains(&row.key.prefix) && query.predicate.valid.admits(&row.valid))
                .filter_map(|(row, _)| row.expires.map(Timestamp).filter(|expiry| *expiry > query.predicate.expiry_instant(expiry_at)))
                .min());
            answer.attach_memberships(&query.predicate, places, dependencies, expiry)?;
        }
        answer.record_expiry_instant(&query.predicate, cut, expiry_at);
        answers.push(answer);
    }
    Ok(answers)
}
