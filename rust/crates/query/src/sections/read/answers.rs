//! A typed batch at one captured cut, from validation to answers in request order.

use super::*;
use page_policy::TableRoute;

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
    let mut slots: Vec<_> = (0..queries.len()).map(|_| PageSlot::default()).collect();
    for (table_idx, &name) in names.iter().enumerate() {
        let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let page_cut = SectionPageCut {
            cut: page_evaluation(&defined.def, cut, expiry_at),
            scope: scope_key, erasures, incarnation,
        };
        let visibility = table_vis[table_idx];
        let access = scope.access();
        let mut selected: Vec<_> = queries.iter().enumerate().filter(|(_, query)| !query.is_describe() && query.predicate.table == *name).collect();
        match page_policy::table_route(defined.def.instant_series(), access.is_allowed()) {
            TableRoute::Series => {
                for &(number, query) in &selected {
                    let selection = captured.instant_selection(query, admission).await?;
                    slots[number].series(selection, query, &page_cut, &defined.def)?;
                }
                continue;
            }
            TableRoute::Hidden => {
                for &(number, query) in &selected {
                    slots[number].hidden(query, &operators[number], &defined.def, cut, page_limit(number), work.get_mut(number))?;
                }
                continue;
            }
            TableRoute::Sections => {}
        }
        let families = requested_families(&selected, &indexed, &units, &operators);
        let all_section_places = selected.iter().any(|&(number, query)| {
            query.predicate.every_place() && opens_found_places(&operators[number])
        });
        let members = discover_places(captured, admission, name, &families, all_section_places).await?;
        for &(number, query) in &selected {
            let max_page_bytes = page_limit(number);
            let read = PageRead {
                defined, query, scope, page_cut: &page_cut, visibility, expiry_at, output, max_page_bytes,
                destinations: indexed[number].as_ref().map(|(places, _)| places), members: &members,
                additions: &staged_additions[number], unit: units.contains_key(&number),
            };
            read.execute(captured, admission, &operators[number], clock, work.get_mut(number), &mut slots[number]).await?;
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
        } else if let Some(result) = slots[number].page.take() {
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
        let row_erasure = slots[number].erasure.take();
        let schema = answer_schema(def, queries.len(), &mut schemas, admission)?;
        let mut answer = TypedAnswer { series_digest: slots[number].digest, def: schema, visibility_column, uncovered_fields, answer, section_footprint, row_erasure, count_contributors: None, row_system_from: slots[number].system_from.take() };
        if let Some((places, dependencies)) = membership {
            let expiry = match slots[number].expiry {
                MemberExpiry::Resolved(expiry) => expiry,
                MemberExpiry::FromRows => membership_expiry(
                    rows.get(&query.predicate.table).map_or(&[], Vec::as_slice), &places, &query.predicate, expiry_at,
                ),
            };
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

/// An operator can settle that no member expires.
/// Only an unresolved read needs to consult the shared scalar rows.
#[derive(Clone, Copy, Default)]
enum MemberExpiry {
    #[default]
    FromRows,
    Resolved(Option<Timestamp>),
}

type Page = (Answer<AdapterRow>, Option<ReadFootprint>);

/// The materialized page and the evidence to attach when replies leave in request order.
#[derive(Default)]
struct PageSlot {
    page: Option<Page>,
    erasure: Option<RowEvidence>,
    system_from: Option<Vec<Option<i64>>>,
    digest: Option<[u8; 32]>,
    expiry: MemberExpiry,
}

struct PageRead<'a> {
    defined: &'a Defined,
    query: &'a Query,
    scope: &'a ScopeFilter,
    page_cut: &'a SectionPageCut,
    visibility: Option<&'a str>,
    expiry_at: Timestamp,
    output: PageOutput,
    max_page_bytes: Option<u64>,
    destinations: Option<&'a Places>,
    members: &'a Places,
    additions: &'a [&'a Row],
    unit: bool,
}

impl PageRead<'_> {
    async fn execute<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, operator: &Operator<'_>, clock: Option<WorkClock<'_>>,
        mut work: Option<&mut QueryWork>, slot: &mut PageSlot,
    ) -> Result<()> {
        let start = || clock.map(|now| now());
        let (started, page) = match operator {
            PageOperator::Describe | PageOperator::Scalar => return Ok(()),
            PageOperator::SpatialFilter => (start(), self.spatial(source, budget, work.as_deref_mut(), slot).await),
            PageOperator::PrimaryRows => {
                let started = start();
                let families = self.primary_places(source, budget).await?;
                let page = self.primary(source, budget, families.as_ref(), work.as_deref_mut(), slot).await;
                self.report_primary(clock, work.as_deref_mut());
                (started, page)
            }
            PageOperator::Units(unit) => {
                let started = start();
                let page = self.units(source, budget, unit, work.as_deref_mut(), slot).await?;
                (started, Ok(page))
            }
            PageOperator::Ordered(plan) => (start(), self.ordered(source, budget, plan, work.as_deref_mut(), slot).await),
            PageOperator::Section => (start(), self.section(source, budget, work.as_deref_mut()).await),
        };
        if let Some(((clock, started), work)) = clock.zip(started).zip(work) { work.elapsed(clock, started); }
        slot.page = Some(page?);
        Ok(())
    }

    fn report_primary(&self, clock: Option<WorkClock<'_>>, work: Option<&mut QueryWork>) {
        if let Some((_, report)) = clock.zip(work) {
            report.set_plan(scan_plan(&self.defined.def, self.query, self.scope, Scan::Primary(report.access)));
        }
    }

    async fn spatial<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, work: Option<&mut QueryWork>, slot: &mut PageSlot,
    ) -> Result<Page> {
        let places = section_places(&self.query.predicate, self.destinations.unwrap_or(self.members));
        let (places, ranked) = RankedAccess::scope(places, self.visibility, self.scope.access());
        let (answer, footprint, evidence, expiry) = spatial_filter::answer(
            source, self.defined, self.query, &places, ranked, self.expiry_at, self.additions, budget, work, self.max_page_bytes,
        ).await?;
        slot.erasure = evidence;
        if self.destinations.is_some() { slot.expiry = MemberExpiry::Resolved(expiry); }
        Ok((answer, footprint))
    }

    async fn primary_places<S: SectionSource>(&self, source: &S, budget: &mut S::Budget) -> Result<Option<Places>> {
        let Shape::Rows { limit, order, .. } = &self.query.shape else { return Ok(None); };
        let predicate = &self.query.predicate;
        let id_order = order.iter().all(|key| key.column == rtdb_typed_model::filter::Column::Id);
        if !page_policy::primary_families(self.destinations.is_some(), predicate.partition_prefixes.len(), id_order, self.unit) {
            return Ok(None);
        }
        let ranges = predicate.partition_prefixes.iter().map(|family| rtdb_typed_model::seek::prefix_entries(family)).collect();
        let wanted = page_policy::family_probe(self.scope.access() == RowAccess::All, effective_limit(*limit));
        let keys = source.keys(KeyIndex::Places, &predicate.table, ranges, wanted, budget).await?;
        Ok(Some(predicate.partition_in.iter().cloned()
            .chain(keys.iter().filter_map(|key| split_ordered_component_cow(key)
                .filter(|(place, _)| predicate.admits_place(place))
                .map(|(place, _)| place.into_owned()))).collect()))
    }

    async fn primary<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, families: Option<&Places>, work: Option<&mut QueryWork>, slot: &mut PageSlot,
    ) -> Result<Page> {
        slot.system_from = matches!(self.query.shape, Shape::PrimaryRows { include_system_from: true, .. }).then(Vec::new);
        let (answer, expiry, erasure) = primary::answer(
            source, self.defined, self.query, self.expiry_at, self.scope.access(), self.destinations.or(families),
            self.additions, budget, work, self.max_page_bytes, slot.system_from.as_mut(),
        ).await?;
        if self.destinations.is_some() { slot.expiry = MemberExpiry::Resolved(expiry); }
        slot.erasure = erasure;
        Ok((answer, None))
    }

    async fn units<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, unit: &Posting, mut work: Option<&mut QueryWork>, slot: &mut PageSlot,
    ) -> Result<Page> {
        let query = self.query;
        if matches!(query.shape, Shape::UnitRows { .. }) {
            if let Some(report) = work.as_deref_mut() { self.report_units(report); }
            let answer = unit_page(source, self.defined, query, unit, self.destinations, budget, work, self.max_page_bytes).await?;
            return Ok((answer, None));
        }
        let candidates = unit_rows(source, self.defined, &query.predicate, unit, self.destinations, budget).await?;
        let admitted = candidates.iter().filter(|(_, (row, _))| {
            page_policy::unit_candidate(unit.is_on(&query.predicate.table, row), query.predicate.valid.admits(&row.valid))
        });
        if self.destinations.is_some() {
            slot.expiry = self.unit_expiry(admitted.clone().map(|(_, (row, _))| row));
        }
        if let Some(report) = work {
            self.report_units(report);
            report.examined(admitted.clone().count() as u64, true);
        }
        let committed = admitted.map(|(_, (row, origin))| (row, origin));
        let answer = row_answer_with_staged_bounded(query, &self.defined.def, committed, self.additions.iter().copied(),
            &AdapterOrigin::Staged, query.predicate.spans_places(), budget, self.max_page_bytes)?;
        Ok((answer, None))
    }

    fn unit_expiry<'r>(&self, rows: impl Iterator<Item = &'r Row>) -> MemberExpiry {
        let at = self.query.predicate.expiry_instant(self.expiry_at);
        let expiry = rows.filter_map(|row| row.expires.map(Timestamp)).filter(|expiry| *expiry > at).min();
        MemberExpiry::Resolved(expiry)
    }

    fn report_units(&self, report: &mut QueryWork) {
        report.path(AccessPath::UnitsSeek, None);
        report.set_plan(scan_plan(&self.defined.def, self.query, self.scope, Scan::Units));
    }

    async fn ordered<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, plan: &OrderedQuery<'_>, mut work: Option<&mut QueryWork>, slot: &mut PageSlot,
    ) -> Result<Page> {
        let places = section_places(&self.query.predicate, self.destinations.unwrap_or(self.members));
        if let Some(report) = work.as_deref_mut() { self.report_order(plan, report); }
        let (answer, footprint) = match plan {
            OrderedQuery::Expiries { from, to } => {
                let (answer, erasure) = expiry_rows::page(
                    source, self.defined, self.query, &places, (*from, *to), self.expiry_at, budget, work, self.max_page_bytes,
                ).await?;
                slot.erasure = Some(erasure.into());
                (answer, ReadFootprint::from(&self.query.predicate))
            }
            OrderedQuery::Rows(plan) => self.ordered_rows(source, budget, plan, &places, work, slot).await?,
            OrderedQuery::Aggregate(plan) => {
                let reach = if self.scope.access() == RowAccess::All { Reach::Enclosing } else { Reach::Ranges };
                aggregate_answer(source, self.page_cut, self.defined, self.query, plan, &places, reach, budget, work).await?
            }
        };
        Ok((answer, Some(footprint)))
    }

    async fn ordered_rows<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, plan: &index::OrderedPage, places: &Places,
        work: Option<&mut QueryWork>, slot: &mut PageSlot,
    ) -> Result<(Answer<AdapterRow>, ReadFootprint)> {
        let mut erasure = AnswerErasure::default();
        let mut row_work = match self.output {
            PageOutput::Standalone => OrderedRowWork::section(),
            PageOutput::Joined => OrderedRowWork::keyset(),
        };
        let answer = ordered_answer(
            &ServingRanked(source), PageBoundary::Captured(self.page_cut), self.defined, self.query, plan, places,
            &mut erasure, budget, work, &mut row_work, self.max_page_bytes,
        ).await?;
        slot.erasure = Some(erasure.into());
        Ok(answer)
    }

    fn report_order(&self, plan: &OrderedQuery<'_>, report: &mut QueryWork) {
        match plan {
            OrderedQuery::Expiries { .. } => {
                report.path(AccessPath::OrderedIndexSeek, Some(rtdb_typed_model::model::EXPIRES));
                report.set_plan(PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::OrderedIndexSeek, SelectionBasis::OnlyLegalCandidate));
            }
            OrderedQuery::Rows(_) => report.set_plan(scan_plan(&self.defined.def, self.query, self.scope, Scan::OrderedRows)),
            OrderedQuery::Aggregate(_) => report.set_plan(scan_plan(&self.defined.def, self.query, self.scope, Scan::OrderedAggregate)),
        }
    }

    async fn section<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, work: Option<&mut QueryWork>,
    ) -> Result<Page> {
        let members = self.destinations.unwrap_or(self.members);
        let query = self.query;
        let access = self.scope.access();
        if let Shape::Total { index, group, frame } = &query.shape {
            let frame = frame.unwrap_or(TotalFrame { live_at: self.expiry_at, moving_valid_time: false });
            let (answer, footprint) = total_answer(
                source, frame, self.defined, &query.predicate, index, group, members, budget, access, self.visibility, work,
            ).await?;
            return Ok((answer, Some(footprint)));
        }
        self.ranked(source, budget, members, work).await
    }

    async fn ranked<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, members: &Places, work: Option<&mut QueryWork>,
    ) -> Result<Page> {
        let query = self.query;
        let access = self.scope.access();
        let places = section_places(&query.predicate, members);
        let source = ServingRanked(source);
        let boundary = RankBoundary::Captured(self.page_cut);
        let answer = match &query.shape {
            Shape::Text { .. } => text_page(&source, boundary, self.defined, query, &places, budget, access,
                self.additions, work, self.max_page_bytes).await?,
            Shape::Spatial { .. } => spatial_answer(&source, boundary, self.defined, query, &places, budget, access,
                self.output, self.additions, work, self.max_page_bytes).await?,
            Shape::Vector { .. } => vector_page(&source, boundary, self.defined, query, &places, budget, access,
                self.additions, work, self.max_page_bytes).await?,
            _ => return Err(rtdb_typed_model::query::other_shape()),
        };
        Ok((answer, None))
    }
}

impl PageSlot {
    fn series(&mut self, selection: series::Selection, query: &Query, cut: &SectionPageCut, def: &TableDef) -> Result<()> {
        self.digest = selection.digest;
        let (mut answer, erasure) = selection.page(query, cut)?;
        if def.column("accepted_micros").is_none() && let Answer::Rows { rows, .. } = &mut answer {
            for (row, _) in rows { row.columns.remove("accepted_micros"); }
        }
        self.erasure = Some(erasure.into());
        self.page = Some((answer, Some(ReadFootprint::from(&query.predicate))));
        Ok(())
    }

    fn hidden(
        &mut self, query: &Query, operator: &Operator<'_>, def: &TableDef, cut: Cut, limit: Option<u64>,
        work: Option<&mut QueryWork>,
    ) -> Result<()> {
        if let Some(report) = work {
            report.path(AccessPath::NoAccess, None);
            report.set_plan(PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::NoAccess, SelectionBasis::OnlyLegalCandidate));
        }
        let answer = match &query.shape {
            Shape::Rows { .. } | Shape::UnitRows { .. } | Shape::PrimaryRows { .. } => {
                if matches!(operator, PageOperator::PrimaryRows | PageOperator::SpatialFilter | PageOperator::Ordered(OrderedQuery::Rows(_))) {
                    self.erasure = Some(RowEvidence::default());
                }
                Answer::Rows { rows: Vec::new(), resume: None }
            }
            Shape::Text { .. } | Shape::Spatial { .. } | Shape::Vector { .. } => empty_ranking(query, def, cut, limit)?,
            Shape::Total { index, .. } => empty_total(def, index)?,
            _ => return Ok(()),
        };
        self.page = Some((answer, None));
        Ok(())
    }
}

fn empty_total(def: &TableDef, index: &str) -> Result<Answer<AdapterRow>> {
    let Some(IndexKind::Total { sums, .. }) = def.index(index).map(|index| &index.kind) else {
        return Err(invalid_predicate("No total projection"));
    };
    Ok(Answer::Total { count: 0, sums: vec![0; sums.len()] })
}

fn empty_ranking(query: &Query, def: &TableDef, cut: Cut, limit: Option<u64>) -> Result<Answer<AdapterRow>> {
    let page = match &query.shape {
        Shape::Text { .. } => query.text_window::<AdapterOrigin>(cut, [0; 32], [0; 32])?
            .with_max_page_bytes(limit).finish_bounded(None, None, None, 0)?,
        Shape::Spatial { .. } => query.spatial_window::<AdapterOrigin>(cut, [0; 32])?
            .with_max_page_bytes(limit).finish_bounded(None, None, None, 0)?,
        Shape::Vector { .. } => query.vector_rank::<AdapterOrigin>(def, cut, [0; 32])?.1
            .with_max_page_bytes(limit).finish_bounded(None, None, 0)?,
        _ => return Err(rtdb_typed_model::query::other_shape()),
    };
    Ok(Answer::Ranked(page))
}

#[allow(clippy::indexing_slicing, reason = "Each selection retains its position in the batch that supplied both slices.")]
fn requested_families(
    selected: &[(usize, &Query)], indexed: &[Option<Membership>], units: &BTreeMap<usize, Posting>, operators: &[Operator<'_>],
) -> Places {
    selected.iter()
        .filter(|(number, _)| page_policy::needs_families(
            indexed[*number].is_some(), units.contains_key(number), matches!(operators[*number], PageOperator::SpatialFilter),
            matches!(operators[*number], PageOperator::PrimaryRows),
        ))
        .flat_map(|(_, query)| query.predicate.partition_prefixes.iter().cloned()).collect()
}

async fn discover_places<S: SectionSource>(
    source: &S, budget: &mut S::Budget, name: &TableName, families: &Places, every: bool,
) -> Result<Places> {
    let mut members = BTreeSet::new();
    if !page_policy::opens_places(every, families.len()) { return Ok(members); }
    let ranges = if every { vec![rtdb_typed_model::seek::whole_range()] }
        else { families.iter().map(|family| rtdb_typed_model::seek::prefix_entries(family)).collect() };
    let found = source.keys(KeyIndex::Places, name, ranges, None, budget).await?;
    for key in found {
        if let Some((place, _)) = split_ordered_component_cow(&key) {
            let in_family = !every && families.iter().any(|prefix| place.starts_with(prefix));
            if page_policy::discovered_place(every, in_family) { members.insert(place.into_owned()); }
        }
    }
    Ok(members)
}
