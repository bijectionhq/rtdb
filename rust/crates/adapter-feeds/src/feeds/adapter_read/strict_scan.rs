//! One physical IID page under the same retained cut and read admission as Data Read.

use rtdb_read::{
    query::{effective_limit, Answer, Projection, Query, ScanPredecessor, SectionCursor, SectionPosition, Shape},
    read::{AccessPath, ReadBinding},
};
use rtdb_query::sections::read::QueryWork;
use rtdb_domain::cell::CellRange;

use super::*;

#[derive(Debug)]
pub struct ScanPage {
    pub window: CellRange,
    pub predecessor: Option<ScanPredecessor>,
}

fn strict_shape(query: &Query) -> Result<(&CellRange, &Projection, u32)> {
    match &query.shape {
        Shape::StrictScan { cells, project, limit } => Ok((cells, project, *limit)),
        _ => Err(Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "The physical scan needs a strict scan query")),
    }
}

/// The definition of the scanned table at the cut, if the query fits it.
async fn scan_definition(
    head: &CapturedHead, storage: &DatabaseFiles, query: &Query, cut: Cut, budget: &mut ReadBudget,
) -> Result<Defined> {
    let defined = registry_definitions(head, storage, cut, budget).await?
        .remove(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?;
    query.check(&defined.def).map_err(|detail| Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, detail))?;
    Ok(defined)
}

fn require_unrestricted(scope: &ScopeFilter) -> Result<()> {
    if scope.access() != RowAccess::All {
        return Err(Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "A strict scan needs unrestricted visibility of the selected table"));
    }
    Ok(())
}

/// The versions that hold at the cut and match, in the order of their cells, and by valid time within one row.
async fn matching_rows(
    captured: &OrderedRanges<'_>, head: &HeadAt<'_>, valid_time: bool, query: &Query, project: &Projection,
    histories: Vec<(Iid, Vec<ProjectedEvent<TypedPut>>)>, budget: &mut ReadBudget,
) -> Result<Vec<AdapterRow>> {
    let cut = head.selected();
    let live_at = query.predicate.expiry_instant(head.expiry_at(cut));
    let tests = rtdb_read::filter::SpatialTests::new(&query.predicate)
        .map_err(|detail| Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, detail))?;
    let mut delivered = Vec::new();
    for (_, events) in histories {
        let mut rows = Vec::new();
        visit_row_versions(captured, cut, Some(live_at), valid_time, events, budget, |_, row| {
            rows.push(row);
            Ok(())
        }).await?;
        project_matching(&tests, project, rows, &mut delivered)?;
    }
    Ok(delivered)
}

fn project_matching(
    tests: &rtdb_read::filter::SpatialTests<'_>, project: &Projection,
    mut rows: Vec<AdapterRow>, delivered: &mut Vec<AdapterRow>,
) -> Result<()> {
    rows.sort_unstable_by_key(|(row, _)| row.valid.from);
    for (row, origin) in rows {
        if tests.check(&row)? {
            delivered.push((project.apply(row), origin));
        }
    }
    Ok(())
}

fn scan_work(examined: usize, returned: usize, serve_ns: u64) -> QueryWork {
    QueryWork {
        choice: None,
        plan: Some(rtdb_typed_plan::planning::PlanReceipt::new(
            rtdb_typed_plan::planning::PlanDomain::Scan,
            rtdb_typed_plan::planning::PhysicalStrategy::WholeTableScan,
            rtdb_typed_plan::planning::SelectionBasis::OnlyLegalCandidate,
        )),
        join: None,
        executor: read::Executor::StrictScan,
        access: AccessPath::WholeTable, index: None, secondary_index: None, index_entries: 0,
        rows_examined: examined as u64, rows_returned: returned as u64, ranked_candidates: 0,
        sections_read: 0, serve_ns,
        exact: true, exact_fallback: None, member_roots: 0,
    }
}

fn scan_start(
    query: &Query, cut: Cut, context: [u8; 32], cells: &CellRange,
) -> Result<(CellRange, Option<ScanPredecessor>)> {
    let (start, predecessor) = match &query.section_after {
        None => (cells.start, None),
        Some(after @ SectionCursor { position: SectionPosition::StrictScan { next, predecessor }, .. })
            if plan_page_step::scan_resume(after.goes_on(cut.basis, context), cells.start, *next, cells.end_wide()) =>
                (*next, predecessor.clone()),
        Some(_) => return Err(rtdb_read::query::page_ended()),
    };
    let remaining = CellRange::new(start, cells.end)?;
    Ok((remaining, predecessor))
}

fn strict_context(head: &HeadAt<'_>, scope: &ScopeFilter, query: &Query) -> [u8; 32] {
    SectionCursor::scan_context(query, scope.read_fingerprint(), head.erasure_fingerprint(),
        head.incarnation_at(head.cut().basis.position()))
}

pub async fn read_strict_scan_at(
    head: &CapturedHead, storage: &DatabaseFiles, query: &Query, cut: Cut,
    scope: &ScopeFilter,
    report: &rtdb_query::sections::read::ReadReport,
) -> Result<AdapterRows> {
    let (cells, project, limit) = strict_shape(query)?;
    let head = &head.read_at(cut);
    let started = report.enabled().then(|| storage.engine_files().monotonic().now());
    let mut budget = storage.read_budget()?;
    let table = query.predicate.table.table_ref();
    let version = cut.basis.version();
    let context = strict_context(head, scope, query);
    let (remaining, predecessor) = scan_start(query, cut, context, cells)?;
    let start = remaining.start;
    let defined = scan_definition(head, storage, query, cut, &mut budget).await?;
    let visibility = scope_column_at_cut(head, &table, cut.basis);
    require_unrestricted(scope)?;
    let limit = effective_limit(limit);
    let (end, resume, examined, delivered) = strict_window(
        head, storage, query, project, &defined, visibility, remaining, limit, &mut budget,
    ).await?;
    let window = CellRange::new(start, end)?;
    let work = started.map(|started| scan_work(examined, delivered.len(), plan_page_step::told_nanos(
        storage.engine_files().monotonic().now().saturating_duration_since(started).as_nanos(),
    ))).into_iter().collect();
    let answer = strict_answer(cut, context, resume, delivered);
    let answers = vec![TypedAnswer {
        def: Arc::new(defined.def), visibility_column: visibility.map(|column| column.column.clone()),
        uncovered_fields: BTreeSet::new(), answer, section_footprint: None, series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
    }];
    Ok(AdapterRows {
        custody: None,
        witnessed_lo: head.witnessed_lo(),
        cut, incarnation: head.incarnation_at(version.0), local_sections: true,
        answers, columnar_answers: BTreeMap::new(), query_dependencies: Vec::new(), fuse_records: Default::default(), commit: None,
        read_bindings: vec![scan_binding(head, query, cut, *cells)?],
        scan: Some(ScanPage { window, predecessor }),
        work,
        memory: Arc::new(budget),
    })
}

#[allow(clippy::too_many_arguments)]
async fn strict_window(
    head: &HeadAt<'_>, storage: &DatabaseFiles, query: &Query, project: &Projection, defined: &Defined,
    visibility: Option<&ScopeTagColumn>, run: CellRange, limit: usize, budget: &mut ReadBudget,
) -> Result<(Option<u64>, Option<u64>, usize, Vec<AdapterRow>)> {
    let cut = head.selected();
    let table = query.predicate.table.table_ref();
    let tables = BTreeSet::from([table.clone()]);
    let captured = OrderedRanges::open(head, storage, at_owner(head, cut), &tables).await?;
    let page = captured.seek_iid_window(
        &table, super::shown_from(defined, rtdb_read::filter::ValidSelect::All, cut), run, NonZeroUsize::new(limit).ok_or_else(|| crate::errors::broken_read("A scan page has no room for a row"))?, budget,
        typed_put(defined, visibility, RowAccess::All), put_bytes,
    ).await?;
    let (end, resume) = plan_page_step::scan_page(page.next, run.end);
    let examined = page.histories.len();
    let delivered = matching_rows(&captured, head, defined.def.valid_time(), query, project, page.histories, budget).await?;
    Ok((end, resume, examined, delivered))
}

fn strict_answer(cut: Cut, context: [u8; 32], resume: Option<u64>, delivered: Vec<AdapterRow>) -> Answer<AdapterRow> {
    match resume {
        Some(next) => Answer::SectionRows {
            rows: delivered,
            resume: SectionCursor { cut: cut.basis, context, position: SectionPosition::StrictScan { next, predecessor: None } },
        },
        None => Answer::Rows { rows: delivered, resume: None },
    }
}

fn scan_binding(head: &CapturedHead, query: &Query, cut: Cut, cells: CellRange) -> Result<ReadBinding> {
    let meta = &head.fold().meta;
    let snapshot = head.state().snapshot();
    let required = || Anomaly::from_code(rtdb_frame_evidence::errors::CERTIFICATE_REQUIRED,
        "The selected table identity is unavailable at the certified cut")
        .with_context("cut", cut.basis.position().into());
    let tables = query.predicate.selected_tables().into_iter().map(|name| {
        let table = name.table_ref();
        let changed = meta.definition_changed_between(&table, cut.basis.version(), meta.head().basis);
        let found = snapshot.table_entry(&table).map(|entry| entry.oid);
        let oid = plan_page_step::scan_oid(changed, found).ok_or_else(required)?;
        Ok((name, oid))
    }).collect::<Result<_>>()?;
    Ok(ReadBinding { tables, windows: vec![cells], row_cells: Vec::new() })
}

#[cfg(test)]
#[test]
fn scan_resume_requires_binding_and_strict_progress_even_in_the_last_cell() {
    use super::plan_page_step::scan_resume;
    assert!(!scan_resume(false, 4, 5, 6));
    assert!(!scan_resume(true, 4, 4, 6));
    assert!(!scan_resume(true, 4, 6, 6));
    assert!(scan_resume(true, 4, 5, 6));
    assert!(scan_resume(true, u64::MAX - 1, u64::MAX, 1u128 << 64));
}

#[cfg(test)]
#[test]
fn a_scan_stops_at_the_requested_end_even_when_the_reader_reports_that_cell() {
    use super::plan_page_step::scan_page;
    assert_eq!(scan_page(Some(4), Some(5)), (Some(4), Some(4)));
    assert_eq!(scan_page(Some(5), Some(5)), (Some(5), None));
    assert_eq!(scan_page(None, Some(5)), (Some(5), None));
    assert_eq!(scan_page(Some(u64::MAX), None), (Some(u64::MAX), Some(u64::MAX)));
    assert_eq!(scan_page(None, None), (None, None));
}

#[cfg(test)]
#[test]
fn a_replaced_catalog_entry_cannot_certify_an_earlier_scan() {
    use super::plan_page_step::scan_oid;
    assert_eq!(scan_oid(false, Some(17)), Some(17));
    assert_eq!(scan_oid(true, Some(17)), None);
    assert_eq!(scan_oid(false, None), None);
}

#[cfg(test)]
#[test]
fn strict_scan_reports_unreadable_geometry_before_projection() {
    use rtdb_read::{filter::{Filter, SpatialTests, ValidSelect}, query::SpatialArea};
    use rtdb_schema::model::{F64, Value};

    let predicate = Predicate {
        table: TableName::new("app", "places").unwrap(), partition_in: [vec![2]].into(),
        partition_prefixes: BTreeSet::new(), valid: ValidSelect::All,
        filter: Some(Filter::Spatial {
            column: "location".into(),
            area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(5.0) },
        }),
    };
    let tests = SpatialTests::new(&predicate).unwrap();
    let row = Row {
        key: rtdb_schema::model::PrimaryKey { prefix: vec![2], suffix: vec![1] }, valid: ValidTime::ALWAYS, expires: None, units: BTreeSet::new(),
        columns: [("location".into(), Value::Geometry(vec![0]))].into(),
    };
    let mut delivered = Vec::new();
    let error = project_matching(&tests, &Projection::Columns(BTreeSet::new()), vec![(row, AdapterOrigin::Staged)], &mut delivered).unwrap_err();
    assert!(error.code.is(&rtdb_schema::errors::STORED_GEOMETRY));
    assert_eq!(error.context["row-id"], "01");
    assert!(delivered.is_empty());
}
