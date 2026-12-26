//! One physical IID page under the same retained cut and read admission as Data Read.

use rtdb_typed::{
    query::{Answer, Query, ScanPredecessor, SectionCursor, SectionPosition, Shape, effective_limit},
    read::{AccessPath, QueryWork, ReadBinding},
};
use rtdb_domain::cell::CellRange;

use super::*;

#[derive(Debug)]
pub struct ScanPage {
    pub window: CellRange,
    pub predecessor: Option<ScanPredecessor>,
}

pub(crate) async fn read_strict_scan_at(
    head: &CapturedHead, storage: &DatabaseFiles, query: &Query, cut: Cut,
    register: rtdb_value::census::CensusRegister, scope: &ReaderScope,
    report: &read::ReadReport,
) -> Result<AdapterRows> {
    let Shape::StrictScan { cells, project, limit } = &query.shape else {
        return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "The physical scan needs a strict scan query"));
    };
    let head = &head.read_at(cut);
    let started = report.enabled().then(|| storage.engine_files().monotonic().now());
    let mut budget = storage.read_budget()?;
    let table = query.predicate.table.table_ref();
    let version = cut.basis.version();
    let evidence = head.owner_read_evidence();
    report.observe_cover(evidence.edep_at(version)?)?;
    let context = SectionCursor::scan_context(query, scope.read_fingerprint(), head.erasure_fingerprint(),
        head.incarnation_at(head.cut().basis.position()));
    let (start, predecessor) = match &query.section_after {
        None => (cells.start, None),
        Some(after @ SectionCursor { position: SectionPosition::StrictScan { next, predecessor }, .. })
            if plan_page_step::scan_resume(after.goes_on(cut.basis, context), cells.start, *next, cells.end_wide()) =>
                (*next, predecessor.clone()),
        Some(_) => return Err(rtdb_typed::query::page_ended()),
    };
    let remaining = CellRange::new(start, cells.end)?;
    let defined = registry_definitions(head, storage, cut, &mut budget).await?
        .remove(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?;
    query.check(&defined.def).map_err(|detail| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, detail))?;
    let visibility = visibility_at_cut(head, &table, cut.basis);
    if scope.for_table(visibility.is_some()) != RowAccess::All {
        return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A strict scan needs unrestricted visibility of the selected table"));
    }
    let limit = effective_limit(*limit);
    let tables = BTreeSet::from([table.clone()]);
    let (end, resume);
    let examined;
    let mut delivered = Vec::new();
    {
        let run = remaining;
        let captured = OrderedRanges::open(head, storage, at_owner(head, cut), &tables).await?;
        let page = captured.seek_iid_window(
            &table, super::shown_from(&defined, rtdb_typed::filter::ValidSelect::All, cut), run, NonZeroUsize::new(limit).ok_or_else(|| crate::errors::broken_read("A scan page has no room for a row"))?, &mut budget,
            typed_put(&defined, visibility, RowAccess::All), put_bytes,
        ).await?;
        (end, resume) = plan_page_step::scan_page(page.next, run.end);
        examined = page.histories.len();
        for (_, events) in page.histories {
            let mut rows = Vec::new();
            visit_row_versions(&captured, cut, Some(cut.system_time), defined.def.valid_time(), events, &mut budget, |version, row| {
                rows.push((version, row));
                Ok(())
            }).await?;
            rows.sort_unstable_by_key(|(_, (row, _))| row.valid.from);
            for (_, (row, origin)) in rows {
                if query.predicate.matches(&row) {
                    delivered.push((project.apply(row), origin));
                }
            }
        }
    }

    let window = CellRange::new(start, end)?;
    let work = started.map(|started| QueryWork {
        choice: None,
        plan: Some(rtdb_typed::planning::PlanReceipt::new(
            rtdb_typed::planning::PlanDomain::Scan,
            rtdb_typed::planning::PhysicalStrategy::WholeTableScan,
            rtdb_typed::planning::SelectionBasis::OnlyLegalCandidate,
        )),
        join: None,
        executor: read::Executor::StrictScan,
        access: AccessPath::WholeTable, index: None, secondary_index: None, index_entries: 0,
        rows_examined: examined as u64, rows_returned: delivered.len() as u64, ranked_candidates: 0,
        sections_read: 0, serve_ns: plan_page_step::told_nanos(
            storage.engine_files().monotonic().now().into_std().saturating_duration_since(started.into_std()).as_nanos(),
        ),
        exact: true, exact_fallback: None, member_roots: 0,
    }).into_iter().collect();
    let answer = match resume {
        Some(next) => Answer::SectionRows {
            rows: delivered,
            resume: SectionCursor { cut: cut.basis, context, position: SectionPosition::StrictScan { next, predecessor: None } },
        },
        None => Answer::Rows { rows: delivered, resume: None },
    };
    let answers = vec![TypedAnswer {
        def: Arc::new(defined.def), visibility_column: visibility.map(|column| column.column.clone()),
        uncovered_fields: BTreeSet::new(), answer, section_footprint: None, series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
    }];
    Ok(AdapterRows {
        custody: None,
        witnessed_lo: head.witnessed_lo(),
        order_time: head.order_time(cut),
        cut, incarnation: head.incarnation_at(version.0), local_sections: true, custody_edep: report.evidence().cover,
        register, answers, columnar_answers: BTreeMap::new(), recorded_answers: Vec::new(), fuse_records: Default::default(), frame_digest: None, exact_seal: None, birth: None,
        read_bindings: vec![scan_binding(head, query, cut, *cells)?],
        scan: Some(ScanPage { window, predecessor }), coverage_publications: Vec::new(), frame: None,
        work, global_generations: None,
        memory: Arc::new(budget),
    })
}

fn scan_binding(head: &CapturedHead, query: &Query, cut: Cut, cells: CellRange) -> Result<ReadBinding> {
    let meta = &head.fold().meta;
    let snapshot = head.state().snapshot();
    let required = || Anomaly::from_code(rtdb_history::errors::CERTIFICATE_REQUIRED,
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
