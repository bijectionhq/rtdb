//! One physical IID page under the same retained cut and read admission as Data Read.

use rtdb_index::read_token::TokenPayload;
use rtdb_typed::{
    query::{Answer, Query, ScanPredecessor, SectionCursor, SectionPosition, Shape, effective_limit},
    read::{AccessPath, QueryWork},
};
use rtdb_value::cell::CellRange;

use super::*;

const RUNS_PER_PAGE: NonZeroUsize = NonZeroUsize::new(16).unwrap();

#[derive(Debug)]
pub struct ScanPage {
    pub window: CellRange,
    pub predecessor: Option<ScanPredecessor>,
}

pub(crate) async fn read_strict_scan_at(
    head: &CapturedHead, storage: &DatabaseFiles, query: &Query, mut cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope,
    shard_read: Option<(&ShardReads, &ReadAdmission)>, report: &read::ReadReport,
) -> Result<AdapterRows> {
    let Shape::StrictScan { cells, project, limit } = &query.shape else {
        return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "The physical scan needs a strict scan query"));
    };
    let started = report.enabled().then(|| storage.engine_files().monotonic().now());
    let mut budget = storage.read_budget()?;
    let table = query.predicate.table.table_ref();
    let version = cut.basis.version();
    let evidence = head.owner_read_evidence();
    let edep = if shard_read.is_none() { evidence.edep_at(version) } else { evidence.mask_edep() };
    report.observe_edep(edep.unwrap_or_default());
    let context = SectionCursor::scan_context(query, scope.read_fingerprint(), head.erasure_fingerprint(),
        head.incarnation_at(head.cut().basis.position()));
    let (start, predecessor) = match &query.section_after {
        None => (cells.start, None),
        Some(SectionCursor { cut: pinned, context: held, position: SectionPosition::StrictScan { next, predecessor } })
            if *pinned == cut.basis && held == &context && *next > cells.start && u128::from(*next) < cells.end_wide() =>
                (*next, predecessor.clone()),
        Some(_) => return Err(rtdb_index::read_token::SectionCursorToken::invalid()),
    };
    let remaining = CellRange::new(start, cells.end)?;
    let runs = match shard_read {
        Some((reads, _)) if !head.row_iids(&table).class().is_home() =>
            reads.placement.scan_runs_at(remaining, version.0, RUNS_PER_PAGE)?,
        _ => vec![(remaining, ShardId::HOME)],
    };
    let pin = if let Some((reads, _)) = shard_read {
        let owners = runs.iter().map(|(_, owner)| *owner).collect();
        let pin = reads.pin_cut(&owners, version).await?;
        pin.require_held()?;
        crate::read_capture::observe_pinned_edep(report, &pin)?;
        cut.system_time = pin.time(&shard_sections(storage, &budget)).await?;
        Some(pin)
    } else {
        None
    };

    let defined = registry_definitions(head, storage, cut, &mut budget).await?
        .remove(&query.predicate.table).ok_or_else(|| unknown_table(&query.predicate.table))?;
    query.check(&defined.def).map_err(|detail| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, detail))?;
    let visibility = visibility_at_cut(head, &table, cut.basis);
    if scope.for_table(visibility.is_some()) != RowAccess::All {
        return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A strict scan needs unrestricted visibility of the selected table"));
    }
    let limit = effective_limit(*limit);
    let tables = BTreeSet::from([table.clone()]);
    let mut end = Some(start);
    let mut examined = 0;
    let mut delivered = Vec::new();
    let mut owner_edep_max = None;
    for (run, owner) in runs {
        let Some(target) = NonZeroUsize::new(limit.saturating_sub(examined)) else { break; };
        let held = match (&pin, shard_read) {
            (Some(pin), Some((_, admission))) => {
                let part = pin.part(owner).ok_or_else(missing_rank_owner)?;
                admission.admit_owner(&CapturedHead::from(part.head().clone()))
            }
            _ => head.clone(),
        };
        let register = held.fold().meta.index().edep_at(version);
        owner_edep_max = owner_edep_max.max(register);
        report.observe_edep(register.max(held.owner_read_evidence().mask_edep()).unwrap_or_default());
        let captured = OrderedRanges::open(&held, storage, at_owner(&held, cut), &tables).await?;
        let rows = captured.seek_iid_window(&table, run, target, &mut budget).await?;
        end = rows.next.or(run.end);
        examined += rows.histories.len();
        for (_, events) in rows.histories {
            let fields = events.iter().find_map(|event| match &event.operation {
                StoredOperation::Put(cells) => Some(cells),
                _ => None,
            });
            let Some(fields) = fields else { continue; };
            let Some(Value::Binary(key)) = fields.get("_id") else { return Err(not_typed(&defined.def.table)); };
            let id = EntityId::Binary(key.clone());
            let mut rows = row_versions(&captured, cut, cut.system_time, &defined, &id, &events, |_| true).await?;
            rows.sort_unstable_by_key(|(_, (row, _))| row.valid.from);
            for (_, (row, origin)) in rows {
                if query.predicate.matches(&row) {
                    let row = project.apply(row);
                    budget.charge(row.charged_bytes() as u64)?;
                    delivered.push((row, origin));
                }
            }
        }
        if rows.next.is_some() { break; }
    }

    if let Some(pin) = &pin { pin.require_held()?; }
    let window = CellRange::new(start, end)?;
    let work = started.map(|started| QueryWork {
        access: AccessPath::WholeTable, index: None, secondary_index: None, index_entries: 0,
        rows_examined: examined as u64, rows_returned: delivered.len() as u64, ranked_candidates: 0,
        sections_read: 0, serve_ns: storage.engine_files().monotonic().now().into_std().saturating_duration_since(started.into_std())
            .as_nanos().min(u128::from(u64::MAX)) as u64,
        exact: true, member_roots: 0,
    }).into_iter().collect();
    let answer = match end.filter(|end| Some(*end) != cells.end) {
        Some(next) => Answer::SectionRows {
            rows: delivered,
            resume: SectionCursor { cut: cut.basis, context, position: SectionPosition::StrictScan { next, predecessor: None } },
        },
        None => Answer::Rows { rows: delivered, resume: None },
    };
    let answers = vec![TypedAnswer {
        def: defined.def, visibility_column: visibility.map(|column| column.column.clone()),
        uncovered_fields: BTreeSet::new(), answer, section_footprint: None, row_erasure: None, count_contributors: None,
    }];
    Ok(AdapterRows {
        cut, incarnation: head.incarnation_at(version.0), local_sections: shard_read.is_none(), edep_max: report.edep_max(),
        register, answers, recorded_answers: Vec::new(), fuse_records: Default::default(), frame_digest: None, exact_seal: None, certificate: None,
        read_bindings: certificate_bindings(head, std::slice::from_ref(query), cut)?,
        scan: Some(ScanPage { window, predecessor }), coverage_publications: Vec::new(), frame: None,
        placed_from: None, ack_roster: None, work, owner_edep_max, global_generations: None,
        memory: Arc::new(budget), _ranked_pins: Vec::new(), _placed_pin: pin, answer_owners: None,
    })
}
