use std::{collections::BTreeSet, sync::Arc};

use rtdb_plan::{BinaryOp, Expr, Scan, ScanPath};
use rtdb_query_scan::{CandidateIids, PreparedSearchQuery, ScanMatch};
use rtdb_value::{error::Result, id::Iid, time::TemporalBounds, value::Value};

use crate::{CatalogSnapshot, DatabaseSnapshot, IndexAsk, MatchAsk, Narrowing, RowNarrowing};

use crate::scan::admission::{IidAdmission, ScanAdmission};

use super::verifier::ScanVerifier;

pub(crate) enum PartitionAccess {
    Full,
    Points(CandidateIids),
}

pub(crate) struct PrimaryAccess {
    pub(crate) candidate_iids: Option<CandidateIids>,
    pub(crate) matches: Vec<ScanMatch>,
}

pub(crate) struct AccessPathSelection<'a> {
    pub(crate) verifier: &'a ScanVerifier<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
}

impl AccessPathSelection<'_> {
    pub(crate) fn planned(scan: &Scan, catalog: &CatalogSnapshot) -> ScanPath {
        let declared = ScanPath::planned(&scan.access);
        if declared != ScanPath::Full || !scan.table.source().is_stored() || !catalog.permits_table(&scan.table.name) {
            return declared;
        }
        let Ok(database) = catalog.database(&scan.table.name.database) else { return declared; };
        if catalog.ranked_candidates(&scan.table.name).is_some()
            || ScanAdmission::inferred_iids(scan, database.partitions(), rtdb_eval::Parameters::Values(&[])).is_some()
        {
            ScanPath::Points
        } else {
            declared
        }
    }

    pub(crate) fn primary_path(scan: &Scan, candidates: Option<&CandidateIids>) -> ScanPath {
        if scan.access.points().is_some() || candidates.is_some() { ScanPath::Points } else { ScanPath::Full }
    }

    pub(crate) fn points(&self, bounds: TemporalBounds) -> Option<&BTreeSet<Iid>> {
        let scan = self.verifier.scan;
        if scan.access.is_plain() && self.verifier.pushdowns.is_none()
            && bounds.valid_time.is_point() && bounds.system_time.is_point()
        {
            scan.access.points().filter(|iids| (1..=128).contains(&iids.len()))
        } else {
            None
        }
    }

    pub(crate) async fn narrow(&self, bounds: TemporalBounds, iids: IidAdmission<'_>) -> Result<PartitionAccess> {
        let verifier = self.verifier;
        let scan = verifier.scan;
        let execution = verifier.execution;
        let snapshot = verifier.partition;
        let storage = verifier.storage;
        let constants = verifier.constants;
        let name = &scan.table.name.database;
        let database = self.database;
        let indexes = execution.context.indexes_for(name, snapshot)?;
        let mut candidate_iids = iids.candidates().cloned();
        let asks = [
            Some(IndexAsk::Match(MatchAsk::Candidates)),
            Some(IndexAsk::Ordered),
            scan.predicates.iter().find_map(|predicate| nearest_ask(scan, predicate)),
            scan.predicates.iter().find_map(|predicate| spatial_ask(scan, predicate)),
        ];
        let asks = &asks;
        // Collected before the loop awaits: closure adaptors held across an await keep the scan's future from being
        // `Send` for every lifetime (rustc's higher-ranked auto-trait check).
        let nominations: Vec<_> = indexes.indexes.iter().flat_map(move |index| {
            asks.iter().flatten().filter(move |ask| indexes.supports(index.as_ref(), ask)).map(move |ask| (index, ask))
        }).filter(|_| matches!(iids, IidAdmission::Nominate)).collect();
        for (index, ask) in nominations {
            let request = crate::ScanRequest { database: name, scan,
                candidate_iids: candidate_iids.as_ref(), snapshot, storage, bounds, memory: &execution.context.memory,
                current_time: execution.context.current_time, cancellation: &execution.context.cancellation, constants,
                verifier, read: database };
            let selection = {
                let mut selection = index.narrow(request, ask);
                std::future::poll_fn(|context| {
                    stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || selection.as_mut().poll(context))
                }).await?
            };
            // Taken out of the narrowing, which drops here: it borrows the request, which borrows `candidate_iids`.
            let narrowed = match { selection } {
                Some(Narrowing::Candidates(iids)) => Some(iids),
                _ => None,
            };
            if let Some(mut candidates) = narrowed {
                if verifier.pushdowns.is_some() || scan.access.points().is_some() || candidate_iids.is_some() {
                    candidates = match candidates.retain(|iid| {
                        verifier.pushdowns.as_ref().is_none_or(|filters| filters.iid_matches(&scan.columns, iid, verifier.canonical_entity_iids))
                            && candidate_iids.as_ref().map_or_else(
                                || scan.access.points().is_none_or(|existing| existing.contains(&iid)),
                                |existing: &CandidateIids| existing.contains(iid))
                    }, &execution.context.memory) {
                        // An unaffordable candidate set leaves the query to the plain scan, as above.
                        Err(error) if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) => continue,
                        result => result?,
                    };
                }
                candidate_iids = Some(candidates);
            }
        }
        Ok(match candidate_iids {
            Some(iids) => PartitionAccess::Points(iids),
            None => PartitionAccess::Full,
        })
    }

    pub(crate) async fn project(&self, bounds: TemporalBounds, candidate_iids: Option<CandidateIids>,
        queries: &[Option<Arc<PreparedSearchQuery>>]) -> Result<PrimaryAccess> {
        let verifier = self.verifier;
        let scan = verifier.scan;
        let execution = verifier.execution;
        let snapshot = verifier.partition;
        let storage = verifier.storage;
        let constants = verifier.constants;
        let name = &scan.table.name.database;
        let database = self.database;
        let indexes = execution.context.indexes_for(name, snapshot)?;
        let mut matches = Vec::with_capacity(scan.access.matches().len());
        let request = crate::ScanRequest { database: name, scan, candidate_iids: candidate_iids.as_ref(), snapshot, storage, bounds,
            memory: &execution.context.memory, current_time: execution.context.current_time,
            cancellation: &execution.context.cancellation, constants, verifier, read: database };
        for (evaluated, query) in scan.access.matches().iter().zip(queries) {
            let mut answers = None;
            if let Some(query) = query {
                let ask = IndexAsk::Match(MatchAsk::Answers { column: &evaluated.column, query });
                if let Some(Narrowing::Rows(RowNarrowing::Match(found))) = indexes.narrow(request, &ask).await? {
                    answers = Some(found);
                }
            }
            matches.push(ScanMatch { query: query.as_deref().map(PreparedSearchQuery::parsed), files: answers });
        }
        Ok(PrimaryAccess { candidate_iids, matches })
    }
}

pub(crate) fn nearest_ask<'a>(scan: &'a Scan, predicate: &'a Expr) -> Option<IndexAsk<'a>> {
    match predicate {
        Expr::Binary { op: BinaryOp::And, left, right } =>
            nearest_ask(scan, left).or_else(|| nearest_ask(scan, right)),
        Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == rtdb_plan::ScalarId::ApproximateNearest => {
            let [Expr::Column { id, .. }, probe, limit] = args.as_slice() else { return None; };
            let column = &scan.columns.iter().find(|field| field.id == *id)?.name;
            Some(IndexAsk::Nearest { column, probe, limit })
        }
        _ => None,
    }
}

pub(crate) fn spatial_ask<'a>(scan: &'a Scan, predicate: &'a Expr) -> Option<IndexAsk<'a>> {
    match predicate {
        Expr::Binary { op: BinaryOp::And, left, right } =>
            spatial_ask(scan, left).or_else(|| spatial_ask(scan, right)),
        Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == rtdb_plan::ScalarId::SpatialMatch => {
            let [Expr::Column { id, .. }, region, Expr::Literal(Value::Utf8(operation))] =
                args.as_slice() else { return None; };
            if !matches!(operation.as_str(), "intersects" | "equals" | "covers" | "covered_by" | "contains" | "within" | "touches" | "crosses" | "overlaps") {
                return None;
            }
            let predicate = rtdb_lang::spatial::Predicate::parse(operation, None, false).ok()?;
            let column = &scan.columns.iter().find(|field| field.id == *id)?.name;
            Some(IndexAsk::Spatial { column, predicate, region })
        }
        _ => None,
    }
}
