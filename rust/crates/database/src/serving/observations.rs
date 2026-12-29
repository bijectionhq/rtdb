//! One admitted writer head covers every predecessor, page and closure lookup.
use rtdb_value::error::public;
use super::{CutOpening, HostedDatabase, TypedCut, cut_frame, interrupted};
use crate::read_progress::read_past_erase;
use rtdb_adapter_feeds::{read::ReadAdmission, read_capture::CapturedHead, read_files::DatabaseFiles};
use std::collections::BTreeSet;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use tokio_util::sync::CancellationToken;
use rtdb_frame_evidence::stored_frame::StoredFrame;
use rtdb_history::archive::{Digest, Refusal};
use rtdb_read::{filter::Keyset, query::{Answer, Query}, read::{Read, TypedAnswer}};
use rtdb_history::replication::{observation::{Capture, Captured, ClosureBasis, HostedCapture, Population, Request}, Frontier};
use rtdb_schema::model::{KEY_PREFIX, Row, TableDef, TableName};
use rtdb_query::sections::read::ReadReport;
use {rtdb_storage_encoding::coord::TimedCut as Cut, rtdb_value::error::{Anomaly, BusyKind, ForbiddenKind, IncorrectKind, Kind, Result}, rtdb_domain::scope::ScopeFilter};
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod observations_step;

struct ObservationCapture<'a> {
    db: &'a HostedDatabase,
    head: &'a CapturedHead,
    files: &'a DatabaseFiles,
    admission: &'a ReadAdmission,
    report: &'a ReadReport,
    frontier: Frontier,
    pages: AtomicUsize,
}

type Observed<T> = std::result::Result<T, Refusal>;

impl ObservationCapture<'_> {
    async fn page(&self, position: u64, query: Query, scope: &ScopeFilter) -> Observed<TypedAnswer> {
        if !observations_step::page_is_free(self.pages.fetch_add(1, Ordering::Relaxed)) { return Err(Refusal::TooLarge); }
        let cut = self.stamp(position).await?;
        let options = rtdb_adapter_feeds::feeds::TypedReadOptions { max_page_bytes: Some(2 << 20), ..Default::default() };
        let rows = self.db.execute_typed_read_queries(
            self.head, self.files, &[query], cut, scope, false, options, self.report,
        ).await.map_err(|_| Refusal::InvalidHistory)?;
        if !observations_step::answers_once(rows.cut == cut, rows.answers.len()) { return Err(Refusal::InvalidHistory); }
        let answer = rows.answers.into_iter().next().ok_or(Refusal::InvalidHistory)?;
        let by_place = answer.visibility_column.as_deref().map(|column| column == KEY_PREFIX);
        if !observations_step::shows_places(by_place, answer.def.partition_by.is_some()) {
            return Err(Refusal::InvalidHistory);
        }
        Ok(answer)
    }
}

impl Capture for ObservationCapture<'_> {
    type Cursor = Keyset;

    fn frontier(&self) -> Frontier { self.frontier }

    fn closure_revision(&self) -> Digest {
        let masks = self.head.state().snapshot().lineage_erasures();
        Sha256::new_with_prefix(b"rtdb/transition/closure/v2\0")
            .chain_update(self.frontier.writer).chain_update(masks.closure_revision()).finalize().into()
    }

    fn closure_coverage(&self, basis: &ClosureBasis) -> Digest {
        let masks = self.head.state().snapshot().lineage_erasures();
        Sha256::new_with_prefix(b"rtdb/transition/selection/v1\0")
            .chain_update(self.frontier.writer).chain_update(masks.closure_coverage(basis.scope())).finalize().into()
    }

    fn closed(&self, dependencies: &BTreeSet<Digest>) -> Observed<BTreeSet<Digest>> {
        use rtdb_erase_ledger::erase_ledger::closes_one;
        let masks = self.head.state().snapshot().lineage_erasures();
        let mut closed = BTreeSet::new();
        // Retired masks may require an asynchronous page fetch. Refuse until
        // coverage is known, even if the in-memory set is empty.
        let mut pending = false;
        for unit in dependencies {
            match closes_one(masks, None, [*unit]) {
                Ok(true) => { closed.insert(*unit); }
                Ok(false) => {}
                // Ask every page on this pass. An incomplete set can
                // neither authorize delivery nor establish collection.
                Err(_) => pending = true,
            }
        }
        if pending { return Err(Refusal::ClosurePending); }
        Ok(closed)
    }

    async fn ancestry(&self, position: u64) -> Observed<Option<Digest>> {
        self.admission.require_cut(position).map_err(|_| Refusal::OutsideArchive)?;
        let opening = self.db.handle.read_cut_opening(position).await.map_err(|_| Refusal::OutsideArchive)?;
        let Some(CutOpening::Frame(packet)) = opening else { return Err(Refusal::OutsideArchive) };
        let (_, frame) = cut_frame(&packet, position).map_err(|_| Refusal::OutsideArchive)?;
        let header = StoredFrame::decode(&frame.body).map_err(|_| Refusal::OutsideArchive)?.opening.header;
        if header.requires_extension() { return Err(Refusal::OutsideArchive); }
        Ok(Some(header.digest()))
    }

    async fn stamp(&self, position: u64) -> Observed<Cut> {
        self.admission.require_cut(position).map_err(|_| Refusal::OutsideArchive)?;
        let cut = rtdb_adapter_feeds::ordered_reads::adapter_read_cut(self.head, self.files, Some(position))
            .await.map_err(|_| Refusal::OutsideArchive)?;
        if !observations_step::stamps(cut.basis.position(), position, cut.basis.database_id() == self.frontier.database) {
            return Err(Refusal::InvalidHistory);
        }
        Ok(cut)
    }

    async fn describe(&self, table: &TableName, position: u64) -> Observed<TableDef> {
        let request = Read::Describe { table: table.clone() };
        let answer = self.page(position, request.into(), &ScopeFilter::Database).await?;
        if !matches!(answer.answer, Answer::Described(_)) { return Err(Refusal::InvalidHistory); }
        Ok((*answer.def).clone())
    }

    async fn rows(&self, position: u64, population: Population<'_, Keyset>)
        -> Observed<(Vec<Row>, Option<Keyset>)> {
        let query = rtdb_adapter_feeds::read::population_page(population);
        let answer = self.page(position, query, &ScopeFilter::Database).await?;
        let Answer::Rows { rows, resume } = answer.answer else { return Err(Refusal::InvalidHistory) };
        Ok((rows.into_iter().map(|(row, _)| row).collect(), resume))
    }
}

/// The refusal of an observation. Only evidence that this cut no longer has may be there at a later one.
fn refused(reason: Refusal) -> Anomaly {
    match reason {
        Refusal::ClosurePending => Anomaly::from_code(public::ERASURE_BEHIND.code(),
            "Older erasure pages are pending"),
        Refusal::TooLarge => Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(),
            "Transition observation exceeds its budget"),
        Refusal::OutsideArchive => Anomaly::from_code(rtdb_writer::errors::SEAL_UNAVAILABLE,
            "Transition evidence unavailable at this cut"),
        _ => Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
            "Invalid transition observation"),
    }
}

#[test]
fn budget_refusal_is_distinct_from_invalid_history() {
    assert!(refused(Refusal::ClosurePending).has_detail(public::ERASURE_BEHIND));
    assert_ne!(refused(Refusal::ClosurePending).code, refused(Refusal::OutsideArchive).code);
    assert!(matches!(refused(Refusal::TooLarge).kind, Kind::Busy(BusyKind::ResourceExhausted)));
    assert!(matches!(refused(Refusal::InvalidHistory).kind, Kind::Incorrect(IncorrectKind::Invalid)));
}

impl HostedDatabase {
    /// Private custody only. The caller must additionally admit Export for
    /// this exact birth and retain delivery authority through serialization.
    pub async fn observe_transitions(
        &self, request: &Request, scope: &ScopeFilter, cancellation: &CancellationToken,
    ) -> Result<crate::delivery::cleared::Answer<HostedCapture>> {
        let denied = || Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "Transition export requires an unrestricted database birth");
        let bound = self.capability_scope();
        if !observations_step::may_export(*scope == ScopeFilter::Database, bound.map(|(_, key)| key.len())) {
            return Err(denied());
        }
        let (pool, birth) = bound.ok_or_else(denied)?;
        let mut hash = Sha256::new_with_prefix(b"rtdb/transition/hosted/v1\0");
        hash.update(self.database_id());
        hash.update((pool.len() as u64).to_be_bytes());
        hash.update(pool.as_bytes());
        hash.update(birth);
        let writer: Digest = hash.finalize().into();
        let incarnation = observations_step::incarnation_of(&writer);
        let report = &ReadReport::default();
        cancellation.run_until_cancelled(read_past_erase(Some(report), || async {
            let (admission, captured) = self.admit_cut(TypedCut::Head).await?;
            let admission = &admission;
            let (value, delivery) = self.handle.protected_answer(admission,
                captured, None, |head, read_ctx| async move {
                    let files = self.storage.with_read_context(&read_ctx);
                    let frontier = Frontier {
                        database: self.database_id(), writer, incarnation: Some(incarnation),
                        head: head.cut().basis.position(),
                        floor: observations_step::frontier_floor(head.floor_version().0, admission.floor_in_force()),
                    };
                    let db = ObservationCapture {
                        db: self, head: &head, files: &files, admission, report, frontier, pages: AtomicUsize::new(0),
                    };
                    let observation = request.clone().execute(&db, 256 << 10, 64).await.map_err(refused)?;
                    Ok(HostedCapture {
                        writer, incarnation,
                        closure_revision: db.closure_revision(),
                        capture: Captured { head: head.cut(), observation },
                    })
                }).await?;
            Ok(crate::delivery::cleared::Answer::captured(value, delivery))
        })).await.ok_or_else(interrupted)?
    }
}
