//! Binding pages over one settled family member, under the ordinary answer lease.

use std::{num::NonZeroU32, sync::Arc};

use rtdb_log::DatabaseLog;
use rtdb_typed::{
    erase::binding::{self, BindingRef, DescendantBindingProbe, SubjectHit, SubjectScan, require_subject_routes},
    filter::Predicate,
    read::SubjectCandidatePosition,
};
use rtdb_value::{
    coord::{Cut, DatabaseId, TimedCut, Version},
    error::{Anomaly, Result},
    hash::Digest,
    labels::{DecisionVisibility, ProtectedRowUnreadable, ReaderScope},
    timestamp::Timestamp,
};
use tokio_util::sync::CancellationToken;

use crate::{
    feeds::{AdapterReadDelivery, family_subject_rows},
    read_capture::CapturedHead,
    serving::HostedDatabase,
    visibility::visibility_at_cut,
};

/// How this request reached the member. A dormant read has already opened its checked,
/// read-only head without installing a seat.
#[derive(Clone, Copy)]
pub enum MemberRead {
    Writer,
    Dormant,
}

#[derive(Clone, Debug, Default)]
pub struct MemberSubjectPosition {
    pub table: u32,
    pub part: u32,
    pub after: Option<SubjectCandidatePosition>,
}

pub enum MemberSubjectWork {
    Intake,
    Scan { ceiling: u64, position: MemberSubjectPosition, rows: NonZeroU32 },
}

#[derive(Default)]
pub struct MemberSubjectPage {
    pub ceiling: u64,
    pub hits: Vec<SubjectHit>,
    pub next: Option<MemberSubjectPosition>,
    pub custody_edep: Option<u64>,
    pub rows_scanned: u32,
}

/// The member's pool-scoped durable history, available even when it has no writer.
pub struct FamilySubjectHistory {
    log: DatabaseLog,
}

impl FamilySubjectHistory {
    pub fn new(log: DatabaseLog) -> Self {
        Self { log }
    }
}

/// A grant already bound to this member and logical request by the receiving service.
#[async_trait::async_trait]
pub trait FamilySubjectGrant: Sync {
    fn reader_scope(&self) -> ReaderScope;
    fn mark_principal(&self) -> Option<Digest>;

    /// Check the delegated grant's lifetime and current member audience, tenant and pool.
    async fn check(&self) -> Result<()>;
}

/// Receiving authority for the signed Write delegation and its ordered binding keys.
#[async_trait::async_trait]
pub trait FamilyPointGrant: Sync {
    fn mark_principal(&self) -> Digest;

    async fn check_write(&self, ordinal: usize, binding: &BindingRef) -> Result<()>;
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        rtdb_writer::errors::INCOMPLETE,
        "The family member has no settled coverage at its intake ceiling",
    )
}

impl HostedDatabase {
    /// Reads the member's binding points under one captured answer lease.
    pub async fn descendant_binding_probe(
        &self, source: MemberRead, history: &FamilySubjectHistory, grant: &dyn FamilyPointGrant,
        visibility: &DecisionVisibility, bindings: &[BindingRef], cancellation: &CancellationToken,
    ) -> Result<(Vec<DescendantBindingProbe>, Arc<dyn AdapterReadDelivery>)> {
        let member = DatabaseId(self.database_id());
        if *history.log.database().as_bytes() != member.0
            || bindings.is_empty()
            || bindings.iter().any(|binding| {
                binding.intent.descendant() != Some(member) || !visibility.admits_write_label(&binding.place)
            })
        {
            return Err(ProtectedRowUnreadable.into());
        }
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let handle = &self.handle;
                if matches!(source, MemberRead::Writer) {
                    handle.confirm_linearizable().await?;
                }
                let site = handle.writes.erase_site().await?;
                let birth = rtdb_unit_store::crypt::lineage::lineage(&site.store, site.database).await?
                    .born_of.ok_or_else(incomplete)?;
                let birth = Version(birth.source_through);
                let admission = handle.admit_replica_read(None).await?;
                let head = match source {
                    MemberRead::Writer => handle.linearizable_head().await?,
                    MemberRead::Dormant => CapturedHead::from(handle.writes.replayed_head().await?.1),
                };
                let at = head.cut().basis.version();
                admission.require_cut(at.0)?;
                let admission = &admission;
                let (probes, delivery) = handle.protected_answer(
                    Arc::clone(&self.memory), admission, std::future::ready(Ok(head)), None, None,
                    |head, ctx| async move {
                        let storage = self.storage.with_read_context(&ctx);
                        let fold = head.fold();
                        let table = binding::table().table_ref();
                        if fold.meta.table(&table).is_some()
                            && visibility_at_cut(&head, &table, head.cut().basis)
                                .is_none_or(|column| column.column != rtdb_typed::model::PLACE)
                        {
                            return Err(ProtectedRowUnreadable.into());
                        }
                        let form = admission.family_closure().applied_ledger_mark(member.0);
                        let basis = form.0.into_iter().filter_map(|(issuer, mark)| {
                            // Only the member's own ledger shares the ceiling's version space.
                            mark.map(|mark| (DatabaseId(issuer), Version(if issuer == member.0 { mark.min(at.0) } else { mark })))
                        }).collect();
                        for (ordinal, binding) in bindings.iter().enumerate() {
                            grant.check_write(ordinal, binding).await?;
                        }
                        let mut reads = rtdb_fold_persisted::catalog::Admission::read(&self.memory)?;
                        rtdb_tx::transact::probe_single_log_descendant_bindings(
                            fold, storage.engine_files(), &mut reads, visibility, bindings, birth, &basis,
                        ).await
                    },
                ).await?;
                Ok((probes, delivery as Arc<dyn AdapterReadDelivery>))
            }).await.ok_or_else(|| Anomaly::from_code(crate::errors::REQUEST_CANCELLED, "The request was cancelled"))?
        }).await
    }

    /// Reads the member's settled history with issuance bounded by the intake position.
    pub async fn family_subject_page(
        &self,
        source: MemberRead,
        history: &FamilySubjectHistory,
        grant: &dyn FamilySubjectGrant,
        routes: &Predicate,
        subject: Digest,
        work: MemberSubjectWork,
        limit: u32,
        cancellation: &CancellationToken,
    ) -> Result<(MemberSubjectPage, Arc<dyn AdapterReadDelivery>)> {
        self.serve(async {
            cancellation
                .run_until_cancelled(async {
                    if *history.log.database().as_bytes() != self.database_id() {
                        return Err(ProtectedRowUnreadable.into());
                    }
                    let ceiling = match &work {
                        MemberSubjectWork::Intake => None,
                        MemberSubjectWork::Scan { ceiling, .. } => Some(*ceiling),
                    };
                    grant.check().await?;
                    let handle = &self.handle;
                    let admission = handle.admit_replica_read(ceiling).await?;
                    let head = match source {
                        MemberRead::Writer => {
                            handle.confirm_linearizable().await?;
                            handle.linearizable_head().await?
                        }
                        MemberRead::Dormant => {
                            CapturedHead::from(handle.writes.replayed_head().await?.1)
                        }
                    };
                    let ceiling = ceiling.unwrap_or(head.cut().basis.position());
                    let scope = grant.reader_scope();
                    let admission = &admission;
                    let (page, delivery) = handle
                        .protected_answer(
                            Arc::clone(&self.memory),
                            admission,
                            std::future::ready(Ok(head)),
                            None,
                            None,
                            |head, ctx| async move {
                                let storage = self.storage.with_read_context(&ctx);
                                let current = head.cut();
                                if ceiling > current.basis.position() { return Err(incomplete()); }
                                admission.require_cut(ceiling)?;
                                head.fold().meta.check_retained_version(Version(ceiling))?;
                                head.check_not_undone(ceiling)?;
                                let cut = if ceiling != current.basis.position() {
                                    let time = storage
                                        .recorded_time(&head, ceiling)
                                        .await?
                                        .unwrap_or(Timestamp::MIN);
                                    if time < head.history_floor() {
                                        return Err(Anomaly::from_code(
                                            rtdb_writer::errors::CUT_RETIRED,
                                            "The member cut is below its retained history",
                                        )
                                        .with_context("position", ceiling.into()));
                                    }
                                    TimedCut {
                                        basis: Cut::new(current.basis.database_id(), ceiling),
                                        system_time: time,
                                    }
                                } else {
                                    current
                                };
                                let tables = [binding::table(), binding::attachment_table()];
                                let mut readable = [false; 2];
                                for (index, name) in tables.iter().enumerate() {
                                    let table = name.table_ref();
                                    let exists = |basis: Cut| {
                                        head.fold().meta.definition_at_version(&table, basis.version())
                                            .is_some_and(|definition| !definition.dropped)
                                    };
                                    for basis in [current.basis, cut.basis] {
                                        if index != 0 && !exists(basis) { continue; }
                                        let label = visibility_at_cut(&head, &table, basis)
                                            .map(|column| column.column.as_str());
                                        if exists(basis) && label != Some(rtdb_typed::model::PLACE) {
                                            return Err(ProtectedRowUnreadable.into());
                                        }
                                        require_subject_routes(&scope, label, &routes.places, &routes.families)?;
                                    }
                                    readable[index] = exists(cut.basis);
                                }
                                let evidence = head.owner_read_evidence();
                                let custody_edep = evidence.edep_at(cut.basis.version())?;
                                let mut result = MemberSubjectPage { ceiling, custody_edep, ..Default::default() };
                                let MemberSubjectWork::Scan { position, rows, .. } = work else { return Ok(result) };
                                let start = position.table as usize;
                                if start >= tables.len() { return Err(incomplete()); }
                                for index in start..tables.len() {
                                    if !readable[index] { continue; }
                                    let (part, after) = if index == start {
                                        (position.part, position.after.clone())
                                    } else {
                                        (0, None)
                                    };
                                    let scan = SubjectScan::for_table(
                                        tables[index].clone(),
                                        routes.places.clone(),
                                        routes.families.clone(),
                                        subject,
                                        Version(ceiling),
                                    ).ok_or_else(|| {
                                        Anomaly::from_code(
                                            rtdb_typed::errors::INVALID_PREDICATE,
                                            "Invalid family binding selection",
                                        )
                                    })?;
                                    let query = scan.page(limit, None);
                                    if part != 0 { return Err(incomplete()); }
                                    let page = family_subject_rows(
                                        &head, &head, &storage, cut, &scope, query, None, after, rows,
                                    ).await?;
                                    result.hits = page.hits;
                                    result.rows_scanned = page.rows_scanned;
                                    result.custody_edep = result.custody_edep.max(page.custody_edep);
                                    let table = index as u32;
                                    result.next = if page.next.is_some() {
                                        Some(MemberSubjectPosition { table, part, after: page.next })
                                    } else if index == 0 && readable[1] {
                                        Some(MemberSubjectPosition { table: 1, part: 0, after: None })
                                    } else {
                                        None
                                    };
                                    break;
                                }
                                Ok(result)
                            },
                        )
                        .await?;
                    Ok((page, delivery as Arc<dyn AdapterReadDelivery>))
                })
                .await
                .ok_or_else(|| {
                    Anomaly::from_code(
                        crate::errors::REQUEST_CANCELLED,
                        "The request was cancelled",
                    )
                })?
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use super::*;
    use rtdb_value::labels::LabelScope;

    #[test]
    fn protected_member_routes_refuse_instead_of_filtering_out_units() {
        let routes = BTreeSet::from([b"descendant".to_vec()]);
        let scope = |label: &[u8]| {
            ReaderScope::scoped(LabelScope {
                read: BTreeSet::from([label.to_vec()]),
                write: BTreeSet::new(),
            })
        };
        assert!(
            require_subject_routes(
                &scope(b"descendant"),
                Some("_place"),
                &routes,
                &BTreeSet::new()
            )
            .is_ok()
        );
        assert!(
            require_subject_routes(&scope(b"root"), Some("_place"), &routes, &BTreeSet::new()).is_err()
        );
        assert!(
            require_subject_routes(
                &scope(b"descendant"),
                Some("_place"),
                &BTreeSet::new(),
                &routes
            )
            .is_err()
        );
        assert!(
            require_subject_routes(
                &scope(b"descendant"),
                Some("other"),
                &routes,
                &BTreeSet::new()
            )
            .is_err()
        );
    }
}
