//! Binding points of one settled family member, under the ordinary answer lease.

#[path = "family_member_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_member_step;
use family_member_step as step;

use std::sync::Arc;

use rtdb_log::DatabaseLog;
use rtdb_typed_model::erase::binding::{self, BindingRef, DescendantBindingProbe};
use {rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Result}}, rtdb_domain::scope::{DecisionScope, ProtectedRowUnreadable}};
use tokio_util::sync::CancellationToken;

use crate::{delivery::adapter::AdapterReadDelivery, DatabaseHandle, serving::HostedDatabase};
use rtdb_adapter_feeds::scope_filter::scope_column_at_cut;

/// How this request reached the member. A dormant read has already opened its checked,
/// read-only head without installing a seat.
#[derive(Clone, Copy)]
pub enum MemberRead {
    Writer,
    Dormant,
}

/// The member's pool-scoped durable history, available even when it has no writer.
pub struct MemberHistory {
    log: DatabaseLog,
}

impl MemberHistory {
    pub fn new(log: DatabaseLog) -> Self {
        Self { log }
    }
}

/// Receiving authority for the signed Write delegation and its ordered binding keys.
#[async_trait::async_trait]
pub trait FamilyPointGrant: Sync {
    async fn check_write(&self, ordinal: usize, binding: &BindingRef) -> Result<()>;
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        rtdb_writer::errors::INCOMPLETE,
        "The family member has no settled coverage at its head",
    )
}

fn validate_probe(
    history: &MemberHistory, member: DatabaseId, visibility: &DecisionScope, bindings: &[BindingRef],
) -> Result<()> {
    let member = u128::from_be_bytes(member.0);
    let database = u128::from_be_bytes(*history.log.database().as_bytes());
    if !step::probe_ready(step::same_member(database, member), bindings.len()) {
        return Err(ProtectedRowUnreadable.into());
    }
    for binding in bindings {
        let descendant = binding.intent.descendant().map(|id| u128::from_be_bytes(id.0));
        if !step::binding_allowed(descendant, member, visibility.admits_write_label(&binding.place)) {
            return Err(ProtectedRowUnreadable.into());
        }
    }
    Ok(())
}

fn check_probe_table(head: &rtdb_adapter_feeds::read_capture::CapturedHead) -> Result<()> {
    let table = binding::table().table_ref();
    let place_label = head.state().meta.table(&table).map(|_| {
        scope_column_at_cut(head, &table, head.cut().basis)
            .is_some_and(|column| column.column == rtdb_typed_model::model::PLACE)
    });
    if !step::table_allowed(place_label) {
        return Err(ProtectedRowUnreadable.into());
    }
    Ok(())
}

async fn check_probe_grants(grant: &dyn FamilyPointGrant, bindings: &[BindingRef]) -> Result<()> {
    for (ordinal, binding) in bindings.iter().enumerate() {
        grant.check_write(ordinal, binding).await?;
    }
    Ok(())
}

impl HostedDatabase {
    /// Reads the member's binding points under one captured answer lease.
    pub async fn descendant_binding_probe(
        &self, source: MemberRead, history: &MemberHistory, grant: &dyn FamilyPointGrant,
        visibility: &DecisionScope, bindings: &[BindingRef], cancellation: &CancellationToken,
    ) -> Result<(Vec<DescendantBindingProbe>, Arc<dyn AdapterReadDelivery>)> {
        let member = DatabaseId(self.database_id());
        validate_probe(history, member, visibility, bindings)?;
        cancellation.run_until_cancelled(async {
            let handle = &self.handle;
            if matches!(source, MemberRead::Writer) {
                handle.confirm_linearizable().await?;
            }
            let site = handle.writes.erase_site().await?;
            let birth = rtdb_lineage::lineage::lineage(&site.store, site.database).await?
                .born_of.ok_or_else(incomplete)?;
            let birth = Version(birth.source_through);
            let head = match source {
                MemberRead::Writer => handle.linearizable_head().await?.into_head(),
                MemberRead::Dormant => DatabaseHandle::replayed(&handle.writes).await?,
            };
            let admission = handle.admit_replica_read(&head, None).await?;
            let at = head.cut().basis.version();
            admission.require_cut(at.0)?;
            let admission = &admission;
            let (probes, delivery) = handle.protected_answer(
                Arc::clone(&self.memory), admission, head, None, None,
                |head, ctx| async move {
                    let storage = self.storage.with_read_context(&ctx);
                    let fold = head.state();
                    check_probe_table(&head)?;
                    let form = admission.family_closure().applied_ledger_mark(member.0);
                    let basis = form.0.into_iter().filter_map(|(issuer, mark)| {
                        // Only the member's own ledger shares the ceiling's version space.
                        step::applied_version(issuer == member.0, mark, at.0)
                            .map(|version| (DatabaseId(issuer), Version(version)))
                    }).collect();
                    check_probe_grants(grant, bindings).await?;
                    let mut reads = rtdb_catalog::Admission::read(&self.memory)?;
                    rtdb_tx::transact::probe_single_log_descendant_bindings(
                        fold, storage.engine_files(), &mut reads, visibility, bindings, birth, &basis,
                    ).await
                },
            ).await?;
            Ok((probes, delivery as Arc<dyn AdapterReadDelivery>))
        }).await.ok_or_else(|| Anomaly::from_code(crate::errors::REQUEST_CANCELLED, "The request was cancelled"))?
    }
}
