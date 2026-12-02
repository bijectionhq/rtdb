use std::{collections::BTreeMap, sync::Arc, time::Duration};

use rtdb_lineage::SignedApplicationCut;
use rtdb_storage::{IoRegion, ObjectKey};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde_json::Value;

use crate::multi::activation::recovery::{PreparedMove, ReservedDelta, SourceAdmission};

use super::{
    ActivationAuthority, ActivationScope, ApplicationStream, Candidate, DESTINATION_GENERATION, FileKms,
    Generation, PreparedBackupFiles, SalvageSource, Stage, SystemClock, Clock, phase,
    read_pinned_replay_base, root_stream, stage_journal_error, stage_source,
};
use super::prestage::{PreparedBase, open_prepared_base};

pub(super) fn delta_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/recovery-delta-unavailable",
        "The final journal delta does not fit the prepared replay budget. Refresh the verified watermark and retry")
}

impl Stage {
    pub(in crate::multi::portable_backup) async fn run_reserve_delta(self) -> Result<Value> {
        let authority = ActivationAuthority::for_bound_cell_operator(&self.destination.journal).await?;
        phase(self.operation.operation_id, "reserve_prepared_delta", self.reserve_delta(&authority)).await
    }

    pub(in crate::multi::portable_backup) async fn reserve_delta(&self, authority: &ActivationAuthority) -> Result<Value> {
        let candidate = Candidate::load(authority, &self.destination.name, self.operation).await?;
        let prepared = candidate.prepared_move.as_ref().ok_or_else(delta_unavailable)?;
        let admission = self.resolve_delta(authority, &candidate, prepared, false).await?;
        if admission == SourceAdmission::Refreshing { return Err(delta_unavailable()); }
        Ok(serde_json::json!({"watermark": prepared.watermark.cut, "budget": prepared.budget, "admission": admission}))
    }

    pub(in crate::multi::portable_backup) async fn resume_delta(
        &self, authority: &ActivationAuthority, watermark: SignedApplicationCut,
    ) -> Result<()> {
        let name = &self.destination.name;
        let candidate = Candidate::load(authority, name, self.operation).await?;
        let prepared = candidate.prepared_move.as_ref().ok_or_else(delta_unavailable)?;
        if prepared.watermark.cut != watermark || candidate.grants_closed { return Ok(()); }
        if prepared.funding_cancellation_pending() {
            let journal = root_stream::connect_journal(&self.source.journal)?;
            authority.finish_funded_delta_resume(name, self.operation, &journal).await?;
            return Ok(());
        }
        match self.resolve_delta(authority, &candidate, prepared, true).await? {
            SourceAdmission::Reserved(_) => {
                tracing::info!(target: "rtdb::recovery", operation_id = %self.operation.operation_id,
                    "Prepared delta reservation ready to freeze");
                authority.freeze_recovery(name, self.operation).await.map(drop)
            }
            SourceAdmission::Refreshing => self.clone().refresh_delta(authority, watermark).await,
            SourceAdmission::Checking { .. } => unreachable!("a completed check decides the source admission"),
        }
    }

    async fn resolve_delta(
        &self, authority: &ActivationAuthority, candidate: &Candidate, prepared: &PreparedMove, queued: bool,
    ) -> Result<SourceAdmission> {
        let name = &self.destination.name;
        let watermark = &prepared.watermark;
        if prepared.funding_resume_pending() {
            let journal = root_stream::connect_journal(&self.source.journal)?;
            authority.finish_funded_delta_resume(name, self.operation, &journal).await?;
            return Ok(SourceAdmission::Refreshing);
        }
        let mut admission = prepared.admission.as_ref().filter(|admission| queued || **admission != SourceAdmission::Refreshing).cloned();
        if queued && admission.is_none() {
            admission = Some(authority.begin_delta_reservation(name, self.operation, watermark, false).await?);
        }
        if let Some(resolved @ (SourceAdmission::Reserved(_) | SourceAdmission::Refreshing)) = admission {
            return Ok(resolved);
        }
        let io = IoRegion::new();
        let attempted = async {
            let (source, floor) = authority.hosted_recovery_source(name, self.operation, self.source.cell, &self.source.journal.anchor).await?;
            let journal = root_stream::connect_journal(&self.source.journal)?;
            let application = ApplicationStream { stream: source.stream, anchor: journal.anchor() };
            let root = ObjectKey::new("multi")?;
            let remotes = BTreeMap::new();
            let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?;
            let uploads = inventory.staging_uploads(authority.identity(), candidate.incarnation)?;
            let keys = Arc::new(FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?);
            let store = self.destination.objects.open(&root, &remotes, io.clone()).await?;
            let source_objects = self.source.objects.open(&root, &remotes, io.clone()).await?;
            let source = SalvageSource {
                journal: &journal, stream: application.stream, database: self.operation.predecessor.incarnation,
                activation_scope: Some(ActivationScope::for_cell(authority.identity(), name, Some(self.source.cell))?),
                kms: Arc::new(FileKms::open(&self.source_key_vault, || SystemClock.now().0)?),
                store: source_objects.as_ref(),
            };
            let files = PreparedBackupFiles {
                store: &store, keys,
                generation: Generation { database: candidate.incarnation, number: DESTINATION_GENERATION },
                checkpoints: None,
            };
            let binding = candidate.replay_binding()?;
            let bundle = read_pinned_replay_base(&uploads, &watermark.version, watermark.bytes).await?;
            let (PreparedBase { prefix, attachments }, image) = open_prepared_base(&bundle, &files, binding).await?;
            let attachments = attachments.as_ref().ok_or_else(stage_source)?;
            if prefix.cut != watermark.cut || prefix.floor != floor { return Err(stage_source()); }
            prefix.require_version(candidate.incarnation, store.as_ref(), None).await?;
            let metadata = prefix.metadata()?;
            let replay = async |cut| {
                files.replay_bounded_tail(binding, image, &source, cut, &metadata, Some(prepared.budget), Some(attachments)).await
            };

            let observed = if admission.is_none() {
                let view = journal.retained_prefix(application.stream).await.map_err(stage_journal_error)?;
                if view.head.0.saturating_sub(watermark.cut.through.0) > prepared.budget.records {
                    return Err(delta_unavailable());
                }
                let cut = journal.cut(application.stream, view.head).await.map_err(stage_journal_error)?;
                let cut = SignedApplicationCut::verify(&cut, application)?;
                let replayed = replay(cut).await?.ok_or_else(delta_unavailable)?;
                authority.queue_delta_reservation(name, self.operation, watermark.cut).await?;
                admission = Some(authority.begin_delta_reservation(name, self.operation, watermark, true).await?);
                Some((cut, view.floor, replayed))
            } else {
                None
            };
            let Some(SourceAdmission::Checking { attempt, .. }) = admission else { return Ok(None); };
            tracing::info!(target: "rtdb::recovery", operation_id = %self.operation.operation_id, "Prepared delta admission paused");
            let cut = authority.fence_delta_admission(name, self.operation, attempt, &journal).await?;
            let view = journal.retained_prefix(application.stream).await.map_err(stage_journal_error)?;
            if view.head != cut.through { return Err(delta_unavailable()); }
            let (package, verified, usage) = match observed {
                Some((checked, floor, replayed)) if checked == cut && floor == view.floor => replayed,
                _ => replay(cut).await?.ok_or_else(delta_unavailable)?,
            };
            let package = match authority.portable_page_history(name, self.operation.predecessor).await? {
                Some(history) => self.capture_page_keys(
                    files.keys.as_ref(), candidate.incarnation, verified.into_backup().source_basis().position(), history,
                ).await?.encode(package.into_bytes())?,
                None => bytes::Bytes::from(package.into_bytes()),
            };
            let archive_bytes = package.len();
            let archive = phase(self.operation.operation_id, "persist_reserved_tail", async {
                let archive = uploads.reserve_source_archive(package.clone()).await?;
                if uploads.read_reserved_archive(&archive, archive_bytes).await? != package { return Err(stage_source()); }
                Ok(archive)
            }).await?;
            Ok(Some(ReservedDelta { cut, floor: view.floor, usage, archive, archive_bytes }))
        };
        let measured = tokio::time::timeout(Duration::from_secs(30), attempted).await.unwrap_or_else(|_| {
            Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/recovery-delta-timeout", "The prepared delta check timed out"))
        });
        let result = if let Some(SourceAdmission::Checking { attempt, .. }) = admission {
            let (reservation, error) = match measured {
                Ok(reservation) => (reservation, None),
                Err(error) => (None, Some(error)),
            };
            match authority.finish_delta_reservation(name, self.operation, watermark, attempt, reservation).await {
                Ok(SourceAdmission::Checking { .. }) => async {
                    let journal = root_stream::connect_journal(&self.source.journal)?;
                    authority.finish_funded_delta_resume(name, self.operation, &journal).await?;
                    if queued { Ok(SourceAdmission::Refreshing) } else { Err(error.unwrap_or_else(delta_unavailable)) }
                }.await,
                Ok(SourceAdmission::Refreshing) if !queued => Err(error.unwrap_or_else(delta_unavailable)),
                result => result,
            }
        } else {
            measured.and_then(|_| admission.ok_or_else(delta_unavailable))
        };
        io.close_and_wait().await;
        result
    }
}
