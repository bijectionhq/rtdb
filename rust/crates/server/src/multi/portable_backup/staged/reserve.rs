use std::{collections::BTreeMap, sync::Arc};

use rtdb_lineage::SignedApplicationCut;
use rtdb_storage::{IoRegion, ObjectKey};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde_json::Value;

use crate::multi::activation::recovery::SourceAdmission;

use super::{
    ActivationAuthority, ActivationScope, ApplicationStream, Candidate, DESTINATION_GENERATION, FileKms,
    Generation, PreparedBackupFiles, SalvageSource, Stage, SystemClock, Clock, phase,
    read_pinned_replay_base, root_stream, stage_journal_error, stage_source,
};
use super::prestage::open_prepared_base;

pub(super) fn delta_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/recovery-delta-unavailable",
        "The final journal delta does not fit the prepared replay budget. Refresh the verified watermark and retry")
}

impl Stage {
    pub(in crate::multi::portable_backup) async fn run_reserve_delta(self) -> Result<Value> {
        let authority = ActivationAuthority::for_bound_cell_operator(&self.destination.journal).await?;
        phase(self.operation.operation_id, "reserve_prepared_delta", self.reserve_delta(&authority)).await
    }

    pub(super) async fn reserve_delta(&self, authority: &ActivationAuthority) -> Result<Value> {
        let name = &self.destination.name;
        let candidate = Candidate::load(authority, name, self.operation).await?;
        let prepared = candidate.prepared_move.as_ref().ok_or_else(delta_unavailable)?;
        if let Some(admission @ SourceAdmission::Reserved { .. }) = prepared.admission {
            return Ok(serde_json::json!({"watermark": prepared.watermark.cut, "budget": prepared.budget, "admission": admission}));
        }
        let (source, floor) = authority.hosted_recovery_source(name, self.operation, self.source.cell, &self.source.journal.anchor).await?;
        let journal = root_stream::connect_journal(&self.source.journal)?;
        let application = ApplicationStream { stream: source.stream, anchor: journal.anchor() };
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?;
        let uploads = inventory.staging_uploads(authority.identity(), candidate.incarnation)?;
        let io = IoRegion::new();
        let result = async {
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
            let watermark = &prepared.watermark;
            let bundle = read_pinned_replay_base(&uploads, &watermark.version, watermark.bytes).await?;
            let (prefix, image) = open_prepared_base(&bundle, &files, binding).await?;
            if prefix.cut != watermark.cut || prefix.floor != floor { return Err(stage_source()); }
            prefix.require_version(candidate.incarnation, store.as_ref(), None).await?;
            let metadata = prefix.metadata()?;
            let measure = async |cut| {
                Ok::<_, Anomaly>(files.replay_bounded_tail(binding, image, &source, cut, &metadata, Some(prepared.budget))
                    .await?.map(|(_, _, usage)| usage))
            };

            let mut observed = None;
            if prepared.admission.is_none() {
                let view = journal.retained_prefix(application.stream).await.map_err(stage_journal_error)?;
                if view.head.0.saturating_sub(watermark.cut.through.0) > prepared.budget.records {
                    return Err(delta_unavailable());
                }
                let cut = journal.cut(application.stream, view.head).await.map_err(stage_journal_error)?;
                let cut = SignedApplicationCut::verify(&cut, application)?;
                let usage = measure(cut).await?.ok_or_else(delta_unavailable)?;
                observed = Some((cut, view.floor, usage));
            }
            let admission = authority.begin_delta_reservation(name, self.operation, watermark).await?;
            let SourceAdmission::Checking(attempt) = admission else {
                return Ok(serde_json::json!({"watermark": watermark.cut, "budget": prepared.budget, "admission": admission}));
            };
            let reservation = async {
                let cut = authority.fence_delta_admission(name, self.operation, attempt, &journal).await?;
                let view = journal.retained_prefix(application.stream).await.map_err(stage_journal_error)?;
                if view.head != cut.through { return Err(delta_unavailable()); }
                let usage = match observed {
                    Some((checked, floor, usage)) if checked == cut && floor == view.floor => usage,
                    _ => measure(cut).await?.ok_or_else(delta_unavailable)?,
                };
                Ok::<_, Anomaly>((cut, view.floor, usage))
            }.await;
            let (cut, floor, usage) = match reservation {
                Ok(bound) => bound,
                Err(error) => {
                    authority.finish_delta_reservation(name, self.operation, attempt, None).await?;
                    return Err(error);
                }
            };
            authority.finish_delta_reservation(name, self.operation, attempt, Some((cut, floor, usage))).await?;
            let admission = SourceAdmission::Reserved { cut, floor, usage };
            Ok(serde_json::json!({"watermark": watermark.cut, "budget": prepared.budget, "admission": admission}))
        }.await;
        io.close_and_wait().await;
        result
    }
}
