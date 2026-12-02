use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_crypt::Context;

use rtdb_db::{PreparedAttachments, PreparedDelta};
use rtdb_lineage::SignedApplicationCut;
use rtdb_node::Clock;
use rtdb_storage::{IoRegion, ObjectKey};
use rtdb_types::Result;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
    ActivationAuthority, ApplicationStream, Candidate, FileKms, LossPolicy,
    PortableBackup, PreparedBackupFiles, PreparedLineage, Stage,
    SystemClock, phase, read_replay_base, root_stream, stage_closed, stage_source,
};
use crate::multi::activation::{self, HostedDurability, recovery::{PreparedWatermark, SourceAdmission}};

pub(super) const MAX_PREPARED_DESCRIPTOR: usize = 32 << 20;

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedBase {
    pub(super) prefix: PreparedLineage,
    pub(super) attachments: Option<PreparedAttachments>,
}

impl Stage {
    pub(in crate::multi::portable_backup) async fn prewarm(
        &self, authority: &ActivationAuthority, checkpoints: &rtdb_db::PreparedCheckpointCache,
    ) -> Result<Option<rtdb_db::PreparedCheckpointOffer>> {
        let name = &self.destination.name;
        let candidate = Candidate::load(authority, name, self.operation).await?;
        if candidate.grants_closed || candidate.loss_policy != LossPolicy::Lossless { return Ok(None); }
        let (source, floor) = authority.hosted_recovery_source(name, self.operation, self.source.cell, &self.source.journal.anchor).await?;
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?;
        let uploads = inventory.staging_uploads(authority.identity(), candidate.incarnation)?;
        let keys = Arc::new(FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?);
        let io = IoRegion::new();
        let warm = async {
            let store = self.destination.objects.open(&root, &remotes, io.clone()).await?;
            let Some(bundle) = candidate.observe_replay_base(store.as_ref(), &uploads).await?
            else { return Ok(None); };
            let binding = candidate.replay_binding()?;
            let prepared = PreparedBackupFiles {
                store: &store, keys: keys.clone(),
                generation: super::Generation { database: candidate.incarnation, number: super::DESTINATION_GENERATION },
                checkpoints: Some(checkpoints),
            };
            let (PreparedBase { prefix, .. }, image) = open_prepared_base(&bundle.value, &prepared, binding).await?;
            if prefix.floor != floor || prefix.cut.through < source.minimum_head { return Ok(None); }
            prefix.require_version(candidate.incarnation, store.as_ref(), None).await?;
            let source = super::PreparedReplaySource {
                database: self.operation.predecessor.incarnation,
                application: ApplicationStream { stream: source.stream, anchor: &self.source.journal.anchor },
                scope: Some(super::ActivationScope::for_cell(authority.identity(), name, Some(self.source.cell))?),
                keys: Arc::new(FileKms::open(&self.source_key_vault, || SystemClock.now().0)?),
            };
            let offer = prepared.checkpoint_offer(binding, image, &source).await?;
            checkpoints.warm(&offer, store.as_ref(), keys.as_ref()).await?;
            Ok(Some(offer))
        }.await;
        io.close_and_wait().await;
        warm
    }

    pub(in crate::multi::portable_backup) async fn run_prestage(self, budget: Option<PreparedDelta>) -> Result<Value> {
        let authority = ActivationAuthority::for_bound_cell_operator(&self.destination.journal).await?;
        self.prestage_bounded(&authority, budget).await
    }

    #[cfg(test)]
    pub(super) async fn prestage(self, authority: &ActivationAuthority) -> Result<Value> {
        self.prestage_bounded(authority, None).await
    }

    pub(super) async fn prestage_bounded(self, authority: &ActivationAuthority, budget: Option<PreparedDelta>) -> Result<Value> {
        let archive = super::read_archive(self.archive.as_deref().ok_or_else(super::arguments_error)?)?;
        phase(self.operation.operation_id, "prestage_immutable", self.prestage_files(authority, budget, &archive, None)).await
    }

    pub(in crate::multi::portable_backup) async fn prestage_live(self, authority: &ActivationAuthority, budget: PreparedDelta) -> Result<Value> {
        phase(self.operation.operation_id, "prestage_immutable", self.prestage_from_live(authority, Some(budget), None)).await
    }

    pub(super) async fn refresh_delta(self, authority: &ActivationAuthority, watermark: SignedApplicationCut) -> Result<()> {
        phase(self.operation.operation_id, "refresh_prepared_delta", async {
            let journal = root_stream::connect_journal(&self.source.journal)?;
            if journal.retained_prefix(watermark.stream).await.map_err(super::stage_journal_error)?.head <= watermark.through {
                return Ok(());
            }
            self.prestage_from_live(authority, None, Some(watermark)).await.map(drop)
        }).await
    }

    async fn prestage_from_live(
        self, authority: &ActivationAuthority, budget: Option<PreparedDelta>, refresh_after: Option<SignedApplicationCut>,
    ) -> Result<Value> {
        let backup = Box::pin(super::super::hosted_export::export_hosted(
            authority, &self.source, &self.destination.name, self.operation.predecessor.incarnation, &self.source_key_vault,
        )).await?;
        Box::pin(self.prestage_files(authority, budget, &backup.into_bytes(), refresh_after)).await
    }

    async fn prestage_files(
        self, authority: &ActivationAuthority, budget: Option<PreparedDelta>, archived: &[u8],
        refresh_after: Option<SignedApplicationCut>,
    ) -> Result<Value> {
        if !self.source.journal.anchor.independent_of(&self.destination.journal.anchor) { return Err(stage_source()); }
        let name = &self.destination.name;
        let (source, floor) = authority.hosted_recovery_source(name, self.operation, self.source.cell, &self.source.journal.anchor).await?;
        let application = ApplicationStream { stream: source.stream, anchor: &self.source.journal.anchor };
        let source_keys = Arc::new(FileKms::open(&self.source_key_vault, || SystemClock.now().0)?);
        let backup = PortableBackup::verify_history_for(archived, self.operation.predecessor.incarnation, application, source_keys.clone()).await?;
        let cut = SignedApplicationCut::verify(backup.cut(), application)?;
        if cut.through < source.minimum_head { return Err(stage_source()); }
        if let Some(floor) = floor {
            let prefix = backup.archive().prefix_root(floor.through).map_err(|_| stage_source())?;
            if prefix != floor.root || floor.stream != cut.stream || floor.journal != cut.journal { return Err(stage_source()); }
        }
        let journal = root_stream::connect_journal(&self.destination.journal)?;
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        let keys = Arc::new(FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?);
        let vault = HostedDurability::vault_namespace(keys.enroll_recovery_vault().await?);
        let io = IoRegion::new();
        let mut writer_io = IoRegion::new();
        let staged = async {
            let store = self.destination.objects.open(&root, &remotes, io.clone()).await?;
            let objects = activation::commission_storage_namespace(store.as_ref()).await?;
            let media = HostedDurability::new(journal.anchor(), objects, vault)?;
            let target = authority.prepare_hosted_destination(name, self.operation, &journal, media).await?;
            let candidate = Candidate::load(authority, name, self.operation).await?;
            if candidate.grants_closed || candidate.loss_policy != LossPolicy::Lossless { return Err(stage_source()); }
            if let Some(prior) = refresh_after {
                if candidate.prepared_move.as_ref().is_none_or(|prepared| prepared.watermark.cut != prior
                    || prepared.admission != Some(SourceAdmission::Refreshing))
                {
                    return Err(stage_source());
                }
                if cut.through <= prior.through { return Err(super::reserve::delta_unavailable()); }
            }
            let budget = match &candidate.prepared_move {
                Some(selected) if !selected.admission_paused() && budget.is_none_or(|budget| budget == selected.budget) =>
                    Some(selected.budget),
                Some(_) => return Err(stage_source()),
                None => budget,
            };
            let uploads = inventory.staging_uploads(authority.identity(), candidate.incarnation)?;
            let writer = uploads.begin().await?.ok_or_else(stage_closed)?;
            Arc::get_mut(&mut writer_io).expect("the staging region is private").track_publications(writer);
            if Candidate::load(authority, name, self.operation).await?.grants_closed { return Err(stage_source()); }
            let writes = self.destination.objects.open_cell(&root, &remotes, writer_io.clone()).await?;
            let (database, _) = self.destination.open(candidate.incarnation, candidate.scope, writes.clone(), keys.clone())?;
            let mut database = database.with_stream_genesis(target.stream.genesis)?.with_staged_prepared_restore();
            database.create().await?;
            database.begin_staged_restore(self.operation.operation_id).await?;
            let prepared = async {
                let count = database.prepare_backup_files(&backup).await?;
                let current = Candidate::load(authority, name, self.operation).await?;
                if current.grants_closed { return Err(stage_source()); }
                let prepared = super::PreparedBackupFiles {
                    store: &store, keys: keys.clone(),
                    generation: super::Generation { database: candidate.incarnation, number: super::DESTINATION_GENERATION },
                    checkpoints: None,
                };
                let binding = current.replay_binding()?;
                let mut prepare_bundle = async || -> Result<Option<Bytes>> {
                    let source_journal = root_stream::connect_journal(&self.source.journal)?;
                    let objects = self.source.objects.open(&root, &remotes, io.clone()).await?;
                    let source = super::SalvageSource {
                        journal: &source_journal, stream: source.stream, database: self.operation.predecessor.incarnation,
                        activation_scope: Some(super::ActivationScope::for_cell(authority.identity(), name, Some(self.source.cell))?),
                        kms: source_keys.clone(), store: objects.as_ref(),
                    };
                    let Some(base) = database.prepare_replay_base(&backup, &source, binding).await? else { return Ok(None); };
                    let current = Candidate::load(authority, name, self.operation).await?;
                    if current.grants_closed || current.prepared_move.is_some_and(|prepared| prepared.admission_paused()) {
                        return Err(stage_source());
                    }
                    let prefix = PreparedLineage::stage(
                        candidate.incarnation, backup.archive(), cut, floor, writes.as_ref(), store.as_ref(),
                    ).await?;
                    let attachments = if budget.is_some() {
                        let attachments = phase(self.operation.operation_id, "prestage_attachment_holds", async {
                            let attachments = prepared.verify_replay_attachments(binding, &base).await?;
                            super::super::held_objects::prepared_inputs::hold_attachments(
                                writes.as_ref(), store.as_ref(), &inventory, &uploads, candidate.incarnation,
                                attachments.versions().cloned().collect(),
                            ).await?;
                            Ok(attachments)
                        }).await?;
                        Some(attachments)
                    } else {
                        None
                    };
                    Ok(Some(seal_prepared_base(&prepared, binding, &PreparedBase { prefix, attachments }, base).await?))
                };
                let (selected, provider) = if budget.is_some() {
                    let previous = uploads.observe_replay_base().await?;
                    let bundle = match &previous {
                        Some(previous) => Some(super::read_pinned_replay_base(&uploads, &previous.version, previous.bytes).await?),
                        None => None,
                    };
                    let needs_refresh = match &bundle {
                        Some(bundle) => {
                            let (selected, _) = open_prepared_base(bundle, &prepared, binding).await?;
                            selected.attachments.is_none() || selected.prefix.cut.through < cut.through
                        }
                        None => true,
                    };
                    if needs_refresh {
                        let bundle = prepare_bundle().await?.ok_or_else(stage_source)?;
                        let written = match &previous {
                            Some(previous) => uploads.refresh_replay_base(previous, bundle).await,
                            None => uploads.choose_replay_base(bundle).await,
                        };
                        let observed = uploads.observe_replay_base().await?;
                        if observed.is_none() { written?; }
                        let provider = observed.ok_or_else(stage_source)?;
                        let bundle = super::read_pinned_replay_base(&uploads, &provider.version, provider.bytes).await?;
                        (Some(bundle), Some(provider))
                    } else {
                        (bundle, previous)
                    }
                } else {
                    let mut selected = read_replay_base(prepared.store.as_ref(), uploads.replay_base_key()).await?;
                    if selected.is_none() && let Some(bundle) = prepare_bundle().await? {
                        let written = uploads.choose_replay_base(bundle).await;
                        selected = read_replay_base(prepared.store.as_ref(), uploads.replay_base_key()).await?;
                        if selected.is_none() { written?; return Err(stage_source()); }
                    }
                    (selected, None)
                };
                let (replay_base, prepared_checkpoint) = match selected {
                    Some(bundle) => {
                        let (PreparedBase { prefix, attachments }, image) = open_prepared_base(&bundle, &prepared, binding).await?;
                        let (base, checkpoint, _) = prepared.replay_base_details(binding, image).await?;
                        if prefix.cut != base { return Err(stage_source()); }
                        prefix.require_version(candidate.incarnation, store.as_ref(), None).await?;
                        if let (Some(budget), Some(provider)) = (budget, provider) {
                            if attachments.is_none() || prefix.floor != floor || base.through < cut.through
                                || base.stream != cut.stream || base.journal != cut.journal
                            {
                                return Err(stage_source());
                            }
                            authority.record_prepared_watermark(name, self.operation, budget, PreparedWatermark {
                                cut: base, version: provider.version, bytes: provider.bytes,
                            }).await?;
                        }
                        (Some(base), Some(checkpoint.to_string()))
                    }
                    None => (None, None),
                };
                Ok::<_, rtdb_types::Anomaly>((count, replay_base, prepared_checkpoint))
            }.await;
            let stopped = database.shutdown_writer().await;
            let (count, replay_base, prepared_checkpoint) = prepared?;
            stopped?;
            if Candidate::load(authority, name, self.operation).await?.grants_closed { return Err(stage_source()); }
            if replay_base.is_some() && let Err(error) = authority.queue_recovery_warm(name, self.operation).await {
                tracing::warn!(target: "rtdb::recovery", operation_id = %self.operation.operation_id,
                    code = %error.code, "Could not queue prepared recovery warm");
            }
            Ok(serde_json::json!({"operation_id": self.operation.operation_id, "source_cut": cut, "staged_files": count,
                "replay_base": replay_base, "prepared_checkpoint": prepared_checkpoint}))
        }.await;
        writer_io.close_and_wait().await;
        io.close_and_wait().await;
        staged
    }
}

fn prefix_context(binding: [u8; 32], image: &[u8]) -> Context {
    Context::CustodyValue {
        binding: Sha256::new().chain_update(b"rtdb.recovery.lineage-prefix/v1\0")
            .chain_update(binding).chain_update(Sha256::digest(image)).finalize().into(),
    }
}

async fn seal_prepared_base(
    prepared: &PreparedBackupFiles<'_>, binding: [u8; 32], base: &PreparedBase, image: Bytes,
) -> Result<Bytes> {
    let metadata = serde_json::to_vec(base).map_err(|_| stage_source())?;
    let descriptor = rtdb_crypt::seal(
        prepared.keys.as_ref(), prepared.generation, prefix_context(binding, &image), &metadata,
    ).await?;
    if descriptor.len() > MAX_PREPARED_DESCRIPTOR { return Err(stage_source()); }
    let mut bundle = Vec::with_capacity(4 + descriptor.len() + image.len());
    bundle.extend_from_slice(&(descriptor.len() as u32).to_be_bytes());
    bundle.extend_from_slice(&descriptor);
    bundle.extend_from_slice(&image);
    Ok(Bytes::from(bundle))
}

pub(super) async fn open_prepared_base<'a>(
    bundle: &'a [u8], prepared: &PreparedBackupFiles<'_>, binding: [u8; 32],
) -> Result<(PreparedBase, &'a [u8])> {
    let (size, _) = bundle.split_first_chunk::<4>().ok_or_else(stage_source)?;
    let size = u32::from_be_bytes(*size) as usize;
    if size > MAX_PREPARED_DESCRIPTOR { return Err(stage_source()); }
    let (descriptor, image) = bundle[4..].split_at_checked(size).ok_or_else(stage_source)?;
    let opened = rtdb_crypt::open(
        prepared.keys.as_ref(), prepared.generation.database, prefix_context(binding, image), descriptor,
    ).await?;
    if opened.generation != prepared.generation { return Err(stage_source()); }
    let base = serde_json::from_slice(&opened.bytes).map_err(|_| stage_source())?;
    Ok((base, image))
}
