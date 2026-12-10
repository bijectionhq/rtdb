//! The staged-publication verbs of a database of shards (SHARD-v2 R37, R57 §7), run over writers at rest on the node that runs
//! home, with the staging ground the writer supplies for each ([`rtdb_writer::plane::Plane::publication`]).
//!
//! - **Stage** orders the part at the owner of its span's first cell ([`crate::part_custodian`]) as a control entry of that
//!   owner's stream, and answers the manifest of the whole publication across its owners. A part a split left whole at two owners
//!   is fixed until it settles: a Stage at its address is refused as moved.
//! - **Publish** reads every owner's holding at its root, builds the one decision over all of them with each owner's settlement
//!   ([`rtdb_writer::publication::Directory::prepare_publish_across`]), and orders it as one transaction anchored at home: a
//!   cross-shard `Xact` whose participants are the owners its rows land at and every owner that settles, which judges each
//!   owner's settlement at that owner's `v − 1` and installs it in the owner's share. A publication whose parts and rows all lie
//!   at home settles at home as at N = 1.
//! - **Abandon** releases each holding owner's parts under a receipt that names the whole manifest.
//!
//! Every owner is read here, so every shard that owns cells must run its writer in this process: a shard seated on another node
//! may hold parts, and the verb is refused there until its seat stages and settles (the seated relay is not built yet).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::{publication::{Part, PartKey, PublicationId}, transact::Receipt};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, labels::DecisionVisibility, timestamp::Timestamp};
use rtdb_writer::publication::{Holding, PublicationAnswer, PublicationOp, StagedPart, StagingGround, manifest_across};
use tokio::sync::oneshot;

use super::Sharded;
use crate::{ShardRequest, lane::Reply};

fn moved(message: &'static str) -> Anomaly { Anomaly::from_code(rtdb_writer::errors::STAGING_ROOT_MOVED, message) }

impl Sharded {
    /// Runs `op` over writers at rest with `ground`, the staging ground the writer supplied for it.
    pub(crate) async fn publication(&mut self, ground: StagingGround, op: PublicationOp) -> Result<PublicationAnswer> {
        self.rest().await?;
        self.require_owners_here()?;
        match op {
            PublicationOp::Stage { id, key, expected, part } => self.stage_part(&ground, &id, key, expected, part).await.map(PublicationAnswer::Staged),
            PublicationOp::Abandon { id, manifest, witnessed_lo, expires_at } => {
                self.abandon_across(&ground, &id, manifest, witnessed_lo, expires_at).await.map(PublicationAnswer::Abandoned)
            }
            PublicationOp::Publish { id, manifest, tail, within, visibility, expiry } => {
                self.publish_across(&ground, &id, manifest, tail, within, visibility, expiry).await.map(PublicationAnswer::Published)
            }
        }
    }

    /// Every shard that owns cells, and home, runs its writer here: the owners a staged publication may live at.
    fn require_owners_here(&self) -> Result<()> {
        let placement = self.home.placement();
        let owners = placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()).chain([ShardId::HOME]);
        for shard in owners {
            if !self.writers.contains_key(&shard) {
                return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED,
                    "A shard seated on another node may hold staged parts; its seat does not stage or settle them yet")
                    .with_context("shard", shard.0.into()));
            }
        }
        Ok(())
    }

    /// What each owner holds of `id`, read at its root.
    async fn holdings(&self, ground: &StagingGround, id: &PublicationId) -> Result<BTreeMap<ShardId, Holding>> {
        let directory = ground.directory();
        let mut holdings = BTreeMap::new();
        for (shard, writer) in &self.writers {
            holdings.insert(*shard, directory.holding(writer.head().meta.staging_root(), id).await?);
        }
        Ok(holdings)
    }

    async fn stage_part(
        &mut self, ground: &StagingGround, id: &PublicationId, key: PartKey, expected: Option<Digest>, part: Part,
    ) -> Result<StagedPart> {
        let custodian = crate::part_custodian(&self.home.placement(), key.cell);
        let directory = ground.directory();
        for (shard, writer) in &self.writers {
            let meta = &writer.head().meta;
            // A late Stage of an abandoned publication is refused while any owner retains its receipt, as at one owner.
            if directory.retains_abandonment(meta.staging_root(), id, meta.witnessed_lo()).await? {
                return Err(moved("The publication was abandoned"));
            }
            if *shard != custodian && directory.held_part(meta.staging_root(), id, &key).await?.is_some() {
                return Err(moved("A part a split left whole at two owners is fixed until its publication settles"));
            }
        }
        let writer = self.writers.get_mut(&custodian).ok_or_else(|| moved("No writer of the part's owner runs here"))?;
        let head = writer.head().clone();
        let (staged, edit) = directory.stage(head.meta.staging_root(), id, key, expected, part, ground.limit, head.meta.witnessed_lo()).await?;
        if let Some(edit) = edit {
            ground.pages.finish().await?;
            writer.commit_staging_edit(edit).await?;
        }
        let manifest = manifest_across(&self.holdings(ground, id).await?)?.ok_or_else(|| moved("The staged part is no longer held"))?;
        Ok(StagedPart { part: staged.part, manifest })
    }

    async fn abandon_across(
        &mut self, ground: &StagingGround, id: &PublicationId, manifest: Digest, witnessed_lo: Timestamp, expires_at: Timestamp,
    ) -> Result<u64> {
        let holdings = self.holdings(ground, id).await?;
        let directory = ground.directory();
        let mut retry = false;
        for holding in holdings.values() {
            retry |= directory.retains_abandonment(&holding.root, id, Some(witnessed_lo)).await?;
        }
        // The whole manifest across owners, unless an owner already released its parts under it (a repeat after a crash), whose
        // retained receipt each owner then compares instead.
        if !retry && manifest_across(&holdings)? != Some(manifest) {
            return Err(moved("The abandoned manifest is not the publication's"));
        }
        let mut released = 0u64;
        let mut edits = Vec::new();
        for (shard, holding) in &holdings {
            let (bytes, edit) = directory.abandon_held(holding, id, manifest, witnessed_lo, expires_at).await?;
            released = released.checked_add(bytes).ok_or_else(|| moved("The released stock overflowed"))?;
            edits.extend(edit.map(|edit| (*shard, edit)));
        }
        if !edits.is_empty() {
            ground.pages.finish().await?;
        }
        for (shard, edit) in edits {
            let writer = self.writers.get_mut(&shard).ok_or_else(|| moved("No writer of the part's owner runs here"))?;
            writer.commit_staging_edit(edit).await?;
        }
        Ok(released)
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_across(
        &mut self, ground: &StagingGround, id: &PublicationId, manifest: Digest, tail: Option<Part>, within: Option<HistoryWindow>,
        visibility: DecisionVisibility, expiry: Option<Timestamp>,
    ) -> Result<Receipt> {
        let holdings = self.holdings(ground, id).await?;
        let home = self.writers.get(&ShardId::HOME).map(|writer| writer.head().clone())
            .ok_or_else(|| moved("Home's writer runs while shards do"))?;
        let request = ground.directory().prepare_publish_across(
            &holdings, id, manifest, tail.as_ref(), within, visibility.clone(), home.snapshot(),
        ).await?;
        // R56 seam: a Publish that erases by unit carries the erase as its `Xact.scoped`, under a scoped grant home has not yet
        // granted any coordinator; it is refused before any owner is held.
        if !crate::staging::scoped_erase_units(&request).is_empty() {
            return Err(Anomaly::from_code(crate::errors::PUBLISH_SCOPED_ERASE,
                "A Publish that erases by unit carries a scoped erase, which no coordinator is granted yet"));
        }
        // The pages of every owner's settlement are opened by the share that installs them: their keyring is published first.
        ground.pages.finish().await?;
        // The owners the decision involves: every owner its rows land at, and every owner that settles. A publication all of
        // whose parts and rows lie at home is home's own decision, settled at home's view as at N = 1.
        let placement = home.meta.shard_placement();
        let settling: BTreeSet<ShardId> = request.owner_settlements().map(|owners| owners.keys().copied().collect()).unwrap_or_default();
        let involved: BTreeSet<ShardId> = crate::writer::row_cells(&request, &home).into_iter()
            .map(|cell| placement.owner(cell).shard).chain(settling.iter().copied()).collect();
        let request = if involved.iter().all(|shard| *shard == ShardId::HOME) {
            for (shard, settlement) in request.owner_settlements().into_iter().flatten() {
                crate::staging::judge_owner_settlement(&self.writers[shard].head().clone(), settlement)?;
            }
            request.settle_at_owner(ShardId::HOME)?
        } else {
            request
        };
        let request = match expiry {
            Some(expiry) => ShardRequest::Granted { transact: request, expiry },
            None => ShardRequest::admitted(request, visibility),
        };
        let (reply, answer) = oneshot::channel();
        self.dispatch(request, Reply::Receipt(reply));
        let receipt = answer.await
            .unwrap_or_else(|_| Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every request")));
        self.rest().await?;
        self.enforce_flush().await?;
        receipt
    }
}
