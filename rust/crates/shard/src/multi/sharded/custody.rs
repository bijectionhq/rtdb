//! Retained answers and owner collection evidence for the database of shards.

use super::*;

impl Sharded {
    /// Where the held answers of a read across this database's owners lie (SHARD-v2 R42, R66): home's manifest in `home`'s database
    /// and each owner's part in that owner's own.
    pub fn held_custody(&self, home: uuid::Uuid) -> crate::HeldCustody {
        let owners = self.home.placement().own_streams().map(|(shard, stream)| (shard, stream.database())).collect();
        crate::HeldCustody::new(self.own.clone(), home, owners)
    }

    /// Retires the held answers of `home`'s database and of every owner's below `floor`, the authoritative history floor a
    /// raise recorded (SHARD-v2 R42): a held set lasts while its cut is retained, and lapses at every owner at once.
    pub(crate) async fn retire_held_answers(&self, home: uuid::Uuid, floor: Version) -> Result<()> {
        self.held_custody(home).retire_before(floor).await
    }

    /// Logs home's global `CarriesFolded{through}` once P2′ holds past a `Place` (SHARD-v2 R60 P1 K-a): `through` is the newest
    /// `Place` above the one last logged whose `v⁺` ([`Home::line_after`]) lies at or below every durable frontier, home's newest
    /// checkpoint `home_checkpoint` and every current owner's newest durable root. No D′ cut can lie below it any more, so every owner
    /// folds the kept-count carries of the `Place`s at or below it into its own entries, never pruning one
    /// ([`rtdb_fold_persisted::history::DbHead::fold_versioned_carries`]). The record is the fold point: every owner folds it at the
    /// version it lands at, live and on replay. Nothing where a frontier is unknown or no `Place` has settled since the last one.
    pub(crate) async fn fold_settled_carries(&mut self, home_checkpoint: Option<Version>) -> Result<()> {
        let Some(checkpoint) = home_checkpoint else { return Ok(()) };
        let placement = self.home.placement();
        let durable = self.roots();
        let mut settled = checkpoint;
        for (shard, _) in placement.own_streams() {
            match durable.iter().filter(|root| root.shard == shard).map(|root| root.frontier).max() {
                Some(frontier) => settled = settled.min(frontier),
                None => return Ok(()),
            }
        }
        let Some(through) = retention::foldable_through(&placement, self.carries_folded, settled, |v| self.home.line_after(v)) else {
            return Ok(());
        };
        self.rest().await?;
        // A lazily admitted family (SHARD-v2 R60 P1 K-a): admitted before its first record, as every family a placed database writes.
        self.home.admit_shard_schemas().await?;
        let section = Framed::encode(&rtdb_fold_persisted::history::CarriesFolded { through })?.into_untyped();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        home_writer.append_global_sections(rtdb_history::Entry::new(vec![section])?).await?;
        self.carries_folded = through;
        Ok(())
    }

    /// Runs a collection pass over each shard's own database (SHARD-v2 R1 at N > 1): the segments and files below the raised
    /// floor that a shard's trim and floor raise made collectable go in the shard's own Logkeeper database, which certifies
    /// what it collected on its own head ([`ShardDatabases::storage`]). A pass that fails changes nothing and is tried again
    /// by the next collection of home.
    ///
    /// `home_checkpoint` is the frontier of home's newest checkpoint, `None` where home has none: a merged giver is disposed of
    /// only once P2′ holds over it ([`retention::giver_disposable`], SHARD-v2 R60 P1 §4).
    pub(crate) async fn collect_own_databases(
        &self, home: uuid::Uuid, home_checkpoint: Option<Version>, reclaim: &dyn rtdb_writer::reclaim::WriterReclaim,
    ) {
        // A merge retired these databases: each is driven to its disposal receipt, resuming whatever step a crash left
        // (SHARD-v2 R1). Until it settles the shard's floor evidence omits it, and the history floor receipt stays pending.
        // Home adopts each one's held parts first (SHARD-v2 R42), so a held set that names it stays whole until the floor.
        let custody = self.held_custody(home);
        let placement = self.home.placement();
        let cutover = placement.xact_cutover().map(|(at, _)| at);
        let floor = self.home_head().and_then(|head| head.meta.raised_floor()).map(|floor| Version(floor.position));
        // P2′ (SHARD-v2 R60 P1 §4): every current owner's newest durable root, which a merged giver's disposal waits on.
        let durable = self.roots();
        let owners: Vec<(ShardId, Option<Version>)> = placement.own_streams()
            .map(|(shard, _)| (shard, durable.iter().filter(|root| root.shard == shard).map(|root| root.frontier).max()))
            .collect();
        for (shard, database) in placement.retired() {
            // A merged giver answers its moved cells below its merge's `Place`: it stays undisposed and seatable, for an H2
            // transient seat, until no later birth's cut can lie below that `Place`.
            if let Some(merged) = placement.merged_stream(database)
                && (retention::giver_batch_times_needed(&merged, cutover, floor)
                    || !retention::giver_disposable(&merged, home_checkpoint, self.home.line_after(Version(merged.place())), &owners)
                )
            {
                continue;
            }
            if let Err(error) = custody.adopt(database).await {
                tracing::warn!(code = %error.code.name, shard = shard.0, %database, "Could not adopt a retired shard database's held parts");
                continue;
            }
            if let Err(error) = self.own.drive_disposal(database, reclaim).await {
                tracing::warn!(code = %error.code.name, shard = shard.0, %database, "Could not drive a retired shard database's disposal");
            }
        }
        // A database home prepared for a split whose `Place` never came (a crash or an abort between the two) holds nothing
        // but its empty genesis (SHARD-v2 §2: no write precedes the `Place`), and no `Stream` names it: it is driven to
        // its receipt from the `Prepare` record alone. A split is `&mut self`, so none runs while this pass does.
        for (shard, prepared) in self.home.placement().unplaced() {
            if let Err(error) = self.own.drive_disposal(prepared.database(), reclaim).await {
                tracing::warn!(code = %error.code.name, shard = shard.0, database = %prepared.database(), "Could not drive an unplaced prepared database's disposal");
            }
        }
        for (shard, stream) in self.home.placement().own_streams() {
            let log = match self.own.database_log(stream.database()).await {
                Ok(Some(log)) => log,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(code = %error.code.name, shard = shard.0, "Could not resolve a shard's own database");
                    continue;
                }
            };
            let collected = async {
                let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
                reclaim.collect(&log, &observed.head).await
            }.await;
            if let Err(error) = collected {
                tracing::warn!(code = %error.code.name, shard = shard.0, "Could not collect a shard's own database");
            }
        }
    }

    /// What each shard has collected, on home's position line (SHARD-v2 R1 at N > 1, A13, A21; see [`crate::multi::collection_evidence`]
    /// for the rules): one value per shard the placement names, at the shard's placement epoch. A shard that cannot show
    /// its collection, a silent one, one with an incarnation not yet gone, is left out, which leaves home's history floor
    /// receipt pending: nothing is claimed that a shard has not done. Empty while no floor was raised.
    pub(crate) async fn collection_evidence(&self) -> Vec<rtdb_writer::reclaim::ShardEvidence> {
        let Some(raised) = self.home_head().and_then(|head| head.meta.raised_floor()) else { return Vec::new() };
        let raised = Version(raised.position);
        let placement = self.home.placement();
        let mut evidence = Vec::new();
        for shard in placement.shards() {
            let Some(placement_epoch) = placement.epoch(shard) else { continue };
            let view = self.storage_view(&placement, shard).await;
            if let Some(collected_before) = crate::multi::collection_evidence::home_line(&view, raised) {
                // A live cursor hold keeps history at and above its cut on every owner (SHARD-v2 R62): nothing is certified collected past it.
                let collected_before = self.home.cursor_floor().map_or(collected_before, |cursor| collected_before.min(cursor));
                evidence.push(shard_evidence_at_home_version(shard, placement_epoch, collected_before));
            }
        }
        evidence
    }

    /// What home reads of `shard`'s storage: the database that holds its stream now, with its newest root and, where no root
    /// covers its log, its frames; and each database that held the stream before. Every database is read where it lies, in
    /// the pool, so a shard whose writer runs on another node is read the same way.
    async fn storage_view(&self, placement: &ShardPlacement, shard: ShardId) -> crate::multi::collection_evidence::ShardStorageView {
        use crate::multi::collection_evidence::{CurrentIncarnation, ShardStorageView, covering_root};
        let mut retired = Vec::new();
        for database in placement.retired_of(shard) {
            retired.push(self.own.storage(database).await.ok());
        }
        let current = match placement.stream_of(shard) {
            None => None,
            Some(stream) => {
                let (database, since) = (stream.database(), Version(stream.since));
                let root = self.roots.get(&shard).cloned();
                let frames = if covering_root(root.as_ref(), since).is_some() {
                    Some(Vec::new())
                } else {
                    match self.own.reader(database).await {
                        Ok(log) => log.stream_end(shard, since).await.ok(),
                        Err(_) => None,
                    }
                };
                Some(CurrentIncarnation { storage: self.own.storage(database).await.ok(), since, root, frames })
            }
        };
        ShardStorageView { current, retired }
    }
}

/// The writer collection port represents its Home version with an LSN-shaped field.
fn shard_evidence_at_home_version(shard: ShardId, placement_epoch: u64, collected_before: Version) -> rtdb_writer::reclaim::ShardEvidence {
    rtdb_writer::reclaim::ShardEvidence { shard, placement_epoch, collected_before }
}
