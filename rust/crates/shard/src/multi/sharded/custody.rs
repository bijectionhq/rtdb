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

pub(super) async fn resolve_sharded_family(core: &mut WriterCore, resolution: &rtdb_tx::request::FamilyResolution) -> Result<Receipt> {
    let receipt = core.sharded_or_refuse()?.resolve_family(resolution).await?;
    // SHARD-v2 §5.1 K12: a derived erase's entry is the member's scoped entry, written in version order before it answers.
    let receipt = if core.sharded().is_some_and(|sharded| sharded.home.placement().scopes_erasure()) {
        ledger_scoped_erase(core, receipt).await?
    } else {
        receipt
    };
    core.applied_through(receipt.basis.position()).await?;
    Ok(receipt)
}

pub(super) async fn ledger_sharded_erase(core: &mut WriterCore, receipt: Receipt) -> Result<Receipt> {
    // SHARD-v2 §5.1 K7, K8: a database that scopes its erases writes each erase's entry from its `Xact`, home's owed map,
    // in version order, and acknowledges once the mark passed it.
    if core.sharded().is_some_and(|sharded| sharded.home.placement().scopes_erasure()) {
        return ledger_scoped_erase(core, receipt).await;
    }
    core.applied_through(receipt.basis.position()).await?;
    core.erasure_work().finish_owed_erasure().await?;
    core.erasure().report_due().await;
    Ok(receipt)
}

pub(super) async fn ledger_scoped_erase(core: &mut WriterCore, receipt: Receipt) -> Result<Receipt> {
    core.publish_scoped_masks(receipt.basis.version()).await?;
    Ok(receipt)
}

/// The `HoldFenceClose` due's one firing at this issuer's Home (§2.10-H.2.5, as amended by H.19 G3, G4): the slot is read once,
/// outside any lock, and only the instances this database issued are judged, each by its full identity, against this Home's
/// own ticket table and owed map; another issuer's instance is never touched here (HC7).
/// - `Granted{v}`, `v` undecided: it stands until the next firing. Decided `Commit`: replaced by the publication of `v`'s mark,
///   which publishes in K8 order and is removed once its mark is visible. Decided `Refuse` or `Void`, or passed by the mark: removed.
/// - `Publishing{mark}`: driven to its mark once every grant through it is decided, then removed (HG6, H.19 U5).
/// - Below `Granted`: removed unless its ticket holds a live turn or grant at this Home's epoch, for the same coordinator; an
///   instance naming no coordinator is an N = 1 issuer's from before the first split, whose writer is gone.
///
/// Answers whether an instance of this issuer still stands, for which the due fires again after ρ.
pub(super) async fn close_hold_fences(core: &mut WriterCore) -> Result<bool> {
    use rtdb_unit_store::crypt::lineage::hold_fence::{FencePhase, HoldFence, SlotRecord};

    let home = Arc::clone(&core.sharded_or_refuse()?.home);
    let store = Arc::clone(core.unit_store());
    let (family, issuer) = (core.family_lineage(), core.options().database);
    // §2.10-H.19 G10: this firing runs on the issuer's front, which runs its restores and rewinds one at a time, so a restore party of
    // this issuer standing now was left by a restorer that died.
    HoldFence::release_restore_party(&store, family, issuer).await?;
    let own: Vec<_> = SlotRecord::current(&store, family).await?.instances.into_iter()
        .filter(|instance| instance.identity.issuer == issuer).collect();
    let mut standing = false;
    for instance in own {
        let fence = HoldFence::of_instance(family, &instance);
        match instance.phase {
            FencePhase::Granted { v } => match home.scoped_owed(v) {
                None => standing = true,
                Some(owed) => match owed.iter().find(|erase| erase.v == v).map(|erase| erase.end) {
                    Some(crate::XactEnd::Commit) => {
                        fence.publish_hold(&store, |phase| *phase == FencePhase::Granted { v }, v.0).await?;
                        standing |= !drive_publication(core, v).await?;
                    }
                    Some(crate::XactEnd::Refuse | crate::XactEnd::Void) => fence.close(&store).await?,
                    // The mark passed `v`: decided, and its mask, if any, published.
                    None if home.scoped_marked_through() >= v => fence.close(&store).await?,
                    // No grant of `v` folded at this Home yet: undecided as far as it knows (HC2).
                    None => standing = true,
                },
            },
            FencePhase::Publishing { mark } => {
                if home.scoped_owed(Version(mark)).is_none() {
                    standing = true;
                } else {
                    standing |= !drive_publication(core, Version(mark)).await?;
                }
            }
            FencePhase::Arming | FencePhase::Capturing | FencePhase::Captured => match (instance.coordinator, instance.ticket) {
                (Some(coordinator), Some(ticket)) if home.erase_ticket_live(coordinator, ticket) => standing = true,
                _ => fence.close_ungranted(&store).await?,
            },
        }
    }
    Ok(standing)
}

/// Publishes the scoped erases owed through `through` (K8) and removes this issuer's publications whose marks are visible
/// (HG6): `true` once the mark passed `through`.
async fn drive_publication(core: &mut WriterCore, through: Version) -> Result<bool> {
    use rtdb_unit_store::crypt::lineage::hold_fence::HoldFence;

    publish_scoped_masks(core, through).await?;
    let issuer = core.options().database;
    let marks = core.options().masking_marks.clone().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::ERASE_LEDGER,
        "Scoped erasure requires a durable masking mark"))?;
    let Some(marked) = marks.read(issuer).await?.erase else { return Ok(false) };
    HoldFence::release_published(core.unit_store(), core.family_lineage(), issuer, marked).await?;
    Ok(marked >= through.0)
}

/// §2.10-H.19 G4, G3: before the scoped erases owed through `owed` publish, each hold instance of this issuer granted at one of
/// them is settled by its decided end, by its full identity: a committed one is replaced, in one CAS, by the publication of its
/// mark, so the mask publishes through that very instance under every-unit gating and no hold instance outlives its publication;
/// a refused or voided one is removed. An undecided `Granted{v}` is never touched (HC2).
async fn settle_granted_holds(core: &WriterCore, owed: &[crate::ScopedOwed]) -> Result<()> {
    use rtdb_unit_store::crypt::lineage::hold_fence::{FencePhase, HoldFence, SlotRecord};

    let store = core.unit_store();
    let (family, issuer) = (core.family_lineage(), core.options().database);
    for instance in SlotRecord::current(store, family).await?.instances.iter().filter(|instance| instance.identity.issuer == issuer) {
        let FencePhase::Granted { v } = instance.phase else { continue };
        let Some(erase) = owed.iter().find(|erase| erase.v == v) else { continue };
        let fence = HoldFence::of_instance(family, instance);
        match erase.end {
            crate::XactEnd::Commit => {
                fence.publish_hold(store, |phase| *phase == FencePhase::Granted { v }, v.0).await?;
            }
            crate::XactEnd::Refuse | crate::XactEnd::Void => fence.close(store).await?,
        }
    }
    Ok(())
}

pub(super) async fn publish_scoped_masks(core: &mut WriterCore, through: Version) -> Result<()> {
    let home = Arc::clone(&core.sharded_or_refuse()?.home);
    // K8: every scoped grant at or below the erase is decided first: its `Xact` landed, or its coordinator's installed end
    // voided it; never a timeout.
    let owed = home.await_scoped_owed(through).await?;
    if owed.is_empty() {
        return Ok(());
    }
    // H.19 G4: a hold's mask publishes only through the publication its granted instance becomes.
    settle_granted_holds(core, &owed).await?;
    // K6: each committed erase discards, at every owner, the staged parts that carry its units, with the closure its copies
    // folded, before the acknowledgement; a Publish's settlements did so already, and a repeat finds none.
    let closed: BTreeSet<rtdb_value::unit_digest::UnitDigest> = owed.iter().filter(|erase| erase.end == crate::XactEnd::Commit)
        .flat_map(|erase| erase.scope.units.iter().map(|unit| unit.digest())).collect();
    if !closed.is_empty() {
        let ground = core.staging_ground()?;
        let buffers = core.buffers();
        core.sharded_or_refuse()?.discard_closed_staged(&ground, &buffers, &closed).await?;
    }
    let placement = home.placement();
    let meta = core.state().transactions.head().meta.clone();
    let shards: BTreeMap<ShardId, uuid::Uuid> = placement.own_streams().map(|(shard, stream)| (shard, stream.database())).collect();
    let database = core.options().database;
    let mut grants = Vec::with_capacity(owed.len());
    let mut evidence = Vec::new();
    for erase in &owed {
        let Some(durable) = placement.unit_scopes().grants().get(&erase.v.0).cloned() else { continue };
        // t_e is the erase's granted time, every share's receipt time.
        let mut time = Timestamp(0);
        for share in &erase.writes {
            if share.payload.is_empty() { continue; }
            let rtdb_tx::transact::TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(share.as_ref(), &rtdb_shard_proof::PlacedRecordFacts)?;
            time = tx.receipt().system_time;
            let owner = shards.get(&share.shard).copied().unwrap_or(database);
            evidence.push((erase.v, share.shard, scoped_evidence(&tx, &meta, owner)?));
        }
        let publishers = placement.scoped_erase_publishers(erase.v.0, &durable)?;
        grants.push(super::scoped_erasure::ScopedEraseGrant {
            publishers, version: erase.v, time, erase_by: rtdb_history::erasure_time::legal_erase_by(time),
            inflight: core.options().erase_inflight, durable, shards: shards.clone(),
        });
    }
    let mut ledger = super::scoped_erasure::recover_scoped_erases(core, grants).await?;
    for erase in &owed {
        match erase.end {
            crate::XactEnd::Commit => {}
            crate::XactEnd::Refuse => ledger.observe_outcome(erase.v, super::scoped_erasure::ScopedEraseOutcome::Refuse)?,
            crate::XactEnd::Void => ledger.observe_outcome(erase.v, super::scoped_erasure::ScopedEraseOutcome::Void)?,
        }
    }
    // The participants' reports: each one's share of the `Xact`, the copy it folds at `v`, names what it erased (K6, K7).
    for (v, participant, report) in evidence {
        let scope = owed.iter().find(|erase| erase.v == v).map(|erase| erase.scope.clone())
            .ok_or_else(|| invalid("A scoped erase's report names no owed erase"))?;
        ledger.report_commit(v, participant, scope, report)?;
    }
    let marked = super::scoped_erasure::publish_scoped_erases(core, &mut ledger).await?;
    // K8: the acknowledgement waits until the mark passed every committed erase through this one.
    let last = owed.iter().filter(|erase| erase.end == crate::XactEnd::Commit).map(|erase| erase.v).max();
    if last.is_some_and(|last| marked.is_none_or(|marked| marked < last)) {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A scoped erase's entry is not published past its version yet"));
    }
    home.scoped_marked(through, last);
    Ok(())
}
