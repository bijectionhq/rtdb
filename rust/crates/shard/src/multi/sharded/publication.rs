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
//! **Owners on other nodes.** Every owner is read here, at its head: an owner whose writer runs in this process at its writer's,
//! one seated on another node at its durable head ([`crate::ParticipantHeads`]), as a coordinator reads a participant. `rtdb.shard.v1`
//! is seat-to-home only, so home never calls a seat: a Stage or an Abandon edit that home builds on its own ground for such an
//! owner is posted to the seat's staging mail ([`crate::Home::post_staging`]), which the seat pulls, appends to its own stream and
//! acknowledges (`StagingWork`, `StagingDone`); the verb answers once the seat did, after reading the owner's head again. A
//! Publish's settlement of such an owner is built from its head and installed by the `Xact`'s copy, as for any participant.
//!
//! **Leases (R71).** A part staged with a lease carries its deadline in its owner's leaf, renewed by a Stage at the same address
//! and digest and carried by a handoff with the leaf. The writer admits the lease on the keepers' witness; each owner's own append
//! of the Stage or renewal is granted strictly before its cutoff (`commit_edits`), on home's keeper-witnessed grant time,
//! at an owner seated here or on another node (`StagingWork`), never on a wall clock. A Publish decides every part of every owner
//! at one grant and is refused unless that grant lies before the earliest deadline of all of them, in the one `Xact`. A part
//! whose deadline the keepers' lower bound reached is discarded at its owner and its payload keys retire
//! (`discard_lapsed_staged`), as every leased Stage first does.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_fold_persisted::{head::HeadState, history::{StagingRoot, StagingRootEdit}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_unit_store::cache::BufferPool;
use rtdb_tx::{anchors::{AnchorCommit, Attach, StageBindings, StageInstall}, publication::{Part, PartCell, PartKey, PublicationId}, transact::Receipt};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, labels::DecisionVisibility, timestamp::Timestamp, unit_digest::UnitDigest};
use rtdb_writer::publication::{
    Holding, PreparedStagePart, ProtectedStage, StagedPart, StagingGround, manifest_across,
};

use super::{AtRestHome, Sharded};
use crate::{DatabaseHeads, HomeLog, HomeView, ParticipantHeads, ShardRequest, StreamTail};

fn moved(message: &'static str) -> Anomaly { Anomaly::from_code(rtdb_writer::errors::STAGING_ROOT_MOVED, message) }

fn stage_binding_moved(error: Anomaly) -> Anomaly {
    if error.code == crate::errors::BINDING_MOVED { rtdb_tx::errors::binding_replan() } else { error }
}

/// What opens a Publish's witness and answer guards: home's database and the token keys its seals are made under.
pub(crate) struct GuardKeys {
    pub(crate) database: uuid::Uuid,
    pub(crate) tokens: Arc<dyn rtdb_keys::tokens::TokenKeyRing>,
}

impl Sharded {
    /// Reads the owners that run on other nodes as a follower reads a shard: through their own databases at their durable ends,
    /// with home's head at rest.
    fn remote_heads(&self, buffers: &Arc<BufferPool>) -> Result<DatabaseHeads> {
        let head = self.home_head().ok_or_else(|| moved("Home's writer runs while shards do"))?;
        let tail: Arc<dyn StreamTail> = Arc::clone(&self.log) as Arc<dyn StreamTail>;
        let view = Arc::new(AtRestHome { head, tail }) as Arc<dyn HomeView>;
        Ok(DatabaseHeads::new(Arc::clone(&self.own), view, Arc::clone(&self.memory), Arc::clone(buffers)))
    }

    /// The head of every owner a staged part may live at: home and every shard that owns cells. An owner whose writer runs here is
    /// read at its writer's head; one seated on another node at its durable head, once its seat has appended every edit home
    /// posted it, so an edit is built over a root that holds them. An owner running nowhere is refused retryably.
    async fn heads(&self, buffers: &Arc<BufferPool>) -> Result<BTreeMap<ShardId, HeadState>> {
        let placement = self.home.placement();
        let owners: BTreeSet<ShardId> =
            placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()).chain([ShardId::HOME]).collect();
        let mut heads = BTreeMap::new();
        let mut remote: Option<DatabaseHeads> = None;
        for shard in owners {
            if let Some(writer) = self.writers.get(&shard) {
                heads.insert(shard, writer.head().clone());
                continue;
            }
            if !self.seated_elsewhere(shard) {
                return Err(moved("A shard that owns cells runs neither here nor on its seat").with_context("shard", shard.0.into()));
            }
            self.home.staging_drained(shard).await?;
            let reads = match remote.take() {
                Some(reads) => reads,
                None => self.remote_heads(buffers)?,
            };
            heads.insert(shard, reads.durable_head(shard).await?.head);
            remote = Some(reads);
        }
        Ok(heads)
    }

    /// What each owner holds of `id`, read at its root.
    async fn holdings(ground: &StagingGround, heads: &BTreeMap<ShardId, HeadState>, id: &PublicationId) -> Result<BTreeMap<ShardId, Holding>> {
        let directory = ground.directory();
        let mut holdings = BTreeMap::new();
        for (shard, head) in heads {
            holdings.insert(*shard, directory.holding(head.meta.staging_root(), id).await?);
        }
        Ok(holdings)
    }

    /// Orders each owner's `edits`: an owner whose writer runs here appends its edit to its stream; one seated on another node has
    /// it posted to its seat's staging mail, and every post is waited on together. A seat acknowledges an edit it appended and one
    /// that no longer applied to its root, so the owner's durable head is read again and must hold the edit's result.
    ///
    /// A lease-bearing Stage or renewal passes its `lease_cutoff` (SHARD-v2 R37, R71), the strict bound its owner's append is granted
    /// before on the keepers' witnessed time: an owner here appends within it, and a seat is posted it with the edit, so a lease that
    /// lapsed before the owner ordered the edit is refused at the owner, seated here or elsewhere, never judged on a clock of home's.
    async fn commit_edits(
        &mut self, edits: Vec<(ShardId, StagingRootEdit)>, lease_cutoff: Option<Timestamp>, buffers: &Arc<BufferPool>,
    ) -> Result<()> {
        let mut posted = Vec::new();
        for (shard, edit) in edits {
            match self.writers.get_mut(&shard) {
                Some(writer) => writer.commit_staging_edit(edit, lease_cutoff).await?,
                None => {
                    let id = self.home.post_staging(shard, &edit, lease_cutoff)?;
                    posted.push((shard, id, edit));
                }
            }
        }
        if posted.is_empty() {
            return Ok(());
        }
        let reads = self.remote_heads(buffers)?;
        for (shard, id, edit) in posted {
            self.home.staging_settled(shard, id).await?;
            if reads.durable_head(shard).await?.head.meta.staging_root() != &edit.next {
                return Err(moved("The owner's staged-publication directory moved before its seat appended the edit")
                    .with_context("shard", shard.0.into()));
            }
        }
        Ok(())
    }

    /// K6 of a plain scoped erase (SHARD-v2 §5.1 K6, R56): discards, at every owner, each staged part that carries a unit of
    /// `closed`, as an edit of the owner's own staging root ordered on its stream, then retires the keys of the parts no owner's
    /// root names. Run once the erase's copies are folded (the writers are at rest); a Publish that erased already did this in
    /// its settlements. Idempotent: a repeat, or a replayed copy, finds no part left and edits nothing.
    pub(crate) async fn discard_closed_staged(
        &mut self, ground: &StagingGround, buffers: &Arc<BufferPool>, closed: &BTreeSet<UnitDigest>,
    ) -> Result<()> {
        if closed.is_empty() {
            return Ok(());
        }
        self.rest().await?;
        let heads = self.heads(buffers).await?;
        let removals = crate::staging::discard_closed_edits(ground, &heads, closed).await?;
        // The pages of every owner's edit are opened by the root that names them: their keyring is published first.
        ground.pages.finish().await?;
        self.commit_edits(removals, None, buffers).await?;
        // A repeat after a crash between the edit and the retirement settles the keys too.
        Self::retire_unheld(ground, &self.heads(buffers).await?).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_part(
        &mut self, ground: &StagingGround, buffers: &Arc<BufferPool>, id: &PublicationId, key: PartKey, expected: Option<Digest>, part: Part,
        protected: Option<ProtectedStage>,
    ) -> Result<StagedPart> {
        let placement = self.home.placement();
        let custodian = crate::part_custodian(&placement, key.cell);
        let bindings = if placement.mark_fold_state().placed_from() != 0 { part.stage_bindings() } else { StageBindings::new() };
        let directory = ground.directory();
        let heads = self.heads(buffers).await?;
        for (shard, head) in &heads {
            let meta = &head.meta;
            // A late Stage of an abandoned publication is refused while any owner retains its receipt, as at one owner.
            if directory.retains_abandonment(meta.staging_root(), id, meta.witnessed_lo()).await? {
                return Err(moved("The publication was abandoned"));
            }
            if *shard != custodian && directory.held_part(meta.staging_root(), id, &key).await?.is_some() {
                return Err(moved("A part a split left whole at two owners is fixed until its publication settles"));
            }
        }
        // A protected part's units attach at their anchors before it lands (R56 K2, K3, X12), and its decision fold set is
        // captured at its custodian once that attach's copies are folded there (K9, K10): the owner's closures, with the marks
        // the writer checked its units under.
        let heads = match &protected {
            Some(protected) => {
                self.attach_staged(key.cell, protected, &bindings).await?;
                self.heads(buffers).await?
            }
            None => heads,
        };
        let head = heads.get(&custodian).ok_or_else(|| moved("No writer of the part's owner runs"))?;
        // A lease-bearing part lands, or its lease is renewed, only at an append granted strictly before this bound: the new
        // deadline, and the deadline of the lease it renews where the part is held (R71). It is judged at the custodian's own
        // append on the keepers' witnessed time at home's grant (`commit_edits`), whether its writer runs here or on its seat.
        let tenancy = part.tenancy_stage(head.snapshot());
        let lease_cutoff = directory.stage_lease_cutoff(head.meta.staging_root(), id, &key, &part).await?;
        let prepared = match protected {
            None => PreparedStagePart::from(part),
            Some(protected) => {
                let placement = head.meta.shard_placement();
                let closed = head.snapshot().lineage_erasures();
                if let Some(unit) = protected.units.iter().find(|unit| {
                    let digest = UnitDigest::of(unit).0;
                    let proposal = rtdb_value::unit_digest::UnitAnchorKey::of(unit).ok()
                        .is_some_and(|anchor| bindings.contains_key(&anchor));
                    !proposal && (placement.is_unit_erased(&digest) || closed.closes(&digest))
                }) {
                    return Err(Anomaly::erased(unit.clone()));
                }
                PreparedStagePart::at_attach_grant(part, placement, protected.database_mark, protected.lineage)?
            }
        };
        let anchor_cell = crate::placement::parts::part_anchor_cell(key.cell);
        let (staged, edit) = directory.stage(head.meta.staging_root(), id, key, expected, prepared, ground.limit, head.meta.witnessed_lo()).await?;
        let heads = match edit {
            Some(edit) => {
                ground.pages.finish().await?;
                if bindings.is_empty() && tenancy.is_none() {
                    self.commit_edits(vec![(custodian, edit)], lease_cutoff, buffers).await?;
                    self.heads(buffers).await?
                } else {
                    let install = StageInstall::new(anchor_cell, custodian, edit, lease_cutoff, bindings, tenancy)?;
                    self.install_bound_stage(install, buffers).await?
                }
            }
            None => {
                if let Some(tenancy) = tenancy { tenancy.judge(head, head.cut().basis)?; }
                heads
            },
        };
        let manifest = manifest_across(&Self::holdings(ground, &heads, id).await?)?.ok_or_else(|| moved("The staged part is no longer held"))?;
        // A replacement detaches the part it replaced: its key is retired once no owner's root names it (R37).
        if expected.is_some() {
            Self::retire_unheld(ground, &heads).await?;
        }
        Ok(StagedPart { part: staged.part, manifest })
    }

    /// Attaches every unit `protected` carries before its part lands (SHARD-v2 §5.1 K2, K3, X12; R37): each unit at its anchor,
    /// with a marker at each cell its rows write and at `cell`'s anchor cell, where the part is staged, so the registered places
    /// contain the unit's staged parts as they contain its rows, and a scoped erase of the unit holds the part's custodian. One
    /// [`AnchorCommit::Stage`] with every lane running, so the `Xact` can hold its participants.
    /// Home coordinates a bound part, including when its custodian is seated elsewhere.
    /// An exact binding proposal on a frozen path parks internally and a settled proposal closure gives the typed refusal.
    /// Inert in a database that registers no unit: one never placed (N = 1).
    async fn attach_staged(&mut self, cell: PartCell, protected: &ProtectedStage, bindings: &StageBindings) -> Result<()> {
        if !self.home.placement().registers_units() {
            return Ok(());
        }
        let at = crate::placement::parts::part_anchor_cell(cell);
        let mut attaches: BTreeSet<Attach> = protected.registrations.iter().map(|(unit, cell)| Attach { unit: *unit, cell: *cell }).collect();
        attaches.extend(protected.anchor_keys.iter().map(|unit| Attach { unit: *unit, cell: at }));
        let commit = AnchorCommit::Stage { attaches: attaches.into_iter().collect(), bindings: bindings.clone() };
        let coordinator = if bindings.is_empty() { at } else { rtdb_value::cell::Cell::Home };
        match self.commit_anchors(coordinator, commit).await {
            Ok(_) => Ok(()),
            Err(error) => {
                let error = stage_binding_moved(error);
                let named = error.erased_unit()
                    .and_then(|digest| protected.units.iter().find(|unit| UnitDigest::of(unit).0.as_slice() == digest))
                    .cloned();
                Err(named.map_or(error, Anomaly::erased))
            }
        }
    }

    /// Waits for the custodian's directory copy before using its installed part in the reply.
    async fn install_bound_stage(&mut self, install: StageInstall, buffers: &Arc<BufferPool>) -> Result<BTreeMap<ShardId, HeadState>> {
        let owner = install.owner();
        let expected = install.edit().next.clone();
        self.commit_anchors(rtdb_value::cell::Cell::Home, AnchorCommit::InstallStage(install)).await.map_err(stage_binding_moved)?;
        let installed = async {
            loop {
                let heads = self.heads(buffers).await?;
                if heads.get(&owner).is_some_and(|head| head.meta.staging_root() == &expected) {
                    return Ok(heads);
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(rtdb_format::log_record::shard::SLOT_WINDOW_MAX, installed).await
            .map_err(|_| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The staged directory is incomplete"))?
    }

    /// Retires the key custody of every protected payload that no owner's staging root names (R37, SHARD-v2 R37, R57 §7), with
    /// `heads` read at every owner once each seat appended what home posted it ([`Self::heads`]). The roots of every owner are the
    /// evidence, so a part a handoff installed at its receiver, or one a seat staged, keeps its key wherever it lives now; the
    /// giver of a handoff retires its parts only once the receiver's `Adopted` is durable.
    async fn retire_unheld(ground: &StagingGround, heads: &BTreeMap<ShardId, HeadState>) -> Result<()> {
        let roots: Vec<StagingRoot> = heads.values().map(|head| head.meta.staging_root().clone()).collect();
        ground.pages.retire_unheld_payloads(&roots).await
    }

    pub(crate) async fn abandon_across(
        &mut self, ground: &StagingGround, buffers: &Arc<BufferPool>, id: &PublicationId, manifest: Digest, witnessed_lo: Timestamp,
        expires_at: Timestamp,
    ) -> Result<u64> {
        let heads = self.heads(buffers).await?;
        let holdings = Self::holdings(ground, &heads, id).await?;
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
        self.commit_edits(edits, None, buffers).await?;
        // The released parts' keys, and those of a release a repeat answers, retire against every owner's root as it is now.
        Self::retire_unheld(ground, &self.heads(buffers).await?).await?;
        Ok(released)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_publish_across(
        &mut self, ground: &StagingGround, buffers: &Arc<BufferPool>, guards: &GuardKeys, id: &PublicationId, manifest: Digest,
        tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, expiry: Option<Timestamp>, turn: rtdb_typed::reservation::Turn,
        edep_stamp: Option<u64>, edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
    ) -> Result<ShardRequest> {
        let heads = self.heads(buffers).await?;
        let holdings = Self::holdings(ground, &heads, id).await?;
        let home = self.writers.get(&ShardId::HOME).map(|writer| writer.head().clone())
            .ok_or_else(|| moved("Home's writer runs while shards do"))?;
        let request = ground.directory().prepare_publish_across(
            &holdings, id, manifest, tail.as_ref(), within, visibility.clone(), home.snapshot(),
        ).await?.with_edep_stamp(edep_stamp)?.with_edep_cover(edep_cover)?;
        // A placed Publish opens its seals in the ordered guard rounds, using the custody and authenticated heads already
        // held at rest (SHARD-v2 R42, R52). An unplaced Publish keeps the single log's admission path.
        let resting = crate::owner::reads::held::RestingAnswers { custody: self.held_custody(guards.database), heads };
        let request = if home.meta.shard_placement().is_absent() {
            request.open_adapter_witnesses(guards.database, guards.tokens.as_ref(), &resting).await
        } else {
            request.with_guard_opening(guards.database, Arc::clone(&guards.tokens), Arc::new(resting))
        };
        // SHARD-v2 §5.1 K1, K4-K6 (R56): a Publish whose terminal part erases by unit is one scoped erase `Xact`, the erase and the
        // parts' writes atomic at its one grant: its coordinator freezes the units, takes the scoped grant over their family, every
        // settling owner and every owner its rows land at, and puts the units' closure in every share, with each owner's
        // settlement and the removal of the other staged parts that carry a closed unit (`prepare_publish_across`). Only a
        // placed database, scoped from its first `Place`, has one; before it such a Publish is refused before any owner is held.
        let scoped = !crate::staging::scoped_erase_units(&request).is_empty();
        if scoped && !home.meta.shard_placement().scopes_erasure() {
            return Err(Anomaly::from_code(crate::errors::PUBLISH_SCOPED_ERASE,
                "A Publish that erases by unit needs its database placed, which scopes it"));
        }
        // The pages of every owner's settlement are opened by the share that installs them: their keyring is published first.
        ground.pages.finish().await?;
        // The owners the decision involves: every owner its rows land at, and every owner that settles. A publication all of
        // whose parts and rows lie at home is home's own decision, settled at home's view as at N = 1. An owner seated on another
        // node is a participant like any: its settlement was built over its durable head, and the coordinator judges it at that
        // owner's `v - 1` and installs it by the owner's copy of the `Xact`. A scoped erase is always the coordinator's `Xact`,
        // every settlement judged and installed in its owner's share, wherever the parts lie.
        let placement = home.meta.shard_placement();
        let settling: BTreeSet<ShardId> = request.owner_settlements().map(|owners| owners.keys().copied().collect()).unwrap_or_default();
        let mut involved: BTreeSet<ShardId> = crate::owner::writer::row_cells(&request, &home).into_iter()
            .map(|cell| placement.owner(cell).shard).chain(settling.iter().copied()).collect();
        // SHARD-v2 R73, R37, R57 §7: reaction edits the parts or the terminal carry edit every custody root and advance a cursor's
        // custody slots wherever they lie, so every custody owner is involved and the publication settles in the one reaction `Xact`
        // over all of them, its manifest with it; at home alone only while home holds every place.
        if crate::owner::writer::reacts(&request) {
            involved.extend(crate::owner::writer::custody_owners(placement));
        }
        // A visible global in a mixed publication keeps its Home anchor and takes the Home global plan in the
        // framed writer path. Local publications still settle directly on Home's own stream.
        // A binding miss can promote an otherwise local Publish to an attach Xact.
        // Keep the owner settlement available for routing when that happens.
        let binds = request.adapter_submit().is_some_and(|(_, submit)| submit.binding_points().next().is_some());
        let request = if !scoped && !binds && involved.iter().all(|shard| *shard == ShardId::HOME) {
            for (shard, settlement) in request.owner_settlements().into_iter().flatten() {
                crate::staging::judge_owner_settlement(&self.writers[shard].head().clone(), settlement, request.reader_scope_token())?;
            }
            request.settle_at_owner(ShardId::HOME)?
        } else {
            request
        };
        // SHARD-v2 R40: the assembled decision carries the publication's turn, so whichever owner or coordinator decides it asks
        // home's book before it holds an effect (a deferred or lapsed attempt withdraws the decision), at a remote owner or an
        // `Xact` as at home, and the turn ends with the receipt (`ShardWriter::finish_turns`).
        let request = request.with_turn(turn);
        Ok(match expiry {
            Some(expiry) => ShardRequest::Granted { transact: request, expiry },
            None => ShardRequest::admitted(request, visibility),
        })
    }

    pub(crate) async fn finish_publish_across(
        &mut self, ground: &StagingGround, buffers: &Arc<BufferPool>, receipt: Result<Receipt>,
    ) -> Result<Receipt> {
        self.rest().await?;
        self.enforce_flush().await?;
        let receipt = receipt?;
        use rtdb_typed::submit::{Evidence, Refusal};
        if !self.placement().is_absent()
            && matches!(&receipt.adapter, Some(Evidence::Unrecorded(cause))
                if matches!(cause.site_and_cause().1, Refusal::BindingConflict { .. } | Refusal::BindingClosed { .. }
                    | Refusal::BindingProposalExpired { .. } | Refusal::DescendantBindingUnread { .. } | Refusal::BindingProbeRetired))
        {
            // This decision released no parts. Return its original reference and carrier index.
            return Ok(receipt);
        }
        // The settled parts' keys retire once no owner's root names them: an owner whose copy is not durable yet still names
        // its parts, and a later verb retires them.
        Self::retire_unheld(ground, &self.heads(buffers).await?).await?;
        Ok(receipt)
    }

    /// Discards, at every owner, each staged part whose lease lapsed, as an edit of the owner's own staging root ordered on its
    /// stream, then retires the keys of the parts no owner's root names (SHARD-v2 R37, R71). A part is lapsed once the keepers'
    /// witnessed lower bound, read through home's log, has reached its deadline: every later grant lies at or past it, so no Publish
    /// can decide it again. Its stock returns to its owner and its payload keys retire with the roots that named them. A part without
    /// a lease never lapses. Idempotent, as the erase's K6 is: a repeat, or a seat that already appended the edit, finds none.
    /// Answers how many owners discarded a part.
    pub(crate) async fn discard_lapsed_staged(&mut self, ground: &StagingGround, buffers: &Arc<BufferPool>) -> Result<usize> {
        self.rest().await?;
        let witnessed_lo = self.log.commit_window(Timestamp::MIN).await?.0;
        let heads = self.heads(buffers).await?;
        let removals = crate::staging::discard_lapsed_edits(ground, &heads, witnessed_lo).await?;
        let lapsed = removals.len();
        // The pages of every owner's edit are opened by the root that names them: their keyring is published first.
        ground.pages.finish().await?;
        self.commit_edits(removals, None, buffers).await?;
        // The keys of a lapse a crash left half done retire here too: every key no owner's root names retires.
        Self::retire_unheld(ground, &self.heads(buffers).await?).await?;
        Ok(lapsed)
    }
}
