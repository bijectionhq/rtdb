//! A scoped erase's coordinator (SHARD-v2 §5.1 K4, K5, K6, K12, R56): an erase by unit in a database that scopes its erases,
//! and a fork member's derived erase, are each one `Xact` scoped to the owners of the units' family, never a gating global.
//!
//! 1. **Freeze (K4).** The coordinator freezes every unit's anchor under the erase's plan ([`AnchorCommit::Freeze`]): an attach
//!    at or above the freeze is refused, so the family's registered places (`Fam`) are exact from it on.
//! 2. **Family.** It reads each anchor at its owner after the freeze: `Fam` is the union of their places.
//! 3. **Scoped grant (K5).** It asks home a framed grant naming every owner of `Fam` and of the anchors
//!    ([`crate::multi::home::scoped_owners`]), with the owners of every cell its transaction writes, stages, guards, reads or
//!    claims; home writes `ScopedGrant` durably before any hold or the reply. A transaction may write beside its erase on any
//!    owner, each write guarded at its owner at `v − 1` (R71): an owner it only guards, reads or claims takes part too, with a
//!    share of the closure alone, so the one `Xact` carries every leg and every participant copies it (X3, X7).
//! 4. **Decision and copies (K6).** It decides over every participant's reads at `v − 1`: each unit's freeze must stand there
//!    (the decision refuses otherwise, retryably) and closes at its anchor; every participant's share carries the units'
//!    closure ([`ShardWriter::close_shares`]), which its copy folds at `v` atomically with its writes.
//! 5. **Entry (K7, K8).** Home writes the erase's entry from its `Xact` in version order, and the acknowledgement waits for the
//!    mask (the writer's plane, `ledger_scoped_erase`).
//!
//! A member's derived erase (K12) is the same `Xact` with no write of its own: the member's resolution kernel, whose units the
//! family erase names, its plan its resolution key's, its scope naming the family erase it resolves. Nothing here runs at
//! N = 1, nor in a database never placed, which is not scoped yet.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::log_record::shard::{ScopedErase, Share, ShardId};
use rtdb_fold_persisted::history::anchor_cell;
use rtdb_tx::{anchors::{AnchorCommit, scoped_plan}, request::{FamilyResolution, Request}, transact::{OwnedBy, Receipt, TransactionRecord}};
use rtdb_value::{cell::Cell, coord::Version, error::{Anomaly, Result}, id::Place, unit_digest::UnitDigest};

use crate::port::ScopedAsk;
use super::{ShardWriter, cross, entry::Ready, row_cells};

impl ShardWriter {
    /// The units `ready` erases where this writer coordinates scoped erases (SHARD-v2 §5.1 K1): a typed submission that erases
    /// by unit, in a placed database, scoped from its first `Place`, on a writer with peers to read the family through. `None` for
    /// every other request, which runs as before.
    pub(super) fn scoped_erase_of(&self, ready: &Ready<'_>) -> Option<Vec<Vec<u8>>> {
        if self.peers.is_none() || !self.head().meta.shard_placement().scopes_erasure() {
            return None;
        }
        let (_, submit) = ready.transact.adapter_submit()?;
        let units = submit.erased_units();
        (!units.is_empty()).then(|| units.into_iter().collect())
    }

    /// Runs `ready`, an erase by unit of `units` with any writes beside it, as one scoped `Xact` (SHARD-v2 §5.1 K4 to K6) and
    /// answers its receipt; the acknowledgement's wait for the mask is the plane's.
    pub(super) async fn transact_scoped(&mut self, ready: &Ready<'_>, units: &[Vec<u8>]) -> Result<Receipt> {
        let digests: Vec<[u8; 32]> = units.iter().map(|unit| UnitDigest::of(unit).0).collect::<BTreeSet<_>>().into_iter().collect();
        let scoped = self.freeze_family(digests, scoped_plan(&ready.transact.key), None).await?;
        let placement = self.head().meta.shard_placement().clone();
        let mut participants = self.scoped_participants(&scoped);
        participants.extend(row_cells(&ready.transact, self.head()).into_iter().map(|cell| placement.owner(cell).shard));
        // K5 (R71): every owner of a cell the transaction guards, reads or claims holds too, a split place's every owner among
        // them (R57 §5), so its guards are judged on held owners and the one `Xact` carries the erase beside every leg.
        participants.extend(self.scoped_read_owners(ready).await);
        // A Publish that erases by unit settles every owner that holds a part of it or a part its erase discards (R37, K6).
        participants.extend(ready.transact.owner_settlements().into_iter().flat_map(|settlements| settlements.keys().copied()));
        // A Publish that erases by unit and carries reaction edits reaches every custody owner too, each applying them in its share
        // (R73, R57 §1, §7).
        if super::reacts(&ready.transact) {
            participants.extend(super::custody_owners(&placement));
        }
        self.transact_cross_from(cross::CrossWork::Scoped { ready, scoped: &scoped }, participants, 0).await
    }

    /// A fork member's derived erase of the family erase `resolution` names (SHARD-v2 §5.1 K12): a write-free scoped `Xact`
    /// inside this member, K2 to K8 alike, whose decision is the member's resolution, erasing the versions of its own history
    /// that carry one of the units. Its rows of the units that land within one append round after the issuer's
    /// acknowledgement are masked by the issuer's entry (R52) and erased by this one.
    pub(crate) fn derive_erase<'a>(&'a mut self, resolution: &'a FamilyResolution) -> futures::future::BoxFuture<'a, Result<Receipt>> {
        // A freeze orders through admission, which also holds the family.
        Box::pin(async move {
            let (key, _) = resolution.retry();
            let units: Vec<[u8; 32]> = resolution.erase.units.iter().copied().collect();
            let resolves = Some((resolution.erase.issuer, resolution.erase.position));
            let scoped = self.freeze_family(units, scoped_plan(&key.key), resolves).await?;
            let participants = self.scoped_participants(&scoped);
            let kernel = Request::Resolve(resolution.clone());
            let planned = self.family.mark();
            self.transact_cross_from(cross::CrossWork::Router { kernel: &kernel, planned: &planned, scoped: Some(&scoped) }, participants, 0).await
        })
    }

    /// Freezes `units` under `plan` (K4) and reads their family after the freeze: the scope a scoped grant asks for.
    async fn freeze_family(&mut self, units: Vec<[u8; 32]>, plan: [u8; 32], resolves: Option<([u8; 16], u64)>) -> Result<ScopedAsk> {
        // The owners' clears are armed before the freeze is decided (K4, R56), so a coordinator that dies after it leaves them a due.
        self.arm_freeze_clears(&units).await?;
        let frozen = self.commit_anchors(AnchorCommit::Freeze { plan, units: units.clone() }).await?;
        let (places, anchors) = self.family_of(&units, Version(frozen.basis.position())).await?;
        Ok(ScopedAsk { scope: ScopedErase { units, plan, resolves }, places, anchors })
    }

    /// The owners of the cells `ready` guards, reads or claims (K5, R71): its typed guards' and conditions' places, and its
    /// claims' footprints.
    async fn scoped_read_owners(&self, ready: &Ready<'_>) -> BTreeSet<ShardId> {
        let placement = self.head().meta.shard_placement();
        let mut owners = ready.transact.adapter_submit()
            .map(|(_, submit)| rtdb_tx::typed::spread::reach(self.head().snapshot(), submit).read_owners(placement))
            .unwrap_or_default();
        if ready.transact.claims().next().is_some() {
            let opened = self.claims.open(ready.transact.claims().cloned().collect()).await;
            owners.extend(crate::placement::footprint::footprint_owners(&*opened, ready.transact.claims(), self.head()));
        }
        owners
    }

    /// The owners a scoped erase holds by this writer's placement map, this writer among them (K5).
    fn scoped_participants(&self, scoped: &ScopedAsk) -> BTreeSet<ShardId> {
        let mut participants = crate::multi::home::scoped_owners(self.head().meta.shard_placement(), scoped);
        participants.insert(self.shard);
        participants
    }

    /// Orders `commit`, a change of the anchors of its units (SHARD-v2 §5.1 K4), and answers its receipt: on this shard's own
    /// stream where it owns every anchor, otherwise as one `Xact` with their owners, each anchor read at its owner at `v − 1`.
    pub(crate) async fn commit_anchors(&mut self, commit: AnchorCommit) -> Result<Receipt> {
        let placement = self.head().meta.shard_placement();
        let mut owners: BTreeSet<ShardId> = commit.units().iter().map(|unit| placement.owner(anchor_cell(unit)).shard).collect();
        // A registration lands each marker at the owner of its cell, home's own for the first split's scan, a Stage's cells'
        // owners for a protected part (R37): each takes part even where it owns no anchor.
        if commit.is_first_split_scan() {
            owners.insert(self.shard);
        }
        if let AnchorCommit::Stage { attaches } = &commit {
            owners.extend(attaches.iter().map(|attach| placement.owner(attach.cell).shard));
        }
        let kernel = Request::Anchors(commit);
        let planned = self.family.mark();
        if owners.iter().all(|owner| *owner == self.shard) {
            return self.commit_router_kernel(planned, kernel).await;
        }
        owners.insert(self.shard);
        self.transact_cross_from(cross::CrossWork::Router { kernel: &kernel, planned: &planned, scoped: None }, owners, 0).await
    }

    /// The registered places of `units`' family and their anchors' cells, each anchor read at its owner once the freeze at
    /// `frozen` is in its state: a place can only be added below the freeze, so these are `Fam` at every later version.
    async fn family_of(&mut self, units: &[[u8; 32]], frozen: Version) -> Result<(BTreeSet<Place>, BTreeSet<Cell>)> {
        let placement = self.head().meta.shard_placement().clone();
        let memory = Arc::clone(self.pipeline.durable().memory());
        let buffers = Arc::clone(&self.buffers);
        let peers = crate::owner::reads::peers::peer_context(self.peers.as_ref(), &self.port, self.shard, Version(frozen.0.saturating_add(1)), memory, BTreeSet::from([self.shard]));
        let (mut places, mut anchors) = (BTreeSet::new(), BTreeSet::new());
        for unit in units {
            let cell = anchor_cell(unit);
            anchors.insert(cell);
            let owner = placement.owner(cell).shard;
            let anchor = if owner == self.shard {
                self.head().meta.shard_placement().unit_scopes().anchor(unit).cloned()
            } else {
                let peers = peers.as_ref().ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                    "A scoped erase reads its family at another shard's anchor and has no peers to read it through"))?;
                let (state, _) = peers.state_at(owner, &buffers).await?;
                state.head().meta.shard_placement().unit_scopes().anchor(unit).cloned()
            };
            places.extend(anchor.into_iter().flat_map(|anchor| anchor.places));
        }
        Ok((places, anchors))
    }

    /// `shares` with the closure of `units` in every participant's share (SHARD-v2 §5.1 K6): a participant that writes nothing
    /// takes a share of the closure alone, derived from the coordinator's own share, so every holder of the family folds the
    /// closure at `v`, and none is a reader that copies nothing.
    pub(super) fn close_shares(&self, shares: Vec<Share>, participants: &BTreeSet<ShardId>, units: &[[u8; 32]]) -> Result<Vec<Share>> {
        let decode = |payload: &[u8]| -> Result<rtdb_tx::transact::ResolvedTransact> {
            let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)?;
            Ok(tx)
        };
        let own = shares.iter().find(|share| share.shard == self.shard)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A scoped erase's coordinator holds a share"))?;
        let base = decode(&own.payload)?;
        let placement = self.head().meta.shard_placement().clone();
        let mut closed = Vec::with_capacity(participants.len());
        for &shard in participants {
            // A participant with no share of its own settles no staged part: the coordinator's settlement is its own (R37). It keeps
            // of the coordinator's share what a share keeps, a held copy and its entries at their source row's cell (R33, R75).
            let share = match shares.iter().find(|share| share.shard == shard) {
                Some(share) => decode(&share.payload)?,
                None => base.retaining_places_and_routers(self.head(), &OwnedBy { placement: &placement, shard }, self.typed_places)?
                    .with_owner_staging(None),
            };
            let share = share.with_closure(units)?;
            closed.push(Share { shard, payload: TransactionRecord::Tx(share).encode()?.to_vec() });
        }
        Ok(closed)
    }
}
