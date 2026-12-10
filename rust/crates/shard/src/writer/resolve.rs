//! A fork family member's resolution of a family erase on a sharded database (SHARD-v2 §1 A13, §5 V6′, R5c).
//!
//! Every live member of a fork family resolves each erase by unit its family's root issued, in its own log
//! (`spec/erasure.allium` `EveryMemberResolvesTheFamilyErase`). A sharded database is one family member whose own log is
//! the one version line, so:
//!
//! - **Home owns the resolution.** [`ShardWriter::resolve_family`] appends it as a record of home's stream at a version
//!   `vg`, a global of the visible class (it carries `Effect::FamilyErase`, which masks), so it gates every grant to a
//!   shard other than home until that shard folded it (V6′, A13), and its append waits until every `Xact` below `vg` is
//!   decided (A20): no cross-shard transaction spans it.
//! - **Closure is log order.** A write decided on any shard at a version below `vg` is erased by the resolution; one
//!   above `vg` meets the unit closed at `vg` in the shard's erased-units ledger and is refused `Erased{unit}`. Every
//!   shard closes the resolution's units at `vg` when it folds the record ([`ShardWriter::apply_global`]).
//! - **The unit seek spans every shard.** The decision reads the `units` index entries and the rows they name on every
//!   shard at `vg − 1` ([`cross::resolve_kernel_across`]), so the versions it erases are those of every shard's own
//!   rows, not home's alone. Each shard folds the record's effects on the rows it owns ([`ShardWriter::fold_resolution`]).
//! - **A shard other than home waits.** Before a batch, a shard that sees a family erase its member has not resolved yet
//!   takes what home forwarded, and if home has not resolved yet refuses the batch retryably
//!   ([`FAMILY_ERASE_UNRESOLVED`](rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED)); home resolves before its own batch.
//!
//! At N = 1 no shard writer exists, and the unsharded writer resolves as before.

use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_core::erasure::FamilyErase;
use rtdb_fold_persisted::{catalog::Admission, persisted::ReadSet};
use rtdb_tx::{
    request::{FamilyResolution, Request},
    transact::{Decision, Receipt, ResolvedTransact, TransactionRecord},
};
use rtdb_unit_store::crypt::tokens::VerifiedClaims;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use super::super::port::{
    FrameBatch, Ask, GrantAsk, Granted, ShardFrame, ShardGrant, is_definite, is_stale,
};
use super::{READMISSIONS, ShardWriter, cross};

impl ShardWriter {
    /// Holds the member's family erases before a batch (SHARD-v2 §5, R5c): home resolves each it has not resolved,
    /// appending the resolution as a gating global; a shard other than home takes what home forwarded and, where home
    /// has not resolved yet, refuses the batch retryably. A member whose chain issued no erase by unit owes nothing.
    pub(super) async fn hold_family_resolved(&mut self) -> Result<()> {
        let owed = self.erasures.unresolved();
        // SHARD-v2 §5.1 K12: a member that scopes its erases resolves each family erase by its derived erase, driven by the
        // erase's due, and no batch waits on it: a row of the unit landing meanwhile is masked by the issuer's entry and
        // erased by the derived erase.
        if owed.is_empty() || self.head().meta.shard_placement().scopes_erasure() {
            return Ok(());
        }
        if self.shard == ShardId::HOME {
            for erase in owed {
                if self.family_resolved.contains(&(erase.issuer, erase.position)) {
                    continue;
                }
                let key = (erase.issuer, erase.position);
                self.resolve_family(&FamilyResolution { erase }).await?;
                self.family_resolved.insert(key);
            }
            return Ok(());
        }
        if self.awaits_home_resolution(&owed) {
            // The resolution is a global, which a grant ships; a writer that asks no grant while it refuses would never
            // see it, so it takes what home forwarded first.
            self.catch_up().await?;
        }
        if self.awaits_home_resolution(&owed) {
            return Err(Anomaly::from_code(rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED,
                "Home has not yet resolved an erase by unit this database's fork family root issued"));
        }
        Ok(())
    }

    /// Whether home's resolution of one of `owed` is not folded on this shard yet: a resolution closes each unit it
    /// names in the shard's erased-units ledger at its own version, so a unit still open is one home has not resolved.
    fn awaits_home_resolution(&self, owed: &[FamilyErase]) -> bool {
        super::super::family::awaits_resolution(owed, self.head().meta.shard_placement())
    }

    /// Resolves the family erase `resolution` names on home's own stream, as a global record of the visible class at a
    /// version of its own, and answers its receipt: the record of an earlier resolution of the same erase when home
    /// appended one. Only home appends a resolution (SHARD-v2 R5c).
    pub async fn resolve_family(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        if self.shard != ShardId::HOME {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "Only home appends a family erase's resolution"));
        }
        // SHARD-v2 §5.1 K12: a member that scopes its erases resolves by its derived erase, a write-free scoped `Xact`.
        if self.head().meta.shard_placement().scopes_erasure() && self.peers.is_some() {
            return self.derive_erase(resolution).await;
        }
        let mut readmissions = 0;
        loop {
            self.settle().await?;
            match self.resolve_family_once(resolution).await {
                Ok(receipt) => return Ok(receipt),
                Err(error) => {
                    self.pipeline.withdraw();
                    // Anything but a definite refusal leaves the outcome unknown.
                    self.uncertain |= !is_definite(&error);
                    let retry = is_stale(&error) && readmissions < READMISSIONS && match self.catch_up().await {
                        Ok(()) => !self.fenced(),
                        Err(_) => false,
                    };
                    if !retry {
                        return Err(error);
                    }
                    readmissions += 1;
                }
            }
        }
    }

    /// One attempt at the resolution: the grant that keeps the V6′ gate shut through its version, the decision reading
    /// every shard at `vg − 1`, the append, and the acknowledgement.
    async fn resolve_family_once(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        self.fold_witnessed()?;
        let mut admission = self.admit_quota(0, 0, true).await?;
        let floor = (self.clock)();
        let _requested = self.progress.request();
        let ask = GrantAsk {
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: Version(self.pipeline.durable().cut().basis.position()),
            asks: vec![Ask { floor, time: rtdb_tx::system_time::TimeReq::Observed(floor.0), window: rtdb_tx::time_window::TimeWindow::OPEN, global: true }],
        };
        let granted = self.port.grant(ask).await?;
        let grant = granted.grants.first().copied()
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every ask"))?;
        let versions: Vec<Version> = std::iter::once(grant.version).chain(grant.terminal).collect();
        let decided = self.decide_resolution(&granted, grant, &mut admission, resolution).await;
        let (key, _) = resolution.retry();
        match decided {
            Ok(Decision::Append { position, entry }) if position == grant.version.0 => {
                let before = self.stream_applied();
                let batch = FrameBatch { terms: Default::default(),
                    shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
                    frames: vec![ShardFrame::sections(grant.version, entry)], released: grant.terminal.into_iter().collect(),
                };
                let receipts = match self.port.submit(batch).await {
                    Ok(Some(bound)) => {
                        self.note_frame(bound.through, bound.lsn);
                        let receipts = self.pipeline.acknowledge(bound.through.0)?;
                        self.settle_live();
                        receipts
                    }
                    Ok(None) => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appended no resolution")),
                    Err(error) if is_definite(&error) => return Err(error),
                    // The outcome is unknown: home fences this writer's epoch and reads its stream back, so what landed is
                    // answered and the rest never will.
                    Err(error) => match self.reopen_lost(before).await {
                        Ok(landed) => landed,
                        Err(_) => return Err(error),
                    },
                };
                rtdb_writer::writer::receipt_for(receipts, grant.version.0, &key.key)
            }
            Ok(Decision::Append { .. }) => {
                self.release_granted(versions).await;
                Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision appends at the version it was granted"))
            }
            Ok(Decision::Answer(receipt)) => {
                self.release_granted(versions).await;
                Ok(receipt)
            }
            Ok(Decision::NotYet { .. } | Decision::NeedReads(_)) => {
                self.release_granted(versions).await;
                Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A resolution decides at its grant"))
            }
            Err(error) => {
                self.release_granted(versions).await;
                Err(error)
            }
        }
    }

    /// Decides `resolution` at `grant`, reading every shard at the version below it ([`cross::resolve_kernel_across`]).
    async fn decide_resolution(
        &mut self, granted: &Granted, grant: ShardGrant, admission: &mut Admission, resolution: &FamilyResolution,
    ) -> Result<Decision> {
        self.take_granted(granted).await?;
        self.check_grant(&grant)?;
        let buffers = Arc::clone(&self.buffers);
        let memory = Arc::clone(self.pipeline.durable().memory());
        let peers = cross::peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, grant.time.ok(), memory, std::collections::BTreeSet::from([self.shard]));
        let kernel = Request::Resolve(resolution.clone());
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(grant.frame(), grant.witnessed_lo, Timestamp::MIN, &claims);
        cross::resolve_kernel_across(&mut self.pipeline, &buffers, peers, self.shard, &kernel, admission,
            |pipeline, reads: &ReadSet| rtdb_writer::writer::into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?)).await
    }

    /// Releases the versions of a grant that wrote nothing, so home's gate does not wait on them. A release that does
    /// not land leaves the writer uncertain: its next request takes what home holds.
    pub(super) async fn release_granted(&mut self, versions: Vec<Version>) {
        self.pipeline.withdraw();
        let batch = FrameBatch { terms: Default::default(),
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames: Vec::new(), released: versions,
        };
        if let Err(error) = self.port.submit(batch).await {
            self.uncertain |= !is_definite(&error);
        }
    }

    /// Folds a resolution `tx`, home's global record at `version`, into this shard's own rows: the effects on the rows
    /// the shard owns by its placement map, at the record's version (SHARD-v2 R5c). The shard's receipt row is home's.
    /// A shard that owns none of the rows the resolution erases has nothing to fold, and a record at or below the head
    /// folded already.
    pub(super) async fn fold_resolution(&mut self, tx: &ResolvedTransact, version: Version) -> Result<()> {
        if self.shard == ShardId::HOME
            || rtdb_tx::erased_units::resolved_by(tx.effects()).is_empty()
            || version.0 <= self.pipeline.durable().cut().basis.position()
        {
            return Ok(());
        }
        let placement = self.head().meta.shard_placement().clone();
        let own = self.shard;
        let retained = tx.retaining_places(self.head(), &rtdb_tx::transact::OwnedBy { placement: &placement, shard: own })?.with_kept_owner(own);
        if !retained.erases() {
            return Ok(());
        }
        self.pipeline.withdraw();
        self.pipeline.durable_mut().apply_prefetched(&self.buffers, version.0, TransactionRecord::Tx(retained)).await?;
        self.pipeline.withdraw();
        Ok(())
    }

    /// Folds what `tx`, home's global record at `version`, does to the escrowed-bound blocks lying at this shard (SHARD-v2 R59): a
    /// definition that ends a bound deletes each of its blocks where the block's key names, so this shard deletes its own as it folds
    /// the definition, at the record's version, before any later version. A resolution folds its blocks with its rows
    /// ([`Self::fold_resolution`]); home applies its own record whole; a record at or below the head folded already.
    pub(super) async fn fold_bound_blocks(&mut self, tx: &ResolvedTransact, version: Version) -> Result<()> {
        let folded = self.pipeline.durable().cut().basis.position();
        if self.shard == ShardId::HOME || !rtdb_tx::erased_units::resolved_by(tx.effects()).is_empty() || version.0 <= folded {
            return Ok(());
        }
        let Some(blocks) = tx.bound_blocks_at(self.shard)? else { return Ok(()) };
        self.pipeline.withdraw();
        self.pipeline.durable_mut().apply_prefetched(&self.buffers, version.0, TransactionRecord::Tx(blocks)).await?;
        self.pipeline.withdraw();
        Ok(())
    }
}
