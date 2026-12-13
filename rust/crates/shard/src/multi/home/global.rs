//! R114 takes a framed Home grant with a full owner gate on the landed Xact path.

use super::*;

/// A Home-coordinated decision request. The coordinator resolves its guarded effects at the granted predecessor.
pub(super) struct GlobalPlan(XactAsk);

impl GlobalPlan {
    pub(super) fn new(ask: XactAsk) -> Result<Self> {
        if ask.shard != ShardId::HOME || ask.scoped.is_some() || ask.span.is_some() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "A mixed global is a Home Xact with its own owner set"));
        }
        Ok(Self(ask))
    }

    /// Every active owner takes a hold until X.19 can order terminals and the Combined outcome for non-holders.
    pub(super) fn check_owners(ask: &XactAsk, placement: &ShardPlacement) -> Result<()> {
        if !crate::owner::writer::custody_owners(placement).all(|owner| ask.participants.contains(&owner)) {
            return Err(stale("A mixed global must hold the current owners"));
        }
        Ok(())
    }
}

impl Home {
    /// Orders the global and its placed effects at the single Xact version.
    /// The Home writer judges and submits the framed decision by the ordinary Xact path.
    pub(super) async fn commit_global(&self, plan: GlobalPlan) -> Result<Granted> {
        match self.grant_xact_progress(plan.0, false, None).await? {
            Some(crate::EraseGrant::Framed(granted)) => Ok(granted),
            _ => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                "A mixed global takes a framed grant at Home")),
        }
    }
}

impl HomeState {
    /// A20 and X2 also cover owners whose only effect is to fold the replicated global.
    pub(super) fn global_prefix_ready(&self, v: Version) -> bool {
        let Some(owners) = self.xacts.global_participants(v) else { return true };
        let before = Version(v.0.saturating_sub(1));
        !self.xacts.undecided_below(v) && owners.iter().filter(|&&owner| owner != ShardId::HOME).all(|owner| {
            !self.xacts.open_through(*owner, before)
                && self.outstanding.get(owner).is_none_or(|versions| versions.range(..v).next().is_none())
        })
    }

    /// A durable copy still needs to be folded. The writer retries the grant after catching up to the copy's own stream frame.
    pub(super) fn require_global_copy_folded(&self, shard: ShardId, after: Version) -> Result<()> {
        if self.unfolded_global_copy(shard, after)?.is_some() {
            return Err(stale("The owner must fold its mixed global copy before taking a later grant"));
        }
        Ok(())
    }

    fn unfolded_global_copy(&self, shard: ShardId, after: Version) -> Result<Option<Version>> {
        for frame in self.forwarded.get(&shard).into_iter().flatten().filter(|frame| frame.version > after) {
            if let Record::Shard(record @ ShardRecord::Copy { .. }) = &frame.record
                && let Some(v) = global_share(record)?
            {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }

    /// Ship older globals with the copy. A later global must fold after the mixed decision, even if its own frame is earlier
    /// than the copy's physical frame.
    pub(super) fn global_copy_ceiling(&self, shard: ShardId, after: Version) -> Result<Option<Version>> {
        Ok(self.xacts.awaiting_global(shard).into_iter().chain(self.unfolded_global_copy(shard, after)?).min())
    }
}

/// Identifies a committed global share in the existing placed-only Xact or Copy record.
pub(in crate::multi) fn global_share(record: &ShardRecord) -> Result<Option<Version>> {
    let Some((v, share)) = record.share_of() else { return Ok(None) };
    let rtdb_tx::transact::TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(share, &rtdb_shard_proof::PlacedRecordFacts)?;
    let opening = crate::write::receipt::open_xact_receipt(tx.receipt())?;
    Ok((tx.carries_r114_global() && tx.anchor().is_home()
        && opening.is_some_and(|opening| opening.coordinator == ShardId::HOME.0)).then_some(Version(v)))
}

/// Table placements in a mixed decision are visible at the Xact's version.
pub(super) fn placement_version(frame: Version, record: &Record) -> Version {
    match record {
        Record::Shard(ShardRecord::Xact { v, .. }) => Version(*v),
        _ => frame,
    }
}
