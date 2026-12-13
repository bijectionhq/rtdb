use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{HolderSlots, ShareKind};
use rtdb_value::error::{Anomaly, Result};

/// Each participant's role in the `Xact` of one framed grant (R87 X.37.1): the coordinator's own share is its `Coordinator`
/// share, and every other participant is a `Holder` at the slots Home's take reserved for it, which the grant reply carries.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ShareRoles<'a> {
    coordinator: ShardId,
    holders: &'a BTreeMap<ShardId, HolderSlots>,
}

impl<'a> ShareRoles<'a> {
    pub(crate) fn new(coordinator: ShardId, holders: &'a BTreeMap<ShardId, HolderSlots>) -> Self {
        Self { coordinator, holders }
    }

    pub(crate) fn coordinator(&self) -> ShardId { self.coordinator }

    /// The kind of `shard`'s share. A participant other than the coordinator without reserved slots has no share an `Xact` can
    /// carry: Home's reply names every holder's slots.
    pub(crate) fn kind(&self, shard: ShardId) -> Result<ShareKind> {
        if shard == self.coordinator {
            return Ok(ShareKind::Coordinator);
        }
        self.holders.get(&shard).map(|slots| ShareKind::Holder(*slots)).ok_or_else(|| Anomaly::from_code(
            rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A holder of a framed grant has its slots from Home's take",
        ).with_context("shard", shard.0.into()))
    }

    /// Checks that every participant has a role: without one, no `Xact` of the grant could be written, a `Refuse` included.
    pub(crate) fn cover(&self, participants: &BTreeSet<ShardId>) -> Result<()> {
        participants.iter().try_for_each(|&shard| self.kind(shard).map(drop))
    }
}
