//! The shard runtime's system `Xact`s (SHARD-v2 R59): an internal request the runtime issues as a transaction outside any client
//! submission, to move escrowed bounds.
//!
//! - **One path.** A system `Xact` is a typed submission of one [`Mutation::MoveBounds`](rtdb_typed::submit::Mutation::MoveBounds)
//!   under [`SYSTEM_PRINCIPAL`], run by [`ShardWriter::run`] as a client's write is: decided by the same commit judge, ordered by the
//!   same grant, recorded by the same `Xact` (X1 to X10) under the same receipt key, so a movement whose outcome was lost resolves
//!   as any other transaction's. A movement that writes a row another shard holds (the parent at `Home`, another owner's block)
//!   answers [`BOUND_ELSEWHERE`](rtdb_tx::errors::BOUND_ELSEWHERE) at this shard and re-runs as an `Xact` with those shards
//!   ([`ShardWriter::replan_bound_spends`]); at N = 1 every row is home's and it is a local commit at `Home`.
//! - **A system origin.** Its origin is a [`SystemOrigin`] (an escrow borrow, a reclaim, a fold), never a client identity: no
//!   client principal derives [`SYSTEM_PRINCIPAL`], the adapter refuses the mutation on its wire, and the judge refuses it under any
//!   other principal or beside any other operation.
//! - **Only the escrow's rows.** It writes `sys.bounds` and `sys.bound_blocks` alone, which no label reads: a client sees a system
//!   `Xact` only through its ordinary reads of the totals the bounds govern, which it leaves unchanged.

use rtdb_budget::escrow::bound::BlockRow;
use rtdb_fold_persisted::{history::PlacedRange, persisted::{ReadKey, prefetch}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::{GuardedWrite, Receipt};
use rtdb_typed::{
    bound,
    model::{Row, TableDef},
    submit::{SYSTEM_PRINCIPAL, Submit, SystemOrigin},
};
use rtdb_value::{coord::{DatabaseId, LogId}, error::Result, id::Place};
use sha2::{Digest as _, Sha256};

use super::{ShardRequest, ShardWriter};

/// One block of a bound as the shard holding it reads its row: the bound's identity, its owner and the block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HeldBlock {
    pub(crate) bound: [u8; 32],
    pub(crate) owner: u64,
    pub(crate) block: BlockRow,
}

impl ShardWriter {
    /// Runs `origin` as a system `Xact` and answers its receipt: applied, validated (nothing moved), or a refusal the judge gave,
    /// `CapacityExceeded` for a borrow that does not fit once no other owner holds any headroom.
    pub(crate) async fn system_xact(&mut self, origin: SystemOrigin) -> Result<Receipt> {
        let database = LogId::of(DatabaseId(self.head().cut().basis.database_id())).bytes();
        let retry_key = self.system_retry_key();
        let mut write = GuardedWrite::adapter(SYSTEM_PRINCIPAL, Submit::system(database, retry_key, origin));
        write.anchor = self.own_anchor();
        self.run(&[ShardRequest::Plain(write)]).await.remove(0)
    }

    /// A fresh receipt key for this writer's next movement: its writer instance and its sequence, so no two movements share one, and
    /// a movement resolved after a lost outcome is the one transaction it was.
    fn system_retry_key(&mut self) -> Vec<u8> {
        self.system_sequence += 1;
        let mut digest = Sha256::new();
        digest.update(b"rtdb.shard/system-xact\0");
        digest.update(self.shard.0.to_be_bytes());
        digest.update(self.epoch.to_be_bytes());
        digest.update(self.system_nonce);
        digest.update(self.system_sequence.to_be_bytes());
        digest.finalize().to_vec()
    }

    /// The anchor of this shard's own system `Xact`s: `Home` for home, else a place whose anchor cell it owns, so it coordinates them.
    fn own_anchor(&self) -> Place {
        if self.shard == ShardId::HOME {
            return Place::Home;
        }
        let placement = self.head().meta.shard_placement();
        self.places().into_iter().filter_map(|range| match range {
            PlacedRange::Prefixes { start, .. } => Some(Place::At(start.to_be_bytes())),
            PlacedRange::Cells { start, .. } => Some(Place::At(((start >> 32) as u32).to_be_bytes())),
            PlacedRange::Home => None,
        }).find(|place| placement.owner(place.anchor_cell()).shard == self.shard).unwrap_or(Place::Home)
    }

    /// The rows of `table`, `sys.bounds` or `sys.bound_blocks`, this shard's head holds.
    pub(crate) async fn stored_bound_rows(&mut self, table: &TableDef) -> Result<Vec<Row>> {
        let head = self.pipeline.durable().head().clone();
        let reference = table.table.table_ref();
        let keys = std::collections::BTreeSet::from([ReadKey::Range { table: reference.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let mut admission = self.admit_quota(0, 0).await?;
        let stored = prefetch(&head, &self.buffers, &keys, head.cut(), &mut admission).await?;
        let rows: Vec<_> = stored.range(&reference, &[], &[])?.iter().map(|(_, events)| events.clone()).collect();
        rtdb_tx::typed::bound_places::stored_bound_rows(table, &rows)
    }

    /// Every block of every bound this shard's head holds: its own, and at `Home` after a fork, those its ancestor's owners held.
    pub(crate) async fn held_blocks(&mut self) -> Result<Vec<HeldBlock>> {
        let rows = self.stored_bound_rows(&bound::bound_blocks_table()).await?;
        Ok(rows.iter().filter_map(|row| Some(HeldBlock {
            bound: bound::block_bound(row)?, owner: bound::block_owner(row)?, block: bound::read_block(row)?,
        })).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_system_xact_writes_only_the_escrow_s_rows_by_construction() {
        let origin = SystemOrigin::Fold { from: 1, to: 0, bounds: vec![[7; 32]] };
        let submit = Submit::system([1; 32], vec![9; 32], origin.clone());
        assert_eq!(submit.system_move(), Some(&origin));
        assert_eq!(submit.tables(), [bound::bounds_table().table, bound::bound_blocks_table().table].into_iter().collect());
    }
}
