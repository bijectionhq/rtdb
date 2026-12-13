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
//!
//! **The database's quota `U`** is one such bound, a runtime bound ([`RuntimeBound::UnpublishedBytes`]), and there is no other
//! mechanism for it. Its spends are admissions (a read's included) and its refunds are publishes, so neither is committed: an
//! admission spends the block this owner holds ([`UnpublishedBudget`](rtdb_fold_persisted::catalog::UnpublishedBudget), the owner's
//! mirror of its block row), and a publish refunds it there. Only a block that runs out, or whose lease's spend window ended, moves:
//! a system borrow stating what the owner holds ([`ShardWriter::hold_quota`]). An unplaced database's one owner holds the whole of
//! `U` and moves nothing (N = 1 unchanged).
//!
//! **Folds in the handoff.** A merge folds the giver's blocks into the receiver's, a restore folds every owner's headroom back, and a
//! home that finds blocks listed for an owner its placement no longer names (a fork's child, a declared loss, a retired shard) folds
//! them into its own, each by a system `Xact` in the step that ends the ownership, so no block stays listed for a shard that no longer
//! exists.

use std::{collections::{BTreeMap, BTreeSet}, time::{Duration, Instant}};

use futures::future::BoxFuture;
use rtdb_budget::escrow::bound::{BlockRow, BoundRow, LEASE_MICROS, Mode, SPEND_MICROS};
use rtdb_fold_persisted::{catalog::{Admission, Shortfall, WritePressure}, history::PlacedRange, persisted::{ReadKey, prefetch}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::{GuardedWrite, Receipt};
use rtdb_typed::{
    bound::{self, RuntimeBound},
    model::{Row, TableDef},
    submit::{Evidence, Refusal, SYSTEM_PRINCIPAL, Submit, SystemOrigin},
};
use rtdb_value::{coord::{DatabaseId, LogId}, error::{Anomaly, Result}, id::Place, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

use super::{ShardRequest, ShardWriter};

/// How long a borrow of `U` waits for the owners it asked to give their headroom back before it is refused: each gives it back at
/// its next movement or its lease lapses, within [`LEASE_MICROS`] of history time; twice that bounds the wait in elapsed time.
const QUOTA_PATIENCE: Duration = Duration::from_micros(2 * LEASE_MICROS as u64);

/// The first and the longest pause between two borrows that found their headroom asked for, not yet given back.
const FIRST_PAUSE: Duration = Duration::from_millis(5);
const LONGEST_PAUSE: Duration = Duration::from_millis(500);

/// How often a holder checks the durable parent for a pending restatement. The timer never authorizes a return.
pub(crate) fn quota_restatement_timer() -> tokio::time::Interval {
    let mut timer = tokio::time::interval(Duration::from_millis(250));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    timer
}

/// Whether `request` is a system `Xact`: the runtime's movement of bounds, which moves the block of `U` itself.
pub(super) fn is_system(request: &GuardedWrite) -> bool {
    request.adapter_submit().is_some_and(|(principal, _)| *principal == SYSTEM_PRINCIPAL)
}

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
        let requests = [ShardRequest::Plain(write)];
        self.run_boxed(&requests).await.remove(0)
    }

    /// [`ShardWriter::run`], boxed: a batch's movement of `U` runs a system `Xact` through `run` again, so the recursion is named here.
    fn run_boxed<'a>(&'a mut self, requests: &'a [ShardRequest]) -> BoxFuture<'a, Vec<Result<Receipt>>> { Box::pin(self.run(requests)) }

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

    /// The rows of `table`, `sys.bounds` or `sys.bound_blocks`, this shard's head holds. A read of the runtime's own: charged to the
    /// node's memory, never to `U`, which the movement it serves may be refilling.
    pub(crate) async fn stored_bound_rows(&mut self, table: &TableDef) -> Result<Vec<Row>> {
        let head = self.pipeline.durable().head().clone();
        let reference = table.table.table_ref();
        let keys = BTreeSet::from([ReadKey::Range { table: reference.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let mut admission = Admission::read(self.pipeline.durable().memory())?;
        let stored = prefetch(&head, &self.buffers, &keys, head.cut(), &mut admission).await?;
        let rows: Vec<_> = stored.range(&reference, &[], &[])?.iter().map(|(_, events)| events.clone()).collect();
        rtdb_tx::typed::bound_places::stored_bound_rows(table, &rows)
    }

    /// Checks the ordered giver image before a split changes its owners.
    pub(crate) async fn require_escrow_place(&mut self, places: &[rtdb_format::log_record::shard::PlaceRange]) -> Result<()> {
        let table = bound::bounds_table();
        let reference = table.table.table_ref();
        let moving: Vec<_> = places.iter().map(PlacedRange::from).collect();
        let first = self.head().meta.shard_placement().version() == 0;
        let rows = self.stored_bound_rows(&table).await?;
        for row in rows {
            let cell = rtdb_tx::typed::placer::declared_cell(self.head(), &reference, &row.key());
            let moves = moving.iter().any(|range| range.holds(cell));
            require_parent_escrow_place(&row, first, moves)?;
        }
        Ok(())
    }

    /// Every block of every bound this shard's head holds: its own, and at `Home` after a fork, those its ancestor's owners held.
    pub(crate) async fn held_blocks(&mut self) -> Result<Vec<HeldBlock>> {
        let rows = self.stored_bound_rows(&bound::bound_blocks_table()).await?;
        Ok(rows.iter().filter_map(|row| Some(HeldBlock {
            bound: bound::block_bound(row)?, owner: bound::block_owner(row)?, block: bound::read_block(row)?,
        })).collect())
    }

    /// Leases this owner's share of `U` once the placement it holds names owners (SHARD-v2 R59): from then on it holds a block.
    pub(super) fn lease_quota(&self) {
        if self.pipeline.durable().head().meta.shard_placement().has_placed_owners() {
            self.unpublished.lease();
        }
    }

    /// The history time this owner judges its lease's spend window by: the newest it holds, its ordering clock's or its head's. It
    /// only ever lags the history time, so an idle owner may spend past its window: at most its one block, over-admitted for a
    /// moment and charged back at its next movement (`spec/shard.allium`), never a wrong refusal.
    fn history_now(&self) -> Timestamp { (self.clock)().max(self.head().cut().system_time) }

    /// Holds the room `bytes` more need in this owner's block of `U` before a batch is admitted (SHARD-v2 R59). The owner of the whole
    /// of `U`, and a block with the room inside its spend window, ask nobody. Otherwise the owner borrows by a system `Xact` that
    /// states what it holds: lent, or waiting while the owners it asked give their headroom back (it asks again, within
    /// [`QUOTA_PATIENCE`]), or refused `Overloaded{UnpublishedBytes}`, which means no other owner holds any headroom and the database
    /// as a whole holds `U`. A shard that owns no place admits nothing and moves nothing.
    pub(super) async fn hold_quota(&mut self, bytes: u64) -> Result<()> {
        self.lease_quota();
        if self.shard != ShardId::HOME && self.places().is_empty() {
            return Ok(());
        }
        let deadline = Instant::now() + QUOTA_PATIENCE;
        let mut pause = FIRST_PAUSE;
        loop {
            let now = self.history_now();
            let Some(Shortfall { held, need }) = self.unpublished.take_shortfall(bytes, now.0) else { return Ok(()) };
            let max = self.unpublished.limits().unpublished_bytes;
            let borrow = SystemOrigin::EscrowBorrow { bound: RuntimeBound::UnpublishedBytes, max, owner: u64::from(self.shard.0), held, need };
            let receipt = self.system_xact(borrow).await?;
            match receipt.adapter {
                Some(Evidence::Applied { .. } | Evidence::Validated { .. }) => {}
                Some(Evidence::Unrecorded(Refusal::CapacityExceeded(_))) => return Err(WritePressure::UnpublishedBytes.into_anomaly()),
                other => return Err(Anomaly::from_code(crate::errors::SYSTEM_XACT_ANSWER, format!("A borrow of U answered {other:?}"))),
            }
            self.take_quota_block().await?;
            if self.unpublished.shortfall(bytes, receipt.system_time.0).is_none() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(WritePressure::UnpublishedBytes.into_anomaly());
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    /// The reachable owner of U's parent row, even when the bound's cell has itself moved.
    /// The holder must have an anchor for its ordinary system receipt.
    pub(crate) fn quota_parent_owner(&self) -> Option<ShardId> {
        let head = self.head();
        let placement = head.meta.shard_placement();
        if self.fenced() || !placement.has_placed_owners()
            || self.shard != ShardId::HOME && self.own_anchor().is_home()
        {
            return None;
        }
        let table = bound::bounds_table().table.table_ref();
        let cell = rtdb_tx::typed::placer::declared_cell(head, &table, &RuntimeBound::UnpublishedBytes.key().parent_key());
        let owner = placement.owner(cell).shard;
        (owner == self.shard || self.peers.as_ref().and_then(|peers| peers.peer(owner)).is_some()).then_some(owner)
    }

    /// Pulls a pending request from the parent's durable row and orders the holder's own answer.
    pub(crate) async fn restate_requested_quota(&mut self, parent: ShardId) -> Result<bool> {
        let head = if parent == self.shard {
            self.head().clone()
        } else {
            let Some(head) = self.peers.as_ref().and_then(|peers| peers.peer(parent)).and_then(|peer| peer.head()) else {
                return Ok(false);
            };
            head
        };
        let table = bound::bounds_table();
        let reference = table.table.table_ref();
        let key = RuntimeBound::UnpublishedBytes.key().parent_key();
        let iid = rtdb_tx::typed::placer::row_iid(head.snapshot().lineage_keys(), head.snapshot().placement(&reference), &reference, &key)?;
        let mut admission = Admission::read(self.pipeline.durable().memory())?;
        let keys = BTreeSet::from([ReadKey::Point { table: reference.clone(), iid }]);
        let reads = prefetch(&head, &self.buffers, &keys, head.cut(), &mut admission).await?;
        let Some(event) = reads.point(&reference, iid)?.first() else { return Ok(false) };
        let rows = rtdb_tx::typed::bound_places::stored_bound_rows(&table, &[vec![event.clone()]])?;
        let Some(row) = rows.first() else { return Ok(false) };
        let parent = bound::read_parent(row).ok_or_else(|| {
            Anomaly::from_code(rtdb_tx::errors::STORED_ROW, "The volatile bound's parent row cannot be opened")
        })?;
        let owner = u64::from(self.shard.0);
        if !quota_restatement_due(&parent, owner, self.unpublished.unpublished()) {
            return Ok(false);
        }
        self.return_quota().await?;
        Ok(true)
    }

    async fn return_quota(&mut self) -> Result<()> {
        self.lease_quota();
        let max = self.unpublished.limits().unpublished_bytes;
        let owner = u64::from(self.shard.0);
        let held = self.unpublished.fence_spending();
        let reclaim = SystemOrigin::Reclaim { bound: RuntimeBound::UnpublishedBytes, max, owner, held };
        let outcome = self.system_xact(reclaim).await?;
        self.moved(outcome)?;
        self.take_quota_block().await
    }

    /// Takes this owner's block of `U` from its row as the last movement left it: what it held then and its headroom, spendable until
    /// two thirds into its lease, before the parent may take a lapsed headroom back.
    async fn take_quota_block(&mut self) -> Result<()> {
        let (id, owner) = (RuntimeBound::UnpublishedBytes.key().id(), u64::from(self.shard.0));
        let block = self.held_blocks().await?.into_iter().find(|held| held.bound == id && held.owner == owner).map(|held| held.block);
        let block = block.unwrap_or_default();
        self.unpublished.lent(block.granted(), spend_until(&block).0);
        Ok(())
    }

    /// Folds the blocks `from` holds of `bounds` into this shard's (SHARD-v2 R59, topology): the receiver's step of a merge, after the
    /// `Place` that left `from` owning nothing, so `from` spends nothing more, and before it is retired. What `from` spent becomes this
    /// shard's, its headroom goes back to the parent, and its block rows are deleted. Nothing for an empty `bounds`.
    pub async fn fold_blocks_of(&mut self, from: ShardId, bounds: Vec<[u8; 32]>) -> Result<()> {
        if bounds.is_empty() || from == self.shard {
            return Ok(());
        }
        let fold = SystemOrigin::Fold { from: u64::from(from.0), to: u64::from(self.shard.0), bounds };
        let outcome = self.system_xact(fold).await?;        self.moved(outcome)
    }

    /// The bounds this shard holds a block of: what a merge names for the receiver to fold, read before the `Place` ends it.
    pub async fn own_bounds(&mut self) -> Result<Vec<[u8; 32]>> {
        let owner = u64::from(self.shard.0);
        let ids: BTreeSet<[u8; 32]> = self.held_blocks().await?.into_iter().filter(|held| held.owner == owner).map(|held| held.bound).collect();
        Ok(ids.into_iter().collect())
    }

    /// Folds this shard's own headroom back into every parent (SHARD-v2 R59, restore): a restored database is a new incarnation, which
    /// holds of each bound only what its rows spent. A declared total keeps what it spent; `U` is given back at what this owner holds
    /// now, which the restore's flush left at the rows it has not published.
    pub async fn fold_own_headroom(&mut self) -> Result<()> {
        let owner = u64::from(self.shard.0);
        let quota = RuntimeBound::UnpublishedBytes.key().id();
        let held = self.held_blocks().await?;
        let declared: Vec<[u8; 32]> = held.iter().filter(|block| block.owner == owner && block.bound != quota)
            .map(|block| block.bound).collect::<BTreeSet<_>>().into_iter().collect();
        if !declared.is_empty() {
            let fold = SystemOrigin::Fold { from: owner, to: owner, bounds: declared };
            let outcome = self.system_xact(fold).await?;            self.moved(outcome)?;
        }
        if held.iter().any(|block| block.owner == owner && block.bound == quota) {
            self.return_quota().await?;
        }
        Ok(())
    }

    /// Folds into home's every block carried from an owner its placement no longer names (SHARD-v2 R59: a fork's child and a declared
    /// loss inherit their ancestor's rows, whose other owners do not exist here; a shard retired without its fold). Home's own step
    /// when it opens over such rows: what they spent is home's, their headroom goes back, and no block stays listed for them.
    pub async fn fold_absent_owners(&mut self) -> Result<()> {
        if self.shard != ShardId::HOME {
            return Ok(());
        }
        let placement = self.head().meta.shard_placement().clone();
        let mut absent = BTreeMap::<u64, Vec<[u8; 32]>>::new();
        for held in self.held_blocks().await? {
            if held.owner != u64::from(ShardId::HOME.0)
                && u32::try_from(held.owner).is_ok_and(|owner| placement.epoch(ShardId(owner)).is_none())
            {
                absent.entry(held.owner).or_default().push(held.bound);
            }
        }
        for (owner, bounds) in absent {
            let fold = SystemOrigin::Fold { from: owner, to: u64::from(ShardId::HOME.0), bounds };
            let outcome = self.system_xact(fold).await?;            self.moved(outcome)?;
        }
        Ok(())
    }

    /// A fold or a reclaim's receipt: applied, or validated where there was nothing to move.
    fn moved(&self, receipt: Receipt) -> Result<()> {
        match receipt.adapter {
            Some(Evidence::Applied { .. } | Evidence::Validated { .. }) => Ok(()),
            other => Err(Anomaly::from_code(crate::errors::SYSTEM_XACT_ANSWER, format!("A fold of escrowed bounds answered {other:?}"))),
        }
    }
}

fn require_parent_escrow_place(row: &Row, first: bool, moves: bool) -> Result<()> {
    if !first && !moves { return Ok(()); }
    let parent = bound::read_parent(row).ok_or_else(|| Anomaly::from_code(
        crate::errors::PLACE_DRAINING, "The placement cut cannot establish this bound's external obligations",
    ))?;
    if (first && parent.external.has_open_obligations()) || (moves && parent.external.has_retained_obligations()) {
        return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "Placement is blocked by external escrow obligations"));
    }
    Ok(())
}

/// A durable ask needs an answer even if the holder spent all its headroom.
fn quota_restatement_due(parent: &BoundRow, owner: u64, held: u64) -> bool {
    parent.asked.contains(&owner) || (parent.mode == Mode::Closed && held < parent.granted(owner))
}

/// The history time an owner stops spending a block's headroom: two thirds into its lease (`SPEND_MICROS` past the lend), before the
/// parent may take a lapsed headroom back at the full `LEASE_MICROS`. A block never lent has none left.
fn spend_until(block: &BlockRow) -> Timestamp {
    Timestamp(block.lease_until.saturating_sub(LEASE_MICROS).saturating_add(SPEND_MICROS))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_first_split_checks_unmoved_obligations_and_a_later_split_checks_moved_tombstones() {
        use rtdb_typed::escrow::{AccountId, BlockKey, FenceOwner, ReleaseAuthority, ReservationEffect};
        use std::num::NonZeroU64;

        let bound = bound::BoundKey {
            table: rtdb_typed::model::TableName::new("app", "jobs").unwrap(),
            index: "cap".to_owned(), scope: Vec::new(),
        };
        let block = BlockKey {
            bound: bound.canonical_bytes(),
            declaration_generation: NonZeroU64::MIN,
            account: AccountId { issuer: [1; 32], account: [2; 32] },
            owner: FenceOwner { namespace: [3; 32], fence: [4; 32], generation: NonZeroU64::MIN, incarnation: [5; 24] },
        };
        let holder = [6; 32];
        let reservation = [7; 32];
        let mut parent = BoundRow::new(1);
        parent.issue_external(block.clone(), holder, 1).unwrap();
        parent.redeem_external(&block, holder, reservation, 1, 10, ReservationEffect::Standalone).unwrap();
        let row = bound::parent_row(&bound, &parent);
        assert_eq!(require_parent_escrow_place(&row, true, false).unwrap_err().code, crate::errors::PLACE_DRAINING);

        parent.end_external_blocks([&block]).unwrap();
        let row = bound::parent_row(&bound, &parent);
        assert_eq!(require_parent_escrow_place(&row, true, false).unwrap_err().code, crate::errors::PLACE_DRAINING);

        parent.release_external(&block, reservation, 11, ReservationEffect::Standalone, ReleaseAuthority::CurrentIssuer).unwrap();
        let row = bound::parent_row(&bound, &parent);
        assert!(require_parent_escrow_place(&row, true, false).is_ok());
        assert_eq!(require_parent_escrow_place(&row, false, true).unwrap_err().code, crate::errors::PLACE_DRAINING);
        assert!(require_parent_escrow_place(&row, false, false).is_ok());
    }

    #[test]
    fn a_closed_holder_restates_after_a_refund_without_another_request() {
        let mut parent = BoundRow::new(100);
        let mut block = BlockRow::default();
        parent.lend(3, &mut block, 40, 100).unwrap();
        parent.lend(4, &mut BlockRow::default(), 1, 100).unwrap();
        assert!(!quota_restatement_due(&parent, 3, 10));
        parent.mode = Mode::Closed;
        parent.asked.extend([3, 4]);
        assert!(quota_restatement_due(&parent, 3, block.granted()));
        parent.give_back(3, &mut block, 45);
        assert!(!quota_restatement_due(&parent, 3, 45));
        assert!(quota_restatement_due(&parent, 3, 39));
        assert!(!quota_restatement_due(&parent, 9, 0));
    }

    #[test]
    fn an_owner_stops_at_two_thirds_of_the_lease_and_the_parent_re_lends_only_after_the_full_ttl() {
        // GUESSED fixture: the lend time and the bound's size; the law is the offsets.
        const LENT_AT: i64 = 1_000_000;
        let (mut parent, mut block) = (BoundRow::new(100), BlockRow::default());
        parent.lend(1, &mut block, 10, LENT_AT).expect("room");
        let until = spend_until(&block);
        assert_eq!(until, Timestamp(LENT_AT + SPEND_MICROS), "the owner spends until two thirds of the lease");
        assert!(until < Timestamp(block.lease_until), "the owner stops before the parent may take the headroom back");
        assert_eq!(block.lease_until, LENT_AT + LEASE_MICROS, "the parent holds the full ttl");
        assert_eq!(block.live_headroom(100, block.lease_until - 1), block.headroom, "the row's own lease is the parent's, the full ttl");
        assert_eq!(block.live_headroom(100, block.lease_until), 0);
        assert!(spend_until(&BlockRow::default()) <= Timestamp(0), "a block never lent is past its window: the owner renews before it admits");
    }

    #[test]
    fn a_system_xact_writes_only_the_escrow_s_rows_by_construction() {
        let origin = SystemOrigin::Fold { from: 1, to: 0, bounds: vec![[7; 32]] };
        let submit = Submit::system([1; 32], vec![9; 32], origin.clone());
        assert_eq!(submit.system_move(), Some(&origin));
        assert_eq!(submit.tables(), [bound::bounds_table().table, bound::bound_blocks_table().table].into_iter().collect());
    }
}
