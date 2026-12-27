//! Lineage fixtures for tests above the cell: births, forks and erase bounds, built without the test naming the fold's
//! root images, fork cuts or erasure policy.

use std::sync::Arc;

use rtdb_database::read_capture::CapturedHead;
use rtdb_fold_core::erasure::{ERASE_REWRITE_BOUND, EraseInflight, LineageErasures};
use rtdb_fold_persisted::{
    head::HeadState,
    meta::DEFAULT_HISTORY_WINDOW,
    persisted::history::ForkFrom,
    durable_roots::{ColdImage, ForkCut, put_birth_root},
};
use rtdb_value::census::CensusRegister;
use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_value::{coord::TimedCut, timestamp::Timestamp};
use rtdb_writer::WriterHandle;
use uuid::Uuid;

use super::hosted_cell::HostedCell;

/// The birth image of an empty database under `register`, with the default history window.
pub fn empty_birth(register: CensusRegister) -> ColdImage {
    ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register, rtdb_history::lineage::LineagePolicy::Mutable, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap()
}

/// Bears `child` in `cell` as a fork of `parent` at its retained root `(at, root)`, cut at the head, with the default
/// history window.
pub async fn bear_head_fork(cell: &HostedCell, child: Uuid, parent: Uuid, at: u64, root: [u8; 32]) {
    cell.logs().bear_fork(child, parent, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();
}

/// Bears `child` in `cell` as a native cold fork of the parked `parent` from `position`, or from its head when `None`,
/// and adopts it in `child`'s log.
pub async fn adopt_native_fork(cell: &HostedCell, parent: &WriterHandle, child: Uuid, position: Option<u64>) {
    let from = position.map_or(ForkFrom::Head, ForkFrom::Position);
    let origin = parent.cold_fork_point(child, from).await.unwrap();
    let birth = parent.shared_birth(child, &origin, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    adopt(cell, child, &birth).await;
}

/// Bears `child` in `cell` as a cold fork of the parked `parent` at `cut` keeping only the rows `filter` selects, and
/// adopts it in `child`'s log.
pub async fn adopt_filtered_fork(cell: &HostedCell, parent: &WriterHandle, child: Uuid, cut: TimedCut, filter: &ForkScopeFilter) {
    let origin = parent.cold_fork_point(child, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let birth = parent.filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    adopt(cell, child, &birth).await;
}

async fn adopt(cell: &HostedCell, child: Uuid, birth: &ColdImage) {
    put_birth_root(cell.storage().store().as_ref(), child, birth, None).await.unwrap();
    cell.logs().database_log(Arc::new(cell.logs().handle(1)), child).adopt_fork(birth.root.clone(), birth.basis.clone()).await.unwrap();
}

/// The recorded in-flight deadline of an erase at `erased_at`, under the default in-flight bound.
pub fn erase_deadline(erased_at: Timestamp) -> Timestamp {
    EraseInflight::DEFAULT.deadline(erased_at)
}

/// The keeper-witnessed cutoff from which a read based before an erase at `erased_at` is refused so its delivery
/// window cannot overrun the recorded in-flight deadline (`deadline - DELIVERY_MARGIN`).
pub fn erase_serve_cutoff(erased_at: Timestamp) -> Timestamp {
    EraseInflight::DEFAULT.acknowledge_by(erased_at).expect("test erase timestamp fits in range")
}

/// The widest in-flight bound a cell may raise its erases to.
pub fn widest_erase_inflight() -> EraseInflight {
    EraseInflight::new(EraseInflight::MAX, ERASE_REWRITE_BOUND).unwrap()
}

/// `head` as a read capture that has lost its lineage's erasures, as a head read before any erase was folded.
pub fn without_lineage_erasures(head: HeadState) -> CapturedHead {
    head.with_lineage_erasures(LineageErasures::none()).into()
}
