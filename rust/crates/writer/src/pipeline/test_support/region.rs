//! What the record outside a region says of a test's cell.

use std::{collections::VecDeque, future::Future, num::NonZeroU64, pin::Pin, sync::{Arc, Mutex}};

use rtdb_domain::{names::CellName, region_answer::RegionAnswer, write_fence::{CellWriteFence, RegionCoverage, WriteRefusal}};
use uuid::Uuid;

use crate::cell_fence::CellFence;

/// A region whose record a test sets. It lets the cell write until it is told otherwise.
pub(crate) struct Region {
    refusal: Mutex<Option<WriteRefusal>>,
    /// What the next questions are answered with, one each, before `refusal` answers again.
    next: Mutex<VecDeque<Option<WriteRefusal>>>,
    answer: Mutex<RegionAnswer>,
    coverage: Mutex<Option<RegionCoverage>>,
}

impl Region {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { refusal: Mutex::default(), next: Mutex::default(), answer: Mutex::new(RegionAnswer::Served), coverage: Mutex::default() })
    }

    pub(crate) fn fence(self: &Arc<Self>) -> CellFence {
        CellFence::new(CellName::try_from("cell".to_owned()).unwrap(), Some(Arc::clone(self) as Arc<dyn CellWriteFence>))
    }

    /// Answers every question of a write with `refusal` from now on.
    pub(crate) fn refuse(&self, refusal: Option<WriteRefusal>) { *self.refusal.lock().unwrap() = refusal; }

    /// Lets the next batch go out and then refuses to have its outcome told, once.
    pub(crate) fn withhold_next_answer(&self) { self.next.lock().unwrap().extend([None, Some(WriteRefusal::Unwitnessed)]); }

    /// What readers are told of the region from now on.
    pub(crate) fn answer(&self, answer: RegionAnswer) { *self.answer.lock().unwrap() = answer; }

    /// The newest recovery image covers `covered` of every database, and a loss may cost at most `limit` commits.
    pub(crate) fn cover(&self, covered: Option<u64>, limit: u64) {
        *self.coverage.lock().unwrap() =
            Some(RegionCoverage { covered, open_erase: None, census_us: None, limit: NonZeroU64::new(limit) });
    }
}

impl CellWriteFence for Region {
    fn check(&self, _: &CellName) -> Pin<Box<dyn Future<Output = Result<(), WriteRefusal>> + Send + '_>> {
        let refusal = self.next.lock().unwrap().pop_front().unwrap_or_else(|| *self.refusal.lock().unwrap());
        Box::pin(std::future::ready(refusal.map_or(Ok(()), Err)))
    }

    fn region(&self) -> Option<RegionAnswer> { Some(*self.answer.lock().unwrap()) }
    fn coverage(&self, _: Uuid) -> Option<RegionCoverage> { *self.coverage.lock().unwrap() }
}
