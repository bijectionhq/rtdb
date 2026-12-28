//! Cell admission and recovery evidence belong to the deployment, independent of log ownership.
use std::{future::Future, num::NonZeroU64, pin::Pin};
use uuid::Uuid;

use crate::{names::CellName, region_answer::RegionAnswer};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteRefusal {
    Fenced,
    Unwitnessed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionCoverage {
    pub covered: Option<u64>,
    pub open_erase: Option<u64>,
    pub census_us: Option<i64>,
    pub limit: Option<NonZeroU64>,
}

impl RegionCoverage {
    pub fn recoverable(&self) -> (Option<u64>, Option<i64>) {
        if self.open_erase.is_some() { (None, None) } else { (self.covered, self.census_us) }
    }
}

/// A passive check repeated before every send. Only enrolled cells expose a regional answer.
pub trait CellWriteFence: Send + Sync {
    fn check(&self, cell: &CellName) -> Pin<Box<dyn Future<Output = Result<(), WriteRefusal>> + Send + '_>>;
    fn region(&self) -> Option<RegionAnswer> { None }
    fn coverage(&self, _database: Uuid) -> Option<RegionCoverage> { None }
}
