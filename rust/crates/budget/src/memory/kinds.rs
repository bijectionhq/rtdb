//! What a budget has beside its limit, by its kind.

use std::{panic::AssertUnwindSafe, sync::{Arc, Mutex, MutexGuard, OnceLock, Weak, atomic::{AtomicU64, AtomicUsize}}};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{MemoryBudget, MemoryReservation, levels::Leased};

/// What a budget counts.
#[derive(Debug, Default)]
pub struct Counts {
    pub(super) used_bytes: AtomicUsize,
    pub(super) peak_bytes: AtomicUsize,
    pub(super) refused: AtomicU64,
    /// Every byte held here is held by one read ([`MemoryBudget::scope_of_read`]).
    pub(super) one_read: bool,
    /// The one turn to go beyond this root budget. The overdraft below it that holds the turn may do so.
    /// None of our code runs under the lock of the semaphore, so a panic leaves its permits whole. tokio states this
    /// (`RefUnwindSafe`) only without its `parking_lot` feature, which Bijection enables.
    pub(super) reserve: OnceLock<AssertUnwindSafe<Arc<Semaphore>>>,
}

/// The bytes of an overdraft beyond its parent, and its turn to hold them.
#[derive(Debug, Default)]
pub struct Beyond {
    pub(super) bytes: usize,
    pub(super) turn: Option<Arc<OwnedSemaphorePermit>>,
    /// The turn that the large pages of this overdraft hold, which is also its own.
    pub(super) lent: Weak<OwnedSemaphorePermit>,
    /// Where the large pages of this overdraft are held, while one is.
    pub(super) pages: Weak<MemoryBudget>,
    /// This is where the large pages of an overdraft are held.
    pub(super) for_pages: bool,
    /// The turn was waited for, and ends with the overdraft instead of with the excess.
    pub(super) keeps_turn: bool,
}

/// What the budget above was paid for a region.
#[derive(Debug)]
pub enum Lease {
    /// The same until the region is gone.
    Fixed(Arc<MemoryReservation>),
    /// Once the work is done, only what the region still holds.
    Settling(Paid),
}

/// Bytes of `payer` that a region holds. They go back with it.
#[derive(Debug)]
pub struct Paid {
    pub(super) payer: Arc<MemoryBudget>,
    pub(super) funding: Mutex<Funding>,
}

#[derive(Debug)]
pub struct Funding {
    pub(super) bytes: usize,
    settled: bool,
}

/// A lease that nobody else moves.
pub enum Opened<'a> {
    Fixed(usize),
    Settling(MutexGuard<'a, Funding>),
}

impl Paid {
    /// `bytes` that the caller has taken of `payer`.
    pub(super) fn new(payer: Arc<MemoryBudget>, bytes: usize) -> Self {
        Self { payer, funding: Mutex::new(Funding { bytes, settled: false }) }
    }
}

impl Lease {
    pub(super) fn open(&self) -> Opened<'_> {
        match self {
            Self::Fixed(lease) => Opened::Fixed(lease.bytes()),
            Self::Settling(paid) => Opened::Settling(paid.funding.lock().unwrap_or_else(|poisoned| poisoned.into_inner())),
        }
    }
}

impl Opened<'_> {
    /// Only a settled lease moves, and a fixed one is never settled.
    pub(super) fn set(&mut self, bytes: usize) {
        match self {
            Self::Fixed(_) => debug_assert!(false, "a fixed lease does not move"),
            Self::Settling(funding) => funding.bytes = bytes,
        }
    }
}

impl Leased for Opened<'_> {
    fn settled(&self) -> bool {
        match self { Self::Fixed(_) => false, Self::Settling(funding) => funding.settled }
    }
    fn bytes(&self) -> usize {
        match self { Self::Fixed(bytes) => *bytes, Self::Settling(funding) => funding.bytes }
    }
    fn settle(&mut self) -> bool {
        match self {
            Self::Fixed(_) => false,
            Self::Settling(funding) => {
                funding.settled = true;
                true
            }
        }
    }
}
