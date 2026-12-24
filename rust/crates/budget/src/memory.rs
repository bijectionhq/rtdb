use std::{panic::AssertUnwindSafe, sync::{Arc, Mutex, OnceLock, Weak, atomic::{AtomicU64, AtomicUsize, Ordering}}};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Default limit for the execution memory available to a serving process.
pub const DEFAULT_EXECUTION_MEMORY_BYTES: usize = 512 * 1024 * 1024;

/// The most that the reads of one erase hold on any node, and the most that a node holds beyond its budget for one of them.
/// It is no setting: the replay of an erase reads what its decision read, and so needs no more memory on another node.
pub const ERASE_READ_BYTES: usize = 256 * 1024 * 1024;

/// The most that the pages hold which an erase goes through and which do not fit within [`ERASE_READ_BYTES`] beside what else
/// it holds ([`MemoryBudget::pages_of_erase`]). A page is let go before the next one, and it takes about twice its size to
/// read, so this admits one of about 250 MiB, the most that a flush writes. It is no setting, as the other limit is none.
pub const ERASE_PAGE_BYTES: usize = 512 * 1024 * 1024;

use rtdb_value::error::{Anomaly, Result};

mod held;
mod levels;
mod need;
mod overdraft;
pub(crate) mod room;

use held::{Account, Held};
use levels::{Count, Own, Pair, Reserve};
use room::{Kind, Room, Short};

pub use need::{end_of_read, end_of_write, out_of_reach};

/// The share of one database, attached to its child [`MemoryBudget`].
pub(crate) trait FairShareHook: Send + Sync + std::panic::RefUnwindSafe + std::fmt::Debug {
    /// Whether the pool grants `bytes` more. It counts them then.
    fn admit(&self, bytes: usize) -> bool;
    fn release(&self, bytes: usize);
    fn available_bytes(&self) -> usize;
}

/// Finite byte admission shared across retained allocation leases.
/// Child scopes track their own retained/peak bytes while charging every ancestor.
///
/// Each budget is a Logkeeper `Budget.slots limit_bytes` over bytes, admitting by [`rtdb_value::budget::count_admits`] alone; a child scope is
/// a quota inside its parent's installed total, and a reservation is admitted only when every level on its chain admits
/// it. A child's limit never exceeds its parent's (`scope_with_limit`), so children whose limits sum within the parent's
/// are never refused by the parent while within their own (`Budget.quotas_compose`); otherwise the parent is the backstop.
#[derive(Debug)]
pub struct MemoryBudget {
    limit_bytes: usize,
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
    refused: AtomicU64,
    parent: Option<Arc<MemoryBudget>>,
    funding: Option<PrepaidFunding>,
    fair: Option<Arc<dyn FairShareHook>>,
    /// What an overdraft ([`Self::overdraft`]) holds that its parent had no room for.
    beyond: Option<Mutex<Beyond>>,
    /// Every byte held here is held by one read ([`Self::scope_of_read`]).
    one_read: bool,
    /// The one turn to go beyond this root budget. The overdraft below it that holds the turn may do so.
    /// None of our code runs under the lock of the semaphore, so a panic leaves its permits whole. tokio states this
    /// (`RefUnwindSafe`) only without its `parking_lot` feature, which Bijection enables.
    reserve: OnceLock<AssertUnwindSafe<Arc<Semaphore>>>,
}

/// The bytes of an overdraft beyond its parent, and its turn to hold them.
#[derive(Debug, Default)]
struct Beyond {
    bytes: usize,
    turn: Option<Arc<OwnedSemaphorePermit>>,
    /// The turn that the large pages of this overdraft hold, which is also its own.
    lent: Weak<OwnedSemaphorePermit>,
    /// Where the large pages of this overdraft are held, while one is.
    pages: Weak<MemoryBudget>,
    /// This is where the large pages of an overdraft are held.
    for_pages: bool,
    /// The turn was waited for, and ends with the overdraft instead of with the excess.
    keeps_turn: bool,
}

#[derive(Debug)]
enum PrepaidFunding {
    Fixed { _lease: Arc<MemoryReservation> },
    Reclaimable(Mutex<ReclaimableFunding>),
}

#[derive(Debug)]
struct ReclaimableFunding {
    lease: MemoryReservation,
    settled: bool,
}

/// The limit that had no room for a reservation, as it stood when it refused.
#[derive(Clone, Copy, Debug)]
struct Refusal { bytes: usize, limit: usize, retained: usize, cause: Cause }

#[derive(Clone, Copy, Debug)]
enum Cause {
    /// The limit has no room now.
    Full,
    /// One erase alone reads more than [`ERASE_READ_BYTES`].
    EraseTooLong,
    /// The pages that one erase goes through hold more than [`ERASE_PAGE_BYTES`].
    PageTooLarge,
    /// Another erase of the node holds the bytes beyond the budget.
    ReserveLent,
}

impl Refusal {
    fn into_anomaly(self) -> Anomaly {
        let Self { bytes, limit, retained, cause } = self;
        match cause {
            Cause::Full => Anomaly::from_code(crate::errors::MEMORY_BUDGET_EXCEEDED,
                format!("Cannot reserve {bytes} bytes from budget {limit} with {retained} retained")),
            Cause::EraseTooLong => Anomaly::from_code(crate::errors::ERASE_READS_TOO_LONG,
                format!("An erase that read {retained} bytes needs {bytes} more, and one erase may read {limit}")),
            Cause::PageTooLarge => Anomaly::from_code(crate::errors::ERASE_PAGE_TOO_LARGE,
                format!("A page of a file that an erase reads needs {bytes} bytes beside {retained}, and such a page may take {limit}")),
            Cause::ReserveLent => Anomaly::from_code(crate::errors::ERASE_RESERVE_LENT,
                format!("An erase needs {bytes} bytes beyond the memory of the node, and another erase holds the reserve")),
        }
    }
}

impl MemoryBudget {
    fn with_parts(limit_bytes: usize, parent: Option<Arc<Self>>, funding: Option<PrepaidFunding>) -> Arc<Self> {
        Arc::new(Self::parts(limit_bytes, parent, funding))
    }

    fn parts(limit_bytes: usize, parent: Option<Arc<Self>>, funding: Option<PrepaidFunding>) -> Self {
        Self {
            limit_bytes,
            used_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            refused: AtomicU64::new(0),
            parent,
            funding,
            fair: None,
            beyond: None,
            one_read: false,
            reserve: OnceLock::new(),
        }
    }

    pub(crate) fn scope_with_fair_hook(self: &Arc<Self>, hook: Arc<dyn FairShareHook>) -> Arc<Self> {
        Arc::new(Self {
            limit_bytes: self.limit_bytes,
            used_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            refused: AtomicU64::new(0),
            parent: Some(Arc::clone(self)),
            funding: None,
            fair: Some(hook),
            beyond: None,
            one_read: false,
            reserve: OnceLock::new(),
        })
    }

    /// Creates a root budget with a byte limit; zero permits only zero-byte reservations.
    pub fn new(limit_bytes: usize) -> Arc<Self> {
        Self::with_parts(limit_bytes, None, None)
    }

    /// Tracks a region's retained and peak bytes while charging every reservation to the shared parent limit.
    /// Retained reservations keep both budgets alive after the region closes.
    pub fn scope(self: &Arc<Self>) -> Arc<Self> {
        self.scope_with_limit(self.limit_bytes)
    }

    /// Opens a child with its own byte ceiling and the parent's existing admission limits.
    /// The effective ceiling cannot exceed this budget's byte limit.
    pub fn scope_with_limit(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        Self::with_parts(limit_bytes.min(self.limit_bytes), Some(Arc::clone(self)), None)
    }

    /// Opens a child for one read and nothing else, with its own byte ceiling. What the read holds in it adds up, so a refusal can
    /// tell whether the read alone needs more than there ever is.
    pub fn scope_of_read(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        let limit = limit_bytes.min(self.limit_bytes);
        Arc::new(Self { one_read: true, ..Self::parts(limit, Some(Arc::clone(self)), None) })
    }

    /// Opens a child for the reads of one erase, which other work of the node may not refuse. Its reservations count here while
    /// this budget has room, so other work sees the room taken. Those that do not fit are held beyond the node's budget, by one
    /// overdraft at a time. Together they never pass [`ERASE_READ_BYTES`].
    pub fn overdraft(self: &Arc<Self>) -> Arc<Self> { self.overdraft_within(ERASE_READ_BYTES, Beyond::default()) }

    /// Opens a child for the reads that an ordered record needs before it applies. It counts and goes beyond the budget as
    /// [`Self::overdraft`] does, but no size of them is refused: a database that refuses its own record never opens again. One
    /// that finds the turn taken gives back what it holds and waits ([`Self::replay_overdraft_in_turn`]).
    pub fn replay_overdraft(self: &Arc<Self>) -> Arc<Self> { self.overdraft_within(usize::MAX, Beyond::default()) }

    /// [`Self::replay_overdraft`] once it is this replay's turn to go beyond the budget. It refuses nothing from then on, and
    /// the turn ends with it. The replays take turns in the order they asked. One that holds the turn never waits for another
    /// reservation, and one that waits must hold none, so each turn ends.
    pub async fn replay_overdraft_in_turn(self: &Arc<Self>) -> Arc<Self> {
        let turn = self.root().turns().acquire_owned().await.ok().map(Arc::new);
        self.overdraft_within(usize::MAX, Beyond { keeps_turn: turn.is_some(), turn, ..Beyond::default() })
    }

    /// Where an erase holds a page that does not fit within the limit of its reads beside what it holds already, or `None` where
    /// this budget belongs to no erase. A reader lets a page go before it opens the next one, so [`ERASE_PAGE_BYTES`] bounds one
    /// page and not a history. It needs the turn of the node to go beyond its memory, which the erase may hold already.
    pub fn pages_of_erase(&self) -> Result<Option<Arc<Self>>> {
        let mut erase = self;
        let beyond = loop {
            if let Some(beyond) = &erase.beyond { break beyond; }
            let Some(parent) = &erase.parent else { return Ok(None); };
            erase = parent;
        };
        let Some(node) = &erase.parent else { return Ok(None); };
        let mut beyond = beyond.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if beyond.for_pages { return Ok(None); }
        if let Some(pages) = beyond.pages.upgrade() { return Ok(Some(pages)); }
        let turn = beyond.turn.clone().or_else(|| erase.reserve_turn()).ok_or_else(|| Anomaly::from_code(
            crate::errors::ERASE_RESERVE_LENT, "An erase needs the reserve of the node for a large page, and another erase holds it"))?;
        beyond.lent = Arc::downgrade(&turn);
        let pages = node.overdraft_within(ERASE_PAGE_BYTES, Beyond { keeps_turn: true, turn: Some(turn), for_pages: true, ..Beyond::default() });
        beyond.pages = Arc::downgrade(&pages);
        Ok(Some(pages))
    }

    fn reserve_turn(&self) -> Option<Arc<OwnedSemaphorePermit>> { self.root().turns().try_acquire_owned().ok().map(Arc::new) }

    fn overdraft_within(self: &Arc<Self>, limit_bytes: usize, beyond: Beyond) -> Arc<Self> {
        Arc::new(Self {
            limit_bytes,
            used_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            refused: AtomicU64::new(0),
            parent: Some(Arc::clone(self)),
            funding: None,
            fair: None,
            beyond: Some(Mutex::new(beyond)),
            one_read: false,
            reserve: OnceLock::new(),
        })
    }

    /// Pays for a separate budget in full before it can admit work.
    /// Retained reservations keep the funding alive, even after the owner closes.
    pub fn prepay(self: &Arc<Self>, bytes: usize) -> Result<Arc<Self>> {
        let funding = self.reserve(bytes)?;
        Ok(Self::with_parts(bytes, None, Some(PrepaidFunding::Fixed { _lease: funding })))
    }

    /// Prepays a region until its work finishes. The region can then return unused credit
    /// while live allocations continue to charge the original budget for their actual lifetime.
    pub fn prepay_reclaimable(self: &Arc<Self>, bytes: usize) -> Result<Arc<Self>> {
        let lease = self.lease(bytes).map_err(Refusal::into_anomaly)?;
        let funding = PrepaidFunding::Reclaimable(Mutex::new(ReclaimableFunding { lease, settled: false }));
        Ok(Self::with_parts(bytes, None, Some(funding)))
    }

    pub fn settle_prepaid(&self) {
        if let Some(PrepaidFunding::Reclaimable(funding)) = &self.funding {
            let mut funding = funding.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            funding.lease.keep(self.used_bytes());
            funding.settled = true;
        }
    }

    pub fn is_prepaid(&self) -> bool { self.funding.is_some() }

    /// Derived snapshot data can share ordinary reservations within the same root budget.
    pub fn snapshot_budget(self: &Arc<Self>) -> Option<&Arc<Self>> {
        let mut root = self;
        while let Some(parent) = &root.parent {
            if root.limit_bytes != parent.limit_bytes || root.fair.is_some() || root.beyond.is_some() { return None; }
            root = parent;
        }
        (!root.is_prepaid() && root.fair.is_none()).then_some(root)
    }

    /// Reserves bytes without waiting; release occurs when the last reservation handle drops.
    /// Exceeding this budget or an ancestor limit, including size overflow, returns an error of kind `ResourceExhausted`.
    pub fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Arc<MemoryReservation>> {
        self.lease(bytes).map(Arc::new).map_err(|refusal| self.refused(refusal, 0))
    }

    /// Reserves bytes if this budget and every ancestor have room for them, and returns `None` otherwise.
    /// A refusal leaves every budget's retained bytes as they were; ancestor peaks may record the temporary admission.
    pub fn try_reserve(self: &Arc<Self>, bytes: usize) -> Option<Arc<MemoryReservation>> {
        self.lease(bytes).map(Arc::new).ok()
    }

    fn lease(self: &Arc<Self>, bytes: usize) -> std::result::Result<MemoryReservation, Refusal> {
        let mut held = Held::nothing();
        held.extend(bytes, &mut Chain(self))?;
        Ok(MemoryReservation { budget: Arc::clone(self), held, backing: Box::default() })
    }

    pub(crate) fn empty_reservation(self: &Arc<Self>) -> MemoryReservation {
        MemoryReservation { budget: Arc::clone(self), held: Held::nothing(), backing: Box::default() }
    }

    /// Admits new storage that also depends on already funded allocations.
    pub fn reserve_with_backing(self: &Arc<Self>, bytes: usize,
        backing: impl ExactSizeIterator<Item = Arc<MemoryReservation>>,
    ) -> Result<Arc<MemoryReservation>> {
        let bytes = backing.len().checked_mul(std::mem::size_of::<Arc<MemoryReservation>>())
            .and_then(|slots| bytes.checked_add(slots))
            .ok_or_else(|| Anomaly::from_code(crate::errors::RESERVATION_SIZE, "Combined reservation exceeds addressable memory"))?;
        let mut lease = self.lease(bytes).map_err(|refusal| self.refused(refusal, 0))?;
        lease.backing = backing.collect();
        Ok(Arc::new(lease))
    }

    fn root(&self) -> &Self {
        let mut root = self;
        while let Some(parent) = &root.parent { root = parent; }
        root
    }

    fn turns(&self) -> Arc<Semaphore> { Arc::clone(self.reserve.get_or_init(|| AssertUnwindSafe(Arc::new(Semaphore::new(1))))) }

    /// Admits bytes at the root first and at this budget last. A refusal leaves every budget as it was (`levels`).
    fn admit(&self, bytes: usize) -> std::result::Result<(), Refusal> {
        if let Some(PrepaidFunding::Reclaimable(funding)) = &self.funding {
            let mut funding = funding.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let settled = funding.settled;
            let lease = &mut funding.lease;
            return levels::take_prepaid(&mut Counter(self), settled, &mut lease.held, &mut Chain(&lease.budget), bytes);
        }
        let mut own = Own(Counter(self));
        match (&self.beyond, &self.fair, &self.parent) {
            (Some(beyond), _, Some(parent)) =>
                levels::take_beyond(&mut own, &mut Chain(parent), &mut Beside { budget: self, beyond }, bytes),
            (_, Some(fair), Some(parent)) =>
                Pair { first: Share { budget: self, fair: &**fair }, last: Pair { first: Chain(parent), last: own } }.take(bytes),
            (_, Some(fair), None) => Pair { first: Share { budget: self, fair: &**fair }, last: own }.take(bytes),
            (_, None, Some(parent)) => Pair { first: Chain(parent), last: own }.take(bytes),
            (_, None, None) => own.take(bytes),
        }
    }

    /// Gives back what [`Self::admit`] took, to the same budgets.
    fn release(&self, bytes: usize) {
        if let Some(PrepaidFunding::Reclaimable(funding)) = &self.funding {
            let mut funding = funding.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let settled = funding.settled;
            let lease = &mut funding.lease;
            levels::give_prepaid(&mut Counter(self), settled, &mut lease.held, &mut Chain(&lease.budget), bytes);
            return;
        }
        let mut own = Own(Counter(self));
        match (&self.beyond, &self.fair, &self.parent) {
            (Some(beyond), _, Some(parent)) =>
                levels::give_beyond(&mut own, &mut Chain(parent), &mut Beside { budget: self, beyond }, bytes),
            (_, Some(fair), Some(parent)) =>
                Pair { first: Share { budget: self, fair: &**fair }, last: Pair { first: Chain(parent), last: own } }.give_back(bytes),
            (_, Some(fair), None) => Pair { first: Share { budget: self, fair: &**fair }, last: own }.give_back(bytes),
            (_, None, Some(parent)) => Pair { first: Chain(parent), last: own }.give_back(bytes),
            (_, None, None) => own.give_back(bytes),
        }
    }

    /// Why this budget's own limit refuses.
    fn cause(&self) -> Cause {
        match &self.beyond {
            None => Cause::Full,
            Some(beyond) if beyond.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).for_pages => Cause::PageTooLarge,
            Some(_) => Cause::EraseTooLong,
        }
    }

    /// Counts the reservation controls created by a successful `reserve`, including this budget and every ancestor.
    /// Includes zero-byte reservations; failed reservations may construct fewer controls.
    /// Walks the immutable chain without allocating, reserving or changing counters; the count is stable for this budget's lifetime.
    /// Returns an error if the count exceeds usize.
    pub fn reservation_lease_count(&self) -> Result<usize> {
        let mut count = 1usize;
        let mut budget = self;
        while let Some(parent) = &budget.parent {
            count = rtdb_value::counter::next_usize(count, || Anomaly::from_code(crate::errors::RTDB_ALLOCATION_OVERFLOW, "Reservation ancestor count exceeds range"))?;
            budget = parent;
        }
        Ok(count)
    }

    /// Counts a reservation this budget's own limit refused.
    fn refuse(&self, refusal: Refusal) -> Refusal {
        self.refused.fetch_add(1, Ordering::Relaxed);
        refusal
    }

    /// Reservations this budget's own limit has refused; an ancestor's refusal is counted on that ancestor alone.
    pub fn refused_count(&self) -> u64 { self.refused.load(Ordering::Relaxed) }

    /// Bytes retained by reservations on this budget and its descendants.
    pub fn used_bytes(&self) -> usize { self.used_bytes.load(Ordering::Acquire) }
    pub fn peak_bytes(&self) -> usize { self.peak_bytes.load(Ordering::Relaxed) }
    pub fn limit_bytes(&self) -> usize { self.limit_bytes }

    /// Estimates the bytes available under this limit and all ancestor limits.
    /// A subsequent reservation still checks the shared limits.
    pub fn available_bytes(&self) -> usize {
        let mut available = usize::MAX;
        let mut budget = Some(self);
        while let Some(current) = budget {
            available = available.min(current.limit_bytes.saturating_sub(current.used_bytes()));
            if let Some(fair) = &current.fair {
                available = available.min(fair.available_bytes());
            }
            if let Some(PrepaidFunding::Reclaimable(funding)) = &current.funding {
                let funding = funding.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                if funding.settled { available = available.min(funding.lease.budget.available_bytes()); }
            }
            // An overdraft goes beyond the room of the budgets above it.
            if current.beyond.is_some() { break; }
            budget = current.parent.as_deref();
        }
        available
    }
}

/// The bytes that a budget and its descendants hold. The standard library's atomic numbers keep the promise of [`Count`]: an
/// exchange stores the new number exactly where it answers `Ok`, and a subtraction takes off what it is told.
struct Counter<'a>(&'a MemoryBudget);

impl Count<Refusal> for Counter<'_> {
    fn limit(&self) -> usize { self.0.limit_bytes }
    fn shown(&self) -> usize { self.0.used_bytes.load(Ordering::Relaxed) }
    fn raise(&mut self, from: usize, to: usize) -> std::result::Result<(), usize> {
        self.0.used_bytes.compare_exchange_weak(from, to, Ordering::AcqRel, Ordering::Relaxed)?;
        if to > self.0.peak_bytes.load(Ordering::Relaxed) { self.0.peak_bytes.fetch_max(to, Ordering::Relaxed); }
        Ok(())
    }
    fn lower(&mut self, bytes: usize) -> usize { self.0.used_bytes.fetch_sub(bytes, Ordering::AcqRel) }
    fn refused(&mut self, bytes: usize, shown: usize) -> Refusal {
        self.0.refuse(Refusal { bytes, limit: self.0.limit_bytes, retained: shown, cause: self.0.cause() })
    }
}

/// What an overdraft holds beyond its parent, under the lock of [`Beyond`].
struct Beside<'a> {
    budget: &'a MemoryBudget,
    beyond: &'a Mutex<Beyond>,
}

impl Reserve<Refusal> for Beside<'_> {
    fn hold(&mut self, bytes: usize) -> bool {
        let mut beyond = self.beyond.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if beyond.turn.is_none() { beyond.turn = beyond.lent.upgrade().or_else(|| self.budget.reserve_turn()); }
        if beyond.turn.is_none() { return false; }
        beyond.bytes += bytes;
        true
    }
    fn repay(&mut self, bytes: usize) -> usize {
        let mut beyond = self.beyond.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let repaid = overdraft::repaid(beyond.bytes, bytes);
        beyond.bytes -= repaid;
        if !overdraft::keeps_turn(beyond.bytes, beyond.keeps_turn) { beyond.turn = None; }
        repaid
    }
    fn refused(&mut self, bytes: usize) -> Refusal {
        let budget = self.budget;
        budget.refuse(Refusal { bytes, limit: budget.limit_bytes, retained: budget.used_bytes(), cause: Cause::ReserveLent })
    }
}

/// The share of the tenant that a budget belongs to. Its refusal is one of the budget.
struct Share<'a> {
    budget: &'a MemoryBudget,
    fair: &'a dyn FairShareHook,
}

impl Account<Refusal> for Share<'_> {
    fn take(&mut self, bytes: usize) -> std::result::Result<(), Refusal> {
        if !self.fair.admit(bytes) { return Err(self.refuse(bytes)); }
        Ok(())
    }
    fn give_back(&mut self, bytes: usize) { self.fair.release(bytes); }
    fn refuse(&mut self, bytes: usize) -> Refusal { Own(Counter(self.budget)).refuse(bytes) }
}

/// The counters of a budget and of every ancestor, as the account of the reservations on it.
struct Chain<'a>(&'a MemoryBudget);

impl Account<Refusal> for Chain<'_> {
    fn take(&mut self, bytes: usize) -> std::result::Result<(), Refusal> { self.0.admit(bytes) }
    fn give_back(&mut self, bytes: usize) { self.0.release(bytes); }
    fn refuse(&mut self, bytes: usize) -> Refusal {
        self.0.refuse(Refusal { bytes, limit: self.0.limit_bytes, retained: self.0.used_bytes(), cause: Cause::Full })
    }
}

/// Retained byte charge on its budget and every ancestor, keeping the budget chain alive.
///
/// It knows its amount. [`Self::cover`], [`Self::settle_to`] and [`Self::extend`] change it, a refusal changes nothing,
/// [`Self::split_off`] and [`Self::absorb`] move bytes between two reservations, and only a drop gives everything back. The
/// arithmetic is `held::Held`. A growing vector, set or map has a type that claims for it: [`crate::paid`].
#[derive(Debug)]
pub struct MemoryReservation {
    budget: Arc<MemoryBudget>,
    held: Held,
    backing: Box<[Arc<MemoryReservation>]>,
}

impl MemoryReservation {
    /// The local charge excludes the already funded allocations in `backing`.
    pub fn bytes(&self) -> usize { self.held.bytes() }
    pub fn budget(&self) -> &Arc<MemoryBudget> { &self.budget }
    pub fn backing(&self) -> &[Arc<Self>] { &self.backing }

    /// Takes `more` bytes beside those it holds, before the caller allocates them.
    /// A refusal leaves every charge as it was; the peaks of ancestors may record what a refused claim held for a moment.
    pub fn extend(&mut self, more: usize) -> Result<()> {
        self.held.extend(more, &mut Chain(&self.budget)).map_err(|refusal| self.budget.refused(refusal, self.held.bytes()))
    }

    /// Holds at least `bytes`. It asks no budget where it holds them already.
    pub fn cover(&mut self, bytes: usize) -> Result<()> {
        self.held.cover(bytes, &mut Chain(&self.budget)).map_err(|refusal| self.budget.refused(refusal, self.held.bytes()))
    }

    /// Holds exactly `bytes`: what an estimate had too much goes back, and what it lacked is taken. The bytes must cover every
    /// allocation retained under this lease. A total within what is held is never refused, and the recorded peaks stay.
    pub fn settle_to(&mut self, bytes: usize) -> Result<()> {
        self.held.settle(bytes, &mut Chain(&self.budget)).map_err(|refusal| self.budget.refused(refusal, self.held.bytes()))
    }

    /// Pays for `entries` of a container in `room`, and for `beside` more that they move from.
    pub(crate) fn make_room(&mut self, room: &mut Room, entries: usize, beside: usize, kind: Kind) -> Result<()> {
        room.make(entries, beside, kind, &mut self.held, &mut Chain(&self.budget)).map_err(|short| match short {
            Short::Refused(refusal) => self.budget.refused(refusal, self.held.bytes()),
            Short::TooLarge => Anomaly::from_code(crate::errors::RESERVATION_SIZE, "A container exceeds addressable memory"),
        })
    }

    /// Gives back what `entries` of a container do not need.
    pub(crate) fn trim_room(&mut self, room: &mut Room, entries: usize, kind: Kind) {
        room.trim(entries, kind, &mut self.held, &mut Chain(&self.budget));
    }

    /// Transfers part of this grant to an independently released reservation for storage with independent backing.
    pub fn split_off(&mut self, bytes: usize) -> Result<Arc<Self>> {
        let held = self.held.split(bytes)
            .ok_or_else(|| Anomaly::from_code(crate::errors::UNDERSIZED_RESERVATION, "Allocation exceeds its reservation"))?;
        Ok(Arc::new(Self { budget: Arc::clone(&self.budget), held, backing: Box::default() }))
    }

    /// Moves an independent charge between reservations on the same budget without acquiring it again.
    pub fn absorb(&mut self, other: &mut Self) -> Result<()> {
        if !Arc::ptr_eq(&self.budget, &other.budget) {
            return Err(Anomaly::from_code(crate::errors::RESERVATION_BUDGET, "Reservations belong to different budgets"));
        }
        if !other.backing.is_empty() {
            return Err(Anomaly::from_code(crate::errors::RESERVATION_BACKING, "Reservation depends on other allocations"));
        }
        if !self.held.join(&mut other.held) {
            return Err(Anomaly::from_code(crate::errors::RESERVATION_SIZE, "Combined reservation exceeds addressable memory"));
        }
        Ok(())
    }

    fn keep(&mut self, bytes: usize) { self.held.keep(bytes, &mut Chain(&self.budget)); }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) { self.keep(0); }
}


#[test]
fn ordered_index_snapshot_budget_shares_only_ordinary_equal_limit_scopes() {
    let root = MemoryBudget::new(8192);
    let request = root.scope().scope();
    assert!(Arc::ptr_eq(&root, request.snapshot_budget().unwrap()));
    assert!(root.scope_with_limit(4096).scope().snapshot_budget().is_none());
    assert!(root.prepay(4096).unwrap().scope().snapshot_budget().is_none());
}


#[test]
fn reclaimable_prepay_keeps_only_live_allocations_after_settlement() {
    let root = MemoryBudget::new(8192);
    let prepaid = root.prepay_reclaimable(4096).unwrap();
    let child = prepaid.scope();
    let stage = child.reserve(512).unwrap();
    let other = root.reserve(4096).unwrap();
    assert_eq!(root.used_bytes(), 8192);

    prepaid.settle_prepaid();
    assert_eq!(root.used_bytes(), 4608);
    assert_eq!(child.available_bytes(), 3584);
    let outside = root.reserve(3072).unwrap();
    assert_eq!(child.available_bytes(), 512);
    assert!(child.reserve(513).is_err());
    let after = child.reserve(512).unwrap();
    assert_eq!(root.used_bytes(), 8192);

    drop(prepaid);
    drop(stage);
    assert_eq!(root.used_bytes(), 7680);
    drop(after);
    drop(outside);
    drop(other);
    assert_eq!(root.used_bytes(), 0);
}

#[test]
fn an_overdraft_takes_the_room_there_is_and_one_at_a_time_goes_beyond() {
    let node = MemoryBudget::new(100);
    let other = node.reserve(60).unwrap();
    let erase = node.scope().overdraft();
    let fits = erase.reserve(30).unwrap();
    assert_eq!(node.used_bytes(), 90);
    let more = erase.scope().reserve(500).unwrap();
    assert_eq!((erase.used_bytes(), node.used_bytes()), (530, 90));
    assert!(node.reserve(11).is_err(), "other work sees the room taken");
    assert_eq!(erase.available_bytes(), ERASE_READ_BYTES - 530);

    let second = node.overdraft();
    let small = second.reserve(10).unwrap();
    assert_eq!(second.reserve(1).unwrap_err().code, crate::errors::ERASE_RESERVE_LENT);
    assert_eq!((second.used_bytes(), node.used_bytes()), (10, 100), "a refusal holds nothing");

    // The excess ends first, whichever reservation goes.
    drop(fits);
    assert_eq!((erase.used_bytes(), node.used_bytes()), (500, 100));
    drop(more);
    assert_eq!((erase.used_bytes(), node.used_bytes()), (0, 70));
    let beyond = second.reserve(31).unwrap();
    assert_eq!((second.used_bytes(), node.used_bytes()), (41, 70), "the reserve is free again");
    drop((small, beyond, other));
    assert_eq!((second.used_bytes(), node.used_bytes()), (0, 0));
}

#[test]
fn one_erase_reads_no_more_than_its_limit_on_any_node() {
    for node in [MemoryBudget::new(0), MemoryBudget::new(usize::MAX)] {
        let erase = node.overdraft();
        let all = erase.reserve(ERASE_READ_BYTES).unwrap();
        assert_eq!(erase.reserve(1).unwrap_err().code, crate::errors::ERASE_READS_TOO_LONG);
        drop(all);
        assert_eq!((erase.used_bytes(), node.used_bytes()), (0, 0));
        assert!(node.overdraft().reserve(1).is_ok());
    }
}

#[test]
fn a_large_page_of_an_erase_has_a_limit_beside_its_other_reads_and_shares_its_turn() {
    let node = MemoryBudget::new(0);
    let (erase, other) = (node.overdraft(), node.overdraft());
    let reads = erase.reserve(ERASE_READ_BYTES).unwrap();
    assert_eq!(erase.reserve(1).unwrap_err().code, crate::errors::ERASE_READS_TOO_LONG);
    let pages = erase.scope().pages_of_erase().unwrap().unwrap();
    assert!(Arc::ptr_eq(&pages, &erase.pages_of_erase().unwrap().unwrap()), "all large pages of one erase share the limit");
    let page = pages.reserve(ERASE_PAGE_BYTES).unwrap();
    assert_eq!(pages.reserve(1).unwrap_err().code, crate::errors::ERASE_PAGE_TOO_LARGE);
    assert_eq!(other.pages_of_erase().unwrap_err().code, crate::errors::ERASE_RESERVE_LENT);
    drop((reads, page, pages));

    let page = other.pages_of_erase().unwrap().unwrap().reserve(5).unwrap();
    let read = other.reserve(5).expect("the turn that its page holds is its own");
    drop(page);
    assert!(erase.reserve(1).is_err());
    drop(read);
    assert!(erase.reserve(1).is_ok());
    assert_eq!((erase.used_bytes(), other.used_bytes(), node.used_bytes()), (0, 0, 0));
    assert!(node.pages_of_erase().unwrap().is_none(), "only an erase has such pages");
}

#[test]
fn replays_beyond_the_budget_take_turns_and_each_gets_one() {
    use std::{future::Future, pin::Pin, task::{Context, Poll, Waker}};

    /// Asks once, as a task that is not woken yet.
    fn turn<F: Future>(waiting: &mut Pin<Box<F>>) -> Option<F::Output> {
        match waiting.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        }
    }

    let node = MemoryBudget::new(10);
    let first = node.replay_overdraft();
    let held = first.reserve(ERASE_READ_BYTES + 11).unwrap();
    assert_eq!(node.replay_overdraft().reserve(11).unwrap_err().code, crate::errors::ERASE_RESERVE_LENT);

    let mut second = Box::pin(node.replay_overdraft_in_turn());
    let mut third = Box::pin(node.replay_overdraft_in_turn());
    assert!(turn(&mut second).is_none());
    assert!(turn(&mut third).is_none());
    drop(held);
    assert!(turn(&mut third).is_none(), "the one that asked first comes first");
    let second = turn(&mut second).unwrap();
    assert!(node.overdraft().reserve(11).is_err(), "a turn is held from its start");
    let held = second.reserve(usize::MAX).unwrap();
    drop(held);
    assert!(turn(&mut third).is_none(), "it lasts as long as its replay");
    drop(second);
    let third = turn(&mut third).unwrap();
    drop(third);
    assert!(node.overdraft().reserve(11).is_ok());
}
