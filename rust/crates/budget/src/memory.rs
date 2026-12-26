use std::{panic::AssertUnwindSafe, sync::{Arc, Mutex, atomic::Ordering}};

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

use crate::fair::TenantShare;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held;
mod kinds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod levels;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;
mod need;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overdraft;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod room;

use held::{Account, Held};
use kinds::{Beyond, Counts, Lease, Opened, Paid};
use levels::{Books, Chain, Denied, Level, Up};
use room::{Kind, Room, Short};

pub use levels::MOST_LEVELS;
pub use need::{end_of_read, end_of_write, out_of_reach};

/// Finite byte admission shared across retained allocation leases.
/// Child scopes track their own retained/peak bytes while charging every ancestor.
///
/// Each budget is a Logkeeper `Budget.slots limit_bytes` over bytes, admitting by [`rtdb_value::budget::count_admits`] alone; a child scope is
/// a quota inside its parent's installed total, and a reservation is admitted only when every level on its chain admits
/// it. A child's limit never exceeds its parent's (`scope_with_limit`), so children whose limits sum within the parent's
/// are never refused by the parent while within their own (`Budget.quotas_compose`); otherwise the parent is the backstop.
///
/// It is one `Level`: a node's memory, or a budget of one of the kinds of `Up`. A chain has at most [`MOST_LEVELS`]. A budget
/// that is opened under a full chain admits nothing, and its refusal says why.
pub type MemoryBudget = Level<Counts, TenantShare, Mutex<Beyond>, Lease>;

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
    /// The budget stands under too many others, so it admits nothing. A larger limit does not help.
    TooManyLevels,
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
            Cause::TooManyLevels => Anomaly::from_code(crate::errors::TOO_MANY_BUDGET_LEVELS,
                format!("Cannot reserve {bytes} bytes: this budget stands under too many others, and a chain has at most {MOST_LEVELS}")),
        }
    }
}

impl MemoryBudget {
    fn open(up: Up<Counts, TenantShare, Mutex<Beyond>, Lease>, limit_bytes: usize) -> Arc<Self> {
        Arc::new(levels::level(up, limit_bytes, Counts::default()))
    }

    fn up_kind(&self) -> memory_step::UpKind {
        match &self.up {
            Up::Root => memory_step::UpKind::Root,
            Up::TooDeep => memory_step::UpKind::TooDeep,
            Up::Under(_) => memory_step::UpKind::Under,
            Up::Shared(..) => memory_step::UpKind::Shared,
            Up::Beyond(..) => memory_step::UpKind::Beyond,
            Up::Prepaid(..) => memory_step::UpKind::Prepaid,
        }
    }

    /// A child for one database, which has `share` of what the databases of the node share.
    pub(crate) fn scope_with_share(self: &Arc<Self>, share: TenantShare) -> Arc<Self> {
        Self::open(Up::Shared(Arc::clone(self), share), self.limit)
    }

    fn parent(&self) -> Option<&Arc<Self>> {
        if !memory_step::up_has_parent(self.up_kind()) {
            return None;
        }
        match &self.up {
            Up::Under(parent) | Up::Shared(parent, _) | Up::Beyond(parent, _) => Some(parent),
            Up::Root | Up::TooDeep | Up::Prepaid(..) => None,
        }
    }

    /// Creates a root budget with a byte limit; zero permits only zero-byte reservations.
    pub fn new(limit_bytes: usize) -> Arc<Self> {
        Self::open(Up::Root, limit_bytes)
    }

    /// Tracks a region's retained and peak bytes while charging every reservation to the shared parent limit.
    /// Retained reservations keep both budgets alive after the region closes.
    pub fn scope(self: &Arc<Self>) -> Arc<Self> {
        self.scope_with_limit(self.limit)
    }

    /// Opens a child with its own byte ceiling and the parent's existing admission limits.
    /// The effective ceiling cannot exceed this budget's byte limit.
    pub fn scope_with_limit(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        Self::open(Up::Under(Arc::clone(self)), memory_step::child_limit(self.limit, limit_bytes))
    }

    /// Opens a child for one read and nothing else, with its own byte ceiling. What the read holds in it adds up, so a refusal can
    /// tell whether the read alone needs more than there ever is.
    pub fn scope_of_read(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        let counts = Counts { one_read: true, ..Counts::default() };
        Arc::new(levels::level(Up::Under(Arc::clone(self)), memory_step::child_limit(self.limit, limit_bytes), counts))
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
        let (node, beyond) = loop {
            if let Up::Beyond(node, beyond) = &erase.up { break (node, beyond); }
            let Some(parent) = erase.parent() else { return Ok(None); };
            erase = parent;
        };
        let mut beyond = beyond.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let cached_pages = beyond.pages.upgrade();
        match memory_step::pages_of_erase_action(beyond.for_pages, cached_pages.is_some()) {
            memory_step::PagesAction::NotEligible => return Ok(None),
            memory_step::PagesAction::ReuseExisting => return Ok(cached_pages),
            memory_step::PagesAction::CreateNew => {}
        }
        let turn = beyond.turn.clone().or_else(|| erase.reserve_turn()).ok_or_else(|| Anomaly::from_code(
            crate::errors::ERASE_RESERVE_LENT, "An erase needs the reserve of the node for a large page, and another erase holds it"))?;
        beyond.lent = Arc::downgrade(&turn);
        let pages = node.overdraft_within(ERASE_PAGE_BYTES, Beyond { keeps_turn: true, turn: Some(turn), for_pages: true, ..Beyond::default() });
        beyond.pages = Arc::downgrade(&pages);
        Ok(Some(pages))
    }

    /// Whether the reads of this budget are those of an erase, or of an ordered record that has to apply. What refuses another
    /// read for the state of a stored page lets these through, because they are what clears it.
    pub fn may_go_beyond(&self) -> bool {
        memory_step::up_is_beyond(self.up_kind()) || self.parent().is_some_and(|parent| parent.may_go_beyond())
    }

    fn reserve_turn(&self) -> Option<Arc<OwnedSemaphorePermit>> { self.root().turns().try_acquire_owned().ok().map(Arc::new) }

    fn overdraft_within(self: &Arc<Self>, limit_bytes: usize, beyond: Beyond) -> Arc<Self> {
        Self::open(Up::Beyond(Arc::clone(self), Mutex::new(beyond)), limit_bytes)
    }

    /// Pays for a separate budget in full before it can admit work.
    /// Retained reservations keep the funding alive, even after the owner closes.
    pub fn prepay(self: &Arc<Self>, bytes: usize) -> Result<Arc<Self>> {
        let funding = self.reserve(bytes)?;
        Ok(Self::open(Up::Prepaid(Arc::clone(self), Lease::Fixed(funding)), bytes))
    }

    /// Prepays a region until its work finishes. The region can then return unused credit
    /// while live allocations continue to charge the original budget for their actual lifetime.
    pub fn prepay_reclaimable(self: &Arc<Self>, bytes: usize) -> Result<Arc<Self>> {
        self.account(0).take(bytes).map_err(|denied| into_refusal(denied).into_anomaly())?;
        let lease = Lease::Settling(Paid::new(Arc::clone(self), bytes));
        Ok(Self::open(Up::Prepaid(Arc::clone(self), lease), bytes))
    }

    pub fn settle_prepaid(&self) { levels::settle_at(self, &mut Counters); }

    pub fn is_prepaid(&self) -> bool { memory_step::up_is_prepaid(self.up_kind()) }

    /// Derived snapshot data can share ordinary reservations within the same root budget.
    pub fn snapshot_budget(self: &Arc<Self>) -> Option<&Arc<Self>> {
        let mut root = self;
        while let Some(parent) = root.parent() {
            if !memory_step::snapshot_step_valid(matches!(root.up, Up::Under(_)), root.limit, parent.limit) {
                return None;
            }
            root = parent;
        }
        memory_step::snapshot_root_eligible(root.is_prepaid()).then_some(root)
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
        held.extend(bytes, &mut self.account(0)).map_err(into_refusal)?;
        Ok(MemoryReservation { budget: Arc::clone(self), held, backing: Box::default() })
    }

    pub(crate) fn empty_reservation(self: &Arc<Self>) -> MemoryReservation {
        MemoryReservation { budget: Arc::clone(self), held: Held::nothing(), backing: Box::default() }
    }

    /// Admits new storage that also depends on already funded allocations.
    pub fn reserve_with_backing(self: &Arc<Self>, bytes: usize,
        backing: impl ExactSizeIterator<Item = Arc<MemoryReservation>>,
    ) -> Result<Arc<MemoryReservation>> {
        let bytes = memory_step::combined_backing_bytes(bytes, backing.len(), std::mem::size_of::<Arc<MemoryReservation>>())
            .ok_or_else(|| Anomaly::from_code(crate::errors::RESERVATION_SIZE, "Combined reservation exceeds addressable memory"))?;
        let mut lease = self.lease(bytes).map_err(|refusal| self.refused(refusal, 0))?;
        lease.backing = backing.collect();
        Ok(Arc::new(lease))
    }

    fn root(&self) -> &Self {
        let mut root = self;
        while let Some(parent) = root.parent() { root = parent; }
        root
    }

    fn turns(&self) -> Arc<Semaphore> { Arc::clone(self.state.reserve.get_or_init(|| AssertUnwindSafe(Arc::new(Semaphore::new(1))))) }

    /// The account of a reservation on this budget that holds `held` bytes.
    fn account(&self, held: usize) -> Chain<'_, Counts, TenantShare, Mutex<Beyond>, Lease, Counters> {
        levels::account(self, Counters, held)
    }

    /// Why this budget's own limit refuses.
    fn cause(&self) -> Cause {
        let for_pages = match &self.up {
            Up::Beyond(_, beyond) => beyond.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).for_pages,
            _ => false,
        };
        cause_from_kind(memory_step::cause_for_level(self.up_kind(), for_pages))
    }

    /// Counts the reservation controls created by a successful `reserve`, including this budget and every ancestor.
    /// Includes zero-byte reservations; failed reservations may construct fewer controls.
    /// Walks the immutable chain without allocating, reserving or changing counters; the count is stable for this budget's lifetime.
    /// Returns an error if the count exceeds usize.
    pub fn reservation_lease_count(&self) -> Result<usize> {
        let mut count = 1usize;
        let mut budget = self;
        while let Some(parent) = budget.parent() {
            count = rtdb_value::counter::next_usize(count, || Anomaly::from_code(crate::errors::RTDB_ALLOCATION_OVERFLOW, "Reservation ancestor count exceeds range"))?;
            budget = parent;
        }
        Ok(count)
    }

    /// Counts a reservation this budget's own limit refused.
    fn refuse(&self, bytes: usize, retained: usize, cause: Cause) -> Refusal {
        self.state.refused.fetch_add(1, Ordering::Relaxed);
        Refusal { bytes, limit: self.limit, retained, cause }
    }

    /// Reservations this budget's own limit has refused; an ancestor's refusal is counted on that ancestor alone.
    pub fn refused_count(&self) -> u64 { self.state.refused.load(Ordering::Relaxed) }

    /// Bytes retained by reservations on this budget and its descendants.
    pub fn used_bytes(&self) -> usize { self.state.used_bytes.load(Ordering::Acquire) }
    pub fn peak_bytes(&self) -> usize { self.state.peak_bytes.load(Ordering::Relaxed) }
    pub fn limit_bytes(&self) -> usize { self.limit }

    /// Estimates the bytes available under this limit and all ancestor limits.
    /// A subsequent reservation still checks the shared limits.
    pub fn available_bytes(&self) -> usize {
        let mut available = usize::MAX;
        let mut budget = Some(self);
        while let Some(current) = budget {
            available = memory_step::available_at_level(available, current.limit, current.used_bytes());
            let prepaid_settled = match &current.up {
                Up::Prepaid(_, lease) => lease.open().inspect(false).0,
                _ => false,
            };
            budget = match (memory_step::available_walk_next(current.up_kind(), prepaid_settled), &current.up) {
                (memory_step::AvailableWalk::Parent, Up::Under(parent))
                | (memory_step::AvailableWalk::Parent, Up::Prepaid(parent, _)) => Some(parent),
                (memory_step::AvailableWalk::ParentWithShare, Up::Shared(parent, share)) => {
                    available = memory_step::available_with_share(available, share.available_bytes());
                    Some(parent)
                }
                _ => None,
            };
        }
        available
    }
}

fn cause_from_kind(kind: memory_step::CauseKind) -> Cause {
    match kind {
        memory_step::CauseKind::Full => Cause::Full,
        memory_step::CauseKind::EraseTooLong => Cause::EraseTooLong,
        memory_step::CauseKind::PageTooLarge => Cause::PageTooLarge,
        memory_step::CauseKind::ReserveLent => Cause::ReserveLent,
        memory_step::CauseKind::TooManyLevels => Cause::TooManyLevels,
    }
}

fn cause_to_kind(cause: Cause) -> memory_step::CauseKind {
    match cause {
        Cause::Full => memory_step::CauseKind::Full,
        Cause::EraseTooLong => memory_step::CauseKind::EraseTooLong,
        Cause::PageTooLarge => memory_step::CauseKind::PageTooLarge,
        Cause::ReserveLent => memory_step::CauseKind::ReserveLent,
        Cause::TooManyLevels => memory_step::CauseKind::TooManyLevels,
    }
}

fn into_refusal(denied: Denied<'_, Counts, TenantShare, Mutex<Beyond>, Lease>) -> Refusal {
    match denied {
        Denied::Full { level, bytes, shown } => {
            let kind = memory_step::cause_for_denied(memory_step::DeniedKind::Full, cause_to_kind(level.cause()));
            level.refuse(bytes, shown, cause_from_kind(kind))
        }
        Denied::TooLarge { level, bytes } => {
            let kind = memory_step::cause_for_denied(memory_step::DeniedKind::TooLarge, memory_step::CauseKind::Full);
            level.refuse(bytes, level.used_bytes(), cause_from_kind(kind))
        }
        Denied::Lent { level, bytes } => {
            let kind = memory_step::cause_for_denied(memory_step::DeniedKind::Lent, memory_step::CauseKind::Full);
            level.refuse(bytes, level.used_bytes(), cause_from_kind(kind))
        }
    }
}

/// The counters and the locks of the budgets. What the proof believes of them ([`Books`]): an exchange stores the new number
/// exactly where it answers `Ok`, a subtraction takes off what it is told, and a lock gives its holder the value alone.
struct Counters;

#[cfg(all(verus_keep_ghost, feature = "verus"))]
vstd::prelude::verus! {
    #[verifier::external]
    impl levels::Shown for Counters {
        open spec fn sheet(&self) -> levels::Sheet {
            levels::Sheet {
                held: vstd::map::Map::empty(),
                beside: vstd::map::Map::empty(),
                others: vstd::map::Map::empty(),
            }
        }

        open spec fn seen(&self) -> vstd::seq::Seq<levels::Sheet> {
            vstd::seq::Seq::empty()
        }
    }
}

impl<'a> Books<'a, Counts, TenantShare, Mutex<Beyond>, Lease> for Counters {
    type Lease = Opened<'a>;

    fn shown(&self, level: &MemoryBudget) -> usize { level.state.used_bytes.load(Ordering::Relaxed) }
    fn raise(&mut self, level: &MemoryBudget, from: usize, to: usize) -> std::result::Result<(), usize> {
        let counts = &level.state;
        counts.used_bytes.compare_exchange_weak(from, to, Ordering::AcqRel, Ordering::Relaxed)?;
        if memory_step::peak_should_update(to, counts.peak_bytes.load(Ordering::Relaxed)) {
            counts.peak_bytes.fetch_max(to, Ordering::Relaxed);
        }
        Ok(())
    }
    fn lower(&mut self, level: &MemoryBudget, bytes: usize) -> usize { level.state.used_bytes.fetch_sub(bytes, Ordering::AcqRel) }

    fn grant(&mut self, _: &MemoryBudget, share: &TenantShare, bytes: usize) -> bool { share.admit(bytes) }
    fn give_share(&mut self, _: &MemoryBudget, share: &TenantShare, bytes: usize) { share.release(bytes); }

    fn hold(&mut self, level: &'a MemoryBudget, excess: &Mutex<Beyond>, bytes: usize)
        -> std::result::Result<(), Denied<'a, Counts, TenantShare, Mutex<Beyond>, Lease>>
    {
        let mut beyond = excess.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let next = overdraft::charge(beyond.bytes, bytes).ok_or(Denied::TooLarge { level, bytes })?;
        if beyond.turn.is_none() { beyond.turn = beyond.lent.upgrade().or_else(|| level.reserve_turn()); }
        if beyond.turn.is_none() { return Err(Denied::Lent { level, bytes }); }
        beyond.bytes = next;
        Ok(())
    }
    fn repay(&mut self, _: &MemoryBudget, excess: &Mutex<Beyond>, bytes: usize) -> usize {
        let mut beyond = excess.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let (repaid, left, keep) = overdraft::release(beyond.bytes, bytes, beyond.keeps_turn);
        beyond.bytes = left;
        if !keep { beyond.turn = None; }
        repaid
    }

    fn lease_of(&mut self, _: &MemoryBudget, lease: &'a Lease, settle: bool) -> (Opened<'a>, bool, usize) {
        let mut opened = lease.open();
        let (settled, bytes) = opened.inspect(settle);
        (opened, settled, bytes)
    }
    fn set_lease(&mut self, _: &MemoryBudget, lease: &mut Opened<'a>, bytes: usize) { lease.set(bytes); }
}

impl Drop for Paid {
    /// The region is gone, and its lease with it.
    fn drop(&mut self) {
        let bytes = self.funding.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner()).bytes;
        self.payer.account(bytes).give_back(bytes);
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
        self.held.extend(more, &mut self.budget.account(self.held.bytes()))
            .map_err(|denied| self.budget.refused(into_refusal(denied), self.held.bytes()))
    }

    /// Holds at least `bytes`. It asks no budget where it holds them already.
    pub fn cover(&mut self, bytes: usize) -> Result<()> {
        self.held.cover(bytes, &mut self.budget.account(self.held.bytes()))
            .map_err(|denied| self.budget.refused(into_refusal(denied), self.held.bytes()))
    }

    /// Holds exactly `bytes`: what an estimate had too much goes back, and what it lacked is taken. The bytes must cover every
    /// allocation retained under this lease. A total within what is held is never refused, and the recorded peaks stay.
    pub fn settle_to(&mut self, bytes: usize) -> Result<()> {
        self.held.settle(bytes, &mut self.budget.account(self.held.bytes()))
            .map_err(|denied| self.budget.refused(into_refusal(denied), self.held.bytes()))
    }

    /// Pays for `entries` of a container in `room`, and for `beside` more that they move from.
    pub(crate) fn make_room(&mut self, room: &mut Room, entries: usize, beside: usize, kind: Kind) -> Result<()> {
        let mut account = self.budget.account(self.held.bytes());
        room.make(entries, beside, kind, &mut self.held, &mut account).map_err(|short| match short {
            Short::Refused(denied) => self.budget.refused(into_refusal(denied), self.held.bytes()),
            Short::TooLarge => Anomaly::from_code(crate::errors::RESERVATION_SIZE, "A container exceeds addressable memory"),
        })
    }

    /// Gives back what `entries` of a container do not need.
    pub(crate) fn trim_room(&mut self, room: &mut Room, entries: usize, kind: Kind) {
        let mut account = self.budget.account(self.held.bytes());
        room.trim(entries, kind, &mut self.held, &mut account);
    }

    /// Transfers part of this grant to an independently released reservation for storage with independent backing.
    pub fn split_off(&mut self, bytes: usize) -> Result<Arc<Self>> {
        let held = self.held.split(bytes)
            .ok_or_else(|| Anomaly::from_code(crate::errors::UNDERSIZED_RESERVATION, "Allocation exceeds its reservation"))?;
        Ok(Arc::new(Self { budget: Arc::clone(&self.budget), held, backing: Box::default() }))
    }

    /// Moves an independent charge between reservations on the same budget without acquiring it again.
    pub fn absorb(&mut self, other: &mut Self) -> Result<()> {
        match memory_step::absorb_precheck(Arc::ptr_eq(&self.budget, &other.budget), other.backing.is_empty()) {
            memory_step::AbsorbCheck::DifferentBudget => {
                return Err(Anomaly::from_code(crate::errors::RESERVATION_BUDGET, "Reservations belong to different budgets"));
            }
            memory_step::AbsorbCheck::HasBacking => {
                return Err(Anomaly::from_code(crate::errors::RESERVATION_BACKING, "Reservation depends on other allocations"));
            }
            memory_step::AbsorbCheck::Admitted => {}
        }
        if !self.held.join(&mut other.held) {
            return Err(Anomaly::from_code(crate::errors::RESERVATION_SIZE, "Combined reservation exceeds addressable memory"));
        }
        Ok(())
    }

    fn keep(&mut self, bytes: usize) { self.held.keep(bytes, &mut self.budget.account(self.held.bytes())); }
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
    assert!(erase.scope().may_go_beyond() && node.replay_overdraft().may_go_beyond() && !node.scope().may_go_beyond());
}

#[test]
fn a_second_replay_charge_before_the_first_is_counted_cannot_wrap_the_excess() {
    let node = MemoryBudget::new(0);
    let replay = node.replay_overdraft();
    let Up::Beyond(_, excess) = &replay.up else { panic!("expected an overdraft") };
    assert!(Counters.hold(&replay, excess, usize::MAX).is_ok());
    assert_eq!(replay.used_bytes(), 0);
    assert!(matches!(Counters.hold(&replay, excess, 1), Err(Denied::TooLarge { bytes: 1, .. })));
    assert_eq!(replay.reserve(1).unwrap_err().code, crate::errors::MEMORY_BUDGET_EXCEEDED);
    assert_eq!(replay.used_bytes(), 0);
    assert!(node.replay_overdraft().try_reserve(1).is_none());
    assert_eq!(Counters.repay(&replay, excess, usize::MAX), usize::MAX);
    assert!(node.replay_overdraft().try_reserve(1).is_some());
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

#[test]
fn a_chain_that_is_too_long_says_so_by_name() {
    let node = MemoryBudget::new(100);
    let mut last = Arc::clone(&node);
    for _ in 1..MOST_LEVELS { last = last.scope(); }
    assert_eq!(last.reservation_lease_count().unwrap(), MOST_LEVELS);
    let held = last.reserve(40).unwrap();
    assert_eq!(node.used_bytes(), 40);

    let too_deep = last.scope();
    let refused = too_deep.reserve(1).unwrap_err();
    assert_eq!(refused.code, crate::errors::TOO_MANY_BUDGET_LEVELS);
    assert!(!refused.is_memory_exhausted(), "nobody waits for room or raises the limit");
    for below in [too_deep.scope(), too_deep.overdraft(), last.overdraft()] {
        assert_eq!(below.reserve(1).unwrap_err().code, crate::errors::TOO_MANY_BUDGET_LEVELS);
    }
    let region = last.prepay_reclaimable(10).unwrap();
    assert_eq!(region.reserve(1).unwrap_err().code, crate::errors::TOO_MANY_BUDGET_LEVELS);
    assert_eq!(node.used_bytes(), 40, "what the region paid came back at once");
    drop(held);
    assert_eq!(node.used_bytes(), 0);
}

/// The longest chain that the code opens today: a database of the node, the memory of its queries, one statement, one read, its
/// cursor, one operator, the region for its sketches, a group of a scan, a page that is decoded and the scratch of a batch.
#[test]
fn the_longest_chain_of_today_fits_twice() {
    let node = MemoryBudget::new(1 << 20);
    let database = crate::fair::FairMemoryPool::new(node.scope()).tenant_budget(rtdb_value::coord::DatabaseId::from_log_number(1));
    let cursor = database.scope().scope().scope_of_read(usize::MAX).scope();
    let region = cursor.scope().prepay_reclaimable(1 << 19).unwrap();
    let scratch = region.scope_with_limit(1 << 18).scope().scope_with_limit(1 << 17);
    assert!(scratch.depth < MOST_LEVELS / 2, "{} budgets above it", scratch.depth);
    drop(scratch.reserve(1 << 17).unwrap());
    drop((region, scratch));
    assert_eq!(node.used_bytes(), 0);
}

#[test]
fn an_overdraft_that_is_too_large_asks_neither_its_parent_nor_the_turn() {
    let node = MemoryBudget::new(100);
    let erase = node.overdraft();
    assert_eq!(erase.reserve(ERASE_READ_BYTES + 1).unwrap_err().code, crate::errors::ERASE_READS_TOO_LONG);
    assert_eq!((node.used_bytes(), node.peak_bytes(), node.refused_count()), (0, 0, 0));
    let other = node.overdraft();
    let beyond = other.reserve(101).unwrap();
    assert_eq!(erase.reserve(101).unwrap_err().code, crate::errors::ERASE_RESERVE_LENT);
    assert_eq!((erase.used_bytes(), erase.peak_bytes()), (0, 0), "it counts itself last, so a refusal leaves no peak");
    drop(beyond);
}

#[test]
fn a_settled_region_takes_from_its_payer_first_and_a_refusal_changes_neither() {
    let node = MemoryBudget::new(12);
    let region = node.prepay_reclaimable(10).unwrap();
    let held = region.reserve(4).unwrap();
    region.settle_prepaid();
    assert_eq!((region.used_bytes(), node.used_bytes()), (4, 4));
    assert!(region.reserve(7).is_err(), "its own limit");
    let other = node.reserve(5).unwrap();
    assert!(region.reserve(4).is_err(), "the node has no room");
    assert_eq!((region.used_bytes(), node.used_bytes()), (4, 9));
    let more = region.reserve(3).unwrap();
    assert_eq!((region.used_bytes(), node.used_bytes()), (7, 12));
    drop((held, more));
    assert_eq!((region.used_bytes(), node.used_bytes()), (0, 5));
    drop(other);
}
