use std::{sync::Arc, time::Instant};

use parking_lot::Mutex;
use {rtdb_value::error::{Anomaly, Overload, Result}, rtdb_budget::{escrow::{Ask, Block, Lent}, memory::{MemoryBudget, MemoryReservation}}};

/// Write-pressure overload dimensions owned by the table catalog's admission gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WritePressure {
    UnpublishedBytes,
    CompactionBacklog,
}

impl WritePressure {
    pub const fn overload(self) -> Overload {
        match self {
            Self::UnpublishedBytes => Overload::UnpublishedBytes,
            Self::CompactionBacklog => Overload::CompactionBacklog,
        }
    }

    pub fn into_anomaly(self) -> Anomaly {
        let message = match self {
            Self::UnpublishedBytes => "the database's unpublished bytes are at their limit; retry once a flush completes",
            Self::CompactionBacklog => "a table's level-0 file count is at its limit; retry once compaction catches up",
        };
        self.into_anomaly_with(message)
    }

    pub fn into_anomaly_with(self, message: impl Into<String>) -> Anomaly {
        Anomaly::overloaded(self.overload(), message)
    }
}

/// Configured bounds on a database's writer memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub unpublished_bytes: u64,
    pub l0_files_per_table: u32,
}

/// Err(UnpublishedBytes) iff unpublished + batch > l.unpublished_bytes;
/// Err(CompactionBacklog) iff max_l0 >= l.l0_files_per_table (max over the tables the batch touches).
pub fn admit_bytes(unpublished: u64, batch: u64, max_l0: u32, l: &Limits) -> std::result::Result<(), WritePressure> {
    if unpublished.checked_add(batch).is_none_or(|total| total > l.unpublished_bytes) {
        return Err(WritePressure::UnpublishedBytes);
    }
    if max_l0 >= l.l0_files_per_table {
        return Err(WritePressure::CompactionBacklog);
    }
    Ok(())
}

/// A database's `U` budget: the live index's retained bytes plus the bytes of admitted batches not yet absorbed into it.
/// Admitted bytes are held as reservations in a budget limited to `U`; live bytes are reported by the writer after each
/// apply and absorb.
///
/// `U` is an escrowed bound (SHARD-v2 R59). An unplaced database has one owner, which holds the whole of `U` and never asks anyone.
/// Once the database is placed ([`Self::lease`]) each owner holds a leased block of `U` ([`Block`]); an admission within the block
/// is the owner's own bounded add, and only an exhausted block asks home for more ([`Self::refill`]), which refuses only once every
/// owner's unspent block is back, so a refusal means the database as a whole reached `U`.
#[derive(Debug)]
pub struct UnpublishedBudget {
    limits: Limits,
    budget: Arc<MemoryBudget>,
    live: Mutex<u64>,
    /// This owner's block of `U`. Taken only after `live` is released, never the other way round.
    quota: Mutex<Block>,
}

impl UnpublishedBudget {
    pub fn new(limits: Limits) -> Result<Arc<Self>> {
        let limit = usize::try_from(limits.unpublished_bytes)
            .map_err(|_| Anomaly::from_code(crate::errors::UNPUBLISHED_LIMIT, "The unpublished byte limit exceeds addressable memory"))?;
        Ok(Arc::new(Self { limits, budget: MemoryBudget::new(limit), live: Mutex::new(0), quota: Mutex::new(Block::sovereign(limits.unpublished_bytes)) }))
    }

    pub fn limits(&self) -> &Limits { &self.limits }

    /// The bytes this budget may hold unpublished as of now: `U`, or the block of it this owner holds while the database is placed.
    pub fn bound(&self) -> u64 { self.bound_at(Instant::now()) }

    /// [`Self::bound`] as of `now`: a block whose lease lapsed holds nothing.
    pub fn bound_at(&self, now: Instant) -> u64 { self.limits.unpublished_bytes.min(self.quota.lock().capacity(now)) }

    /// The database is placed across owners: this owner's whole of `U` becomes a block it holds on a lease, and its first admission
    /// borrows it. One-way, and idempotent: a placement that later shrinks to one owner leaves the parent lending the one owner all of `U`.
    pub fn lease(&self) {
        let mut quota = self.quota.lock();
        if quota.is_sovereign() {
            *quota = Block::empty();
        }
    }

    /// Whether the database is placed and this owner holds a leased block rather than the whole of `U`.
    pub fn is_leased(&self) -> bool { !self.quota.lock().is_sovereign() }

    /// The call a leased owner owes home as of `now` to keep its block: a renewal that folds its unspent balance back when home asked.
    /// `None` for the owner of the whole of `U`, and while the lease needs no contact.
    pub fn renewal(&self, now: Instant) -> Option<Ask> {
        let used = self.unpublished();
        let mut quota = self.quota.lock();
        (!quota.is_sovereign() && quota.wants_contact(now)).then(|| quota.renewal(used, now))
    }

    /// The call a leased owner makes to admit `batch` more bytes, `None` while its block holds the room: a spend within the block
    /// is single-owner. `fold` returns the owner's unspent balance with the ask, as home asked before it refuses.
    pub fn refill(&self, batch: u64, fold: bool, now: Instant) -> Option<Ask> {
        let used = self.unpublished();
        let mut quota = self.quota.lock();
        if quota.is_sovereign() || (!fold && quota.admit(used, batch, now).is_ok()) {
            return None;
        }
        Some(quota.ask(used, batch, self.limits.unpublished_bytes, fold, now))
    }

    /// Takes home's answer to an ask sent at `sent`.
    pub fn lent(&self, lent: &Lent, sent: Instant) { self.quota.lock().lent(lent, sent); }

    /// Live bytes plus admitted bytes not yet absorbed: the `unpublished` input to [`admit_bytes`].
    pub fn unpublished(&self) -> u64 { Self::total(*self.live.lock(), &self.budget) }

    fn total(live: u64, budget: &MemoryBudget) -> u64 { live.saturating_add(budget.used_bytes() as u64) }

    /// Records the live index's retained bytes after an apply or an absorb.
    pub fn set_live(&self, bytes: u64) { *self.live.lock() = bytes; }

    /// Admits a batch of `batch` bytes touching tables whose largest level-0 count is `max_l0`, reserving its bytes.
    /// A refusal is `Anomaly::overloaded` and reserves nothing.
    pub fn admit(self: &Arc<Self>, batch: u64, max_l0: u32) -> Result<Admission> {
        let live = self.live.lock();
        admit_bytes(Self::total(*live, &self.budget), batch, max_l0, &Limits { unpublished_bytes: self.bound(), ..self.limits })
            .map_err(WritePressure::into_anomaly)?;
        let reservation = self.reserve(batch)?;
        drop(live);
        Ok(Admission { scope: Scope::Unpublished(Arc::clone(self)), reservation, charged: 0 })
    }

    fn reserve(&self, bytes: u64) -> Result<MemoryReservation> {
        let bytes = usize::try_from(bytes).map_err(|_| WritePressure::UnpublishedBytes.into_anomaly())?;
        let reservation = self.budget.try_reserve(bytes).ok_or_else(|| WritePressure::UnpublishedBytes.into_anomaly())?;
        Arc::try_unwrap(reservation).map_err(|_| Anomaly::from_code(crate::errors::ADMISSION, "A fresh reservation is shared"))
    }

    fn grow(&self, reservation: &mut MemoryReservation, to: u64) -> Result<()> {
        let live = self.live.lock();
        let extra = to.saturating_sub(reservation.bytes() as u64);
        if Self::total(*live, &self.budget).checked_add(extra).is_none_or(|total| total > self.bound()) {
            return Err(WritePressure::UnpublishedBytes.into_anomaly());
        }
        let to = usize::try_from(to).map_err(|_| WritePressure::UnpublishedBytes.into_anomaly())?;
        reservation.grow_to(to).map_err(|_| WritePressure::UnpublishedBytes.into_anomaly())
    }
}

/// The bytes one admitted batch holds in its database's `U` budget, from `admit_bytes` until the batch is absorbed, or the
/// bytes one read holds in the budget it was scoped from.
/// Rows prefetched for the decision or the read are charged to it; a charge past the reservation grows it only while its
/// budget has room.
#[derive(Debug)]
pub struct Admission {
    scope: Scope,
    reservation: MemoryReservation,
    charged: u64,
}

/// What an admission's reservation is charged against.
#[derive(Debug)]
enum Scope {
    /// A batch's admission: growth is checked against `U`.
    Unpublished(Arc<UnpublishedBudget>),
    /// A read's: growth is checked by the budget the reservation was taken from, and never touches `U`.
    Read,
}

impl Admission {
    /// An admission for a serving or writer read, reserving its prefetched rows from `scope`, such as the node budget.
    pub fn read(scope: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = Arc::try_unwrap(scope.reserve(0)?)
            .map_err(|_| Anomaly::from_code(crate::errors::ADMISSION, "A fresh reservation is shared"))?;
        Ok(Self { scope: Scope::Read, reservation, charged: 0 })
    }

    pub fn reserved(&self) -> u64 { self.reservation.bytes() as u64 }
    pub fn charged(&self) -> u64 { self.charged }
    pub fn reservation(&self) -> &MemoryReservation { &self.reservation }
    /// Growing the reservation directly bypasses the `U` check; [`Admission::charge`] is the admitted path.
    pub fn reservation_mut(&mut self) -> &mut MemoryReservation { &mut self.reservation }

    /// Charges `bytes` of prefetched reads, refusing with nothing charged when the budget is full: a batch's admission
    /// refuses `Overloaded{UnpublishedBytes}`, and a read's refuses as its budget does.
    pub fn charge(&mut self, bytes: u64) -> Result<()> {
        let charged = self.charged.checked_add(bytes).ok_or_else(|| WritePressure::UnpublishedBytes.into_anomaly())?;
        if charged > self.reserved() {
            match &self.scope {
                Scope::Unpublished(budget) => budget.grow(&mut self.reservation, charged)?,
                Scope::Read => self.reservation.grow_to(usize::try_from(charged)
                    .map_err(|_| Anomaly::from_code(crate::errors::READ_ADMISSION, "A read's charge exceeds addressable memory"))?)?,
            }
        }
        self.charged = charged;
        Ok(())
    }

    /// The bytes a decision's staged write may hold under this admission: what its reservation holds beyond the reads
    /// charged to it, and what `U` has left. A read's admission bounds nothing it stages.
    pub fn staging_room(&self) -> u64 {
        match &self.scope {
            Scope::Unpublished(budget) => {
                let free = budget.bound().saturating_sub(budget.unpublished());
                self.reserved().saturating_sub(self.charged).saturating_add(free)
            }
            Scope::Read => u64::MAX,
        }
    }

    /// Holds a decision's staged write of `bytes` beside the reads charged to it, growing the reservation within `U`, so
    /// that `U` counts the rows the batch will apply rather than its request's size.
    pub fn hold_staged(&mut self, bytes: u64) -> Result<()> {
        let to = self.charged.checked_add(bytes).ok_or_else(|| WritePressure::UnpublishedBytes.into_anomaly())?;
        if to <= self.reserved() { return Ok(()); }
        match &self.scope {
            Scope::Unpublished(budget) => budget.grow(&mut self.reservation, to),
            Scope::Read => Ok(()),
        }
    }

    /// Returns charged read bytes once the decision that needed them has been applied.
    pub fn release(&mut self, bytes: u64) { self.charged = self.charged.saturating_sub(bytes); }
}

impl rtdb_typed::read::Admission for Admission {
    fn charge(&mut self, bytes: u64) -> Result<()> { Admission::charge(self, bytes) }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_budget::escrow::{Parent, Reply};

    use super::*;

    const LIMITS: Limits = Limits { unpublished_bytes: 100, l0_files_per_table: 4 };

    #[test]
    fn admit_bytes_refuses_exactly_past_either_limit() {
        assert_eq!(admit_bytes(60, 40, 3, &LIMITS), Ok(()));
        assert_eq!(admit_bytes(60, 41, 3, &LIMITS), Err(WritePressure::UnpublishedBytes));
        assert_eq!(admit_bytes(u64::MAX, 1, 0, &LIMITS), Err(WritePressure::UnpublishedBytes));
        assert_eq!(admit_bytes(0, 0, 4, &LIMITS), Err(WritePressure::CompactionBacklog));
    }

    #[test]
    fn admissions_hold_their_bytes_until_dropped_and_count_live_bytes() {
        let budget = UnpublishedBudget::new(LIMITS).unwrap();
        budget.set_live(30);
        let first = budget.admit(50, 0).unwrap();
        assert_eq!(budget.unpublished(), 80);
        let refused = budget.admit(21, 0).unwrap_err();
        assert_eq!(refused.overload(), Some(Overload::UnpublishedBytes));
        assert_eq!(budget.unpublished(), 80, "a refusal reserves nothing");
        drop(first);
        assert_eq!(budget.unpublished(), 30);
    }

    // Fixtures are guesses (unrun): U is 100; `Parent` stands in for home.
    fn borrow(budget: &Arc<UnpublishedBudget>, parent: &mut Parent<u32>, owner: u32, batch: u64, fold: bool, now: Instant) -> Reply {
        let ask = budget.refill(batch, fold, now).expect("the block is short");
        let reply = parent.borrow(owner, ask, now);
        if let Reply::Lent(lent) = &reply {
            budget.lent(lent, now);
        }
        reply
    }

    #[test]
    fn an_unplaced_database_holds_the_whole_of_u_and_asks_nobody() {
        let (budget, now) = (UnpublishedBudget::new(LIMITS).unwrap(), Instant::now());
        assert!(!budget.is_leased());
        assert_eq!(budget.bound(), 100);
        assert!(budget.refill(100, false, now).is_none() && budget.renewal(now).is_none());
        let all = budget.admit(100, 0).unwrap();
        drop(all);
    }

    #[test]
    fn a_leased_owner_admits_within_its_block_and_borrows_only_when_it_runs_out() {
        let (budget, now) = (UnpublishedBudget::new(LIMITS).unwrap(), Instant::now());
        let mut parent: Parent<u32> = Parent::fresh(100);
        budget.lease();
        assert_eq!(budget.bound_at(now), 0, "a leased owner holds nothing until it borrows");
        assert!(matches!(borrow(&budget, &mut parent, 1, 10, false, now), Reply::Lent(_)));
        assert_eq!(budget.bound_at(now), 50);
        let first = budget.admit(50, 0).unwrap();
        assert!(budget.refill(0, false, now).is_none(), "an admission within the block asks nobody");
        assert!(budget.refill(1, false, now).is_some(), "an exhausted block asks the parent");
        drop(first);
    }

    #[test]
    fn a_quota_refuses_only_when_the_database_total_reaches_u() {
        let (a, b, now) = (UnpublishedBudget::new(LIMITS).unwrap(), UnpublishedBudget::new(LIMITS).unwrap(), Instant::now());
        let mut parent: Parent<u32> = Parent::fresh(100);
        a.lease();
        b.lease();
        assert!(matches!(borrow(&a, &mut parent, 1, 10, false, now), Reply::Lent(_)));
        let held_a = a.admit(10, 0).unwrap();
        assert!(matches!(borrow(&b, &mut parent, 2, 40, false, now), Reply::Lent(_)));
        let held_b = b.admit(40, 0).unwrap();
        // A holds 50 and used 10; B holds 40 and used 40. B needs 30 more: 10 free, so A's unspent 40 must come back first.
        assert!(matches!(borrow(&b, &mut parent, 2, 30, false, now), Reply::Pending { fold: true, .. }), "never refused while A's balance is out");
        assert!(matches!(borrow(&b, &mut parent, 2, 30, true, now), Reply::Pending { fold: false, .. }));
        // A learns it is revoked at its next contact, which its lease asks for in its last third.
        let later = now + Duration::from_secs(21);
        assert!(a.renewal(now).is_none(), "no contact is due early in the lease");
        let renewal = a.renewal(later).expect("A's lease asks for contact in its last third");
        let Reply::Lent(lent) = parent.borrow(1, renewal, later) else { panic!("a renewal is lent") };
        assert!(lent.revoke);
        a.lent(&lent, later);
        let folded = a.renewal(later).expect("A folds when revoked");
        parent.borrow(1, folded, later);
        assert!(matches!(borrow(&b, &mut parent, 2, 30, true, later), Reply::Lent(_)), "A and B hold 10 + 40 of 100, so 30 fits");
        let held_b_more = b.admit(30, 0).unwrap();
        // Now 10 + 70 are used. B asks for 30 more: only 20 are free, and every block is back, so the database is at U.
        let refused = borrow(&b, &mut parent, 2, 30, true, later);
        assert!(matches!(refused, Reply::Refused(rtdb_budget::escrow::Refused { max: 100, held: 80 })));
        drop((held_a, held_b, held_b_more));
    }

    #[test]
    fn a_lapsed_block_admits_nothing_until_it_borrows_again() {
        let (budget, now) = (UnpublishedBudget::new(LIMITS).unwrap(), Instant::now());
        let mut parent: Parent<u32> = Parent::fresh(100);
        budget.lease();
        borrow(&budget, &mut parent, 1, 10, false, now);
        let later = now + rtdb_budget::escrow::LEASE_TTL;
        assert_eq!(budget.bound_at(later), 0);
        assert!(budget.refill(1, false, later).is_some());
    }

    #[test]
    fn a_read_charge_past_u_refuses_and_leaves_the_admission_unchanged() {
        let budget = UnpublishedBudget::new(LIMITS).unwrap();
        let mut admission = budget.admit(10, 0).unwrap();
        admission.charge(10).unwrap();
        admission.charge(80).unwrap();
        assert_eq!(admission.reserved(), 90);
        let refused = admission.charge(11).unwrap_err();
        assert_eq!(refused.overload(), Some(Overload::UnpublishedBytes));
        assert_eq!(admission.charged(), 90);
    }

    #[test]
    fn a_staged_write_is_held_within_the_room_u_leaves_and_refused_past_it() {
        let budget = UnpublishedBudget::new(LIMITS).unwrap();
        budget.set_live(30);
        let mut admission = budget.admit(10, 0).unwrap();
        admission.charge(5).unwrap();
        assert_eq!(admission.staging_room(), 5 + 60, "the reservation's unread bytes and what U has left");
        admission.hold_staged(65).unwrap();
        assert_eq!(budget.unpublished(), 100);
        let refused = admission.hold_staged(66).unwrap_err();
        assert_eq!(refused.overload(), Some(Overload::UnpublishedBytes));
    }

    #[test]
    fn a_read_admission_charges_its_scope_and_never_u() {
        let node = MemoryBudget::new(100);
        let unpublished = UnpublishedBudget::new(LIMITS).unwrap();
        let mut read = Admission::read(&node).unwrap();
        read.charge(60).unwrap();
        assert_eq!(node.used_bytes(), 60);
        assert_eq!(unpublished.unpublished(), 0);
        assert!(read.charge(41).is_err(), "the scope refuses past its own limit");
        assert_eq!(read.charged(), 60);
        drop(read);
        assert_eq!(node.used_bytes(), 0);
    }
}
