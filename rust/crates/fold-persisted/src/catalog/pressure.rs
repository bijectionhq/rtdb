use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use parking_lot::Mutex;
use {rtdb_value::error::{Anomaly, Overload, Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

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
#[derive(Debug)]
pub struct UnpublishedBudget {
    limits: Limits,
    budget: Arc<MemoryBudget>,
    live: Mutex<u64>,
    /// This owner's share of `U` (SHARD-v2 R60): the database's configured `U` divided among the shards that own places, set at
    /// each admission from the placement the writer holds ([`Self::admit_within`]). `u64::MAX` before one, as at one shard.
    share: AtomicU64,
}

impl UnpublishedBudget {
    pub fn new(limits: Limits) -> Result<Arc<Self>> {
        let limit = usize::try_from(limits.unpublished_bytes)
            .map_err(|_| Anomaly::from_code(crate::errors::UNPUBLISHED_LIMIT, "The unpublished byte limit exceeds addressable memory"))?;
        Ok(Arc::new(Self { limits, budget: MemoryBudget::new(limit), live: Mutex::new(0), share: AtomicU64::new(u64::MAX) }))
    }

    pub fn limits(&self) -> &Limits { &self.limits }

    /// The bytes this budget may hold unpublished: the configured `U`, or this owner's share of it where the database is placed
    /// across owners (SHARD-v2 R60). The shares of the owners sum to at most `U`, so the database's total is held with each
    /// shard refusing on its own.
    pub fn bound(&self) -> u64 { self.limits.unpublished_bytes.min(self.share.load(Ordering::Acquire)) }

    /// The share of `u` that one of `owners` shards holds: `u / owners`, so that all of them sum to at most `u`. One owner holds `u`.
    pub fn share_of(u: u64, owners: u32) -> u64 { u / u64::from(owners.max(1)) }

    /// [`Self::admit`] under this owner's share of `U`, `owners` being the shards that own places in the placement the writer holds,
    /// home included. A shard over its share is refused `Overloaded{UnpublishedBytes}` while the database as a whole holds room:
    /// the refusal is of this shard alone. One owner is the unplaced database, whose bound is `U` as before.
    pub fn admit_within(self: &Arc<Self>, batch: u64, max_l0: u32, owners: u32) -> Result<Admission> {
        self.share.store(Self::share_of(self.limits.unpublished_bytes, owners), Ordering::Release);
        self.admit(batch, max_l0)
    }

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

    // Fixtures are guesses (unrun): U is 100, so two owners hold 50 each and three hold 33.
    #[test]
    fn an_owner_is_refused_past_its_share_of_u_while_the_database_total_holds_and_one_owner_holds_all_of_u() {
        let budget = UnpublishedBudget::new(LIMITS).unwrap();
        assert_eq!(UnpublishedBudget::share_of(100, 3), 33);
        assert!(3 * UnpublishedBudget::share_of(100, 3) <= 100, "the shares sum to at most U");
        let first = budget.admit_within(50, 0, 2).unwrap();
        assert_eq!(budget.bound(), 50);
        let refused = budget.admit_within(1, 0, 2).unwrap_err();
        assert_eq!(refused.overload(), Some(Overload::UnpublishedBytes), "this owner is full though the database holds room");
        drop(first);
        let alone = budget.admit_within(100, 0, 1).unwrap();
        assert_eq!(budget.bound(), 100, "one owner is the unplaced database: U as before");
        drop(alone);
        let mut grown = budget.admit_within(10, 0, 4).unwrap();
        assert!(grown.charge(26).is_err(), "a charge grows the reservation within the share as well");
        grown.charge(25).unwrap();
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
