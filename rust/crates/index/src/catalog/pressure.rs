use std::sync::Arc;

use parking_lot::Mutex;
use rtdb_types::{Anomaly, MemoryBudget, MemoryReservation, Result};

pub use rtdb_types::OverloadCause;

/// Configured bounds on a database's holder memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub unannounced_bytes: u64,
    pub l0_files_per_table: u32,
}

/// Err(UnannouncedBytes) iff unannounced + batch > l.unannounced_bytes;
/// Err(CompactionBacklog) iff max_l0 >= l.l0_files_per_table (max over the tables the batch touches).
pub fn admit_bytes(unannounced: u64, batch: u64, max_l0: u32, l: &Limits) -> std::result::Result<(), OverloadCause> {
    if unannounced.checked_add(batch).is_none_or(|total| total > l.unannounced_bytes) {
        return Err(OverloadCause::UnannouncedBytes);
    }
    if max_l0 >= l.l0_files_per_table {
        return Err(OverloadCause::CompactionBacklog);
    }
    Ok(())
}

/// A database's `U` budget: the live index's retained bytes plus the bytes of admitted batches not yet absorbed into it.
/// Admitted bytes are held as reservations in a budget limited to `U`; live bytes are reported by the holder after each
/// apply and absorb.
#[derive(Debug)]
pub struct UnannouncedBudget {
    limits: Limits,
    budget: Arc<MemoryBudget>,
    live: Mutex<u64>,
}

impl UnannouncedBudget {
    pub fn new(limits: Limits) -> Result<Arc<Self>> {
        let limit = usize::try_from(limits.unannounced_bytes)
            .map_err(|_| Anomaly::incorrect("rtdb.index/unannounced-limit", "The unannounced byte limit exceeds addressable memory"))?;
        Ok(Arc::new(Self { limits, budget: MemoryBudget::new(limit), live: Mutex::new(0) }))
    }

    pub fn limits(&self) -> &Limits { &self.limits }

    /// Live bytes plus admitted bytes not yet absorbed: the `unannounced` input to [`admit_bytes`].
    pub fn unannounced(&self) -> u64 { Self::total(*self.live.lock(), &self.budget) }

    fn total(live: u64, budget: &MemoryBudget) -> u64 { live.saturating_add(budget.used_bytes() as u64) }

    /// Records the live index's retained bytes after an apply or an absorb.
    pub fn set_live(&self, bytes: u64) { *self.live.lock() = bytes; }

    /// Admits a batch of `batch` bytes touching tables whose largest level-0 count is `max_l0`, reserving its bytes.
    /// A refusal is `Anomaly::overloaded` and reserves nothing.
    pub fn admit(self: &Arc<Self>, batch: u64, max_l0: u32) -> Result<Admission> {
        let live = self.live.lock();
        admit_bytes(Self::total(*live, &self.budget), batch, max_l0, &self.limits).map_err(Anomaly::overloaded)?;
        let reservation = self.reserve(batch)?;
        drop(live);
        Ok(Admission { scope: Scope::Unannounced(Arc::clone(self)), reservation, charged: 0 })
    }

    fn reserve(&self, bytes: u64) -> Result<MemoryReservation> {
        let bytes = usize::try_from(bytes).map_err(|_| Anomaly::overloaded(OverloadCause::UnannouncedBytes))?;
        let reservation = self.budget.try_reserve(bytes).ok_or_else(|| Anomaly::overloaded(OverloadCause::UnannouncedBytes))?;
        Arc::try_unwrap(reservation).map_err(|_| Anomaly::fault("rtdb.index/admission", "A fresh reservation is shared"))
    }

    fn grow(&self, reservation: &mut MemoryReservation, to: u64) -> Result<()> {
        let live = self.live.lock();
        let extra = to.saturating_sub(reservation.bytes() as u64);
        if Self::total(*live, &self.budget).checked_add(extra).is_none_or(|total| total > self.limits.unannounced_bytes) {
            return Err(Anomaly::overloaded(OverloadCause::UnannouncedBytes));
        }
        let to = usize::try_from(to).map_err(|_| Anomaly::overloaded(OverloadCause::UnannouncedBytes))?;
        reservation.grow_to(to).map_err(|_| Anomaly::overloaded(OverloadCause::UnannouncedBytes))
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
    Unannounced(Arc<UnannouncedBudget>),
    /// A read's: growth is checked by the budget the reservation was taken from, and never touches `U`.
    Read,
}

impl Admission {
    /// An admission for a serving or holder read, reserving its prefetched rows from `scope`, such as the node budget.
    pub fn read(scope: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = Arc::try_unwrap(scope.reserve(0)?)
            .map_err(|_| Anomaly::fault("rtdb.index/admission", "A fresh reservation is shared"))?;
        Ok(Self { scope: Scope::Read, reservation, charged: 0 })
    }

    pub fn reserved(&self) -> u64 { self.reservation.bytes() as u64 }
    pub fn charged(&self) -> u64 { self.charged }
    pub fn reservation(&self) -> &MemoryReservation { &self.reservation }
    /// Growing the reservation directly bypasses the `U` check; [`Admission::charge`] is the admitted path.
    pub fn reservation_mut(&mut self) -> &mut MemoryReservation { &mut self.reservation }

    /// Charges `bytes` of prefetched reads, refusing with nothing charged when the budget is full: a batch's admission
    /// refuses `Overloaded{UnannouncedBytes}`, and a read's refuses as its budget does.
    pub fn charge(&mut self, bytes: u64) -> Result<()> {
        let charged = self.charged.checked_add(bytes).ok_or_else(|| Anomaly::overloaded(OverloadCause::UnannouncedBytes))?;
        if charged > self.reserved() {
            match &self.scope {
                Scope::Unannounced(budget) => budget.grow(&mut self.reservation, charged)?,
                Scope::Read => self.reservation.grow_to(usize::try_from(charged)
                    .map_err(|_| Anomaly::incorrect("rtdb.index/read-admission", "A read's charge exceeds addressable memory"))?)?,
            }
        }
        self.charged = charged;
        Ok(())
    }

    /// Returns charged read bytes once the decision that needed them has been applied.
    pub fn release(&mut self, bytes: u64) { self.charged = self.charged.saturating_sub(bytes); }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: Limits = Limits { unannounced_bytes: 100, l0_files_per_table: 4 };

    #[test]
    fn admit_bytes_refuses_exactly_past_either_limit() {
        assert_eq!(admit_bytes(60, 40, 3, &LIMITS), Ok(()));
        assert_eq!(admit_bytes(60, 41, 3, &LIMITS), Err(OverloadCause::UnannouncedBytes));
        assert_eq!(admit_bytes(u64::MAX, 1, 0, &LIMITS), Err(OverloadCause::UnannouncedBytes));
        assert_eq!(admit_bytes(0, 0, 4, &LIMITS), Err(OverloadCause::CompactionBacklog));
    }

    #[test]
    fn admissions_hold_their_bytes_until_dropped_and_count_live_bytes() {
        let budget = UnannouncedBudget::new(LIMITS).unwrap();
        budget.set_live(30);
        let first = budget.admit(50, 0).unwrap();
        assert_eq!(budget.unannounced(), 80);
        let refused = budget.admit(21, 0).unwrap_err();
        assert_eq!(refused.overload_cause(), Some(OverloadCause::UnannouncedBytes));
        assert_eq!(budget.unannounced(), 80, "a refusal reserves nothing");
        drop(first);
        assert_eq!(budget.unannounced(), 30);
    }

    #[test]
    fn a_read_charge_past_u_refuses_and_leaves_the_admission_unchanged() {
        let budget = UnannouncedBudget::new(LIMITS).unwrap();
        let mut admission = budget.admit(10, 0).unwrap();
        admission.charge(10).unwrap();
        admission.charge(80).unwrap();
        assert_eq!(admission.reserved(), 90);
        let refused = admission.charge(11).unwrap_err();
        assert_eq!(refused.overload_cause(), Some(OverloadCause::UnannouncedBytes));
        assert_eq!(admission.charged(), 90);
    }

    #[test]
    fn a_read_admission_charges_its_scope_and_never_u() {
        let node = MemoryBudget::new(100);
        let unannounced = UnannouncedBudget::new(LIMITS).unwrap();
        let mut read = Admission::read(&node).unwrap();
        read.charge(60).unwrap();
        assert_eq!(node.used_bytes(), 60);
        assert_eq!(unannounced.unannounced(), 0);
        assert!(read.charge(41).is_err(), "the scope refuses past its own limit");
        assert_eq!(read.charged(), 60);
        drop(read);
        assert_eq!(node.used_bytes(), 0);
    }
}
