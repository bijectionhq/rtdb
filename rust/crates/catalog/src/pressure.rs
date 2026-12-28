#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pressure_step;

use std::sync::Arc;

use parking_lot::Mutex;
use {
    rtdb_value::error::{Anomaly, Overload, Result},
    rtdb_storage_encoding::id::TableRef,
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};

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

    pub fn into_anomaly_with(self, message: impl rtdb_value::error::Wording) -> Anomaly {
        Anomaly::overloaded(self.overload(), message)
    }
}

/// The level-0 files of one table at which its writes are refused.
pub const LEVEL_ZERO_FILES: u32 = 16;

/// Configured bounds on a database's writer memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub unpublished_bytes: u64,
    pub l0_files_per_table: u32,
}

impl Limits {
    /// The refusal of a write that alone holds `alone` bytes. It says if no flush makes room for them
    /// ([`rtdb_budget::memory::end_of_write`]). No erase is refused by it, because its reads may go beyond the limits.
    fn refuse(&self, alone: u64) -> Anomaly {
        rtdb_budget::memory::out_of_reach(WritePressure::UnpublishedBytes.into_anomaly(), alone, self.unpublished_bytes)
    }
}

/// The bytes that a decision's staged write may hold.
#[derive(Clone, Copy, Debug)]
pub struct StagingRoom {
    free: u64,
    /// The bytes read for the decision, and the limits that they and its staged rows are held against together.
    bound: Option<(u64, Limits)>,
}

impl StagingRoom {
    pub const UNBOUNDED: Self = Self { free: u64::MAX, bound: None };

    pub fn require(&self, staged: u64) -> Result<()> {
        if pressure_step::staging_fits(staged, self.free) { return Ok(()); }
        Err(self.bound.map_or_else(
            || WritePressure::UnpublishedBytes.into_anomaly(), |(read, limits)| limits.refuse(pressure_step::total_bytes(read, staged)),
        ))
    }
}

/// Err(UnpublishedBytes) iff unpublished + batch > l.unpublished_bytes;
/// Err(CompactionBacklog) iff max_l0 >= l.l0_files_per_table (max over the tables the batch touches).
pub fn admit_bytes(unpublished: u64, batch: u64, max_l0: u32, l: &Limits) -> std::result::Result<(), WritePressure> {
    if pressure_step::bytes_exceed(unpublished, batch, l.unpublished_bytes) {
        return Err(WritePressure::UnpublishedBytes);
    }
    if pressure_step::backlogged(max_l0, l.l0_files_per_table) {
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
    /// This database's physical removal against its deadlines (SHARD-v2 §5.1 K11): while throttled, a write is refused
    /// `rtdb/erasure-behind`. It is the database's own, so no sibling database sees it.
    behind: Arc<super::ErasureBehind>,
}

impl UnpublishedBudget {
    pub fn new(limits: Limits) -> Result<Arc<Self>> { Self::behind(limits, Arc::default()) }

    /// A budget whose writes are throttled by `behind`, the standing the database's removal job keeps.
    pub fn behind(limits: Limits, behind: Arc<super::ErasureBehind>) -> Result<Arc<Self>> {
        let limit = usize::try_from(limits.unpublished_bytes)
            .map_err(|_| Anomaly::from_code(crate::errors::UNPUBLISHED_LIMIT, "The unpublished byte limit exceeds addressable memory"))?;
        Ok(Arc::new(Self { limits, budget: MemoryBudget::new(limit), live: Mutex::new(0), behind }))
    }

    /// Whether the database's removal is behind its deadlines past reprioritizing: all its writes are refused.
    pub fn throttled(&self) -> bool { self.behind.throttled() }

    fn refuse_while_throttled(&self) -> Result<()> {
        if !self.behind.throttled() { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::ERASURE_BEHIND,
            "the database's physical removal is behind its deadlines; retry once it has caught up"))
    }

    pub fn limits(&self) -> &Limits { &self.limits }

    /// Live bytes plus admitted bytes not yet absorbed: the `unpublished` input to [`admit_bytes`].
    pub fn unpublished(&self) -> u64 { Self::total(*self.live.lock(), &self.budget) }

    fn total(live: u64, budget: &MemoryBudget) -> u64 { pressure_step::total_bytes(live, budget.used_bytes() as u64) }

    /// Records the live index's retained bytes after an apply or an absorb.
    pub fn set_live(&self, bytes: u64) { *self.live.lock() = bytes; }

    /// [`Self::admit`] for a batch that writes to `tables`. A table that the physical removal cannot read refuses its own writes
    /// after those to the others are taken again.
    pub fn admit_into(self: &Arc<Self>, tables: &[&TableRef], batch: u64, max_l0: u32) -> Result<Admission> {
        if let Some(table) = self.behind.refuses(tables) {
            return Err(Anomaly::from_code(crate::errors::ERASURE_BEHIND, format!(
                "the files of {} could not be read, so nobody knows whether its physical removal is inside the deadlines; \
                    retry once they have been read", table.schema_and_table())));
        }
        self.admit(batch, max_l0)
    }

    /// Admits a batch of `batch` bytes touching tables whose largest level-0 count is `max_l0`, reserving its bytes.
    /// A refusal is `Anomaly::overloaded` and reserves nothing.
    pub fn admit(self: &Arc<Self>, batch: u64, max_l0: u32) -> Result<Admission> {
        self.refuse_while_throttled()?;
        let live = self.live.lock();
        admit_bytes(Self::total(*live, &self.budget), batch, max_l0, &self.limits).map_err(|pressure| match pressure {
            WritePressure::UnpublishedBytes => self.limits.refuse(batch),
            WritePressure::CompactionBacklog => pressure.into_anomaly(),
        })?;
        let reservation = self.reserve(batch)?;
        drop(live);
        Ok(Admission { scope: Scope::Unpublished { budget: Arc::clone(self), batch }, reservation, charged: 0, ceiling: None })
    }

    /// [`Self::admit`] for a batch that erases. Neither the physical-removal throttle (SHARD-v2 §5.1 K11) nor a backlog of
    /// compactions refuses it. `U` bounds the rows that it writes and not what it reads. The reads count against `memory`, the
    /// node's, and may go beyond it as [`MemoryBudget::overdraft`] says.
    pub fn admit_erasing(self: &Arc<Self>, batch: u64, memory: &Arc<MemoryBudget>) -> Result<Admission> {
        let mut written = self.reserve(0)?;
        self.grow(&mut written, batch)?;
        Ok(Admission { scope: Scope::Erasing { budget: Arc::clone(self), written }, ..Admission::read(&memory.overdraft())? })
    }

    fn reserve(&self, bytes: u64) -> Result<MemoryReservation> {
        let bytes = usize::try_from(bytes).map_err(|_| WritePressure::UnpublishedBytes.into_anomaly())?;
        let reservation = self.budget.try_reserve(bytes).ok_or_else(|| WritePressure::UnpublishedBytes.into_anomaly())?;
        Arc::try_unwrap(reservation).map_err(|_| Anomaly::from_code(crate::errors::ADMISSION, "A fresh reservation is shared"))
    }

    fn grow(&self, reservation: &mut MemoryReservation, to: u64) -> Result<()> {
        let live = self.live.lock();
        let extra = pressure_step::additional_bytes(to, reservation.bytes() as u64);
        if pressure_step::bytes_exceed(Self::total(*live, &self.budget), extra, self.limits.unpublished_bytes) {
            return Err(WritePressure::UnpublishedBytes.into_anomaly());
        }
        let to = usize::try_from(to).map_err(|_| WritePressure::UnpublishedBytes.into_anomaly())?;
        reservation.cover(to).map_err(|_| WritePressure::UnpublishedBytes.into_anomaly())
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
    /// A typed read's temporary cap on `charged` while it costs an alternative.
    ceiling: Option<u64>,
}

/// What an admission's reservation is charged against.
#[derive(Debug)]
enum Scope {
    /// A batch's admission: growth is checked against `U`.
    Unpublished { budget: Arc<UnpublishedBudget>, batch: u64 },
    /// An erasing batch's: `written` is held against `U`, and its reads take the node's memory and never `U`.
    Erasing { budget: Arc<UnpublishedBudget>, written: MemoryReservation },
    /// A read's: growth is checked by the budget the reservation was taken from, and never touches `U`.
    Read,
    /// A typed read's, checked as [`Scope::Read`] is. It holds the rows it fetched together with the groups, hits and
    /// sections it builds from them, so a fetched row counts as charged and every later charge adds to it.
    Typed,
}

impl Admission {
    /// An admission for a serving or writer read, reserving its prefetched rows from `scope`, such as the node budget.
    pub fn read(scope: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = Arc::try_unwrap(scope.reserve(0)?)
            .map_err(|_| Anomaly::from_code(crate::errors::ADMISSION, "A fresh reservation is shared"))?;
        Ok(Self { scope: Scope::Read, reservation, charged: 0, ceiling: None })
    }

    /// An admission for a typed read, whose fetched rows and operator state are held at once.
    pub fn typed_read(scope: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { scope: Scope::Typed, ..Self::read(scope)? })
    }

    pub fn reserved(&self) -> u64 { self.reservation.bytes() as u64 }
    pub fn charged(&self) -> u64 { self.charged }
    pub fn reservation(&self) -> &MemoryReservation { &self.reservation }
    /// Growing the reservation directly bypasses the `U` check; [`Admission::charge`] is the admitted path.
    pub fn reservation_mut(&mut self) -> &mut MemoryReservation { &mut self.reservation }

    /// Charges `bytes` of prefetched reads, refusing with nothing charged when the budget is full: a batch's admission
    /// refuses `Overloaded{UnpublishedBytes}`, and a read's refuses as its budget does. A typed read's speculative ceiling
    /// refuses past it the same way, whichever path charges.
    pub fn charge(&mut self, bytes: u64) -> Result<()> {
        let charged = pressure_step::charge_target(self.charged, bytes).ok_or_else(|| match &self.scope {
            Scope::Unpublished { .. } => WritePressure::UnpublishedBytes.into_anomaly(),
            Scope::Erasing { .. } | Scope::Read | Scope::Typed => Anomaly::from_code(
                crate::errors::READ_ADMISSION,
                "A read's charge exceeds addressable memory",
            ),
        })?;
        if pressure_step::above_ceiling(charged, self.ceiling) {
            return Err(rtdb_budget::admission::over_allowance());
        }
        if charged > self.reserved() {
            match &self.scope {
                Scope::Unpublished { budget, .. } => budget.grow(&mut self.reservation, charged)
                    .map_err(|_| budget.limits.refuse(charged))?,
                Scope::Erasing { .. } | Scope::Read | Scope::Typed => self.reservation.cover(usize::try_from(charged)
                    .map_err(|_| Anomaly::from_code(crate::errors::READ_ADMISSION, "A read's charge exceeds addressable memory"))?)?,
            }
        }
        self.charged = charged;
        Ok(())
    }

    /// Grows the reservation by `more` bytes of prefetched reads without the `U` check, refusing with nothing grown when its
    /// budget has no room: a batch's admission refuses `Overloaded{UnpublishedBytes}`, and a read's refuses as its budget does.
    /// A typed read charges them, so its speculative ceiling bounds them too.
    pub fn hold_prefetched(&mut self, more: usize) -> Result<()> {
        if matches!(self.scope, Scope::Typed) { return self.charge(more as u64); }
        let limits = match &self.scope {
            Scope::Unpublished { budget, .. } => Some(budget.limits),
            Scope::Erasing { .. } | Scope::Read | Scope::Typed => None,
        };
        let Some(target) = pressure_step::prefetch_target(self.reservation.bytes(), more) else {
            return Err(limits.map_or_else(
                || Anomaly::from_code(crate::errors::READ_ADMISSION, "A read's charge exceeds addressable memory"),
                |limits| limits.refuse(u64::MAX),
            ));
        };
        self.reservation.cover(target).map_err(|error| match limits {
            Some(limits) if error.is_memory_exhausted() => limits.refuse(target as u64),
            _ => error,
        })
    }

    /// The bytes a decision's staged write may hold under this admission: what its reservation holds beyond the reads
    /// charged to it, and what `U` has left. The reads of an erase take none of it. A read's admission bounds nothing it stages.
    pub fn staging_room(&self) -> u64 {
        match &self.scope {
            Scope::Unpublished { budget, .. } => {
                let free = budget.limits.unpublished_bytes.saturating_sub(budget.unpublished());
                pressure_step::available_room(self.reserved(), self.charged, free)
            }
            Scope::Erasing { budget, written } => {
                let free = budget.limits.unpublished_bytes.saturating_sub(budget.unpublished());
                pressure_step::total_bytes(written.bytes() as u64, free)
            }
            Scope::Read | Scope::Typed => u64::MAX,
        }
    }

    /// [`Self::staging_room`] with the refusal of a write that does not fit it.
    pub fn room_to_stage(&self) -> StagingRoom {
        let bound = match &self.scope {
            Scope::Unpublished { budget, .. } => Some((self.charged, budget.limits)),
            Scope::Erasing { .. } | Scope::Read | Scope::Typed => None,
        };
        StagingRoom { free: self.staging_room(), bound }
    }

    /// Holds a decision's staged write of `bytes` beside the reads charged to it, growing the reservation within `U`, so
    /// that `U` counts the rows the batch will apply rather than its request's size.
    pub fn hold_staged(&mut self, bytes: u64) -> Result<()> {
        if let Scope::Erasing { budget, written } = &mut self.scope {
            return if pressure_step::staging_fits(bytes, written.bytes() as u64) { Ok(()) } else { budget.grow(written, bytes) };
        }
        let to = pressure_step::charge_target(self.charged, bytes).ok_or_else(|| WritePressure::UnpublishedBytes.into_anomaly())?;
        if pressure_step::staging_fits(to, self.reserved()) { return Ok(()); }
        match &self.scope {
            Scope::Unpublished { budget, .. } => budget.grow(&mut self.reservation, to).map_err(|_| budget.limits.refuse(to)),
            Scope::Erasing { .. } | Scope::Read | Scope::Typed => Ok(()),
        }
    }

    /// After dropping the decision's read set, keep the request and staged rows funded through apply.
    /// Check the peak first, while read charges still count against the unpublished limit.
    pub fn finish_staged(mut self, bytes: u64) -> Result<Self> {
        self.hold_staged(bytes)?;
        let retained = match &self.scope {
            Scope::Unpublished { batch, .. } => pressure_step::retained_batch(*batch, bytes),
            Scope::Erasing { .. } | Scope::Read | Scope::Typed => 0,
        };
        self.reservation.settle_to(usize::try_from(retained)
            .map_err(|_| WritePressure::UnpublishedBytes.into_anomaly())?)?;
        self.charged = 0;
        Ok(self)
    }

    /// Returns charged read bytes once the decision or operator that needed them has finished.
    /// For typed read admissions (`Scope::Typed`), shrinks the underlying reservation immediately
    /// so freed resident memory returns to the shared `MemoryBudget` while the read remains open.
    #[allow(clippy::expect_used, reason = "It asks for less than the reservation holds, which a reservation never refuses.")]
    pub fn release(&mut self, bytes: u64) {
        self.charged = pressure_step::after_release(self.charged, bytes);
        if matches!(self.scope, Scope::Typed) {
            let keep = usize::try_from(self.charged).unwrap_or(usize::MAX);
            if keep < self.reservation.bytes() {
                self.reservation.settle_to(keep).expect("released typed read charge fits reservation");
            }
        }
    }
}

impl rtdb_budget::admission::Admission for Admission {
    fn admit(&mut self, bytes: u64) -> Result<()> { Admission::charge(self, bytes) }
    fn charged(&self) -> u64 { self.charged }
    fn release(&mut self, bytes: u64) { Admission::release(self, bytes) }
    fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }
    fn headroom(&self) -> Option<u64> {
        let room = match &self.scope {
            Scope::Unpublished { .. } => self.staging_room(),
            Scope::Erasing { .. } | Scope::Read | Scope::Typed => pressure_step::available_room(
                self.reserved(), self.charged, self.reservation.budget().available_bytes() as u64),
        };
        Some(self.ceiling.map_or(room, |ceiling| pressure_step::headroom(room, ceiling, self.charged)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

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

    #[test]
    fn a_throttled_database_refuses_writes_and_admits_erases() {
        let behind = Arc::new(super::super::ErasureBehind::default());
        let budget = UnpublishedBudget::behind(LIMITS, Arc::clone(&behind)).unwrap();
        assert!(budget.admit(1, 0).is_ok(), "a database on track admits writes");
        let (none, table) = (BTreeSet::new(), |name: &str| TableRef { schema: "public".into(), table: name.into() });
        behind.evaluate(false, &none);
        assert!(budget.admit(1, 0).is_ok(), "reprioritization alone admits writes");
        behind.evaluate(false, &none);
        assert!(budget.throttled());
        assert_eq!(budget.admit(1, 0).unwrap_err().code, crate::errors::ERASURE_BEHIND);
        assert_eq!(budget.unpublished(), 0, "a refusal reserves nothing");
        assert!(budget.admit_erasing(1, &MemoryBudget::new(0)).is_ok(), "an erase is never refused");
        let (lost, other) = (table("lost"), table("other"));
        behind.evaluate(true, &BTreeSet::from([lost.clone()]));
        assert!(budget.admit_into(&[&other], 1, 0).is_ok(), "a table that cannot be read refuses no write to another");
        let refused = budget.admit_into(&[&other, &lost], 1, 0).unwrap_err();
        assert_eq!(refused.code, crate::errors::ERASURE_BEHIND);
        assert!(refused.to_string().contains("lost"), "{refused}");
        behind.evaluate(true, &none);
        assert!(budget.admit_into(&[&lost], 1, 0).is_ok(), "the throttle releases");
    }

    #[test]
    fn an_erase_reads_past_the_limits_of_the_node_and_only_its_rows_count_as_unpublished() {
        let node = MemoryBudget::new(50);
        let budget = UnpublishedBudget::new(LIMITS).unwrap();
        budget.set_live(30);
        let mut erase = budget.admit_erasing(10, &node).unwrap();
        erase.hold_prefetched(40).unwrap();
        erase.charge(10_000).unwrap();
        assert_eq!((erase.charged(), node.used_bytes(), budget.unpublished()), (10_000, 40, 40));
        assert_eq!(erase.staging_room(), 10 + 60);
        let erase = erase.finish_staged(25).unwrap();
        assert_eq!((erase.charged(), node.used_bytes(), budget.unpublished()), (0, 0, 55));
        assert_eq!(erase.finish_staged(71).unwrap_err().overload(), Some(Overload::UnpublishedBytes));
        assert_eq!(budget.unpublished(), 30);
    }

    #[test]
    fn a_backlog_of_compactions_refuses_a_write_and_no_erase() {
        let budget = UnpublishedBudget::new(Limits { l0_files_per_table: 0, ..LIMITS }).unwrap();
        assert_eq!(budget.admit(1, 0).unwrap_err().overload(), Some(Overload::CompactionBacklog));
        assert!(budget.admit_erasing(1, &MemoryBudget::new(0)).is_ok());
    }

    #[test]
    fn the_throttle_of_one_budget_never_refuses_another() {
        let registry = super::super::ErasureBehindRegistry::default();
        let (behind, sibling) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
        let throttled = UnpublishedBudget::behind(LIMITS, registry.of(behind)).unwrap();
        let free = UnpublishedBudget::behind(LIMITS, registry.of(sibling)).unwrap();
        registry.of(behind).evaluate(false, &BTreeSet::new());
        registry.of(behind).evaluate(false, &BTreeSet::new());
        assert!(throttled.admit(1, 0).is_err());
        assert!(free.admit(1, 0).is_ok());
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
    fn a_write_is_refused_for_good_only_where_it_alone_is_over_the_limit() {
        let lasts = |refused: Anomaly| {
            assert_eq!(refused.overload(), Some(Overload::UnpublishedBytes), "inside the decision the refusal keeps its kind");
            rtdb_budget::memory::end_of_write(refused).code == rtdb_budget::errors::READ_OVER_MEMORY
        };
        let budget = UnpublishedBudget::new(LIMITS).unwrap();
        budget.set_live(30);
        for (bytes, never) in [(71, false), (100, false), (101, true)] {
            assert_eq!(lasts(budget.admit(bytes, 0).unwrap_err()), never, "a request of {bytes}");
            assert_eq!(lasts(budget.admit(0, 0).unwrap().charge(bytes).unwrap_err()), never, "a charge of {bytes}");
            let mut reads = budget.admit(0, 0).unwrap();
            reads.charge(40).unwrap();
            assert_eq!(lasts(reads.room_to_stage().require(bytes - 40).unwrap_err()), never, "{bytes} read and staged");
            assert_eq!(lasts(reads.hold_staged(bytes - 40).unwrap_err()), never, "{bytes} held");
        }
        let mut fetched = budget.admit(10, 0).unwrap();
        assert!(lasts(fetched.hold_prefetched(91).unwrap_err()), "the request counts beside the rows it fetched");
        let _other = budget.admit(50, 0).unwrap();
        assert!(!lasts(fetched.hold_prefetched(90).unwrap_err()), "another write holds the room");
        assert!(!lasts(budget.admit_erasing(0, &MemoryBudget::new(0)).unwrap().hold_staged(101).unwrap_err()), "an erase is asked again");
        assert!(StagingRoom::UNBOUNDED.require(u64::MAX).is_ok());
    }

    #[test]
    fn finishing_a_decision_returns_only_read_credit_and_checks_the_peak() {
        let budget = UnpublishedBudget::new(LIMITS).unwrap();
        let mut first = budget.admit(10, 0).unwrap();
        first.charge(75).unwrap();
        let first = first.finish_staged(25).unwrap();
        assert_eq!((first.charged(), budget.unpublished()), (0, 25));
        let mut second = budget.admit(30, 0).unwrap();
        second.charge(60).unwrap();
        let second = second.finish_staged(5).unwrap();
        assert_eq!((second.reserved(), budget.unpublished()), (30, 55));
        let mut third = budget.admit(1, 0).unwrap();
        third.charge(40).unwrap();
        assert_eq!(third.finish_staged(6).unwrap_err().overload(), Some(Overload::UnpublishedBytes));
        assert_eq!(budget.unpublished(), 55);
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
        let decided = read.finish_staged(1_000).unwrap();
        assert_eq!((decided.charged(), node.used_bytes()), (0, 0), "a decision gives its reads back before its record is stored");
    }

    #[test]
    fn a_typed_read_adds_its_operator_state_to_the_rows_it_fetched() {
        let node = MemoryBudget::new(100);
        let mut typed = Admission::typed_read(&node).unwrap();
        typed.hold_prefetched(60).unwrap();
        assert_eq!(typed.charged(), 60);
        typed.charge(40).unwrap();
        assert_eq!(node.used_bytes(), 100);
        assert!(typed.charge(1).is_err());
        assert!(typed.hold_prefetched(1).is_err(), "a refused fetch holds nothing");
        assert_eq!((typed.charged(), node.used_bytes()), (100, 100));
        // State returned before the next fetch is room for it — and returns resident bytes
        // to the shared node budget immediately for concurrent readers.
        typed.release(40);
        assert_eq!((typed.charged(), typed.reserved(), node.used_bytes()), (60, 60, 60));
        let mut sibling = Admission::typed_read(&node).unwrap();
        sibling.charge(40).unwrap();
        assert_eq!(node.used_bytes(), 100);
        drop(sibling);
        assert_eq!(node.used_bytes(), 60);
        typed.hold_prefetched(40).unwrap();
        assert_eq!((typed.charged(), node.used_bytes()), (100, 100));
        drop(typed);
        assert_eq!(node.used_bytes(), 0);

        // Any other read charges its fetched rows itself, so holding them leaves the charge to come.
        let mut read = Admission::read(&node).unwrap();
        read.hold_prefetched(60).unwrap();
        read.charge(60).unwrap();
        assert_eq!(node.used_bytes(), 60);
    }

    #[test]
    fn a_speculative_ceiling_bounds_the_rows_a_typed_read_fetches() {
        let mut typed = Admission::typed_read(&MemoryBudget::new(100)).unwrap();
        typed.charge(10).unwrap();
        assert_eq!(rtdb_budget::admission::Admission::headroom(&typed), Some(90));
        typed.ceiling = Some(20);
        assert_eq!(rtdb_budget::admission::Admission::headroom(&typed), Some(10));
        assert!(typed.hold_prefetched(11).is_err());
        typed.hold_prefetched(10).unwrap();
        assert_eq!(rtdb_budget::admission::Admission::headroom(&typed), Some(0));
        typed.ceiling = None;
        typed.hold_prefetched(80).unwrap();
        assert_eq!(typed.charged(), 100);
        assert_eq!(rtdb_budget::admission::Admission::headroom(&typed), Some(0));
    }
}
