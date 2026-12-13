//! A shard owner's automatic row expiry (SHARD-v2 R11 on §6, R48, R69, `tx-expires`).
//!
//! Each owner keeps its automatic expiries as the single owner does (`rtdb_writer::expiry`): an ordered deadline index in
//! its own database's slot root, by time and by row, of the rows whose cells it owns. Nothing walks a head's expiry index
//! to serve.
//!
//! - **Staged with its own append.** Every owner's staging derives the write's automatic-expiry delta. The delta of a
//!   decision the owner makes travels in process beside its frame ([`ShardFrame::expiries`](crate::ShardFrame)) to the
//!   owner's own append, which stages it under that append's exact keeper reservation, as the single owner's append does.
//! - **Published as it is folded.** A share the owner folds rather than appends (a participant's copy home mailed it, a
//!   coordinator's own `Xact` share, a frame a reopen or a replay folds) publishes its delta by a head CAS before the owner
//!   decides above it, and so does a global record's drop of a table. A delta lost to a crash in between is derived again by
//!   the successor's replay; staging a delta again is idempotent and converges in version order.
//! - **Moved by cell.** A handoff carries the moved rows' expiries with their slots ([`ShardWriter::carry_slots`]): the
//!   receiver adds them, and the giver releases them once the receiver holds them.
//! - **Armed from its own minimum.** The owner arms its timer at its index's minimum, at an earlier deadline its own append
//!   or a publication arms, and nominates one bounded time page through the keepers' witnessed lower bound. A page is a typed
//!   sweep submission decided like any write: at the `(v, t)` the owner's grant assigned, which revalidates each nominated
//!   row against the stored versions. A page that only validates retires its exact nominations by a head CAS. The arming
//!   clock, a reading of the wall the owner holds in place of the wall itself, arms the timer; no decision reads it.
//! - **Owned rows only.** A page nominates only rows whose cell the owner owns at its cut: an expiry a handoff has not
//!   released yet is skipped, never swept by two owners.

use std::{num::NonZeroUsize, time::Duration};

use rtdb_fold_persisted::row_deadlines::{EscrowDeadline, ExpiryDeadline};
use rtdb_typed::escrow::{Action, ChargeRef, Movement, Order, Receipt, Request};
use rtdb_typed::submit::{BoundGroup, HistoryWindow, Mutation};
use rtdb_tx::typed::placer::place_row;
use sha2::{Digest, Sha256};
use rtdb_value::place::split_key;
use {
    rtdb_typed::{model::TableName, submit::{Evidence, ExpiryEntry, Refusal, SWEEP_PAGE_SIZE, SWEEP_PRINCIPAL, Submit, WindowSide}},
    rtdb_tx::transact::GuardedWrite,
};
use rtdb_tx::{transact::HeadState, typed::placer::{Locator, TypedPlaces}};
use rtdb_value::{cell::Cell, coord::Version, error::Result, id::{Place, TableRef}, timestamp::Timestamp};
use rtdb_writer::expiry::{ArmingClock, CLOCK_RETRY_MICROS, sweep_error};
use rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits;

use super::{ShardRequest, ShardWriter};

const PAGE: NonZeroUsize = NonZeroUsize::new(SWEEP_PAGE_SIZE).unwrap();

/// The cell the typed row stored at `row_key` of `table` lies at under `head`'s catalog: where a row deadline's due finds
/// the shard that owns the row (SHARD-v2 R4, R57 §1), and how a handoff tells which rows it moves (SHARD-v2 R12). `places`
/// locates the key's place name under the table, [`declared_place`](rtdb_tx::typed::placer::declared_place) in every
/// database. A key that names no place lies at `Home`.
pub fn row_cell(head: &HeadState, table: &TableRef, row_key: &[u8]) -> Result<Cell> {
    row_cell_by(head, rtdb_tx::typed::placer::declared_place, table, row_key)
}

/// [`row_cell`] under the ordinary placer the writer holds.
pub fn row_cell_by(head: &HeadState, places: TypedPlaces, table: &TableRef, row_key: &[u8]) -> Result<Cell> {
    Ok(Locator::new(head, places).cell(table, row_key))
}

pub(super) fn linked_due(request: &GuardedWrite) -> Option<(Timestamp, Order<'_>)> {
    let (principal, submit) = request.adapter_submit()?;
    if *principal != SWEEP_PRINCIPAL { return None; }
    Some((submit.escrow_due_deadline()?, submit.external_escrow()?))
}

/// Passive timer state of one owner's automatic expiry (SHARD-v2 R69), confined to its writer: when the next sweep page is
/// due. A new writer, a seat taken over and a handoff that moved cells to or from the owner read the index's minimum again.
#[derive(Debug, Default)]
pub(crate) struct OwnedExpiry {
    /// The earliest deadline the owner's index held when last read, lowered by every deadline armed since; `None` while
    /// the index is to be read again, which is due at once.
    next: Option<Option<Timestamp>>,
    retry_at: Option<Timestamp>,
    after: Option<ExpiryDeadline>,
}

impl OwnedExpiry {
    /// When the next page is due: the earliest known deadline, or now while the minimum is to be read again.
    fn due(&self) -> Option<Timestamp> {
        match self.next {
            None => Some(Timestamp::MIN),
            Some(next) => next,
        }
    }

    /// Lowers the timer to `deadline`, which an append or a publication of this owner armed.
    pub(crate) fn arm(&mut self, deadline: Timestamp) {
        if let Some(next) = &mut self.next
            && next.is_none_or(|known| deadline < known)
        {
            *next = Some(deadline);
            self.retry_at = None;
            self.after = None;
        }
    }

    /// The minimum the owner's index holds now.
    fn observed(&mut self, next: Option<Timestamp>) {
        self.next = Some(next);
        self.retry_at = None;
    }

    /// Reads the index's minimum again at the next turn.
    pub(crate) fn reopen(&mut self) {
        *self = Self::default();
    }
}

impl ShardWriter {
    /// This writer, arming its sweep timer by `clock`.
    pub(crate) fn with_arming_clock(mut self, clock: ArmingClock) -> Self {
        self.arming = Some(clock);
        self
    }

    /// This writer, locating a typed row's place name at `places` (the declared placement by default).
    pub(crate) fn with_typed_places(mut self, places: TypedPlaces) -> Self {
        self.typed_places = places;
        self
    }

    /// Reads this owner's index minimum again at the next turn: a handoff moved cells to or from it, or it took a seat over.
    pub(crate) fn reopen_row_expiry(&mut self) { self.row_expiry.reopen(); }

    /// When this owner's next sweep page is due, in the microseconds of its wall clock: the minimum its index held when last
    /// read, lowered by every deadline armed since, or now while it is to be read again. `None` where the writer has no
    /// arming clock or is fenced, or its index holds no expiry.
    pub(crate) fn row_expiry_due(&self) -> Option<Timestamp> {
        self.arming.as_ref()?;
        if self.fenced() {
            return None;
        }
        self.row_expiry.due()
    }

    /// How long until the next page is due, no sooner than a retry deferred to, or `None` where none is armed.
    pub(crate) fn row_expiry_delay(&self) -> Option<Duration> {
        let at = self.row_expiry_due()?;
        let at = self.row_expiry.retry_at.map_or(at, |retry| at.max(retry));
        Some(Duration::from_micros(at.0.saturating_sub((self.arming.as_ref()?)()).max(0) as u64))
    }

    /// Defers the next page by a clock retry: a read or a decision failed, the grant's time was behind a nominated expiry, or
    /// a due expiry lies beyond the keepers' witnessed lower bound or at a row this owner does not own yet.
    pub(crate) fn defer_row_expiry(&mut self) {
        if let Some(clock) = &self.arming {
            self.row_expiry.retry_at = Some(Timestamp(clock().saturating_add(CLOCK_RETRY_MICROS)));
        }
    }

    /// The automatic-expiry delta the pipeline staged for the decision at `position`, which travels to this owner's own
    /// append beside the decision's frame (SHARD-v2 R69).
    pub(super) fn staged_expiries(&self, version: Version) -> Result<AutomaticExpiryEdits> {
        let (_, staged) = self.pipeline.newest_staged().filter(|(staged, _)| *staged == version.0).ok_or_else(|| {
            rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The decided append has no staged write at its version")
        })?;
        Ok(AutomaticExpiryEdits::staged(staged.automatic_expiries().clone(), self.restore_marker().0))
    }

    /// The restore marker of this owner's head, which an index its delta first arms is covered at.
    fn restore_marker(&self) -> Version {
        self.head().meta.restores().last().map_or(Version(0), |mark| Version(mark.at))
    }

    /// Notes the automatic-expiry delta of a write this owner folded rather than staged under its own append, to publish
    /// before it decides above it ([`Self::publish_folded_expiries`]).
    pub(super) fn note_folded(&mut self, applied: &rtdb_tx::transact::Applied) {
        let Some(staged) = applied.staged.as_deref() else { return };
        if staged.automatic_expiries().is_empty() {
            return;
        }
        let edits = AutomaticExpiryEdits::staged(staged.automatic_expiries().clone(), self.restore_marker().0);
        self.folded_expiries.push(edits);
    }

    /// Notes that a global record dropped `tables` on this owner: every automatic expiry of their rows ends.
    pub(super) fn note_dropped(&mut self, tables: std::collections::BTreeSet<TableRef>) {
        if !tables.is_empty() {
            self.folded_expiries.push(AutomaticExpiryEdits::dropping(tables));
        }
    }

    /// Publishes the automatic-expiry edits of what this owner folded since, in fold order, by one head CAS, and arms its
    /// timer at the earliest deadline they arm (SHARD-v2 R69). Run before the owner decides above them. Edits a failed
    /// publication left are kept, ahead of later ones, for the next.
    pub(crate) async fn publish_folded_expiries(&mut self) -> Result<()> {
        self.publish_erased_reactions().await?;
        if self.folded_expiries.is_empty() {
            return Ok(());
        }
        let edits = std::mem::take(&mut self.folded_expiries);
        let armed = edits.iter().filter_map(AutomaticExpiryEdits::earliest_armed).map(Timestamp).min();
        if let Err(error) = self.port.stage_automatic_expiries(edits.clone()).await {
            let later = std::mem::replace(&mut self.folded_expiries, edits);
            self.folded_expiries.extend(later);
            return Err(error);
        }
        if let Some(at) = armed {
            self.row_expiry.arm(at);
        }
        Ok(())
    }

    /// Publishes the rows the erases this owner folded since ended without a row effect naming them to its reaction custody, in
    /// fold order, by one head CAS (SHARD-v2 R73): each interest whose selection holds one observes its erase at the erase's
    /// version, a wake its handler answers by reading the erased rows' address-only entries. Run before the owner decides above
    /// them, with the folded expiries. What a failed publication left is kept, ahead of later ones, for the next.
    async fn publish_erased_reactions(&mut self) -> Result<()> {
        if self.erased_reactions.is_empty() {
            return Ok(());
        }
        let erased = std::mem::take(&mut self.erased_reactions);
        if let Err(error) = self.port.stage_erased_reactions(self.shard, erased.clone()).await {
            let later = std::mem::replace(&mut self.erased_reactions, erased);
            self.erased_reactions.extend(later);
            return Err(error);
        }
        Ok(())
    }

    /// Arms this owner's timer at the earliest deadline `frames` arm, once the append that holds them is durable.
    pub(super) fn arm_appended(&mut self, armed: Option<Timestamp>) {
        if let Some(at) = armed {
            self.row_expiry.arm(at);
        }
    }

    /// Whether this owner owns the cell of `deadline`'s row at its cut.
    fn owns_row(&self, head: &HeadState, deadline: &ExpiryDeadline) -> Result<bool> {
        let placement = head.meta.shard_placement();
        let cell = match &deadline.escrow {
            Some(escrow) => escrow.cell,
            None => row_cell_by(head, self.typed_places, &deadline.row.table, &deadline.row.row_key)?,
        };
        Ok(placement.owner(cell).shard == self.shard)
    }

    /// Checks the current row cell and role parent at admission and again over the grant's placement.
    pub(super) fn route_escrow_due(&self, order: Order<'_>) -> Result<()> {
        let Order::Release { movement, table, place, id } = order else {
            return Err(sweep_error("A linked escrow deadline must order a release"));
        };
        let head = self.head();
        let placement = head.meta.shard_placement();
        let key = rtdb_value::place::row_key(place, id);
        let (_, owner) = place_row(head, table, &key)?;
        if owner != self.shard {
            return Err(crate::moved(Version(placement.version()), owner));
        }
        let (_, parent) = place_row(head, &rtdb_typed::bound::bounds_table().table, &movement.bound.bound_key().parent_key())?;
        if parent != owner {
            return Err(crate::misrouted(Version(placement.version()), parent));
        }
        Ok(())
    }

    /// Issues one linked release at the reservation cell's owner. An Xact is required if the ordered write
    /// discovers any remote effects. Keep that nomination pending until §2.4-X X.19 activates.
    async fn sweep_escrow_deadline(&mut self, deadline: &ExpiryDeadline, escrow: &EscrowDeadline) -> Result<Option<bool>> {
        let head = self.head();
        let table = TableName::new(&deadline.row.table.schema, &deadline.row.table.table)
            .ok_or_else(|| sweep_error("Invalid linked reservation table"))?;
        let (place, id) = split_key(&deadline.row.row_key).ok_or_else(|| sweep_error("Invalid linked reservation key"))?;
        let bound: BoundGroup = serde_json::from_slice(&escrow.bound).map_err(|_| sweep_error("Invalid linked role bound"))?;
        if bound.bound_key().id() != escrow.role_bound {
            return Err(sweep_error("The linked deadline names a different role bound"));
        }
        let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(head.cut().basis.database_id())).bytes();
        let mut digest = Sha256::new_with_prefix(b"rtdb.typed.v1/escrow-deadline\0");
        digest.update(database_id);
        digest.update(deadline.time_key());
        let release = Movement { bound, request: Request {
            account: escrow.account, declaration_generation: escrow.declaration_generation,
            action: Action::Release(ChargeRef::from_owner(escrow.reservation, escrow.owner)),
        } };
        let submit = Submit {
            database_id, retry_key: digest.finalize().to_vec(), guards: Vec::new(), alternative: None,
            within: Some(HistoryWindow::NotBefore(Timestamp(deadline.at_micros))),
            ops: vec![Mutation::ExternalEscrow(release), Mutation::Delete { table, place: place.to_vec(), id: id.to_vec() }],
        };
        let mut write = GuardedWrite::adapter(SWEEP_PRINCIPAL, submit);
        write.anchor = match escrow.cell {
            Cell::Home => Place::Home,
            Cell::At(cell) => Place::At(((cell >> 32) as u32).to_be_bytes()),
        };
        let request = ShardRequest::Plain(write);
        let ready = self.ready(&request);
        match self.route(&ready.transact) {
            Ok(()) => {}
            Err(error) if [crate::errors::SHARD_MOVED, crate::errors::SHARD_MISROUTED].contains(&error.code) => return Ok(None),
            Err(error) => return Err(error),
        }
        let receipt = match self.transact_batch_once(&[ready]).await.remove(0) {
            Ok(receipt) => receipt,
            Err(error) if [crate::errors::SHARD_MOVED, crate::errors::SHARD_MISROUTED,
                rtdb_tx::errors::BOUND_ELSEWHERE, rtdb_tx::errors::WINDOW_PENDING].contains(&error.code) => return Ok(None),
            Err(error) => return Err(error),
        };
        match receipt.adapter {
            Some(Evidence::Applied { escrow: Some(Receipt::Released { reservation, returned }), .. })
                if reservation == escrow.reservation =>
            {
                self.port.stage_automatic_expiries(vec![AutomaticExpiryEdits::retiring([deadline.clone()])]).await?;
                Ok(Some(returned != 0))
            }
            Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => Ok(None),
            other => Err(sweep_error(format!("Linked escrow deadline answered {other:?}"))),
        }
    }

    /// One page of this owner's sweep: the automatic expiries its index holds due through the keepers' witnessed lower bound,
    /// at rows it owns, decided as one typed sweep write at the grant it takes. Answers whether it wrote. The timer is armed
    /// again at the index's minimum afterwards.
    pub(crate) async fn sweep_row_expiry_page(&mut self) -> Result<bool> {
        let clock = self.arming.clone().ok_or_else(|| sweep_error("A shard sweeps expiry against an arming clock"))?;
        let Some(due) = self.row_expiry_due() else { return Ok(false) };
        let now = Timestamp(clock());
        if due > now {
            return Ok(false);
        }
        self.publish_folded_expiries().await?;
        let through = self.port.keeper_lower().await?;
        let fired = self.port.fired_automatic_expiries(through, PAGE, self.row_expiry.after.as_ref()).await?;
        let through_page = fired.last().filter(|_| fired.len() == PAGE.get()).cloned();
        let head = self.head().clone();
        let fired_count = fired.len();
        let mut owned = Vec::new();
        for deadline in fired {
            if self.owns_row(&head, &deadline)? {
                owned.push(deadline);
            }
        }
        // An expiry of a row whose cell a handoff moved away and has not released yet is the receiver's to sweep.
        let mut skipped = owned.len() != fired_count;
        let (linked, owned): (Vec<_>, Vec<_>) = owned.into_iter().partition(|deadline| deadline.escrow.is_some());
        let mut wrote = false;
        for deadline in &linked {
            let escrow = deadline.escrow.as_ref().expect("linked deadline");
            match self.sweep_escrow_deadline(deadline, escrow).await {
                Ok(Some(applied)) => wrote |= applied,
                Ok(None) => skipped = true,
                Err(error) => {
                    // One unavailable release must not stop later nominations in this page.
                    tracing::warn!(code = %error.code, "The owner's linked escrow deadline will retry");
                    skipped = true;
                }
            }
        }
        if !owned.is_empty() {
            let basis = head.cut().basis.position();
            let entries = owned.iter().map(|deadline| {
                let table = TableName::new(&deadline.row.table.schema, &deadline.row.table.table)
                    .ok_or_else(|| sweep_error("Invalid automatic expiry table"))?;
                Ok(ExpiryEntry { table, key: deadline.row.row_key.clone(), expires: deadline.at_micros })
            }).collect::<Result<Vec<_>>>()?;
            // The page runs at the place of its first entry, which this owner owns.
            let anchor = entries.first().and_then(|entry| split_key(&entry.key).map(|(name, _)| (self.typed_places)(&head, &entry.table.table_ref(), name)))
                .unwrap_or(Place::Home);
            let database = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(head.cut().basis.database_id())).bytes();
            let mut write = GuardedWrite::adapter(SWEEP_PRINCIPAL, Submit::sweep(database, basis, entries));
            write.anchor = anchor;
            let receipt = self.run(&[ShardRequest::Plain(write)]).await.remove(0)?;
            match receipt.adapter {
                // The sweep's own append retired its nominations with the rows it expired.
                Some(Evidence::Applied { .. }) => wrote = true,
                Some(Evidence::Validated { .. }) => {
                    self.port.stage_automatic_expiries(vec![AutomaticExpiryEdits::retiring(owned)]).await?;
                }
                Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => {
                    self.defer_row_expiry();
                    return Ok(false);
                }
                other => return Err(sweep_error(format!("Expiry sweep at {basis} answered {other:?}"))),
            }
        }
        let next = self.port.next_automatic_expiry().await?;
        self.row_expiry.observed(next);
        let continuing = through_page.is_some() && (skipped || self.row_expiry.after.is_some());
        self.row_expiry.after = if continuing { through_page } else { None };
        // Finish a bounded traversal before retrying entries that were deferred on earlier pages.
        if !continuing && next.is_some_and(|at| at <= now && (through < at || skipped || fired_count == 0)) {
            self.defer_row_expiry();
        }
        Ok(wrote)
    }
}
