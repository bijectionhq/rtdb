#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod temporal_step;

use std::sync::Arc;

use {
    rtdb_storage_encoding::{time::{EventHeader, EventOp}, id::Iid},
    rtdb_value::{error::{Anomaly, Result}, time::{Interval, TemporalBounds}, timestamp::Timestamp},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};
use serde::{Deserialize, Serialize};

use basis::Basis;
use repr::Coverage;
use row_ceiling::RowCeiling;
use row_step::{Reads, Row};
use shown_step::{Asked, each_shown, image_of};

pub mod basis;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ceiling_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod label_project;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range_walk;
pub mod repr;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_ceiling;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shown_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod table_class;
pub mod time_map;

pub use label_project::project as project_label;
pub use shown_step::ResolvedImage;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "PolygonParts", into = "PolygonParts")]
pub struct Polygon {
    valid_times: Vec<Timestamp>,
    system_time_ceilings: Vec<Timestamp>,
}

#[derive(Serialize, Deserialize)]
struct PolygonParts { valid_times: Vec<Timestamp>, system_time_ceilings: Vec<Timestamp> }

impl Polygon {
    pub fn new(valid_times: Vec<Timestamp>, system_time_ceilings: Vec<Timestamp>) -> Result<Self> {
        if !temporal_step::polygon_shape(valid_times.len(), system_time_ceilings.len()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_POLYGON, "A polygon needs one more valid-time bound than system-time ceilings"));
        }
        Ok(Self { valid_times, system_time_ceilings })
    }
    pub fn valid_times(&self) -> &[Timestamp] { &self.valid_times }
    pub fn system_time_ceilings(&self) -> &[Timestamp] { &self.system_time_ceilings }
    pub fn range_count(&self) -> usize { self.system_time_ceilings.len() }

    pub fn recency(&self) -> Timestamp {
        range_recency(cells(&self.valid_times, &self.system_time_ceilings))
    }
}

impl TryFrom<PolygonParts> for Polygon {
    type Error = Anomaly;
    fn try_from(parts: PolygonParts) -> Result<Self> { Self::new(parts.valid_times, parts.system_time_ceilings) }
}
impl From<Polygon> for PolygonParts {
    fn from(polygon: Polygon) -> Self { Self { valid_times: polygon.valid_times, system_time_ceilings: polygon.system_time_ceilings } }
}

/// Each valid-time cell with its lower bound, upper bound and system-time ceiling.
fn cells(valid_times: &[Timestamp], ceilings: &[Timestamp]) -> impl DoubleEndedIterator<Item = (Timestamp, Timestamp, Timestamp)> {
    valid_times.iter().zip(valid_times.iter().skip(1)).zip(ceilings).map(|((&from, &to), &system_to)| (from, to, system_to))
}

fn range_recency(ranges: impl DoubleEndedIterator<Item = (Timestamp, Timestamp, Timestamp)>) -> Timestamp {
    let mut recency = Timestamp::MIN;
    for (valid_from, valid_to, system_to) in ranges.rev() {
        let (bound, finished) = event_step::recency_step(recency.0, valid_from.0, valid_to.0, system_to.0);
        recency = Timestamp(bound);
        if finished { return recency; }
    }
    recency
}

/// The clipped ranges from the ceiling immediately before an event.
pub struct PolygonView<'a> {
    valid_times: &'a [Timestamp],
    system_time_ceilings: &'a [Timestamp],
    /// The first and the last cell that the interval meets.
    cells: (usize, usize),
    interval: Interval,
}

impl<'a> PolygonView<'a> {
    fn new(valid_times: &'a [Timestamp], system_time_ceilings: &'a [Timestamp], interval: Interval) -> Self {
        let cells = ceiling_step::cell_window(valid_times, system_time_ceilings, interval.lower(), interval.upper());
        Self { valid_times, system_time_ceilings, cells, interval }
    }

    /// Yields each clipped valid-time lower bound, upper bound, and system-time ceiling in ascending valid-time order.
    /// An empty valid-time interval produces one zero-width range.
    pub fn ranges(&self) -> impl DoubleEndedIterator<Item = (Timestamp, Timestamp, Timestamp)> + '_ {
        let (first, last) = self.cells;
        (first..=last).map(move |cell| {
            ceiling_step::cell_in(self.valid_times, self.system_time_ceilings, cell, (self.interval.lower(), self.interval.upper()))
        })
    }

    /// Hands `step` each of the [`Self::ranges`] once, ascending. The first refusal ends the walk.
    pub fn each_range<A>(&self, start: A, step: impl Fn(A, (Timestamp, Timestamp, Timestamp)) -> Result<A>) -> Result<A> {
        let span = (self.interval.lower(), self.interval.upper());
        range_walk::each_range(self.valid_times, self.system_time_ceilings, self.cells, span, start, step)
    }

    /// Hands `step` what `asked` shows of the version whose interval this is.
    fn each_shown<A>(&self, asked: Asked, start: A, step: impl Fn(A, TemporalBounds) -> Result<A>) -> Result<A> {
        each_shown(self.valid_times, self.system_time_ceilings, self.cells, asked, start, step)
    }

    pub fn recency(&self) -> Timestamp { range_recency(self.ranges()) }

    fn to_polygon(&self) -> Polygon {
        let (first, last) = self.cells;
        let count = temporal_step::range_count(first, last);
        let mut valid_times = Vec::with_capacity(count + 1);
        let mut system_time_ceilings = Vec::with_capacity(count);
        valid_times.push(self.interval.lower());
        for (_, valid_to, system_to) in self.ranges() {
            valid_times.push(valid_to);
            system_time_ceilings.push(system_to);
        }
        Polygon {
            valid_times,
            system_time_ceilings,
        }
    }
}

const INITIAL_VALID_TIMES: &[Timestamp] = &[Timestamp::MIN, Timestamp::MAX];
const INITIAL_SYSTEM_TIME_CEILINGS: &[Timestamp] = &[Timestamp::MAX];

/// What an event does to the row that the walk stands in, and what is known of the row after it.
struct EventStep {
    same_entity: bool,
    applies: bool,
    row: Row,
}

#[derive(Clone, Debug)]
struct CalculatorState {
    bounds: Option<TemporalBounds>,
    entity: Option<(Iid, Row)>,
    basis: Option<Basis>,
}

impl CalculatorState {
    fn new(bounds: Option<TemporalBounds>) -> Self { Self { bounds, entity: None, basis: None } }

    fn with_basis(mut self, basis: Basis) -> Self {
        self.basis = Some(basis);
        self
    }

    /// What the event does, by [`row_step::meet`]. The walk stands where it did until [`Self::advance`].
    fn classify(&self, header: &EventHeader) -> Result<EventStep> {
        let (time, (bucket, ordinal)) = header.precedence();
        let reads = match self.basis {
            Some(basis) => basis.reads(),
            None => Reads::Below(self.bounds.map(|bounds| bounds.system_time.upper().0)),
        };
        let held = self.entity.map(|(iid, row)| (header.iid.cmp(&iid), row));
        let met = row_step::meet(held, (time.0, bucket, ordinal), header.op == EventOp::Erase, reads).ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNSORTED_EVENTS, "Temporal resolution requires IID ascending and event coordinates descending")
                .with_context("iid", header.iid.to_string().into())
        })?;
        Ok(EventStep { same_entity: met.same_row, applies: met.applies, row: met.row })
    }

    fn advance(&mut self, header: &EventHeader, step: EventStep) { self.entity = Some((header.iid, step.row)); }
}

fn validate_basis_cap(bounds: TemporalBounds, basis: Basis) -> Result<()> {
    if !temporal_step::cap_matches(bounds.system_time.upper().0, basis.cap().0) {
        return Err(Anomaly::from_code(
            crate::errors::INVALID_TEMPORAL_BASIS,
            "The system window must share the basis cap",
        ));
    }
    Ok(())
}

pub struct PolygonCalculator {
    resolver: Resolver,
}

impl PolygonCalculator {
    pub fn new(bounds: Option<TemporalBounds>) -> Self {
        Self {
            resolver: Resolver::new(bounds, MemoryBudget::new(usize::MAX)),
        }
    }

    pub fn reset(&mut self) {
        self.resolver.reset();
    }

    pub fn calculate(&mut self, header: &EventHeader) -> Result<Option<Polygon>> {
        self.resolver
            .visit(header, |polygon| Ok(polygon.to_polygon()))
    }
}

/// The ceilings that a row needs once a version over `interval` is laid over these.
fn required(valid_times: &[Timestamp], system_time_ceilings: &[Timestamp], interval: (Timestamp, Timestamp)) -> Result<usize> {
    // Both sentinels are permanent. A one-cell ceiling has no other boundaries.
    let missing = |at| at != Timestamp::MIN && at != Timestamp::MAX
        && (system_time_ceilings.len() == 1 || valid_times.binary_search(&at).is_err());
    let inserts = temporal_step::insertions(missing(interval.0), missing(interval.1));
    temporal_step::required_cells(system_time_ceilings.len(), inserts).ok_or_else(ceiling_size)
}

fn ceiling_size() -> Anomaly {
    Anomaly::from_code(crate::errors::CEILING_SIZE, "Temporal ceiling capacity exceeds addressable memory")
}

/// Resolves events in order and retains the current ceiling's storage on the supplied budget.
pub struct Resolver {
    state: CalculatorState,
    /// When each instant of the current row stopped being shown.
    held: RowCeiling,
    capacity: usize,
    reservation: Option<Arc<MemoryReservation>>,
    memory: Arc<MemoryBudget>,
}

impl Resolver {
    pub fn new(bounds: Option<TemporalBounds>, memory: Arc<MemoryBudget>) -> Self {
        Self { state: CalculatorState::new(bounds), held: RowCeiling::new(), capacity: 0, reservation: None, memory }
    }

    fn with_basis(mut self, basis: Basis) -> Self {
        self.state = self.state.with_basis(basis);
        self
    }

    /// Clears the event position and releases the retained ceiling.
    pub fn reset(&mut self) {
        self.state.entity = None;
        self.held = RowCeiling::new();
        self.capacity = 0;
        self.reservation = None;
    }

    /// Reserves room for `required` ceilings. The reservation that this replaces comes back, for the caller to hold until the
    /// event is taken.
    fn grow(&mut self, required: usize) -> Result<Option<Arc<MemoryReservation>>> {
        if !temporal_step::needs_growth(required, self.capacity) { return Ok(None); }
        let capacity = temporal_step::grown_capacity(self.capacity, required).ok_or_else(ceiling_size)?;
        let valid_capacity = temporal_step::bound_count(capacity).ok_or_else(ceiling_size)?;
        let slots = temporal_step::ceiling_slots(capacity, valid_capacity).ok_or_else(ceiling_size)?;
        let bytes = temporal_step::allocation_bytes(slots, std::mem::size_of::<Timestamp>()).ok_or_else(ceiling_size)?;
        let reservation = self.memory.reserve(bytes)?;
        let mut valid = Vec::new();
        let mut system = Vec::new();
        valid.try_reserve_exact(valid_capacity).map_err(|error| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, error.to_string()))?;
        system.try_reserve_exact(capacity).map_err(|error| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, error.to_string()))?;
        self.held.move_into(valid, system);
        self.capacity = capacity;
        Ok(self.reservation.replace(reservation))
    }

    /// Lays a first version that was only noted over the cells, and makes room for one more over `interval`. A row whose first
    /// version comes now needs none.
    fn admit(&mut self, interval: Interval) -> Result<Option<Arc<MemoryReservation>>> {
        if let Some(waiting) = self.held.waiting() {
            if self.capacity < 3 {
                self.grow(required(INITIAL_VALID_TIMES, INITIAL_SYSTEM_TIME_CEILINGS, waiting)?)?;
            }
            self.held.settle();
        }
        let Some((valid, system)) = self.held.cells() else { return Ok(None); };
        // Splitting both endpoints is the peak, before coalescing any interior cells.
        if interval.is_empty() || self.capacity.saturating_sub(system.len()) >= 2 { return Ok(None); }
        self.grow(required(valid, system, (interval.lower(), interval.upper()))?)
    }

    /// Visits pre-event ranges, including empty valid-time intervals.
    /// In a basis read a full erase only closes the IID, without visiting a polygon.
    /// Consumes IIDs in ascending order and events in descending temporal order.
    /// Out-of-order input returns `rtdb.fold-core/unsorted-events` before advancing the ordering position.
    /// A put or delete at or above the system-time upper bound returns `None`, as does any event for the same IID after an erase.
    /// These skipped events still advance the stream's ordering position.
    /// Ceiling admission errors leave the event unconsumed, and visitor errors are returned after consuming it.
    pub fn visit<T>(&mut self, header: &EventHeader, visitor: impl for<'a> FnOnce(PolygonView<'a>) -> Result<T>) -> Result<Option<T>> {
        let step = self.state.classify(header)?;
        // A row whose ceiling holds nothing yet needs no memory, so nothing refuses the event after this.
        if !step.same_entity { self.held.begin(); }
        // An admitted full erase masks the entire remaining IID. No older event
        // can observe the ceiling of a pending reinsert.
        if !temporal_step::visit_event(step.applies, self.state.basis.is_some(), header.op == EventOp::Erase) {
            self.state.advance(header, step);
            return Ok(None);
        }
        let replaced = self.admit(header.valid_time)?;
        let result = visitor(self.polygon(header.valid_time));
        self.held.take(header.valid_time.lower(), header.valid_time.upper(), header.system_from);
        drop(replaced);
        self.state.advance(header, step);
        result.map(Some)
    }

    fn polygon(&self, interval: Interval) -> PolygonView<'_> {
        let (valid, system) = self.held.cells().unwrap_or((INITIAL_VALID_TIMES, INITIAL_SYSTEM_TIME_CEILINGS));
        PolygonView::new(valid, system, interval)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedRow<R> {
    pub source: R,
    pub valid_time: Interval,
    pub system_time: Interval,
}

/// Resolved fragments with their row storage reservation.
pub struct ResolvedRows<R> {
    rows: Vec<ResolvedRow<R>>,
    capacity: usize,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl<R> ResolvedRows<R> {
    /// Borrows the rows while their capacity remains reserved.
    pub fn as_slice(&self) -> &[ResolvedRow<R>] { &self.rows }

    fn append(
        &mut self, resolver: &mut HistoryResolver, header: &EventHeader, source: R, memory: &Arc<MemoryBudget>,
    ) -> Result<()> where R: Clone {
        let Self { rows, capacity, _reservation: held } = self;
        resolver.append_event(header, source, rows, |rows| {
            if !temporal_step::rows_full(rows.len(), *capacity) { return Ok(()); }
            let overflow = || Anomaly::from_code(crate::errors::HISTORY_ROW_SIZE, "Resolved history capacity exceeds addressable memory");
            let next = temporal_step::grown_capacity(*capacity, 1).ok_or_else(overflow)?;
            let bytes = temporal_step::allocation_bytes(next, std::mem::size_of::<ResolvedRow<R>>()).ok_or_else(overflow)?;
            let reservation = memory.reserve(bytes)?;
            rows.try_reserve_exact(temporal_step::additional_rows(next, rows.len()).ok_or_else(overflow)?)
                .map_err(|error| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, error.to_string()))?;
            *capacity = next;
            *held = Some(reservation);
            Ok(())
        })
    }
}

pub type AdmittedPolygonCalculator = Resolver;

enum HistoryCalculator {
    General(Resolver),
    PointSystem(Coverage),
}

pub struct HistoryResolver {
    calculator: HistoryCalculator,
    bounds: TemporalBounds,
    clamp_valid_time: bool,
}

impl HistoryResolver {
    pub fn new(bounds: TemporalBounds, clamp_valid_time: bool) -> Self {
        let calculator =
            HistoryCalculator::General(Resolver::new(Some(bounds), MemoryBudget::new(usize::MAX)));
        Self {
            calculator,
            bounds,
            clamp_valid_time,
        }
    }

    /// Charges the retained resolution state to `memory`.
    /// [`Self::resolve_in`] accepts the budget for its separate output allocation.
    pub fn new_in(
        bounds: TemporalBounds,
        clamp_valid_time: bool,
        memory: Arc<MemoryBudget>,
    ) -> Self {
        let calculator = if bounds.system_time.is_point() {
            HistoryCalculator::PointSystem(Coverage::new(bounds, memory))
        } else {
            HistoryCalculator::General(Resolver::new(Some(bounds), memory))
        };
        Self { calculator, bounds, clamp_valid_time }
    }

    /// Streams events at the supplied cut and admission head.
    /// Select whole IID histories, retaining erases through admission and all superseding
    /// operations. Apply value predicates to resolved winners only.
    /// Order by ascending IID, then descending system time, transaction and ordinal.
    /// Stage fragments until the whole domain succeeds, including order and disclosure checks.
    /// [`resolve_ordered_at_basis`] collects the whole domain before returning rows.
    pub fn new_with_basis(
        bounds: TemporalBounds,
        clamp_valid_time: bool,
        memory: Arc<MemoryBudget>,
        basis: Basis,
    ) -> Result<Self> {
        validate_basis_cap(bounds, basis)?;
        let calculator = if bounds.system_time.is_point() {
            HistoryCalculator::PointSystem(Coverage::new(bounds, memory).with_basis(basis))
        } else {
            HistoryCalculator::General(Resolver::new(Some(bounds), memory).with_basis(basis))
        };
        Ok(Self {
            calculator,
            bounds,
            clamp_valid_time,
        })
    }

    pub fn resolve<R: Clone>(&mut self, header: &EventHeader, source: R) -> Result<Vec<ResolvedRow<R>>> {
        let mut result = Vec::new();
        self.append_event(header, source, &mut result, |_| Ok(()))?;
        Ok(result)
    }

    fn append_event<R: Clone>(
        &mut self, header: &EventHeader, source: R, rows: &mut Vec<ResolvedRow<R>>,
        mut reserve: impl FnMut(&mut Vec<ResolvedRow<R>>) -> Result<()>,
    ) -> Result<()> {
        let first = rows.len();
        let mut original = Some(source);
        self.resolve_fragments(header, |valid_time, system_time| {
            reserve(rows)?;
            let source = match original.take() {
                Some(source) => source,
                None => rows.get(first).ok_or_else(|| Anomaly::from_code(
                    crate::errors::MISSING_HISTORY_SOURCE, "Missing first fragment of the current event",
                ))?.source.clone(),
            };
            rows.push(ResolvedRow { source, valid_time, system_time });
            Ok(())
        })
    }

    /// Reserves inline row storage on `memory` before moving the source or cloning it for additional fragments.
    /// The returned rows retain the reservation.
    /// Out-of-order input returns `rtdb.fold-core/unsorted-events`.
    /// A ceiling admission error leaves the event unconsumed.
    /// The calculator has consumed the event if result admission fails.
    pub fn resolve_in<R: Clone>(&mut self, header: &EventHeader, source: R, memory: &Arc<MemoryBudget>) -> Result<ResolvedRows<R>> {
        let mut result = ResolvedRows { rows: Vec::new(), capacity: 0, _reservation: None };
        result.append(self, header, source, memory)?;
        Ok(result)
    }

    /// Value-only projection for callers that cannot carry erased segments.
    pub fn resolve_fragments(&mut self, header: &EventHeader, mut emit: impl FnMut(Interval, Interval) -> Result<()>) -> Result<()> {
        self.visit_winners(header, |image, fragment| match image {
            ResolvedImage::Value => emit(fragment.valid_time, fragment.system_time),
            ResolvedImage::Absent => Ok(()),
            ResolvedImage::Erased => Err(Anomaly::from_code(
                crate::errors::ERASED_ASSERTION, "A selected assertion was erased",
            )),
        })
    }

    /// Emits the selected event's clipped rectangles with their disclosure state.
    /// The caller retains the input event's identity for every emitted rectangle.
    pub fn visit_winners<F: FnMut(ResolvedImage, Rectangle) -> Result<()>>(&mut self, header: &EventHeader, emit: F) -> Result<()> {
        let asked = Asked { valid_time: header.valid_time, from: header.system_from, bounds: self.bounds, clamp: self.clamp_valid_time };
        let image = image_of(header.op);
        let step = |mut emit: F, fragment: TemporalBounds| -> Result<F> {
            if let Some(image) = image { emit(image, Rectangle { valid_time: fragment.valid_time, system_time: fragment.system_time })?; }
            Ok(emit)
        };
        match &mut self.calculator {
            HistoryCalculator::General(calculator) => calculator.visit(header, |polygon| polygon.each_shown(asked, emit, step)).map(|_| ()),
            HistoryCalculator::PointSystem(coverage) => coverage.visit(header, asked, emit, step).map(|_| ()),
        }
    }
}

/// Runs the general resolver without applying value predicates to input events.
pub fn resolve_ordered<'a, R: Clone>(
    events: impl IntoIterator<Item = (&'a EventHeader, R)>,
    bounds: TemporalBounds,
    clamp_valid_time: bool,
) -> Result<Vec<ResolvedRow<R>>> {
    let mut resolver = HistoryResolver::new(bounds, clamp_valid_time);
    let mut result = Vec::new();
    for (header, source) in events { resolver.append_event(header, source, &mut result, |_| Ok(()))?; }
    Ok(result)
}

/// Resolves an entire ordered read domain before returning any rows.
pub fn resolve_ordered_at_basis<'a, R: Clone>(
    events: impl IntoIterator<Item = (&'a EventHeader, R)>,
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    memory: Arc<MemoryBudget>,
    basis: Basis,
) -> Result<ResolvedRows<R>> {
    let mut resolver = HistoryResolver::new_with_basis(bounds, clamp_valid_time, Arc::clone(&memory), basis)?;
    let mut rows = ResolvedRows { rows: Vec::new(), capacity: 0, _reservation: None };
    for (header, source) in events { rows.append(&mut resolver, header, source, &memory)?; }
    Ok(rows)
}

/// A region of valid time × system time where an event is the visible version of its entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rectangle { pub valid_time: Interval, pub system_time: Interval }

impl Rectangle {
    /// Whether a scan at `bounds` emits this rectangle, as `HistoryResolver` decides it.
    pub fn meets(&self, bounds: TemporalBounds) -> bool {
        temporal_step::overlaps_both(bounds.valid_time.intersects(self.valid_time), bounds.system_time.intersects(self.system_time))
    }
}

/// Every rectangle where each event of an IID-ascending, system-time-descending history is visible, as the scan resolves it with no bounds.
/// A scan at any bounds emits exactly the rectangles that meet them, so an index holding these answers visibility as the scan does.
pub fn visibility<'a, R: Clone>(events: impl IntoIterator<Item = (&'a EventHeader, R)>) -> Result<Vec<(R, Rectangle)>> {
    let all = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL };
    Ok(resolve_ordered(events, all, false)?.into_iter().map(|row| (row.source, Rectangle { valid_time: row.valid_time, system_time: row.system_time })).collect())
}

#[cfg(test)]
#[test]
fn history_reservation_counts_only_additional_rows() {
    assert_eq!(temporal_step::additional_rows(1, 0), Some(1));
    assert_eq!(temporal_step::additional_rows(8, 4), Some(4));
    assert_eq!(temporal_step::additional_rows(usize::MAX, usize::MAX), Some(0));
    assert_eq!(temporal_step::additional_rows(0, 1), None);
}
