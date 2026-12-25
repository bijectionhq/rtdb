use std::sync::Arc;

use {
    rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp, Interval, TemporalBounds}, id::Iid, timestamp::Timestamp},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};
use serde::{Deserialize, Serialize};

use basis::{Admission, Basis};
use repr::Coverage;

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
pub mod repr;
pub mod table_class;
pub mod time_map;

pub use label_project::project as project_label;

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
        if valid_times.len() != system_time_ceilings.len() + 1 && !(valid_times.is_empty() && system_time_ceilings.is_empty()) {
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

    pub fn recency(&self) -> Timestamp { range_recency(self.ranges()) }

    fn to_polygon(&self) -> Polygon {
        let (first, last) = self.cells;
        let count = last - first + 1;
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ceiling {
    valid_times: Vec<Timestamp>,
    system_time_ceilings: Vec<Timestamp>,
}

impl Default for Ceiling {
    fn default() -> Self {
        Self { valid_times: INITIAL_VALID_TIMES.to_vec(), system_time_ceilings: INITIAL_SYSTEM_TIME_CEILINGS.to_vec() }
    }
}

impl Ceiling {
    pub fn reset(&mut self) { *self = Self::default(); }
    pub fn valid_times(&self) -> &[Timestamp] { &self.valid_times }
    pub fn system_time_ceilings(&self) -> &[Timestamp] { &self.system_time_ceilings }

    pub fn polygon(&self, interval: Interval) -> Polygon {
        PolygonView::new(&self.valid_times, &self.system_time_ceilings, interval).to_polygon()
    }

    pub fn apply_event(&mut self, system_from: Timestamp, interval: Interval) {
        ceiling_step::overwrite_normalized(
            &mut self.valid_times,
            &mut self.system_time_ceilings,
            interval.lower(),
            interval.upper(),
            system_from,
        );
    }
}

#[derive(Clone, Debug)]
struct EntityState<C> {
    iid: Iid,
    last: (Timestamp, (u128, u64)),
    erased: bool,
    ceiling: Option<C>,
}

struct EventStep {
    same_entity: bool,
    applies: bool,
}

#[derive(Clone, Debug)]
struct CalculatorState<C> {
    bounds: Option<TemporalBounds>,
    entity: Option<EntityState<C>>,
    basis: Option<Basis>,
}

impl<C> CalculatorState<C> {
    fn new(bounds: Option<TemporalBounds>) -> Self {
        Self {
            bounds,
            entity: None,
            basis: None,
        }
    }

    fn with_basis(mut self, basis: Basis) -> Self {
        self.basis = Some(basis);
        self
    }

    fn classify(&self, header: &EventHeader) -> Result<EventStep> {
        let mut same_entity = false;
        let mut erased = false;
        if let Some(entity) = &self.entity {
            same_entity = header.iid == entity.iid;
            let (previous, (previous_bucket, previous_ordinal)) = entity.last;
            let ordered = if self.basis.is_some() {
                let (time, (bucket, ordinal)) = header.precedence();
                if time == previous && bucket != previous_bucket {
                    bucket < previous_bucket
                } else {
                    order_step::precedes(time.0, ordinal, previous.0, previous_ordinal)
                }
            } else {
                header.system_from <= previous
            };
            if header.iid < entity.iid || (same_entity && !ordered) {
                return Err(Anomaly::from_code(crate::errors::UNSORTED_EVENTS, "Temporal resolution requires IID ascending and event coordinates descending")
                    .with_context("iid", header.iid.to_string().into()));
            }
            erased = same_entity && entity.erased;
        }
        let is_erase = header.op == EventOp::Erase;
        let applies = if let Some(basis) = self.basis {
            match basis.admit(header.system_from, is_erase, erased) {
                Admission::Skip => false,
                Admission::Apply => true,
            }
        } else {
            event_step::applies(
                erased,
                is_erase,
                header.system_from.0,
                self.bounds.map(|bounds| bounds.system_time.upper().0),
            )
        };
        Ok(EventStep { same_entity, applies })
    }

    fn advance(&mut self, header: &EventHeader, step: EventStep) -> &mut EntityState<C> {
        if !step.same_entity { self.entity = None; }
        let last = header.precedence();
        let entity = self.entity.get_or_insert_with(|| EntityState {
            iid: header.iid, last, erased: false, ceiling: None,
        });
        entity.last = last;
        entity.erased |= step.applies && header.op == EventOp::Erase;
        entity
    }
}

fn validate_basis_cap(bounds: TemporalBounds, basis: Basis) -> Result<()> {
    if bounds.system_time.upper() != basis.cap() {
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

struct AdmittedCeiling {
    ceiling: Ceiling,
    capacity: usize,
    _reservation: Arc<MemoryReservation>,
}

impl AdmittedCeiling {
    /// The ceiling entries applying an event over `interval` needs.
    fn required(valid_times: &[Timestamp], system_time_ceilings: &[Timestamp], interval: Interval) -> Result<usize> {
        let inserts = usize::from(valid_times.binary_search(&interval.lower()).is_err())
            + usize::from(valid_times.binary_search(&interval.upper()).is_err());
        system_time_ceilings.len().checked_add(inserts).ok_or_else(ceiling_size)
    }

    fn replacement(
        valid_times: &[Timestamp],
        system_time_ceilings: &[Timestamp],
        capacity: usize,
        interval: Interval,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if interval.is_empty() { return Ok(None); }
        let inserts = usize::from(valid_times.binary_search(&interval.lower()).is_err())
            + usize::from(valid_times.binary_search(&interval.upper()).is_err());
        let required = system_time_ceilings.len().checked_add(inserts).ok_or_else(ceiling_size)?;
        if required <= capacity { return Ok(None); }
        let capacity = capacity.checked_mul(2).ok_or_else(ceiling_size)?.max(required);
        let valid_capacity = capacity.checked_add(1).ok_or_else(ceiling_size)?;
        let bytes = capacity.checked_add(valid_capacity).and_then(|count| count.checked_mul(std::mem::size_of::<Timestamp>()))
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(ceiling_size)?;
        let reservation = memory.reserve(bytes)?;
        let mut valid = Vec::new();
        let mut system = Vec::new();
        valid.try_reserve_exact(valid_capacity).map_err(|error| Anomaly::from_code(crate::errors::ALLOCATION_FAILED, error.to_string()))?;
        system.try_reserve_exact(capacity).map_err(|error| Anomaly::from_code(crate::errors::ALLOCATION_FAILED, error.to_string()))?;
        valid.extend_from_slice(valid_times);
        system.extend_from_slice(system_time_ceilings);
        Ok(Some(Self { ceiling: Ceiling { valid_times: valid, system_time_ceilings: system }, capacity, _reservation: reservation }))
    }
}

fn ceiling_size() -> Anomaly {
    Anomaly::from_code(crate::errors::CEILING_SIZE, "Temporal ceiling capacity exceeds addressable memory")
}

/// Resolves events in order and retains the current ceiling's storage on the supplied budget.
pub struct Resolver {
    state: CalculatorState<AdmittedCeiling>,
    /// The current entity's first applied event while it has no ceiling of its own.
    pending: Option<(Timestamp, Interval)>,
    spare: Option<AdmittedCeiling>,
    memory: Arc<MemoryBudget>,
}

impl Resolver {
    pub fn new(bounds: Option<TemporalBounds>, memory: Arc<MemoryBudget>) -> Self {
        Self { state: CalculatorState::new(bounds), pending: None, spare: None, memory }
    }

    fn with_basis(mut self, basis: Basis) -> Self {
        self.state = self.state.with_basis(basis);
        self
    }

    /// Clears the event position and releases the retained ceiling.
    pub fn reset(&mut self) { self.state.entity = None; self.pending = None; self.spare = None; }

    /// Visits pre-event ranges, including empty valid-time intervals.
    /// In a basis read a full erase only closes the IID, without visiting a polygon.
    /// Consumes IIDs in ascending order and events in descending temporal order.
    /// Out-of-order input returns `rtdb.fold-core/unsorted-events` before advancing the ordering position.
    /// A put or delete at or above the system-time upper bound returns `None`, as does any event for the same IID after an erase.
    /// These skipped events still advance the stream's ordering position.
    /// Ceiling admission errors leave the event unconsumed, and visitor errors are returned after consuming it.
    pub fn visit<T>(&mut self, header: &EventHeader, visitor: impl for<'a> FnOnce(PolygonView<'a>) -> Result<T>) -> Result<Option<T>> {
        // An admitted full erase masks the entire remaining IID. No older event
        // can observe the ceiling of a pending reinsert.
        let step = self.state.classify(header)?;
        if self.state.basis.is_some() && step.applies && header.op == EventOp::Erase {
            self.retire();
            self.state.advance(header, step);
            return Ok(None);
        }
        if !step.applies {
            if !step.same_entity { self.retire(); }
            self.state.advance(header, step);
            return Ok(None);
        }
        if !step.same_entity {
            // An entity's first event sees the initial ceiling; it is applied to a ceiling only if the entity has another.
            let result = visitor(PolygonView::new(INITIAL_VALID_TIMES, INITIAL_SYSTEM_TIME_CEILINGS, header.valid_time));
            self.retire();
            self.state.advance(header, step);
            self.pending = (!header.valid_time.is_empty()).then_some((header.system_from, header.valid_time));
            return result.map(Some);
        }
        if let Some((system_from, interval)) = self.pending && self.state.entity.as_ref().is_some_and(|entity| entity.ceiling.is_none()) {
            let mut ceiling = match self.spare.take() {
                Some(mut spare) if spare.capacity >= AdmittedCeiling::required(INITIAL_VALID_TIMES, INITIAL_SYSTEM_TIME_CEILINGS, interval)? => {
                    spare.ceiling.valid_times.clear(); spare.ceiling.valid_times.extend_from_slice(INITIAL_VALID_TIMES);
                    spare.ceiling.system_time_ceilings.clear(); spare.ceiling.system_time_ceilings.extend_from_slice(INITIAL_SYSTEM_TIME_CEILINGS);
                    spare
                }
                spare => {
                    self.spare = spare;
                    AdmittedCeiling::replacement(INITIAL_VALID_TIMES, INITIAL_SYSTEM_TIME_CEILINGS, 0, interval, &self.memory)?
                        .ok_or_else(|| Anomaly::from_code(crate::errors::TEMPORAL_CEILING, "A pending event has an empty interval"))?
                }
            };
            ceiling.ceiling.apply_event(system_from, interval);
            if let Some(entity) = self.state.entity.as_mut() { entity.ceiling = Some(ceiling); }
            self.pending = None;
        }
        let current = self.state.entity.as_ref().and_then(|entity| entity.ceiling.as_ref());
        let (valid, system, capacity) = current.map_or((INITIAL_VALID_TIMES, INITIAL_SYSTEM_TIME_CEILINGS, 0), |current| {
            (current.ceiling.valid_times(), current.ceiling.system_time_ceilings(), current.capacity)
        });
        let replacement = AdmittedCeiling::replacement(valid, system, capacity, header.valid_time, &self.memory)?;
        let result = visitor(PolygonView::new(valid, system, header.valid_time));
        let entity = self.state.advance(header, step);
        if let Some(replacement) = replacement { entity.ceiling = Some(replacement); }
        if let Some(admitted) = &mut entity.ceiling {
            admitted.ceiling.apply_event(header.system_from, header.valid_time);
        }
        result.map(Some)
    }

    /// Ends the current entity, keeping its ceiling's buffers for the next entity that needs one.
    fn retire(&mut self) {
        self.pending = None;
        if let Some(ceiling) = self.state.entity.as_mut().and_then(|entity| entity.ceiling.take()) { self.spare = Some(ceiling); }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedRow<R> {
    pub source: R,
    pub valid_time: Interval,
    pub system_time: Interval,
}

/// Resolved fragments of one event with their row storage reservation.
pub struct ResolvedRows<R> {
    rows: Vec<ResolvedRow<R>>,
    capacity: usize,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl<R> ResolvedRows<R> {
    /// Borrows the rows while their capacity remains reserved.
    pub fn as_slice(&self) -> &[ResolvedRow<R>] { &self.rows }

    fn push(&mut self, memory: &Arc<MemoryBudget>, row: impl FnOnce() -> ResolvedRow<R>) -> Result<()> {
        if self.rows.len() == self.capacity {
            let overflow = || Anomaly::from_code(crate::errors::HISTORY_ROW_SIZE, "Resolved history capacity exceeds addressable memory");
            let capacity = self.capacity.checked_mul(2).ok_or_else(overflow)?.max(1);
            let bytes = capacity.checked_mul(std::mem::size_of::<ResolvedRow<R>>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?;
            let reservation = memory.reserve(bytes)?;
            self.rows.try_reserve_exact(capacity - self.rows.len())
                .map_err(|error| Anomaly::from_code(crate::errors::ALLOCATION_FAILED, error.to_string()))?;
            self.capacity = capacity;
            self._reservation = Some(reservation);
        }
        self.rows.push(row());
        Ok(())
    }
}

pub type AdmittedPolygonCalculator = Resolver;

enum HistoryCalculator {
    General(Resolver),
    PointSystem(Coverage),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedImage {
    Value,
    Absent,
    Erased,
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
        self.resolve_fragments(header, |valid_time, system_time| {
            result.push(ResolvedRow { source: source.clone(), valid_time, system_time });
            Ok(())
        })?;
        Ok(result)
    }

    /// Reserves inline row storage on `memory` before cloning the source for each emitted fragment.
    /// The returned rows retain the reservation.
    /// Out-of-order input returns `rtdb.fold-core/unsorted-events`.
    /// A ceiling admission error leaves the event unconsumed.
    /// The calculator has consumed the event if result admission fails.
    pub fn resolve_in<R: Clone>(&mut self, header: &EventHeader, source: R, memory: &Arc<MemoryBudget>) -> Result<ResolvedRows<R>> {
        let mut result = ResolvedRows { rows: Vec::new(), capacity: 0, _reservation: None };
        self.resolve_fragments(header, |valid_time, system_time| {
            result.push(memory, || ResolvedRow { source: source.clone(), valid_time, system_time })
        })?;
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
    pub fn visit_winners(
        &mut self,
        header: &EventHeader,
        mut emit: impl FnMut(ResolvedImage, Rectangle) -> Result<()>,
    ) -> Result<()> {
        let bounds = self.bounds;
        let clamp_valid_time = self.clamp_valid_time;
        let mut emit_fragment = |valid_time, system_to| {
            let image = match header.op {
                EventOp::Put => ResolvedImage::Value,
                EventOp::Delete => ResolvedImage::Absent,
                EventOp::Redacted => ResolvedImage::Erased,
                EventOp::Erase => return Ok(()),
            };
            if header.system_from >= system_to { return Ok(()); }
            let system_time = Interval::new(header.system_from, system_to)?;
            if let Some(fragment) = bounds.admit_fragment(TemporalBounds { valid_time, system_time }, clamp_valid_time) {
                emit(image, Rectangle { valid_time: fragment.valid_time, system_time: fragment.system_time })?;
            }
            Ok(())
        };
        let emit_polygon = |polygon: PolygonView<'_>| {
            for (valid_from, valid_to, system_to) in polygon.ranges() {
                emit_fragment(Interval::new(valid_from, valid_to)?, system_to)?;
            }
            Ok(())
        };
        match &mut self.calculator {
            HistoryCalculator::General(calculator) => calculator.visit(header, emit_polygon).map(|_| ()),
            HistoryCalculator::PointSystem(coverage) => coverage.visit(header, |valid_time| emit_fragment(valid_time, Timestamp::MAX)),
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
    for (header, source) in events { result.extend(resolver.resolve(header, source)?); }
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
    for (header, source) in events {
        resolver.resolve_fragments(header, |valid_time, system_time| {
            rows.push(&memory, || ResolvedRow { source: source.clone(), valid_time, system_time })
        })?;
    }
    Ok(rows)
}

/// A region of valid time × system time where an event is the visible version of its entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rectangle { pub valid_time: Interval, pub system_time: Interval }

impl Rectangle {
    /// Whether a scan at `bounds` emits this rectangle, as `HistoryResolver` decides it.
    pub fn meets(&self, bounds: TemporalBounds) -> bool { bounds.valid_time.intersects(self.valid_time) && bounds.system_time.intersects(self.system_time) }
}

/// Every rectangle where each event of an IID-ascending, system-time-descending history is visible, as the scan resolves it with no bounds.
/// A scan at any bounds emits exactly the rectangles that meet them, so an index holding these answers visibility as the scan does.
pub fn visibility<'a, R: Clone>(events: impl IntoIterator<Item = (&'a EventHeader, R)>) -> Result<Vec<(R, Rectangle)>> {
    let all = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL };
    Ok(resolve_ordered(events, all, false)?.into_iter().map(|row| (row.source, Rectangle { valid_time: row.valid_time, system_time: row.system_time })).collect())
}
