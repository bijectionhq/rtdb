//! A distance ring is a lower bound, never a rank witness.
//! Only the SQL sort sees exact scores after visibility and residual predicates.

use super::*;
use rtdb_geometry::predicates::{MAX_POINT_DISTANCE_METRES, prepared::{Preparation, PreparedGeometry}};
use rtdb_index::spatial::{LeafRange, uncovered};
use rtdb_plan::index_read::{HeldSections, OrderedEntry, OrderedStep, ReadCharge};
use rtdb_storage_encoding::order::OrderBound;
use rtdb_storage_encoding::order::{Direction, OrderKey, TotalF64};

pub(super) async fn read(
    order_key: &Expr, payload: &SpatialClaimPayload, declaration: &IndexDeclaration, partition: &PartitionReadContext<'_>,
) -> Result<IndexAnswer> {
    let column = nearest_column(order_key, payload)?;
    let Some(max_radius) = ring_cap(payload, partition.parameters)? else { return Ok(IndexAnswer::Primary); };
    let mut charge = partition.partition.admission()?;
    let target = Origin::prepare(&payload.region, partition.parameters, charge.as_mut())?;
    if !spatial_step::nearest_target_step(matches!(payload.region, Region::Wkb(_)), target.is_some()) {
        return Ok(IndexAnswer::Primary);
    }
    let held = capture(partition, declaration, 0, &home_range(None)).await?;
    let owned = own_filters(payload.bind_filters(partition.parameters)?, charge.as_mut())?;
    let rings = Rings {
        held, bounds: partition.bounds, now: partition.index_clock(), population: partition.population,
        filters: owned, target, max_radius, charge, scanned: Vec::new(), seen: BTreeSet::new(),
        pending: Vec::new(), next: Some(0.0), lower: 0.0,
    };
    let cancelled = Arc::clone(&partition.cancelled);
    Ok(rings.into_answer(column, move || refuse_cancelled(cancelled())))
}

fn refuse_cancelled(cancelled: bool) -> Result<()> {
    if cancelled {
        return Err(Anomaly::from_code(crate::errors::CANCELLED, "SQL spatial read cancelled"));
    }
    Ok(())
}

/// The radius at which the rings end, where null names none. None if the claimed one is no distance.
fn ring_cap(payload: &SpatialClaimPayload, parameters: &BoundParameters) -> Result<Option<Option<f64>>> {
    let cap = radius_of(payload, parameters)?;
    let valid = cap.is_some_and(|radius| parse_predicate("within_distance", radius, false).is_ok());
    Ok(spatial_step::nearest_cap_step(cap, payload.radius.is_some(), valid))
}

fn nearest_column(order_key: &Expr, payload: &SpatialClaimPayload) -> Result<rtdb_plan::ColumnId> {
    let (column, probe) = distance_probe(order_key).ok_or_else(invalid_claim)?;
    let nearest = matches!(&payload.operation, Fixed::Literal(SpatialLiteral::Text(name)) if name == "nearest");
    if !spatial_step::nearest_probe_step(probe == payload.region, nearest) { return Err(invalid_claim()); }
    Ok(column)
}

fn own_filters(filters: Vec<Vec<AtomRef<'_>>>, charge: &mut dyn ReadCharge) -> Result<Vec<Vec<Atom>>> {
    charge.charge((filters.len() * (size_of::<Vec<Atom>>() + size_of::<Vec<AtomRef<'_>>>())) as u64)?;
    let mut owned = Vec::with_capacity(filters.len());
    for list in filters {
        charge.charge((list.len() * (size_of::<Atom>() + size_of::<AtomRef<'_>>())) as u64)?;
        let mut values = Vec::with_capacity(list.len());
        for atom in list { values.push(own_atom(atom, charge)?); }
        owned.push(values);
    }
    Ok(owned)
}

/// Copies an atom after its variable length bytes are charged.
fn own_atom(atom: AtomRef<'_>, charge: &mut dyn ReadCharge) -> Result<Atom> {
    match atom {
        AtomRef::Text(s) => charge.charge(s.len() as u64)?,
        AtomRef::Binary(b) => charge.charge(b.len() as u64)?,
        _ => {}
    }
    Ok(atom.owned())
}

/// No distance is measured from an empty shape.
fn nonempty(location: Option<Location>) -> Option<Location> {
    location.filter(|location| !location.geometry.is_empty())
}

struct Origin {
    geometry: PreparedGeometry,
    work: GeometryWork,
}

impl Origin {
    fn prepare(region: &Region, parameters: &BoundParameters, charge: &mut dyn ReadCharge) -> Result<Option<Self>> {
        let Some(lease) = charge.budget().try_reserve(WORK_BYTES) else { return Ok(None); };
        let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
        let located = region.location(parameters, &mut work)?;
        let Some(location) = nonempty(located) else { return Ok(None); };
        let Ok(geometry) = PreparedGeometry::new(location.geometry, Preparation::Topology, &mut work) else { return Ok(None); };
        drop(lease);
        if charge.charge(geometry.retained_bytes() as u64).is_err() { return Ok(None); }
        Ok(Some(Self { geometry, work }))
    }

    fn cover(&mut self, radius: f64) -> Option<Vec<LeafRange>> {
        let predicate = Predicate::WithinDistance(radius);
        let ranges = spatial_step::cover_result_step(predicate.cover(&self.geometry, &mut self.work))?;
        // The SQL class and cell together form one nonnegative closed integer interval.
        Some(ranges.into_iter().map(|range| LeafRange {
            first: range.start as u64, last: range.end as u64,
        }).collect())
    }
}

/// SQL keys include even class markers and the empty key. Every integer
/// gap must remain available to a later ring, even between two odd keys.
fn join_ranges(scanned: &mut Vec<LeafRange>, ranges: &[LeafRange], charge: &mut dyn ReadCharge) -> Result<()> {
    let extra = (scanned.len() + ranges.len()).saturating_sub(scanned.capacity());
    if extra != 0 {
        charge.charge((extra * size_of::<LeafRange>()) as u64)?;
        scanned.reserve_exact(ranges.len());
    }
    scanned.extend_from_slice(ranges);
    scanned.sort_unstable_by_key(|range| range.first);
    scanned.dedup_by(|range, open| {
        if range.first > open.last.saturating_add(1) { return false; }
        open.last = open.last.max(range.last);
        true
    });
    Ok(())
}

/// The radius of the ring behind the one at `lower`, which no cap lets grow past it.
fn proposed_radius(lower: f64, cap: Option<f64>) -> f64 {
    let proposed = if lower == 0.0 { 100.0 } else { lower * 4.0 };
    cap.map_or(proposed, |cap| cap.min(proposed))
}

/// The keys at one place that a ring adds. Only the first ring reads the shapes without a cover.
fn ring_ranges<'fresh>(place: &[u8], lower: f64, fresh: &'fresh [LeafRange]) -> impl Iterator<Item = KeyRange> + use<'fresh> {
    let prefix = ordered_component(place);
    let residual = (lower == 0.0).then(|| prefix_range([prefix.as_slice(), &[GEOMETRY_RESIDUAL]].concat()));
    let cells = fresh.iter().map(move |span| {
        let start = [prefix.as_slice(), &covering_key(span.first as i64)].concat();
        let end = successor(&[prefix.as_slice(), &covering_key(span.last as i64)].concat());
        (start, end)
    });
    residual.into_iter().chain(cells)
}

/// One passive cursor per captured partition. The first successful nomination of
/// an IID has the best bound across all its versions, places and covering cells.
struct Rings {
    held: Box<dyn HeldSections>,
    bounds: TemporalBounds,
    now: i64,
    population: IndexPopulation,
    filters: Vec<Vec<Atom>>,
    target: Option<Origin>,
    max_radius: Option<f64>,
    charge: Box<dyn ReadCharge>,
    scanned: Vec<LeafRange>,
    seen: BTreeSet<Iid>,
    pending: Vec<Iid>,
    next: Option<f64>,
    lower: f64,
}

impl Rings {
    fn into_answer(self, column: rtdb_plan::ColumnId, check: impl Fn() -> Result<()> + Send + 'static) -> IndexAnswer {
        let null_suffix = self.max_radius.is_none().then_some(column);
        let stream = futures::stream::try_unfold((self, None), move |(mut rings, frontier)| {
            if let Some(bound) = frontier {
                return std::future::ready(Ok(Some((OrderedStep::Frontier(bound), (rings, None)))));
            }
            let next = rings.advance(&check);
            std::future::ready(next.map(|entry| entry.map(|entry| {
                let frontier = rings.frontier();
                (OrderedStep::Entry(entry), (rings, frontier))
            })))
        });
        IndexAnswer::OrderedWithFrontiers { null_suffix, stream: Box::pin(stream) }
    }

    /// Let the sort stop at the current radius without pulling the next ring into memory.
    fn frontier(&self) -> Option<OrderBound> {
        if !self.pending.is_empty() { return None; }
        let key = OrderKey::Float(TotalF64::new(self.next?));
        Some(OrderBound::new(key, None, Direction::ASC_NULLS_LAST))
    }

    fn advance(&mut self, check: impl Fn() -> Result<()>) -> Result<Option<OrderedEntry>> {
        check()?;
        while self.pending.is_empty() {
            let Some(lower) = self.next else { return Ok(None); };
            self.expand(lower, &check)?;
        }
        let iid = self.pending.pop().ok_or_else(invalid_claim)?;
        let key = OrderKey::Float(TotalF64::new(self.lower));
        let bound = OrderBound::new(key, Some(iid), Direction::ASC_NULLS_LAST);
        Ok(Some(OrderedEntry { iid, bound }))
    }

    fn next_ring(&mut self, lower: f64) -> (Option<f64>, Vec<LeafRange>) {
        let radius = proposed_radius(lower, self.max_radius);
        let cover = self.target.as_mut().and_then(|target| {
            if radius >= MAX_POINT_DISTANCE_METRES { return None; }
            let _workspace = self.charge.budget().try_reserve(WORK_BYTES)?;
            target.cover(radius)
        });
        match spatial_step::ring_step(radius, cover, self.max_radius.map(|cap| radius < cap)) {
            Some(ring) => ring,
            // Include typed empties, whose score is NULL, in the final scan.
            None => (None, vec![LeafRange { first: 0, last: i64::MAX as u64 }]),
        }
    }

    fn expand(&mut self, lower: f64, check: &impl Fn() -> Result<()>) -> Result<()> {
        check()?;
        self.lower = lower;
        let (next, ranges) = self.next_ring(lower);
        self.next = next;
        // Subtracting disjoint intervals can add at most one fragment per old interval.
        let slots = ranges.len() + self.scanned.len();
        let _scratch = self.charge.budget().reserve(4 * slots * size_of::<LeafRange>())?;
        let fresh = uncovered(&ranges, &self.scanned);
        if self.next.is_some() {
            join_ranges(&mut self.scanned, &ranges, self.charge.as_mut())?;
        }
        self.scan_fresh(lower, &fresh, check)
    }

    fn scan_fresh(&mut self, lower: f64, fresh: &[LeafRange], check: &impl Fn() -> Result<()>) -> Result<()> {
        let filters: Vec<Vec<_>> = self.filters.iter().map(|list| list.iter().map(Atom::borrowed).collect()).collect();
        let read = self.held.read();
        let seeks = |place: &[u8]| ring_ranges(place, lower, fresh);
        for entry in place_entries(&read, self.held.places(), self.bounds, self.now, seeks) {
            check()?;
            let iid = Iid(entry.version.iid);
            let unseen = spatial_step::unseen_step(self.population.may_contain(iid), self.seen.contains(&iid));
            if unseen && matches_posting(entry, &filters)? {
                self.charge.charge(64 + 2 * size_of::<Iid>() as u64)?;
                self.seen.insert(iid);
                self.pending.push(iid);
            }
        }
        self.pending.sort_unstable_by(|a, b| b.cmp(a));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind, spatial_index::{empty_key, point_key}};
    use rtdb_index::{projection::VersionId, section::{EraseMask, Section, Sign, Summary, ValidSlice}};
    use rtdb_storage_encoding::index_key::ordered_bytes;
    use rtdb_storage_encoding::spatial_geometry::SpatialValue;

    struct Sections {
        places: [Vec<u8>; 1],
        sections: [Section; 1],
        mask: EraseMask,
    }

    impl HeldSections for Sections {
        fn places(&self) -> &[Vec<u8>] { &self.places }
        fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.sections, 1, &self.mask) }
    }

    fn posting(id: u8, key: Option<i64>, zone: i128) -> SignedEntry {
        let version = VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
        let mut bytes = ordered_component(b"");
        match key {
            Some(key) => bytes.extend_from_slice(&covering_key(key)),
            None => bytes.push(GEOMETRY_RESIDUAL),
        }
        ordered_bytes(&version.iid, &mut bytes);
        version.encode(&mut bytes);
        ValidSlice { from: 0, to: 50 }.append(&mut bytes);
        let mut payload = Vec::new();
        KeyCodec::encode_atom(AtomRef::Integer(zone), &mut payload);
        payload.extend_from_slice(&i64::MAX.to_be_bytes());
        SignedEntry { key: bytes, version, at: 1, time: 10, sign: Sign::Plus, payload, summary: Summary::default() }
    }

    fn cursor(memory: &Arc<MemoryBudget>, filtered: bool) -> Rings {
        let origin = Geometry::new(Kind::Point, Coords::Point([0., 0.]), GeometrySpace::wgs84_xy());
        let bytes = SpatialValue::Geometry(&origin.wkb()).encode().unwrap();
        let mut charge = rtdb_query_scan::side_index::read_charge(memory).unwrap();
        let region = Region::Tagged(Fixed::Literal(SpatialLiteral::Binary(bytes)));
        let target = Origin::prepare(&region, &BoundParameters::empty(), charge.as_mut()).unwrap();
        let cell = |x| Some(point_key(&[x, 0.], Some(0.)).unwrap());
        let entries = vec![
            posting(1, cell(90.), 1), posting(2, cell(0.), 2), posting(3, None, 1),
            posting(4, cell(0.), 1), posting(4, cell(90.), 1), posting(5, Some(empty_key()), 1),
            posting(6, cell(0.), 1), posting(7, cell(0.), 1),
        ];
        let held = Sections { places: [vec![]], mask: EraseMask::new([entries[6].version]), sections: [Section::new(entries)] };
        Rings {
            held: Box::new(held), bounds: TemporalBounds::default(), now: 10,
            population: IndexPopulation::Residual(Some((Iid([1; 16]), Iid([6; 16])))),
            filters: vec![if filtered { vec![Atom::Integer(1)] } else { vec![] }],
            target, max_radius: None, charge, scanned: vec![], seen: BTreeSet::new(), pending: vec![], next: Some(0.), lower: 0.,
        }
    }

    #[test]
    fn joined_sql_ranges_keep_even_gaps_and_charge_before_growth() {
        let span = |first, last| LeafRange { first, last };
        let empty = empty_key() as u64;
        assert_eq!(empty % 2, 0);
        let mut scanned = Vec::new();
        let mut tiny = rtdb_query_scan::side_index::read_charge(&MemoryBudget::new(size_of::<LeafRange>() - 1)).unwrap();
        assert!(join_ranges(&mut scanned, &[span(1, 1)], tiny.as_mut()).is_err());
        assert_eq!(scanned.capacity(), 0);
        let memory = MemoryBudget::new(1 << 20);
        let mut charge = rtdb_query_scan::side_index::read_charge(&memory).unwrap();
        join_ranges(&mut scanned, &[span(3, 5), span(1, 1), span(empty + 1, empty + 1), span(empty - 1, empty - 1)], charge.as_mut()).unwrap();
        assert_eq!(uncovered(&[span(1, 5), span(empty - 1, empty + 1)], &scanned), [span(2, 2), span(empty, empty)]);
        join_ranges(&mut scanned, &[span(2, 3), span(4, 6), span(empty, empty)], charge.as_mut()).unwrap();
        assert_eq!(scanned, [span(1, 6), span(empty - 1, empty + 1)]);
        assert!(memory.used_bytes() >= scanned.capacity() * size_of::<LeafRange>());
    }

    #[test]
    fn only_uncapped_distance_ordering_needs_a_primary_null_suffix() {
        let memory = MemoryBudget::new(32 << 20);
        let column = rtdb_plan::ColumnId(3);
        for (cap, expected) in [(None, Some(column)), (Some(0.), None), (Some(400.), None)] {
            let mut rings = cursor(&memory, false);
            rings.max_radius = cap;
            let IndexAnswer::OrderedWithFrontiers { null_suffix, .. } = rings.into_answer(column, || Ok(()))
                else { panic!("expected distance rings") };
            assert_eq!(null_suffix, expected);
        }
    }

    #[test]
    fn capped_rings_end_at_the_closed_radius_even_when_the_sort_wants_more() {
        let memory = MemoryBudget::new(32 << 20);
        for (cap, last_lower) in [(0., 0.), (40., 0.), (100., 0.), (101., 100.), (1200., 400.)] {
            let mut rings = cursor(&memory, true);
            rings.max_radius = Some(cap);
            let mut ids = Vec::new();
            while let Some(entry) = rings.advance(|| Ok(())).unwrap() {
                ids.push(entry.iid.0[0]);
            }
            assert_eq!(ids, [3, 4]);
            assert_eq!(rings.lower, last_lower);
            assert!(rings.next.is_none());
            assert!(rings.frontier().is_none());
        }
    }

    #[test]
    fn rings_seek_residuals_first_and_reach_the_empty_suffix_without_duplicate_or_out_of_scope_iids() {
        let memory = MemoryBudget::new(32 << 20);
        for filtered in [false, true] {
            let mut rings = cursor(&memory, filtered);
            let mut rows = Vec::new();
            let mut frontiers = Vec::new();
            while let Some(entry) = rings.advance(|| Ok(())).unwrap() {
                let OrderKey::Float(value) = entry.bound.key() else { panic!() };
                if rows.is_empty() {
                    assert_eq!(*value, TotalF64::new(0.));
                    assert!(!rings.seen.contains(&Iid([1; 16])));
                    assert!(!rings.seen.contains(&Iid([5; 16])));
                }
                rows.push((entry.iid.0[0], *value));
                if let Some(bound) = rings.frontier() {
                    if frontiers.is_empty() { assert!(!rings.seen.contains(&Iid([1; 16]))); }
                    frontiers.push(bound);
                }
            }
            assert_eq!(frontiers.first().unwrap().key(), &OrderKey::Float(TotalF64::new(100.)));
            let expected = if filtered { vec![3, 4, 1, 5] } else { vec![2, 3, 4, 1, 5] };
            assert_eq!(rows.iter().map(|row| row.0).collect::<Vec<_>>(), expected);
            assert!(rows.windows(2).all(|pair| pair[0].1 <= pair[1].1));
            let bound = rows.iter().find(|row| row.0 == 1).unwrap().1;
            assert!(bound > TotalF64::new(0.));
            assert!(bound <= TotalF64::new(rtdb_geometry::predicates::point_distance([0., 0.], [90., 0.])));
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_missing_cover_drains_all_postings_and_cancellation_or_exhaustion_refuses() {
        let memory = MemoryBudget::new(1 << 20);
        let mut rings = cursor(&memory, true);
        assert!(rings.target.is_none());
        let mut ids = Vec::new();
        while let Some(entry) = rings.advance(|| Ok(())).unwrap() {
            ids.push(entry.iid.0[0]);
            assert_eq!(*entry.bound.key(), OrderKey::Float(TotalF64::new(0.)));
        }
        assert_eq!(ids, [1, 3, 4, 5]);
        let mut cancelled = cursor(&memory, false);
        assert!(cancelled.advance(|| Err(Anomaly::from_code(crate::errors::CANCELLED, "Cancelled"))).is_err());
        assert!(cursor(&MemoryBudget::new(1), false).advance(|| Ok(())).is_err());
    }
}
