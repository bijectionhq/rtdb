//! A distance ring is a lower bound, never a rank witness.
//! Only the SQL sort sees exact scores after visibility and residual predicates.

use super::*;
use rtdb_geometry::predicates::{MAX_POINT_DISTANCE_METRES, prepared::{Preparation, PreparedGeometry}};
use rtdb_index::spatial::{LeafRange, uncovered};
use rtdb_plan::index_read::{HeldSections, OrderedEntry, OrderedStep, ReadCharge};
use rtdb_value::order::{Direction, OrderBound, OrderKey, TotalF64};

pub(super) async fn read(
    order_key: &Expr, payload: &SpatialClaimPayload, declaration: &IndexDeclaration, partition: &PartitionReadContext<'_>,
) -> Result<IndexAnswer> {
    let (column, probe) = distance_probe(order_key).ok_or_else(invalid_claim)?;
    let same_probe = match (probe, &payload.region) {
        (Expr::Literal(Value::Binary(bytes)), Fixed::Literal(SpatialLiteral::Binary(region))) => bytes == region,
        (Expr::Parameter { index, .. }, Fixed::Parameter(parameter)) => *index == parameter.0,
        _ => false,
    };
    if !same_probe || payload.radius.is_some()
        || !matches!(&payload.operation, Fixed::Literal(SpatialLiteral::Text(name)) if name == "nearest")
    {
        return Err(invalid_claim());
    }
    let held = capture(partition, declaration, 0, &home_range(None)).await?;
    let mut charge = partition.partition.admission()?;
    let target = match resolve(&payload.region, partition.parameters)? {
        Some(SpatialLiteral::Binary(bytes)) => Origin::prepare(bytes, charge.as_mut()),
        _ => None,
    };
    let filters = payload.bind_filters(partition.parameters)?;
    charge.charge((filters.len() * (size_of::<Vec<Atom>>() + size_of::<Vec<AtomRef<'_>>>())) as u64)?;
    let mut owned = Vec::with_capacity(filters.len());
    for list in filters {
        charge.charge((list.len() * (size_of::<Atom>() + size_of::<AtomRef<'_>>())) as u64)?;
        let mut values = Vec::with_capacity(list.len());
        for atom in list {
            match atom {
                AtomRef::Text(s) => charge.charge(s.len() as u64)?,
                AtomRef::Binary(b) => charge.charge(b.len() as u64)?,
                _ => {}
            }
            values.push(atom.owned());
        }
        owned.push(values);
    }
    let rings = Rings {
        held, bounds: partition.bounds, now: partition.index_clock(), population: partition.population,
        filters: owned, target, charge, scanned: Vec::new(), seen: BTreeSet::new(),
        pending: Vec::new(), next: Some(0.0), lower: 0.0,
    };
    let cancelled = Arc::clone(&partition.cancelled);
    let stream = futures::stream::try_unfold((rings, None), move |(mut rings, frontier)| {
        if let Some(bound) = frontier {
            return std::future::ready(Ok(Some((OrderedStep::Frontier(bound), (rings, None)))));
        }
        let next = rings.advance(|| {
            if cancelled() {
                return Err(Anomaly::from_code(crate::errors::CANCELLED, "SQL spatial read cancelled"));
            }
            Ok(())
        });
        std::future::ready(next.map(|entry| entry.map(|entry| {
            let frontier = rings.frontier();
            (OrderedStep::Entry(entry), (rings, frontier))
        })))
    });
    Ok(IndexAnswer::OrderedNonNull { column, stream: Box::pin(stream) })
}

struct Origin {
    geometry: PreparedGeometry,
    work: GeometryWork,
}

impl Origin {
    fn prepare(bytes: &[u8], charge: &mut dyn ReadCharge) -> Option<Self> {
        let lease = charge.budget().try_reserve(WORK_BYTES)?;
        let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
        let location = Location::decode(bytes, &mut work).ok()?;
        if location.geometry.is_empty() { return None; }
        let geometry = PreparedGeometry::new(location.geometry, Preparation::Topology, &mut work).ok()?;
        drop(lease);
        charge.charge(geometry.retained_bytes() as u64).ok()?;
        Some(Self { geometry, work })
    }

    fn cover(&mut self, radius: f64) -> Option<Vec<LeafRange>> {
        let predicate = Predicate::WithinDistance(radius);
        let ranges = predicate.cover(&self.geometry, &mut self.work).ok()??;
        // The SQL class and cell together form one nonnegative closed integer interval.
        Some(ranges.into_iter().map(|range| LeafRange {
            first: range.start as u64, last: range.end as u64,
        }).collect())
    }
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
    charge: Box<dyn ReadCharge>,
    scanned: Vec<LeafRange>,
    seen: BTreeSet<Iid>,
    pending: Vec<Iid>,
    next: Option<f64>,
    lower: f64,
}

impl Rings {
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

    fn expand(&mut self, lower: f64, check: &impl Fn() -> Result<()>) -> Result<()> {
        check()?;
        self.lower = lower;
        let radius = if lower == 0.0 { 100.0 } else { lower * 4.0 };
        let cover = self.target.as_mut().and_then(|target| {
            if radius >= MAX_POINT_DISTANCE_METRES { return None; }
            let _workspace = self.charge.budget().try_reserve(WORK_BYTES)?;
            target.cover(radius)
        });
        // A failed or exhausted preparation drains the complement at the last
        // certified bound. This also reaches typed empties, whose score is NULL.
        self.next = cover.as_ref().map(|_| radius);
        let ranges = cover.unwrap_or_else(|| vec![LeafRange { first: 0, last: i64::MAX as u64 }]);
        // Subtracting disjoint intervals can add at most one fragment per old interval.
        let slots = ranges.len() + self.scanned.len();
        let _scratch = self.charge.budget().reserve(4 * slots * size_of::<LeafRange>())?;
        let fresh = uncovered(&ranges, &self.scanned);
        if self.next.is_some() {
            let previous = self.scanned.capacity();
            self.scanned.extend(ranges);
            self.scanned = LeafRange::union(std::mem::take(&mut self.scanned));
            let capacity = self.scanned.capacity();
            let bytes = (capacity.abs_diff(previous) * size_of::<LeafRange>()) as u64;
            if capacity > previous { self.charge.charge(bytes)?; } else { self.charge.release(bytes); }
        }
        let filters: Vec<Vec<_>> = self.filters.iter().map(|list| list.iter().map(Atom::borrowed).collect()).collect();
        let read = self.held.read();
        let seeks = |place: &[u8]| {
            let prefix = ordered_place(place);
            let residual = (lower == 0.0).then(|| prefix_range([prefix.as_slice(), &[GEOMETRY_RESIDUAL]].concat()));
            let cells = fresh.iter().map(move |span| {
                let start = [prefix.as_slice(), &covering_key(span.first as i64)].concat();
                let end = successor(&[prefix.as_slice(), &covering_key(span.last as i64)].concat());
                (start, end)
            });
            residual.into_iter().chain(cells)
        };
        for entry in place_entries(&read, self.held.places(), self.bounds, self.now, seeks) {
            check()?;
            let iid = Iid(entry.version.iid);
            if self.population.may_contain(iid) && !self.seen.contains(&iid) && matches_posting(entry, &filters)? {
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
    use rtdb_value::{index_key::ordered_bytes, spatial_geometry::SpatialValue};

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
        let mut bytes = ordered_place(b"");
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
        let target = Origin::prepare(&bytes, charge.as_mut());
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
            target, charge, scanned: vec![], seen: BTreeSet::new(), pending: vec![], next: Some(0.), lower: 0.,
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
