//! Exact spatial read predicates and tagged location admission.

use crate::predicates::{
    self, TopologyPredicate,
    prepared::{Preparation, PreparedGeometry},
};
use crate::spatial_index::candidate_ranges;
use crate::{
    Coords, Geometry, GeometryDeclaration, GeometrySpace, GeometryWork, KeyRange, Size,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::spatial_geometry::SpatialValue};

pub const WORK_STEPS: usize = 10_000_000;
pub const WORK_BYTES: usize = 8 << 20;

pub struct Location {
    pub geometry: Geometry,
    position_accuracy: Option<Option<f64>>,
}

impl Location {
    pub fn position_accuracy(&self) -> Option<Option<f64>> { self.position_accuracy }

    pub fn decode(bytes: &[u8], work: &mut GeometryWork) -> Result<Self> {
        let (position_accuracy, wkb) = match SpatialValue::decode(bytes)? {
            SpatialValue::Geometry(wkb) => (None, wkb),
            SpatialValue::Position { point, accuracy } => (Some(accuracy), point),
        };
        let declaration = GeometryDeclaration {
            space: GeometrySpace::wgs84_xy(),
            size: Size::Large,
        };
        let geometry = crate::wkb::decode_with_work(
            wkb,
            &declaration.space,
            &declaration.limits(),
            work,
        )
        .map_err(geometry_error)?;
        if !step::is_readable(position_accuracy, matches!(&geometry.coords, Coords::Point(_))) {
            return Err(invalid("An observed position requires a nonempty Point"));
        }
        Ok(Self {
            geometry,
            position_accuracy,
        })
    }

}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_read_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_read_w29_step;
use spatial_read_step::{self as step, ArgumentFault, DistanceKind};
use spatial_read_w29_step::{classified, tested_when_empty, unscored};
pub use selection::Predicate;

pub use crate::predicates::Classification;

const TOPOLOGIES: [(&str, TopologyPredicate); 10] = [
    ("intersects", TopologyPredicate::Intersects),
    ("disjoint", TopologyPredicate::Disjoint),
    ("equals", TopologyPredicate::Equals),
    ("covers", TopologyPredicate::Covers),
    ("covered_by", TopologyPredicate::CoveredBy),
    ("contains", TopologyPredicate::Contains),
    ("within", TopologyPredicate::Within),
    ("touches", TopologyPredicate::Touches),
    ("crosses", TopologyPredicate::Crosses),
    ("overlaps", TopologyPredicate::Overlaps),
];

fn topology_named(name: &str) -> Option<TopologyPredicate> {
    TOPOLOGIES.iter().find(|(known, _)| *known == name).map(|(_, predicate)| *predicate)
}

fn distance_kind(name: &str) -> DistanceKind {
    match name {
        "nearest" => DistanceKind::Nearest,
        "within_distance" => DistanceKind::Within,
        _ => DistanceKind::Other,
    }
}

fn unfit_argument(fault: ArgumentFault) -> Anomaly {
    invalid(match fault {
        ArgumentFault::UnexpectedCenter => "Reported-center ordering requires nearest",
        ArgumentFault::UnexpectedRadius => "This predicate does not take a radius",
        ArgumentFault::MissingRadius => "Distance requires a radius",
    })
}

/// The distance of `value` from the region if it is finite and no more than `radius_m`.
fn distance_within(
    value: &Location, region: &Geometry, prepared: Option<&PreparedGeometry>, work: &mut GeometryWork, radius_m: Option<f64>,
) -> std::result::Result<Option<f64>, crate::GeometryRefusal> {
    let measured = match prepared {
        Some(prepared) => prepared.exact_distance_from(&value.geometry, work),
        None => predicates::distance(&value.geometry, region, work),
    }?;
    Ok(selection::within_radius(measured.is_finite().then_some(measured), radius_m))
}

fn topology_holds(
    value: &Location, region: &Geometry, prepared: Option<&PreparedGeometry>, operation: TopologyPredicate, work: &mut GeometryWork,
) -> std::result::Result<bool, crate::GeometryRefusal> {
    match prepared {
        Some(prepared) => prepared.topology_from(&value.geometry, operation, work),
        None => predicates::topology(&value.geometry, region, operation, work),
    }
}

/// The class of an observed position. Another geometry has none.
fn classification_of(
    value: &Location, region: &Geometry, prepared: Option<&PreparedGeometry>, work: &mut GeometryWork,
) -> std::result::Result<Option<Classification>, crate::GeometryRefusal> {
    let (Coords::Point(point), Some(accuracy)) = (&value.geometry.coords, value.position_accuracy) else {
        return Ok(None);
    };
    match prepared {
        Some(prepared) => prepared.classify_exact(*point, accuracy, work),
        None => predicates::classify(*point, accuracy, region, work),
    }
    .map(Some)
}

impl Predicate {
    pub fn parse(name: &str, radius_m: Option<f64>, reported_center: bool) -> Result<Self> {
        if radius_m.is_some_and(|radius| !predicates::valid_measure(radius.to_bits())) {
            return Err(invalid("Radius must be finite and nonnegative"));
        }
        let metric = step::distance_request(distance_kind(name), radius_m, reported_center).map_err(unfit_argument)?;
        if let Some(predicate) = metric {
            return Ok(predicate);
        }
        if name == "all" {
            return Ok(Self::All);
        }
        if let Some(operation) = topology_named(name) {
            return Ok(Self::Topology(operation));
        }
        Classification::of_name(name)
            .map(Self::Classification)
            .ok_or_else(|| invalid("Unknown spatial predicate"))
    }

    pub fn prepare_geometry(
        self,
        region: Geometry,
        work: &mut GeometryWork,
        mut account_references: impl FnMut(usize, usize) -> Result<()>,
    ) -> std::result::Result<PreparedGeometry, (Geometry, Anomaly)> {
        let mut prepared = PreparedGeometry::try_new(region, Preparation::Topology, work)
            .map_err(|(region, error)| (region, geometry_error(error)))?;
        let (points, segments) = self.reference_indexes();
        let reference = step::reference_bytes(
            points.then(|| prepared.reference_points_bound()),
            segments.then(|| prepared.reference_segments_bound()),
        );
        if let Err(error) = account_references(0, reference) {
            return Err((prepared.into_geometry(), error));
        }
        let before = prepared.retained_bytes();
        if points {
            prepared.prepare_reference_points();
        }
        if segments {
            prepared.prepare_reference_segments();
        }
        let growth = step::reference_growth(before, prepared.retained_bytes());
        if let Err(error) = account_references(reference, growth) {
            return Err((prepared.into_geometry(), error));
        }
        Ok(prepared)
    }

    pub fn cover(
        self,
        region: &PreparedGeometry,
        work: &mut GeometryWork,
    ) -> Result<Option<Vec<KeyRange>>> {
        let Some(predicate) = self.cover_predicate() else { return Ok(None); };
        // Disjoint already took the whole place. For the other topology
        // predicates only an empty operand can match an empty region.
        if let Some(operation) = tested_when_empty(self, region.is_empty())
            && !region.topology_from(region, operation, work).map_err(geometry_error)?
        {
            return Ok(Some(Vec::new()));
        }
        candidate_ranges(region, predicate, work).map(Some).map_err(geometry_error)
    }

    pub fn evaluate(
        self,
        value: &Location,
        region: &Geometry,
        prepared: Option<&PreparedGeometry>,
        work: &mut GeometryWork,
    ) -> Result<Option<Option<f64>>> {
        let distance = |work: &mut GeometryWork, radius_m| distance_within(value, region, prepared, work, radius_m);
        let exact = match self {
            Self::All => return Ok(unscored(true)),
            Self::Topology(operation) => topology_holds(value, region, prepared, operation, work),
            Self::WithinDistance(radius_m) => {
                distance(work, Some(radius_m)).map(|score| score.is_some())
            }
            Self::Classification(expected) => {
                let actual = classification_of(value, region, prepared, work).map_err(geometry_error)?;
                return Ok(classified(actual, expected));
            }
            Self::Nearest {
                radius_m,
                reported_center,
            } => {
                if !selection::rankable(value.position_accuracy, reported_center) {
                    return Ok(None);
                }
                return Ok(distance(work, radius_m).map_err(geometry_error)?.map(Some));
            }
        };
        exact.map(unscored).map_err(geometry_error)
    }

    pub fn validate_region(self, region: &Location) -> Result<()> {
        if !self.accepts_origin(matches!(region.geometry.coords, Coords::Point(_))) {
            return Err(invalid("Nearest requires a nonempty Point origin"));
        }
        Ok(())
    }
}

pub fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SPATIAL, message)
}

pub fn geometry_error(error: crate::GeometryRefusal) -> Anomaly {
    if error.bound.as_ref().is_some_and(|bound| {
        matches!(
            bound.kind,
            crate::TierBound::WorkSteps | crate::TierBound::AllocatedBytes
        )
    }) {
        return Anomaly::from_code(crate::errors::SPATIAL_WORK_LIMIT, error.to_string());
    }
    invalid(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Kind;

    #[test]
    fn metric_arguments_do_not_leak_into_other_predicates() -> anyhow::Result<()> {
        for name in ["all", "equals", "intersects", "inside"] {
            assert!(Predicate::parse(name, Some(0.0), false).is_err());
            assert!(Predicate::parse(name, None, true).is_err());
        }
        assert!(Predicate::parse("within_distance", None, false).is_err());
        assert!(Predicate::parse("within_distance", Some(0.0), true).is_err());
        assert!(matches!(
            Predicate::parse("nearest", None, true)?,
            Predicate::Nearest { radius_m: None, reported_center: true }
        ));
        assert!(matches!(
            Predicate::parse("within_distance", Some(3.0), false)?,
            Predicate::WithinDistance(3.0)
        ));
        Ok(())
    }

    #[test]
    fn reference_reservations_charge_each_requested_index_and_saturate() {
        assert_eq!(step::reference_bytes(None, None), 0);
        assert_eq!(step::reference_bytes(Some(17), None), 17);
        assert_eq!(step::reference_bytes(Some(17), Some(4)), 21);
        assert_eq!(step::reference_bytes(Some(usize::MAX), Some(1)), usize::MAX);
        assert_eq!(step::reference_growth(17, 21), 4);
        assert_eq!(step::reference_growth(usize::MAX, usize::MAX), 0);
    }

    #[test]
    fn nearest_scores_only_finite_eligible_distances_including_the_limit() -> anyhow::Result<()> {
        let point = Geometry::new(Kind::Point, Coords::Point([1.0, 0.0]), GeometrySpace::wgs84_xy());
        let origin = Location { geometry: point.clone(), position_accuracy: None };
        let empty = Location {
            geometry: Geometry::new(Kind::Point, Coords::Empty, GeometrySpace::wgs84_xy()),
            position_accuracy: None,
        };
        let nearest = Predicate::parse("nearest", Some(0.0), false)?;
        let centres = Predicate::parse("nearest", Some(0.0), true)?;
        let within = Predicate::parse("within_distance", Some(0.0), false)?;
        nearest.validate_region(&origin)?;
        assert!(nearest.validate_region(&empty).is_err());
        within.validate_region(&empty)?;

        let mut work = GeometryWork::default();
        for accuracy in [None, Some(0.0), Some(1.0)] {
            let observed = Location { geometry: point.clone(), position_accuracy: Some(accuracy) };
            assert_eq!(nearest.evaluate(&observed, &point, None, &mut GeometryWork::with_limits(0, 0))?, None);
            assert_eq!(centres.evaluate(&observed, &point, None, &mut work)?, Some(Some(0.0)));
            assert_eq!(within.evaluate(&observed, &point, None, &mut work)?, Some(None));
        }
        let unbounded = Predicate::parse("nearest", None, false)?;
        assert_eq!(unbounded.evaluate(&empty, &point, None, &mut work)?, None);
        assert_eq!(nearest.evaluate(&origin, &point, None, &mut work)?, Some(Some(0.0)));
        Ok(())
    }
}
